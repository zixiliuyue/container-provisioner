package controlplane

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"github.com/zixiliuyue/container-provisioner/internal/store"
	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type raftHANode struct {
	id      string
	addr    string
	lis     net.Listener
	srv     *Server
	cancel  context.CancelFunc
	done    chan error
	tlsCfg  *tlsx.Config
	stopped bool
}

func (n *raftHANode) stop() {
	if n.stopped {
		return
	}
	n.stopped = true
	if n.cancel != nil {
		n.cancel()
	}
	if n.srv != nil {
		n.srv.Stop()
	}
	if n.lis != nil {
		_ = n.lis.Close()
	}
	if n.done != nil {
		select {
		case <-n.done:
		case <-time.After(5 * time.Second):
		}
		n.done = nil
	}
}

type raftHACluster struct {
	t     *testing.T
	pki   *tlsx.TestPKI
	nodes []*raftHANode
}

func newRaftHACluster(t *testing.T, leaseTTL, reconcileInterval, electionTimeout time.Duration, agentOpts ...grpc.DialOption) *raftHACluster {
	t.Helper()
	ids := []string{"m1", "m2", "m3"}
	pki := tlsx.GenerateTestPKI(t, ids, []string{"node-1", "node-2"}, []string{"127.0.0.1"})
	return newRaftHAClusterWithPKI(t, pki, leaseTTL, reconcileInterval, electionTimeout, agentOpts...)
}

func newRaftHAClusterWithPKI(t *testing.T, pki *tlsx.TestPKI, leaseTTL, reconcileInterval, electionTimeout time.Duration, agentOpts ...grpc.DialOption) *raftHACluster {
	t.Helper()
	ids := []string{"m1", "m2", "m3"}

	listeners := make([]net.Listener, len(ids))
	peers := make([]raft.Peer, len(ids))
	for i, id := range ids {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen %s: %v", id, err)
		}
		listeners[i] = lis
		peers[i] = raft.Peer{ID: id, Address: lis.Addr().String()}
	}

	hbInterval := electionTimeout / 4
	if hbInterval <= 0 {
		hbInterval = 50 * time.Millisecond
	}

	nodes := make([]*raftHANode, len(ids))
	for i, id := range ids {
		pair := pki.MasterCerts[id]
		tlsCfg := &tlsx.Config{
			CAFile:            pki.CACertPath,
			CertFile:          pair.CertPath,
			KeyFile:           pair.KeyPath,
			RequireClientCert: true,
			AllowedClientOUs:  []string{tlsx.RoleMaster, tlsx.RoleAgent, tlsx.RoleCLI},
		}
		srv, err := New(Config{
			NodeID:                id,
			Peers:                 peers,
			ListenAddr:            listeners[i].Addr().String(),
			DataDir:               t.TempDir(),
			Strategy:              domain.StrategyBinPack,
			HeartbeatInterval:     100 * time.Millisecond,
			LeaseTTL:              leaseTTL,
			ReconcileInterval:     reconcileInterval,
			SnapshotThreshold:     64,
			RaftElectionTimeout:   electionTimeout,
			RaftHeartbeatInterval: hbInterval,
			TLS:                   tlsCfg,
			AgentDialOpts:         agentOpts,
		})
		if err != nil {
			for _, prev := range nodes {
				if prev != nil {
					prev.stop()
				}
			}
			for j := i; j < len(listeners); j++ {
				_ = listeners[j].Close()
			}
			t.Fatalf("controlplane.New(%s) failed: %v", id, err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func(s *Server, l net.Listener) {
			done <- s.ServeListener(ctx, l)
		}(srv, listeners[i])

		nodes[i] = &raftHANode{
			id:     id,
			addr:   listeners[i].Addr().String(),
			lis:    listeners[i],
			srv:    srv,
			cancel: cancel,
			done:   done,
			tlsCfg: tlsCfg,
		}
	}

	c := &raftHACluster{t: t, pki: pki, nodes: nodes}
	t.Cleanup(func() {
		for _, n := range c.nodes {
			if n != nil {
				n.stop()
			}
		}
	})
	return c
}

func (c *raftHACluster) waitLeader(excludeID string, timeout time.Duration) *raftHANode {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, n := range c.nodes {
			if n == nil || n.id == excludeID {
				continue
			}
			if n.srv.RaftStatus().Role == raft.RoleLeader && n.srv.raftBackend != nil && n.srv.raftBackend.IsLeader() {
				return n
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	c.t.Fatalf("timed out waiting for leader (exclude=%s)", excludeID)
	return nil
}

func (c *raftHACluster) dialWithCert(addr string, pair tlsx.CertKeyPair) *grpc.ClientConn {
	c.t.Helper()
	opt, err := tlsx.NewGRPCDialOption(tlsx.Config{
		CAFile:   c.pki.CACertPath,
		CertFile: pair.CertPath,
		KeyFile:  pair.KeyPath,
	}, addr)
	if err != nil {
		c.t.Fatalf("NewGRPCDialOption(%s): %v", addr, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cc, err := apiv1.Dial(ctx, addr, opt, grpc.WithBlock())
	if err != nil {
		c.t.Fatalf("Dial(%s): %v", addr, err)
	}
	c.t.Cleanup(func() { _ = cc.Close() })
	return cc
}

func waitUntilHA(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func assertNotLeaderHint(t *testing.T, op string, err error, trl metadata.MD, wantLeader *raftHANode) {
	t.Helper()
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("%s: expected FailedPrecondition, got %v", op, err)
	}
	addr, id, ok := apiv1.ExtractLeaderHint(nil, trl)
	if !ok || addr != wantLeader.addr || id != wantLeader.id {
		t.Fatalf("%s: expected leader hint (%s, %s), got (%s, %s, ok=%v)", op, wantLeader.id, wantLeader.addr, id, addr, ok)
	}
}

type blockingStreamAgent struct{}

func (a *blockingStreamAgent) DispatchContainer(context.Context, *apiv1.DispatchReq) (*apiv1.AckResp, error) {
	return &apiv1.AckResp{Accepted: true}, nil
}

func (a *blockingStreamAgent) StopContainer(context.Context, *apiv1.StopReq) (*apiv1.AckResp, error) {
	return &apiv1.AckResp{Accepted: true}, nil
}

func (a *blockingStreamAgent) StreamLogs(_ *apiv1.StreamLogsReq, stream apiv1.NodeAgentService_StreamLogsServer) error {
	if err := stream.Send(&apiv1.LogEntry{Timestamp: time.Now().UTC(), Stream: "stdout", Line: "boot"}); err != nil {
		return err
	}
	<-stream.Context().Done()
	return stream.Context().Err()
}

func (a *blockingStreamAgent) Exec(stream apiv1.NodeAgentService_ExecServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if err := stream.Send(&apiv1.ExecFrame{Stream: "stdout", Data: []byte("ready")}); err != nil {
		return err
	}
	<-stream.Context().Done()
	return stream.Context().Err()
}

func (a *blockingStreamAgent) GetStats(context.Context, *apiv1.GetStatsReq) (*apiv1.GetStatsResp, error) {
	return &apiv1.GetStatsResp{}, nil
}

// TestControlPlaneRaftLeaderGatingAndHint 验证 mTLS 3 节点控制面集群的 Follower 门控、
// LeaderHint 元数据透传、Leader 写入与多副本复制，以及 Leader 故障切换后产生 LeaderElected 事件。
func TestControlPlaneRaftLeaderGatingAndHint(t *testing.T) {
	cluster := newRaftHACluster(t, 5*time.Second, 100*time.Millisecond, 300*time.Millisecond)
	leader := cluster.waitLeader("", 10*time.Second)

	var follower *raftHANode
	for _, n := range cluster.nodes {
		if n.id != leader.id {
			follower = n
			break
		}
	}

	cliFollower := apiv1.NewControlPlaneServiceClient(cluster.dialWithCert(follower.addr, cluster.pki.CLICert))
	agentFollower := apiv1.NewAgentControlServiceClient(cluster.dialWithCert(follower.addr, cluster.pki.AgentCerts["node-1"]))
	cliLeader := apiv1.NewControlPlaneServiceClient(cluster.dialWithCert(leader.addr, cluster.pki.CLICert))
	agentLeader := apiv1.NewAgentControlServiceClient(cluster.dialWithCert(leader.addr, cluster.pki.AgentCerts["node-1"]))

	ctx := context.Background()

	// 1. Follower 上写/读接口均应返回 FailedPrecondition + x-rail-leader-addr/id。
	waitUntilHA(t, 5*time.Second, "follower learns leader hint", func() bool {
		id, addr := follower.srv.raftBackend.LeaderHint()
		return id == leader.id && addr == leader.addr
	})

	var trl metadata.MD
	_, err := cliFollower.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "c1",
		Spec: domain.ContainerSpec{Image: "nginx:alpine"},
	}, grpc.Trailer(&trl))
	assertNotLeaderHint(t, "follower CreateContainer", err, trl, leader)

	trl = nil
	_, err = agentFollower.RegisterNode(ctx, &apiv1.RegisterNodeReq{
		NodeID:   "node-1",
		Address:  "127.0.0.1:28001",
		Capacity: domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 1024},
	}, grpc.Trailer(&trl))
	assertNotLeaderHint(t, "follower RegisterNode", err, trl, leader)

	trl = nil
	_, err = cliFollower.GetContainer(ctx, &apiv1.GetContainerReq{ID: "any"}, grpc.Trailer(&trl))
	assertNotLeaderHint(t, "follower GetContainer", err, trl, leader)

	trl = nil
	_, err = cliFollower.GetContainerStats(ctx, &apiv1.GetContainerStatsReq{}, grpc.Trailer(&trl))
	assertNotLeaderHint(t, "follower GetContainerStats", err, trl, leader)

	// GetClusterStatus 在 Follower 上必须直接可用（不受领导权门控）。
	stResp, err := cliFollower.GetClusterStatus(ctx, &apiv1.ClusterStatusReq{})
	if err != nil {
		t.Fatalf("follower GetClusterStatus failed: %v", err)
	}
	if stResp.NodeID != follower.id || stResp.LeaderID != leader.id || stResp.LeaderAddr != leader.addr {
		t.Fatalf("unexpected follower cluster status: %+v", stResp)
	}

	// 2. Leader 写入成功并复制到 Follower。
	if _, err := agentLeader.RegisterNode(ctx, &apiv1.RegisterNodeReq{
		NodeID:   "node-1",
		Address:  "127.0.0.1:28001",
		Capacity: domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2048},
	}); err != nil {
		t.Fatalf("leader RegisterNode failed: %v", err)
	}
	created, err := cliLeader.CreateContainer(ctx, &apiv1.CreateContainerReq{
		IdempotencyKey: "k-ha-1",
		Name:           "ha-ctr",
		Spec: domain.ContainerSpec{
			Image:     "app:v1",
			Resources: domain.ResourceSpec{CPUMillis: 500, MemoryMB: 256, DiskMB: 100},
		},
	})
	if err != nil {
		t.Fatalf("leader CreateContainer failed: %v", err)
	}
	if created.Container.NodeID != "node-1" {
		t.Fatalf("expected container scheduled onto node-1, got %+v", created.Container)
	}

	if _, err := agentLeader.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "node-1",
		Containers: []apiv1.ContainerStatusReport{{
			ContainerID: created.Container.ID,
			Epoch:       created.Container.PlacementEpoch,
			ActualState: domain.ActualRunning,
			Pid:         111,
			Stats:       &domain.ContainerStats{CPUUsageNanos: 1000, CPUPercent: 12.5, MemoryBytes: 4096},
		}},
	}); err != nil {
		t.Fatalf("leader Heartbeat failed: %v", err)
	}
	if _, err := cliLeader.GetContainer(ctx, &apiv1.GetContainerReq{ID: created.Container.ID}); err != nil {
		t.Fatalf("leader GetContainer failed: %v", err)
	}
	statsResp, err := cliLeader.GetContainerStats(ctx, &apiv1.GetContainerStatsReq{ContainerID: created.Container.ID})
	if err != nil || len(statsResp.Stats) != 1 {
		t.Fatalf("leader GetContainerStats failed: resp=%+v err=%v", statsResp, err)
	}

	waitUntilHA(t, 5*time.Second, "container replicated to follower", func() bool {
		rec, err := follower.srv.store.GetContainer(created.Container.ID)
		return err == nil && rec.NodeID == "node-1" && rec.ActualState == domain.ActualRunning
	})

	// 3. 杀掉旧 Leader，等待新 Leader 当选并验证 LeaderElected 事件与数据完整留存。
	oldLeaderID := leader.id
	leader.stop()
	newLeader := cluster.waitLeader(oldLeaderID, 10*time.Second)

	cliNewLeader := apiv1.NewControlPlaneServiceClient(cluster.dialWithCert(newLeader.addr, cluster.pki.CLICert))
	got, err := cliNewLeader.GetContainer(ctx, &apiv1.GetContainerReq{ID: created.Container.ID})
	if err != nil {
		t.Fatalf("new leader GetContainer failed: %v", err)
	}
	if got.Container.NodeID != "node-1" {
		t.Fatalf("unexpected container on new leader: %+v", got.Container)
	}

	waitUntilHA(t, 5*time.Second, "LeaderElected event on new leader", func() bool {
		evResp, err := cliNewLeader.ListEvents(ctx, &apiv1.ListEventsReq{Reason: "LeaderElected", Limit: 20})
		if err != nil {
			return false
		}
		for _, ev := range evResp.Events {
			if ev.ResourceID == newLeader.id {
				return true
			}
		}
		return false
	})
}

// TestControlPlaneNewLeaderGraceWindowNoFalseEviction 验证新 Leader 当选后对切换前健康节点授予
// [leaderElectedAt, leaderElectedAt + LeaseTTL] 租约宽限窗口，避免切主瞬间误判 NodeUnreachable。
func TestControlPlaneNewLeaderGraceWindowNoFalseEviction(t *testing.T) {
	const (
		leaseTTL        = 2500 * time.Millisecond
		reconcileTick   = 50 * time.Millisecond
		electionTimeout = 300 * time.Millisecond
	)
	cluster := newRaftHACluster(t, leaseTTL, reconcileTick, electionTimeout)
	leader := cluster.waitLeader("", 10*time.Second)

	ctx := context.Background()
	agent1 := apiv1.NewAgentControlServiceClient(cluster.dialWithCert(leader.addr, cluster.pki.AgentCerts["node-1"]))
	agent2 := apiv1.NewAgentControlServiceClient(cluster.dialWithCert(leader.addr, cluster.pki.AgentCerts["node-2"]))

	reg1, err := agent1.RegisterNode(ctx, &apiv1.RegisterNodeReq{
		NodeID:   "node-1",
		Address:  "127.0.0.1:28101",
		Capacity: domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 1024},
	})
	if err != nil {
		t.Fatalf("register node-1 failed: %v", err)
	}
	reg2, err := agent2.RegisterNode(ctx, &apiv1.RegisterNodeReq{
		NodeID:   "node-2",
		Address:  "127.0.0.1:28102",
		Capacity: domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 1024},
	})
	if err != nil {
		t.Fatalf("register node-2 failed: %v", err)
	}
	exp1 := reg1.Node.LeaseExpiresAt
	exp2 := reg2.Node.LeaseExpiresAt
	// 若全包并发 -race 下注册耗时较长导致 node-1 与 node-2 租约差拉开，先刷新 node-1 租约，
	// 避免旧 Leader 在 leader.stop() 完成前因更早的 exp1 到期而提前将 node-1 标为 Unreachable。
	if exp2.Sub(exp1) > 400*time.Millisecond {
		hb1, err := agent1.Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: "node-1"})
		if err != nil {
			t.Fatalf("refresh node-1 lease failed: %v", err)
		}
		exp1 = hb1.LeaseExpiresAt
	}
	minLeaseExp := exp1
	origLeaseExp := exp2
	if exp2.Before(exp1) {
		minLeaseExp = exp2
		origLeaseExp = exp1
	}

	// 短暂等待但必须严格早于 minLeaseExp - 1s，确保旧 Leader 在任期内绝不会先触发超时驱逐；
	// 同时 2500ms leaseTTL 足够保证新 Leader 选出后的 checkAt 稳定落在 (origLeaseExp, graceEnd) 内。
	time.Sleep(250 * time.Millisecond)
	if !time.Now().UTC().Before(minLeaseExp.Add(-500 * time.Millisecond)) {
		t.Fatalf("old leader approaching earliest lease expiry before stop: now=%s min_exp=%s",
			time.Now().UTC(), minLeaseExp)
	}

	oldLeaderID := leader.id
	leader.stop()
	newLeader := cluster.waitLeader(oldLeaderID, 10*time.Second)

	// 等待 OnLeaderChange(true) 记录 leaderElectedAt。
	waitUntilHA(t, 5*time.Second, "new leader elected timestamp set", func() bool {
		newLeader.srv.mu.Lock()
		defer newLeader.srv.mu.Unlock()
		return !newLeader.srv.leaderElectedAt.IsZero()
	})
	newLeader.srv.mu.Lock()
	electedAt := newLeader.srv.leaderElectedAt
	newLeader.srv.mu.Unlock()
	graceEnd := electedAt.Add(leaseTTL)

	if !graceEnd.After(origLeaseExp.Add(150 * time.Millisecond)) {
		t.Fatalf("grace window does not extend sufficiently past origLeaseExp: orig_exp=%s elected_at=%s grace_end=%s",
			origLeaseExp, electedAt, graceEnd)
	}

	// 等到 max(origLeaseExp, electedAt) + 120ms，确保新 Leader 对账器已在原租约过期后至少扫描两轮，
	// 同时严格处于 graceEnd 之前；禁止静默跳过核心断言。
	checkAt := origLeaseExp.Add(120 * time.Millisecond)
	if afterElect := electedAt.Add(120 * time.Millisecond); afterElect.After(checkAt) {
		checkAt = afterElect
	}
	if wait := time.Until(checkAt); wait > 0 {
		time.Sleep(wait)
	}
	now := time.Now().UTC()
	if !(now.After(origLeaseExp) && now.Before(graceEnd)) {
		t.Fatalf("expected assertion time inside (origLeaseExp, graceEnd): now=%s orig_exp=%s elected_at=%s grace_end=%s",
			now, origLeaseExp, electedAt, graceEnd)
	}
	for _, id := range []string{"node-1", "node-2"} {
		n, err := newLeader.srv.store.GetNode(id)
		if err != nil {
			t.Fatalf("GetNode(%s): %v", id, err)
		}
		if n.Connectivity != domain.NodeReady {
			t.Fatalf("node %s prematurely evicted during grace window: connectivity=%s orig_exp=%s elected_at=%s grace_end=%s now=%s",
				id, n.Connectivity, origLeaseExp, electedAt, graceEnd, now)
		}
	}

	// node-1 在宽限窗口内向新 Leader 发送新鲜心跳续约，node-2 保持静默。
	newAgent1 := apiv1.NewAgentControlServiceClient(cluster.dialWithCert(newLeader.addr, cluster.pki.AgentCerts["node-1"]))
	hbResp, err := newAgent1.Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: "node-1"})
	if err != nil {
		t.Fatalf("node-1 fresh heartbeat to new leader failed: %v", err)
	}

	// 超过宽限窗口后，静默的 node-2 必须被正常标记为 Unreachable。
	waitUntilHA(t, 5*time.Second, "silent node-2 evicted after grace window", func() bool {
		n, err := newLeader.srv.store.GetNode("node-2")
		return err == nil && n.Connectivity == domain.NodeUnreachable
	})

	// node-1 刷新心跳后若继续静默超过其新租约，也必须被正常标记为 Unreachable。
	if remain := time.Until(hbResp.LeaseExpiresAt); remain > 0 {
		time.Sleep(remain + 100*time.Millisecond)
	}
	waitUntilHA(t, 5*time.Second, "node-1 evicted after refreshed lease expired", func() bool {
		n, err := newLeader.srv.store.GetNode("node-1")
		return err == nil && n.Connectivity == domain.NodeUnreachable
	})
}

// TestControlPlaneStepDownCancelsReconcilerAndStreams 验证 Leader 失联退位（CheckQuorum）时：
// 1. leaderCtx 立即取消所有活跃 StreamEvents / StreamContainerLogs / ExecContainer 流；
// 2. 后台 Reconciler 停止；
// 3. 内存易失态缓存 latestStats 与 seenEventSet 被清空。
func TestControlPlaneStepDownCancelsReconcilerAndStreams(t *testing.T) {
	pki := tlsx.GenerateTestPKI(t, []string{"m1", "m2", "m3"}, []string{"node-1", "node-2"}, []string{"127.0.0.1"})
	agentTLSOption, err := tlsx.NewGRPCServerOption(tlsx.Config{
		CAFile:            pki.CACertPath,
		CertFile:          pki.AgentCerts["node-1"].CertPath,
		KeyFile:           pki.AgentCerts["node-1"].KeyPath,
		RequireClientCert: true,
		AllowedClientOUs:  []string{tlsx.RoleMaster},
	})
	if err != nil {
		t.Fatalf("build agent tls option: %v", err)
	}
	agentLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen stub agent: %v", err)
	}
	agentGS := apiv1.NewServer(agentTLSOption)
	apiv1.RegisterNodeAgentServiceServer(agentGS, &blockingStreamAgent{})
	go func() { _ = agentGS.Serve(agentLis) }()
	t.Cleanup(func() {
		agentGS.Stop()
		_ = agentLis.Close()
	})

	cluster := newRaftHAClusterWithPKI(t, pki, 10*time.Second, 80*time.Millisecond, 300*time.Millisecond)
	leader := cluster.waitLeader("", 10*time.Second)

	ctx := context.Background()
	cli := apiv1.NewControlPlaneServiceClient(cluster.dialWithCert(leader.addr, cluster.pki.CLICert))
	agentCli := apiv1.NewAgentControlServiceClient(cluster.dialWithCert(leader.addr, cluster.pki.AgentCerts["node-1"]))

	if _, err := agentCli.RegisterNode(ctx, &apiv1.RegisterNodeReq{
		NodeID:   "node-1",
		Address:  agentLis.Addr().String(),
		Capacity: domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 1024},
	}); err != nil {
		t.Fatalf("RegisterNode failed: %v", err)
	}
	created, err := cli.CreateContainer(ctx, &apiv1.CreateContainerReq{
		IdempotencyKey: "k-stepdown-1",
		Name:           "stream-ctr",
		Spec: domain.ContainerSpec{
			Image:     "app:stream",
			Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 256, DiskMB: 100},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer failed: %v", err)
	}
	if _, err := agentCli.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "node-1",
		Containers: []apiv1.ContainerStatusReport{{
			ContainerID: created.Container.ID,
			Epoch:       created.Container.PlacementEpoch,
			ActualState: domain.ActualRunning,
			Pid:         999,
			Stats:       &domain.ContainerStats{CPUUsageNanos: 500, MemoryBytes: 1024},
		}},
		Events: []apiv1.AgentEvent{{
			ID:          "ev-seen-1",
			Timestamp:   time.Now().UTC(),
			Type:        domain.EventNormal,
			Reason:      "ProbeOK",
			ContainerID: created.Container.ID,
			Epoch:       created.Container.PlacementEpoch,
			Message:     "ok",
		}},
	}); err != nil {
		t.Fatalf("Heartbeat failed: %v", err)
	}

	// 确认易失态缓存已填充且 reconciler 正在运行。
	if len(leader.srv.SnapshotStats()) != 1 {
		t.Fatalf("expected latestStats populated before step-down")
	}
	leader.srv.seenEventsMu.Lock()
	seenBefore := len(leader.srv.seenEventSet)
	leader.srv.seenEventsMu.Unlock()
	if seenBefore == 0 {
		t.Fatalf("expected seenEventSet populated before step-down")
	}
	waitUntilHA(t, 2*time.Second, "reconciler started on leader", func() bool {
		leader.srv.mu.Lock()
		defer leader.srv.mu.Unlock()
		return leader.srv.reconcilerStarted
	})

	// 打开 3 条长连接流（StreamEvents / StreamContainerLogs / ExecContainer）。
	evCtx, evCancel := context.WithCancel(ctx)
	defer evCancel()
	evStream, err := cli.StreamEvents(evCtx, &apiv1.ListEventsReq{Limit: 1})
	if err != nil {
		t.Fatalf("StreamEvents failed: %v", err)
	}
	if _, err := evStream.Recv(); err != nil {
		t.Fatalf("StreamEvents initial recv failed: %v", err)
	}
	evDone := make(chan error, 1)
	go func() {
		for {
			if _, err := evStream.Recv(); err != nil {
				evDone <- err
				return
			}
		}
	}()

	logCtx, logCancel := context.WithCancel(ctx)
	defer logCancel()
	logStream, err := cli.StreamContainerLogs(logCtx, &apiv1.StreamLogsReq{ContainerID: created.Container.ID, Follow: true})
	if err != nil {
		t.Fatalf("StreamContainerLogs failed: %v", err)
	}
	if _, err := logStream.Recv(); err != nil {
		t.Fatalf("StreamContainerLogs initial recv failed: %v", err)
	}
	logDone := make(chan error, 1)
	go func() {
		for {
			if _, err := logStream.Recv(); err != nil {
				logDone <- err
				return
			}
		}
	}()

	execCtx, execCancel := context.WithCancel(ctx)
	defer execCancel()
	execStream, err := cli.ExecContainer(execCtx)
	if err != nil {
		t.Fatalf("ExecContainer failed: %v", err)
	}
	if err := execStream.Send(&apiv1.ExecFrame{Init: &apiv1.ExecInit{
		ContainerID: created.Container.ID,
		Command:     []string{"/bin/sh"},
	}}); err != nil {
		t.Fatalf("ExecContainer send init failed: %v", err)
	}
	if _, err := execStream.Recv(); err != nil {
		t.Fatalf("ExecContainer initial recv failed: %v", err)
	}
	execDone := make(chan error, 1)
	go func() {
		for {
			if _, err := execStream.Recv(); err != nil {
				execDone <- err
				return
			}
		}
	}()

	// 停止两个 Follower 使原 Leader 丧失多数派并由 CheckQuorum 主动退位为 Follower。
	for _, n := range cluster.nodes {
		if n.id != leader.id {
			n.stop()
		}
	}

	assertStreamClosed := func(name string, ch <-chan error) {
		t.Helper()
		select {
		case err := <-ch:
			if err == nil || errors.Is(err, io.EOF) {
				t.Fatalf("expected %s terminated with non-nil error on step-down, got %v", name, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for %s to cancel on leader step-down", name)
		}
	}
	assertStreamClosed("StreamEvents", evDone)
	assertStreamClosed("StreamContainerLogs", logDone)
	assertStreamClosed("ExecContainer", execDone)

	waitUntilHA(t, 5*time.Second, "reconciler stopped and volatile caches cleared", func() bool {
		leader.srv.mu.Lock()
		recRunning := leader.srv.reconcilerStarted
		leader.srv.mu.Unlock()
		leader.srv.seenEventsMu.Lock()
		seen := len(leader.srv.seenEventSet)
		leader.srv.seenEventsMu.Unlock()
		return !recRunning && len(leader.srv.SnapshotStats()) == 0 && seen == 0
	})
}

// TestControlPlaneMTLSRejectsForgedNodeIDAndWrongOU 验证 mTLS 拦截器强制执行：
// 1. Agent 证书伪造其他 NodeID 调用 RegisterNode/Heartbeat/DeregisterNode 一律拒绝；
// 2. Agent 证书越权访问 ControlPlaneService 或 RaftService 一律拒绝；
// 3. CLI 证书越权访问 RaftService 或 AgentControlService 一律拒绝。
func TestControlPlaneMTLSRejectsForgedNodeIDAndWrongOU(t *testing.T) {
	pki := tlsx.GenerateTestPKI(t, []string{"m1"}, []string{"node-1", "node-2"}, []string{"127.0.0.1"})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer lis.Close()

	// 使用单节点 Raft 模式以实际注册 RaftService，确保 mTLS 拦截器覆盖全部三个控制面服务。
	srv, err := New(Config{
		NodeID:                "m1",
		Peers:                 []raft.Peer{{ID: "m1", Address: lis.Addr().String()}},
		ListenAddr:            lis.Addr().String(),
		DataDir:               t.TempDir(),
		RaftElectionTimeout:   300 * time.Millisecond,
		RaftHeartbeatInterval: 75 * time.Millisecond,
		TLS: &tlsx.Config{
			CAFile:            pki.CACertPath,
			CertFile:          pki.MasterCerts["m1"].CertPath,
			KeyFile:           pki.MasterCerts["m1"].KeyPath,
			RequireClientCert: true,
			AllowedClientOUs:  []string{tlsx.RoleMaster, tlsx.RoleAgent, tlsx.RoleCLI},
		},
	})
	if err != nil {
		t.Fatalf("controlplane.New failed: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- srv.ServeListener(ctx, lis) }()
	t.Cleanup(func() {
		cancel()
		srv.Stop()
		<-done
	})
	waitUntilHA(t, 5*time.Second, "single-node raft leader elected", func() bool {
		return srv.raftBackend != nil && srv.raftBackend.IsLeader()
	})

	dial := func(pair tlsx.CertKeyPair) *grpc.ClientConn {
		opt, err := tlsx.NewGRPCDialOption(tlsx.Config{
			CAFile:   pki.CACertPath,
			CertFile: pair.CertPath,
			KeyFile:  pair.KeyPath,
		}, lis.Addr().String())
		if err != nil {
			t.Fatalf("NewGRPCDialOption: %v", err)
		}
		dCtx, dCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer dCancel()
		cc, err := apiv1.Dial(dCtx, lis.Addr().String(), opt, grpc.WithBlock())
		if err != nil {
			t.Fatalf("Dial: %v", err)
		}
		t.Cleanup(func() { _ = cc.Close() })
		return cc
	}

	node1Conn := dial(pki.AgentCerts["node-1"])
	agentCli := apiv1.NewAgentControlServiceClient(node1Conn)
	cpAsAgent := apiv1.NewControlPlaneServiceClient(node1Conn)
	raftAsAgent := apiv1.NewRaftServiceClient(node1Conn)

	// 合法身份 node-1 注册应放行。
	if _, err := agentCli.RegisterNode(ctx, &apiv1.RegisterNodeReq{
		NodeID:   "node-1",
		Address:  "127.0.0.1:28201",
		Capacity: domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 1024},
	}); err != nil {
		t.Fatalf("node-1 RegisterNode with matching cert failed: %v", err)
	}

	// node-1 证书伪造 node-2 调用三类 Agent 接口均应返回 PermissionDenied。
	if _, err := agentCli.RegisterNode(ctx, &apiv1.RegisterNodeReq{NodeID: "node-2"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("forged RegisterNode expected PermissionDenied, got %v", err)
	}
	if _, err := agentCli.Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: "node-2"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("forged Heartbeat expected PermissionDenied, got %v", err)
	}
	if _, err := agentCli.DeregisterNode(ctx, &apiv1.DeregisterNodeReq{NodeID: "node-2"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("forged DeregisterNode expected PermissionDenied, got %v", err)
	}

	// Agent 证书越权访问 ControlPlaneService 与 RaftService 均应返回 PermissionDenied。
	if _, err := cpAsAgent.ListNodes(ctx, &apiv1.ListNodesReq{}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("agent ListNodes expected PermissionDenied, got %v", err)
	}
	if _, err := cpAsAgent.GetClusterStatus(ctx, &apiv1.ClusterStatusReq{}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("agent GetClusterStatus expected PermissionDenied, got %v", err)
	}
	if _, err := raftAsAgent.RequestVote(ctx, &apiv1.RequestVoteReq{Term: 1, CandidateID: "node-1"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("agent RequestVote expected PermissionDenied, got %v", err)
	}
	if _, err := raftAsAgent.AppendEntries(ctx, &apiv1.AppendEntriesReq{Term: 1, LeaderID: "node-1"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("agent AppendEntries expected PermissionDenied, got %v", err)
	}
	if _, err := raftAsAgent.InstallSnapshot(ctx, &apiv1.InstallSnapshotReq{Term: 1, LeaderID: "node-1"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("agent InstallSnapshot expected PermissionDenied, got %v", err)
	}

	// CLI 证书可访问 ControlPlaneService，但越权访问 AgentControlService 与 RaftService 必须被拒。
	cliConn := dial(pki.CLICert)
	cpAsCLI := apiv1.NewControlPlaneServiceClient(cliConn)
	agentAsCLI := apiv1.NewAgentControlServiceClient(cliConn)
	raftAsCLI := apiv1.NewRaftServiceClient(cliConn)

	if _, err := cpAsCLI.ListNodes(ctx, &apiv1.ListNodesReq{}); err != nil {
		t.Fatalf("cli ListNodes failed: %v", err)
	}
	if _, err := cpAsCLI.GetClusterStatus(ctx, &apiv1.ClusterStatusReq{}); err != nil {
		t.Fatalf("cli GetClusterStatus failed: %v", err)
	}
	if _, err := agentAsCLI.RegisterNode(ctx, &apiv1.RegisterNodeReq{NodeID: "node-1"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("cli RegisterNode expected PermissionDenied, got %v", err)
	}
	if _, err := raftAsCLI.RequestVote(ctx, &apiv1.RequestVoteReq{Term: 1, CandidateID: "cli"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("cli RequestVote expected PermissionDenied, got %v", err)
	}

	// 验证编译期 store.Backend 满足要求。
	var _ store.Backend = srv.store
}

type failingAppendEventBackend struct {
	store.Backend

	mu         sync.Mutex
	calls      int32
	failErr    error
	blockStart chan struct{}
	blockRel   chan struct{}
	onCall     func(callNum int32)
}

func (f *failingAppendEventBackend) AppendEvent(ev domain.EventRecord) (domain.EventRecord, error) {
	f.mu.Lock()
	f.calls++
	n := f.calls
	err := f.failErr
	bs := f.blockStart
	br := f.blockRel
	hook := f.onCall
	f.mu.Unlock()

	if bs != nil {
		select {
		case bs <- struct{}{}:
		default:
		}
	}
	if br != nil {
		<-br
	}
	if hook != nil {
		hook(n)
	}
	if err != nil {
		return domain.EventRecord{}, err
	}
	return f.Backend.AppendEvent(ev)
}

func (f *failingAppendEventBackend) set(err error, blockStart, blockRel chan struct{}, onCall func(int32)) {
	f.mu.Lock()
	f.failErr = err
	f.blockStart = blockStart
	f.blockRel = blockRel
	f.onCall = onCall
	f.mu.Unlock()
}

func (f *failingAppendEventBackend) callCount() int32 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// TestControlPlaneHeartbeatAppendEventErrorAndLockDiscipline 回归验证：
// 1. Heartbeat 中 appendAgentEvent 失败（NotLeader/ErrTimeout/ErrStopped）不再被吞错，正确映射为对应 gRPC 错误并附带 LeaderHint；
// 2. 失败事件不会写入去重环，重试可成功落盘且后续重复心跳会被去重；
// 3. AppendEvent 共识期间不持有 seenEventsMu，clearVolatileCaches 可立即完成不阻塞；
// 4. 并发重复事件通过 seenEventInFlight 协调，首个提议失败时等待者会继续重试而非误判重复吞错；
// 5. 退位（leaderCtx 取消）后在途 updateContainerStats 不会回写污染 latestStats。
func TestControlPlaneHeartbeatAppendEventErrorAndLockDiscipline(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer lis.Close()

	srv, err := New(Config{
		NodeID:                "m1",
		Peers:                 []raft.Peer{{ID: "m1", Address: lis.Addr().String()}},
		ListenAddr:            lis.Addr().String(),
		DataDir:               t.TempDir(),
		LeaseTTL:              10 * time.Second,
		ReconcileInterval:     time.Hour,
		RaftElectionTimeout:   300 * time.Millisecond,
		RaftHeartbeatInterval: 75 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("controlplane.New: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- srv.ServeListener(ctx, lis) }()
	t.Cleanup(func() {
		cancel()
		srv.Stop()
		<-done
	})
	waitUntilHA(t, 5*time.Second, "single-node raft leader ready", func() bool {
		srv.mu.Lock()
		active := srv.leaderActive
		srv.mu.Unlock()
		if srv.raftBackend == nil || !srv.raftBackend.IsLeader() || !active {
			return false
		}
		// 仅检查 leaderActive 会早于 onLeaderChange 完成 s.emitEvent("LeaderElected") 退出，
		// 导致后续直接替换 srv.store 桩与 async 回调读取 s.store 产生竞态；
		// 必须等 LeaderElected 事件已提交可见后再加锁替换 store。
		return len(srv.store.ListEvents(store.EventFilter{Reason: "LeaderElected"})) > 0
	})

	// 持有 reconcileMu 避免测试期间对账协程与替换 srv.store 桩发生数据竞争；LIFO cleanup 先还原并解锁再 cancel/Stop。
	srv.reconcileMu.Lock()
	origStore := srv.store
	stub := &failingAppendEventBackend{Backend: origStore}
	srv.store = stub
	t.Cleanup(func() {
		srv.store = origStore
		srv.reconcileMu.Unlock()
	})

	cc, err := apiv1.Dial(ctx, lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	agentCli := apiv1.NewAgentControlServiceClient(cc)

	if _, err := agentCli.RegisterNode(ctx, &apiv1.RegisterNodeReq{
		NodeID:   "node-1",
		Address:  "127.0.0.1:28301",
		Capacity: domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 1024},
	}); err != nil {
		t.Fatalf("RegisterNode: %v", err)
	}
	created, _, err := origStore.CreateContainer(domain.ContainerRecord{
		ID:           "ctr-1",
		DesiredState: domain.DesiredRunning,
		ActualState:  domain.ActualPending,
		Spec:         domain.ContainerSpec{Image: "busybox"},
	}, "key-ctr-1", "hash-ctr-1")
	if err != nil {
		t.Fatalf("CreateContainer: %v", err)
	}
	assigned, err := origStore.AssignContainer("ctr-1", "node-1", created.Version)
	if err != nil {
		t.Fatalf("AssignContainer: %v", err)
	}
	if _, err := origStore.UpdateContainerState("ctr-1", assigned.Version, func(c *domain.ContainerRecord) error {
		c.ActualState = domain.ActualRunning
		return nil
	}); err != nil {
		t.Fatalf("UpdateContainerState running: %v", err)
	}

	makeHB := func(evID string) *apiv1.HeartbeatReq {
		return &apiv1.HeartbeatReq{
			NodeID: "node-1",
			Events: []apiv1.AgentEvent{{
				ID:          evID,
				Timestamp:   time.Now().UTC(),
				Type:        domain.EventNormal,
				Reason:      "Started",
				ContainerID: "ctr-1",
				Epoch:       1,
				Message:     "booted",
			}},
		}
	}

	// 1. NotLeaderError / ErrTimeout / ErrStopped 错误码与 LeaderHint 映射。
	var trl metadata.MD
	stub.set(&raft.NotLeaderError{LeaderID: "m2", LeaderAddr: "127.0.0.1:9092"}, nil, nil, nil)
	_, err = agentCli.Heartbeat(ctx, makeHB("ev-err-nl"), grpc.Trailer(&trl))
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition on NotLeaderError, got %v", err)
	}
	if addr, id, ok := apiv1.ExtractLeaderHint(nil, trl); !ok || addr != "127.0.0.1:9092" || id != "m2" {
		t.Fatalf("expected leader hint (m2, 127.0.0.1:9092), got (%s, %s, ok=%v)", id, addr, ok)
	}

	stub.set(raft.ErrTimeout, nil, nil, nil)
	if _, err := agentCli.Heartbeat(ctx, makeHB("ev-err-to")); status.Code(err) != codes.DeadlineExceeded {
		t.Fatalf("expected DeadlineExceeded on ErrTimeout, got %v", err)
	}
	stub.set(raft.ErrStopped, nil, nil, nil)
	if _, err := agentCli.Heartbeat(ctx, makeHB("ev-err-stop")); status.Code(err) != codes.Unavailable {
		t.Fatalf("expected Unavailable on ErrStopped, got %v", err)
	}

	// 2. 失败事件未写入去重环，恢复后重试成功落盘，随后再次重复会被去重。
	beforeCalls := stub.callCount()
	stub.set(nil, nil, nil, nil)
	if _, err := agentCli.Heartbeat(ctx, makeHB("ev-err-nl")); err != nil {
		t.Fatalf("retry Heartbeat after failure should succeed, got %v", err)
	}
	if got := stub.callCount(); got != beforeCalls+1 {
		t.Fatalf("expected AppendEvent called once on retry, delta=%d", got-beforeCalls)
	}
	if _, err := agentCli.Heartbeat(ctx, makeHB("ev-err-nl")); err != nil {
		t.Fatalf("duplicate Heartbeat after commit should succeed, got %v", err)
	}
	if got := stub.callCount(); got != beforeCalls+1 {
		t.Fatalf("expected duplicate ev-err-nl deduplicated, delta=%d", got-beforeCalls)
	}

	// 3. AppendEvent 阻塞期间不持有 seenEventsMu，clearVolatileCaches 可立即完成。
	blockStart := make(chan struct{}, 1)
	blockRel := make(chan struct{})
	stub.set(nil, blockStart, blockRel, nil)
	hbDone := make(chan error, 1)
	go func() {
		_, e := agentCli.Heartbeat(ctx, makeHB("ev-lock-free"))
		hbDone <- e
	}()
	select {
	case <-blockStart:
	case <-time.After(3 * time.Second):
		close(blockRel)
		t.Fatal("timed out waiting for AppendEvent to enter block")
	}
	clearDone := make(chan struct{})
	go func() {
		srv.clearVolatileCaches()
		close(clearDone)
	}()
	select {
	case <-clearDone:
	case <-time.After(500 * time.Millisecond):
		close(blockRel)
		t.Fatal("clearVolatileCaches blocked by seenEventsMu held across AppendEvent")
	}
	close(blockRel)
	if err := <-hbDone; err != nil {
		t.Fatalf("unblocked Heartbeat failed: %v", err)
	}

	// 4. 并发相同事件 ID：首个提议失败时，等待的并发重试不会误判重复，而是继续尝试并成功提交。
	cStart := make(chan struct{}, 1)
	cRel := make(chan struct{})
	var firstSeen atomic.Int32
	baseCalls := stub.callCount()
	stub.set(&raft.NotLeaderError{LeaderID: "m2", LeaderAddr: "127.0.0.1:9092"}, cStart, cRel, func(callNum int32) {
		if firstSeen.CompareAndSwap(0, callNum) {
			stub.set(nil, nil, nil, nil)
		}
	})
	err1Ch := make(chan error, 1)
	err2Ch := make(chan error, 1)
	go func() {
		_, e := agentCli.Heartbeat(ctx, makeHB("ev-concurrent-retry"))
		err1Ch <- e
	}()
	select {
	case <-cStart:
	case <-time.After(3 * time.Second):
		close(cRel)
		t.Fatal("timed out waiting for first concurrent AppendEvent")
	}
	go func() {
		_, e := agentCli.Heartbeat(ctx, makeHB("ev-concurrent-retry"))
		err2Ch <- e
	}()
	// 给第二个协程一点时间进入 seenEventInFlight 等待分支。
	time.Sleep(50 * time.Millisecond)
	close(cRel)
	e1, e2 := <-err1Ch, <-err2Ch
	if status.Code(e1) != codes.FailedPrecondition || e2 != nil {
		t.Fatalf("expected first concurrent call FailedPrecondition and retry nil, got e1=%v e2=%v", e1, e2)
	}
	if got := stub.callCount(); got != baseCalls+2 {
		t.Fatalf("expected 2 AppendEvent attempts for concurrent fail+retry, got %d", got-baseCalls)
	}

	// 5. leaderCtx 取消后，在途 updateContainerStats 不得在 clearVolatileCaches 之后回写 latestStats。
	srv.mu.Lock()
	oldLeaderCtx := srv.leaderCtx
	cancelledCtx, cancelOld := context.WithCancel(context.Background())
	cancelOld()
	srv.leaderCtx = cancelledCtx
	srv.mu.Unlock()
	srv.clearVolatileCaches()
	srv.updateContainerStats("node-1", "ctr-1", 1, &domain.ContainerStats{CPUPercent: 88.5, MemoryBytes: 1024})
	srv.mu.Lock()
	srv.leaderCtx = oldLeaderCtx
	srv.mu.Unlock()
	if snap := srv.SnapshotStats(); len(snap) != 0 {
		t.Fatalf("expected latestStats empty when leaderCtx is cancelled, got %+v", snap)
	}
}

// issueSANOnlyCert 生成仅包含指定 DNS SAN（不含 127.0.0.1 / localhost）的测试 CA 与服务端证书，
// 用于严格验证 AgentServerName 覆盖拨号目标 SAN 校验且与 Config.TLS.ServerName 解耦。
func issueSANOnlyCert(t *testing.T, dnsName string) (caPath string, certPath string, keyPath string) {
	t.Helper()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("gen ca key: %v", err)
	}
	caSerial, _ := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	caTmpl := &x509.Certificate{
		SerialNumber:          caSerial,
		Subject:               pkix.Name{CommonName: "test-agent-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create ca cert: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse ca cert: %v", err)
	}

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("gen leaf key: %v", err)
	}
	leafSerial, _ := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	leafTmpl := &x509.Certificate{
		SerialNumber: leafSerial,
		Subject:      pkix.Name{CommonName: dnsName, OrganizationalUnit: []string{tlsx.RoleAgent}},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:     []string{dnsName},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create leaf cert: %v", err)
	}
	leafKeyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		t.Fatalf("marshal leaf key: %v", err)
	}

	dir := t.TempDir()
	caPath = filepath.Join(dir, "ca.crt")
	certPath = filepath.Join(dir, "agent.crt")
	keyPath = filepath.Join(dir, "agent.key")
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: leafKeyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return caPath, certPath, keyPath
}

// TestControlPlaneAgentServerNameOverride 验证 Config.AgentServerName 独立于 Config.TLS.ServerName
// 覆盖控制面回连 NodeAgentService 的证书 SAN 校验名。
func TestControlPlaneAgentServerNameOverride(t *testing.T) {
	caPath, certPath, keyPath := issueSANOnlyCert(t, "agent-custom.internal")
	agentCred, err := tlsx.NewGRPCServerOption(tlsx.Config{
		CAFile:            caPath,
		CertFile:          certPath,
		KeyFile:           keyPath,
		RequireClientCert: true,
	})
	if err != nil {
		t.Fatalf("NewGRPCServerOption: %v", err)
	}
	agentGS := apiv1.NewServer(agentCred)
	apiv1.RegisterNodeAgentServiceServer(agentGS, &blockingStreamAgent{})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen agent: %v", err)
	}
	defer lis.Close()
	go func() { _ = agentGS.Serve(lis) }()
	t.Cleanup(agentGS.Stop)

	callGetStats := func(srv *Server) error {
		opts, err := srv.agentDialOpts(lis.Addr().String())
		if err != nil {
			return err
		}
		dCtx, dCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer dCancel()
		cc, err := apiv1.Dial(dCtx, lis.Addr().String(), opts...)
		if err != nil {
			return err
		}
		defer cc.Close()
		_, err = apiv1.NewNodeAgentServiceClient(cc).GetStats(dCtx, &apiv1.GetStatsReq{ContainerID: "ctr-1"})
		return err
	}

	// Case 1：TLS.ServerName 设为错误值，但 AgentServerName 匹配 Agent SAN -> 握手与 RPC 应成功。
	srvMatch, err := New(Config{
		DataDir:         t.TempDir(),
		AgentServerName: "agent-custom.internal",
		TLS: &tlsx.Config{
			CAFile:            caPath,
			CertFile:          certPath,
			KeyFile:           keyPath,
			RequireClientCert: true,
			ServerName:        "wrong-master-san.internal",
		},
	})
	if err != nil {
		t.Fatalf("New srvMatch: %v", err)
	}
	t.Cleanup(srvMatch.Stop)
	if err := callGetStats(srvMatch); err != nil {
		t.Fatalf("expected RPC success with AgentServerName override, got %v", err)
	}

	// Case 2：TLS.ServerName 匹配 Agent SAN，但 AgentServerName 为空 -> 回退按目标地址 127.0.0.1 校验并握手失败。
	srvMismatch, err := New(Config{
		DataDir:         t.TempDir(),
		AgentServerName: "",
		TLS: &tlsx.Config{
			CAFile:            caPath,
			CertFile:          certPath,
			KeyFile:           keyPath,
			RequireClientCert: true,
			ServerName:        "agent-custom.internal",
		},
	})
	if err != nil {
		t.Fatalf("New srvMismatch: %v", err)
	}
	t.Cleanup(srvMismatch.Stop)
	if err := callGetStats(srvMismatch); err == nil {
		t.Fatal("expected TLS SAN mismatch when AgentServerName is empty (must not inherit TLS.ServerName)")
	}
}
