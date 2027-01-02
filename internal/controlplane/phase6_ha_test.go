package controlplane_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/controlplane"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
	"github.com/zixiliuyue/container-provisioner/internal/webui"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// 本文件采用外部测试包 controlplane_test：
// Scenario 3 需要直接挂载 internal/webui.NewControlPlaneAdapter 校验 /api/v1/overview 与 /metrics，
// 而 internal/webui 依赖 internal/controlplane，若放在 package controlplane 内会形成循环导入。
// 为严守任务改动范围、不修改 raft_ha_test.go 或导出内部符号，此处复用与 raft_ha_test.go 对齐的
// 3 节点 Raft + 全链路角色绑定 mTLS 集群夹具，仅通过公开 API 驱动真实端到端故障转移验收。

type phase6MasterNode struct {
	id      string
	addr    string
	lis     net.Listener
	srv     *controlplane.Server
	cancel  context.CancelFunc
	done    chan error
	stopped atomic.Bool
}

func (n *phase6MasterNode) stop() {
	if n.stopped.Swap(true) {
		return
	}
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

type phase6HACluster struct {
	t       *testing.T
	pki     *tlsx.TestPKI
	masters []*phase6MasterNode
	addrs   []string
	workers []*phase6SimWorker
}

func newPhase6HACluster(t *testing.T, workerIDs []string, leaseTTL, reconcileInterval, electionTimeout time.Duration) *phase6HACluster {
	t.Helper()
	masterIDs := []string{"m1", "m2", "m3"}
	pki := tlsx.GenerateTestPKI(t, masterIDs, workerIDs, []string{"127.0.0.1"})

	listeners := make([]net.Listener, len(masterIDs))
	peers := make([]raft.Peer, len(masterIDs))
	addrs := make([]string, len(masterIDs))
	for i, id := range masterIDs {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen %s: %v", id, err)
		}
		listeners[i] = lis
		addrs[i] = lis.Addr().String()
		peers[i] = raft.Peer{ID: id, Address: addrs[i]}
	}

	hbInterval := electionTimeout / 4
	if hbInterval <= 0 {
		hbInterval = 50 * time.Millisecond
	}

	masters := make([]*phase6MasterNode, len(masterIDs))
	for i, id := range masterIDs {
		pair := pki.MasterCerts[id]
		srv, err := controlplane.New(controlplane.Config{
			NodeID:                id,
			Peers:                 peers,
			ListenAddr:            addrs[i],
			DataDir:               t.TempDir(),
			Strategy:              domain.StrategyBinPack,
			HeartbeatInterval:     350 * time.Millisecond,
			LeaseTTL:              leaseTTL,
			ReconcileInterval:     reconcileInterval,
			SnapshotThreshold:     64,
			RaftElectionTimeout:   electionTimeout,
			RaftHeartbeatInterval: hbInterval,
			TLS: &tlsx.Config{
				CAFile:            pki.CACertPath,
				CertFile:          pair.CertPath,
				KeyFile:           pair.KeyPath,
				RequireClientCert: true,
				AllowedClientOUs:  []string{tlsx.RoleMaster, tlsx.RoleAgent, tlsx.RoleCLI},
			},
		})
		if err != nil {
			for _, prev := range masters {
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
		go func(s *controlplane.Server, l net.Listener) {
			done <- s.ServeListener(ctx, l)
		}(srv, listeners[i])

		masters[i] = &phase6MasterNode{
			id:     id,
			addr:   addrs[i],
			lis:    listeners[i],
			srv:    srv,
			cancel: cancel,
			done:   done,
		}
	}

	c := &phase6HACluster{t: t, pki: pki, masters: masters, addrs: addrs}
	// 先注册 master 清理，后注册 worker 清理：t.Cleanup 按 LIFO 执行，确保所有模拟 Agent
	// 在控制面退出前先停掉心跳协程，避免退出窗口产生无意义的连接报错或竞态。
	t.Cleanup(func() {
		for _, m := range c.masters {
			if m != nil {
				m.stop()
			}
		}
	})
	return c
}

func (c *phase6HACluster) waitLeader(excludeID string, timeout time.Duration) *phase6MasterNode {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, m := range c.masters {
			if m == nil || m.stopped.Load() || m.id == excludeID {
				continue
			}
			if m.srv.RaftStatus().Role == raft.RoleLeader {
				return m
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	c.t.Fatalf("timed out waiting for raft leader (exclude=%s)", excludeID)
	return nil
}

func (c *phase6HACluster) aliveFollower(leaderID string) *phase6MasterNode {
	c.t.Helper()
	for _, m := range c.masters {
		if m != nil && !m.stopped.Load() && m.id != leaderID {
			return m
		}
	}
	c.t.Fatalf("no alive follower found (leader=%s)", leaderID)
	return nil
}

func (c *phase6HACluster) newCLIPool(addrs ...string) *apiv1.LeaderPool {
	c.t.Helper()
	targets := addrs
	if len(targets) == 0 {
		targets = c.addrs
	}
	pool, err := apiv1.NewLeaderPool(targets, &tlsx.Config{
		CAFile:   c.pki.CACertPath,
		CertFile: c.pki.CLICert.CertPath,
		KeyFile:  c.pki.CLICert.KeyPath,
	}, nil, nil)
	if err != nil {
		c.t.Fatalf("NewLeaderPool(cli): %v", err)
	}
	c.t.Cleanup(func() { _ = pool.Close() })
	return pool
}

type simContainerState struct {
	id    string
	epoch uint64
	spec  domain.ContainerSpec
	pid   int
}

// phase6SimWorker 模拟真实 mTLS Worker 节点：
// 1. 暴露受 OU=master 校验保护的 NodeAgentService 接收 DispatchContainer / StopContainer；
// 2. 使用节点专属 OU=agent 证书通过 LeaderPool 执行 RegisterNode 与定期 Heartbeat；
// 3. 本地维护 removedEpoch 防御旧 epoch 的乱序 Dispatch / DesiredAssignment 复活已删或已围栏容器。
type phase6SimWorker struct {
	nodeID  string
	addr    string
	labels  map[string]string
	readyFn func(domain.ContainerSpec) (bool, string)

	lis     net.Listener
	gs      *grpc.Server
	pool    *apiv1.LeaderPool
	cancel  context.CancelFunc
	hbNowCh chan struct{}
	wg      sync.WaitGroup

	mu           sync.Mutex
	local        map[string]simContainerState
	removedEpoch map[string]uint64
	nextPID      int
	stopped      bool
}

func (c *phase6HACluster) addWorker(nodeID string, labels map[string]string, capacity domain.ResourceSpec, readyFn func(domain.ContainerSpec) (bool, string)) *phase6SimWorker {
	c.t.Helper()
	pair, ok := c.pki.AgentCerts[nodeID]
	if !ok {
		c.t.Fatalf("missing agent cert for %s", nodeID)
	}
	agentServerOpt, err := tlsx.NewGRPCServerOption(tlsx.Config{
		CAFile:            c.pki.CACertPath,
		CertFile:          pair.CertPath,
		KeyFile:           pair.KeyPath,
		RequireClientCert: true,
		AllowedClientOUs:  []string{tlsx.RoleMaster},
	})
	if err != nil {
		c.t.Fatalf("agent server tls opt(%s): %v", nodeID, err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		c.t.Fatalf("listen worker %s: %v", nodeID, err)
	}
	pool, err := apiv1.NewLeaderPool(c.addrs, &tlsx.Config{
		CAFile:   c.pki.CACertPath,
		CertFile: pair.CertPath,
		KeyFile:  pair.KeyPath,
	}, nil, nil)
	if err != nil {
		_ = lis.Close()
		c.t.Fatalf("NewLeaderPool(agent %s): %v", nodeID, err)
	}
	if readyFn == nil {
		readyFn = func(domain.ContainerSpec) (bool, string) { return true, "ok" }
	}
	labelsCopy := make(map[string]string, len(labels))
	for k, v := range labels {
		labelsCopy[k] = v
	}

	w := &phase6SimWorker{
		nodeID:       nodeID,
		addr:         lis.Addr().String(),
		labels:       labelsCopy,
		readyFn:      readyFn,
		lis:          lis,
		pool:         pool,
		hbNowCh:      make(chan struct{}, 1),
		local:        make(map[string]simContainerState),
		removedEpoch: make(map[string]uint64),
		nextPID:      1000,
	}
	w.gs = apiv1.NewServer(agentServerOpt)
	apiv1.RegisterNodeAgentServiceServer(w.gs, w)
	go func() { _ = w.gs.Serve(lis) }()

	ctx, cancel := context.WithCancel(context.Background())
	w.cancel = cancel

	// 通过 LeaderPool 完成带自动重定向的节点注册，确保无论初始哪个 master 当选都能上线。
	var regErr error
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		rpcCtx, rpcCancel := context.WithTimeout(ctx, 2*time.Second)
		regErr = pool.Invoke(rpcCtx, true, func(callCtx context.Context, cc *grpc.ClientConn, setHT func(*metadata.MD, *metadata.MD) []grpc.CallOption) error {
			var hdr, trl metadata.MD
			_, e := apiv1.NewAgentControlServiceClient(cc).RegisterNode(callCtx, &apiv1.RegisterNodeReq{
				NodeID:         nodeID,
				Address:        w.addr,
				Capacity:       capacity,
				PortRangeStart: 20000,
				PortRangeEnd:   20100,
				Labels:         labelsCopy,
			}, setHT(&hdr, &trl)...)
			return e
		})
		rpcCancel()
		if regErr == nil {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if regErr != nil {
		w.stop()
		c.t.Fatalf("RegisterNode(%s) failed: %v", nodeID, regErr)
	}

	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		// 状态变化（Dispatch/Stop）通过 hbNowCh 立即触发上报；稳态心跳在上一轮返回后再等待 350ms，
		// 既避免低频轮询拖慢滚动升级收敛，又防止慢 fsync 盘上 ticker 积压引发连续背靠背心跳饿死 SetNodeTaints CAS。
		timer := time.NewTimer(350 * time.Millisecond)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				w.heartbeatOnce(ctx)
			case <-w.hbNowCh:
				w.heartbeatOnce(ctx)
			}
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(350 * time.Millisecond)
		}
	}()

	c.workers = append(c.workers, w)
	c.t.Cleanup(w.stop)
	return w
}

func (w *phase6SimWorker) stop() {
	w.mu.Lock()
	if w.stopped {
		w.mu.Unlock()
		return
	}
	w.stopped = true
	w.mu.Unlock()

	if w.cancel != nil {
		w.cancel()
	}
	w.wg.Wait()
	if w.pool != nil {
		_ = w.pool.Close()
	}
	if w.gs != nil {
		w.gs.Stop()
	}
	if w.lis != nil {
		_ = w.lis.Close()
	}
}

func (w *phase6SimWorker) upsertLocked(asgn apiv1.ContainerAssignment) {
	if asgn.ContainerID == "" || asgn.Epoch == 0 {
		return
	}
	if asgn.Epoch <= w.removedEpoch[asgn.ContainerID] {
		return
	}
	if cur, ok := w.local[asgn.ContainerID]; ok && asgn.Epoch <= cur.epoch {
		return
	}
	w.nextPID++
	w.local[asgn.ContainerID] = simContainerState{
		id:    asgn.ContainerID,
		epoch: asgn.Epoch,
		spec:  asgn.Spec,
		pid:   w.nextPID,
	}
}

func (w *phase6SimWorker) removeLocked(id string, epoch uint64) {
	if epoch > w.removedEpoch[id] {
		w.removedEpoch[id] = epoch
	}
	if cur, ok := w.local[id]; ok && cur.epoch <= epoch {
		delete(w.local, id)
	}
}

func (w *phase6SimWorker) heartbeatOnce(ctx context.Context) {
	w.mu.Lock()
	items := make([]simContainerState, 0, len(w.local))
	for _, st := range w.local {
		items = append(items, st)
	}
	w.mu.Unlock()

	reports := make([]apiv1.ContainerStatusReport, 0, len(items))
	for _, st := range items {
		ready, msg := w.readyFn(st.spec)
		reports = append(reports, apiv1.ContainerStatusReport{
			ContainerID:  st.id,
			Epoch:        st.epoch,
			ActualState:  domain.ActualRunning,
			Pid:          st.pid,
			Ready:        ready,
			ProbeMessage: msg,
		})
	}

	rpcCtx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	var resp *apiv1.HeartbeatResp
	err := w.pool.Invoke(rpcCtx, true, func(callCtx context.Context, cc *grpc.ClientConn, setHT func(*metadata.MD, *metadata.MD) []grpc.CallOption) error {
		var hdr, trl metadata.MD
		var e error
		resp, e = apiv1.NewAgentControlServiceClient(cc).Heartbeat(callCtx, &apiv1.HeartbeatReq{
			NodeID:     w.nodeID,
			Containers: reports,
		}, setHT(&hdr, &trl)...)
		return e
	})
	if err != nil || resp == nil {
		return
	}

	w.mu.Lock()
	for _, fs := range resp.FenceStops {
		w.removeLocked(fs.ContainerID, fs.Epoch)
	}
	for _, asgn := range resp.DesiredAssignments {
		w.upsertLocked(asgn)
	}
	w.mu.Unlock()
}

func (w *phase6SimWorker) triggerHeartbeat() {
	select {
	case w.hbNowCh <- struct{}{}:
	default:
	}
}

func (w *phase6SimWorker) DispatchContainer(_ context.Context, req *apiv1.DispatchReq) (*apiv1.AckResp, error) {
	w.mu.Lock()
	w.upsertLocked(req.Assignment)
	w.mu.Unlock()
	w.triggerHeartbeat()
	return &apiv1.AckResp{Accepted: true}, nil
}

func (w *phase6SimWorker) StopContainer(_ context.Context, req *apiv1.StopReq) (*apiv1.AckResp, error) {
	w.mu.Lock()
	w.removeLocked(req.ContainerID, req.Epoch)
	w.mu.Unlock()
	w.triggerHeartbeat()
	return &apiv1.AckResp{Accepted: true}, nil
}

func (w *phase6SimWorker) StreamLogs(*apiv1.StreamLogsReq, apiv1.NodeAgentService_StreamLogsServer) error {
	return status.Error(codes.Unimplemented, "unused in phase6 HA test")
}

func (w *phase6SimWorker) Exec(apiv1.NodeAgentService_ExecServer) error {
	return status.Error(codes.Unimplemented, "unused in phase6 HA test")
}

func (w *phase6SimWorker) GetStats(context.Context, *apiv1.GetStatsReq) (*apiv1.GetStatsResp, error) {
	return &apiv1.GetStatsResp{}, nil
}

func waitPhase6(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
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

func listPhase6DepContainers(t *testing.T, pool *apiv1.LeaderPool, depID string) []domain.ContainerRecord {
	t.Helper()
	var resp *apiv1.ListContainersResp
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err := pool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var e error
		resp, e = client.ListContainers(callCtx, &apiv1.ListContainersReq{}, opts...)
		return e
	})
	if err != nil {
		t.Fatalf("ListContainers failed: %v", err)
	}
	out := make([]domain.ContainerRecord, 0)
	for _, c := range resp.Containers {
		if c.DeploymentID == depID {
			out = append(out, c)
		}
	}
	return out
}

func listEventsByReason(pool *apiv1.LeaderPool, reason, resourceID string) ([]domain.EventRecord, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var resp *apiv1.ListEventsResp
	err := pool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var e error
		resp, e = client.ListEvents(callCtx, &apiv1.ListEventsReq{
			Reason:     reason,
			ResourceID: resourceID,
			Limit:      100,
		}, opts...)
		return e
	})
	if err != nil {
		return nil, err
	}
	return resp.Events, nil
}

func activeDeploymentContainers(items []domain.ContainerRecord) []domain.ContainerRecord {
	out := make([]domain.ContainerRecord, 0, len(items))
	for _, c := range items {
		if c.DesiredState != domain.DesiredDeleted {
			out = append(out, c)
		}
	}
	return out
}

func countReadyActive(items []domain.ContainerRecord) int {
	n := 0
	for _, c := range items {
		if c.DesiredState == domain.DesiredRunning && c.ActualState == domain.ActualRunning && c.Ready {
			n++
		}
	}
	return n
}

func assertDistinctNodes(t *testing.T, items []domain.ContainerRecord, wantCount int) {
	t.Helper()
	if len(items) != wantCount {
		t.Fatalf("expected %d containers, got %d: %+v", wantCount, len(items), items)
	}
	seen := make(map[string]string, len(items))
	for _, c := range items {
		if c.NodeID == "" {
			t.Fatalf("container %s is not bound to a node", c.ID)
		}
		if prev, dup := seen[c.NodeID]; dup {
			t.Fatalf("anti-affinity violated on node %s: %s and %s", c.NodeID, prev, c.ID)
		}
		seen[c.NodeID] = c.ID
	}
}

func int32Ptr(v int32) *int32 { return &v }
func int64Ptr(v int64) *int64 { return &v }

// TestPhase6HARollingUpgradeFailoverZeroDowntime 在真实 3 节点 Raft + 全链路 mTLS + 4 Worker 集群上验证：
// 1. 3 副本 + ContainerAntiAffinity(node) + MaxSurge=1, MaxUnavailable=0 全部落在 3 个不同节点并 Ready；
// 2. 更新至不可用 V2 时，V2 激增落到第 4 个节点，同时 3 个健康 V1 副本完全不被淘汰（AvailableReplicas == 3）；
// 3. 更新至 V3 并通过就绪门控把滚动停留在中途后强杀当前 Leader，新 Leader 当选后继续完成 V3 3/3 收敛且全程可用副本 >= 3；
// 4. 基于 ExpectedVersion CAS 回滚至 V1，旧版本锁返回 Aborted，正确版本锁回滚后稳定收敛回 V1。
func TestPhase6HARollingUpgradeFailoverZeroDowntime(t *testing.T) {
	const (
		leaseTTL        = 8 * time.Second
		reconcileTick   = 60 * time.Millisecond
		electionTimeout = 300 * time.Millisecond
	)
	workerIDs := []string{"node-1", "node-2", "node-3", "node-4"}
	cluster := newPhase6HACluster(t, workerIDs, leaseTTL, reconcileTick, electionTimeout)
	leader := cluster.waitLeader("", 10*time.Second)

	var v3Ready atomic.Bool
	readyFn := func(spec domain.ContainerSpec) (bool, string) {
		switch spec.Image {
		case "app:v2-broken":
			return false, "readiness probe failed"
		case "app:v3":
			if !v3Ready.Load() {
				return false, "waiting for leader failover gate"
			}
			return true, "ok"
		default:
			return true, "ok"
		}
	}

	cap := domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4096}
	cluster.addWorker("node-1", map[string]string{"zone": "a"}, cap, readyFn)
	cluster.addWorker("node-2", map[string]string{"zone": "a"}, cap, readyFn)
	cluster.addWorker("node-3", map[string]string{"zone": "b"}, cap, readyFn)
	cluster.addWorker("node-4", map[string]string{"zone": "b"}, cap, readyFn)

	// 故意将已知 Follower 排在首位，同时验证 CLI 证书（OU=cli）通过 LeaderPool 自动寻主重定向。
	follower := cluster.aliveFollower(leader.id)
	pool := cluster.newCLIPool(follower.addr, leader.addr, cluster.addrs[0], cluster.addrs[1], cluster.addrs[2])

	antiAff := &domain.AffinitySpec{
		ContainerAntiAffinity: &domain.ContainerAffinityRule{
			RequiredDuringScheduling: []domain.ContainerAffinityTerm{{
				TopologyKey:   "node",
				LabelSelector: domain.LabelSelector{MatchLabels: map[string]string{"app": "web-ha"}},
			}},
		},
	}
	baseTemplate := domain.ContainerSpec{
		Image:     "app:v1",
		Resources: domain.ResourceSpec{CPUMillis: 500, MemoryMB: 256, DiskMB: 512},
		Affinity:  antiAff,
	}

	ctx := context.Background()
	createResp, err := pool.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		IdempotencyKey: "phase6-ha-zero-downtime",
		Name:           "web-ha",
		Replicas:       3,
		Strategy: domain.DeploymentStrategy{
			Type: domain.StrategyRollingUpdate,
			RollingUpdate: &domain.RollingUpdateStrategy{
				MaxSurge:       int32Ptr(1),
				MaxUnavailable: int32Ptr(0),
			},
		},
		Template: baseTemplate,
	})
	if err != nil {
		t.Fatalf("CreateDeployment failed: %v", err)
	}
	depID := createResp.Deployment.ID
	rev1Hash := createResp.Deployment.SpecHash

	// 1. 等待 V1 在 3 个不同节点全部 Ready。
	waitPhase6(t, 10*time.Second, "V1 3/3 Ready on distinct nodes", func() bool {
		resp, err := pool.GetDeployment(ctx, &apiv1.GetDeploymentReq{ID: depID})
		if err != nil {
			return false
		}
		st := resp.Deployment.Status
		return st.ReadyReplicas == 3 && st.AvailableReplicas == 3 && st.UpdatedReplicas == 3 && st.UnavailableReplicas == 0
	})
	v1Active := activeDeploymentContainers(listPhase6DepContainers(t, pool, depID))
	assertDistinctNodes(t, v1Active, 3)

	// 在 V1 达成 3/3 Ready 后开启高频可用度采样器，从所有存活控制面状态机持续核验零中断不变量。
	sampleCtx, stopSampler := context.WithCancel(ctx)
	var (
		samplerWG  sync.WaitGroup
		minReadyMu sync.Mutex
		minReady   = 3
		minSeenAt  string
	)
	samplerWG.Add(1)
	go func() {
		defer samplerWG.Done()
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-sampleCtx.Done():
				return
			case <-ticker.C:
				var src *phase6MasterNode
				for _, m := range cluster.masters {
					if m != nil && !m.stopped.Load() && m.srv.RaftStatus().Role == raft.RoleLeader {
						src = m
						break
					}
				}
				if src == nil {
					continue
				}
				var depItems []domain.ContainerRecord
				for _, c := range src.srv.SnapshotContainers() {
					if c.DeploymentID == depID {
						depItems = append(depItems, c)
					}
				}
				ready := countReadyActive(depItems)
				minReadyMu.Lock()
				if ready < minReady {
					minReady = ready
					minSeenAt = fmt.Sprintf("leader=%s total=%d ready=%d", src.id, len(depItems), ready)
				}
				minReadyMu.Unlock()
			}
		}
	}()
	t.Cleanup(func() {
		stopSampler()
		samplerWG.Wait()
	})

	// 2. 更新至永远未就绪的坏版本 V2：必须只在第 4 个节点激增 1 个副本且维持 AvailableReplicas == 3。
	v2Tmpl := baseTemplate
	v2Tmpl.Image = "app:v2-broken"
	curDep, err := pool.GetDeployment(ctx, &apiv1.GetDeploymentReq{ID: depID})
	if err != nil {
		t.Fatalf("GetDeployment before V2 failed: %v", err)
	}
	v2Resp, err := pool.UpdateDeployment(ctx, &apiv1.UpdateDeploymentReq{
		ID:              depID,
		Template:        v2Tmpl,
		ChangeReason:    "rollout broken v2",
		ExpectedVersion: curDep.Deployment.Version,
	})
	if err != nil {
		t.Fatalf("UpdateDeployment V2 failed: %v", err)
	}
	if v2Resp.Deployment.CurrentRevision != 2 {
		t.Fatalf("expected revision 2, got %d", v2Resp.Deployment.CurrentRevision)
	}
	waitPhase6(t, 10*time.Second, "V2 surge replica on 4th node with 3 V1 still Available", func() bool {
		resp, err := pool.GetDeployment(ctx, &apiv1.GetDeploymentReq{ID: depID})
		if err != nil {
			return false
		}
		st := resp.Deployment.Status
		return st.ObservedRevision == 2 && st.Replicas == 4 && st.UpdatedReplicas == 1 && st.AvailableReplicas == 3 && st.ReadyReplicas == 3
	})
	v2Active := activeDeploymentContainers(listPhase6DepContainers(t, pool, depID))
	assertDistinctNodes(t, v2Active, 4)

	// 3. 更新至 V3（暂不放开 V3 就绪门控），确认 V2 被清理并出现 V3 #1 激增副本后立即杀掉活跃 Leader，
	// 确定性制造切主发生在滚动升级中途。
	v3Tmpl := baseTemplate
	v3Tmpl.Image = "app:v3"
	curDep, err = pool.GetDeployment(ctx, &apiv1.GetDeploymentReq{ID: depID})
	if err != nil {
		t.Fatalf("GetDeployment before V3 failed: %v", err)
	}
	v3Resp, err := pool.UpdateDeployment(ctx, &apiv1.UpdateDeploymentReq{
		ID:              depID,
		Template:        v3Tmpl,
		ChangeReason:    "rollout v3 across leader failover",
		ExpectedVersion: curDep.Deployment.Version,
	})
	if err != nil {
		t.Fatalf("UpdateDeployment V3 failed: %v", err)
	}
	if v3Resp.Deployment.CurrentRevision != 3 {
		t.Fatalf("expected revision 3, got %d", v3Resp.Deployment.CurrentRevision)
	}
	waitPhase6(t, 10*time.Second, "V3 #1 surge launched mid-rollout", func() bool {
		resp, err := pool.GetDeployment(ctx, &apiv1.GetDeploymentReq{ID: depID})
		if err != nil {
			return false
		}
		st := resp.Deployment.Status
		return st.ObservedRevision == 3 && st.UpdatedReplicas == 1 && st.AvailableReplicas == 3 && st.Replicas == 4
	})

	activeLeader := cluster.waitLeader("", 5*time.Second)
	oldLeaderID := activeLeader.id
	activeLeader.stop()
	newLeader := cluster.waitLeader(oldLeaderID, 10*time.Second)
	if newLeader.id == oldLeaderID {
		t.Fatalf("expected new leader distinct from stopped leader %s", oldLeaderID)
	}

	// 新 Leader 当选后先核验中途状态完整保留，再放开 V3 就绪门控驱动收敛。
	midResp, err := pool.GetDeployment(ctx, &apiv1.GetDeploymentReq{ID: depID})
	if err != nil {
		t.Fatalf("GetDeployment on new leader mid-rollout failed: %v", err)
	}
	if midResp.Deployment.Status.AvailableReplicas != 3 || midResp.Deployment.CurrentRevision != 3 {
		t.Fatalf("unexpected mid-rollout state on new leader: %+v", midResp.Deployment)
	}
	v3Ready.Store(true)

	waitPhase6(t, 15*time.Second, "V3 converged 3/3 Ready on new leader", func() bool {
		resp, err := pool.GetDeployment(ctx, &apiv1.GetDeploymentReq{ID: depID})
		if err != nil {
			return false
		}
		st := resp.Deployment.Status
		return st.ObservedRevision == 3 && st.Replicas == 3 && st.UpdatedReplicas == 3 && st.ReadyReplicas == 3 && st.AvailableReplicas == 3 && st.UnavailableReplicas == 0
	})
	v3Active := activeDeploymentContainers(listPhase6DepContainers(t, pool, depID))
	assertDistinctNodes(t, v3Active, 3)
	for _, c := range v3Active {
		if c.Spec.Image != "app:v3" {
			t.Fatalf("expected app:v3 after convergence, got %s (%s)", c.Spec.Image, c.ID)
		}
	}

	// 4. 基于 ExpectedVersion CAS 回滚 V3 -> V1：先验证过期版本号被 Aborted 拦截。
	stableDep, err := pool.GetDeployment(ctx, &apiv1.GetDeploymentReq{ID: depID})
	if err != nil {
		t.Fatalf("GetDeployment before rollback failed: %v", err)
	}
	if _, err := pool.RollbackDeployment(ctx, &apiv1.RollbackDeploymentReq{
		ID:              depID,
		Revision:        1,
		ExpectedVersion: stableDep.Deployment.Version - 1,
	}); status.Code(err) != codes.Aborted {
		t.Fatalf("expected Aborted on stale ExpectedVersion rollback, got %v", err)
	}
	rbResp, err := pool.RollbackDeployment(ctx, &apiv1.RollbackDeploymentReq{
		ID:              depID,
		Revision:        1,
		ExpectedVersion: stableDep.Deployment.Version,
	})
	if err != nil {
		t.Fatalf("RollbackDeployment to rev 1 failed: %v", err)
	}
	if rbResp.Deployment.CurrentRevision != 4 || rbResp.Deployment.SpecHash != rev1Hash {
		t.Fatalf("unexpected rollback record: rev=%d hash=%s (want rev=4 hash=%s)",
			rbResp.Deployment.CurrentRevision, rbResp.Deployment.SpecHash, rev1Hash)
	}
	waitPhase6(t, 15*time.Second, "rollback to V1 converged 3/3 Ready", func() bool {
		resp, err := pool.GetDeployment(ctx, &apiv1.GetDeploymentReq{ID: depID})
		if err != nil {
			return false
		}
		st := resp.Deployment.Status
		return st.ObservedRevision == 4 && st.Replicas == 3 && st.UpdatedReplicas == 3 && st.ReadyReplicas == 3 && st.AvailableReplicas == 3 && st.UnavailableReplicas == 0
	})
	rbActive := activeDeploymentContainers(listPhase6DepContainers(t, pool, depID))
	assertDistinctNodes(t, rbActive, 3)
	for _, c := range rbActive {
		if c.Spec.Image != "app:v1" || c.DeploymentSpecHash != rev1Hash {
			t.Fatalf("expected converged app:v1 replica after rollback, got %+v", c)
		}
	}

	stopSampler()
	samplerWG.Wait()
	minReadyMu.Lock()
	gotMinReady := minReady
	gotMinAt := minSeenAt
	minReadyMu.Unlock()
	if gotMinReady < 3 {
		t.Fatalf("zero-downtime invariant violated during rollout/failover/rollback: minReady=%d (%s)", gotMinReady, gotMinAt)
	}
}

// TestPhase6HATaintNoExecuteTolerationSurvivesLeaderFailover 验证：
// 1. 带有 TolerationSeconds=2 的 NoExecute 容忍容器被污点命中后持久化 TaintEvictAfter 并记录 TaintEvictScheduled；
// 2. 立即强杀活跃 Raft Leader 后，新 Leader 原样继承持久化截止时间（不重置时钟、不重复发射 TaintEvictScheduled）；
// 3. 到期后自动触发 TaintEvicted，迁移至干净节点且 PlacementEpoch 递增、TaintEvictAfter 清零。
func TestPhase6HATaintNoExecuteTolerationSurvivesLeaderFailover(t *testing.T) {
	const (
		leaseTTL        = 8 * time.Second
		reconcileTick   = 60 * time.Millisecond
		electionTimeout = 300 * time.Millisecond
	)
	workerIDs := []string{"node-1", "node-2", "node-3"}
	cluster := newPhase6HACluster(t, workerIDs, leaseTTL, reconcileTick, electionTimeout)
	cluster.waitLeader("", 10*time.Second)

	cap := domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4096}
	// 通过 preferred 节点亲和确定性优先落到 node-1，同时不绑死 PinnedNodeID 以允许到期迁移。
	cluster.addWorker("node-1", map[string]string{"role": "primary"}, cap, nil)
	cluster.addWorker("node-2", map[string]string{"role": "secondary"}, cap, nil)
	cluster.addWorker("node-3", map[string]string{"role": "secondary"}, cap, nil)

	pool := cluster.newCLIPool()
	ctx := context.Background()

	createResp, err := pool.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		IdempotencyKey: "phase6-ha-taint-failover",
		Name:           "drain-watch",
		Replicas:       1,
		Strategy:       domain.DeploymentStrategy{Type: domain.StrategyRollingUpdate},
		Template: domain.ContainerSpec{
			Image:     "app:taint",
			Resources: domain.ResourceSpec{CPUMillis: 500, MemoryMB: 256, DiskMB: 512},
			Affinity: &domain.AffinitySpec{
				NodeAffinity: &domain.NodeAffinitySpec{
					PreferredDuringScheduling: []domain.PreferredSchedulingTerm{{
						Weight: 100,
						Preference: domain.NodeSelectorTerm{
							MatchExpressions: []domain.LabelSelectorRequirement{{
								Key:      "role",
								Operator: domain.LabelOpIn,
								Values:   []string{"primary"},
							}},
						},
					}},
				},
			},
			Tolerations: []domain.Toleration{{
				Key:               "drain",
				Operator:          domain.TolerationOpEqual,
				Value:             "true",
				Effect:            domain.TaintEffectNoExecute,
				TolerationSeconds: int64Ptr(2),
			}},
		},
	})
	if err != nil {
		t.Fatalf("CreateDeployment failed: %v", err)
	}
	depID := createResp.Deployment.ID

	var (
		ctrID     string
		origEpoch uint64
	)
	waitPhase6(t, 10*time.Second, "workload Ready on node-1", func() bool {
		items := activeDeploymentContainers(listPhase6DepContainers(t, pool, depID))
		if len(items) != 1 {
			return false
		}
		c := items[0]
		if c.NodeID == "node-1" && c.ActualState == domain.ActualRunning && c.Ready {
			ctrID = c.ID
			origEpoch = c.PlacementEpoch
			return true
		}
		return false
	})

	// 按生产标准同时施加 drain=true:NoSchedule 与 drain=true:NoExecute：
	// - NoSchedule 不驱逐已在 node-1 运行的容器，但阻止到期驱逐后带 TolerationSeconds=2 的容器
	//   因 preferred 亲和或 node-1 词典序靠前而立即被重新调度回 node-1 造成驱逐活锁；
	// - NoExecute 负责持久化 TaintEvictAfter 并驱动宽限到期迁移。
	if _, err := pool.SetNodeTaints(ctx, &apiv1.SetNodeTaintsReq{
		NodeID: "node-1",
		Upsert: []domain.Taint{
			{Key: "drain", Value: "true", Effect: domain.TaintEffectNoSchedule},
			{Key: "drain", Value: "true", Effect: domain.TaintEffectNoExecute},
		},
	}); err != nil {
		t.Fatalf("SetNodeTaints(node-1) failed: %v", err)
	}

	var origDeadline time.Time
	waitPhase6(t, 5*time.Second, "TaintEvictAfter persisted and TaintEvictScheduled emitted", func() bool {
		var resp *apiv1.ContainerResp
		gCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		err := pool.CallControlPlane(gCtx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = client.GetContainer(callCtx, &apiv1.GetContainerReq{ID: ctrID}, opts...)
			return e
		})
		if err != nil || resp.Container.TaintEvictAfter == nil {
			return false
		}
		evs, evErr := listEventsByReason(pool, "TaintEvictScheduled", ctrID)
		if evErr != nil || len(evs) == 0 {
			return false
		}
		origDeadline = *resp.Container.TaintEvictAfter
		return true
	})

	// 立即切换 Leader，避免拖慢耗尽 2s 宽限窗口；随后核验新 Leader 原样延续 origDeadline。
	oldLeader := cluster.waitLeader("", 5*time.Second)
	oldLeaderID := oldLeader.id
	oldLeader.stop()
	cluster.waitLeader(oldLeaderID, 10*time.Second)

	if time.Now().UTC().Before(origDeadline) {
		var afterResp *apiv1.ContainerResp
		gCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		err := pool.CallControlPlane(gCtx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			afterResp, e = client.GetContainer(callCtx, &apiv1.GetContainerReq{ID: ctrID}, opts...)
			return e
		})
		cancel()
		if err != nil {
			t.Fatalf("GetContainer after leader failover failed: %v", err)
		}
		if afterResp.Container.NodeID == "node-1" {
			if afterResp.Container.TaintEvictAfter == nil || !afterResp.Container.TaintEvictAfter.Equal(origDeadline) {
				t.Fatalf("new leader did not preserve exact TaintEvictAfter: got=%v want=%v",
					afterResp.Container.TaintEvictAfter, origDeadline)
			}
			// 若仍距离截止点较远，确认未被提前驱逐。
			if time.Until(origDeadline) > 250*time.Millisecond && afterResp.Container.PlacementEpoch != origEpoch {
				t.Fatalf("container evicted prematurely before deadline: epoch=%d orig=%d remain=%s",
					afterResp.Container.PlacementEpoch, origEpoch, time.Until(origDeadline))
			}
		}
	}

	var migrated domain.ContainerRecord
	waitPhase6(t, 10*time.Second, "container evicted after deadline and Ready on clean node", func() bool {
		var resp *apiv1.ContainerResp
		gCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		err := pool.CallControlPlane(gCtx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = client.GetContainer(callCtx, &apiv1.GetContainerReq{ID: ctrID}, opts...)
			return e
		})
		if err != nil {
			return false
		}
		c := resp.Container
		if c.NodeID != "" && c.NodeID != "node-1" && c.ActualState == domain.ActualRunning && c.Ready {
			migrated = c
			return true
		}
		return false
	})

	if migrated.PlacementEpoch <= origEpoch {
		t.Fatalf("expected incremented PlacementEpoch after taint eviction: got=%d orig=%d",
			migrated.PlacementEpoch, origEpoch)
	}
	if migrated.TaintEvictAfter != nil {
		t.Fatalf("expected TaintEvictAfter cleared on migrated node, got %v", migrated.TaintEvictAfter)
	}

	schedEvs, err := listEventsByReason(pool, "TaintEvictScheduled", ctrID)
	if err != nil {
		t.Fatalf("ListEvents(TaintEvictScheduled) failed: %v", err)
	}
	if len(schedEvs) != 1 {
		t.Fatalf("expected exactly 1 TaintEvictScheduled event (clock must not reset on failover), got %d: %+v",
			len(schedEvs), schedEvs)
	}
	evictEvs, err := listEventsByReason(pool, "TaintEvicted", ctrID)
	if err != nil {
		t.Fatalf("ListEvents(TaintEvicted) failed: %v", err)
	}
	if len(evictEvs) == 0 {
		t.Fatalf("expected TaintEvicted event for %s", ctrID)
	}
	if evictEvs[0].NodeID != "node-1" {
		t.Fatalf("expected TaintEvicted recorded on node-1, got %+v", evictEvs[0])
	}
	if evictEvs[0].Timestamp.Before(origDeadline) {
		t.Fatalf("container evicted before persisted TaintEvictAfter deadline: ev=%s deadline=%s",
			evictEvs[0].Timestamp, origDeadline)
	}
}

func buildRailctlBinary(t *testing.T) string {
	t.Helper()
	wd, err := os.Getwd()
	if err != nil {
		t.Fatalf("os.Getwd: %v", err)
	}
	repoRoot := filepath.Clean(filepath.Join(wd, "..", ".."))
	binPath := filepath.Join(t.TempDir(), "railctl")
	cmd := exec.Command("go", "build", "-o", binPath, "./cmd/railctl")
	cmd.Dir = repoRoot
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go build railctl failed: %v\n%s", err, string(out))
	}
	return binPath
}

func runRailctlJSON(t *testing.T, bin string, masterList string, pki *tlsx.TestPKI, args []string, dst any) {
	t.Helper()
	fullArgs := append([]string{
		"-master", masterList,
		"-tls-ca", pki.CACertPath,
		"-tls-cert", pki.CLICert.CertPath,
		"-tls-key", pki.CLICert.KeyPath,
	}, args...)
	cmd := exec.Command(bin, fullArgs...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("railctl %s failed: %v\nstdout: %s\nstderr: %s",
			strings.Join(args, " "), err, stdout.String(), stderr.String())
	}
	if dst != nil {
		if err := json.Unmarshal(stdout.Bytes(), dst); err != nil {
			t.Fatalf("decode railctl %s json failed: %v\nraw: %s",
				strings.Join(args, " "), err, stdout.String())
		}
	}
}

func fetchWebUIOverview(t *testing.T, h http.Handler) webui.OverviewResponse {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/overview", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/overview status=%d body=%s", rec.Code, rec.Body.String())
	}
	var out webui.OverviewResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode /api/v1/overview json: %v", err)
	}
	return out
}

func fetchWebUIMetrics(t *testing.T, h http.Handler) string {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status=%d body=%s", rec.Code, rec.Body.String())
	}
	body, err := io.ReadAll(rec.Body)
	if err != nil {
		t.Fatalf("read /metrics body: %v", err)
	}
	return string(body)
}

// TestPhase6HANodeAffinityAndTaintCLIWorkflow 端到端串联真实 railctl 二进制（mTLS + 多主自动寻主）、
// 3 Worker MaxUnavailable=1 滚动升级保护、Scale 不递增 Revision、Pause/Resume、污点阻止无容忍节点亲和调度、
// Web UI Leader/Follower 只读视图与 /metrics 一致性，以及 DeleteDeployment 级联清理。
func TestPhase6HANodeAffinityAndTaintCLIWorkflow(t *testing.T) {
	const (
		leaseTTL        = 8 * time.Second
		reconcileTick   = 60 * time.Millisecond
		electionTimeout = 300 * time.Millisecond
	)
	railctlBin := buildRailctlBinary(t)

	workerIDs := []string{"node-1", "node-2", "node-3"}
	cluster := newPhase6HACluster(t, workerIDs, leaseTTL, reconcileTick, electionTimeout)
	leader := cluster.waitLeader("", 10*time.Second)
	follower := cluster.aliveFollower(leader.id)

	readyFn := func(spec domain.ContainerSpec) (bool, string) {
		if spec.Image == "app:v2-broken" {
			return false, "bad readiness"
		}
		return true, "ok"
	}
	cap := domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4096}
	cluster.addWorker("node-1", map[string]string{"zone": "a"}, cap, readyFn)
	cluster.addWorker("node-2", map[string]string{"zone": "a"}, cap, readyFn)
	cluster.addWorker("node-3", map[string]string{"zone": "b"}, cap, readyFn)

	// 故意将 Follower 放在 -master 首位，顺便验证真实 railctl 二进制在 mTLS 下的 LeaderHint 自动跳转。
	masterList := strings.Join([]string{follower.addr, leader.addr, cluster.addrs[0], cluster.addrs[1], cluster.addrs[2]}, ",")
	pool := cluster.newCLIPool()
	ctx := context.Background()

	// 1. 通过真实 railctl taint 给 node-3 打上 gpu=true:NoSchedule 污点。
	var taintedNode domain.NodeRecord
	runRailctlJSON(t, railctlBin, masterList, cluster.pki, []string{"taint", "node-3", "gpu=true:NoSchedule"}, &taintedNode)
	if len(taintedNode.Taints) != 1 || taintedNode.Taints[0].Key != "gpu" || taintedNode.Taints[0].Effect != domain.TaintEffectNoSchedule {
		t.Fatalf("unexpected tainted node-3: %+v", taintedNode)
	}

	// 验证未带容忍的 zone=b 单容器会被 node-3 污点阻止并保持 Pending，随后清理避免干扰看板汇总断言。
	var probeResp *apiv1.CreateContainerResp
	err := pool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var e error
		probeResp, e = client.CreateContainer(callCtx, &apiv1.CreateContainerReq{
			IdempotencyKey: "phase6-zone-b-probe",
			Name:           "zone-b-untolerated",
			Spec: domain.ContainerSpec{
				Image:     "app:probe",
				Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 128},
				Affinity: &domain.AffinitySpec{
					NodeAffinity: &domain.NodeAffinitySpec{
						RequiredDuringScheduling: []domain.NodeSelectorTerm{{
							MatchExpressions: []domain.LabelSelectorRequirement{{
								Key:      "zone",
								Operator: domain.LabelOpIn,
								Values:   []string{"b"},
							}},
						}},
					},
				},
			},
		}, opts...)
		return e
	})
	if err != nil {
		t.Fatalf("CreateContainer zone-b probe failed: %v", err)
	}
	if probeResp.Container.ActualState != domain.ActualPending || probeResp.Container.NodeID != "" {
		t.Fatalf("expected untolerated zone-b container to stay Pending, got %+v", probeResp.Container)
	}
	if err := pool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		_, e := client.DeleteContainer(callCtx, &apiv1.DeleteContainerReq{ID: probeResp.Container.ID}, opts...)
		return e
	}); err != nil {
		t.Fatalf("DeleteContainer zone-b probe failed: %v", err)
	}

	// 2. 通过 railctl deploy create 部署 3 副本（MaxSurge=0, MaxUnavailable=1）且容忍 gpu=true:NoSchedule。
	var createdDep domain.DeploymentRecord
	runRailctlJSON(t, railctlBin, masterList, cluster.pki, []string{
		"deploy", "create",
		"-name", "api",
		"-replicas", "3",
		"-strategy", "RollingUpdate",
		"-max-surge", "0",
		"-max-unavailable", "1",
		"-image", "app:v1",
		"-label", "tier=web",
		"-node-affinity", "zone In a,b",
		"-anti-affinity", "node:app=api",
		"-toleration", "gpu=true:NoSchedule",
	}, &createdDep)
	depID := createdDep.ID

	waitPhase6(t, 10*time.Second, "api V1 3/3 Ready on 3 distinct nodes", func() bool {
		resp, err := pool.GetDeployment(ctx, &apiv1.GetDeploymentReq{ID: "api"})
		if err != nil {
			return false
		}
		st := resp.Deployment.Status
		return st.Replicas == 3 && st.ReadyReplicas == 3 && st.UpdatedReplicas == 3 && st.UnavailableReplicas == 0
	})
	assertDistinctNodes(t, activeDeploymentContainers(listPhase6DepContainers(t, pool, depID)), 3)

	// 3. 3 Worker MaxUnavailable=1 滚动至坏版本 V2：必须仅替换 1 副本并保留 2 个 Ready V1（minAvailable=2）。
	var v2Dep domain.DeploymentRecord
	runRailctlJSON(t, railctlBin, masterList, cluster.pki, []string{
		"deploy", "update", "api", "-image", "app:v2-broken", "-change-reason", "bad v2",
	}, &v2Dep)
	if v2Dep.CurrentRevision != 2 {
		t.Fatalf("expected revision 2, got %d", v2Dep.CurrentRevision)
	}
	waitPhase6(t, 10*time.Second, "MaxUnavailable=1 rollout stalls at 1 unready V2 + 2 Ready V1", func() bool {
		resp, err := pool.GetDeployment(ctx, &apiv1.GetDeploymentReq{ID: depID})
		if err != nil {
			return false
		}
		st := resp.Deployment.Status
		return st.ObservedRevision == 2 && st.Replicas == 3 && st.UpdatedReplicas == 1 && st.ReadyReplicas == 2 && st.AvailableReplicas == 2 && st.UnavailableReplicas == 1
	})

	// 4. 更新至健康 V2 收敛 3/3 Ready（Revision=3）。
	var v3Dep domain.DeploymentRecord
	runRailctlJSON(t, railctlBin, masterList, cluster.pki, []string{
		"deploy", "update", "api", "-image", "app:v2", "-change-reason", "healthy v2",
	}, &v3Dep)
	if v3Dep.CurrentRevision != 3 {
		t.Fatalf("expected revision 3, got %d", v3Dep.CurrentRevision)
	}
	waitPhase6(t, 12*time.Second, "api healthy V2 3/3 Ready", func() bool {
		resp, err := pool.GetDeployment(ctx, &apiv1.GetDeploymentReq{ID: depID})
		if err != nil {
			return false
		}
		st := resp.Deployment.Status
		return st.ObservedRevision == 3 && st.Replicas == 3 && st.UpdatedReplicas == 3 && st.ReadyReplicas == 3 && st.AvailableReplicas == 3 && st.UnavailableReplicas == 0
	})

	// 5. Scale 缩容至 2 必须不递增 CurrentRevision。
	var scaledDep domain.DeploymentRecord
	runRailctlJSON(t, railctlBin, masterList, cluster.pki, []string{"deploy", "scale", "api", "-replicas", "2"}, &scaledDep)
	if scaledDep.CurrentRevision != 3 || scaledDep.Replicas != 2 {
		t.Fatalf("expected scale to keep CurrentRevision=3 and Replicas=2, got rev=%d replicas=%d",
			scaledDep.CurrentRevision, scaledDep.Replicas)
	}
	waitPhase6(t, 10*time.Second, "api scaled down to 2/2 Ready", func() bool {
		resp, err := pool.GetDeployment(ctx, &apiv1.GetDeploymentReq{ID: depID})
		if err != nil {
			return false
		}
		st := resp.Deployment.Status
		return st.Replicas == 2 && st.ReadyReplicas == 2 && st.UnavailableReplicas == 0
	})

	// 6. Pause 后扩至 3 副本应保持冻结不创建第 3 副本，Resume 后再收敛至 3/3 Ready。
	var pausedDep domain.DeploymentRecord
	runRailctlJSON(t, railctlBin, masterList, cluster.pki, []string{"deploy", "pause", "api"}, &pausedDep)
	if !pausedDep.Paused {
		t.Fatalf("expected Paused=true after deploy pause")
	}
	runRailctlJSON(t, railctlBin, masterList, cluster.pki, []string{"deploy", "scale", "api", "-replicas", "3"}, nil)
	// 等待若干对账周期确认暂停期间不会新建第 3 副本。
	time.Sleep(240 * time.Millisecond)
	whilePaused, err := pool.GetDeployment(ctx, &apiv1.GetDeploymentReq{ID: depID})
	if err != nil {
		t.Fatalf("GetDeployment while paused failed: %v", err)
	}
	if !whilePaused.Deployment.Paused || whilePaused.Deployment.Replicas != 3 || whilePaused.Deployment.Status.Replicas != 2 {
		t.Fatalf("expected paused deployment frozen at 2 actual replicas (desired=3), got %+v", whilePaused.Deployment)
	}

	var resumedDep domain.DeploymentRecord
	runRailctlJSON(t, railctlBin, masterList, cluster.pki, []string{"deploy", "resume", "api"}, &resumedDep)
	if resumedDep.Paused {
		t.Fatalf("expected Paused=false after deploy resume")
	}
	waitPhase6(t, 10*time.Second, "api resumed to 3/3 Ready", func() bool {
		resp, err := pool.GetDeployment(ctx, &apiv1.GetDeploymentReq{ID: depID})
		if err != nil {
			return false
		}
		st := resp.Deployment.Status
		return st.Replicas == 3 && st.ReadyReplicas == 3 && st.UpdatedReplicas == 3 && st.UnavailableReplicas == 0
	})

	// 核验 history 子命令包含完整的 1/2/3 修订记录。
	var hist []domain.DeploymentRevision
	runRailctlJSON(t, railctlBin, masterList, cluster.pki, []string{"deploy", "history", "api"}, &hist)
	if len(hist) != 3 {
		t.Fatalf("expected 3 revision entries in history, got %d: %+v", len(hist), hist)
	}

	// 7. 验证 Leader 与 Follower 上的只读 Web UI /api/v1/overview 与 /metrics 一致性。
	leaderHandler := webui.NewHandler(webui.NewControlPlaneAdapter(leader.srv))
	followerHandler := webui.NewHandler(webui.NewControlPlaneAdapter(follower.srv))

	leaderOverview := fetchWebUIOverview(t, leaderHandler)
	if leaderOverview.Summary.DeploymentsTotal != 1 || len(leaderOverview.Deployments) != 1 {
		t.Fatalf("unexpected leader overview deployments: summary=%+v len=%d",
			leaderOverview.Summary, len(leaderOverview.Deployments))
	}
	ld := leaderOverview.Deployments[0]
	if ld.ID != depID || ld.Name != "api" || ld.Replicas != 3 || ld.Status.ReadyReplicas != 3 || ld.Status.UpdatedReplicas != 3 {
		t.Fatalf("unexpected leader deployment snapshot: %+v", ld)
	}
	foundTaint := false
	for _, n := range leaderOverview.Nodes {
		if n.ID == "node-3" && len(n.Taints) == 1 && n.Taints[0].Key == "gpu" && n.Taints[0].Value == "true" && n.Taints[0].Effect == domain.TaintEffectNoSchedule {
			foundTaint = true
		}
	}
	if !foundTaint {
		t.Fatalf("expected node-3 gpu=true:NoSchedule taint in leader overview nodes: %+v", leaderOverview.Nodes)
	}

	waitPhase6(t, 5*time.Second, "follower webui overview replicated", func() bool {
		fo := fetchWebUIOverview(t, followerHandler)
		if fo.Summary.DeploymentsTotal != 1 || len(fo.Deployments) != 1 {
			return false
		}
		fd := fo.Deployments[0]
		return fd.ID == depID && fd.CurrentRevision == 3 && fd.Status.ReadyReplicas == 3 && fd.Status.UpdatedReplicas == 3
	})

	metrics := fetchWebUIMetrics(t, leaderHandler)
	wantLines := []string{
		"rail_deployments_total 1",
		fmt.Sprintf("rail_deployment_replicas_desired{deployment_id=\"%s\",name=\"api\"} 3", depID),
		fmt.Sprintf("rail_deployment_replicas_ready{deployment_id=\"%s\",name=\"api\"} 3", depID),
		fmt.Sprintf("rail_deployment_replicas_updated{deployment_id=\"%s\",name=\"api\"} 3", depID),
	}
	for _, line := range wantLines {
		if !strings.Contains(metrics, line) {
			t.Fatalf("missing metric line %q in /metrics:\n%s", line, metrics)
		}
	}

	// 8. 移除 node-3 污点并级联删除 api Deployment，验证所有托管容器与指标全部归零。
	var untaintedNode domain.NodeRecord
	runRailctlJSON(t, railctlBin, masterList, cluster.pki, []string{"taint", "node-3", "gpu:NoSchedule-"}, &untaintedNode)
	if len(untaintedNode.Taints) != 0 {
		t.Fatalf("expected node-3 taints cleared, got %+v", untaintedNode.Taints)
	}

	runRailctlJSON(t, railctlBin, masterList, cluster.pki, []string{"deploy", "delete", "api"}, nil)
	waitPhase6(t, 12*time.Second, "deployment and managed containers cascade deleted", func() bool {
		listResp, err := pool.ListDeployments(ctx, &apiv1.ListDeploymentsReq{})
		if err != nil || len(listResp.Deployments) != 0 {
			return false
		}
		return len(listPhase6DepContainers(t, pool, depID)) == 0
	})

	afterOverview := fetchWebUIOverview(t, leaderHandler)
	if afterOverview.Summary.DeploymentsTotal != 0 || len(afterOverview.Deployments) != 0 {
		t.Fatalf("expected 0 deployments in overview after delete, got %+v", afterOverview.Deployments)
	}
	afterMetrics := fetchWebUIMetrics(t, leaderHandler)
	if !strings.Contains(afterMetrics, "rail_deployments_total 0") {
		t.Fatalf("expected rail_deployments_total 0 after delete, got:\n%s", afterMetrics)
	}
}

// TestHeartbeatNeverStarvesAdminNodeMutations 验证 3 节点 Raft + mTLS 集群下高频心跳持续冲刷时，
// 10 个并发 SetNodeTaints(ExpectedVersion=0) 与 DrainNode/UncordonNode 运维写不会遭遇 Aborted 饥饿，
// 且所有污点变更均能完整收敛、租约版本 LeaseVersion 与管理版本 Version 保持解耦。
func TestHeartbeatNeverStarvesAdminNodeMutations(t *testing.T) {
	cluster := newPhase6HACluster(t, []string{"node-1"}, 5*time.Second, 200*time.Millisecond, 300*time.Millisecond)
	_ = cluster.waitLeader("", 5*time.Second)

	// 创建携带 node-1 OU=agent 证书的直连心跳池，以高于常规频率持续发送 Heartbeat 制造极高租约写压力。
	pair := cluster.pki.AgentCerts["node-1"]
	agentPool, err := apiv1.NewLeaderPool(cluster.addrs, &tlsx.Config{
		CAFile:   cluster.pki.CACertPath,
		CertFile: pair.CertPath,
		KeyFile:  pair.KeyPath,
	}, nil, nil)
	if err != nil {
		t.Fatalf("NewLeaderPool(agent): %v", err)
	}
	t.Cleanup(func() { _ = agentPool.Close() })

	ctx := context.Background()
	regErr := agentPool.Invoke(ctx, true, func(callCtx context.Context, cc *grpc.ClientConn, setHT func(*metadata.MD, *metadata.MD) []grpc.CallOption) error {
		var hdr, trl metadata.MD
		_, e := apiv1.NewAgentControlServiceClient(cc).RegisterNode(callCtx, &apiv1.RegisterNodeReq{
			NodeID:         "node-1",
			Address:        "127.0.0.1:29001",
			Capacity:       domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4096},
			PortRangeStart: 20000,
			PortRangeEnd:   20100,
		}, setHT(&hdr, &trl)...)
		return e
	})
	if regErr != nil {
		t.Fatalf("RegisterNode node-1 failed: %v", regErr)
	}

	hbCtx, hbCancel := context.WithCancel(context.Background())
	var hbCount atomic.Int64
	var hbErrMu sync.Mutex
	var hbErrs []error
	var hbWG sync.WaitGroup
	hbWG.Add(1)
	go func() {
		defer hbWG.Done()
		for {
			if hbCtx.Err() != nil {
				return
			}
			// 单次超时与集群 LeaseTTL(5s) 对齐，避免 -race 下并发 Raft fsync 排队超过 1s 误报 DeadlineExceeded。
			callCtx, cancel := context.WithTimeout(hbCtx, 5*time.Second)
			err := agentPool.Invoke(callCtx, true, func(c context.Context, cc *grpc.ClientConn, setHT func(*metadata.MD, *metadata.MD) []grpc.CallOption) error {
				var hdr, trl metadata.MD
				_, e := apiv1.NewAgentControlServiceClient(cc).Heartbeat(c, &apiv1.HeartbeatReq{
					NodeID: "node-1",
				}, setHT(&hdr, &trl)...)
				return e
			})
			cancel()
			if err == nil {
				hbCount.Add(1)
			} else if hbCtx.Err() == nil {
				// 切主期间允许瞬态 not leader / Unavailable，其余持久错误必须记录并在收尾时失败。
				st, ok := status.FromError(err)
				isNotLeader := ok && st.Code() == codes.FailedPrecondition && strings.Contains(st.Message(), "not leader")
				isUnavailable := ok && st.Code() == codes.Unavailable
				if !isNotLeader && !isUnavailable {
					hbErrMu.Lock()
					hbErrs = append(hbErrs, fmt.Errorf("heartbeat failed (code=%s): %w", status.Code(err), err))
					hbErrMu.Unlock()
				}
			}
			// 保持 1ms 极短间隔持续施压，复现旧版共用 Version 时的 CAS 饥饿窗口。
			select {
			case <-hbCtx.Done():
				return
			case <-time.After(time.Millisecond):
			}
		}
	}()
	defer func() {
		hbCancel()
		hbWG.Wait()
	}()

	// 等待高频心跳至少成功提交数次，确保测试开始时已处于持续竞争状态。
	waitPhase6(t, 3*time.Second, "rapid heartbeat loop active", func() bool {
		return hbCount.Load() >= 5
	})

	cliPool := cluster.newCLIPool()
	var beforeNode domain.NodeRecord
	var listResp *apiv1.ListNodesResp
	err = cliPool.Invoke(ctx, false, func(callCtx context.Context, cc *grpc.ClientConn, setHT func(*metadata.MD, *metadata.MD) []grpc.CallOption) error {
		var hdr, trl metadata.MD
		var e error
		listResp, e = apiv1.NewControlPlaneServiceClient(cc).ListNodes(callCtx, &apiv1.ListNodesReq{}, setHT(&hdr, &trl)...)
		return e
	})
	if err != nil || listResp == nil || len(listResp.Nodes) != 1 {
		t.Fatalf("ListNodes before mutations failed: nodes=%+v err=%v", listResp, err)
	}
	beforeNode = listResp.Nodes[0]

	const taintWorkers = 10
	errCh := make(chan error, taintWorkers+2)
	var wg sync.WaitGroup

	// 10 个并发 SetNodeTaints(ExpectedVersion=0) 分别写入独立 key，验证零 Aborted 且无丢写。
	for i := 0; i < taintWorkers; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			key := fmt.Sprintf("k-%d", i)
			val := fmt.Sprintf("v-%d", i)
			callErr := cliPool.Invoke(ctx, true, func(callCtx context.Context, cc *grpc.ClientConn, setHT func(*metadata.MD, *metadata.MD) []grpc.CallOption) error {
				var hdr, trl metadata.MD
				_, e := apiv1.NewControlPlaneServiceClient(cc).SetNodeTaints(callCtx, &apiv1.SetNodeTaintsReq{
					NodeID: "node-1",
					Upsert: []domain.Taint{{Key: key, Value: val, Effect: domain.TaintEffectNoSchedule}},
				}, setHT(&hdr, &trl)...)
				return e
			})
			if callErr != nil {
				errCh <- fmt.Errorf("SetNodeTaints(%s) failed (code=%s): %w", key, status.Code(callErr), callErr)
			}
		}()
	}

	// 并发穿插 DrainNode 与 UncordonNode，验证所有管理面写之间也能经退避重试收敛成功。
	wg.Add(1)
	go func() {
		defer wg.Done()
		if callErr := cliPool.Invoke(ctx, true, func(callCtx context.Context, cc *grpc.ClientConn, setHT func(*metadata.MD, *metadata.MD) []grpc.CallOption) error {
			var hdr, trl metadata.MD
			_, e := apiv1.NewControlPlaneServiceClient(cc).DrainNode(callCtx, &apiv1.DrainNodeReq{NodeID: "node-1"}, setHT(&hdr, &trl)...)
			return e
		}); callErr != nil {
			errCh <- fmt.Errorf("DrainNode failed (code=%s): %w", status.Code(callErr), callErr)
		}
		if callErr := cliPool.Invoke(ctx, true, func(callCtx context.Context, cc *grpc.ClientConn, setHT func(*metadata.MD, *metadata.MD) []grpc.CallOption) error {
			var hdr, trl metadata.MD
			_, e := apiv1.NewControlPlaneServiceClient(cc).UncordonNode(callCtx, &apiv1.UncordonNodeReq{NodeID: "node-1"}, setHT(&hdr, &trl)...)
			return e
		}); callErr != nil {
			errCh <- fmt.Errorf("UncordonNode failed (code=%s): %w", status.Code(callErr), callErr)
		}
	}()

	wg.Wait()
	close(errCh)

	// 确认 12 个管理面写全部结束后，高频心跳协程仍能继续推进提交，再停止心跳循环。
	hbAfterAdmin := hbCount.Load()
	waitPhase6(t, 3*time.Second, "heartbeat advances after admin mutations", func() bool {
		return hbCount.Load() > hbAfterAdmin
	})

	hbCancel()
	hbWG.Wait()

	hbErrMu.Lock()
	gotHBErrs := append([]error(nil), hbErrs...)
	hbErrMu.Unlock()
	if len(gotHBErrs) > 0 {
		t.Fatalf("unexpected permanent heartbeat errors (hb=%d): %v", hbCount.Load(), gotHBErrs)
	}

	var errs []error
	for e := range errCh {
		errs = append(errs, e)
	}
	if len(errs) > 0 {
		t.Fatalf("expected 0 errors (0 Aborted) under rapid heartbeats (hb=%d), got %v", hbCount.Load(), errs)
	}

	var afterResp *apiv1.ListNodesResp
	err = cliPool.Invoke(ctx, false, func(callCtx context.Context, cc *grpc.ClientConn, setHT func(*metadata.MD, *metadata.MD) []grpc.CallOption) error {
		var hdr, trl metadata.MD
		var e error
		afterResp, e = apiv1.NewControlPlaneServiceClient(cc).ListNodes(callCtx, &apiv1.ListNodesReq{}, setHT(&hdr, &trl)...)
		return e
	})
	if err != nil || afterResp == nil || len(afterResp.Nodes) != 1 {
		t.Fatalf("ListNodes after mutations failed: nodes=%+v err=%v", afterResp, err)
	}
	afterNode := afterResp.Nodes[0]
	if len(afterNode.Taints) != taintWorkers {
		t.Fatalf("expected %d distinct taints persisted without lost updates, got %d: %+v",
			taintWorkers, len(afterNode.Taints), afterNode.Taints)
	}
	taintMap := make(map[string]string, len(afterNode.Taints))
	for _, tk := range afterNode.Taints {
		taintMap[tk.Key] = tk.Value
	}
	for i := 0; i < taintWorkers; i++ {
		wantK := fmt.Sprintf("k-%d", i)
		wantV := fmt.Sprintf("v-%d", i)
		if gotV, ok := taintMap[wantK]; !ok || gotV != wantV {
			t.Fatalf("missing or mismatched taint %s=%s in %+v", wantK, wantV, afterNode.Taints)
		}
	}
	wantVersion := beforeNode.Version + uint64(taintWorkers+2)
	if afterNode.Version != wantVersion {
		t.Fatalf("expected exact admin Version=%d (before=%d + %d mutations, zero heartbeat bumps), got %d",
			wantVersion, beforeNode.Version, taintWorkers+2, afterNode.Version)
	}
	if afterNode.LeaseVersion <= beforeNode.LeaseVersion {
		t.Fatalf("expected LeaseVersion (%d) > before LeaseVersion (%d) after %d heartbeats",
			afterNode.LeaseVersion, beforeNode.LeaseVersion, hbCount.Load())
	}
	if afterNode.Draining {
		t.Fatalf("expected node Draining=false after DrainNode+UncordonNode, got %+v", afterNode)
	}
}
