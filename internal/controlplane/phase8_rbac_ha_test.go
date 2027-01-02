package controlplane_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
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

// 本文件独立使用 package controlplane_test：
// 1. 直接挂载 internal/webui.NewControlPlaneAdapter 避免与 internal/controlplane 循环依赖；
// 2. 独立构建 3 节点 Raft + mTLS + RBAC 夹具，不改动 phase6_ha_test.go。

type phase8MasterNode struct {
	id      string
	addr    string
	lis     net.Listener
	srv     *controlplane.Server
	cancel  context.CancelFunc
	done    chan error
	stopped atomic.Bool
}

func (n *phase8MasterNode) stop() {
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

type phase8SimContainer struct {
	id    string
	epoch uint64
	spec  domain.ContainerSpec
	pid   int
}

// phase8SimWorker 模拟启用全链路 mTLS 的 Worker Agent：
// 除注册与心跳上报外，还实现 StreamLogs / Exec 并记录调用次数，用于断言越权请求绝不会穿透至 Agent。
type phase8SimWorker struct {
	nodeID    string
	addr      string
	lis       net.Listener
	gs        *grpc.Server
	pool      *apiv1.LeaderPool
	cancel    context.CancelFunc
	hbNowCh   chan struct{}
	wg        sync.WaitGroup
	execCalls atomic.Int32
	logCalls  atomic.Int32

	mu           sync.Mutex
	local        map[string]phase8SimContainer
	removedEpoch map[string]uint64
	nextPID      int
	stopped      bool
}

func (w *phase8SimWorker) stop() {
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

func (w *phase8SimWorker) upsertLocked(asgn apiv1.ContainerAssignment) {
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
	w.local[asgn.ContainerID] = phase8SimContainer{
		id:    asgn.ContainerID,
		epoch: asgn.Epoch,
		spec:  asgn.Spec,
		pid:   w.nextPID,
	}
}

func (w *phase8SimWorker) removeLocked(id string, epoch uint64) {
	if epoch > w.removedEpoch[id] {
		w.removedEpoch[id] = epoch
	}
	if cur, ok := w.local[id]; ok && cur.epoch <= epoch {
		delete(w.local, id)
	}
}

func (w *phase8SimWorker) heartbeatOnce(ctx context.Context) {
	w.mu.Lock()
	items := make([]phase8SimContainer, 0, len(w.local))
	for _, st := range w.local {
		items = append(items, st)
	}
	w.mu.Unlock()

	reports := make([]apiv1.ContainerStatusReport, 0, len(items))
	for _, st := range items {
		reports = append(reports, apiv1.ContainerStatusReport{
			ContainerID:  st.id,
			Epoch:        st.epoch,
			ActualState:  domain.ActualRunning,
			Pid:          st.pid,
			Ready:        true,
			ProbeMessage: "ok",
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

func (w *phase8SimWorker) triggerHeartbeat() {
	select {
	case w.hbNowCh <- struct{}{}:
	default:
	}
}

func (w *phase8SimWorker) DispatchContainer(_ context.Context, req *apiv1.DispatchReq) (*apiv1.AckResp, error) {
	w.mu.Lock()
	w.upsertLocked(req.Assignment)
	w.mu.Unlock()
	w.triggerHeartbeat()
	return &apiv1.AckResp{Accepted: true}, nil
}

func (w *phase8SimWorker) StopContainer(_ context.Context, req *apiv1.StopReq) (*apiv1.AckResp, error) {
	w.mu.Lock()
	w.removeLocked(req.ContainerID, req.Epoch)
	w.mu.Unlock()
	w.triggerHeartbeat()
	return &apiv1.AckResp{Accepted: true}, nil
}

func (w *phase8SimWorker) StreamLogs(req *apiv1.StreamLogsReq, stream apiv1.NodeAgentService_StreamLogsServer) error {
	w.logCalls.Add(1)
	return stream.Send(&apiv1.LogEntry{
		Timestamp: time.Now().UTC(),
		Stream:    "stdout",
		Line:      "log:" + req.ContainerID,
	})
}

func (w *phase8SimWorker) Exec(stream apiv1.NodeAgentService_ExecServer) error {
	w.execCalls.Add(1)
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	if err := stream.Send(&apiv1.ExecFrame{
		Stream: "stdout",
		Data:   []byte("exec:" + first.Init.ContainerID),
	}); err != nil {
		return err
	}
	return stream.Send(&apiv1.ExecFrame{Exited: true, ExitCode: 0})
}

func (w *phase8SimWorker) GetStats(context.Context, *apiv1.GetStatsReq) (*apiv1.GetStatsResp, error) {
	return &apiv1.GetStatsResp{}, nil
}

type phase8HACluster struct {
	t       *testing.T
	pki     *tlsx.TestPKI
	masters []*phase8MasterNode
	addrs   []string
	workers []*phase8SimWorker
}

func newPhase8HACluster(t *testing.T, workerIDs []string, rbacCfg controlplane.RBACConfig) *phase8HACluster {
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

	masters := make([]*phase8MasterNode, len(masterIDs))
	for i, id := range masterIDs {
		pair := pki.MasterCerts[id]
		srv, err := controlplane.New(controlplane.Config{
			NodeID:                id,
			Peers:                 peers,
			ListenAddr:            addrs[i],
			DataDir:               t.TempDir(),
			Strategy:              domain.StrategySpread,
			HeartbeatInterval:     250 * time.Millisecond,
			LeaseTTL:              8 * time.Second,
			ReconcileInterval:     60 * time.Millisecond,
			SnapshotThreshold:     64,
			RaftElectionTimeout:   300 * time.Millisecond,
			RaftHeartbeatInterval: 75 * time.Millisecond,
			TLS: &tlsx.Config{
				CAFile:            pki.CACertPath,
				CertFile:          pair.CertPath,
				KeyFile:           pair.KeyPath,
				RequireClientCert: true,
				AllowedClientOUs:  []string{tlsx.RoleMaster, tlsx.RoleAgent, tlsx.RoleCLI},
			},
			RBAC: rbacCfg,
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
			t.Fatalf("controlplane.New(%s): %v", id, err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func(s *controlplane.Server, l net.Listener) {
			done <- s.ServeListener(ctx, l)
		}(srv, listeners[i])
		masters[i] = &phase8MasterNode{
			id:     id,
			addr:   addrs[i],
			lis:    listeners[i],
			srv:    srv,
			cancel: cancel,
			done:   done,
		}
	}

	c := &phase8HACluster{t: t, pki: pki, masters: masters, addrs: addrs}
	// 先注册 master 清理，后注册 worker 清理，利用 t.Cleanup LIFO 确保模拟 Agent 先停心跳。
	t.Cleanup(func() {
		for _, m := range c.masters {
			if m != nil {
				m.stop()
			}
		}
	})
	return c
}

func (c *phase8HACluster) waitLeader(excludeID string, timeout time.Duration) *phase8MasterNode {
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

func (c *phase8HACluster) aliveFollower(leaderID string) *phase8MasterNode {
	c.t.Helper()
	for _, m := range c.masters {
		if m != nil && !m.stopped.Load() && m.id != leaderID {
			return m
		}
	}
	c.t.Fatalf("no alive follower found (leader=%s)", leaderID)
	return nil
}

func (c *phase8HACluster) newTenantPool(certPath, keyPath string, addrs ...string) *apiv1.LeaderPool {
	c.t.Helper()
	targets := addrs
	if len(targets) == 0 {
		targets = c.addrs
	}
	pool, err := apiv1.NewLeaderPool(targets, &tlsx.Config{
		CAFile:   c.pki.CACertPath,
		CertFile: certPath,
		KeyFile:  keyPath,
	}, nil, nil)
	if err != nil {
		c.t.Fatalf("NewLeaderPool: %v", err)
	}
	c.t.Cleanup(func() { _ = pool.Close() })
	return pool
}

func (c *phase8HACluster) addWorker(nodeID string, capacity domain.ResourceSpec) *phase8SimWorker {
	c.t.Helper()
	pair := c.pki.AgentCerts[nodeID]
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

	w := &phase8SimWorker{
		nodeID:       nodeID,
		addr:         lis.Addr().String(),
		lis:          lis,
		pool:         pool,
		hbNowCh:      make(chan struct{}, 1),
		local:        make(map[string]phase8SimContainer),
		removedEpoch: make(map[string]uint64),
		nextPID:      2000,
	}
	w.gs = apiv1.NewServer(agentServerOpt)
	apiv1.RegisterNodeAgentServiceServer(w.gs, w)
	go func() { _ = w.gs.Serve(lis) }()

	ctx, cancel := context.WithCancel(context.Background())
	w.cancel = cancel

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
				PortRangeStart: 22000,
				PortRangeEnd:   22100,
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
		c.t.Fatalf("RegisterNode(%s): %v", nodeID, regErr)
	}

	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		timer := time.NewTimer(200 * time.Millisecond)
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
			timer.Reset(200 * time.Millisecond)
		}
	}()

	c.workers = append(c.workers, w)
	c.t.Cleanup(w.stop)
	return w
}

func (c *phase8HACluster) totalAgentCalls() (execCalls, logCalls int32) {
	for _, w := range c.workers {
		execCalls += w.execCalls.Load()
		logCalls += w.logCalls.Load()
	}
	return execCalls, logCalls
}

func waitPhase8(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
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

func assertPhase8GRPCCode(t *testing.T, err error, want codes.Code, label string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected gRPC code %s, got nil", label, want)
	}
	if got := status.Code(err); got != want {
		t.Fatalf("%s: expected gRPC code %s, got %s (err=%v)", label, want, got, err)
	}
}

func fetchPhase8Overview(t *testing.T, baseURL, ns string) webui.OverviewResponse {
	t.Helper()
	resp, err := http.Get(baseURL + "/api/v1/overview?namespace=" + ns)
	if err != nil {
		t.Fatalf("GET overview(%s): %v", ns, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("GET overview(%s) status=%d body=%s", ns, resp.StatusCode, string(body))
	}
	var out webui.OverviewResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		t.Fatalf("decode overview(%s): %v", ns, err)
	}
	return out
}

func assertOverviewIsolated(t *testing.T, nodeLabel string, ov webui.OverviewResponse, wantNS string, wantDeps []string, wantCtrCount int, mustContainCtrID string) {
	t.Helper()
	// Namespaces 列表始终反映全量命名空间以驱动前端筛选下拉框。
	nsNames := make([]string, 0, len(ov.Namespaces))
	for _, n := range ov.Namespaces {
		nsNames = append(nsNames, n.Name)
	}
	for _, want := range []string{domain.DefaultNamespace, "team-a", "team-b"} {
		if !slices.Contains(nsNames, want) {
			t.Fatalf("%s overview(ns=%s) missing namespace %q in %v", nodeLabel, wantNS, want, nsNames)
		}
	}

	gotDeps := make([]string, 0, len(ov.Deployments))
	for _, d := range ov.Deployments {
		if domain.NormalizeNamespace(d.Namespace) != wantNS {
			t.Fatalf("%s overview(ns=%s) leaked deployment %s in ns=%s", nodeLabel, wantNS, d.Name, d.Namespace)
		}
		gotDeps = append(gotDeps, d.Name)
	}
	slices.Sort(gotDeps)
	wantDepsSorted := slices.Clone(wantDeps)
	slices.Sort(wantDepsSorted)
	if !slices.Equal(gotDeps, wantDepsSorted) {
		t.Fatalf("%s overview(ns=%s) deployments=%v, want %v", nodeLabel, wantNS, gotDeps, wantDepsSorted)
	}

	if len(ov.Containers) != wantCtrCount {
		t.Fatalf("%s overview(ns=%s) containers=%d, want %d (%+v)", nodeLabel, wantNS, len(ov.Containers), wantCtrCount, ov.Containers)
	}
	foundCtr := mustContainCtrID == ""
	for _, c := range ov.Containers {
		if domain.NormalizeNamespace(c.Namespace) != wantNS {
			t.Fatalf("%s overview(ns=%s) leaked container %s in ns=%s", nodeLabel, wantNS, c.ID, c.Namespace)
		}
		if c.ID == mustContainCtrID {
			foundCtr = true
		}
	}
	if !foundCtr {
		t.Fatalf("%s overview(ns=%s) missing expected container %s", nodeLabel, wantNS, mustContainCtrID)
	}

	// 事件接口采用精确 namespace 过滤，不得混入空 Namespace 的集群事件或其他租户事件。
	if len(ov.Events) == 0 {
		t.Fatalf("%s overview(ns=%s) returned 0 events", nodeLabel, wantNS)
	}
	for _, ev := range ov.Events {
		if ev.Namespace != wantNS {
			t.Fatalf("%s overview(ns=%s) leaked event %+v", nodeLabel, wantNS, ev)
		}
	}
}

func assertAliceDeniedCrossTenantAndCluster(
	t *testing.T,
	ctx context.Context,
	alicePool *apiv1.LeaderPool,
	cluster *phase8HACluster,
	bobDepID, bobCtrID string,
) {
	t.Helper()
	execBefore, logBefore := cluster.totalAgentCalls()

	for _, tc := range []struct {
		ns   string
		want codes.Code
	}{
		{"team-b", codes.PermissionDenied},
		{"team-a", codes.NotFound},
		{"", codes.PermissionDenied},
	} {
		_, err := alicePool.GetDeployment(ctx, &apiv1.GetDeploymentReq{Namespace: tc.ns, ID: bobDepID})
		assertPhase8GRPCCode(t, err, tc.want, "alice GetDeployment bobDepID ns="+tc.ns)

		err = alicePool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			_, e := client.GetContainer(callCtx, &apiv1.GetContainerReq{Namespace: tc.ns, ID: bobCtrID}, opts...)
			return e
		})
		assertPhase8GRPCCode(t, err, tc.want, "alice GetContainer bobCtrID ns="+tc.ns)
	}
	_, err := alicePool.GetDeployment(ctx, &apiv1.GetDeploymentReq{Namespace: "team-b", ID: "web"})
	assertPhase8GRPCCode(t, err, codes.PermissionDenied, "alice GetDeployment team-b/web")
	_, err = alicePool.DeleteDeployment(ctx, &apiv1.DeleteDeploymentReq{Namespace: "team-b", ID: bobDepID})
	assertPhase8GRPCCode(t, err, codes.PermissionDenied, "alice DeleteDeployment bobDepID")

	for _, tc := range []struct {
		ns   string
		want codes.Code
	}{
		{"team-b", codes.PermissionDenied},
		{"team-a", codes.NotFound},
	} {
		err = alicePool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			stream, e := client.StreamContainerLogs(callCtx, &apiv1.StreamLogsReq{ContainerID: bobCtrID, Namespace: tc.ns}, opts...)
			if e != nil {
				return e
			}
			_, e = stream.Recv()
			return e
		})
		assertPhase8GRPCCode(t, err, tc.want, "alice StreamContainerLogs bobCtrID ns="+tc.ns)

		err = alicePool.CallControlPlane(ctx, false, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			stream, e := client.ExecContainer(callCtx, opts...)
			if e != nil {
				return e
			}
			if se := stream.Send(&apiv1.ExecFrame{
				Init:       &apiv1.ExecInit{ContainerID: bobCtrID, Namespace: tc.ns, Command: []string{"id"}},
				CloseStdin: true,
			}); se != nil && !errors.Is(se, io.EOF) {
				return se
			}
			_, e = stream.Recv()
			return e
		})
		assertPhase8GRPCCode(t, err, tc.want, "alice ExecContainer bobCtrID ns="+tc.ns)
	}

	err = alicePool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		_, e := client.DrainNode(callCtx, &apiv1.DrainNodeReq{NodeID: "node-1"}, opts...)
		return e
	})
	assertPhase8GRPCCode(t, err, codes.PermissionDenied, "alice DrainNode")
	_, err = alicePool.SetNodeTaints(ctx, &apiv1.SetNodeTaintsReq{
		NodeID: "node-1",
		Upsert: []domain.Taint{{Key: "k", Effect: domain.TaintEffectNoSchedule}},
	})
	assertPhase8GRPCCode(t, err, codes.PermissionDenied, "alice SetNodeTaints")
	_, err = alicePool.CreateNamespace(ctx, &apiv1.CreateNamespaceReq{Name: "team-c"})
	assertPhase8GRPCCode(t, err, codes.PermissionDenied, "alice CreateNamespace")

	execAfter, logAfter := cluster.totalAgentCalls()
	if execAfter != execBefore || logAfter != logBefore {
		t.Fatalf("denied tenant requests reached worker agent: exec=%d->%d logs=%d->%d",
			execBefore, execAfter, logBefore, logAfter)
	}
}

// TestPhase8HAMultiTenantRBACAndFailover 在真实 3 节点 Raft + 全链路 mTLS + 2 Worker 集群上验证：
//  1. admin/alice/bob 租户证书绑定（O=groups, OU=cli）与跨租户同名 Deployment("web") 并存；
//  2. 租户内 Exec / StreamLogs / GetDeployment 正常，跨租户与集群级 RPC 全部 PermissionDenied 且零穿透至 Agent；
//  3. HardQuota（MaxDeployments / MaxContainers）准确触发 ResourceExhausted 并在释放后恢复可用；
//  4. Leader 与已复制 Follower 上的 WebUI /api/v1/overview?namespace=... 与 /metrics 严格隔离；
//  5. 强杀活跃 Raft Leader 并完成切主后，RBAC 规则、配额与非空 DeleteNamespace 守卫均完整生效，
//     清理 team-a 全部工作负载后 DeleteNamespace("team-a") 成功且 team-b 业务不受影响。
func TestPhase8HAMultiTenantRBACAndFailover(t *testing.T) {
	cluster := newPhase8HACluster(t, []string{"node-1", "node-2"}, controlplane.RBACConfig{
		Enabled:                true,
		BootstrapClusterAdmins: []string{"cluster-admin"},
	})
	leader := cluster.waitLeader("", 10*time.Second)
	follower := cluster.aliveFollower(leader.id)

	cap := domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4096}
	cluster.addWorker("node-1", cap)
	cluster.addWorker("node-2", cap)

	// admin 的 O 为 nil，仅依赖 CN="cluster-admin" 命中 BootstrapClusterAdmins 白名单。
	adminCert, adminKey := tlsx.IssueTenantTestCert(t, cluster.pki, "cluster-admin", nil, []string{tlsx.RoleCLI})
	aliceCert, aliceKey := tlsx.IssueTenantTestCert(t, cluster.pki, "alice", []string{"team-a"}, []string{tlsx.RoleCLI})
	bobCert, bobKey := tlsx.IssueTenantTestCert(t, cluster.pki, "bob", []string{"team-b"}, []string{tlsx.RoleCLI})

	// 故意将已知 Follower 排在地址首位，一并验证 LeaderPool 自动重定向寻主。
	orderedAddrs := []string{follower.addr, leader.addr, cluster.addrs[0], cluster.addrs[1], cluster.addrs[2]}
	adminPool := cluster.newTenantPool(adminCert, adminKey, orderedAddrs...)
	alicePool := cluster.newTenantPool(aliceCert, aliceKey, orderedAddrs...)
	bobPool := cluster.newTenantPool(bobCert, bobKey, orderedAddrs...)

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	// 1. admin 创建 team-a / team-b 命名空间硬配额及租户 Role / RoleBinding。
	if _, err := adminPool.CreateNamespace(ctx, &apiv1.CreateNamespaceReq{
		IdempotencyKey: "ha-ns-team-a",
		Name:           "team-a",
		HardQuota: &domain.ResourceQuotaSpec{
			CPUMillis:      1000,
			MemoryMB:       1024,
			MaxContainers:  3,
			MaxDeployments: 2,
		},
	}); err != nil {
		t.Fatalf("CreateNamespace team-a: %v", err)
	}
	if _, err := adminPool.CreateNamespace(ctx, &apiv1.CreateNamespaceReq{
		IdempotencyKey: "ha-ns-team-b",
		Name:           "team-b",
		HardQuota: &domain.ResourceQuotaSpec{
			MaxContainers: 2,
		},
	}); err != nil {
		t.Fatalf("CreateNamespace team-b: %v", err)
	}

	setupTenantRBAC := func(ns, group string) {
		t.Helper()
		roleResp, err := adminPool.ApplyRole(ctx, &apiv1.ApplyRoleReq{
			Role: domain.RoleRecord{
				Namespace: ns,
				Name:      "tenant-dev",
				Rules: []domain.PolicyRule{{
					Resources: []string{
						domain.ResourceContainers,
						domain.ResourceDeployments,
						domain.ResourceEvents,
						domain.ResourceStats,
						domain.ResourceContainersExec,
						domain.ResourceContainersLogs,
					},
					Verbs: []string{domain.VerbWildcard},
				}},
			},
		})
		if err != nil {
			t.Fatalf("ApplyRole(%s): %v", ns, err)
		}
		if _, err := adminPool.ApplyRoleBinding(ctx, &apiv1.ApplyRoleBindingReq{
			RoleBinding: domain.RoleBindingRecord{
				Namespace: ns,
				Name:      "tenant-dev-binding",
				RoleRef:   roleResp.Role.ID,
				Subjects:  []domain.SubjectRef{{Kind: domain.SubjectGroup, Name: group}},
			},
		}); err != nil {
			t.Fatalf("ApplyRoleBinding(%s): %v", ns, err)
		}
	}
	setupTenantRBAC("team-a", "team-a")
	setupTenantRBAC("team-b", "team-b")

	// 2. alice 与 bob 并发在各自命名空间创建同名 "web" Deployment，验证跨租户同名隔离共存。
	webSpecA := domain.ContainerSpec{
		Image:     "app:team-a",
		Resources: domain.ResourceSpec{CPUMillis: 300, MemoryMB: 256, DiskMB: 100},
	}
	webSpecB := domain.ContainerSpec{
		Image:     "app:team-b",
		Resources: domain.ResourceSpec{CPUMillis: 300, MemoryMB: 256, DiskMB: 100},
	}
	var (
		aliceDepResp, bobDepResp *apiv1.DeploymentResp
		aliceDepErr, bobDepErr   error
		createWG                 sync.WaitGroup
	)
	createWG.Add(2)
	go func() {
		defer createWG.Done()
		aliceDepResp, aliceDepErr = alicePool.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
			IdempotencyKey: "team-a-web-idem",
			Namespace:      "team-a",
			Name:           "web",
			Replicas:       1,
			Template:       webSpecA,
		})
	}()
	go func() {
		defer createWG.Done()
		bobDepResp, bobDepErr = bobPool.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
			IdempotencyKey: "team-b-web-idem",
			Namespace:      "team-b",
			Name:           "web",
			Replicas:       1,
			Template:       webSpecB,
		})
	}()
	createWG.Wait()
	if aliceDepErr != nil || bobDepErr != nil {
		t.Fatalf("concurrent CreateDeployment web failed: alice=%v bob=%v", aliceDepErr, bobDepErr)
	}
	aliceDepID := aliceDepResp.Deployment.ID
	bobDepID := bobDepResp.Deployment.ID
	if aliceDepID == bobDepID {
		t.Fatalf("expected distinct IDs for team-a/web and team-b/web, got %s", aliceDepID)
	}

	waitPhase8(t, 10*time.Second, "both team-a/web and team-b/web Ready", func() bool {
		a, errA := alicePool.GetDeployment(ctx, &apiv1.GetDeploymentReq{Namespace: "team-a", ID: "web"})
		b, errB := bobPool.GetDeployment(ctx, &apiv1.GetDeploymentReq{Namespace: "team-b", ID: "web"})
		return errA == nil && errB == nil &&
			a.Deployment.ID == aliceDepID && b.Deployment.ID == bobDepID &&
			a.Deployment.Status.ReadyReplicas == 1 && b.Deployment.Status.ReadyReplicas == 1
	})

	findDepContainer := func(pool *apiv1.LeaderPool, ns, depID string) string {
		t.Helper()
		var resp *apiv1.ListContainersResp
		err := pool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = client.ListContainers(callCtx, &apiv1.ListContainersReq{Namespace: ns}, opts...)
			return e
		})
		if err != nil {
			t.Fatalf("ListContainers(%s): %v", ns, err)
		}
		for _, c := range resp.Containers {
			if c.DeploymentID == depID && c.DesiredState != domain.DesiredDeleted {
				return c.ID
			}
		}
		t.Fatalf("container for deployment %s/%s not found", ns, depID)
		return ""
	}
	aliceCtrID := findDepContainer(alicePool, "team-a", aliceDepID)
	bobCtrID := findDepContainer(bobPool, "team-b", bobDepID)

	// 3. 验证租户内 Exec / StreamLogs 正常，而越权访问 team-b 与集群操作均被拦截且不穿透至 Agent。
	if err := alicePool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		stream, e := client.StreamContainerLogs(callCtx, &apiv1.StreamLogsReq{ContainerID: aliceCtrID, Namespace: "team-a"}, opts...)
		if e != nil {
			return e
		}
		entry, e := stream.Recv()
		if e != nil {
			return e
		}
		if entry.Line != "log:"+aliceCtrID {
			return fmt.Errorf("unexpected log line %q", entry.Line)
		}
		return nil
	}); err != nil {
		t.Fatalf("alice StreamContainerLogs team-a failed: %v", err)
	}
	if err := alicePool.CallControlPlane(ctx, false, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		stream, e := client.ExecContainer(callCtx, opts...)
		if e != nil {
			return e
		}
		if e := stream.Send(&apiv1.ExecFrame{
			Init:       &apiv1.ExecInit{ContainerID: aliceCtrID, Namespace: "team-a", Command: []string{"echo", "ok"}},
			CloseStdin: true,
		}); e != nil {
			return e
		}
		frame, e := stream.Recv()
		if e != nil {
			return e
		}
		if string(frame.Data) != "exec:"+aliceCtrID {
			return fmt.Errorf("unexpected exec frame %q", string(frame.Data))
		}
		return nil
	}); err != nil {
		t.Fatalf("alice ExecContainer team-a failed: %v", err)
	}
	assertAliceDeniedCrossTenantAndCluster(t, ctx, alicePool, cluster, bobDepID, bobCtrID)

	// 4. 验证 team-a HardQuota（MaxDeployments=2, MaxContainers=3）触发 ResourceExhausted 且释放后可恢复创建。
	apiDepResp, err := alicePool.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		IdempotencyKey: "team-a-api-idem",
		Namespace:      "team-a",
		Name:           "api",
		Replicas:       1,
		Template:       webSpecA,
	})
	if err != nil {
		t.Fatalf("alice CreateDeployment team-a/api: %v", err)
	}
	apiDepID := apiDepResp.Deployment.ID
	waitPhase8(t, 10*time.Second, "team-a/api replica created and Ready", func() bool {
		resp, err := alicePool.GetDeployment(ctx, &apiv1.GetDeploymentReq{Namespace: "team-a", ID: apiDepID})
		return err == nil && resp.Deployment.Status.ReadyReplicas == 1
	})
	_, err = alicePool.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		IdempotencyKey: "team-a-extra-idem",
		Namespace:      "team-a",
		Name:           "extra",
		Replicas:       0,
		Template:       webSpecA,
	})
	assertPhase8GRPCCode(t, err, codes.ResourceExhausted, "team-a MaxDeployments=2 exceeded")

	var ctr3ID string
	if err := alicePool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		resp, e := client.CreateContainer(callCtx, &apiv1.CreateContainerReq{
			IdempotencyKey: "team-a-ctr3-idem",
			Namespace:      "team-a",
			Name:           "ctr-3",
			Spec: domain.ContainerSpec{
				Image:     "app:ctr",
				Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 100},
			},
		}, opts...)
		if e != nil {
			return e
		}
		ctr3ID = resp.Container.ID
		return nil
	}); err != nil {
		t.Fatalf("alice CreateContainer ctr-3: %v", err)
	}
	err = alicePool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		_, e := client.CreateContainer(callCtx, &apiv1.CreateContainerReq{
			IdempotencyKey: "team-a-ctr4-idem",
			Namespace:      "team-a",
			Name:           "ctr-4",
			Spec: domain.ContainerSpec{
				Image:     "app:ctr",
				Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 100},
			},
		}, opts...)
		return e
	})
	assertPhase8GRPCCode(t, err, codes.ResourceExhausted, "team-a MaxContainers=3 exceeded")

	// 删除并等待 ctr-3 终结，验证释放配额后重新创建成功。
	if err := alicePool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		_, e := client.DeleteContainer(callCtx, &apiv1.DeleteContainerReq{Namespace: "team-a", ID: ctr3ID}, opts...)
		return e
	}); err != nil {
		t.Fatalf("alice DeleteContainer ctr-3: %v", err)
	}
	waitPhase8(t, 10*time.Second, "ctr-3 finalized", func() bool {
		var resp *apiv1.ListContainersResp
		err := alicePool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = client.ListContainers(callCtx, &apiv1.ListContainersReq{Namespace: "team-a"}, opts...)
			return e
		})
		if err != nil {
			return false
		}
		for _, c := range resp.Containers {
			if c.ID == ctr3ID {
				return false
			}
		}
		return true
	})
	var ctr3bID string
	if err := alicePool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		resp, e := client.CreateContainer(callCtx, &apiv1.CreateContainerReq{
			IdempotencyKey: "team-a-ctr3b-idem",
			Namespace:      "team-a",
			Name:           "ctr-3b",
			Spec: domain.ContainerSpec{
				Image:     "app:ctr",
				Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 100},
			},
		}, opts...)
		if e != nil {
			return e
		}
		ctr3bID = resp.Container.ID
		return nil
	}); err != nil {
		t.Fatalf("alice CreateContainer ctr-3b after freeing quota: %v", err)
	}

	// 5. 等待 Follower 复制追平后校验 Leader 与 Follower 的只读 WebUI 租户隔离及指标输出。
	waitPhase8(t, 10*time.Second, "follower replicated phase8 namespaces/deployments/containers", func() bool {
		return len(follower.srv.SnapshotNamespaces()) == 3 &&
			len(follower.srv.SnapshotDeployments()) == 3 &&
			len(follower.srv.SnapshotContainers()) == 4
	})
	leaderWeb := httptest.NewServer(webui.NewHandler(webui.NewControlPlaneAdapter(leader.srv)))
	followerWeb := httptest.NewServer(webui.NewHandler(webui.NewControlPlaneAdapter(follower.srv)))
	t.Cleanup(func() {
		leaderWeb.Close()
		followerWeb.Close()
	})

	for _, pair := range []struct {
		label string
		url   string
	}{
		{label: "leader", url: leaderWeb.URL},
		{label: "follower", url: followerWeb.URL},
	} {
		ovA := fetchPhase8Overview(t, pair.url, "team-a")
		assertOverviewIsolated(t, pair.label, ovA, "team-a", []string{"api", "web"}, 3, ctr3bID)
		ovB := fetchPhase8Overview(t, pair.url, "team-b")
		assertOverviewIsolated(t, pair.label, ovB, "team-b", []string{"web"}, 1, bobCtrID)
	}
	metricsResp, err := http.Get(followerWeb.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET follower /metrics: %v", err)
	}
	metricsBody, _ := io.ReadAll(metricsResp.Body)
	metricsResp.Body.Close()
	if metricsResp.StatusCode != http.StatusOK {
		t.Fatalf("follower /metrics status=%d", metricsResp.StatusCode)
	}
	metricsText := string(metricsBody)
	for _, want := range []string{
		"rail_namespaces_total 3",
		`rail_namespace_deployments_total{namespace="team-a"} 2`,
		`rail_namespace_deployments_total{namespace="team-b"} 1`,
	} {
		if !strings.Contains(metricsText, want) {
			t.Fatalf("follower /metrics missing %q", want)
		}
	}

	// 6. 强杀活跃 Leader 并等待新 Leader 当选，验证 RBAC 策略、配额与非空 DeleteNamespace 守卫均持久化生效。
	activeLeader := cluster.waitLeader("", 5*time.Second)
	oldLeaderID := activeLeader.id
	activeLeader.stop()
	newLeader := cluster.waitLeader(oldLeaderID, 10*time.Second)
	if newLeader.id == oldLeaderID {
		t.Fatalf("expected failover to a different leader than %s", oldLeaderID)
	}
	waitPhase8(t, 10*time.Second, "new leader serving replicated namespace state", func() bool {
		_, e := adminPool.GetNamespace(ctx, &apiv1.GetNamespaceReq{Name: "team-a"})
		return e == nil
	})

	assertAliceDeniedCrossTenantAndCluster(t, ctx, alicePool, cluster, bobDepID, bobCtrID)

	_, err = alicePool.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		IdempotencyKey: "team-a-post-failover-dep",
		Namespace:      "team-a",
		Name:           "post-failover",
		Replicas:       0,
		Template:       webSpecA,
	})
	assertPhase8GRPCCode(t, err, codes.ResourceExhausted, "post-failover MaxDeployments=2 exceeded")
	err = alicePool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		_, e := client.CreateContainer(callCtx, &apiv1.CreateContainerReq{
			IdempotencyKey: "team-a-post-failover-ctr",
			Namespace:      "team-a",
			Name:           "post-failover-ctr",
			Spec: domain.ContainerSpec{
				Image:     "app:ctr",
				Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 100},
			},
		}, opts...)
		return e
	})
	assertPhase8GRPCCode(t, err, codes.ResourceExhausted, "post-failover MaxContainers=3 exceeded")

	// 工作负载尚未清空时 DeleteNamespace 必须返回 FailedPrecondition。
	_, err = adminPool.DeleteNamespace(ctx, &apiv1.DeleteNamespaceReq{Name: "team-a"})
	assertPhase8GRPCCode(t, err, codes.FailedPrecondition, "DeleteNamespace team-a with active workloads")

	// 级联删除 team-a 全部 Deployment 与独立容器，等待完全终结后再删命名空间。
	if _, err := alicePool.DeleteDeployment(ctx, &apiv1.DeleteDeploymentReq{Namespace: "team-a", ID: aliceDepID}); err != nil {
		t.Fatalf("alice DeleteDeployment team-a/web: %v", err)
	}
	if _, err := alicePool.DeleteDeployment(ctx, &apiv1.DeleteDeploymentReq{Namespace: "team-a", ID: apiDepID}); err != nil {
		t.Fatalf("alice DeleteDeployment team-a/api: %v", err)
	}
	if err := alicePool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		_, e := client.DeleteContainer(callCtx, &apiv1.DeleteContainerReq{Namespace: "team-a", ID: ctr3bID}, opts...)
		return e
	}); err != nil {
		t.Fatalf("alice DeleteContainer ctr-3b: %v", err)
	}
	waitPhase8(t, 15*time.Second, "team-a workloads completely finalized", func() bool {
		deps, errD := alicePool.ListDeployments(ctx, &apiv1.ListDeploymentsReq{Namespace: "team-a"})
		if errD != nil || len(deps.Deployments) != 0 {
			return false
		}
		var ctrs *apiv1.ListContainersResp
		errC := alicePool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			ctrs, e = client.ListContainers(callCtx, &apiv1.ListContainersReq{Namespace: "team-a"}, opts...)
			return e
		})
		return errC == nil && len(ctrs.Containers) == 0
	})

	if _, err := adminPool.DeleteNamespace(ctx, &apiv1.DeleteNamespaceReq{Name: "team-a"}); err != nil {
		t.Fatalf("admin DeleteNamespace empty team-a after failover: %v", err)
	}
	_, err = adminPool.GetNamespace(ctx, &apiv1.GetNamespaceReq{Name: "team-a"})
	assertPhase8GRPCCode(t, err, codes.NotFound, "GetNamespace deleted team-a")

	// 确认 team-b 的同名 Deployment 与运行中容器完好无损。
	bobCheck, err := bobPool.GetDeployment(ctx, &apiv1.GetDeploymentReq{Namespace: "team-b", ID: "web"})
	if err != nil {
		t.Fatalf("bob GetDeployment team-b/web after team-a delete: %v", err)
	}
	if bobCheck.Deployment.ID != bobDepID || bobCheck.Deployment.Status.ReadyReplicas != 1 {
		t.Fatalf("unexpected team-b/web state after team-a delete: %+v", bobCheck.Deployment)
	}
}
