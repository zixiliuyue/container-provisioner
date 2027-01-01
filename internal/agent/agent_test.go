package agent_test

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"syscall"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/agent"
	"github.com/zixiliuyue/container-provisioner/internal/controlplane"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/runtime"
	"github.com/zixiliuyue/container-provisioner/internal/runtime/proc"
	"github.com/zixiliuyue/container-provisioner/internal/runtime/sim"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

const testBufSize = 1024 * 1024

// fakeMaster 模拟 AgentControlService，用于精确控制 HeartbeatResp 中的期望分配与 FenceStops，
// 并记录节点每次上报的容器状态历史及注册/注销调用。
type fakeMaster struct {
	mu sync.Mutex

	hbInterval time.Duration
	leaseTTL   time.Duration

	registered    []*apiv1.RegisterNodeReq
	deregistered  []*apiv1.DeregisterNodeReq
	heartbeats    []*apiv1.HeartbeatReq
	desired       []apiv1.ContainerAssignment
	pendingFences []apiv1.FenceStop

	deregisterCh chan string
	invalidState string
}

func newFakeMaster(hbInterval time.Duration) *fakeMaster {
	return &fakeMaster{
		hbInterval:   hbInterval,
		leaseTTL:     5 * time.Second,
		deregisterCh: make(chan string, 8),
	}
}

func (m *fakeMaster) RegisterNode(_ context.Context, req *apiv1.RegisterNodeReq) (*apiv1.RegisterNodeResp, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.registered = append(m.registered, req)
	return &apiv1.RegisterNodeResp{
		Node: domain.NodeRecord{
			ID:           req.NodeID,
			Address:      req.Address,
			Connectivity: domain.NodeReady,
			Capacity:     req.Capacity,
			Labels:       req.Labels,
		},
		HeartbeatIntervalMs: m.hbInterval.Milliseconds(),
		LeaseTTLMs:          m.leaseTTL.Milliseconds(),
	}, nil
}

func (m *fakeMaster) Heartbeat(_ context.Context, req *apiv1.HeartbeatReq) (*apiv1.HeartbeatResp, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	cpReq := &apiv1.HeartbeatReq{
		NodeID:     req.NodeID,
		Containers: append([]apiv1.ContainerStatusReport(nil), req.Containers...),
	}
	m.heartbeats = append(m.heartbeats, cpReq)
	for _, rep := range req.Containers {
		// ControlPlane 明确拒绝空状态或 ActualPending，在假 Master 中主动断言防止漏网。
		if rep.ActualState == "" || rep.ActualState == domain.ActualPending {
			m.invalidState = string(rep.ActualState)
		}
	}

	desiredCopy := append([]apiv1.ContainerAssignment(nil), m.desired...)
	fences := m.pendingFences
	m.pendingFences = nil

	return &apiv1.HeartbeatResp{
		DesiredAssignments: desiredCopy,
		FenceStops:         fences,
		LeaseExpiresAt:     time.Now().UTC().Add(m.leaseTTL),
	}, nil
}

func (m *fakeMaster) DeregisterNode(_ context.Context, req *apiv1.DeregisterNodeReq) (*apiv1.DeregisterNodeResp, error) {
	m.mu.Lock()
	m.deregistered = append(m.deregistered, req)
	m.mu.Unlock()
	select {
	case m.deregisterCh <- req.NodeID:
	default:
	}
	return &apiv1.DeregisterNodeResp{Accepted: true}, nil
}

func (m *fakeMaster) setDesired(assignments ...apiv1.ContainerAssignment) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.desired = append([]apiv1.ContainerAssignment(nil), assignments...)
}

func (m *fakeMaster) queueFences(fences ...apiv1.FenceStop) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.pendingFences = append(m.pendingFences, fences...)
}

func (m *fakeMaster) latestReport(containerID string) (apiv1.ContainerStatusReport, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := len(m.heartbeats) - 1; i >= 0; i-- {
		for _, rep := range m.heartbeats[i].Containers {
			if rep.ContainerID == containerID {
				return rep, true
			}
		}
	}
	return apiv1.ContainerStatusReport{}, false
}

func (m *fakeMaster) hasReportedState(containerID string, state domain.ActualState) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, hb := range m.heartbeats {
		for _, rep := range hb.Containers {
			if rep.ContainerID == containerID && rep.ActualState == state {
				return true
			}
		}
	}
	return false
}

func (m *fakeMaster) latestHeartbeatContains(containerID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.heartbeats) == 0 {
		return false
	}
	last := m.heartbeats[len(m.heartbeats)-1]
	for _, rep := range last.Containers {
		if rep.ContainerID == containerID {
			return true
		}
	}
	return false
}

func (m *fakeMaster) heartbeatCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.heartbeats)
}

func (m *fakeMaster) firstRegister() (*apiv1.RegisterNodeReq, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.registered) == 0 {
		return nil, false
	}
	return m.registered[0], true
}

func (m *fakeMaster) assertNoInvalidState(t *testing.T) {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.invalidState != "" {
		t.Fatalf("agent reported forbidden actual_state %q in heartbeat", m.invalidState)
	}
}

func startBufconnServer(t *testing.T, register func(*grpc.Server)) (*bufconn.Listener, []grpc.DialOption, func()) {
	t.Helper()
	lis := bufconn.Listen(testBufSize)
	gs := apiv1.NewServer()
	register(gs)

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = gs.Serve(lis)
	}()

	dialOpts := []grpc.DialOption{
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return lis.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}
	stop := func() {
		gs.Stop()
		_ = lis.Close()
		<-done
	}
	return lis, dialOpts, stop
}

func waitFor(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for: %s", timeout, desc)
}

func baseSpec(image string, policy domain.RestartPolicy, maxRestarts int) domain.ContainerSpec {
	return domain.ContainerSpec{
		Image:         image,
		Resources:     domain.ResourceSpec{CPUMillis: 100, MemoryMB: 128, DiskMB: 64},
		RestartPolicy: policy,
		MaxRestarts:   maxRestarts,
	}
}

// TestAgentOnFailureBackoffAndPermanentFail 验证 OnFailure + MaxRestarts=2 时前两次崩溃按指数退避重启，
// 第三次崩溃后不再拉起而是上报 ActualFailed 永久失败状态。
func TestAgentOnFailureBackoffAndPermanentFail(t *testing.T) {
	master := newFakeMaster(20 * time.Millisecond)
	_, dialOpts, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
		apiv1.RegisterAgentControlServiceServer(gs, master)
	})
	defer stopMaster()

	drv := sim.NewDriver(sim.SimConfig{})
	backoffBase := 50 * time.Millisecond
	backoffMax := 200 * time.Millisecond
	ag, err := agent.New(agent.Config{
		NodeID:      "node-1",
		MasterAddr:  "passthrough:///bufconn",
		Capacity:    domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 4096, DiskMB: 4096},
		BackoffBase: backoffBase,
		BackoffMax:  backoffMax,
		DialOpts:    dialOpts,
	}, drv)
	if err != nil {
		t.Fatalf("agent.New failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- ag.Run(ctx)
	}()
	defer func() {
		cancel()
		if err := <-runDone; err != nil {
			t.Errorf("agent.Run returned unexpected error: %v", err)
		}
	}()

	const ctrID = "ctr-backoff"
	master.setDesired(apiv1.ContainerAssignment{
		ContainerID: ctrID,
		Epoch:       1,
		Spec:        baseSpec("app:v1", domain.RestartOnFailure, 2),
	})

	waitFor(t, 2*time.Second, "initial container running", func() bool {
		rep, ok := master.latestReport(ctrID)
		return ok && rep.ActualState == domain.ActualRunning && drv.StartCount(ctrID) == 1
	})

	// 第 1 次崩溃：应等待至少 1*backoffBase 后重启为第 2 次启动。
	crash1At := time.Now()
	if err := drv.SimulateExit(ctrID, 1); err != nil {
		t.Fatalf("SimulateExit #1 failed: %v", err)
	}
	waitFor(t, 2*time.Second, "backoff Starting reported after crash #1", func() bool {
		return master.hasReportedState(ctrID, domain.ActualStarting)
	})
	waitFor(t, 2*time.Second, "container restarted #2", func() bool {
		rep, ok := master.latestReport(ctrID)
		return ok && rep.ActualState == domain.ActualRunning && drv.StartCount(ctrID) == 2
	})
	elapsed1 := time.Since(crash1At)
	if elapsed1 < backoffBase-15*time.Millisecond {
		t.Fatalf("restart #1 too fast: got %s, want >= ~%s", elapsed1, backoffBase)
	}

	// 第 2 次崩溃：退避窗口翻倍为 2*backoffBase 后重启为第 3 次启动。
	crash2At := time.Now()
	if err := drv.SimulateExit(ctrID, 1); err != nil {
		t.Fatalf("SimulateExit #2 failed: %v", err)
	}
	waitFor(t, 2*time.Second, "container restarted #3", func() bool {
		rep, ok := master.latestReport(ctrID)
		return ok && rep.ActualState == domain.ActualRunning && drv.StartCount(ctrID) == 3
	})
	elapsed2 := time.Since(crash2At)
	if elapsed2 < 2*backoffBase-15*time.Millisecond {
		t.Fatalf("restart #2 too fast: got %s, want >= ~%s", elapsed2, 2*backoffBase)
	}

	// 第 3 次崩溃：已达 MaxRestarts=2，不再重启并上报 ActualFailed。
	if err := drv.SimulateExit(ctrID, 1); err != nil {
		t.Fatalf("SimulateExit #3 failed: %v", err)
	}
	waitFor(t, 2*time.Second, "permanent ActualFailed reported", func() bool {
		rep, ok := master.latestReport(ctrID)
		return ok && rep.ActualState == domain.ActualFailed && rep.ExitCode == 1
	})

	// 即使 DesiredAssignments 仍保留该容器（模拟控制面尚未处理完心跳），也不得触发第 4 次启动。
	prevHB := master.heartbeatCount()
	waitFor(t, 2*time.Second, "several heartbeats after permanent failure", func() bool {
		return master.heartbeatCount() >= prevHB+5
	})
	if got := drv.StartCount(ctrID); got != 3 {
		t.Fatalf("expected StartCount to stay 3 after permanent failure, got %d", got)
	}
	master.assertNoInvalidState(t)
}

// TestAgentRestartPoliciesNeverAndAlways 覆盖 Never 崩溃即失败、OnFailure 正常退出即停止、Always 退出码 0 仍重启三种策略语义。
func TestAgentRestartPoliciesNeverAndAlways(t *testing.T) {
	master := newFakeMaster(20 * time.Millisecond)
	_, dialOpts, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
		apiv1.RegisterAgentControlServiceServer(gs, master)
	})
	defer stopMaster()

	drv := sim.NewDriver(sim.SimConfig{})
	ag, err := agent.New(agent.Config{
		NodeID:      "node-policy",
		MasterAddr:  "passthrough:///bufconn",
		Capacity:    domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4096},
		BackoffBase: 20 * time.Millisecond,
		BackoffMax:  80 * time.Millisecond,
		DialOpts:    dialOpts,
	}, drv)
	if err != nil {
		t.Fatalf("agent.New failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- ag.Run(ctx)
	}()
	defer func() {
		cancel()
		if err := <-runDone; err != nil {
			t.Errorf("agent.Run returned unexpected error: %v", err)
		}
	}()

	const (
		neverID    = "ctr-never"
		onFailZero = "ctr-onfail-zero"
		alwaysZero = "ctr-always-zero"
	)
	master.setDesired(
		apiv1.ContainerAssignment{ContainerID: neverID, Epoch: 1, Spec: baseSpec("app:never", domain.RestartNever, 3)},
		apiv1.ContainerAssignment{ContainerID: onFailZero, Epoch: 1, Spec: baseSpec("app:onfail", domain.RestartOnFailure, 3)},
		apiv1.ContainerAssignment{ContainerID: alwaysZero, Epoch: 1, Spec: baseSpec("app:always", domain.RestartAlways, 0)},
	)

	waitFor(t, 2*time.Second, "all three containers running", func() bool {
		return drv.StartCount(neverID) == 1 && drv.StartCount(onFailZero) == 1 && drv.StartCount(alwaysZero) == 1
	})

	if err := drv.SimulateExit(neverID, 2); err != nil {
		t.Fatalf("SimulateExit never failed: %v", err)
	}
	if err := drv.SimulateExit(onFailZero, 0); err != nil {
		t.Fatalf("SimulateExit onfail zero failed: %v", err)
	}
	if err := drv.SimulateExit(alwaysZero, 0); err != nil {
		t.Fatalf("SimulateExit always zero failed: %v", err)
	}

	waitFor(t, 2*time.Second, "RestartNever reports ActualFailed", func() bool {
		rep, ok := master.latestReport(neverID)
		return ok && rep.ActualState == domain.ActualFailed && rep.ExitCode == 2
	})
	waitFor(t, 2*time.Second, "RestartOnFailure exit 0 reports ActualStopped", func() bool {
		rep, ok := master.latestReport(onFailZero)
		return ok && rep.ActualState == domain.ActualStopped && rep.ExitCode == 0
	})
	waitFor(t, 2*time.Second, "RestartAlways exit 0 restarts", func() bool {
		rep, ok := master.latestReport(alwaysZero)
		return ok && rep.ActualState == domain.ActualRunning && drv.StartCount(alwaysZero) >= 2
	})

	// 稳定等待多轮心跳，确认 Never 与 OnFailure(0) 均未发生多余重启。
	prevHB := master.heartbeatCount()
	waitFor(t, 2*time.Second, "extra heartbeats", func() bool {
		return master.heartbeatCount() >= prevHB+4
	})
	if got := drv.StartCount(neverID); got != 1 {
		t.Fatalf("RestartNever should not restart, got StartCount=%d", got)
	}
	if got := drv.StartCount(onFailZero); got != 1 {
		t.Fatalf("RestartOnFailure exit 0 should not restart, got StartCount=%d", got)
	}
	master.assertNoInvalidState(t)
}

// TestAgentFenceStopsAndGracefulDeregister 验证 FenceStops 清理已托管僵尸容器与未托管孤儿容器、
// 忽略旧 Epoch 围栏指令，并在退出时停止运行容器与调用 DeregisterNode。
func TestAgentFenceStopsAndGracefulDeregister(t *testing.T) {
	master := newFakeMaster(20 * time.Millisecond)
	_, dialOpts, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
		apiv1.RegisterAgentControlServiceServer(gs, master)
	})
	defer stopMaster()

	drv := sim.NewDriver(sim.SimConfig{})
	// 预先在底层驱动注入一个未纳入 managed 的僵尸容器，验证 FenceStops 仍能清理孤儿实例。
	if _, err := drv.CreateAndStart(context.Background(), runtime.ContainerSpec{
		ID:    "ctr-orphan",
		Epoch: 1,
		Image: "orphan:v1",
	}); err != nil {
		t.Fatalf("seed orphan container failed: %v", err)
	}

	ag, err := agent.New(agent.Config{
		NodeID:     "node-fence",
		MasterAddr: "passthrough:///bufconn",
		Capacity:   domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4096},
		DialOpts:   dialOpts,
	}, drv)
	if err != nil {
		t.Fatalf("agent.New failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- ag.Run(ctx)
	}()

	const (
		fencedID = "ctr-fenced"
		activeID = "ctr-active"
	)
	master.setDesired(
		apiv1.ContainerAssignment{ContainerID: fencedID, Epoch: 1, Spec: baseSpec("app:fence", domain.RestartOnFailure, 2)},
		apiv1.ContainerAssignment{ContainerID: activeID, Epoch: 2, Spec: baseSpec("app:active", domain.RestartOnFailure, 2)},
	)
	waitFor(t, 2*time.Second, "managed containers running", func() bool {
		r1, ok1 := master.latestReport(fencedID)
		r2, ok2 := master.latestReport(activeID)
		return ok1 && r1.ActualState == domain.ActualRunning && ok2 && r2.ActualState == domain.ActualRunning
	})

	// 从 DesiredAssignments 移除 fencedID，同时下发匹配 Epoch 的 FenceStop、孤儿清理与一条过期 Epoch=1 的误杀围栏。
	master.setDesired(
		apiv1.ContainerAssignment{ContainerID: activeID, Epoch: 2, Spec: baseSpec("app:active", domain.RestartOnFailure, 2)},
	)
	master.queueFences(
		apiv1.FenceStop{ContainerID: fencedID, Epoch: 1, Reason: "fenced"},
		apiv1.FenceStop{ContainerID: "ctr-orphan", Epoch: 1, Reason: "orphan"},
		apiv1.FenceStop{ContainerID: activeID, Epoch: 1, Reason: "stale fence"},
	)

	waitFor(t, 2*time.Second, "fenced and orphan removed from driver", func() bool {
		_, err1 := drv.Inspect(context.Background(), fencedID)
		_, err2 := drv.Inspect(context.Background(), "ctr-orphan")
		return errors.Is(err1, runtime.ErrContainerNotFound) && errors.Is(err2, runtime.ErrContainerNotFound)
	})
	waitFor(t, 2*time.Second, "fenced container dropped from heartbeat", func() bool {
		return !master.latestHeartbeatContains(fencedID)
	})

	activeSt, err := drv.Inspect(context.Background(), activeID)
	if err != nil || activeSt.State != runtime.StateRunning {
		t.Fatalf("expected active container epoch 2 to stay Running after stale fence, got st=%+v err=%v", activeSt, err)
	}

	// 取消 Agent 上下文：应先停止全部托管运行容器，再调用 DeregisterNode 优雅下线。
	cancel()
	if err := <-runDone; err != nil {
		t.Fatalf("agent.Run failed on shutdown: %v", err)
	}

	select {
	case nodeID := <-master.deregisterCh:
		if nodeID != "node-fence" {
			t.Fatalf("expected deregister node-fence, got %q", nodeID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for DeregisterNode on graceful shutdown")
	}

	activeAfter, err := drv.Inspect(context.Background(), activeID)
	if err != nil || activeAfter.State != runtime.StateExited {
		t.Fatalf("expected active container stopped on graceful shutdown, got st=%+v err=%v", activeAfter, err)
	}
	master.assertNoInvalidState(t)
}

// TestAgentRPCsImplicitStopAndTailLogs 验证 NodeAgentService 的幂等下发、Epoch 保护停机、
// 隐式 DesiredStopped（仅 Stop 不 Remove）、StreamLogs Tail 与 NotFound 映射，以及同步启动失败上报 ActualFailed。
func TestAgentRPCsImplicitStopAndTailLogs(t *testing.T) {
	master := newFakeMaster(25 * time.Millisecond)
	_, masterDialOpts, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
		apiv1.RegisterAgentControlServiceServer(gs, master)
	})
	defer stopMaster()

	drv := sim.NewDriver(sim.SimConfig{
		FailStartImages: map[string]error{
			"broken:v1": errors.New("image pull failed"),
		},
	})
	ag, err := agent.New(agent.Config{
		NodeID:     "node-rpc",
		MasterAddr: "passthrough:///bufconn",
		Capacity:   domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4096},
		DialOpts:   masterDialOpts,
	}, drv)
	if err != nil {
		t.Fatalf("agent.New failed: %v", err)
	}

	_, agentDialOpts, stopAgentGS := startBufconnServer(t, ag.RegisterOnGRPC)
	defer stopAgentGS()

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- ag.Run(ctx)
	}()
	defer func() {
		cancel()
		if err := <-runDone; err != nil {
			t.Errorf("agent.Run returned unexpected error: %v", err)
		}
	}()

	conn, err := apiv1.Dial(ctx, "passthrough:///bufconn", agentDialOpts...)
	if err != nil {
		t.Fatalf("dial agent bufconn failed: %v", err)
	}
	defer conn.Close()
	agentClient := apiv1.NewNodeAgentServiceClient(conn)

	const ctrID = "ctr-rpc"
	// 先在假 Master 声明期望运行态，避免注册后立即触发的首拍心跳将刚 Dispatch 的容器视为 DesiredStopped 停机。
	master.setDesired(apiv1.ContainerAssignment{
		ContainerID: ctrID,
		Epoch:       2,
		Spec:        baseSpec("app:v2", domain.RestartOnFailure, 1),
	})
	// 通过同步 DispatchContainer 下发 epoch 2。
	ack, err := agentClient.DispatchContainer(ctx, &apiv1.DispatchReq{
		Assignment: apiv1.ContainerAssignment{
			ContainerID: ctrID,
			Epoch:       2,
			Spec:        baseSpec("app:v2", domain.RestartOnFailure, 1),
		},
	})
	if err != nil || !ack.Accepted {
		t.Fatalf("DispatchContainer failed: ack=%+v err=%v", ack, err)
	}
	// 相同/旧 Epoch 重复下发必须幂等且不重启。
	if _, err := agentClient.DispatchContainer(ctx, &apiv1.DispatchReq{
		Assignment: apiv1.ContainerAssignment{
			ContainerID: ctrID,
			Epoch:       1,
			Spec:        baseSpec("app:v1", domain.RestartOnFailure, 1),
		},
	}); err != nil {
		t.Fatalf("stale DispatchContainer failed: %v", err)
	}
	if drv.StartCount(ctrID) != 1 {
		t.Fatalf("stale dispatch must not restart container, StartCount=%d", drv.StartCount(ctrID))
	}

	// 错误 Epoch 的 StopContainer 必须被忽略。
	stopAck, err := agentClient.StopContainer(ctx, &apiv1.StopReq{
		ContainerID: ctrID,
		Epoch:       1,
		Remove:      true,
	})
	if err != nil || stopAck.Accepted {
		t.Fatalf("expected stale StopContainer ignored, got ack=%+v err=%v", stopAck, err)
	}
	if st, err := drv.Inspect(ctx, ctrID); err != nil || st.State != runtime.StateRunning {
		t.Fatalf("container should remain running after stale stop: st=%+v err=%v", st, err)
	}

	// 验证 StreamLogs Tail=2 与未知容器 NotFound 映射。
	for _, line := range []string{"l1", "l2", "l3", "l4"} {
		if err := drv.EmitLog(ctrID, "stdout", line); err != nil {
			t.Fatalf("EmitLog failed: %v", err)
		}
	}
	stream, err := agentClient.StreamLogs(ctx, &apiv1.StreamLogsReq{ContainerID: ctrID, Follow: false, Tail: 2})
	if err != nil {
		t.Fatalf("StreamLogs failed: %v", err)
	}
	var gotLines []string
	for {
		entry, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		if recvErr != nil {
			t.Fatalf("StreamLogs Recv failed: %v", recvErr)
		}
		gotLines = append(gotLines, entry.Line)
	}
	if len(gotLines) != 2 || gotLines[0] != "l3" || gotLines[1] != "l4" {
		t.Fatalf("unexpected tail logs: %v", gotLines)
	}

	missingStream, err := agentClient.StreamLogs(ctx, &apiv1.StreamLogsReq{ContainerID: "no-such-ctr", Follow: false})
	if err == nil {
		_, err = missingStream.Recv()
	}
	if status.Code(err) != codes.NotFound {
		t.Fatalf("expected codes.NotFound for missing container logs, got %v", err)
	}

	// 连续两轮未出现在 DesiredAssignments 中时，验证隐式 DesiredStopped 仅 Stop 不 Remove 并上报 ActualStopped。
	// 同时验证同步启动失败且 RestartNever 时直接上报 ActualFailed。
	master.setDesired(apiv1.ContainerAssignment{
		ContainerID: "ctr-fail-start",
		Epoch:       1,
		Spec:        baseSpec("broken:v1", domain.RestartNever, 0),
	})
	waitFor(t, 2*time.Second, "ctr-rpc stopped without remove", func() bool {
		rep, ok := master.latestReport(ctrID)
		return ok && rep.ActualState == domain.ActualStopped
	})
	if st, err := drv.Inspect(ctx, ctrID); err != nil || st.State != runtime.StateExited {
		t.Fatalf("implicit desired stop must keep container record (no Remove), got st=%+v err=%v", st, err)
	}
	waitFor(t, 2*time.Second, "broken image reports ActualFailed", func() bool {
		rep, ok := master.latestReport("ctr-fail-start")
		return ok && rep.ActualState == domain.ActualFailed
	})
	master.assertNoInvalidState(t)
}

// TestAgentListenZeroAndRealControlPlane 验证 ListenAddr=":0" 会在 RegisterNode 前更新真实可拨号地址，
// 并与真实 controlplane.Server 完成创建、运行上报、停止保留磁盘、唤醒递增 Epoch 与删除清理全链路闭环。
func TestAgentListenZeroAndRealControlPlane(t *testing.T) {
	cpSrv, err := controlplane.New(controlplane.Config{
		DataDir:           t.TempDir(),
		HeartbeatInterval: 30 * time.Millisecond,
		LeaseTTL:          2 * time.Second,
		ReconcileInterval: 30 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("controlplane.New failed: %v", err)
	}
	defer cpSrv.Stop()

	cpLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen cp tcp failed: %v", err)
	}
	defer cpLis.Close()

	cpCtx, cpCancel := context.WithCancel(context.Background())
	defer cpCancel()
	cpDone := make(chan error, 1)
	go func() {
		cpDone <- cpSrv.ServeListener(cpCtx, cpLis)
	}()
	defer func() {
		cpCancel()
		<-cpDone
	}()

	drv := sim.NewDriver(sim.SimConfig{
		PortAllocator: runtime.NewPortAllocator(21000, 21010, false),
	})
	ag, err := agent.New(agent.Config{
		NodeID:         "node-tcp",
		MasterAddr:     cpLis.Addr().String(),
		ListenAddr:     "127.0.0.1:0",
		Capacity:       domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2048},
		PortRangeStart: 21000,
		PortRangeEnd:   21010,
	}, drv)
	if err != nil {
		t.Fatalf("agent.New failed: %v", err)
	}

	agCtx, agCancel := context.WithCancel(context.Background())
	agDone := make(chan error, 1)
	go func() {
		agDone <- ag.Run(agCtx)
	}()
	defer func() {
		agCancel()
		if err := <-agDone; err != nil {
			t.Errorf("agent.Run failed: %v", err)
		}
	}()

	cpConn, err := apiv1.Dial(cpCtx, cpLis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial cp failed: %v", err)
	}
	defer cpConn.Close()
	cpClient := apiv1.NewControlPlaneServiceClient(cpConn)

	// 等待节点注册并确认注册地址包含非零真实端口。
	var nodeAddr string
	waitFor(t, 2*time.Second, "node-tcp registered with non-zero port", func() bool {
		resp, err := cpClient.ListNodes(cpCtx, &apiv1.ListNodesReq{})
		if err != nil || len(resp.Nodes) != 1 {
			return false
		}
		_, port, splitErr := net.SplitHostPort(resp.Nodes[0].Address)
		if splitErr != nil || port == "0" || port == "" {
			return false
		}
		nodeAddr = resp.Nodes[0].Address
		return true
	})

	createResp, err := cpClient.CreateContainer(cpCtx, &apiv1.CreateContainerReq{
		Name: "web",
		Spec: domain.ContainerSpec{
			Image:         "web:v1",
			Resources:     domain.ResourceSpec{CPUMillis: 500, MemoryMB: 512, DiskMB: 256},
			Ports:         []domain.PortMapping{{ContainerPort: 80, HostPort: 0, Protocol: "tcp"}},
			RestartPolicy: domain.RestartOnFailure,
			MaxRestarts:   2,
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer failed: %v", err)
	}
	ctrID := createResp.Container.ID

	waitFor(t, 2*time.Second, "container running with assigned dynamic port", func() bool {
		resp, err := cpClient.GetContainer(cpCtx, &apiv1.GetContainerReq{ID: ctrID})
		return err == nil &&
			resp.Container.ActualState == domain.ActualRunning &&
			len(resp.Container.AssignedPorts) == 1 &&
			resp.Container.AssignedPorts[0].HostPort >= 21000
	})

	if _, err := cpClient.StopContainer(cpCtx, &apiv1.StopContainerReq{ID: ctrID}); err != nil {
		t.Fatalf("StopContainer failed: %v", err)
	}
	waitFor(t, 2*time.Second, "container stopped in controlplane", func() bool {
		resp, err := cpClient.GetContainer(cpCtx, &apiv1.GetContainerReq{ID: ctrID})
		return err == nil && resp.Container.ActualState == domain.ActualStopped
	})
	// Stop 后节点磁盘预占保留，且底层记录未被 Remove。
	if _, err := drv.Inspect(cpCtx, ctrID); err != nil {
		t.Fatalf("stopped container should remain in runtime until delete: %v", err)
	}

	// StartContainer 唤醒后递增 Epoch 并在同一节点重新拉起。
	startResp, err := cpClient.StartContainer(cpCtx, &apiv1.StartContainerReq{ID: ctrID})
	if err != nil {
		t.Fatalf("StartContainer failed: %v", err)
	}
	if startResp.Container.PlacementEpoch <= createResp.Container.PlacementEpoch {
		t.Fatalf("expected PlacementEpoch bump on start, old=%d new=%d",
			createResp.Container.PlacementEpoch, startResp.Container.PlacementEpoch)
	}
	waitFor(t, 2*time.Second, "restarted container running", func() bool {
		resp, err := cpClient.GetContainer(cpCtx, &apiv1.GetContainerReq{ID: ctrID})
		return err == nil && resp.Container.ActualState == domain.ActualRunning
	})

	// 确认 nodeAddr 可直接用于 StreamLogs。
	if err := drv.EmitLog(ctrID, "stdout", "hello-tcp"); err != nil {
		t.Fatalf("EmitLog failed: %v", err)
	}
	logStream, err := cpClient.StreamContainerLogs(cpCtx, &apiv1.StreamLogsReq{ContainerID: ctrID, Follow: false, Tail: 1})
	if err != nil {
		t.Fatalf("StreamContainerLogs via nodeAddr %s failed: %v", nodeAddr, err)
	}
	entry, err := logStream.Recv()
	if err != nil || entry.Line != "hello-tcp" {
		t.Fatalf("unexpected log entry: %+v err=%v", entry, err)
	}

	// DeleteContainer 触发 FenceStop/Stop(Remove:true) -> 心跳不再上报 -> 终结删除。
	if _, err := cpClient.DeleteContainer(cpCtx, &apiv1.DeleteContainerReq{ID: ctrID}); err != nil {
		t.Fatalf("DeleteContainer failed: %v", err)
	}
	waitFor(t, 2*time.Second, "container finalized deleted", func() bool {
		_, err := cpClient.GetContainer(cpCtx, &apiv1.GetContainerReq{ID: ctrID})
		return status.Code(err) == codes.NotFound
	})
	if _, err := drv.Inspect(cpCtx, ctrID); !errors.Is(err, runtime.ErrContainerNotFound) {
		t.Fatalf("expected deleted container removed from driver, got %v", err)
	}
}

// spyDriver 包装 *sim.Driver 以注入 Remove 失败并观察 StreamLogs 通道与 ctx 取消后的退出情况。
type spyDriver struct {
	*sim.Driver

	mu           sync.Mutex
	removeErr    error
	streamOpened chan struct{}
	streamDone   chan struct{}
	streamCtxEnd chan struct{}
}

func newSpyDriver(base *sim.Driver) *spyDriver {
	return &spyDriver{
		Driver:       base,
		streamOpened: make(chan struct{}, 4),
		streamDone:   make(chan struct{}, 4),
		streamCtxEnd: make(chan struct{}, 4),
	}
}

func (d *spyDriver) setRemoveErr(err error) {
	d.mu.Lock()
	d.removeErr = err
	d.mu.Unlock()
}

func (d *spyDriver) Remove(ctx context.Context, id string) error {
	d.mu.Lock()
	err := d.removeErr
	d.mu.Unlock()
	if err != nil {
		return err
	}
	return d.Driver.Remove(ctx, id)
}

func (d *spyDriver) StreamLogs(ctx context.Context, id string, follow bool) (<-chan runtime.LogLine, error) {
	rawCh, err := d.Driver.StreamLogs(ctx, id, follow)
	if err != nil {
		return nil, err
	}
	if !follow {
		return rawCh, nil
	}
	d.streamOpened <- struct{}{}
	fwdCh := make(chan runtime.LogLine, 16)
	go func() {
		defer func() {
			close(fwdCh)
			d.streamDone <- struct{}{}
		}()
		go func() {
			<-ctx.Done()
			d.streamCtxEnd <- struct{}{}
		}()
		for {
			line, ok := <-rawCh
			if !ok {
				return
			}
			select {
			case fwdCh <- line:
			case <-ctx.Done():
				// 等底层通道排空关闭以确认 sim.Driver 追尾 goroutine 同步退出，无泄漏。
				for range rawCh {
				}
				return
			}
		}
	}()
	return fwdCh, nil
}

// TestAgentStopRemoveFailureDoesNotRestart 验证 StopContainer(Remove=true) 在 Stop 成功而 Remove 失败时，
// 会将托管容器收敛为 ActualStopped 终态并保留心跳上报，绝不会在 RestartAlways 下误重启待删容器；
// 且待 Remove 恢复后可通过后续 FenceStop 完成清理并从心跳消失。
func TestAgentStopRemoveFailureDoesNotRestart(t *testing.T) {
	master := newFakeMaster(20 * time.Millisecond)
	_, masterDialOpts, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
		apiv1.RegisterAgentControlServiceServer(gs, master)
	})
	defer stopMaster()

	simDrv := sim.NewDriver(sim.SimConfig{})
	spy := newSpyDriver(simDrv)
	spy.setRemoveErr(errors.New("disk busy"))

	ag, err := agent.New(agent.Config{
		NodeID:      "node-rm-fail",
		MasterAddr:  "passthrough:///bufconn",
		Capacity:    domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2048},
		BackoffBase: 20 * time.Millisecond,
		BackoffMax:  80 * time.Millisecond,
		DialOpts:    masterDialOpts,
	}, spy)
	if err != nil {
		t.Fatalf("agent.New failed: %v", err)
	}

	_, agentDialOpts, stopAgentGS := startBufconnServer(t, ag.RegisterOnGRPC)
	defer stopAgentGS()

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- ag.Run(ctx)
	}()
	defer func() {
		cancel()
		if err := <-runDone; err != nil {
			t.Errorf("agent.Run returned unexpected error: %v", err)
		}
	}()

	conn, err := apiv1.Dial(ctx, "passthrough:///bufconn", agentDialOpts...)
	if err != nil {
		t.Fatalf("dial agent bufconn failed: %v", err)
	}
	defer conn.Close()
	agentClient := apiv1.NewNodeAgentServiceClient(conn)

	const ctrID = "ctr-rm-fail"
	master.setDesired(apiv1.ContainerAssignment{
		ContainerID: ctrID,
		Epoch:       1,
		Spec:        baseSpec("app:always", domain.RestartAlways, 0),
	})
	waitFor(t, 2*time.Second, "container running", func() bool {
		rep, ok := master.latestReport(ctrID)
		return ok && rep.ActualState == domain.ActualRunning && simDrv.StartCount(ctrID) == 1
	})

	_, stopErr := agentClient.StopContainer(ctx, &apiv1.StopReq{
		ContainerID: ctrID,
		Epoch:       1,
		Remove:      true,
	})
	if status.Code(stopErr) != codes.Internal {
		t.Fatalf("expected codes.Internal on remove failure, got %v", stopErr)
	}

	// 即使 DesiredAssignments 暂未移除该 RestartAlways 容器，多轮心跳与退避窗口后也不得重新拉起。
	prevHB := master.heartbeatCount()
	waitFor(t, 2*time.Second, "multiple heartbeats while remove keeps failing", func() bool {
		return master.heartbeatCount() >= prevHB+6
	})
	if got := simDrv.StartCount(ctrID); got != 1 {
		t.Fatalf("container must not restart after Stop succeeded and Remove failed, got StartCount=%d", got)
	}
	rep, ok := master.latestReport(ctrID)
	if !ok || rep.ActualState != domain.ActualStopped {
		t.Fatalf("expected container kept in heartbeat as ActualStopped for retry, got ok=%v rep=%+v", ok, rep)
	}
	if st, err := simDrv.Inspect(ctx, ctrID); err != nil || st.State != runtime.StateExited {
		t.Fatalf("expected container Exited in driver before retry remove, got st=%+v err=%v", st, err)
	}

	// Remove 故障恢复后，后续 FenceStop 应成功清理并从心跳消失。
	spy.setRemoveErr(nil)
	master.setDesired()
	master.queueFences(apiv1.FenceStop{ContainerID: ctrID, Epoch: 1, Reason: "retry delete"})
	waitFor(t, 2*time.Second, "container removed after recovery", func() bool {
		_, err := simDrv.Inspect(ctx, ctrID)
		return errors.Is(err, runtime.ErrContainerNotFound) && !master.latestHeartbeatContains(ctrID)
	})
	master.assertNoInvalidState(t)
}

// TestAgentStreamLogsFollowAndCancelNoLeak 验证非 follow 环形缓冲裁剪末尾 Tail 行，
// 以及 Follow=true 实时追尾日志在客户端取消 ctx 后立即退出且底层流通道正确关闭无泄漏。
func TestAgentStreamLogsFollowAndCancelNoLeak(t *testing.T) {
	master := newFakeMaster(50 * time.Millisecond)
	_, masterDialOpts, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
		apiv1.RegisterAgentControlServiceServer(gs, master)
	})
	defer stopMaster()

	simDrv := sim.NewDriver(sim.SimConfig{})
	spy := newSpyDriver(simDrv)
	ag, err := agent.New(agent.Config{
		NodeID:     "node-logs",
		MasterAddr: "passthrough:///bufconn",
		Capacity:   domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2048},
		DialOpts:   masterDialOpts,
	}, spy)
	if err != nil {
		t.Fatalf("agent.New failed: %v", err)
	}

	_, agentDialOpts, stopAgentGS := startBufconnServer(t, ag.RegisterOnGRPC)
	defer stopAgentGS()

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- ag.Run(ctx)
	}()
	defer func() {
		cancel()
		if err := <-runDone; err != nil {
			t.Errorf("agent.Run returned unexpected error: %v", err)
		}
	}()

	conn, err := apiv1.Dial(ctx, "passthrough:///bufconn", agentDialOpts...)
	if err != nil {
		t.Fatalf("dial agent bufconn failed: %v", err)
	}
	defer conn.Close()
	agentClient := apiv1.NewNodeAgentServiceClient(conn)

	const ctrID = "ctr-logs"
	master.setDesired(apiv1.ContainerAssignment{
		ContainerID: ctrID,
		Epoch:       1,
		Spec:        baseSpec("app:logs", domain.RestartOnFailure, 1),
	})
	waitFor(t, 2*time.Second, "log container running", func() bool {
		_, err := simDrv.Inspect(ctx, ctrID)
		return err == nil
	})

	for _, line := range []string{"l1", "l2", "l3", "l4", "l5", "l6", "l7", "l8", "l9", "l10"} {
		if err := simDrv.EmitLog(ctrID, "stdout", line); err != nil {
			t.Fatalf("EmitLog failed: %v", err)
		}
	}

	// 验证非 follow Tail=2 环形缓冲严格返回最后 2 行。
	tailStream, err := agentClient.StreamLogs(ctx, &apiv1.StreamLogsReq{ContainerID: ctrID, Follow: false, Tail: 2})
	if err != nil {
		t.Fatalf("StreamLogs tail failed: %v", err)
	}
	var tailLines []string
	for {
		entry, recvErr := tailStream.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		if recvErr != nil {
			t.Fatalf("StreamLogs tail Recv failed: %v", recvErr)
		}
		tailLines = append(tailLines, entry.Line)
	}
	if len(tailLines) != 2 || tailLines[0] != "l9" || tailLines[1] != "l10" {
		t.Fatalf("expected ring buffer tail [l9 l10], got %v", tailLines)
	}

	// 验证超大 req.Tail（如 1_000_000_000）不会一次性预分配巨型切片触发 OOM。
	hugeTailStream, err := agentClient.StreamLogs(ctx, &apiv1.StreamLogsReq{ContainerID: ctrID, Follow: false, Tail: 1_000_000_000})
	if err != nil {
		t.Fatalf("StreamLogs huge tail failed: %v", err)
	}
	var hugeLines []string
	for {
		entry, recvErr := hugeTailStream.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		if recvErr != nil {
			t.Fatalf("StreamLogs huge tail Recv failed: %v", recvErr)
		}
		hugeLines = append(hugeLines, entry.Line)
	}
	if len(hugeLines) != 10 || hugeLines[0] != "l1" || hugeLines[9] != "l10" {
		t.Fatalf("expected all 10 lines for huge tail without OOM, got len=%d lines=%v", len(hugeLines), hugeLines)
	}

	// 验证 Follow=true 实时追尾，并在客户端取消后底层 ctx 与流通道立即退出。
	followCtx, followCancel := context.WithCancel(ctx)
	followStream, err := agentClient.StreamLogs(followCtx, &apiv1.StreamLogsReq{ContainerID: ctrID, Follow: true})
	if err != nil {
		followCancel()
		t.Fatalf("StreamLogs follow failed: %v", err)
	}
	select {
	case <-spy.streamOpened:
	case <-time.After(2 * time.Second):
		followCancel()
		t.Fatal("timed out waiting for driver StreamLogs follow opened")
	}

	// 先读取已有 10 行历史日志，再验证追尾期间新写入的实时日志能够即时送达。
	for i := 0; i < 10; i++ {
		if _, err := followStream.Recv(); err != nil {
			followCancel()
			t.Fatalf("follow Recv history[%d] failed: %v", i, err)
		}
	}
	if err := simDrv.EmitLog(ctrID, "stdout", "live-1"); err != nil {
		followCancel()
		t.Fatalf("EmitLog live-1 failed: %v", err)
	}
	liveEntry, err := followStream.Recv()
	if err != nil || liveEntry.Line != "live-1" {
		followCancel()
		t.Fatalf("expected live-1, got entry=%+v err=%v", liveEntry, err)
	}

	// 取消客户端 ctx 后，Recv、服务端驱动 ctx 与底层流通道均应立即收敛退出。
	followCancel()
	if _, err := followStream.Recv(); status.Code(err) != codes.Canceled {
		t.Fatalf("expected codes.Canceled after client cancel, got %v", err)
	}
	select {
	case <-spy.streamCtxEnd:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for server-side StreamLogs ctx cancellation")
	}
	select {
	case <-spy.streamDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for driver StreamLogs channel close (possible leak)")
	}
	master.assertNoInvalidState(t)
}

func waitForReadyLog(t *testing.T, cpClient apiv1.ControlPlaneServiceClient, containerID string) {
	t.Helper()
	waitFor(t, 3*time.Second, "container emitted ready log", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		stream, err := cpClient.StreamContainerLogs(ctx, &apiv1.StreamLogsReq{
			ContainerID: containerID,
			Follow:      false,
			Tail:        10,
		})
		if err != nil {
			return false
		}
		for {
			entry, recvErr := stream.Recv()
			if errors.Is(recvErr, io.EOF) {
				return false
			}
			if recvErr != nil {
				return false
			}
			if entry.Line == "ready" {
				return true
			}
		}
	})
}

func processAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

// TestAgentHeartbeatDecoupledDuringStubbornStop 回归验证当 ProcDriver 正在等待忽略 SIGTERM 的容器
// 走完默认 2s 宽限期并升级 SIGKILL 时（LeaseTTL=1.2s < 2s），心跳仍准时送达控制面：
// 节点始终保持 NodeReady 未误失联，顽固容器最终被强杀，同节点健康容器未被误迁。
func TestAgentHeartbeatDecoupledDuringStubbornStop(t *testing.T) {
	cpSrv, err := controlplane.New(controlplane.Config{
		DataDir:           t.TempDir(),
		HeartbeatInterval: 150 * time.Millisecond,
		LeaseTTL:          1200 * time.Millisecond,
		ReconcileInterval: 80 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("controlplane.New failed: %v", err)
	}
	defer cpSrv.Stop()

	cpLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen cp tcp failed: %v", err)
	}
	defer cpLis.Close()

	cpCtx, cpCancel := context.WithCancel(context.Background())
	defer cpCancel()
	cpDone := make(chan error, 1)
	go func() {
		cpDone <- cpSrv.ServeListener(cpCtx, cpLis)
	}()
	defer func() {
		cpCancel()
		<-cpDone
	}()

	drv, err := proc.NewDriver(t.TempDir(), runtime.NewPortAllocator(22000, 22050, false))
	if err != nil {
		t.Fatalf("proc.NewDriver failed: %v", err)
	}
	ag, err := agent.New(agent.Config{
		NodeID:         "node-stubborn",
		MasterAddr:     cpLis.Addr().String(),
		ListenAddr:     "127.0.0.1:0",
		Capacity:       domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2048},
		PortRangeStart: 22000,
		PortRangeEnd:   22050,
	}, drv)
	if err != nil {
		t.Fatalf("agent.New failed: %v", err)
	}

	agCtx, agCancel := context.WithCancel(context.Background())
	agDone := make(chan error, 1)
	go func() {
		agDone <- ag.Run(agCtx)
	}()
	defer func() {
		agCancel()
		if runErr := <-agDone; runErr != nil {
			t.Errorf("agent.Run failed: %v", runErr)
		}
	}()

	cpConn, err := apiv1.Dial(cpCtx, cpLis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial cp failed: %v", err)
	}
	defer cpConn.Close()
	cpClient := apiv1.NewControlPlaneServiceClient(cpConn)

	waitFor(t, 2*time.Second, "node-stubborn registered", func() bool {
		resp, listErr := cpClient.ListNodes(cpCtx, &apiv1.ListNodesReq{})
		return listErr == nil && len(resp.Nodes) == 1 && resp.Nodes[0].Connectivity == domain.NodeReady
	})

	// 启动忽略 SIGTERM 的顽固容器与正常健康兄弟容器。
	stubbornResp, err := cpClient.CreateContainer(cpCtx, &apiv1.CreateContainerReq{
		Name: "stubborn",
		Spec: domain.ContainerSpec{
			Image:         "/bin/sh",
			Command:       []string{"/bin/sh", "-c", "trap '' TERM; echo ready; sleep 30"},
			Resources:     domain.ResourceSpec{CPUMillis: 500, MemoryMB: 256, DiskMB: 128},
			RestartPolicy: domain.RestartNever,
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer stubborn failed: %v", err)
	}
	healthyResp, err := cpClient.CreateContainer(cpCtx, &apiv1.CreateContainerReq{
		Name: "healthy",
		Spec: domain.ContainerSpec{
			Image:         "/bin/sh",
			Command:       []string{"/bin/sh", "-c", "echo ready; sleep 30"},
			Resources:     domain.ResourceSpec{CPUMillis: 500, MemoryMB: 256, DiskMB: 128},
			RestartPolicy: domain.RestartNever,
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer healthy failed: %v", err)
	}
	stubbornID := stubbornResp.Container.ID
	healthyID := healthyResp.Container.ID

	var stubbornPID int
	waitFor(t, 3*time.Second, "both containers running", func() bool {
		sResp, sErr := cpClient.GetContainer(cpCtx, &apiv1.GetContainerReq{ID: stubbornID})
		hResp, hErr := cpClient.GetContainer(cpCtx, &apiv1.GetContainerReq{ID: healthyID})
		if sErr != nil || hErr != nil {
			return false
		}
		if sResp.Container.ActualState == domain.ActualRunning && hResp.Container.ActualState == domain.ActualRunning {
			stubbornPID = sResp.Container.Pid
			return stubbornPID > 0
		}
		return false
	})
	// 等待 trap '' TERM 生效后再发 Stop，确保测试真实覆盖宽限期满升级 SIGKILL 路径。
	waitForReadyLog(t, cpClient, stubbornID)
	t.Cleanup(func() {
		if processAlive(stubbornPID) {
			_ = syscall.Kill(-stubbornPID, syscall.SIGKILL)
		}
	})

	// 使用默认 GracePeriodSec=0（默认 2s > LeaseTTL 1.2s）停止顽固容器。
	if _, err := cpClient.StopContainer(cpCtx, &apiv1.StopContainerReq{ID: stubbornID}); err != nil {
		t.Fatalf("StopContainer stubborn failed: %v", err)
	}

	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		nodesResp, listErr := cpClient.ListNodes(cpCtx, &apiv1.ListNodesReq{})
		if listErr != nil {
			t.Fatalf("ListNodes failed: %v", listErr)
		}
		if len(nodesResp.Nodes) != 1 || nodesResp.Nodes[0].Connectivity != domain.NodeReady {
			t.Fatalf("node must remain NodeReady while stopping stubborn container, got %+v", nodesResp.Nodes)
		}
		hResp, hErr := cpClient.GetContainer(cpCtx, &apiv1.GetContainerReq{ID: healthyID})
		if hErr != nil {
			t.Fatalf("GetContainer healthy failed: %v", hErr)
		}
		if hResp.Container.NodeID != "node-stubborn" || hResp.Container.PlacementEpoch != 1 {
			t.Fatalf("healthy sibling container must not be migrated, got %+v", hResp.Container)
		}
		sResp, sErr := cpClient.GetContainer(cpCtx, &apiv1.GetContainerReq{ID: stubbornID})
		if sErr != nil {
			t.Fatalf("GetContainer stubborn failed: %v", sErr)
		}
		if sResp.Container.ActualState == domain.ActualStopped {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	finalStubborn, err := cpClient.GetContainer(cpCtx, &apiv1.GetContainerReq{ID: stubbornID})
	if err != nil {
		t.Fatalf("GetContainer final stubborn failed: %v", err)
	}
	if finalStubborn.Container.ActualState != domain.ActualStopped {
		t.Fatalf("expected stubborn container ActualStopped via SIGKILL, got %+v", finalStubborn.Container)
	}
	waitFor(t, 1*time.Second, "stubborn OS process terminated", func() bool {
		return !processAlive(stubbornPID)
	})
}

// TestAgentGracefulShutdownStopsMultipleStubbornContainersConcurrently 回归验证 stopAllManaged
// 对多个忽略 SIGTERM 的真实子进程并发执行优雅停机，在 1 倍宽限期窗口内全部强杀无进程泄漏。
func TestAgentGracefulShutdownStopsMultipleStubbornContainersConcurrently(t *testing.T) {
	master := newFakeMaster(40 * time.Millisecond)
	_, masterDialOpts, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
		apiv1.RegisterAgentControlServiceServer(gs, master)
	})
	defer stopMaster()

	drv, err := proc.NewDriver(t.TempDir(), runtime.NewPortAllocator(22100, 22150, false))
	if err != nil {
		t.Fatalf("proc.NewDriver failed: %v", err)
	}
	ag, err := agent.New(agent.Config{
		NodeID:     "node-multi-stop",
		MasterAddr: "passthrough:///bufconn",
		Capacity:   domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2048},
		DialOpts:   masterDialOpts,
	}, drv)
	if err != nil {
		t.Fatalf("agent.New failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- ag.Run(ctx)
	}()

	spec := domain.ContainerSpec{
		Image:         "/bin/sh",
		Command:       []string{"/bin/sh", "-c", "trap '' TERM; echo ready; sleep 30"},
		Resources:     domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 64},
		RestartPolicy: domain.RestartNever,
	}
	master.setDesired(
		apiv1.ContainerAssignment{ContainerID: "ctr-s1", Epoch: 1, Spec: spec},
		apiv1.ContainerAssignment{ContainerID: "ctr-s2", Epoch: 1, Spec: spec},
	)

	var pid1, pid2 int
	waitFor(t, 3*time.Second, "both stubborn containers running", func() bool {
		r1, ok1 := master.latestReport("ctr-s1")
		r2, ok2 := master.latestReport("ctr-s2")
		if ok1 && ok2 && r1.ActualState == domain.ActualRunning && r2.ActualState == domain.ActualRunning {
			pid1, pid2 = r1.Pid, r2.Pid
			return pid1 > 0 && pid2 > 0
		}
		return false
	})
	t.Cleanup(func() {
		for _, pid := range []int{pid1, pid2} {
			if processAlive(pid) {
				_ = syscall.Kill(-pid, syscall.SIGKILL)
			}
		}
	})
	// 等待两个子进程都安装好 SIGTERM 忽略 trap。
	for _, id := range []string{"ctr-s1", "ctr-s2"} {
		waitFor(t, 2*time.Second, id+" trap ready", func() bool {
			logCtx, logCancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer logCancel()
			ch, logErr := drv.StreamLogs(logCtx, id, false)
			if logErr != nil {
				return false
			}
			for line := range ch {
				if line.Line == "ready" {
					return true
				}
			}
			return false
		})
	}

	start := time.Now()
	cancel()
	if runErr := <-runDone; runErr != nil {
		t.Fatalf("agent.Run shutdown failed: %v", runErr)
	}
	elapsed := time.Since(start)
	// 默认宽限期为 2s；并发停机应在 1 倍宽限期窗口（< 3.5s）内结束，若串行共享超时则第 2 个容器会泄漏。
	if elapsed >= 3500*time.Millisecond {
		t.Fatalf("expected concurrent shutdown of 2 stubborn containers within 1x grace window (<3.5s), took %s", elapsed)
	}

	waitFor(t, 1*time.Second, "both stubborn OS processes killed", func() bool {
		return !processAlive(pid1) && !processAlive(pid2)
	})
}
