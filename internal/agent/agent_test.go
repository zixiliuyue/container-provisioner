package agent_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/agent"
	"github.com/zixiliuyue/container-provisioner/internal/controlplane"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"github.com/zixiliuyue/container-provisioner/internal/runtime"
	"github.com/zixiliuyue/container-provisioner/internal/runtime/proc"
	"github.com/zixiliuyue/container-provisioner/internal/runtime/sim"
	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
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
	events        []apiv1.AgentEvent
	desired       []apiv1.ContainerAssignment
	pendingFences []apiv1.FenceStop
	failNextHB    int
	failHBErr     error
	failedHBs     []*apiv1.HeartbeatReq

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
		Events:     append([]apiv1.AgentEvent(nil), req.Events...),
	}
	if m.failNextHB > 0 && len(req.Events) > 0 {
		m.failNextHB--
		m.failedHBs = append(m.failedHBs, cpReq)
		err := m.failHBErr
		if err == nil {
			err = status.Error(codes.Internal, "injected heartbeat failure")
		}
		return nil, err
	}
	m.heartbeats = append(m.heartbeats, cpReq)
	m.events = append(m.events, cpReq.Events...)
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

func (m *fakeMaster) setFailNextEventHeartbeat(n int, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failNextHB = n
	m.failHBErr = err
}

func (m *fakeMaster) allEvents() []apiv1.AgentEvent {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]apiv1.AgentEvent(nil), m.events...)
}

func (m *fakeMaster) failedHeartbeatCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.failedHBs)
}

func (m *fakeMaster) hasEvent(containerID, reason string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, ev := range m.events {
		if ev.ContainerID == containerID && ev.Reason == reason {
			return true
		}
	}
	return false
}

func (m *fakeMaster) countEvents(containerID, reason string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	var c int
	for _, ev := range m.events {
		if ev.ContainerID == containerID && ev.Reason == reason {
			c++
		}
	}
	return c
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
// 走完停机宽限期并升级 SIGKILL 时（LeaseTTL=2.5s < GracePeriodSec=4s），心跳仍准时送达控制面：
// 节点始终保持 NodeReady 未误失联，顽固容器最终被强杀，同节点健康容器未被误迁。
func TestAgentHeartbeatDecoupledDuringStubbornStop(t *testing.T) {
	// 采用 200ms 心跳周期配合 2.5s LeaseTTL（仍严格短于 4s 停机宽限期）：既验证停机阻塞不饿死心跳，
	// 又降低实时 WAL fsync 写入密度并容忍全仓 17 包并行 -race 下的短时磁盘刷盘抖动。
	cpSrv, err := controlplane.New(controlplane.Config{
		DataDir:           t.TempDir(),
		HeartbeatInterval: 200 * time.Millisecond,
		LeaseTTL:          2500 * time.Millisecond,
		ReconcileInterval: 100 * time.Millisecond,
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
	// 并行 -race 下拉起两个真实 OS 子进程与多次 WAL 刷盘放宽至 5s 启动窗口。
	waitFor(t, 5*time.Second, "both containers running", func() bool {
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

	// 使用 GracePeriodSec=4（4s > LeaseTTL 2.5s）停止顽固容器，确保宽限期横跨租约窗口。
	if _, err := cpClient.StopContainer(cpCtx, &apiv1.StopContainerReq{ID: stubbornID, GracePeriodSec: 4}); err != nil {
		t.Fatalf("StopContainer stubborn failed: %v", err)
	}

	deadline := time.Now().Add(8 * time.Second)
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

// blockingProbeDriver 包装 *sim.Driver，用于在指定代次故意阻塞探针返回且忽略 ctx 取消，
// 从而确定性复现“旧代次慢探针跨重启滞后返回”竞态。
type blockingProbeDriver struct {
	*sim.Driver

	mu           sync.Mutex
	blockFirstN  int
	enteredCalls int
	enteredCh    chan struct{}
	releaseCh    chan struct{}
	injectedErr  error
}

func newBlockingProbeDriver(base *sim.Driver, blockFirstN int, injectedErr error) *blockingProbeDriver {
	return &blockingProbeDriver{
		Driver:      base,
		blockFirstN: blockFirstN,
		enteredCh:   make(chan struct{}, 8),
		releaseCh:   make(chan struct{}),
		injectedErr: injectedErr,
	}
}

func (d *blockingProbeDriver) ExecuteProbe(ctx context.Context, containerID, kind string, spec domain.ProbeSpec) (bool, error) {
	d.mu.Lock()
	d.enteredCalls++
	shouldBlock := d.enteredCalls <= d.blockFirstN
	err := d.injectedErr
	d.mu.Unlock()

	if shouldBlock {
		d.enteredCh <- struct{}{}
		// 故意忽略 ctx.Done()，等待测试在新一代运行就绪后再显式放行失败结果。
		<-d.releaseCh
		return true, err
	}
	return d.Driver.ExecuteProbe(ctx, containerID, kind, spec)
}

func (d *blockingProbeDriver) release() {
	select {
	case <-d.releaseCh:
	default:
		close(d.releaseCh)
	}
}

// TestAgentReadinessProbeTransitionsWithoutRestart 验证就绪探针失败不会触发容器重启，
// 仅在状态边沿切换 Ready 并上报 ReadinessFailed / ReadinessPassed 事件；同时覆盖真实 HTTP 探针路径。
func TestAgentReadinessProbeTransitionsWithoutRestart(t *testing.T) {
	t.Run("sim-probe", func(t *testing.T) {
		master := newFakeMaster(25 * time.Millisecond)
		_, dialOpts, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
			apiv1.RegisterAgentControlServiceServer(gs, master)
		})
		defer stopMaster()

		drv := sim.NewDriver(sim.SimConfig{})
		ag, err := agent.New(agent.Config{
			NodeID:     "node-ready-sim",
			MasterAddr: "passthrough:///bufconn",
			Capacity:   domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2048},
			DialOpts:   dialOpts,
		}, drv)
		if err != nil {
			t.Fatalf("agent.New failed: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		runDone := make(chan error, 1)
		go func() { runDone <- ag.Run(ctx) }()
		defer func() {
			cancel()
			if err := <-runDone; err != nil {
				t.Errorf("agent.Run failed: %v", err)
			}
		}()

		const ctrID = "ctr-ready-sim"
		drv.SetProbeFailure(ctrID, "readiness", errors.New("service warming up"))

		spec := baseSpec("app:ready", domain.RestartOnFailure, 2)
		spec.ReadinessProbe = &domain.ProbeSpec{
			Type:             domain.ProbeHTTP,
			Port:             8080,
			Path:             "/readyz",
			Period:           15 * time.Millisecond,
			Timeout:          100 * time.Millisecond,
			FailureThreshold: 2,
			SuccessThreshold: 1,
		}
		master.setDesired(apiv1.ContainerAssignment{ContainerID: ctrID, Epoch: 1, Spec: spec})

		waitFor(t, 2*time.Second, "ReadinessFailed event emitted while staying Running", func() bool {
			rep, ok := master.latestReport(ctrID)
			return ok &&
				rep.ActualState == domain.ActualRunning &&
				!rep.Ready &&
				strings.Contains(rep.ProbeMessage, "warming up") &&
				master.hasEvent(ctrID, "ReadinessFailed")
		})
		if got := drv.StartCount(ctrID); got != 1 {
			t.Fatalf("readiness failure must not restart container, got StartCount=%d", got)
		}

		// 清除故障后应自动切换 Ready=true 并上报 ReadinessPassed。
		drv.SetProbeFailure(ctrID, "readiness", nil)
		waitFor(t, 2*time.Second, "ReadinessPassed event emitted and Ready=true", func() bool {
			rep, ok := master.latestReport(ctrID)
			return ok &&
				rep.ActualState == domain.ActualRunning &&
				rep.Ready &&
				rep.ProbeMessage == "" &&
				master.hasEvent(ctrID, "ReadinessPassed")
		})
		if got := drv.StartCount(ctrID); got != 1 {
			t.Fatalf("readiness recovery must not restart container, got StartCount=%d", got)
		}
		master.assertNoInvalidState(t)
	})

	t.Run("http-probe-via-proc", func(t *testing.T) {
		var readyFlag sync.Mutex
		isHealthy := false
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/healthz" {
				http.NotFound(w, r)
				return
			}
			readyFlag.Lock()
			ok := isHealthy
			readyFlag.Unlock()
			if !ok {
				http.Error(w, "not ready", http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		_, portStr, err := net.SplitHostPort(srv.Listener.Addr().String())
		if err != nil {
			t.Fatalf("split http addr failed: %v", err)
		}
		port, err := strconv.Atoi(portStr)
		if err != nil {
			t.Fatalf("atoi http port failed: %v", err)
		}

		master := newFakeMaster(25 * time.Millisecond)
		_, dialOpts, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
			apiv1.RegisterAgentControlServiceServer(gs, master)
		})
		defer stopMaster()

		drv, err := proc.NewDriver(t.TempDir(), runtime.NewPortAllocator(23000, 23020, false))
		if err != nil {
			t.Fatalf("proc.NewDriver failed: %v", err)
		}
		ag, err := agent.New(agent.Config{
			NodeID:     "node-ready-http",
			MasterAddr: "passthrough:///bufconn",
			Capacity:   domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2048},
			DialOpts:   dialOpts,
		}, drv)
		if err != nil {
			t.Fatalf("agent.New failed: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		runDone := make(chan error, 1)
		go func() { runDone <- ag.Run(ctx) }()
		defer func() {
			cancel()
			if err := <-runDone; err != nil {
				t.Errorf("agent.Run failed: %v", err)
			}
		}()

		const ctrID = "ctr-ready-http"
		spec := domain.ContainerSpec{
			Image:         "/bin/sh",
			Command:       []string{"/bin/sh", "-c", "sleep 30"},
			Resources:     domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 64},
			RestartPolicy: domain.RestartNever,
			ReadinessProbe: &domain.ProbeSpec{
				Type:             domain.ProbeHTTP,
				Port:             int32(port),
				Path:             "/healthz",
				Period:           20 * time.Millisecond,
				Timeout:          200 * time.Millisecond,
				FailureThreshold: 2,
				SuccessThreshold: 1,
			},
		}
		master.setDesired(apiv1.ContainerAssignment{ContainerID: ctrID, Epoch: 1, Spec: spec})

		waitFor(t, 3*time.Second, "http readiness failed emitted", func() bool {
			rep, ok := master.latestReport(ctrID)
			return ok && rep.ActualState == domain.ActualRunning && !rep.Ready && master.hasEvent(ctrID, "ReadinessFailed")
		})

		readyFlag.Lock()
		isHealthy = true
		readyFlag.Unlock()

		waitFor(t, 3*time.Second, "http readiness passed emitted", func() bool {
			rep, ok := master.latestReport(ctrID)
			return ok && rep.ActualState == domain.ActualRunning && rep.Ready && master.hasEvent(ctrID, "ReadinessPassed")
		})
	})

	t.Run("tcp-and-exec-probe-via-proc", func(t *testing.T) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen tcp probe port failed: %v", err)
		}
		defer ln.Close()
		go func() {
			for {
				c, acceptErr := ln.Accept()
				if acceptErr != nil {
					return
				}
				_ = c.Close()
			}
		}()
		_, portStr, err := net.SplitHostPort(ln.Addr().String())
		if err != nil {
			t.Fatalf("split tcp addr failed: %v", err)
		}
		port, err := strconv.Atoi(portStr)
		if err != nil {
			t.Fatalf("atoi tcp port failed: %v", err)
		}

		master := newFakeMaster(25 * time.Millisecond)
		_, dialOpts, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
			apiv1.RegisterAgentControlServiceServer(gs, master)
		})
		defer stopMaster()

		drv, err := proc.NewDriver(t.TempDir(), runtime.NewPortAllocator(23030, 23050, false))
		if err != nil {
			t.Fatalf("proc.NewDriver failed: %v", err)
		}
		ag, err := agent.New(agent.Config{
			NodeID:     "node-ready-tcp-exec",
			MasterAddr: "passthrough:///bufconn",
			Capacity:   domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2048},
			DialOpts:   dialOpts,
		}, drv)
		if err != nil {
			t.Fatalf("agent.New failed: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		runDone := make(chan error, 1)
		go func() { runDone <- ag.Run(ctx) }()
		defer func() {
			cancel()
			if err := <-runDone; err != nil {
				t.Errorf("agent.Run failed: %v", err)
			}
		}()

		const (
			tcpID  = "ctr-ready-tcp"
			execID = "ctr-ready-exec"
		)
		master.setDesired(
			apiv1.ContainerAssignment{
				ContainerID: tcpID,
				Epoch:       1,
				Spec: domain.ContainerSpec{
					Image:         "/bin/sh",
					Command:       []string{"/bin/sh", "-c", "sleep 30"},
					Resources:     domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 64},
					RestartPolicy: domain.RestartNever,
					ReadinessProbe: &domain.ProbeSpec{
						Type:             domain.ProbeTCP,
						Port:             int32(port),
						Period:           20 * time.Millisecond,
						Timeout:          200 * time.Millisecond,
						FailureThreshold: 2,
						SuccessThreshold: 1,
					},
				},
			},
			apiv1.ContainerAssignment{
				ContainerID: execID,
				Epoch:       1,
				Spec: domain.ContainerSpec{
					Image:         "/bin/sh",
					Command:       []string{"/bin/sh", "-c", "sleep 30"},
					Resources:     domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 64},
					RestartPolicy: domain.RestartNever,
					ReadinessProbe: &domain.ProbeSpec{
						Type:             domain.ProbeExec,
						Command:          []string{"/bin/sh", "-c", "exit 0"},
						Period:           20 * time.Millisecond,
						Timeout:          300 * time.Millisecond,
						FailureThreshold: 2,
						SuccessThreshold: 1,
					},
				},
			},
		)

		waitFor(t, 3*time.Second, "tcp and exec readiness probes both ready", func() bool {
			r1, ok1 := master.latestReport(tcpID)
			r2, ok2 := master.latestReport(execID)
			return ok1 && r1.Ready && master.hasEvent(tcpID, "ReadinessPassed") &&
				ok2 && r2.Ready && master.hasEvent(execID, "ReadinessPassed")
		})
	})
}

// TestAgentSubHeartbeatProbeRestartAndEventFlush 验证存活探针在长心跳间隔内仍能立即触发重启、
// 递增 RestartCount、并在首次 Heartbeat 失败时保留缓冲事件直至重试成功，最终在耗尽 MaxRestarts 后收敛为 ActualFailed。
func TestAgentSubHeartbeatProbeRestartAndEventFlush(t *testing.T) {
	master := newFakeMaster(300 * time.Millisecond)
	_, dialOpts, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
		apiv1.RegisterAgentControlServiceServer(gs, master)
	})
	defer stopMaster()

	drv := sim.NewDriver(sim.SimConfig{})
	ag, err := agent.New(agent.Config{
		NodeID:      "node-liveness",
		MasterAddr:  "passthrough:///bufconn",
		Capacity:    domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2048},
		BackoffBase: 25 * time.Millisecond,
		BackoffMax:  100 * time.Millisecond,
		DialOpts:    dialOpts,
	}, drv)
	if err != nil {
		t.Fatalf("agent.New failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- ag.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-runDone; err != nil {
			t.Errorf("agent.Run failed: %v", err)
		}
	}()

	const ctrID = "ctr-liveness"
	// 注入首轮带事件心跳失败（如 Master 闪断），验证 pendingEvents 不会在 RPC 报错时丢失。
	master.setFailNextEventHeartbeat(1, status.Error(codes.Unavailable, "temporary master blip"))
	drv.SetProbeFailure(ctrID, "liveness", errors.New("deadlock detected"))

	spec := baseSpec("app:live", domain.RestartOnFailure, 2)
	spec.LivenessProbe = &domain.ProbeSpec{
		Type:             domain.ProbeTCP,
		Port:             9000,
		Period:           20 * time.Millisecond,
		Timeout:          100 * time.Millisecond,
		FailureThreshold: 2,
		SuccessThreshold: 1,
	}
	master.setDesired(apiv1.ContainerAssignment{ContainerID: ctrID, Epoch: 1, Spec: spec})

	waitFor(t, 4*time.Second, "liveness exhausted max restarts and reported ActualFailed", func() bool {
		rep, ok := master.latestReport(ctrID)
		return ok && rep.ActualState == domain.ActualFailed && rep.RestartCount == 2
	})

	// 共启动 1（初始）+ 2（重启）= 3 次，全部发生在长心跳间隔驱动下并最终停止拉起。
	if got := drv.StartCount(ctrID); got != 3 {
		t.Fatalf("expected StartCount=3 (1 initial + 2 restarts), got %d", got)
	}
	if master.failedHeartbeatCount() < 1 {
		t.Fatalf("expected at least 1 failed heartbeat carrying buffered events")
	}

	waitFor(t, 2*time.Second, "all lifecycle and probe events flushed after heartbeat retry", func() bool {
		return master.hasEvent(ctrID, "Started") &&
			master.countEvents(ctrID, "LivenessFailed") == 3 &&
			master.countEvents(ctrID, "Restarting") == 2 &&
			master.hasEvent(ctrID, "Failed")
	})

	// 无 ReadinessProbe 的容器离开 ActualRunning 后 Ready 必须为 false。
	rep, ok := master.latestReport(ctrID)
	if !ok || rep.Ready {
		t.Fatalf("expected Ready=false on ActualFailed container, got ok=%v rep=%+v", ok, rep)
	}
	master.assertNoInvalidState(t)
}

// TestAgentStaleProbeGenerationIgnoredAcrossRestart 验证第 1 代被阻塞的慢探针在容器切到第 2 代后返回失败时，
// 不会污染第 2 代的 Ready/ProbeMessage 状态，也不会误触发第 2 代停止或重启。
func TestAgentStaleProbeGenerationIgnoredAcrossRestart(t *testing.T) {
	master := newFakeMaster(25 * time.Millisecond)
	_, masterDialOpts, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
		apiv1.RegisterAgentControlServiceServer(gs, master)
	})
	defer stopMaster()

	simDrv := sim.NewDriver(sim.SimConfig{})
	// 阻塞前 2 次探针调用（gen1 的 liveness 与 readiness），放行时均返回错误。
	drv := newBlockingProbeDriver(simDrv, 2, errors.New("stale gen1 failure"))
	defer drv.release()

	ag, err := agent.New(agent.Config{
		NodeID:     "node-stale-gen",
		MasterAddr: "passthrough:///bufconn",
		Capacity:   domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2048},
		DialOpts:   masterDialOpts,
	}, drv)
	if err != nil {
		t.Fatalf("agent.New failed: %v", err)
	}

	_, agentDialOpts, stopAgentGS := startBufconnServer(t, ag.RegisterOnGRPC)
	defer stopAgentGS()

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- ag.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-runDone; err != nil {
			t.Errorf("agent.Run failed: %v", err)
		}
	}()

	conn, err := apiv1.Dial(ctx, "passthrough:///bufconn", agentDialOpts...)
	if err != nil {
		t.Fatalf("dial agent failed: %v", err)
	}
	defer conn.Close()
	agentClient := apiv1.NewNodeAgentServiceClient(conn)

	const ctrID = "ctr-stale-gen"
	spec := baseSpec("app:gen", domain.RestartOnFailure, 2)
	spec.LivenessProbe = &domain.ProbeSpec{
		Type:             domain.ProbeHTTP,
		Port:             8080,
		Path:             "/live",
		Period:           20 * time.Millisecond,
		Timeout:          500 * time.Millisecond,
		FailureThreshold: 1,
		SuccessThreshold: 1,
	}
	spec.ReadinessProbe = &domain.ProbeSpec{
		Type:             domain.ProbeHTTP,
		Port:             8080,
		Path:             "/ready",
		Period:           20 * time.Millisecond,
		Timeout:          500 * time.Millisecond,
		FailureThreshold: 1,
		SuccessThreshold: 1,
	}

	master.setDesired(apiv1.ContainerAssignment{ContainerID: ctrID, Epoch: 1, Spec: spec})
	// 等待 gen1 的 liveness 和 readiness 两个探针都卡在阻塞回调中。
	for i := 0; i < 2; i++ {
		select {
		case <-drv.enteredCh:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for gen1 probe #%d to enter ExecuteProbe", i+1)
		}
	}

	// 在 gen1 探针仍阻塞期间，先更新 master 期望避免心跳回退，再通过 DispatchContainer 切到 Epoch 2（gen2）。
	master.setDesired(apiv1.ContainerAssignment{ContainerID: ctrID, Epoch: 2, Spec: spec})
	if ack, err := agentClient.DispatchContainer(ctx, &apiv1.DispatchReq{
		Assignment: apiv1.ContainerAssignment{ContainerID: ctrID, Epoch: 2, Spec: spec},
	}); err != nil || !ack.Accepted {
		t.Fatalf("DispatchContainer epoch 2 failed: ack=%+v err=%v", ack, err)
	}

	waitFor(t, 2*time.Second, "epoch 2 container healthy and Ready=true", func() bool {
		rep, ok := master.latestReport(ctrID)
		return ok && rep.Epoch == 2 && rep.ActualState == domain.ActualRunning && rep.Ready
	})

	// 放行 gen1 的阻塞探针使其返回失败；因 gen/epoch 不匹配，必须被完全忽略。
	drv.release()
	prevHB := master.heartbeatCount()
	waitFor(t, 2*time.Second, "several heartbeats after releasing stale gen1 probes", func() bool {
		return master.heartbeatCount() >= prevHB+5
	})

	rep, ok := master.latestReport(ctrID)
	if !ok || rep.Epoch != 2 || rep.ActualState != domain.ActualRunning || !rep.Ready || rep.ProbeMessage != "" {
		t.Fatalf("stale gen1 failure corrupted gen2 state: ok=%v rep=%+v", ok, rep)
	}
	if got := simDrv.StartCount(ctrID); got != 2 {
		t.Fatalf("stale gen1 failure must not trigger spurious restart, StartCount=%d", got)
	}
	if master.hasEvent(ctrID, "LivenessFailed") || master.hasEvent(ctrID, "ReadinessFailed") {
		t.Fatalf("stale gen1 failure must not emit probe failure events: %+v", master.allEvents())
	}
	master.assertNoInvalidState(t)
}

// TestNodeAgentExecStreamCancelKillsProcess 覆盖 NodeAgentService.Exec 的首帧握手校验、
// 状态码映射、双向 stdin/stdout/stderr/exitCode 传递，以及客户端取消 ctx 后迅速杀死子进程。
func TestNodeAgentExecStreamCancelKillsProcess(t *testing.T) {
	master := newFakeMaster(50 * time.Millisecond)
	_, masterDialOpts, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
		apiv1.RegisterAgentControlServiceServer(gs, master)
	})
	defer stopMaster()

	drv, err := proc.NewDriver(t.TempDir(), runtime.NewPortAllocator(23100, 23120, false))
	if err != nil {
		t.Fatalf("proc.NewDriver failed: %v", err)
	}
	ag, err := agent.New(agent.Config{
		NodeID:     "node-exec",
		MasterAddr: "passthrough:///bufconn",
		Capacity:   domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2048},
		DialOpts:   masterDialOpts,
	}, drv)
	if err != nil {
		t.Fatalf("agent.New failed: %v", err)
	}

	_, agentDialOpts, stopAgentGS := startBufconnServer(t, ag.RegisterOnGRPC)
	defer stopAgentGS()

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- ag.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-runDone; err != nil {
			t.Errorf("agent.Run failed: %v", err)
		}
	}()

	conn, err := apiv1.Dial(ctx, "passthrough:///bufconn", agentDialOpts...)
	if err != nil {
		t.Fatalf("dial agent failed: %v", err)
	}
	defer conn.Close()
	client := apiv1.NewNodeAgentServiceClient(conn)

	// 1. 缺少 Init 首帧必须返回 InvalidArgument。
	badStream, err := client.Exec(ctx)
	if err != nil {
		t.Fatalf("open bad exec stream failed: %v", err)
	}
	if err := badStream.Send(&apiv1.ExecFrame{Stream: "stdin", Data: []byte("hi")}); err != nil {
		t.Fatalf("send bad frame failed: %v", err)
	}
	if _, err := badStream.Recv(); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for missing Init frame, got %v", err)
	}

	// 2. 未知容器必须返回 NotFound。
	missingStream, err := client.Exec(ctx)
	if err != nil {
		t.Fatalf("open missing exec stream failed: %v", err)
	}
	if err := missingStream.Send(&apiv1.ExecFrame{Init: &apiv1.ExecInit{
		ContainerID: "no-such-ctr",
		Command:     []string{"/bin/echo", "hi"},
	}}); err != nil {
		t.Fatalf("send missing init failed: %v", err)
	}
	if _, err := missingStream.Recv(); status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound for unknown container, got %v", err)
	}

	// 3. 非运行容器必须返回 FailedPrecondition。
	const stoppedID = "ctr-exec-stopped"
	stoppedSpec := domain.ContainerSpec{
		Image:         "/bin/sh",
		Command:       []string{"/bin/sh", "-c", "sleep 30"},
		Resources:     domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 64},
		RestartPolicy: domain.RestartNever,
	}
	master.setDesired(apiv1.ContainerAssignment{ContainerID: stoppedID, Epoch: 1, Spec: stoppedSpec})
	waitFor(t, 2*time.Second, "stoppedID running before stop", func() bool {
		st, err := drv.Inspect(ctx, stoppedID)
		return err == nil && st.State == runtime.StateRunning
	})
	if _, err := client.StopContainer(ctx, &apiv1.StopReq{ContainerID: stoppedID, Epoch: 1}); err != nil {
		t.Fatalf("StopContainer failed: %v", err)
	}
	stoppedStream, err := client.Exec(ctx)
	if err != nil {
		t.Fatalf("open stopped exec stream failed: %v", err)
	}
	if err := stoppedStream.Send(&apiv1.ExecFrame{Init: &apiv1.ExecInit{
		ContainerID: stoppedID,
		Command:     []string{"/bin/echo", "hi"},
	}}); err != nil {
		t.Fatalf("send stopped init failed: %v", err)
	}
	if _, err := stoppedStream.Recv(); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for stopped container, got %v", err)
	}

	// 4. 正常容器验证 stdin -> stdout/stderr + CloseStdin + exitCode=7。
	const ctrID = "ctr-exec-run"
	runSpec := domain.ContainerSpec{
		Image:         "/bin/sh",
		Command:       []string{"/bin/sh", "-c", "sleep 30"},
		Resources:     domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 64},
		RestartPolicy: domain.RestartNever,
	}
	master.setDesired(apiv1.ContainerAssignment{ContainerID: ctrID, Epoch: 1, Spec: runSpec})
	waitFor(t, 2*time.Second, "exec container running", func() bool {
		st, err := drv.Inspect(ctx, ctrID)
		return err == nil && st.State == runtime.StateRunning
	})

	ioStream, err := client.Exec(ctx)
	if err != nil {
		t.Fatalf("open io exec stream failed: %v", err)
	}
	if err := ioStream.Send(&apiv1.ExecFrame{Init: &apiv1.ExecInit{
		ContainerID: ctrID,
		Command:     []string{"/bin/sh", "-c", "cat; echo err-line >&2; exit 7"},
	}}); err != nil {
		t.Fatalf("send io init failed: %v", err)
	}
	if err := ioStream.Send(&apiv1.ExecFrame{Stream: "stdin", Data: []byte("hello-exec\n"), CloseStdin: true}); err != nil {
		t.Fatalf("send stdin frame failed: %v", err)
	}
	var stdoutBuf, stderrBuf bytes.Buffer
	var gotExited bool
	var gotCode int32
	for {
		frame, recvErr := ioStream.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		if recvErr != nil {
			t.Fatalf("io exec Recv failed: %v", recvErr)
		}
		switch frame.Stream {
		case "stdout":
			stdoutBuf.Write(frame.Data)
		case "stderr":
			stderrBuf.Write(frame.Data)
		}
		if frame.Exited {
			gotExited = true
			gotCode = frame.ExitCode
		}
	}
	if !gotExited || gotCode != 7 {
		t.Fatalf("expected Exited=true code=7, got exited=%v code=%d", gotExited, gotCode)
	}
	if stdoutBuf.String() != "hello-exec\n" || stderrBuf.String() != "err-line\n" {
		t.Fatalf("unexpected io output: stdout=%q stderr=%q", stdoutBuf.String(), stderrBuf.String())
	}

	// 5. 核心用例：执行 sleep 30 并在读取子进程 PID 后取消客户端 ctx，验证迅速退出且无残留进程。
	execCtx, execCancel := context.WithCancel(ctx)
	sleepStream, err := client.Exec(execCtx)
	if err != nil {
		execCancel()
		t.Fatalf("open sleep exec stream failed: %v", err)
	}
	if err := sleepStream.Send(&apiv1.ExecFrame{Init: &apiv1.ExecInit{
		ContainerID: ctrID,
		Command:     []string{"/bin/sh", "-c", "echo $$; exec sleep 30"},
	}}); err != nil {
		execCancel()
		t.Fatalf("send sleep init failed: %v", err)
	}

	var pidText strings.Builder
	var childPID int
	for childPID == 0 {
		frame, recvErr := sleepStream.Recv()
		if recvErr != nil {
			execCancel()
			t.Fatalf("failed receiving child pid: %v", recvErr)
		}
		if frame.Stream == "stdout" {
			pidText.Write(frame.Data)
			if line, _, ok := strings.Cut(pidText.String(), "\n"); ok {
				parsed, parseErr := strconv.Atoi(strings.TrimSpace(line))
				if parseErr != nil {
					execCancel()
					t.Fatalf("parse child pid %q failed: %v", line, parseErr)
				}
				childPID = parsed
			}
		}
	}
	t.Cleanup(func() {
		if processAlive(childPID) {
			_ = syscall.Kill(-childPID, syscall.SIGKILL)
			_ = syscall.Kill(childPID, syscall.SIGKILL)
		}
	})

	cancelAt := time.Now()
	execCancel()
	for {
		_, recvErr := sleepStream.Recv()
		if recvErr != nil {
			if status.Code(recvErr) != codes.Canceled {
				t.Fatalf("expected Canceled after client ctx cancel, got %v", recvErr)
			}
			break
		}
	}
	if elapsed := time.Since(cancelAt); elapsed > 2*time.Second {
		t.Fatalf("exec stream took too long to stop after cancel: %s", elapsed)
	}
	waitFor(t, 2*time.Second, fmt.Sprintf("exec child pid %d terminated", childPID), func() bool {
		return !processAlive(childPID)
	})
}

// TestNodeAgentGetStatsAndHeartbeatStats 验证 Heartbeat 附带 running 容器的 Stats 快照，
// 以及 NodeAgentService.GetStats 支持单容器查询、空 ID 全量查询和未知容器 NotFound 映射。
func TestNodeAgentGetStatsAndHeartbeatStats(t *testing.T) {
	master := newFakeMaster(25 * time.Millisecond)
	_, masterDialOpts, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
		apiv1.RegisterAgentControlServiceServer(gs, master)
	})
	defer stopMaster()

	drv := sim.NewDriver(sim.SimConfig{})
	ag, err := agent.New(agent.Config{
		NodeID:     "node-stats",
		MasterAddr: "passthrough:///bufconn",
		Capacity:   domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2048},
		DialOpts:   masterDialOpts,
	}, drv)
	if err != nil {
		t.Fatalf("agent.New failed: %v", err)
	}

	_, agentDialOpts, stopAgentGS := startBufconnServer(t, ag.RegisterOnGRPC)
	defer stopAgentGS()

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- ag.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-runDone; err != nil {
			t.Errorf("agent.Run failed: %v", err)
		}
	}()

	conn, err := apiv1.Dial(ctx, "passthrough:///bufconn", agentDialOpts...)
	if err != nil {
		t.Fatalf("dial agent failed: %v", err)
	}
	defer conn.Close()
	client := apiv1.NewNodeAgentServiceClient(conn)

	const ctrID = "ctr-stats"
	master.setDesired(apiv1.ContainerAssignment{
		ContainerID: ctrID,
		Epoch:       3,
		Spec:        baseSpec("app:stats", domain.RestartOnFailure, 1),
	})

	waitFor(t, 2*time.Second, "heartbeat report includes populated Stats and Ready=true", func() bool {
		rep, ok := master.latestReport(ctrID)
		return ok && rep.ActualState == domain.ActualRunning &&
			rep.Ready &&
			rep.Stats != nil &&
			rep.Stats.NodeID == "node-stats" &&
			rep.Stats.Epoch == 3 &&
			rep.Stats.MemoryLimitBytes == 128*1024*1024
	})

	singleResp, err := client.GetStats(ctx, &apiv1.GetStatsReq{ContainerID: ctrID})
	if err != nil {
		t.Fatalf("GetStats single failed: %v", err)
	}
	if len(singleResp.Stats) != 1 || singleResp.Stats[0].ContainerID != ctrID || singleResp.Stats[0].NodeID != "node-stats" {
		t.Fatalf("unexpected single GetStats resp: %+v", singleResp)
	}

	allResp, err := client.GetStats(ctx, &apiv1.GetStatsReq{})
	if err != nil {
		t.Fatalf("GetStats all failed: %v", err)
	}
	if len(allResp.Stats) != 1 || allResp.Stats[0].ContainerID != ctrID {
		t.Fatalf("unexpected all GetStats resp: %+v", allResp)
	}

	if _, err := client.GetStats(ctx, &apiv1.GetStatsReq{ContainerID: "missing-ctr"}); status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound for missing container stats, got %v", err)
	}
}

// TestAgentAttachStatsDropsCrossEpochAndEnforcesBatchBudget 回归验证：
// 1. 快照与锁外 Stats 之间发生换代（st.Epoch != 0 && st.Epoch != t.epoch）时必须丢弃跨代样本；
// 2. 多容器慢 Stats 必须共享单次心跳批次总预算，避免按容器串行累加超时拖垮心跳周期。
func TestAgentAttachStatsDropsCrossEpochAndEnforcesBatchBudget(t *testing.T) {
	t.Run("drops cross-epoch stats", func(t *testing.T) {
		master := newFakeMaster(30 * time.Millisecond)
		_, masterDialOpts, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
			apiv1.RegisterAgentControlServiceServer(gs, master)
		})
		defer stopMaster()

		var (
			returnMismatch atomic.Bool
			statsCalls     atomic.Int32
		)
		returnMismatch.Store(true)
		drv := &gatedDriver{
			Driver: sim.NewDriver(sim.SimConfig{}),
			onStats: func(_ context.Context, id string) (domain.ContainerStats, bool, error) {
				statsCalls.Add(1)
				if returnMismatch.Load() {
					return domain.ContainerStats{
						ContainerID: id,
						NodeID:      "node-cross-epoch",
						Epoch:       4, // 刻意与分配的 Epoch=3 不一致，模拟锁外采样期间换代
						CPUPercent:  99.9,
					}, true, nil
				}
				return domain.ContainerStats{
					ContainerID: id,
					NodeID:      "node-cross-epoch",
					Epoch:       3,
					CPUPercent:  12.5,
				}, true, nil
			},
		}

		ag, err := agent.New(agent.Config{
			NodeID:     "node-cross-epoch",
			MasterAddr: "passthrough:///bufconn",
			Capacity:   domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2048},
			DialOpts:   masterDialOpts,
		}, drv)
		if err != nil {
			t.Fatalf("agent.New failed: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		runDone := make(chan error, 1)
		go func() { runDone <- ag.Run(ctx) }()
		defer func() {
			cancel()
			if err := <-runDone; err != nil {
				t.Errorf("agent.Run failed: %v", err)
			}
		}()

		const ctrID = "ctr-epoch"
		master.setDesired(apiv1.ContainerAssignment{
			ContainerID: ctrID,
			Epoch:       3,
			Spec:        baseSpec("app:epoch", domain.RestartOnFailure, 1),
		})

		waitFor(t, 2*time.Second, "running report observed after stats sampled", func() bool {
			rep, ok := master.latestReport(ctrID)
			return ok && rep.ActualState == domain.ActualRunning && statsCalls.Load() >= 2
		})
		rep, ok := master.latestReport(ctrID)
		if !ok || rep.Stats != nil {
			t.Fatalf("expected cross-epoch stats (epoch=4 vs target=3) to be dropped, got report=%+v", rep)
		}

		// 恢复返回匹配 Epoch=3 后，Stats 必须正常挂载。
		returnMismatch.Store(false)
		waitFor(t, 2*time.Second, "matching epoch stats attached", func() bool {
			r, exists := master.latestReport(ctrID)
			return exists && r.Stats != nil && r.Stats.Epoch == 3 && r.Stats.CPUPercent == 12.5
		})
	})

	t.Run("shares total sampling budget across slow containers", func(t *testing.T) {
		master := newFakeMaster(30 * time.Millisecond)
		_, masterDialOpts, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
			apiv1.RegisterAgentControlServiceServer(gs, master)
		})
		defer stopMaster()

		type batchRecord struct {
			deadlines []time.Time
			elapsed   time.Duration
			ids       []string
		}
		var (
			mu       sync.Mutex
			slowMode atomic.Bool
			inFlight bool
			batch    batchRecord
			startAt  time.Time
			doneCh   = make(chan batchRecord, 1)
		)
		drv := &gatedDriver{
			Driver: sim.NewDriver(sim.SimConfig{}),
			onStats: func(statsCtx context.Context, id string) (domain.ContainerStats, bool, error) {
				if !slowMode.Load() {
					return domain.ContainerStats{ContainerID: id, Epoch: 1, CPUPercent: 1.0}, true, nil
				}
				mu.Lock()
				if !inFlight {
					inFlight = true
					startAt = time.Now()
					batch = batchRecord{}
				}
				if dl, hasDL := statsCtx.Deadline(); hasDL {
					batch.deadlines = append(batch.deadlines, dl)
				}
				batch.ids = append(batch.ids, id)
				mu.Unlock()

				select {
				case <-time.After(300 * time.Millisecond):
					mu.Lock()
					if len(batch.ids) >= 4 {
						batch.elapsed = time.Since(startAt)
						rec := batch
						mu.Unlock()
						select {
						case doneCh <- rec:
						default:
						}
					} else {
						mu.Unlock()
					}
					return domain.ContainerStats{ContainerID: id, Epoch: 1, CPUPercent: 1.0}, true, nil
				case <-statsCtx.Done():
					mu.Lock()
					batch.elapsed = time.Since(startAt)
					rec := batch
					mu.Unlock()
					select {
					case doneCh <- rec:
					default:
					}
					return domain.ContainerStats{}, true, statsCtx.Err()
				}
			},
		}

		ag, err := agent.New(agent.Config{
			NodeID:     "node-stats-budget",
			MasterAddr: "passthrough:///bufconn",
			Capacity:   domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4096},
			DialOpts:   masterDialOpts,
		}, drv)
		if err != nil {
			t.Fatalf("agent.New failed: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		runDone := make(chan error, 1)
		go func() { runDone <- ag.Run(ctx) }()
		defer func() {
			cancel()
			if err := <-runDone; err != nil {
				t.Errorf("agent.Run failed: %v", err)
			}
		}()

		assignments := make([]apiv1.ContainerAssignment, 0, 4)
		for _, id := range []string{"ctr-1", "ctr-2", "ctr-3", "ctr-4"} {
			assignments = append(assignments, apiv1.ContainerAssignment{
				ContainerID: id,
				Epoch:       1,
				Spec:        baseSpec("app:slow-stats", domain.RestartOnFailure, 1),
			})
		}
		master.setDesired(assignments...)

		waitFor(t, 3*time.Second, "all four containers reported running", func() bool {
			for _, id := range []string{"ctr-1", "ctr-2", "ctr-3", "ctr-4"} {
				r, ok := master.latestReport(id)
				if !ok || r.ActualState != domain.ActualRunning {
					return false
				}
			}
			return true
		})

		// 开启慢采样模式，捕获包含全部 4 个运行容器的完整批次。
		slowMode.Store(true)

		// 等待至少 2 个容器进入同一批采样并因共享预算（500ms）截止返回。
		var rec batchRecord
		deadline := time.After(4 * time.Second)
		for {
			select {
			case candidate := <-doneCh:
				if len(candidate.ids) >= 2 {
					rec = candidate
				} else {
					mu.Lock()
					inFlight = false
					mu.Unlock()
					continue
				}
			case <-deadline:
				t.Fatal("timed out waiting for multi-container shared stats budget cutoff")
			}
			break
		}

		// 共享 500ms 预算下：前 2 个容器必须看到同一截止时间（误差 < 20ms），总耗时 < 900ms，
		// 且不会把 4 个容器全部串联采样完（len(rec.ids) < 4）。
		if len(rec.deadlines) < 2 {
			t.Fatalf("expected at least 2 deadlines in batch, got %d", len(rec.deadlines))
		}
		if diff := rec.deadlines[1].Sub(rec.deadlines[0]); diff > 20*time.Millisecond || diff < -20*time.Millisecond {
			t.Fatalf("expected shared batch deadline across containers, got diff=%v (%v vs %v)", diff, rec.deadlines[0], rec.deadlines[1])
		}
		if len(rec.ids) >= 4 {
			t.Fatalf("expected shared budget to cut off remaining containers before sampling all 4, got ids=%v", rec.ids)
		}
		if rec.elapsed >= 900*time.Millisecond {
			t.Fatalf("expected shared budget cutoff < 900ms, got %v", rec.elapsed)
		}
	})
}

// hookedMaster 在 fakeMaster 之上增加可选的 Heartbeat 拦截钩子，便于在测试中精确制造“心跳在途”窗口。
type hookedMaster struct {
	*fakeMaster
	mu          sync.Mutex
	onHeartbeat func(req *apiv1.HeartbeatReq)
}

func (m *hookedMaster) Heartbeat(ctx context.Context, req *apiv1.HeartbeatReq) (*apiv1.HeartbeatResp, error) {
	m.mu.Lock()
	fn := m.onHeartbeat
	m.mu.Unlock()
	if fn != nil {
		fn(req)
	}
	return m.fakeMaster.Heartbeat(ctx, req)
}

func (m *hookedMaster) setOnHeartbeat(fn func(req *apiv1.HeartbeatReq)) {
	m.mu.Lock()
	m.onHeartbeat = fn
	m.mu.Unlock()
}

// gatedDriver 包装 *sim.Driver，提供 Stop、Inspect、ExecuteProbe 与 Exec 钩子以确定性复现并发竞态。
type gatedDriver struct {
	*sim.Driver
	onStop    func(ctx context.Context, id string, grace time.Duration)
	onInspect func(ctx context.Context, id string)
	onProbe   func(ctx context.Context, id, kind string, spec domain.ProbeSpec) (bool, error)
	onExec    func(ctx context.Context, id string, opts runtime.ExecOptions) (int, error)
	onStats   func(ctx context.Context, id string) (domain.ContainerStats, bool, error)
}

func (d *gatedDriver) Stop(ctx context.Context, id string, grace time.Duration) error {
	if d.onStop != nil {
		d.onStop(ctx, id, grace)
	}
	return d.Driver.Stop(ctx, id, grace)
}

func (d *gatedDriver) Inspect(ctx context.Context, id string) (runtime.RuntimeStatus, error) {
	if d.onInspect != nil {
		d.onInspect(ctx, id)
	}
	return d.Driver.Inspect(ctx, id)
}

func (d *gatedDriver) ExecuteProbe(ctx context.Context, id, kind string, spec domain.ProbeSpec) (bool, error) {
	if d.onProbe != nil {
		return d.onProbe(ctx, id, kind, spec)
	}
	return d.Driver.ExecuteProbe(ctx, id, kind, spec)
}

func (d *gatedDriver) Exec(ctx context.Context, id string, opts runtime.ExecOptions) (int, error) {
	if d.onExec != nil {
		return d.onExec(ctx, id, opts)
	}
	return d.Driver.Exec(ctx, id, opts)
}

func (d *gatedDriver) Stats(ctx context.Context, id string) (domain.ContainerStats, error) {
	if d.onStats != nil {
		if st, handled, err := d.onStats(ctx, id); handled {
			return st, err
		}
	}
	return d.Driver.Stats(ctx, id)
}

func closeOnce(ch chan struct{}, once *sync.Once) {
	once.Do(func() { close(ch) })
}

// TestAgentProbeEdgesDoNotSkipImplicitStop 回归验证：心跳 RPC 在途期间发生 LivenessFailed、
// ReadinessPassed 与 ReadinessFailed 边沿且控制面返回空 DesiredAssignments 时，
// Step B 仍必须执行隐式停机，不得因探针递增 mutationSeq 而误跳过停机或误重启容器。
func TestAgentProbeEdgesDoNotSkipImplicitStop(t *testing.T) {
	baseMaster := newFakeMaster(200 * time.Millisecond)
	master := &hookedMaster{fakeMaster: baseMaster}
	_, dialOpts, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
		apiv1.RegisterAgentControlServiceServer(gs, master)
	})
	defer stopMaster()

	blockerStopEntered := make(chan struct{})
	var blockerStopEnteredOnce sync.Once
	releaseBlockerStop := make(chan struct{})
	var releaseBlockerStopOnce sync.Once

	liveEntered := make(chan struct{})
	var liveEnteredOnce sync.Once
	releaseLive := make(chan struct{})
	var releaseLiveOnce sync.Once
	liveReturned := make(chan struct{})
	var liveReturnedOnce sync.Once

	readyFailEntered1 := make(chan struct{})
	readyFailEntered2 := make(chan struct{})
	releaseReadyFail1 := make(chan struct{})
	releaseReadyFail2 := make(chan struct{})
	var releaseReadyFail1Once, releaseReadyFail2Once sync.Once

	readyPassEntered1 := make(chan struct{})
	readyPassEntered2 := make(chan struct{})
	releaseReadyPass1 := make(chan struct{})
	releaseReadyPass2 := make(chan struct{})
	var releaseReadyPass1Once, releaseReadyPass2Once sync.Once

	hbInFlight := make(chan struct{})
	var hbInFlightOnce sync.Once
	releaseHB := make(chan struct{})
	var releaseHBOnce sync.Once
	hbReturned := make(chan struct{})
	var hbReturnedOnce sync.Once

	var probeMu sync.Mutex
	calls := make(map[string]int)

	simDrv := sim.NewDriver(sim.SimConfig{})
	drv := &gatedDriver{
		Driver: simDrv,
		onStop: func(_ context.Context, id string, _ time.Duration) {
			if id == "ctr-blocker" {
				closeOnce(blockerStopEntered, &blockerStopEnteredOnce)
				<-releaseBlockerStop
			}
		},
		onProbe: func(_ context.Context, id, kind string, _ domain.ProbeSpec) (bool, error) {
			key := id + ":" + kind
			probeMu.Lock()
			calls[key]++
			n := calls[key]
			probeMu.Unlock()

			switch key {
			case "ctr-live:liveness":
				if n == 1 {
					closeOnce(liveEntered, &liveEnteredOnce)
					<-releaseLive
					closeOnce(liveReturned, &liveReturnedOnce)
					return true, errors.New("live boom")
				}
				return true, errors.New("live boom")
			case "ctr-ready-fail:readiness":
				if n == 1 {
					close(readyFailEntered1)
					<-releaseReadyFail1
					return true, errors.New("ready boom")
				}
				if n == 2 {
					close(readyFailEntered2)
					<-releaseReadyFail2
				}
				return true, errors.New("ready boom")
			case "ctr-ready-pass:readiness":
				if n == 1 {
					close(readyPassEntered1)
					<-releaseReadyPass1
					return true, nil
				}
				if n == 2 {
					close(readyPassEntered2)
					<-releaseReadyPass2
				}
				return true, nil
			default:
				return true, nil
			}
		},
	}

	ag, err := agent.New(agent.Config{
		NodeID:      "node-probe-seq",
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
	go func() { runDone <- ag.Run(ctx) }()
	defer func() {
		// 先放行所有阻塞钩子再取消并等待 agent.Run 退出，避免 t.Fatalf 早退时 reconcileMu 与 <-runDone 死锁。
		closeOnce(releaseLive, &releaseLiveOnce)
		closeOnce(releaseReadyFail1, &releaseReadyFail1Once)
		closeOnce(releaseReadyFail2, &releaseReadyFail2Once)
		closeOnce(releaseReadyPass1, &releaseReadyPass1Once)
		closeOnce(releaseReadyPass2, &releaseReadyPass2Once)
		closeOnce(releaseHB, &releaseHBOnce)
		closeOnce(releaseBlockerStop, &releaseBlockerStopOnce)
		cancel()
		if err := <-runDone; err != nil {
			t.Errorf("agent.Run failed: %v", err)
		}
	}()

	liveSpec := baseSpec("app:live", domain.RestartOnFailure, 2)
	liveSpec.LivenessProbe = &domain.ProbeSpec{
		Type: domain.ProbeTCP, Port: 8080, Period: 15 * time.Millisecond, Timeout: 200 * time.Millisecond, FailureThreshold: 1, SuccessThreshold: 1,
	}
	readySpec := baseSpec("app:ready", domain.RestartNever, 0)
	readySpec.ReadinessProbe = &domain.ProbeSpec{
		Type: domain.ProbeHTTP, Port: 8080, Path: "/ready", Period: 15 * time.Millisecond, Timeout: 200 * time.Millisecond, FailureThreshold: 1, SuccessThreshold: 1,
	}
	blockerSpec := baseSpec("app:blocker", domain.RestartNever, 0)

	master.setDesired(
		apiv1.ContainerAssignment{ContainerID: "ctr-blocker", Epoch: 1, Spec: blockerSpec},
		apiv1.ContainerAssignment{ContainerID: "ctr-live", Epoch: 1, Spec: liveSpec},
		apiv1.ContainerAssignment{ContainerID: "ctr-ready-fail", Epoch: 1, Spec: readySpec},
		apiv1.ContainerAssignment{ContainerID: "ctr-ready-pass", Epoch: 1, Spec: readySpec},
	)

	// 等待 4 个容器均已上报 Running，且 3 个探针均阻塞在各自第 1 次回调中。
	waitFor(t, 2*time.Second, "all 4 containers running", func() bool {
		for _, id := range []string{"ctr-blocker", "ctr-live", "ctr-ready-fail", "ctr-ready-pass"} {
			rep, ok := master.latestReport(id)
			if !ok || rep.ActualState != domain.ActualRunning {
				return false
			}
		}
		return true
	})
	for name, ch := range map[string]chan struct{}{
		"live":       liveEntered,
		"ready-fail": readyFailEntered1,
		"ready-pass": readyPassEntered1,
	} {
		select {
		case <-ch:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for %s probe #1 to enter", name)
		}
	}

	// 移出 ctr-blocker，使 reconcileWorker 阻塞在 Stop("ctr-blocker") 内持有 reconcileMu。
	master.setDesired(
		apiv1.ContainerAssignment{ContainerID: "ctr-live", Epoch: 1, Spec: liveSpec},
		apiv1.ContainerAssignment{ContainerID: "ctr-ready-fail", Epoch: 1, Spec: readySpec},
		apiv1.ContainerAssignment{ContainerID: "ctr-ready-pass", Epoch: 1, Spec: readySpec},
	)
	select {
	case <-blockerStopEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for ctr-blocker stop to hold reconcileMu")
	}

	// 拦截下一拍心跳：snapshotHeartbeatLocked 已采完 hbSeq，此时所有 3 个容器仍为 Running。
	master.setOnHeartbeat(func(_ *apiv1.HeartbeatReq) {
		hbInFlightOnce.Do(func() {
			close(hbInFlight)
			<-releaseHB
			// 在本次响应返回前清空钩子，避免阻塞后续上报心跳，并通过 hbReturned 同步。
			master.setOnHeartbeat(nil)
			closeOnce(hbReturned, &hbReturnedOnce)
		})
	})
	select {
	case <-hbInFlight:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for in-flight heartbeat")
	}

	// 在心跳在途且 reconcileMu 被占用的窗口内触发 ReadinessPassed、ReadinessFailed 与 LivenessFailed。
	closeOnce(releaseReadyPass1, &releaseReadyPass1Once)
	closeOnce(releaseReadyFail1, &releaseReadyFail1Once)
	for name, ch := range map[string]chan struct{}{
		"ready-pass #2": readyPassEntered2,
		"ready-fail #2": readyFailEntered2,
	} {
		select {
		case <-ch:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for %s (ensuring applyReadinessResult finished)", name)
		}
	}
	closeOnce(releaseLive, &releaseLiveOnce)
	<-liveReturned
	// applyLivenessResult 仅执行极短内存赋值并退出循环，预留足够时间确保 livenessFailedGen 已落盘。
	time.Sleep(50 * time.Millisecond)

	// 让在途心跳返回空 DesiredAssignments，并等待 enqueuePendingHeartbeat 落盘后再释放 reconcileMu。
	master.setDesired()
	closeOnce(releaseHB, &releaseHBOnce)
	select {
	case <-hbReturned:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for in-flight heartbeat to return")
	}
	// 等待极短窗口确保 HeartbeatResp 入队 pendingHB 后再放行 Stop("ctr-blocker")，
	// 防止 reconcileWorker 先走 handleLivenessFailuresLocked 掩盖 Step B 的判定。
	time.Sleep(20 * time.Millisecond)
	prevHB := master.heartbeatCount()
	closeOnce(releaseBlockerStop, &releaseBlockerStopOnce)

	waitFor(t, 2*time.Second, "post-implicit-stop heartbeats flushed", func() bool {
		return master.heartbeatCount() >= prevHB+2
	})

	// 确认两个就绪边沿事件确实在本次在途窗口内发生。
	if !master.hasEvent("ctr-ready-pass", "ReadinessPassed") {
		t.Fatalf("expected ReadinessPassed event for ctr-ready-pass, got events=%+v", master.allEvents())
	}
	if !master.hasEvent("ctr-ready-fail", "ReadinessFailed") {
		t.Fatalf("expected ReadinessFailed event for ctr-ready-fail, got events=%+v", master.allEvents())
	}

	for _, id := range []string{"ctr-live", "ctr-ready-fail", "ctr-ready-pass"} {
		rep, ok := master.latestReport(id)
		if !ok || rep.ActualState != domain.ActualStopped {
			t.Fatalf("expected %s to be implicitly stopped (ActualStopped), got ok=%v rep=%+v", id, ok, rep)
		}
		if got := simDrv.StartCount(id); got != 1 {
			t.Fatalf("expected %s StartCount=1 (no restart), got %d", id, got)
		}
	}
	if rep, _ := master.latestReport("ctr-live"); rep.RestartCount != 0 {
		t.Fatalf("expected ctr-live RestartCount=0, got %d", rep.RestartCount)
	}
	if master.hasEvent("ctr-live", "Restarting") || master.hasEvent("ctr-live", "LivenessFailed") {
		t.Fatalf("ctr-live must not restart or emit LivenessFailed after empty DesiredAssignments, got events=%+v", master.allEvents())
	}
	master.assertNoInvalidState(t)
}

// TestAgentLivenessFailureBlocksSameGenReadinessWrite 回归验证：
// 存活失败已标记（livenessFailedGen == gen）但 reconcileMu 尚被占用时，
// 同代次就绪探针不得将 Ready 改回 true、覆写 ProbeMessage 或发射多余 ReadinessPassed。
func TestAgentLivenessFailureBlocksSameGenReadinessWrite(t *testing.T) {
	runCase := func(t *testing.T, name string, passFirstReadiness bool) {
		t.Run(name, func(t *testing.T) {
			master := newFakeMaster(25 * time.Millisecond)
			_, dialOpts, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
				apiv1.RegisterAgentControlServiceServer(gs, master)
			})
			defer stopMaster()

			blockerStopEntered := make(chan struct{})
			var blockerStopEnteredOnce sync.Once
			releaseBlockerStop := make(chan struct{})
			var releaseBlockerStopOnce sync.Once

			liveEntered := make(chan struct{})
			var liveEnteredOnce sync.Once
			releaseLive := make(chan struct{})
			var releaseLiveOnce sync.Once

			readyGateEntered := make(chan struct{})
			var readyGateEnteredOnce sync.Once
			releaseReadyGate := make(chan struct{})
			var releaseReadyGateOnce sync.Once
			readyGateReturned := make(chan struct{})
			var readyGateReturnedOnce sync.Once

			var probeMu sync.Mutex
			calls := make(map[string]int)

			simDrv := sim.NewDriver(sim.SimConfig{})
			drv := &gatedDriver{
				Driver: simDrv,
				onStop: func(_ context.Context, id string, _ time.Duration) {
					if id == "ctr-blocker" {
						closeOnce(blockerStopEntered, &blockerStopEnteredOnce)
						<-releaseBlockerStop
					}
				},
				onProbe: func(_ context.Context, id, kind string, _ domain.ProbeSpec) (bool, error) {
					key := id + ":" + kind
					probeMu.Lock()
					calls[key]++
					n := calls[key]
					probeMu.Unlock()

					if id != "ctr-both" {
						return true, nil
					}
					if kind == "liveness" {
						if n == 1 {
							closeOnce(liveEntered, &liveEnteredOnce)
							<-releaseLive
						}
						return true, errors.New("live boom")
					}
					// readiness
					if passFirstReadiness && n == 1 {
						return true, nil
					}
					gateRound := 1
					if passFirstReadiness {
						gateRound = 2
					}
					if n == gateRound {
						closeOnce(readyGateEntered, &readyGateEnteredOnce)
						<-releaseReadyGate
						closeOnce(readyGateReturned, &readyGateReturnedOnce)
					}
					return true, nil
				},
			}

			ag, err := agent.New(agent.Config{
				NodeID:     "node-live-blocks-ready",
				MasterAddr: "passthrough:///bufconn",
				Capacity:   domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2048},
				DialOpts:   dialOpts,
			}, drv)
			if err != nil {
				t.Fatalf("agent.New failed: %v", err)
			}

			ctx, cancel := context.WithCancel(context.Background())
			runDone := make(chan error, 1)
			go func() { runDone <- ag.Run(ctx) }()
			defer func() {
				// 先放行所有阻塞钩子再取消并等待 agent.Run 退出，避免 t.Fatalf 早退时 reconcileMu 与 <-runDone 死锁。
				closeOnce(releaseLive, &releaseLiveOnce)
				closeOnce(releaseReadyGate, &releaseReadyGateOnce)
				closeOnce(releaseBlockerStop, &releaseBlockerStopOnce)
				cancel()
				if err := <-runDone; err != nil {
					t.Errorf("agent.Run failed: %v", err)
				}
			}()

			bothSpec := baseSpec("app:both", domain.RestartNever, 0)
			bothSpec.LivenessProbe = &domain.ProbeSpec{
				Type: domain.ProbeTCP, Port: 8080, Period: 15 * time.Millisecond, Timeout: 200 * time.Millisecond, FailureThreshold: 1, SuccessThreshold: 1,
			}
			bothSpec.ReadinessProbe = &domain.ProbeSpec{
				Type: domain.ProbeHTTP, Port: 8080, Path: "/ready", Period: 15 * time.Millisecond, Timeout: 200 * time.Millisecond, FailureThreshold: 1, SuccessThreshold: 1,
			}
			blockerSpec := baseSpec("app:blocker", domain.RestartNever, 0)
			master.setDesired(
				apiv1.ContainerAssignment{ContainerID: "ctr-blocker", Epoch: 1, Spec: blockerSpec},
				apiv1.ContainerAssignment{ContainerID: "ctr-both", Epoch: 1, Spec: bothSpec},
			)

			select {
			case <-liveEntered:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for liveness probe to enter")
			}
			select {
			case <-readyGateEntered:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for readiness probe gate to enter")
			}
			if passFirstReadiness {
				waitFor(t, 2*time.Second, "ctr-both initially Ready=true", func() bool {
					rep, ok := master.latestReport("ctr-both")
					return ok && rep.Ready && master.hasEvent("ctr-both", "ReadinessPassed")
				})
			}

			// 阻塞 reconcileWorker 在 Stop("ctr-blocker") 内持有 reconcileMu。
			master.setDesired(apiv1.ContainerAssignment{ContainerID: "ctr-both", Epoch: 1, Spec: bothSpec})
			select {
			case <-blockerStopEntered:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for ctr-blocker stop")
			}

			// 先放行存活失败，并通过无锁心跳观测确认 livenessFailedGen 与 ProbeMessage 已写入。
			closeOnce(releaseLive, &releaseLiveOnce)
			waitFor(t, 2*time.Second, "liveness failure message observed in heartbeat", func() bool {
				rep, ok := master.latestReport("ctr-both")
				return ok && rep.ActualState == domain.ActualRunning && !rep.Ready && strings.Contains(rep.ProbeMessage, "live boom")
			})

			// 再放行同代次就绪成功，等待若干心跳后断言 Ready/ProbeMessage/ReadinessPassed 未被覆写。
			closeOnce(releaseReadyGate, &releaseReadyGateOnce)
			<-readyGateReturned
			time.Sleep(50 * time.Millisecond)
			prevHB := master.heartbeatCount()
			waitFor(t, 2*time.Second, "heartbeats after readiness probe returned", func() bool {
				return master.heartbeatCount() >= prevHB+2
			})

			rep, ok := master.latestReport("ctr-both")
			if !ok || rep.ActualState != domain.ActualRunning {
				t.Fatalf("expected ctr-both still ActualRunning while reconcileMu held, got ok=%v rep=%+v", ok, rep)
			}
			if rep.Ready {
				t.Fatalf("same-generation readiness probe overwrote Ready back to true: %+v", rep)
			}
			if !strings.Contains(rep.ProbeMessage, "live boom") {
				t.Fatalf("same-generation readiness probe overwrote ProbeMessage: %+v", rep)
			}
			if !passFirstReadiness && master.hasEvent("ctr-both", "ReadinessPassed") {
				t.Fatalf("same-generation readiness probe emitted spurious ReadinessPassed: %+v", master.allEvents())
			}

			closeOnce(releaseBlockerStop, &releaseBlockerStopOnce)
			waitFor(t, 2*time.Second, "liveness failure consumed after releasing reconcileMu", func() bool {
				r, found := master.latestReport("ctr-both")
				return found && r.ActualState == domain.ActualFailed && master.hasEvent("ctr-both", "LivenessFailed")
			})
			master.assertNoInvalidState(t)
		})
	}

	runCase(t, "unknown-readiness-does-not-flip-ready", false)
	runCase(t, "already-ready-does-not-clear-liveness-message", true)
}

type failSendServerStream struct {
	grpc.ServerStream
}

func (f *failSendServerStream) SendMsg(any) error {
	return status.Error(codes.Internal, "injected stream send failure")
}

// TestNodeAgentExecSendFailureClosesStdinEOF 回归验证：
// 当 Exec 服务端 stream.Send 失败触发内部 cancel，而客户端未关闭发送端且 stream.Context() 仍存活时，
// stdin 管道写端必须立即关闭，使驱动读协程收到正常 io.EOF 而非阻塞或错误关闭顺序。
func TestNodeAgentExecSendFailureClosesStdinEOF(t *testing.T) {
	master := newFakeMaster(25 * time.Millisecond)
	_, masterDialOpts, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
		apiv1.RegisterAgentControlServiceServer(gs, master)
	})
	defer stopMaster()

	readStarted := make(chan struct{})
	var readStartedOnce sync.Once
	stdinErrCh := make(chan error, 1)
	drvCtxCanceled := make(chan bool, 1)
	onExecErrCh := make(chan error, 1)

	simDrv := sim.NewDriver(sim.SimConfig{})
	drv := &gatedDriver{
		Driver: simDrv,
		onExec: func(ctx context.Context, _ string, opts runtime.ExecOptions) (int, error) {
			go func() {
				closeOnce(readStarted, &readStartedOnce)
				buf := make([]byte, 32)
				_, readErr := opts.Stdin.Read(buf)
				stdinErrCh <- readErr
			}()
			<-readStarted
			// 留出极短调度窗口让读协程进入 stdinR.Read 阻塞态。
			time.Sleep(15 * time.Millisecond)

			// 写 stdout 将触发 failSendServerStream.SendMsg 错误，进而触发 w.cancel()。
			if _, werr := opts.Stdout.Write([]byte("trigger-send-fail")); werr == nil {
				err := errors.New("expected stdout write to fail on injected SendMsg error")
				onExecErrCh <- err
				return 1, err
			}
			drvCtxCanceled <- errors.Is(ctx.Err(), context.Canceled)

			// 故意不立即返回，验证 stdinW 在内部 cancel 时已立刻关闭（而非等待 Exec 返回）。
			select {
			case readErr := <-stdinErrCh:
				if !errors.Is(readErr, io.EOF) {
					err := fmt.Errorf("expected io.EOF from stdin after internal cancel, got %v", readErr)
					onExecErrCh <- err
					return 1, err
				}
				onExecErrCh <- nil
				return 0, nil
			case <-time.After(1 * time.Second):
				err := errors.New("stdin pipe was not closed immediately on internal cancel")
				onExecErrCh <- err
				return 1, err
			}
		},
	}

	ag, err := agent.New(agent.Config{
		NodeID:     "node-exec-send-fail",
		MasterAddr: "passthrough:///bufconn",
		Capacity:   domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2048},
		DialOpts:   masterDialOpts,
	}, drv)
	if err != nil {
		t.Fatalf("agent.New failed: %v", err)
	}

	lis := bufconn.Listen(testBufSize)
	gs := apiv1.NewServer(grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if strings.HasSuffix(info.FullMethod, "/Exec") {
			return handler(srv, &failSendServerStream{ServerStream: ss})
		}
		return handler(srv, ss)
	}))
	ag.RegisterOnGRPC(gs)
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = gs.Serve(lis)
	}()
	defer func() {
		gs.Stop()
		_ = lis.Close()
		<-serveDone
	}()

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- ag.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-runDone; err != nil {
			t.Errorf("agent.Run failed: %v", err)
		}
	}()

	const ctrID = "ctr-exec-send-fail"
	master.setDesired(apiv1.ContainerAssignment{
		ContainerID: ctrID,
		Epoch:       1,
		Spec:        baseSpec("app:exec", domain.RestartNever, 0),
	})
	waitFor(t, 2*time.Second, "container running before exec", func() bool {
		st, ierr := simDrv.Inspect(ctx, ctrID)
		return ierr == nil && st.State == runtime.StateRunning
	})

	conn, err := apiv1.Dial(ctx, "passthrough:///bufconn",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial agent failed: %v", err)
	}
	defer conn.Close()
	client := apiv1.NewNodeAgentServiceClient(conn)

	// 客户端故意不调用 CloseSend 且不取消 execCtx，确保 stream.Context() 在发送失败时保持存活。
	execCtx, execCancel := context.WithTimeout(ctx, 3*time.Second)
	defer execCancel()
	stream, err := client.Exec(execCtx)
	if err != nil {
		t.Fatalf("open exec stream failed: %v", err)
	}
	if err := stream.Send(&apiv1.ExecFrame{Init: &apiv1.ExecInit{
		ContainerID: ctrID,
		Command:     []string{"/bin/sh"},
	}}); err != nil {
		t.Fatalf("send init frame failed: %v", err)
	}

	_, recvErr := stream.Recv()
	if status.Code(recvErr) != codes.Canceled {
		t.Fatalf("expected codes.Canceled on internal cancel after send failure, got %v", recvErr)
	}
	select {
	case canceled := <-drvCtxCanceled:
		if !canceled {
			t.Fatal("expected driver ctx to be canceled after SendMsg failure")
		}
	default:
		t.Fatal("driver onExec did not reach send failure assertion")
	}
	select {
	case onExecErr := <-onExecErrCh:
		if onExecErr != nil {
			t.Fatal(onExecErr)
		}
	default:
		t.Fatal("driver onExec did not report result")
	}
}

// TestAgentLivenessNotStarvedByContinuousNoChangeHeartbeats 回归验证：
// 当持续慢对账导致每轮 reconcilePendingHeartbeat 收尾时 a.pendingHB.hasData 恒为 true，
// 但待消费心跳仅为无变更（保持容器 DesiredRunning 且 Epoch 不变）时，
// 存活失败不得被无限饿死，仍须正常触发 LivenessFailed/Restarting 并完成重启恢复。
func TestAgentLivenessNotStarvedByContinuousNoChangeHeartbeats(t *testing.T) {
	baseMaster := newFakeMaster(15 * time.Millisecond)
	master := &hookedMaster{fakeMaster: baseMaster}
	_, dialOpts, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
		apiv1.RegisterAgentControlServiceServer(gs, master)
	})
	defer stopMaster()

	const ctrID = "ctr-live-starve"
	var slowReconcile atomic.Bool
	var slowRounds atomic.Int64
	var probeCalls atomic.Int64

	firstInspectEntered := make(chan struct{})
	var firstInspectEnteredOnce sync.Once
	releaseFirstInspect := make(chan struct{})
	var releaseFirstInspectOnce sync.Once
	releaseWait := make(chan struct{})
	var releaseWaitOnce sync.Once

	liveEntered := make(chan struct{})
	var liveEnteredOnce sync.Once
	releaseLive := make(chan struct{})
	var releaseLiveOnce sync.Once

	simDrv := sim.NewDriver(sim.SimConfig{})
	drv := &gatedDriver{
		Driver: simDrv,
		onInspect: func(ctx context.Context, id string) {
			if id != ctrID || !slowReconcile.Load() {
				return
			}
			firstInspectEnteredOnce.Do(func() {
				close(firstInspectEntered)
				<-releaseFirstInspect
			})
			// 每轮 Inspect 等待至少 2 拍新心跳完成，确保前一轮 heartbeatOnce 已完整执行
			// enqueuePendingHeartbeat，使本轮 reconcilePendingHeartbeat 收尾时 a.pendingHB.hasData 恒为 true。
			targetHB := master.heartbeatCount() + 2
			ticker := time.NewTicker(5 * time.Millisecond)
			defer ticker.Stop()
			for master.heartbeatCount() < targetHB {
				select {
				case <-releaseWait:
					return
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
			slowRounds.Add(1)
		},
		onProbe: func(_ context.Context, id, kind string, _ domain.ProbeSpec) (bool, error) {
			if id != ctrID || kind != "liveness" {
				return true, nil
			}
			if probeCalls.Add(1) == 1 {
				closeOnce(liveEntered, &liveEnteredOnce)
				<-releaseLive
				return true, errors.New("live boom")
			}
			return true, nil
		},
	}

	ag, err := agent.New(agent.Config{
		NodeID:      "node-live-no-starve",
		MasterAddr:  "passthrough:///bufconn",
		Capacity:    domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2048},
		BackoffBase: 20 * time.Millisecond,
		BackoffMax:  80 * time.Millisecond,
		DialOpts:    dialOpts,
	}, drv)
	if err != nil {
		t.Fatalf("agent.New failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- ag.Run(ctx) }()
	defer func() {
		// 先放行全部阻塞门闩再取消并等待 agent.Run 返回，避免失败早退时死锁。
		closeOnce(releaseLive, &releaseLiveOnce)
		closeOnce(releaseFirstInspect, &releaseFirstInspectOnce)
		closeOnce(releaseWait, &releaseWaitOnce)
		cancel()
		if err := <-runDone; err != nil {
			t.Errorf("agent.Run failed: %v", err)
		}
	}()

	spec := baseSpec("app:live-starve", domain.RestartOnFailure, 2)
	spec.LivenessProbe = &domain.ProbeSpec{
		Type: domain.ProbeTCP, Port: 8080, Period: 15 * time.Millisecond, Timeout: 200 * time.Millisecond, FailureThreshold: 1, SuccessThreshold: 1,
	}
	master.setDesired(apiv1.ContainerAssignment{ContainerID: ctrID, Epoch: 1, Spec: spec})

	waitFor(t, 2*time.Second, "container running", func() bool {
		rep, ok := master.latestReport(ctrID)
		return ok && rep.ActualState == domain.ActualRunning
	})
	select {
	case <-liveEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for liveness probe to enter")
	}

	// 开启持续慢对账并等待 reconcileWorker 卡在首轮 Inspect，避免存活失败绕过 reconcilePendingHeartbeat。
	slowReconcile.Store(true)
	select {
	case <-firstInspectEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for slow Inspect to hold reconcileMu")
	}

	closeOnce(releaseLive, &releaseLiveOnce)
	waitFor(t, 2*time.Second, "liveness failure recorded while reconcileMu held", func() bool {
		rep, ok := master.latestReport(ctrID)
		return ok && rep.ActualState == domain.ActualRunning && !rep.Ready && strings.Contains(rep.ProbeMessage, "live boom")
	})

	roundsBefore := slowRounds.Load()
	hbBefore := master.heartbeatCount()
	closeOnce(releaseFirstInspect, &releaseFirstInspectOnce)

	waitFor(t, 1500*time.Millisecond, "liveness failure consumed and container restarted despite continuous no-change heartbeats", func() bool {
		rep, ok := master.latestReport(ctrID)
		return ok &&
			rep.ActualState == domain.ActualRunning &&
			rep.RestartCount == 1 &&
			simDrv.StartCount(ctrID) == 2 &&
			master.hasEvent(ctrID, "LivenessFailed") &&
			master.hasEvent(ctrID, "Restarting")
	})
	if got := slowRounds.Load(); got < roundsBefore+1 {
		t.Fatalf("expected at least 1 slow reconcile round with pendingHB active, before=%d after=%d", roundsBefore, got)
	}
	if got := master.heartbeatCount(); got < hbBefore+2 {
		t.Fatalf("expected continuous heartbeats during slow reconcile, before=%d after=%d", hbBefore, got)
	}
	master.assertNoInvalidState(t)
}

// TestAgentLivenessDeferredForPendingFenceAndEpochChange 回归验证：
// 移除全局 hasPendingHeartbeat() 让出后，若 pendingHB 中包含针对该容器的 FenceStop（匹配 Epoch 或通配 Epoch=0）
// 或更新 Epoch 的分配，handleLivenessFailuresLocked 仍必须暂缓该容器的存活失败重启，交由下一轮权威收敛处理。
func TestAgentLivenessDeferredForPendingFenceAndEpochChange(t *testing.T) {
	t.Run("fence-matching-epoch", func(t *testing.T) {
		runDeferredFenceCase(t, 1)
	})
	t.Run("fence-wildcard-epoch-zero", func(t *testing.T) {
		runDeferredFenceCase(t, 0)
	})
	t.Run("desired-higher-epoch", func(t *testing.T) {
		baseMaster := newFakeMaster(15 * time.Millisecond)
		master := &hookedMaster{fakeMaster: baseMaster}
		_, dialOpts, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
			apiv1.RegisterAgentControlServiceServer(gs, master)
		})
		defer stopMaster()

		const ctrID = "ctr-live-epoch"
		var holdInspect atomic.Bool
		inspectEntered := make(chan struct{})
		var inspectEnteredOnce sync.Once
		releaseInspect := make(chan struct{})
		var releaseInspectOnce sync.Once
		liveEntered := make(chan struct{})
		var liveEnteredOnce sync.Once
		releaseLive := make(chan struct{})
		var releaseLiveOnce sync.Once
		var probeCalls atomic.Int64

		simDrv := sim.NewDriver(sim.SimConfig{})
		drv := &gatedDriver{
			Driver: simDrv,
			onInspect: func(_ context.Context, id string) {
				if id != ctrID || !holdInspect.Load() {
					return
				}
				inspectEnteredOnce.Do(func() {
					close(inspectEntered)
					<-releaseInspect
				})
			},
			onProbe: func(_ context.Context, id, kind string, _ domain.ProbeSpec) (bool, error) {
				if id != ctrID || kind != "liveness" {
					return true, nil
				}
				if probeCalls.Add(1) == 1 {
					closeOnce(liveEntered, &liveEnteredOnce)
					<-releaseLive
					return true, errors.New("live boom")
				}
				return true, nil
			},
		}

		ag, err := agent.New(agent.Config{
			NodeID:      "node-defer-epoch",
			MasterAddr:  "passthrough:///bufconn",
			Capacity:    domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2048},
			BackoffBase: 20 * time.Millisecond,
			BackoffMax:  80 * time.Millisecond,
			DialOpts:    dialOpts,
		}, drv)
		if err != nil {
			t.Fatalf("agent.New failed: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		runDone := make(chan error, 1)
		go func() { runDone <- ag.Run(ctx) }()
		defer func() {
			closeOnce(releaseLive, &releaseLiveOnce)
			closeOnce(releaseInspect, &releaseInspectOnce)
			cancel()
			if err := <-runDone; err != nil {
				t.Errorf("agent.Run failed: %v", err)
			}
		}()

		spec := baseSpec("app:live-epoch", domain.RestartOnFailure, 2)
		spec.LivenessProbe = &domain.ProbeSpec{
			Type: domain.ProbeTCP, Port: 8080, Period: 15 * time.Millisecond, Timeout: 200 * time.Millisecond, FailureThreshold: 1, SuccessThreshold: 1,
		}
		master.setDesired(apiv1.ContainerAssignment{ContainerID: ctrID, Epoch: 1, Spec: spec})

		select {
		case <-liveEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for liveness probe to enter")
		}

		holdInspect.Store(true)
		select {
		case <-inspectEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for Inspect to hold reconcileMu")
		}

		closeOnce(releaseLive, &releaseLiveOnce)
		waitFor(t, 2*time.Second, "liveness failure recorded while reconcileMu held", func() bool {
			rep, ok := master.latestReport(ctrID)
			return ok && rep.ActualState == domain.ActualRunning && strings.Contains(rep.ProbeMessage, "live boom")
		})

		// 下发 Epoch=2 并等待至少 2 拍心跳完成，确保 pendingHB 已包含新代次分配后再释放 Inspect。
		prevHB := master.heartbeatCount()
		master.setDesired(apiv1.ContainerAssignment{ContainerID: ctrID, Epoch: 2, Spec: spec})
		waitFor(t, 2*time.Second, "epoch 2 heartbeat enqueued", func() bool {
			return master.heartbeatCount() >= prevHB+2
		})

		holdInspect.Store(false)
		closeOnce(releaseInspect, &releaseInspectOnce)

		waitFor(t, 2*time.Second, "container replaced by epoch 2 without liveness restart", func() bool {
			rep, ok := master.latestReport(ctrID)
			return ok && rep.Epoch == 2 && rep.ActualState == domain.ActualRunning && rep.RestartCount == 0
		})
		if got := simDrv.StartCount(ctrID); got != 2 {
			t.Fatalf("expected StartCount=2 (epoch 1 + epoch 2), got %d", got)
		}
		if master.hasEvent(ctrID, "LivenessFailed") || master.hasEvent(ctrID, "Restarting") {
			t.Fatalf("epoch replacement must suppress stale epoch LivenessFailed/Restarting, got events=%+v", master.allEvents())
		}
		master.assertNoInvalidState(t)
	})
}

func runDeferredFenceCase(t *testing.T, fenceEpoch uint64) {
	t.Helper()
	baseMaster := newFakeMaster(15 * time.Millisecond)
	master := &hookedMaster{fakeMaster: baseMaster}
	_, dialOpts, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
		apiv1.RegisterAgentControlServiceServer(gs, master)
	})
	defer stopMaster()

	const ctrID = "ctr-live-fence"
	var holdInspect atomic.Bool
	inspectEntered := make(chan struct{})
	var inspectEnteredOnce sync.Once
	releaseInspect := make(chan struct{})
	var releaseInspectOnce sync.Once
	liveEntered := make(chan struct{})
	var liveEnteredOnce sync.Once
	releaseLive := make(chan struct{})
	var releaseLiveOnce sync.Once

	nextHBBlocked := make(chan struct{})
	var nextHBBlockedOnce sync.Once
	releaseNextHB := make(chan struct{})
	var releaseNextHBOnce sync.Once

	simDrv := sim.NewDriver(sim.SimConfig{})
	drv := &gatedDriver{
		Driver: simDrv,
		onInspect: func(_ context.Context, id string) {
			if id != ctrID || !holdInspect.Load() {
				return
			}
			inspectEnteredOnce.Do(func() {
				close(inspectEntered)
				<-releaseInspect
			})
		},
		onProbe: func(_ context.Context, id, kind string, _ domain.ProbeSpec) (bool, error) {
			if id != ctrID || kind != "liveness" {
				return true, nil
			}
			closeOnce(liveEntered, &liveEnteredOnce)
			<-releaseLive
			return true, errors.New("live boom")
		},
	}

	ag, err := agent.New(agent.Config{
		NodeID:      fmt.Sprintf("node-defer-fence-%d", fenceEpoch),
		MasterAddr:  "passthrough:///bufconn",
		Capacity:    domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2048},
		BackoffBase: 20 * time.Millisecond,
		BackoffMax:  80 * time.Millisecond,
		DialOpts:    dialOpts,
	}, drv)
	if err != nil {
		t.Fatalf("agent.New failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- ag.Run(ctx) }()
	defer func() {
		closeOnce(releaseNextHB, &releaseNextHBOnce)
		closeOnce(releaseLive, &releaseLiveOnce)
		closeOnce(releaseInspect, &releaseInspectOnce)
		cancel()
		if err := <-runDone; err != nil {
			t.Errorf("agent.Run failed: %v", err)
		}
	}()

	spec := baseSpec("app:live-fence", domain.RestartOnFailure, 2)
	spec.LivenessProbe = &domain.ProbeSpec{
		Type: domain.ProbeTCP, Port: 8080, Period: 15 * time.Millisecond, Timeout: 200 * time.Millisecond, FailureThreshold: 1, SuccessThreshold: 1,
	}
	master.setDesired(apiv1.ContainerAssignment{ContainerID: ctrID, Epoch: 1, Spec: spec})

	select {
	case <-liveEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for liveness probe to enter")
	}

	holdInspect.Store(true)
	select {
	case <-inspectEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Inspect to hold reconcileMu")
	}

	closeOnce(releaseLive, &releaseLiveOnce)
	waitFor(t, 2*time.Second, "liveness failure recorded while reconcileMu held", func() bool {
		rep, ok := master.latestReport(ctrID)
		return ok && rep.ActualState == domain.ActualRunning && strings.Contains(rep.ProbeMessage, "live boom")
	})

	// 保持 ctrID 在 DesiredAssignments 中，仅注入 FenceStop 并暂停其后一拍心跳：
	// 当下一拍心跳到达服务端时，说明含 FenceStop 且 DesiredAssignments 仍保留 ctrID 的响应已写入 pendingHB，
	// 从而精准验证仅靠 Fence 条件即可暂缓存活失败重启。
	var hbCalls atomic.Int64
	master.setOnHeartbeat(func(_ *apiv1.HeartbeatReq) {
		switch hbCalls.Add(1) {
		case 1:
			// 在第 1 拍心跳读取响应前注入围栏，确保本次响应必含 FenceStop 且 DesiredAssignments 仍保留 ctrID。
			master.queueFences(apiv1.FenceStop{ContainerID: ctrID, Epoch: fenceEpoch, Reason: "defer liveness"})
		case 2:
			closeOnce(nextHBBlocked, &nextHBBlockedOnce)
			<-releaseNextHB
		}
	})

	select {
	case <-nextHBBlocked:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for post-fence heartbeat (ensuring FenceStop enqueued)")
	}

	holdInspect.Store(false)
	closeOnce(releaseInspect, &releaseInspectOnce)

	waitFor(t, 2*time.Second, "container fenced and removed", func() bool {
		_, err := simDrv.Inspect(ctx, ctrID)
		return errors.Is(err, runtime.ErrContainerNotFound)
	})

	// 围栏清理完成后清空期望分配再放行后续心跳，避免 fakeMaster 在围栏记录过期后重拉旧实例。
	master.setDesired()
	hbAfterFence := master.heartbeatCount()
	master.setOnHeartbeat(nil)
	closeOnce(releaseNextHB, &releaseNextHBOnce)
	waitFor(t, 2*time.Second, "post-fence heartbeats flushed", func() bool {
		return master.heartbeatCount() >= hbAfterFence+2
	})

	if master.latestHeartbeatContains(ctrID) {
		t.Fatalf("expected fenced container %s absent from heartbeat", ctrID)
	}
	if got := simDrv.StartCount(ctrID); got != 1 {
		t.Fatalf("expected StartCount=1, got %d", got)
	}
	if master.hasEvent(ctrID, "LivenessFailed") || master.hasEvent(ctrID, "Restarting") {
		t.Fatalf("pending FenceStop must suppress LivenessFailed/Restarting, got events=%+v", master.allEvents())
	}
	master.assertNoInvalidState(t)
}

// redirectFakeMaster 模拟多 Master 集群中的单节点，可按需返回 FailedPrecondition+LeaderHint 或 Unavailable。
type redirectFakeMaster struct {
	id         string
	mu         sync.Mutex
	hbInterval time.Duration
	leaseTTL   time.Duration

	redirectToID   string
	redirectToAddr string
	unavailable    int
	failBeforeOK   int

	registerCalls int
	hbCalls       int
	deregCalls    int
	desired       []apiv1.ContainerAssignment
	events        []apiv1.AgentEvent
}

func (m *redirectFakeMaster) setRedirect(id, addr string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.redirectToID = id
	m.redirectToAddr = addr
}

func (m *redirectFakeMaster) setUnavailable(count int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.unavailable = count
}

func (m *redirectFakeMaster) setFailEventsBeforeOK(count int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failBeforeOK = count
}

func (m *redirectFakeMaster) setDesired(assignments ...apiv1.ContainerAssignment) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.desired = append([]apiv1.ContainerAssignment(nil), assignments...)
}

func (m *redirectFakeMaster) allEvents() []apiv1.AgentEvent {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]apiv1.AgentEvent(nil), m.events...)
}

func (m *redirectFakeMaster) counts() (reg, hb, dereg int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.registerCalls, m.hbCalls, m.deregCalls
}

func (m *redirectFakeMaster) checkRedirectLocked(ctx context.Context) error {
	if m.unavailable > 0 {
		m.unavailable--
		return status.Error(codes.Unavailable, "raft leader election in progress")
	}
	if m.redirectToAddr != "" {
		apiv1.AttachLeaderHint(ctx, m.redirectToID, m.redirectToAddr)
		return apiv1.NewNotLeaderError(m.redirectToID, m.redirectToAddr)
	}
	return nil
}

func (m *redirectFakeMaster) RegisterNode(ctx context.Context, req *apiv1.RegisterNodeReq) (*apiv1.RegisterNodeResp, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.registerCalls++
	if err := m.checkRedirectLocked(ctx); err != nil {
		return nil, err
	}
	return &apiv1.RegisterNodeResp{
		Node: domain.NodeRecord{
			ID:           req.NodeID,
			Address:      req.Address,
			Connectivity: domain.NodeReady,
			Capacity:     req.Capacity,
		},
		HeartbeatIntervalMs: m.hbInterval.Milliseconds(),
		LeaseTTLMs:          m.leaseTTL.Milliseconds(),
	}, nil
}

func (m *redirectFakeMaster) Heartbeat(ctx context.Context, req *apiv1.HeartbeatReq) (*apiv1.HeartbeatResp, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.hbCalls++
	if err := m.checkRedirectLocked(ctx); err != nil {
		return nil, err
	}
	if m.failBeforeOK > 0 && len(req.Events) > 0 {
		m.failBeforeOK--
		return nil, status.Error(codes.Unavailable, "leader stepped down mid-heartbeat")
	}
	m.events = append(m.events, req.Events...)
	return &apiv1.HeartbeatResp{
		DesiredAssignments: append([]apiv1.ContainerAssignment(nil), m.desired...),
		LeaseExpiresAt:     time.Now().UTC().Add(m.leaseTTL),
	}, nil
}

func (m *redirectFakeMaster) DeregisterNode(ctx context.Context, req *apiv1.DeregisterNodeReq) (*apiv1.DeregisterNodeResp, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.deregCalls++
	if err := m.checkRedirectLocked(ctx); err != nil {
		return nil, err
	}
	return &apiv1.DeregisterNodeResp{Accepted: true}, nil
}

// TestAgentLeaderPoolFailoverKeepsEventsOnFailedPrecondition 使用 3 个 bufconn 伪造 Master 验证：
// 1. Agent 命中 Follower 的 FailedPrecondition + x-rail-leader-addr 后定向重定向至 Leader；
// 2. 在携事件 Heartbeat 途中遭遇 FailedPrecondition 与 Unavailable 重试时，不丢弃 pendingEvents 且不误重启运行中容器；
// 3. 优雅退出时的 DeregisterNode 也经由 LeaderPool 重定向至最新 Leader。
func TestAgentLeaderPoolFailoverKeepsEventsOnFailedPrecondition(t *testing.T) {
	m1 := &redirectFakeMaster{id: "m1", hbInterval: 25 * time.Millisecond, leaseTTL: 5 * time.Second}
	m2 := &redirectFakeMaster{id: "m2", hbInterval: 25 * time.Millisecond, leaseTTL: 5 * time.Second}
	m3 := &redirectFakeMaster{id: "m3", hbInterval: 25 * time.Millisecond, leaseTTL: 5 * time.Second}

	m1.setRedirect("m2", "m2")
	m3.setRedirect("m2", "m2")

	listeners := make(map[string]*bufconn.Listener, 3)
	for _, item := range []struct {
		addr string
		srv  *redirectFakeMaster
	}{
		{"m1", m1},
		{"m2", m2},
		{"m3", m3},
	} {
		lis := bufconn.Listen(testBufSize)
		gs := apiv1.NewServer()
		apiv1.RegisterAgentControlServiceServer(gs, item.srv)
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = gs.Serve(lis)
		}()
		listeners[item.addr] = lis
		t.Cleanup(func() {
			gs.Stop()
			_ = lis.Close()
			<-done
		})
	}

	dialer := func(ctx context.Context, addr string) (*grpc.ClientConn, error) {
		lis, ok := listeners[addr]
		if !ok {
			return nil, fmt.Errorf("unknown bufconn master %q", addr)
		}
		return apiv1.Dial(ctx, "passthrough:///"+addr,
			grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
				return lis.Dial()
			}),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
	}

	const (
		keepID = "ctr-keep"
		evID   = "ctr-ev"
	)
	probeGate := make(chan struct{})
	var probeGateOnce sync.Once
	simDrv := sim.NewDriver(sim.SimConfig{})
	drv := &gatedDriver{
		Driver: simDrv,
		onProbe: func(_ context.Context, id, kind string, _ domain.ProbeSpec) (bool, error) {
			if id != evID || kind != "liveness" {
				return true, nil
			}
			<-probeGate
			return true, errors.New("edge boom")
		},
	}

	ag, err := agent.New(agent.Config{
		NodeID:      "node-failover",
		MasterAddrs: []string{"m1", "m2", "m3"},
		Capacity:    domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2048},
		BackoffBase: 20 * time.Millisecond,
		BackoffMax:  80 * time.Millisecond,
		Dialer:      dialer,
	}, drv)
	if err != nil {
		t.Fatalf("agent.New failed: %v", err)
	}

	keepSpec := baseSpec("app:keep", domain.RestartOnFailure, 2)
	evSpec := baseSpec("app:ev", domain.RestartNever, 0)
	evSpec.LivenessProbe = &domain.ProbeSpec{
		Type: domain.ProbeTCP, Port: 8080, Period: 15 * time.Millisecond, Timeout: 200 * time.Millisecond, FailureThreshold: 1, SuccessThreshold: 1,
	}
	m2.setDesired(
		apiv1.ContainerAssignment{ContainerID: keepID, Epoch: 1, Spec: keepSpec},
		apiv1.ContainerAssignment{ContainerID: evID, Epoch: 1, Spec: evSpec},
	)
	m3.setDesired(
		apiv1.ContainerAssignment{ContainerID: keepID, Epoch: 1, Spec: keepSpec},
		apiv1.ContainerAssignment{ContainerID: evID, Epoch: 1, Spec: evSpec},
	)

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- ag.Run(ctx) }()

	waitFor(t, 3*time.Second, "both containers running via redirected leader m2", func() bool {
		return simDrv.StartCount(keepID) == 1 && simDrv.StartCount(evID) == 1
	})
	if reg1, _, _ := m1.counts(); reg1 == 0 {
		t.Fatalf("expected initial register attempt to hit follower m1 and redirect to m2")
	}

	// 模拟切主：m2 开始向 m3 返回 FailedPrecondition+LeaderHint，m3 首次携事件心跳返回 Unavailable，随后接管。
	m3.setRedirect("", "")
	m3.setFailEventsBeforeOK(1)
	m2.setRedirect("m3", "m3")
	closeOnce(probeGate, &probeGateOnce)

	waitFor(t, 3*time.Second, "m3 received buffered edge events after FailedPrecondition and Unavailable", func() bool {
		var sawLiveness, sawFailed bool
		for _, ev := range m3.allEvents() {
			if ev.ContainerID == evID && ev.Reason == "LivenessFailed" {
				sawLiveness = true
			}
			if ev.ContainerID == evID && ev.Reason == "Failed" {
				sawFailed = true
			}
		}
		return sawLiveness && sawFailed
	})

	if got := simDrv.StartCount(keepID); got != 1 {
		t.Fatalf("expected %s StartCount to stay 1 across leader failover, got %d", keepID, got)
	}

	cancel()
	if err := <-runDone; err != nil {
		t.Fatalf("agent.Run failed: %v", err)
	}
	if _, _, dereg3 := m3.counts(); dereg3 == 0 {
		t.Fatalf("expected DeregisterNode to be sent to active leader m3")
	}
}

type testMasterNode struct {
	id     string
	addr   string
	lis    net.Listener
	srv    *controlplane.Server
	cancel context.CancelFunc
	done   chan error
	stopMu sync.Mutex
	closed bool
}

func (n *testMasterNode) stop() {
	n.stopMu.Lock()
	if n.closed {
		n.stopMu.Unlock()
		return
	}
	n.closed = true
	n.stopMu.Unlock()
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
	}
}

// TestAgentFollowsLeaderHintAndPreservesEvents 在真实 3 节点 Raft HA + mTLS 控制面集群上验证：
// Agent 连接时首个候选为 Follower 也会经 LeaderHint 找到 Leader；Leader 在边缘事件产生前被强杀后，
// Agent 自动故障转移到新 Leader，不误重启运行中容器，且将故障期间积压的事件完整送达新 Leader。
func TestAgentFollowsLeaderHintAndPreservesEvents(t *testing.T) {
	masterIDs := []string{"m1", "m2", "m3"}
	pki := tlsx.GenerateTestPKI(t, masterIDs, []string{"node-1"}, []string{"127.0.0.1"})

	listeners := make([]net.Listener, len(masterIDs))
	peers := make([]raft.Peer, len(masterIDs))
	for i, id := range masterIDs {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen %s: %v", id, err)
		}
		listeners[i] = lis
		peers[i] = raft.Peer{ID: id, Address: lis.Addr().String()}
	}

	nodes := make([]*testMasterNode, len(masterIDs))
	t.Cleanup(func() {
		for _, n := range nodes {
			if n != nil {
				n.stop()
			}
		}
	})
	for i, id := range masterIDs {
		pair := pki.MasterCerts[id]
		srv, err := controlplane.New(controlplane.Config{
			NodeID:                id,
			Peers:                 peers,
			ListenAddr:            listeners[i].Addr().String(),
			DataDir:               t.TempDir(),
			Strategy:              domain.StrategyBinPack,
			HeartbeatInterval:     50 * time.Millisecond,
			LeaseTTL:              5 * time.Second,
			ReconcileInterval:     80 * time.Millisecond,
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
		})
		if err != nil {
			t.Fatalf("controlplane.New(%s) failed: %v", id, err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func(s *controlplane.Server, l net.Listener) {
			done <- s.ServeListener(ctx, l)
		}(srv, listeners[i])
		nodes[i] = &testMasterNode{
			id:     id,
			addr:   listeners[i].Addr().String(),
			lis:    listeners[i],
			srv:    srv,
			cancel: cancel,
			done:   done,
		}
	}

	waitLeader := func(excludeID string) *testMasterNode {
		t.Helper()
		var found *testMasterNode
		waitFor(t, 10*time.Second, "raft leader elected excluding "+excludeID, func() bool {
			for _, n := range nodes {
				if n == nil || n.id == excludeID {
					continue
				}
				if n.srv.RaftStatus().Role == raft.RoleLeader {
					found = n
					return true
				}
			}
			return false
		})
		return found
	}

	dialCLI := func(addr string) apiv1.ControlPlaneServiceClient {
		t.Helper()
		opt, err := tlsx.NewGRPCDialOption(tlsx.Config{
			CAFile:   pki.CACertPath,
			CertFile: pki.CLICert.CertPath,
			KeyFile:  pki.CLICert.KeyPath,
		}, addr)
		if err != nil {
			t.Fatalf("NewGRPCDialOption(%s): %v", addr, err)
		}
		dCtx, dCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer dCancel()
		cc, err := apiv1.Dial(dCtx, addr, opt, grpc.WithBlock())
		if err != nil {
			t.Fatalf("Dial(%s): %v", addr, err)
		}
		t.Cleanup(func() { _ = cc.Close() })
		return apiv1.NewControlPlaneServiceClient(cc)
	}

	oldLeader := waitLeader("")
	// 将 Follower 排在 MasterAddrs 首位，保证 Agent 首次连接即触发 FailedPrecondition + LeaderHint 定向跳转。
	orderedAddrs := make([]string, 0, len(nodes))
	for _, n := range nodes {
		if n.id != oldLeader.id {
			orderedAddrs = append(orderedAddrs, n.addr)
		}
	}
	orderedAddrs = append(orderedAddrs, oldLeader.addr)

	probeGate := make(chan struct{})
	var probeGateOnce sync.Once
	simDrv := sim.NewDriver(sim.SimConfig{})
	var evCtrID atomic.Value
	evCtrID.Store("")
	drv := &gatedDriver{
		Driver: simDrv,
		onProbe: func(_ context.Context, id, kind string, _ domain.ProbeSpec) (bool, error) {
			if target, _ := evCtrID.Load().(string); target == "" || id != target || kind != "liveness" {
				return true, nil
			}
			<-probeGate
			return true, errors.New("leader down probe boom")
		},
	}

	agentPair := pki.AgentCerts["node-1"]
	ag, err := agent.New(agent.Config{
		NodeID:      "node-1",
		MasterAddrs: orderedAddrs,
		ListenAddr:  "127.0.0.1:0",
		Capacity:    domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4096},
		BackoffBase: 30 * time.Millisecond,
		BackoffMax:  120 * time.Millisecond,
		ServerTLS: &tlsx.Config{
			CAFile:            pki.CACertPath,
			CertFile:          agentPair.CertPath,
			KeyFile:           agentPair.KeyPath,
			RequireClientCert: true,
			AllowedClientOUs:  []string{tlsx.RoleMaster},
		},
		ClientTLS: &tlsx.Config{
			CAFile:   pki.CACertPath,
			CertFile: agentPair.CertPath,
			KeyFile:  agentPair.KeyPath,
		},
	}, drv)
	if err != nil {
		t.Fatalf("agent.New failed: %v", err)
	}

	agCtx, agCancel := context.WithCancel(context.Background())
	agDone := make(chan error, 1)
	go func() { agDone <- ag.Run(agCtx) }()
	t.Cleanup(func() {
		closeOnce(probeGate, &probeGateOnce)
		agCancel()
		if err := <-agDone; err != nil {
			t.Errorf("agent.Run failed: %v", err)
		}
	})

	cli := dialCLI(oldLeader.addr)
	rpcCtx := context.Background()
	waitFor(t, 10*time.Second, "node-1 registered on oldLeader via follower hint", func() bool {
		resp, err := cli.ListNodes(rpcCtx, &apiv1.ListNodesReq{})
		if err != nil {
			return false
		}
		for _, n := range resp.Nodes {
			if n.ID == "node-1" && n.Connectivity == domain.NodeReady {
				return true
			}
		}
		return false
	})

	keepResp, err := cli.CreateContainer(rpcCtx, &apiv1.CreateContainerReq{
		IdempotencyKey: "k-ha-keep",
		Name:           "ctr-ha-keep",
		Spec:           baseSpec("app:keep", domain.RestartOnFailure, 2),
	})
	if err != nil {
		t.Fatalf("CreateContainer keep failed: %v", err)
	}
	evSpec := baseSpec("app:ev", domain.RestartNever, 0)
	evSpec.LivenessProbe = &domain.ProbeSpec{
		Type: domain.ProbeTCP, Port: 8080, Period: 20 * time.Millisecond, Timeout: 200 * time.Millisecond, FailureThreshold: 1, SuccessThreshold: 1,
	}
	evResp, err := cli.CreateContainer(rpcCtx, &apiv1.CreateContainerReq{
		IdempotencyKey: "k-ha-ev",
		Name:           "ctr-ha-ev",
		Spec:           evSpec,
	})
	if err != nil {
		t.Fatalf("CreateContainer ev failed: %v", err)
	}
	evCtrID.Store(evResp.Container.ID)

	waitFor(t, 10*time.Second, "both containers running before leader crash", func() bool {
		return simDrv.StartCount(keepResp.Container.ID) == 1 && simDrv.StartCount(evResp.Container.ID) == 1
	})

	// 先强杀旧 Leader，再放行存活探针失败，确保 LivenessFailed 与 Failed 事件在无 Leader 期间写入 Agent pendingEvents。
	oldLeader.stop()
	closeOnce(probeGate, &probeGateOnce)
	waitFor(t, 3*time.Second, "ev container exited and edge events buffered while leader down", func() bool {
		st, err := simDrv.Inspect(context.Background(), evResp.Container.ID)
		return err == nil && st.State == runtime.StateExited
	})

	newLeader := waitLeader(oldLeader.id)
	newCLI := dialCLI(newLeader.addr)
	waitFor(t, 10*time.Second, "buffered edge events delivered to new leader", func() bool {
		evList, err := newCLI.ListEvents(rpcCtx, &apiv1.ListEventsReq{ResourceID: evResp.Container.ID})
		if err != nil {
			return false
		}
		var sawLiveness, sawFailed bool
		for _, ev := range evList.Events {
			if ev.Reason == "LivenessFailed" {
				sawLiveness = true
			}
			if ev.Reason == "Failed" {
				sawFailed = true
			}
		}
		return sawLiveness && sawFailed
	})

	keepState, err := newCLI.GetContainer(rpcCtx, &apiv1.GetContainerReq{ID: keepResp.Container.ID})
	if err != nil {
		t.Fatalf("GetContainer(keep) on new leader failed: %v", err)
	}
	if keepState.Container.ActualState != domain.ActualRunning {
		t.Fatalf("expected keep container Running on new leader, got %s", keepState.Container.ActualState)
	}
	if got := simDrv.StartCount(keepResp.Container.ID); got != 1 {
		t.Fatalf("expected keep container StartCount=1 (no false restart), got %d", got)
	}
}

// TestAgentInboundMTLSRejectsNonMasterCert 验证 Agent 入站 NodeAgentService mTLS 双层防线：
// 1. gRPC AuthInterceptor 层放行 master OU，并对 cli/其他 agent/自身 agent 及未登记服务前缀返回 PermissionDenied；
// 2. 开启 AllowedClientOUs=[master] 时 TLS 握手层直接拦截非 master 证书；
// 3. agent.New 对半配置 ServerTLS/ClientTLS 执行 fail-closed 校验。
func TestAgentInboundMTLSRejectsNonMasterCert(t *testing.T) {
	pki := tlsx.GenerateTestPKI(t, []string{"m1"}, []string{"node-1", "node-2"}, []string{"127.0.0.1"})
	node1Pair := pki.AgentCerts["node-1"]
	node2Pair := pki.AgentCerts["node-2"]
	masterPair := pki.MasterCerts["m1"]

	t.Run("invalid_tls_fail_closed", func(t *testing.T) {
		drv := sim.NewDriver(sim.SimConfig{})
		cases := []struct {
			name string
			cfg  agent.Config
		}{
			{
				name: "server_cert_without_key",
				cfg: agent.Config{
					NodeID:     "node-1",
					MasterAddr: "127.0.0.1:9090",
					ServerTLS:  &tlsx.Config{CertFile: node1Pair.CertPath},
				},
			},
			{
				name: "server_ca_without_cert_key",
				cfg: agent.Config{
					NodeID:     "node-1",
					MasterAddr: "127.0.0.1:9090",
					ServerTLS:  &tlsx.Config{CAFile: pki.CACertPath, RequireClientCert: true},
				},
			},
			{
				name: "client_cert_without_key",
				cfg: agent.Config{
					NodeID:     "node-1",
					MasterAddr: "127.0.0.1:9090",
					ClientTLS:  &tlsx.Config{CertFile: node1Pair.CertPath},
				},
			},
			{
				name: "client_server_name_only",
				cfg: agent.Config{
					NodeID:     "node-1",
					MasterAddr: "127.0.0.1:9090",
					ClientTLS:  &tlsx.Config{ServerName: "master.local"},
				},
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				if _, err := agent.New(tc.cfg, drv); err == nil {
					t.Fatalf("expected agent.New to fail closed for %s", tc.name)
				}
			})
		}
	})

	startMTLSAgent := func(t *testing.T, allowedOUs []string) (string, *sim.Driver) {
		t.Helper()
		master := newFakeMaster(25 * time.Millisecond)
		masterLis, _, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
			apiv1.RegisterAgentControlServiceServer(gs, master)
		})
		t.Cleanup(stopMaster)

		// 预占临时端口以确定监听地址，随后释放并交由 Agent.Run 绑定；或等待 RegisterNode 上报真实地址。
		drv := sim.NewDriver(sim.SimConfig{})
		ag, err := agent.New(agent.Config{
			NodeID:     "node-1",
			MasterAddr: "bufconn",
			ListenAddr: "127.0.0.1:0",
			Capacity:   domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2048},
			ServerTLS: &tlsx.Config{
				CAFile:            pki.CACertPath,
				CertFile:          node1Pair.CertPath,
				KeyFile:           node1Pair.KeyPath,
				RequireClientCert: true,
				AllowedClientOUs:  allowedOUs,
			},
			Dialer: func(ctx context.Context, _ string) (*grpc.ClientConn, error) {
				return apiv1.Dial(ctx, "passthrough:///bufconn",
					grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
						return masterLis.Dial()
					}),
					grpc.WithTransportCredentials(insecure.NewCredentials()),
				)
			},
		}, drv)
		if err != nil {
			t.Fatalf("agent.New failed: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- ag.Run(ctx) }()
		t.Cleanup(func() {
			cancel()
			if err := <-done; err != nil {
				t.Errorf("agent.Run failed: %v", err)
			}
		})

		var addr string
		waitFor(t, 3*time.Second, "agent registered with dynamic listen address", func() bool {
			reg, ok := master.firstRegister()
			if !ok || reg.Address == "" {
				return false
			}
			addr = reg.Address
			return true
		})
		return addr, drv
	}

	dialWithCert := func(t *testing.T, addr string, pair tlsx.CertKeyPair) *grpc.ClientConn {
		t.Helper()
		opt, err := tlsx.NewGRPCDialOption(tlsx.Config{
			CAFile:   pki.CACertPath,
			CertFile: pair.CertPath,
			KeyFile:  pair.KeyPath,
		}, addr)
		if err != nil {
			t.Fatalf("NewGRPCDialOption: %v", err)
		}
		dCtx, dCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer dCancel()
		cc, err := apiv1.Dial(dCtx, addr, opt, grpc.WithBlock())
		if err != nil {
			t.Fatalf("Dial(%s): %v", addr, err)
		}
		t.Cleanup(func() { _ = cc.Close() })
		return cc
	}

	t.Run("interceptor_permission_denied", func(t *testing.T) {
		addr, drv := startMTLSAgent(t, nil)
		ctx := context.Background()

		// 合法 master 证书应正常调用 GetStats 与 DispatchContainer。
		masterClient := apiv1.NewNodeAgentServiceClient(dialWithCert(t, addr, masterPair))
		if _, err := masterClient.GetStats(ctx, &apiv1.GetStatsReq{}); err != nil {
			t.Fatalf("master GetStats failed: %v", err)
		}
		ack, err := masterClient.DispatchContainer(ctx, &apiv1.DispatchReq{
			Assignment: apiv1.ContainerAssignment{
				ContainerID: "ctr-mtls-ok",
				Epoch:       1,
				Spec:        baseSpec("app:ok", domain.RestartNever, 0),
			},
		})
		if err != nil || !ack.Accepted {
			t.Fatalf("master DispatchContainer failed: ack=%+v err=%v", ack, err)
		}

		// cli、sibling agent(node-2)、自身 agent(node-1) 均须被拒绝并返回 PermissionDenied。
		for _, bad := range []struct {
			name string
			pair tlsx.CertKeyPair
		}{
			{"cli", pki.CLICert},
			{"sibling_agent", node2Pair},
			{"self_agent", node1Pair},
		} {
			conn := dialWithCert(t, addr, bad.pair)
			cli := apiv1.NewNodeAgentServiceClient(conn)
			if _, err := cli.GetStats(ctx, &apiv1.GetStatsReq{}); status.Code(err) != codes.PermissionDenied {
				t.Fatalf("%s GetStats expected PermissionDenied, got %v", bad.name, err)
			}
			if _, err := cli.DispatchContainer(ctx, &apiv1.DispatchReq{
				Assignment: apiv1.ContainerAssignment{
					ContainerID: "ctr-blocked-" + bad.name,
					Epoch:       1,
					Spec:        baseSpec("app:bad", domain.RestartNever, 0),
				},
			}); status.Code(err) != codes.PermissionDenied {
				t.Fatalf("%s DispatchContainer expected PermissionDenied, got %v", bad.name, err)
			}
			// 验证流式 RPC（StreamLogs）同样受 streamAuth 拦截器保护并返回 PermissionDenied。
			logStream, streamErr := cli.StreamLogs(ctx, &apiv1.StreamLogsReq{ContainerID: "ctr-mtls-ok"})
			if streamErr == nil {
				_, streamErr = logStream.Recv()
			}
			if status.Code(streamErr) != codes.PermissionDenied {
				t.Fatalf("%s StreamLogs expected PermissionDenied, got %v", bad.name, streamErr)
			}
			// gRPC 对未注册服务直接返回 Unimplemented（不进入一元拦截器），确保无法越权探测控制面接口。
			cpCli := apiv1.NewControlPlaneServiceClient(conn)
			if _, err := cpCli.ListNodes(ctx, &apiv1.ListNodesReq{}); status.Code(err) != codes.Unimplemented && status.Code(err) != codes.PermissionDenied {
				t.Fatalf("%s unknown service expected Unimplemented or PermissionDenied, got %v", bad.name, err)
			}
			if got := drv.StartCount("ctr-blocked-" + bad.name); got != 0 {
				t.Fatalf("blocked container %s must not start, got StartCount=%d", bad.name, got)
			}
		}

		// 明文客户端无法接入 mTLS 端口。
		plainCtx, plainCancel := context.WithTimeout(ctx, 2*time.Second)
		defer plainCancel()
		plainConn, err := apiv1.Dial(plainCtx, addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return
		}
		defer func() { _ = plainConn.Close() }()
		if _, err := apiv1.NewNodeAgentServiceClient(plainConn).GetStats(plainCtx, &apiv1.GetStatsReq{}); err == nil {
			t.Fatal("plaintext GetStats must fail against mTLS agent")
		}
	})

	t.Run("tls_ou_handshake_defense_in_depth", func(t *testing.T) {
		addr, drv := startMTLSAgent(t, []string{tlsx.RoleMaster})
		ctx := context.Background()

		masterClient := apiv1.NewNodeAgentServiceClient(dialWithCert(t, addr, masterPair))
		if _, err := masterClient.GetStats(ctx, &apiv1.GetStatsReq{}); err != nil {
			t.Fatalf("master GetStats failed: %v", err)
		}

		for _, bad := range []struct {
			name string
			pair tlsx.CertKeyPair
		}{
			{"cli", pki.CLICert},
			{"sibling_agent", node2Pair},
		} {
			opt, err := tlsx.NewGRPCDialOption(tlsx.Config{
				CAFile:   pki.CACertPath,
				CertFile: bad.pair.CertPath,
				KeyFile:  bad.pair.KeyPath,
			}, addr)
			if err != nil {
				t.Fatalf("NewGRPCDialOption(%s): %v", bad.name, err)
			}
			callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			cc, err := apiv1.Dial(callCtx, addr, opt)
			if err == nil {
				_, err = apiv1.NewNodeAgentServiceClient(cc).DispatchContainer(callCtx, &apiv1.DispatchReq{
					Assignment: apiv1.ContainerAssignment{
						ContainerID: "ctr-handshake-blocked-" + bad.name,
						Epoch:       1,
						Spec:        baseSpec("app:bad", domain.RestartNever, 0),
					},
				})
				_ = cc.Close()
			}
			cancel()
			if err == nil {
				t.Fatalf("%s call must be rejected when AllowedClientOUs=[master]", bad.name)
			}
			if got := drv.StartCount("ctr-handshake-blocked-" + bad.name); got != 0 {
				t.Fatalf("blocked container must not start, got StartCount=%d", got)
			}
		}
	})
}

// fakeImageDriver 包装 sim.Driver 并实现 runtime.ImageDriver，用于确定性控制镜像就绪状态、
// 阻塞异步拉取过程、捕获拉取上下文取消以及记录启动时的 ContainerSpec 快照。
type fakeImageDriver struct {
	*sim.Driver

	mu           sync.Mutex
	readyImages  map[string]bool
	ensureHook   func(ctx context.Context, image string) error
	stopHook     func(ctx context.Context, id string, grace time.Duration) error
	ensureCalls  map[string]int
	stopCalls    map[string]int
	capturedSpec []runtime.ContainerSpec
}

var _ runtime.ImageDriver = (*fakeImageDriver)(nil)

func newFakeImageDriver(simCfg sim.SimConfig) *fakeImageDriver {
	return &fakeImageDriver{
		Driver:      sim.NewDriver(simCfg),
		readyImages: make(map[string]bool),
		ensureCalls: make(map[string]int),
		stopCalls:   make(map[string]int),
	}
}

func (d *fakeImageDriver) setReady(image string, ready bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.readyImages[image] = ready
}

func (d *fakeImageDriver) IsImageReady(image string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.readyImages[image]
}

func (d *fakeImageDriver) EnsureImage(ctx context.Context, image string) error {
	d.mu.Lock()
	d.ensureCalls[image]++
	hook := d.ensureHook
	d.mu.Unlock()
	if hook != nil {
		return hook(ctx, image)
	}
	d.setReady(image, true)
	return nil
}

func (d *fakeImageDriver) ensureCallCount(image string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.ensureCalls[image]
}

func (d *fakeImageDriver) Stop(ctx context.Context, id string, grace time.Duration) error {
	d.mu.Lock()
	d.stopCalls[id]++
	hook := d.stopHook
	d.mu.Unlock()
	if hook != nil {
		return hook(ctx, id, grace)
	}
	return d.Driver.Stop(ctx, id, grace)
}

func (d *fakeImageDriver) stopCallCount(id string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.stopCalls[id]
}

func (d *fakeImageDriver) CreateAndStart(ctx context.Context, spec runtime.ContainerSpec) (runtime.RuntimeStatus, error) {
	d.mu.Lock()
	d.capturedSpec = append(d.capturedSpec, spec)
	d.mu.Unlock()
	return d.Driver.CreateAndStart(ctx, spec)
}

func (d *fakeImageDriver) lastCapturedSpec() (runtime.ContainerSpec, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.capturedSpec) == 0 {
		return runtime.ContainerSpec{}, false
	}
	return d.capturedSpec[len(d.capturedSpec)-1], true
}

func startAgentWithBufconn(t *testing.T, master *fakeMaster, drv runtime.RuntimeDriver, backoffBase, backoffMax time.Duration) (apiv1.NodeAgentServiceClient, func()) {
	t.Helper()
	_, masterDialOpts, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
		apiv1.RegisterAgentControlServiceServer(gs, master)
	})

	ag, err := agent.New(agent.Config{
		NodeID:      "node-img",
		MasterAddr:  "passthrough:///bufconn",
		Capacity:    domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4096},
		BackoffBase: backoffBase,
		BackoffMax:  backoffMax,
		DialOpts:    masterDialOpts,
	}, drv)
	if err != nil {
		stopMaster()
		t.Fatalf("agent.New failed: %v", err)
	}

	_, agentDialOpts, stopAgentGRPC := startBufconnServer(t, func(gs *grpc.Server) {
		ag.RegisterOnGRPC(gs)
	})
	cc, err := apiv1.Dial(context.Background(), "passthrough:///bufconn", agentDialOpts...)
	if err != nil {
		stopAgentGRPC()
		stopMaster()
		t.Fatalf("dial agent failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- ag.Run(ctx)
	}()

	waitFor(t, 3*time.Second, "agent registered with fake master", func() bool {
		return master.heartbeatCount() >= 1
	})

	cleanup := func() {
		cancel()
		select {
		case err := <-runDone:
			if err != nil {
				t.Errorf("agent.Run returned error: %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Errorf("timed out waiting for agent.Run exit")
		}
		_ = cc.Close()
		stopAgentGRPC()
		stopMaster()
	}
	return apiv1.NewNodeAgentServiceClient(cc), cleanup
}

// TestAgentAsyncImagePullNonBlockingAndWakeup 验证 Agent 对未就绪镜像执行异步拉取时：
// 1. DispatchContainer 立即返回（< 50ms），不持有 reconcileMu 阻塞其他容器调度；
// 2. 心跳在拉取期间持续上报 ActualStarting + "pulling image ..." 并触发 ImagePulling 事件，且不被重复拉取或重启；
// 3. 放行拉取后自动发射 ImagePulled 并唤醒进入 ActualRunning，同时深拷贝 Volumes/Security。
func TestAgentAsyncImagePullNonBlockingAndWakeup(t *testing.T) {
	master := newFakeMaster(20 * time.Millisecond)
	drv := newFakeImageDriver(sim.SimConfig{})

	pullStarted := make(chan struct{})
	releasePull := make(chan struct{})
	var startOnce, releaseOnce sync.Once
	drv.ensureHook = func(ctx context.Context, image string) error {
		if image != "repo/slow:v1" {
			drv.setReady(image, true)
			return nil
		}
		startOnce.Do(func() { close(pullStarted) })
		select {
		case <-releasePull:
			drv.setReady(image, true)
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	drv.setReady("repo/fast:v1", true)

	client, cleanup := startAgentWithBufconn(t, master, drv, 20*time.Millisecond, 80*time.Millisecond)
	defer cleanup()
	defer releaseOnce.Do(func() { close(releasePull) })

	slowSpec := baseSpec("repo/slow:v1", domain.RestartOnFailure, 2)
	fastSpec := baseSpec("repo/fast:v1", domain.RestartNever, 0)
	master.setDesired(
		apiv1.ContainerAssignment{ContainerID: "ctr-slow", Epoch: 1, Spec: slowSpec},
		apiv1.ContainerAssignment{ContainerID: "ctr-fast", Epoch: 1, Spec: fastSpec},
	)

	start := time.Now()
	ack, err := client.DispatchContainer(context.Background(), &apiv1.DispatchReq{
		Assignment: apiv1.ContainerAssignment{ContainerID: "ctr-slow", Epoch: 1, Spec: slowSpec},
	})
	elapsed := time.Since(start)
	if err != nil || !ack.Accepted {
		t.Fatalf("DispatchContainer ctr-slow failed: ack=%+v err=%v", ack, err)
	}
	if elapsed >= 50*time.Millisecond {
		t.Fatalf("DispatchContainer blocked during async image pull: elapsed=%v", elapsed)
	}

	select {
	case <-pullStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for EnsureImage to start")
	}

	// 拉取阻塞期间调度第二个已就绪容器必须立刻成功，证明 reconcileMu 未被 EnsureImage 持有。
	fastStart := time.Now()
	fastAck, err := client.DispatchContainer(context.Background(), &apiv1.DispatchReq{
		Assignment: apiv1.ContainerAssignment{ContainerID: "ctr-fast", Epoch: 1, Spec: fastSpec},
	})
	if err != nil || !fastAck.Accepted {
		t.Fatalf("DispatchContainer ctr-fast failed during slow pull: ack=%+v err=%v", fastAck, err)
	}
	if fastElapsed := time.Since(fastStart); fastElapsed >= 50*time.Millisecond {
		t.Fatalf("reconcileMu appeared blocked by slow pull: fast dispatch elapsed=%v", fastElapsed)
	}

	waitFor(t, 2*time.Second, "heartbeat reports ActualStarting pulling image and ImagePulling event", func() bool {
		rep, ok := master.latestReport("ctr-slow")
		return ok &&
			rep.ActualState == domain.ActualStarting &&
			strings.Contains(rep.Message, "pulling image repo/slow:v1") &&
			master.hasEvent("ctr-slow", "ImagePulling")
	})

	// 连续多个心跳周期内不得重复触发 EnsureImage 或误拉起。
	time.Sleep(80 * time.Millisecond)
	if got := drv.ensureCallCount("repo/slow:v1"); got != 1 {
		t.Fatalf("expected exactly 1 EnsureImage call while pulling, got %d", got)
	}
	if got := drv.StartCount("ctr-slow"); got != 0 {
		t.Fatalf("container must not start before pull finishes, got StartCount=%d", got)
	}

	releaseOnce.Do(func() { close(releasePull) })

	waitFor(t, 2*time.Second, "ImagePulled emitted and ctr-slow auto-woke to ActualRunning", func() bool {
		rep, ok := master.latestReport("ctr-slow")
		return ok && rep.ActualState == domain.ActualRunning && master.hasEvent("ctr-slow", "ImagePulled")
	})
	if got := drv.StartCount("ctr-slow"); got != 1 {
		t.Fatalf("expected ctr-slow StartCount=1 after pull completed, got %d", got)
	}
	master.assertNoInvalidState(t)

	// 验证 launchContainerLocked 对 Volumes 与 Security（含 NoNewPrivs/CapDrop/CapAdd）执行深拷贝。
	captureDrv := newFakeImageDriver(sim.SimConfig{})
	captureDrv.setReady("repo/sec:v1", true)
	master2 := newFakeMaster(20 * time.Millisecond)
	client2, cleanup2 := startAgentWithBufconn(t, master2, captureDrv, 20*time.Millisecond, 80*time.Millisecond)
	defer cleanup2()

	nnp := true
	origVols := []domain.VolumeMount{{Type: domain.VolumeTypeVolume, Name: "data", Target: "/data"}}
	origCapDrop := []string{"ALL"}
	origCapAdd := []string{"NET_BIND_SERVICE"}
	secSpec := baseSpec("repo/sec:v1", domain.RestartNever, 0)
	secSpec.Volumes = origVols
	secSpec.Security = &domain.SecuritySpec{
		User:       "1000:1000",
		NoNewPrivs: &nnp,
		CapDrop:    origCapDrop,
		CapAdd:     origCapAdd,
	}
	master2.setDesired(apiv1.ContainerAssignment{ContainerID: "ctr-sec", Epoch: 1, Spec: secSpec})
	if _, err := client2.DispatchContainer(context.Background(), &apiv1.DispatchReq{
		Assignment: apiv1.ContainerAssignment{ContainerID: "ctr-sec", Epoch: 1, Spec: secSpec},
	}); err != nil {
		t.Fatalf("DispatchContainer(ctr-sec) failed: %v", err)
	}
	// 修改原始调用方切片/指针，确保未污染运行时收到的 spec。
	origVols[0].Target = "/mutated"
	origCapDrop[0] = "MUTATED"
	origCapAdd[0] = "MUTATED"
	nnp = false

	gotSpec, ok := captureDrv.lastCapturedSpec()
	if !ok {
		t.Fatal("expected captured ContainerSpec for ctr-sec")
	}
	if len(gotSpec.Volumes) != 1 || gotSpec.Volumes[0].Target != "/data" {
		t.Fatalf("Volumes deep copy mismatch: %+v", gotSpec.Volumes)
	}
	if gotSpec.Security == nil || gotSpec.Security.NoNewPrivs == nil || !*gotSpec.Security.NoNewPrivs {
		t.Fatalf("Security.NoNewPrivs deep copy mismatch: %+v", gotSpec.Security)
	}
	if len(gotSpec.Security.CapDrop) != 1 || gotSpec.Security.CapDrop[0] != "ALL" ||
		len(gotSpec.Security.CapAdd) != 1 || gotSpec.Security.CapAdd[0] != "NET_BIND_SERVICE" {
		t.Fatalf("Security caps deep copy mismatch: %+v", gotSpec.Security)
	}
}

// TestAgentAsyncPullCancelOnStopAndEpochBump 验证拉取阻塞期间收到 Stop、Epoch 提升、
// 隐式停机与围栏指令时会立即取消 pullCtx，且旧拉取滞后返回成功也不会启动已取消或旧代次容器。
func TestAgentAsyncPullCancelOnStopAndEpochBump(t *testing.T) {
	t.Run("cancel_on_stop", func(t *testing.T) {
		master := newFakeMaster(25 * time.Millisecond)
		drv := newFakeImageDriver(sim.SimConfig{})
		pullStarted := make(chan context.Context, 1)
		releasePull := make(chan struct{})
		drv.ensureHook = func(ctx context.Context, image string) error {
			pullStarted <- ctx
			<-releasePull
			return nil
		}

		client, cleanup := startAgentWithBufconn(t, master, drv, 20*time.Millisecond, 80*time.Millisecond)
		defer cleanup()
		defer close(releasePull)

		spec := baseSpec("repo/stop-pull:v1", domain.RestartAlways, 0)
		master.setDesired(apiv1.ContainerAssignment{ContainerID: "ctr-stop", Epoch: 1, Spec: spec})
		if _, err := client.DispatchContainer(context.Background(), &apiv1.DispatchReq{
			Assignment: apiv1.ContainerAssignment{ContainerID: "ctr-stop", Epoch: 1, Spec: spec},
		}); err != nil {
			t.Fatalf("DispatchContainer failed: %v", err)
		}

		var pullCtx context.Context
		select {
		case pullCtx = <-pullStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for pull start")
		}

		master.setDesired()
		if _, err := client.StopContainer(context.Background(), &apiv1.StopReq{
			ContainerID: "ctr-stop",
			Epoch:       1,
			Remove:      true,
		}); err != nil {
			t.Fatalf("StopContainer failed: %v", err)
		}

		select {
		case <-pullCtx.Done():
		case <-time.After(500 * time.Millisecond):
			t.Fatal("expected pullCtx to be canceled immediately on StopContainer")
		}

		// 旧拉取滞后返回 nil 不得发射 ImagePulled 或拉起容器。
		releasePull <- struct{}{}
		time.Sleep(80 * time.Millisecond)
		if got := drv.StartCount("ctr-stop"); got != 0 {
			t.Fatalf("canceled pull must not start container, got StartCount=%d", got)
		}
		if master.hasEvent("ctr-stop", "ImagePulled") {
			t.Fatalf("canceled pull must not emit ImagePulled, events=%+v", master.allEvents())
		}
	})

	t.Run("cancel_on_epoch_bump", func(t *testing.T) {
		master := newFakeMaster(25 * time.Millisecond)
		drv := newFakeImageDriver(sim.SimConfig{})
		oldPullStarted := make(chan context.Context, 1)
		releaseOldPull := make(chan struct{})
		drv.ensureHook = func(ctx context.Context, image string) error {
			if image == "repo/epoch-old:v1" {
				oldPullStarted <- ctx
				<-releaseOldPull
				return nil
			}
			drv.setReady(image, true)
			return nil
		}
		drv.setReady("repo/epoch-new:v2", true)

		client, cleanup := startAgentWithBufconn(t, master, drv, 20*time.Millisecond, 80*time.Millisecond)
		defer cleanup()
		defer close(releaseOldPull)

		oldSpec := baseSpec("repo/epoch-old:v1", domain.RestartAlways, 0)
		newSpec := baseSpec("repo/epoch-new:v2", domain.RestartNever, 0)
		master.setDesired(apiv1.ContainerAssignment{ContainerID: "ctr-epoch", Epoch: 1, Spec: oldSpec})
		if _, err := client.DispatchContainer(context.Background(), &apiv1.DispatchReq{
			Assignment: apiv1.ContainerAssignment{ContainerID: "ctr-epoch", Epoch: 1, Spec: oldSpec},
		}); err != nil {
			t.Fatalf("DispatchContainer epoch 1 failed: %v", err)
		}

		var oldPullCtx context.Context
		select {
		case oldPullCtx = <-oldPullStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for epoch 1 pull start")
		}

		master.setDesired(apiv1.ContainerAssignment{ContainerID: "ctr-epoch", Epoch: 2, Spec: newSpec})
		if _, err := client.DispatchContainer(context.Background(), &apiv1.DispatchReq{
			Assignment: apiv1.ContainerAssignment{ContainerID: "ctr-epoch", Epoch: 2, Spec: newSpec},
		}); err != nil {
			t.Fatalf("DispatchContainer epoch 2 failed: %v", err)
		}

		select {
		case <-oldPullCtx.Done():
		case <-time.After(500 * time.Millisecond):
			t.Fatal("expected old pullCtx to be canceled immediately on epoch bump")
		}

		waitFor(t, 2*time.Second, "epoch 2 container running", func() bool {
			st, err := drv.Inspect(context.Background(), "ctr-epoch")
			return err == nil && st.Epoch == 2 && st.State == runtime.StateRunning
		})

		// 放行旧 Epoch 拉取并确认不会覆盖或重启新 Epoch 容器。
		releaseOldPull <- struct{}{}
		time.Sleep(80 * time.Millisecond)
		if got := drv.StartCount("ctr-epoch"); got != 1 {
			t.Fatalf("late old pull must not trigger extra start, got StartCount=%d", got)
		}
		if master.hasEvent("ctr-epoch", "ImagePulled") {
			t.Fatalf("late old pull must not emit ImagePulled, events=%+v", master.allEvents())
		}
		st, err := drv.Inspect(context.Background(), "ctr-epoch")
		if err != nil || st.Epoch != 2 || st.State != runtime.StateRunning {
			t.Fatalf("expected epoch 2 container to remain running, got st=%+v err=%v", st, err)
		}
	})

	t.Run("cancel_on_fence_and_implicit_stop", func(t *testing.T) {
		master := newFakeMaster(20 * time.Millisecond)
		drv := newFakeImageDriver(sim.SimConfig{})
		pullStarted := make(chan struct {
			image string
			ctx   context.Context
		}, 4)
		releasePull := make(chan struct{})
		drv.ensureHook = func(ctx context.Context, image string) error {
			pullStarted <- struct {
				image string
				ctx   context.Context
			}{image: image, ctx: ctx}
			<-releasePull
			return nil
		}

		client, cleanup := startAgentWithBufconn(t, master, drv, 20*time.Millisecond, 80*time.Millisecond)
		defer cleanup()
		defer close(releasePull)

		fenceSpec := baseSpec("repo/fence:v1", domain.RestartAlways, 0)
		implicitSpec := baseSpec("repo/implicit:v1", domain.RestartAlways, 0)
		master.setDesired(
			apiv1.ContainerAssignment{ContainerID: "ctr-fence", Epoch: 1, Spec: fenceSpec},
			apiv1.ContainerAssignment{ContainerID: "ctr-implicit", Epoch: 1, Spec: implicitSpec},
		)
		for _, item := range []apiv1.ContainerAssignment{
			{ContainerID: "ctr-fence", Epoch: 1, Spec: fenceSpec},
			{ContainerID: "ctr-implicit", Epoch: 1, Spec: implicitSpec},
		} {
			if _, err := client.DispatchContainer(context.Background(), &apiv1.DispatchReq{Assignment: item}); err != nil {
				t.Fatalf("DispatchContainer %s failed: %v", item.ContainerID, err)
			}
		}

		ctxs := make(map[string]context.Context, 2)
		for len(ctxs) < 2 {
			select {
			case p := <-pullStarted:
				ctxs[p.image] = p.ctx
			case <-time.After(2 * time.Second):
				t.Fatalf("timed out waiting for pulls, got=%v", ctxs)
			}
		}

		// 等待一轮心跳后移除 desired 并下发围栏停机，同时验证隐式停机与围栏都会取消 pullCtx。
		waitFor(t, 1*time.Second, "heartbeat observed both pulling containers", func() bool {
			_, ok1 := master.latestReport("ctr-fence")
			_, ok2 := master.latestReport("ctr-implicit")
			return ok1 && ok2
		})
		master.setDesired()
		master.queueFences(apiv1.FenceStop{ContainerID: "ctr-fence", Epoch: 1, Reason: "test-fence"})

		for img, pCtx := range ctxs {
			select {
			case <-pCtx.Done():
			case <-time.After(2 * time.Second):
				t.Fatalf("expected pullCtx for %s to be canceled", img)
			}
		}
		if got := drv.StartCount("ctr-fence"); got != 0 {
			t.Fatalf("fenced container must not start, got %d", got)
		}
		if got := drv.StartCount("ctr-implicit"); got != 0 {
			t.Fatalf("implicitly stopped container must not start, got %d", got)
		}
	})

	t.Run("cancel_on_shutdown", func(t *testing.T) {
		master := newFakeMaster(25 * time.Millisecond)
		drv := newFakeImageDriver(sim.SimConfig{})
		pullStarted := make(chan context.Context, 1)
		releasePull := make(chan struct{})
		drv.ensureHook = func(ctx context.Context, _ string) error {
			pullStarted <- ctx
			<-releasePull
			return nil
		}

		client, cleanup := startAgentWithBufconn(t, master, drv, 20*time.Millisecond, 80*time.Millisecond)
		defer close(releasePull)

		spec := baseSpec("repo/shutdown:v1", domain.RestartAlways, 0)
		master.setDesired(apiv1.ContainerAssignment{ContainerID: "ctr-shutdown", Epoch: 1, Spec: spec})
		if _, err := client.DispatchContainer(context.Background(), &apiv1.DispatchReq{
			Assignment: apiv1.ContainerAssignment{ContainerID: "ctr-shutdown", Epoch: 1, Spec: spec},
		}); err != nil {
			t.Fatalf("DispatchContainer failed: %v", err)
		}

		var pullCtx context.Context
		select {
		case pullCtx = <-pullStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for pull start")
		}

		cleanup()
		select {
		case <-pullCtx.Done():
		case <-time.After(500 * time.Millisecond):
			t.Fatal("expected pullCtx to be canceled on agent shutdown")
		}
		if got := drv.StartCount("ctr-shutdown"); got != 0 {
			t.Fatalf("shutdown-canceled pull must not start container, got %d", got)
		}
	})
}

// TestAgentPermanentStartErrorSkipsRestartAlways 验证 RestartAlways 策略下：
// 1. 镜像拉取返回 ErrPermanent 时直接进入 ActualFailed（0 次重启、不再重试）；
// 2. 临时错误则触发指数退避异步重试，并在后续成功时拉起进入 ActualRunning。
func TestAgentPermanentStartErrorSkipsRestartAlways(t *testing.T) {
	t.Run("permanent_error_fast_fail", func(t *testing.T) {
		master := newFakeMaster(20 * time.Millisecond)
		drv := newFakeImageDriver(sim.SimConfig{})
		drv.ensureHook = func(_ context.Context, _ string) error {
			return domain.MarkPermanent(errors.New("404 not found"))
		}

		client, cleanup := startAgentWithBufconn(t, master, drv, 20*time.Millisecond, 60*time.Millisecond)
		defer cleanup()

		spec := baseSpec("repo/missing:404", domain.RestartAlways, 0)
		master.setDesired(apiv1.ContainerAssignment{ContainerID: "ctr-404", Epoch: 1, Spec: spec})
		if _, err := client.DispatchContainer(context.Background(), &apiv1.DispatchReq{
			Assignment: apiv1.ContainerAssignment{ContainerID: "ctr-404", Epoch: 1, Spec: spec},
		}); err != nil {
			t.Fatalf("DispatchContainer failed: %v", err)
		}

		waitFor(t, 2*time.Second, "permanent pull error transitions directly to ActualFailed", func() bool {
			rep, ok := master.latestReport("ctr-404")
			return ok && rep.ActualState == domain.ActualFailed && master.hasEvent("ctr-404", "Failed")
		})

		time.Sleep(120 * time.Millisecond)
		rep, _ := master.latestReport("ctr-404")
		if rep.RestartCount != 0 {
			t.Fatalf("permanent failure must not increment RestartCount, got %d", rep.RestartCount)
		}
		if got := drv.ensureCallCount("repo/missing:404"); got != 1 {
			t.Fatalf("permanent failure must not retry EnsureImage, got %d calls", got)
		}
		if got := drv.StartCount("ctr-404"); got != 0 {
			t.Fatalf("permanent failure must not start container, got %d", got)
		}
		if master.hasEvent("ctr-404", "Restarting") {
			t.Fatalf("permanent failure must not emit Restarting event, got %+v", master.allEvents())
		}
	})

	t.Run("transient_error_triggers_backoff_retry", func(t *testing.T) {
		master := newFakeMaster(20 * time.Millisecond)
		drv := newFakeImageDriver(sim.SimConfig{})
		var attempts atomic.Int32
		drv.ensureHook = func(_ context.Context, image string) error {
			if attempts.Add(1) == 1 {
				return errors.New("temporary registry 503")
			}
			drv.setReady(image, true)
			return nil
		}

		client, cleanup := startAgentWithBufconn(t, master, drv, 30*time.Millisecond, 90*time.Millisecond)
		defer cleanup()

		spec := baseSpec("repo/flaky:v1", domain.RestartAlways, 0)
		master.setDesired(apiv1.ContainerAssignment{ContainerID: "ctr-flaky", Epoch: 1, Spec: spec})
		if _, err := client.DispatchContainer(context.Background(), &apiv1.DispatchReq{
			Assignment: apiv1.ContainerAssignment{ContainerID: "ctr-flaky", Epoch: 1, Spec: spec},
		}); err != nil {
			t.Fatalf("DispatchContainer failed: %v", err)
		}

		waitFor(t, 2*time.Second, "transient error schedules backoff restart then succeeds", func() bool {
			rep, ok := master.latestReport("ctr-flaky")
			return ok &&
				rep.ActualState == domain.ActualRunning &&
				rep.RestartCount >= 1 &&
				master.hasEvent("ctr-flaky", "Restarting") &&
				master.hasEvent("ctr-flaky", "ImagePulled")
		})
		if got := drv.ensureCallCount("repo/flaky:v1"); got < 2 {
			t.Fatalf("expected at least 2 EnsureImage calls on transient error, got %d", got)
		}
		if got := drv.StartCount("ctr-flaky"); got != 1 {
			t.Fatalf("expected ctr-flaky StartCount=1 after retry succeeded, got %d", got)
		}
	})
}

// TestAgentStopFailureDuringPullDefersRepull 验证在异步镜像拉取进行期间，
// 若 FenceStop、StopContainer 或高 Epoch 替换触发 cancelPullLocked 后底层 drv.Stop 临时失败，
// 不会在同一心跳 Step C 或紧随其后的心跳中立刻重新调用 EnsureImage。
func TestAgentStopFailureDuringPullDefersRepull(t *testing.T) {
	t.Run("fence_stop_failure_skips_same_heartbeat_repull", func(t *testing.T) {
		master := newFakeMaster(20 * time.Millisecond)
		drv := newFakeImageDriver(sim.SimConfig{})
		pullStarted := make(chan context.Context, 4)
		releasePull := make(chan struct{})
		drv.ensureHook = func(ctx context.Context, _ string) error {
			pullStarted <- ctx
			<-releasePull
			return nil
		}
		drv.stopHook = func(_ context.Context, _ string, _ time.Duration) error {
			return errors.New("transient stop failure")
		}

		client, cleanup := startAgentWithBufconn(t, master, drv, 20*time.Millisecond, 80*time.Millisecond)
		defer cleanup()
		defer close(releasePull)

		spec := baseSpec("repo/fence-fail:v1", domain.RestartAlways, 0)
		// 刻意保留 DesiredAssignments，复现同一心跳 Step A FenceStop 失败后 Step C 立即执行的路径。
		master.setDesired(apiv1.ContainerAssignment{ContainerID: "ctr-fence-fail", Epoch: 1, Spec: spec})
		if _, err := client.DispatchContainer(context.Background(), &apiv1.DispatchReq{
			Assignment: apiv1.ContainerAssignment{ContainerID: "ctr-fence-fail", Epoch: 1, Spec: spec},
		}); err != nil {
			t.Fatalf("DispatchContainer failed: %v", err)
		}

		var pullCtx context.Context
		select {
		case pullCtx = <-pullStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for initial pull")
		}

		master.queueFences(apiv1.FenceStop{ContainerID: "ctr-fence-fail", Epoch: 1, Reason: "test-stop-fail"})
		waitFor(t, 2*time.Second, "fence stop attempted and canceled pull", func() bool {
			return drv.stopCallCount("ctr-fence-fail") >= 1 && pullCtx.Err() != nil
		})

		// 在默认退避重试窗口（200ms）内跨多拍 20ms 心跳检查，不得立即重新拉取。
		time.Sleep(100 * time.Millisecond)
		if got := drv.ensureCallCount("repo/fence-fail:v1"); got != 1 {
			t.Fatalf("FenceStop failure must not immediately re-pull image, got %d EnsureImage calls", got)
		}
	})

	t.Run("stop_container_failure_defers_repull", func(t *testing.T) {
		master := newFakeMaster(20 * time.Millisecond)
		drv := newFakeImageDriver(sim.SimConfig{})
		pullStarted := make(chan context.Context, 4)
		releasePull := make(chan struct{})
		drv.ensureHook = func(ctx context.Context, _ string) error {
			pullStarted <- ctx
			<-releasePull
			return nil
		}
		drv.stopHook = func(_ context.Context, _ string, _ time.Duration) error {
			return errors.New("transient stop failure")
		}

		client, cleanup := startAgentWithBufconn(t, master, drv, 20*time.Millisecond, 80*time.Millisecond)
		defer cleanup()
		defer close(releasePull)

		spec := baseSpec("repo/stop-fail:v1", domain.RestartAlways, 0)
		master.setDesired(apiv1.ContainerAssignment{ContainerID: "ctr-stop-fail", Epoch: 1, Spec: spec})
		if _, err := client.DispatchContainer(context.Background(), &apiv1.DispatchReq{
			Assignment: apiv1.ContainerAssignment{ContainerID: "ctr-stop-fail", Epoch: 1, Spec: spec},
		}); err != nil {
			t.Fatalf("DispatchContainer failed: %v", err)
		}

		var pullCtx context.Context
		select {
		case pullCtx = <-pullStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for initial pull")
		}

		_, err := client.StopContainer(context.Background(), &apiv1.StopReq{
			ContainerID: "ctr-stop-fail",
			Epoch:       1,
			Remove:      false,
		})
		if status.Code(err) != codes.Internal {
			t.Fatalf("expected Internal error on Stop failure, got %v", err)
		}
		select {
		case <-pullCtx.Done():
		case <-time.After(500 * time.Millisecond):
			t.Fatal("expected pullCtx to be canceled before Stop failure")
		}

		time.Sleep(100 * time.Millisecond)
		if got := drv.ensureCallCount("repo/stop-fail:v1"); got != 1 {
			t.Fatalf("StopContainer failure must defer re-pull, got %d EnsureImage calls", got)
		}
	})

	t.Run("epoch_bump_old_stop_failure_defers_repull", func(t *testing.T) {
		master := newFakeMaster(20 * time.Millisecond)
		drv := newFakeImageDriver(sim.SimConfig{})
		pullStarted := make(chan context.Context, 4)
		releasePull := make(chan struct{})
		drv.ensureHook = func(ctx context.Context, _ string) error {
			pullStarted <- ctx
			<-releasePull
			return nil
		}
		drv.stopHook = func(_ context.Context, _ string, _ time.Duration) error {
			return errors.New("transient stop failure")
		}

		client, cleanup := startAgentWithBufconn(t, master, drv, 20*time.Millisecond, 80*time.Millisecond)
		defer cleanup()
		defer close(releasePull)

		oldSpec := baseSpec("repo/epoch-stop-fail:v1", domain.RestartAlways, 0)
		newSpec := baseSpec("repo/epoch-stop-fail:v2", domain.RestartAlways, 0)
		master.setDesired(apiv1.ContainerAssignment{ContainerID: "ctr-epoch-fail", Epoch: 1, Spec: oldSpec})
		if _, err := client.DispatchContainer(context.Background(), &apiv1.DispatchReq{
			Assignment: apiv1.ContainerAssignment{ContainerID: "ctr-epoch-fail", Epoch: 1, Spec: oldSpec},
		}); err != nil {
			t.Fatalf("DispatchContainer epoch 1 failed: %v", err)
		}

		var oldPullCtx context.Context
		select {
		case oldPullCtx = <-pullStarted:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for epoch 1 pull")
		}

		_, err := client.DispatchContainer(context.Background(), &apiv1.DispatchReq{
			Assignment: apiv1.ContainerAssignment{ContainerID: "ctr-epoch-fail", Epoch: 2, Spec: newSpec},
		})
		if status.Code(err) != codes.Internal {
			t.Fatalf("expected Internal error on old-epoch Stop failure, got %v", err)
		}
		select {
		case <-oldPullCtx.Done():
		case <-time.After(500 * time.Millisecond):
			t.Fatal("expected old pullCtx to be canceled before old-epoch Stop failure")
		}

		time.Sleep(100 * time.Millisecond)
		if got := drv.ensureCallCount("repo/epoch-stop-fail:v1"); got != 1 {
			t.Fatalf("old-epoch Stop failure must defer re-pull, got %d EnsureImage calls", got)
		}
	})
}

func TestAgentAsyncPullNotReadyAfterNilEnsureBacksOff(t *testing.T) {
	master := newFakeMaster(20 * time.Millisecond)
	drv := newFakeImageDriver(sim.SimConfig{})
	// 异常驱动：EnsureImage 返回 nil，但 IsImageReady 仍持续返回 false。
	drv.ensureHook = func(_ context.Context, _ string) error {
		return nil
	}

	// 使用 250ms 退避基线配合 20ms 心跳，确保连续多轮心跳均不会热循环重拉。
	client, cleanup := startAgentWithBufconn(t, master, drv, 250*time.Millisecond, 500*time.Millisecond)
	defer cleanup()

	spec := baseSpec("repo/ghost:v1", domain.RestartAlways, 0)
	master.setDesired(apiv1.ContainerAssignment{ContainerID: "ctr-ghost", Epoch: 1, Spec: spec})
	if _, err := client.DispatchContainer(context.Background(), &apiv1.DispatchReq{
		Assignment: apiv1.ContainerAssignment{ContainerID: "ctr-ghost", Epoch: 1, Spec: spec},
	}); err != nil {
		t.Fatalf("DispatchContainer(ctr-ghost) failed: %v", err)
	}

	waitFor(t, 2*time.Second, "not-ready error reported after EnsureImage returned nil", func() bool {
		rep, ok := master.latestReport("ctr-ghost")
		return ok && strings.Contains(rep.Message, "not ready")
	})

	if master.hasEvent("ctr-ghost", "ImagePulled") {
		t.Fatal("must not emit ImagePulled when IsImageReady remains false")
	}
	if got := drv.StartCount("ctr-ghost"); got != 0 {
		t.Fatalf("container must not start when image is not ready, got StartCount=%d", got)
	}
	// 在 250ms 退避窗口内的多个 20ms 心跳周期中不得重复调用 EnsureImage。
	time.Sleep(120 * time.Millisecond)
	if got := drv.ensureCallCount("repo/ghost:v1"); got != 1 {
		t.Fatalf("expected backoff to prevent hot-loop EnsureImage calls, got %d", got)
	}
}
