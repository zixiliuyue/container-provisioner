package agent_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/agent"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/oci"
	"github.com/zixiliuyue/container-provisioner/internal/runtime"
	"github.com/zixiliuyue/container-provisioner/internal/runtime/sim"
	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/peer"
)

// gcFakeMaster 记录完整 HeartbeatReq（含 DiskPressure / DiskPressureNoExecute）与对端 TLS 证书序列号。
type gcFakeMaster struct {
	mu           sync.Mutex
	hbInterval   time.Duration
	desired      []apiv1.ContainerAssignment
	heartbeats   []*apiv1.HeartbeatReq
	lastSerial   *big.Int
	seenSerials  []string
	registered   bool
	registerAddr string
}

func newGCFakeMaster(hbInterval time.Duration) *gcFakeMaster {
	return &gcFakeMaster{hbInterval: hbInterval}
}

func (m *gcFakeMaster) RegisterNode(_ context.Context, req *apiv1.RegisterNodeReq) (*apiv1.RegisterNodeResp, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.registered = true
	m.registerAddr = req.Address
	return &apiv1.RegisterNodeResp{
		Node: domain.NodeRecord{
			ID:           req.NodeID,
			Address:      req.Address,
			Connectivity: domain.NodeReady,
		},
		HeartbeatIntervalMs: m.hbInterval.Milliseconds(),
		LeaseTTLMs:          5000,
	}, nil
}

func (m *gcFakeMaster) Heartbeat(ctx context.Context, req *apiv1.HeartbeatReq) (*apiv1.HeartbeatResp, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	cp := &apiv1.HeartbeatReq{
		NodeID:                req.NodeID,
		Containers:            append([]apiv1.ContainerStatusReport(nil), req.Containers...),
		Events:                append([]apiv1.AgentEvent(nil), req.Events...),
		KnownServicesRevision: req.KnownServicesRevision,
		DiskPressureNoExecute: req.DiskPressureNoExecute,
	}
	if req.DiskPressure != nil {
		v := *req.DiskPressure
		cp.DiskPressure = &v
	}
	m.heartbeats = append(m.heartbeats, cp)

	if p, ok := peer.FromContext(ctx); ok && p != nil {
		if ti, ok := p.AuthInfo.(credentials.TLSInfo); ok && len(ti.State.VerifiedChains) > 0 && len(ti.State.VerifiedChains[0]) > 0 {
			s := ti.State.VerifiedChains[0][0].SerialNumber
			m.lastSerial = new(big.Int).Set(s)
			m.seenSerials = append(m.seenSerials, s.String())
		}
	}

	return &apiv1.HeartbeatResp{
		DesiredAssignments: append([]apiv1.ContainerAssignment(nil), m.desired...),
	}, nil
}

func (m *gcFakeMaster) DeregisterNode(_ context.Context, _ *apiv1.DeregisterNodeReq) (*apiv1.DeregisterNodeResp, error) {
	return &apiv1.DeregisterNodeResp{Accepted: true}, nil
}

func (m *gcFakeMaster) setDesired(list ...apiv1.ContainerAssignment) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.desired = append([]apiv1.ContainerAssignment(nil), list...)
}

func (m *gcFakeMaster) latestHeartbeat() (*apiv1.HeartbeatReq, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.heartbeats) == 0 {
		return nil, false
	}
	return m.heartbeats[len(m.heartbeats)-1], true
}

func (m *gcFakeMaster) latestPeerSerial() (string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.lastSerial == nil {
		return "", false
	}
	return m.lastSerial.String(), true
}

func (m *gcFakeMaster) getRegisterAddr() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.registerAddr
}

func (m *gcFakeMaster) sawPressure(want bool) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, hb := range m.heartbeats {
		if hb.DiskPressure != nil && *hb.DiskPressure == want {
			return true
		}
	}
	return false
}

// fakeGCDriver 同时实现 runtime.RuntimeDriver、runtime.ImageDriver、agent.ImagePinDriver 与 agent.DiskGCDriver，
// 用于在单元测试中精确断言 Pin 生命周期窗口与 GC 保护集合。
type fakeGCDriver struct {
	*sim.Driver

	mu           sync.Mutex
	readyImages  map[string]bool
	pinCounts    map[string]int
	pinCalls     map[string]int
	unpinCalls   map[string]int
	pinErr       map[string]error
	ensureCalls  map[string]int
	ensureHook   func(ctx context.Context, image string) error
	isReadyHook  func(image string)
	createHook   func(ctx context.Context, spec runtime.ContainerSpec)
	pruneCalls   []map[string]bool
	collectCalls []gcCollectCall
	collectHook  func(keepRefs []string, maxUnusedBytes int64) (oci.GCResult, error)
}

type gcCollectCall struct {
	keepRefs       []string
	maxUnusedBytes int64
}

func newFakeGCDriver() *fakeGCDriver {
	return &fakeGCDriver{
		Driver:      sim.NewDriver(sim.SimConfig{}),
		readyImages: make(map[string]bool),
		pinCounts:   make(map[string]int),
		pinCalls:    make(map[string]int),
		unpinCalls:  make(map[string]int),
		pinErr:      make(map[string]error),
		ensureCalls: make(map[string]int),
	}
}

func (d *fakeGCDriver) setReady(image string, ready bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.readyImages[image] = ready
}

func (d *fakeGCDriver) IsImageReady(ref string) bool {
	d.mu.Lock()
	hook := d.isReadyHook
	ready := d.readyImages[ref]
	d.mu.Unlock()
	if hook != nil {
		hook(ref)
	}
	return ready
}

func (d *fakeGCDriver) EnsureImage(ctx context.Context, ref string) error {
	d.mu.Lock()
	d.ensureCalls[ref]++
	hook := d.ensureHook
	d.mu.Unlock()
	if hook != nil {
		return hook(ctx, ref)
	}
	d.setReady(ref, true)
	return nil
}

func (d *fakeGCDriver) PinImage(ref string) (func(), error) {
	d.mu.Lock()
	if err := d.pinErr[ref]; err != nil {
		d.mu.Unlock()
		return nil, err
	}
	d.pinCalls[ref]++
	d.pinCounts[ref]++
	d.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			d.mu.Lock()
			d.unpinCalls[ref]++
			d.pinCounts[ref]--
			d.mu.Unlock()
		})
	}, nil
}

func (d *fakeGCDriver) CreateAndStart(ctx context.Context, spec runtime.ContainerSpec) (runtime.RuntimeStatus, error) {
	d.mu.Lock()
	hook := d.createHook
	d.mu.Unlock()
	if hook != nil {
		hook(ctx, spec)
	}
	return d.Driver.CreateAndStart(ctx, spec)
}

func (d *fakeGCDriver) CollectImageGarbage(keepRefs []string, maxUnusedBytes int64) (oci.GCResult, error) {
	d.mu.Lock()
	cp := append([]string(nil), keepRefs...)
	d.collectCalls = append(d.collectCalls, gcCollectCall{keepRefs: cp, maxUnusedBytes: maxUnusedBytes})
	hook := d.collectHook
	d.mu.Unlock()
	if hook != nil {
		return hook(cp, maxUnusedBytes)
	}
	return oci.GCResult{}, nil
}

func (d *fakeGCDriver) PruneUnusedContainerDirs(keepContainerIDs map[string]bool) (int, int64, error) {
	cp := make(map[string]bool, len(keepContainerIDs))
	for k, v := range keepContainerIDs {
		cp[k] = v
	}
	d.mu.Lock()
	d.pruneCalls = append(d.pruneCalls, cp)
	d.mu.Unlock()
	return 1, 1024, nil
}

func (d *fakeGCDriver) pinCount(ref string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.pinCounts[ref]
}

func (d *fakeGCDriver) pinStats(ref string) (pins, unpins int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.pinCalls[ref], d.unpinCalls[ref]
}

func (d *fakeGCDriver) ensureCount(ref string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.ensureCalls[ref]
}

func (d *fakeGCDriver) snapshotGCCalls() ([]map[string]bool, []gcCollectCall) {
	d.mu.Lock()
	defer d.mu.Unlock()
	prunes := append([]map[string]bool(nil), d.pruneCalls...)
	collects := append([]gcCollectCall(nil), d.collectCalls...)
	return prunes, collects
}

func TestAgentDiskPressureConfigValidation(t *testing.T) {
	drv := newFakeGCDriver()
	okStatfs := func(string) (uint64, uint64, error) { return 10, 100, nil }

	// 默认阈值（<= 0 自动补全 85/75 与 30s）应合法通过。
	if _, err := agent.New(agent.Config{
		NodeID:     "n1",
		MasterAddr: "127.0.0.1:9090",
		DiskPressure: agent.NodeDiskPressureConfig{
			Enabled:  true,
			StatfsFn: okStatfs,
		},
	}, drv); err != nil {
		t.Fatalf("expected default DiskPressure thresholds to pass, got %v", err)
	}

	invalidCases := []struct {
		name string
		cfg  agent.Config
	}{
		{
			name: "negative_tls_reload_interval",
			cfg:  agent.Config{NodeID: "n1", MasterAddr: "127.0.0.1:9090", TLSReloadInterval: -time.Second},
		},
		{
			name: "low_equal_high",
			cfg: agent.Config{
				NodeID: "n1", MasterAddr: "127.0.0.1:9090",
				DiskPressure: agent.NodeDiskPressureConfig{
					Enabled: true, LowThresholdPercent: 85, HighThresholdPercent: 85, StatfsFn: okStatfs,
				},
			},
		},
		{
			name: "low_above_high",
			cfg: agent.Config{
				NodeID: "n1", MasterAddr: "127.0.0.1:9090",
				DiskPressure: agent.NodeDiskPressureConfig{
					Enabled: true, LowThresholdPercent: 90, HighThresholdPercent: 80, StatfsFn: okStatfs,
				},
			},
		},
		{
			name: "high_100",
			cfg: agent.Config{
				NodeID: "n1", MasterAddr: "127.0.0.1:9090",
				DiskPressure: agent.NodeDiskPressureConfig{
					Enabled: true, LowThresholdPercent: 75, HighThresholdPercent: 100, StatfsFn: okStatfs,
				},
			},
		},
		{
			name: "negative_max_unused_bytes",
			cfg: agent.Config{
				NodeID: "n1", MasterAddr: "127.0.0.1:9090",
				DiskPressure: agent.NodeDiskPressureConfig{
					Enabled: true, LowThresholdPercent: 75, HighThresholdPercent: 85, MaxUnusedImageBytes: -1, StatfsFn: okStatfs,
				},
			},
		},
		{
			name: "missing_statfs_and_state_dir",
			cfg: agent.Config{
				NodeID: "n1", MasterAddr: "127.0.0.1:9090",
				DiskPressure: agent.NodeDiskPressureConfig{Enabled: true},
			},
		},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := agent.New(tc.cfg, drv); err == nil {
				t.Fatalf("expected agent.New to fail closed for %s", tc.name)
			}
		})
	}
}

// TestAgentDiskPressureTriggersGCAndTaintEviction 验证磁盘水位 GC 与 [Low, High] 滞回环路：
// 1. 磁盘 >= High 时触发容器目录与镜像 GC，同时保护运行中容器与异步拉取中镜像（零 unpin 窗口）；
// 2. GC 后仍 >= High 时立即上报 DiskPressure=true 与 DiskPressureNoExecute=true；
// 3. 回落至 Low+1 及精确 Low 时保持 DiskPressure=true（滞回防抖）；
// 4. 严格低于 Low 时才清除为 DiskPressure=false。
func TestAgentDiskPressureTriggersGCAndTaintEviction(t *testing.T) {
	master := newGCFakeMaster(25 * time.Millisecond)
	masterLis, _, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
		apiv1.RegisterAgentControlServiceServer(gs, master)
	})
	t.Cleanup(stopMaster)

	drv := newFakeGCDriver()
	drv.setReady("repo/active:v1", true)

	pullStarted := make(chan struct{})
	releasePull := make(chan struct{})
	var startOnce, releaseOnce sync.Once
	var pinCountAtCreate atomic.Int32
	drv.ensureHook = func(ctx context.Context, image string) error {
		if image != "repo/pulling:v1" {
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
	drv.createHook = func(_ context.Context, spec runtime.ContainerSpec) {
		if spec.Image == "repo/pulling:v1" {
			pinCountAtCreate.Store(int32(drv.pinCount(spec.Image)))
		}
	}

	var usedPct atomic.Int64
	usedPct.Store(50)

	ag, err := agent.New(agent.Config{
		NodeID:     "node-gc",
		MasterAddr: "bufconn",
		ListenAddr: "127.0.0.1:0",
		Capacity:   domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4096},
		DiskPressure: agent.NodeDiskPressureConfig{
			Enabled:              true,
			HighThresholdPercent: 85,
			LowThresholdPercent:  75,
			CheckInterval:        20 * time.Millisecond,
			MaxUnusedImageBytes:  4096,
			EvictNoExecute:       true,
			StateDir:             t.TempDir(),
			StatfsFn: func(string) (uint64, uint64, error) {
				return uint64(usedPct.Load()), 100, nil
			},
		},
		Dialer: func(ctx context.Context, _ string) (*grpc.ClientConn, error) {
			return apiv1.Dial(ctx, "passthrough:///bufconn",
				grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
					return masterLis.Dial()
				}),
				grpc.WithTransportCredentials(insecureCredentials()),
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
		releaseOnce.Do(func() { close(releasePull) })
		cancel()
		if err := <-done; err != nil {
			t.Errorf("agent.Run failed: %v", err)
		}
	})

	waitFor(t, 3*time.Second, "initial heartbeat reports DiskPressure=false", func() bool {
		hb, ok := master.latestHeartbeat()
		return ok && hb.DiskPressure != nil && !*hb.DiskPressure && hb.DiskPressureNoExecute
	})

	activeSpec := baseSpec("repo/active:v1", domain.RestartNever, 0)
	pullSpec := baseSpec("repo/pulling:v1", domain.RestartNever, 0)
	master.setDesired(
		apiv1.ContainerAssignment{ContainerID: "ctr-active", Epoch: 1, Spec: activeSpec},
		apiv1.ContainerAssignment{ContainerID: "ctr-pulling", Epoch: 1, Spec: pullSpec},
	)

	select {
	case <-pullStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for repo/pulling:v1 EnsureImage to start")
	}
	if got := drv.pinCount("repo/pulling:v1"); got < 1 {
		t.Fatalf("expected repo/pulling:v1 to be pinned while pulling, got pinCount=%d", got)
	}
	waitFor(t, 3*time.Second, "ctr-active running", func() bool {
		st, err := drv.Inspect(context.Background(), "ctr-active")
		return err == nil && st.State == runtime.StateRunning
	})

	// 升高磁盘使用率超过 High=85%，且 GC 后维持 90% 触发污点上报。
	usedPct.Store(90)
	waitFor(t, 3*time.Second, "GC runs and heartbeat reports DiskPressure=true", func() bool {
		prunes, collects := drv.snapshotGCCalls()
		hb, ok := master.latestHeartbeat()
		return len(prunes) > 0 && len(collects) > 0 && ok && hb.DiskPressure != nil && *hb.DiskPressure && hb.DiskPressureNoExecute
	})

	prunes, collects := drv.snapshotGCCalls()
	lastPrune := prunes[len(prunes)-1]
	if !lastPrune["ctr-active"] || !lastPrune["ctr-pulling"] {
		t.Fatalf("expected protected container IDs to include ctr-active and ctr-pulling, got %+v", lastPrune)
	}
	lastCollect := collects[len(collects)-1]
	if lastCollect.maxUnusedBytes != 4096 {
		t.Fatalf("CollectImageGarbage maxUnusedBytes = %d, want 4096", lastCollect.maxUnusedBytes)
	}
	if !slices.Contains(lastCollect.keepRefs, "repo/active:v1") || !slices.Contains(lastCollect.keepRefs, "repo/pulling:v1") {
		t.Fatalf("expected keepRefs to protect active & pulling images, got %v", lastCollect.keepRefs)
	}

	// 放行拉取，确认交接窗口内（EnsureImage 返回 -> CreateAndStart 执行）pin 仍保持，并在启动后释放。
	releaseOnce.Do(func() { close(releasePull) })
	waitFor(t, 3*time.Second, "ctr-pulling started with pin held across handoff", func() bool {
		st, err := drv.Inspect(context.Background(), "ctr-pulling")
		return err == nil && st.State == runtime.StateRunning
	})
	if pinCountAtCreate.Load() < 1 {
		t.Fatalf("expected pin to remain held during CreateAndStart handoff, got %d", pinCountAtCreate.Load())
	}
	waitFor(t, 2*time.Second, "pull pin released after CreateAndStart completed", func() bool {
		return drv.pinCount("repo/pulling:v1") == 0
	})

	// 滞回区间：回落至 Low+1 (76%) 和精确 Low (75%) 均必须保持 DiskPressure=true。
	for _, pct := range []int64{76, 75} {
		usedPct.Store(pct)
		time.Sleep(100 * time.Millisecond)
		hb, ok := master.latestHeartbeat()
		if !ok || hb.DiskPressure == nil || !*hb.DiskPressure {
			t.Fatalf("hysteresis violated at %d%%: expected DiskPressure=true, got %+v", pct, hb)
		}
	}

	// 严格低于 Low=75% 时恢复为 DiskPressure=false。
	usedPct.Store(74)
	waitFor(t, 3*time.Second, "DiskPressure cleared below Low threshold", func() bool {
		hb, ok := master.latestHeartbeat()
		return ok && hb.DiskPressure != nil && !*hb.DiskPressure
	})
}

func TestAgentDiskPressureDisabledKeepsNilHeartbeatField(t *testing.T) {
	master := newGCFakeMaster(20 * time.Millisecond)
	masterLis, _, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
		apiv1.RegisterAgentControlServiceServer(gs, master)
	})
	t.Cleanup(stopMaster)

	drv := newFakeGCDriver()
	ag, err := agent.New(agent.Config{
		NodeID:     "node-nogc",
		MasterAddr: "bufconn",
		Dialer: func(ctx context.Context, _ string) (*grpc.ClientConn, error) {
			return apiv1.Dial(ctx, "passthrough:///bufconn",
				grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
					return masterLis.Dial()
				}),
				grpc.WithTransportCredentials(insecureCredentials()),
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
		_ = <-done
	})

	waitFor(t, 2*time.Second, "heartbeat received without DiskPressure", func() bool {
		_, ok := master.latestHeartbeat()
		return ok
	})
	hb, _ := master.latestHeartbeat()
	if hb.DiskPressure != nil || hb.DiskPressureNoExecute {
		t.Fatalf("expected nil DiskPressure and false NoExecute when GC disabled, got %+v", hb)
	}
}

func TestAgentPullPinReleasedOnCancelErrorAndPinFailure(t *testing.T) {
	master := newGCFakeMaster(25 * time.Millisecond)
	masterLis, _, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
		apiv1.RegisterAgentControlServiceServer(gs, master)
	})
	t.Cleanup(stopMaster)

	drv := newFakeGCDriver()
	drv.pinErr["repo/pin-fail:v1"] = domain.MarkPermanent(errors.New("pin denied"))
	cancelPullStarted := make(chan struct{})
	var cancelStartOnce sync.Once
	drv.ensureHook = func(ctx context.Context, image string) error {
		switch image {
		case "repo/cancel:v1":
			cancelStartOnce.Do(func() { close(cancelPullStarted) })
			<-ctx.Done()
			return ctx.Err()
		case "repo/err:v1":
			return domain.MarkPermanent(errors.New("registry 404"))
		default:
			drv.setReady(image, true)
			return nil
		}
	}

	ag, err := agent.New(agent.Config{
		NodeID:     "node-pin",
		MasterAddr: "bufconn",
		ListenAddr: "127.0.0.1:0",
		Dialer: func(ctx context.Context, _ string) (*grpc.ClientConn, error) {
			return apiv1.Dial(ctx, "passthrough:///bufconn",
				grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
					return masterLis.Dial()
				}),
				grpc.WithTransportCredentials(insecureCredentials()),
			)
		},
	}, drv)
	if err != nil {
		t.Fatalf("agent.New failed: %v", err)
	}
	agentSrv := grpc.NewServer()
	ag.RegisterOnGRPC(agentSrv)
	agLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen agent grpc: %v", err)
	}
	go func() { _ = agentSrv.Serve(agLis) }()
	t.Cleanup(func() { agentSrv.Stop(); _ = agLis.Close() })

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- ag.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		_ = <-done
	})

	cc, err := apiv1.Dial(context.Background(), agLis.Addr().String(), grpc.WithTransportCredentials(insecureCredentials()))
	if err != nil {
		t.Fatalf("dial agent: %v", err)
	}
	defer func() { _ = cc.Close() }()
	client := apiv1.NewNodeAgentServiceClient(cc)

	// 1. PinImage 失败时必须 fail-closed 且不得调用 EnsureImage。
	if _, err := client.DispatchContainer(context.Background(), &apiv1.DispatchReq{
		Assignment: apiv1.ContainerAssignment{ContainerID: "ctr-pin-fail", Epoch: 1, Spec: baseSpec("repo/pin-fail:v1", domain.RestartAlways, 0)},
	}); err != nil {
		t.Fatalf("DispatchContainer(ctr-pin-fail) unexpected rpc error: %v", err)
	}
	if got := drv.ensureCount("repo/pin-fail:v1"); got != 0 {
		t.Fatalf("EnsureImage must not run when PinImage fails, got %d", got)
	}

	// 2. EnsureImage 报错时释放 pin。
	if _, err := client.DispatchContainer(context.Background(), &apiv1.DispatchReq{
		Assignment: apiv1.ContainerAssignment{ContainerID: "ctr-err", Epoch: 1, Spec: baseSpec("repo/err:v1", domain.RestartNever, 0)},
	}); err != nil {
		t.Fatalf("DispatchContainer(ctr-err) unexpected rpc error: %v", err)
	}
	waitFor(t, 2*time.Second, "pin released on pull error", func() bool {
		pins, unpins := drv.pinStats("repo/err:v1")
		return pins == 1 && unpins == 1 && drv.pinCount("repo/err:v1") == 0
	})

	// 3. StopContainer 取消拉取时释放 pin。
	if _, err := client.DispatchContainer(context.Background(), &apiv1.DispatchReq{
		Assignment: apiv1.ContainerAssignment{ContainerID: "ctr-cancel", Epoch: 1, Spec: baseSpec("repo/cancel:v1", domain.RestartNever, 0)},
	}); err != nil {
		t.Fatalf("DispatchContainer(ctr-cancel) unexpected rpc error: %v", err)
	}
	select {
	case <-cancelPullStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for repo/cancel:v1 pull to start")
	}
	if _, err := client.StopContainer(context.Background(), &apiv1.StopReq{ContainerID: "ctr-cancel", Epoch: 1, Remove: true}); err != nil {
		t.Fatalf("StopContainer(ctr-cancel) failed: %v", err)
	}
	if pins, unpins := drv.pinStats("repo/cancel:v1"); pins != 1 || unpins != 1 || drv.pinCount("repo/cancel:v1") != 0 {
		t.Fatalf("expected pin released exactly once on StopContainer cancel, got pins=%d unpins=%d count=%d", pins, unpins, drv.pinCount("repo/cancel:v1"))
	}
}

func TestAgentDiskPressureGCReclaimsBelowLowStaysHealthy(t *testing.T) {
	master := newGCFakeMaster(25 * time.Millisecond)
	masterLis, _, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
		apiv1.RegisterAgentControlServiceServer(gs, master)
	})
	t.Cleanup(stopMaster)

	var usedPct atomic.Int64
	usedPct.Store(90)
	drv := newFakeGCDriver()
	drv.collectHook = func([]string, int64) (oci.GCResult, error) {
		usedPct.Store(70)
		return oci.GCResult{ReclaimedBytes: 1024}, nil
	}

	ag, err := agent.New(agent.Config{
		NodeID:     "node-reclaim",
		MasterAddr: "bufconn",
		DiskPressure: agent.NodeDiskPressureConfig{
			Enabled:              true,
			HighThresholdPercent: 85,
			LowThresholdPercent:  75,
			CheckInterval:        20 * time.Millisecond,
			StateDir:             t.TempDir(),
			StatfsFn: func(string) (uint64, uint64, error) {
				return uint64(usedPct.Load()), 100, nil
			},
		},
		Dialer: func(ctx context.Context, _ string) (*grpc.ClientConn, error) {
			return apiv1.Dial(ctx, "passthrough:///bufconn",
				grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
					return masterLis.Dial()
				}),
				grpc.WithTransportCredentials(insecureCredentials()),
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
		_ = <-done
	})

	waitFor(t, 2*time.Second, "GC runs and usage drops to 70%", func() bool {
		_, collects := drv.snapshotGCCalls()
		_, ok := master.latestHeartbeat()
		return len(collects) > 0 && ok && usedPct.Load() == 70
	})
	time.Sleep(80 * time.Millisecond)
	if master.sawPressure(true) {
		t.Fatal("expected DiskPressure never to flip true when GC reclaimed disk below Low")
	}
}

// copyFileAtomic 先写临时文件再 rename，模拟生产环境中证书热轮换的原子落盘行为。
func copyFileAtomic(t *testing.T, src, dst string, mode os.FileMode) {
	t.Helper()
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatalf("read %s: %v", src, err)
	}
	tmp := dst + ".tmp"
	if err := os.WriteFile(tmp, data, mode); err != nil {
		t.Fatalf("write %s: %v", tmp, err)
	}
	if err := os.Rename(tmp, dst); err != nil {
		t.Fatalf("rename %s -> %s: %v", tmp, dst, err)
	}
}

func readCertSerial(t *testing.T, certPath string) string {
	t.Helper()
	c, err := tls.LoadX509KeyPair(certPath, filepath.Join(filepath.Dir(certPath), filepath.Base(certPath[:len(certPath)-4])+".key"))
	if err != nil {
		t.Fatalf("load cert pair %s: %v", certPath, err)
	}
	leaf, err := x509.ParseCertificate(c.Certificate[0])
	if err != nil {
		t.Fatalf("parse cert %s: %v", certPath, err)
	}
	return leaf.SerialNumber.String()
}

// TestAgentCertReloaderHotRotationResetsLeaderPool 验证 Agent 的两种 CertReloader 接线路径：
// 1. 自有 Reloader：自动轮询切换 CA/叶子证书并重置 LeaderPool 连接，心跳不中断且入站 ServerTLS 同步生效；
// 2. 外部 Reloader：触发 ResetConns 且 Agent.Run 退出时不关闭调用方传入的 Reloader。
func TestAgentCertReloaderHotRotationResetsLeaderPool(t *testing.T) {
	startMasterTLS := func(t *testing.T, caPath, certPath, keyPath string) (string, *gcFakeMaster, *tlsx.CertReloader) {
		t.Helper()
		srvCfg := tlsx.Config{
			CAFile:            caPath,
			CertFile:          certPath,
			KeyFile:           keyPath,
			RequireClientCert: true,
			AllowedClientOUs:  []string{tlsx.RoleAgent},
		}
		rel, err := tlsx.NewCertReloader(srvCfg)
		if err != nil {
			t.Fatalf("master NewCertReloader failed: %v", err)
		}
		srvCfg.Reloader = rel
		opt, err := tlsx.NewGRPCServerOption(srvCfg)
		if err != nil {
			t.Fatalf("master NewGRPCServerOption failed: %v", err)
		}
		gs := apiv1.NewServer(opt)
		m := newGCFakeMaster(25 * time.Millisecond)
		apiv1.RegisterAgentControlServiceServer(gs, m)
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("master listen: %v", err)
		}
		go func() { _ = gs.Serve(lis) }()
		t.Cleanup(func() {
			gs.Stop()
			_ = lis.Close()
			_ = rel.Close()
		})
		return lis.Addr().String(), m, rel
	}

	t.Run("owned_reloader_auto_poll_rotates_ca_and_leaf", func(t *testing.T) {
		dir := t.TempDir()
		pki1 := tlsx.GenerateRotatedTestPKI(t, "ca-gen-1", []string{"m1"}, []string{"node-1"}, []string{"127.0.0.1"})
		pki2 := tlsx.GenerateRotatedTestPKI(t, "ca-gen-2", []string{"m1"}, []string{"node-1"}, []string{"127.0.0.1"})

		caPath := filepath.Join(dir, "ca.crt")
		mCertPath := filepath.Join(dir, "master.crt")
		mKeyPath := filepath.Join(dir, "master.key")
		aCertPath := filepath.Join(dir, "agent.crt")
		aKeyPath := filepath.Join(dir, "agent.key")
		copyFileAtomic(t, pki1.CACertPath, caPath, 0o644)
		copyFileAtomic(t, pki1.MasterCerts["m1"].CertPath, mCertPath, 0o644)
		copyFileAtomic(t, pki1.MasterCerts["m1"].KeyPath, mKeyPath, 0o600)
		copyFileAtomic(t, pki1.AgentCerts["node-1"].CertPath, aCertPath, 0o644)
		copyFileAtomic(t, pki1.AgentCerts["node-1"].KeyPath, aKeyPath, 0o600)

		serial1 := readCertSerial(t, pki1.AgentCerts["node-1"].CertPath)
		serial2 := readCertSerial(t, pki2.AgentCerts["node-1"].CertPath)

		masterAddr, master, masterRel := startMasterTLS(t, caPath, mCertPath, mKeyPath)

		ag, err := agent.New(agent.Config{
			NodeID:            "node-1",
			MasterAddr:        masterAddr,
			ListenAddr:        "127.0.0.1:0",
			TLSReloadInterval: 25 * time.Millisecond,
			ServerTLS: &tlsx.Config{
				CAFile:            caPath,
				CertFile:          aCertPath,
				KeyFile:           aKeyPath,
				RequireClientCert: true,
				AllowedClientOUs:  []string{tlsx.RoleMaster},
			},
			ClientTLS: &tlsx.Config{
				CAFile:   caPath,
				CertFile: aCertPath,
				KeyFile:  aKeyPath,
			},
		}, newFakeGCDriver())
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

		waitFor(t, 3*time.Second, "initial heartbeat using PKI1", func() bool {
			s, ok := master.latestPeerSerial()
			return ok && s == serial1
		})

		// 原子切换至全新根 CA 与叶子证书（PKI2）。
		copyFileAtomic(t, pki2.CACertPath, caPath, 0o644)
		copyFileAtomic(t, pki2.MasterCerts["m1"].CertPath, mCertPath, 0o644)
		copyFileAtomic(t, pki2.MasterCerts["m1"].KeyPath, mKeyPath, 0o600)
		copyFileAtomic(t, pki2.AgentCerts["node-1"].CertPath, aCertPath, 0o644)
		copyFileAtomic(t, pki2.AgentCerts["node-1"].KeyPath, aKeyPath, 0o600)
		if _, err := masterRel.Reload(); err != nil {
			t.Fatalf("masterRel.Reload failed: %v", err)
		}

		waitFor(t, 5*time.Second, "agent rotated to PKI2 and kept heartbeating", func() bool {
			s, ok := master.latestPeerSerial()
			return ok && s == serial2
		})

		// 验证入站 ServerTLS 同样完成轮换：PKI2 Master 可调用，旧 PKI1 Master 被拒。
		agAddr := master.getRegisterAddr()
		optNew, err := tlsx.NewGRPCDialOption(tlsx.Config{
			CAFile:   pki2.CACertPath,
			CertFile: pki2.MasterCerts["m1"].CertPath,
			KeyFile:  pki2.MasterCerts["m1"].KeyPath,
		}, agAddr)
		if err != nil {
			t.Fatalf("build PKI2 dial opt: %v", err)
		}
		waitFor(t, 3*time.Second, "agent inbound ServerTLS accepts PKI2 master", func() bool {
			cc, err := apiv1.Dial(context.Background(), agAddr, optNew)
			if err != nil {
				return false
			}
			defer func() { _ = cc.Close() }()
			callCtx, callCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer callCancel()
			_, err = apiv1.NewNodeAgentServiceClient(cc).GetStats(callCtx, &apiv1.GetStatsReq{})
			return err == nil
		})
		optOld, err := tlsx.NewGRPCDialOption(tlsx.Config{
			CAFile:   pki1.CACertPath,
			CertFile: pki1.MasterCerts["m1"].CertPath,
			KeyFile:  pki1.MasterCerts["m1"].KeyPath,
		}, agAddr)
		if err != nil {
			t.Fatalf("build PKI1 dial opt: %v", err)
		}
		oldCC, err := apiv1.Dial(context.Background(), agAddr, optOld)
		if err == nil {
			defer func() { _ = oldCC.Close() }()
			callCtx, callCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer callCancel()
			if _, rpcErr := apiv1.NewNodeAgentServiceClient(oldCC).GetStats(callCtx, &apiv1.GetStatsReq{}); rpcErr == nil {
				t.Fatal("expected old PKI1 master cert to be rejected after agent ServerTLS rotation")
			}
		}
	})

	t.Run("external_reloader_not_closed_and_unregistered", func(t *testing.T) {
		dir := t.TempDir()
		pki1 := tlsx.GenerateRotatedTestPKI(t, "ext-ca-1", []string{"m1"}, []string{"node-1"}, []string{"127.0.0.1"})
		pki2 := tlsx.GenerateRotatedTestPKI(t, "ext-ca-2", []string{"m1"}, []string{"node-1"}, []string{"127.0.0.1"})
		pki3 := tlsx.GenerateRotatedTestPKI(t, "ext-ca-3", []string{"m1"}, []string{"node-1"}, []string{"127.0.0.1"})

		caPath := filepath.Join(dir, "ca.crt")
		mCertPath := filepath.Join(dir, "master.crt")
		mKeyPath := filepath.Join(dir, "master.key")
		aCertPath := filepath.Join(dir, "agent.crt")
		aKeyPath := filepath.Join(dir, "agent.key")
		copyFileAtomic(t, pki1.CACertPath, caPath, 0o644)
		copyFileAtomic(t, pki1.MasterCerts["m1"].CertPath, mCertPath, 0o644)
		copyFileAtomic(t, pki1.MasterCerts["m1"].KeyPath, mKeyPath, 0o600)
		copyFileAtomic(t, pki1.AgentCerts["node-1"].CertPath, aCertPath, 0o644)
		copyFileAtomic(t, pki1.AgentCerts["node-1"].KeyPath, aKeyPath, 0o600)

		serial1 := readCertSerial(t, pki1.AgentCerts["node-1"].CertPath)
		serial2 := readCertSerial(t, pki2.AgentCerts["node-1"].CertPath)

		masterAddr, master, masterRel := startMasterTLS(t, caPath, mCertPath, mKeyPath)

		extRel, err := tlsx.NewCertReloader(tlsx.Config{
			CAFile:   caPath,
			CertFile: aCertPath,
			KeyFile:  aKeyPath,
		})
		if err != nil {
			t.Fatalf("external NewCertReloader failed: %v", err)
		}
		defer func() { _ = extRel.Close() }()

		ag, err := agent.New(agent.Config{
			NodeID:     "node-1",
			MasterAddr: masterAddr,
			ClientTLS: &tlsx.Config{
				CAFile:   caPath,
				CertFile: aCertPath,
				KeyFile:  aKeyPath,
				Reloader: extRel,
			},
		}, newFakeGCDriver())
		if err != nil {
			t.Fatalf("agent.New failed: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- ag.Run(ctx) }()

		waitFor(t, 3*time.Second, "initial heartbeat with external reloader PKI1", func() bool {
			s, ok := master.latestPeerSerial()
			return ok && s == serial1
		})

		copyFileAtomic(t, pki2.CACertPath, caPath, 0o644)
		copyFileAtomic(t, pki2.MasterCerts["m1"].CertPath, mCertPath, 0o644)
		copyFileAtomic(t, pki2.MasterCerts["m1"].KeyPath, mKeyPath, 0o600)
		copyFileAtomic(t, pki2.AgentCerts["node-1"].CertPath, aCertPath, 0o644)
		copyFileAtomic(t, pki2.AgentCerts["node-1"].KeyPath, aKeyPath, 0o600)
		if _, err := masterRel.Reload(); err != nil {
			t.Fatalf("masterRel.Reload failed: %v", err)
		}
		if changed, err := extRel.Reload(); err != nil || !changed {
			t.Fatalf("extRel.Reload failed: changed=%v err=%v", changed, err)
		}

		waitFor(t, 5*time.Second, "heartbeat switched to PKI2 via external reloader", func() bool {
			s, ok := master.latestPeerSerial()
			return ok && s == serial2
		})

		// 停止 Agent 后外部 Reloader 仍必须可继续正常 StartWatch/Reload（未被 Agent.Run Close）。
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("agent.Run failed: %v", err)
		}

		copyFileAtomic(t, pki3.CACertPath, caPath, 0o644)
		copyFileAtomic(t, pki3.AgentCerts["node-1"].CertPath, aCertPath, 0o644)
		copyFileAtomic(t, pki3.AgentCerts["node-1"].KeyPath, aKeyPath, 0o600)
		if changed, err := extRel.Reload(); err != nil || !changed {
			t.Fatalf("external reloader unusable after agent exit: changed=%v err=%v", changed, err)
		}
		watchCtx, watchCancel := context.WithCancel(context.Background())
		extRel.StartWatch(watchCtx, 20*time.Millisecond, false)
		watchCancel()
	})
}

func insecureCredentials() credentials.TransportCredentials {
	return insecure.NewCredentials()
}

// TestAgentCacheHitHoldsPinBeforeIsImageReadyAndAcrossStart 回归验证缓存命中路径（IsImageReady=true）的零空窗期保护：
// 1. IsImageReady 调用时镜像 Pin 必须已持有，消除与并发 gcCheckOnce 的 TOCTOU 删除窗口；
// 2. Pin 持续保持至 CreateAndStart 结束且仅申请/释放一次；
// 3. PinImage 失败时 fail-closed，不调用 IsImageReady 与 CreateAndStart。
func TestAgentCacheHitHoldsPinBeforeIsImageReadyAndAcrossStart(t *testing.T) {
	master := newGCFakeMaster(25 * time.Millisecond)
	masterLis, _, stopMaster := startBufconnServer(t, func(gs *grpc.Server) {
		apiv1.RegisterAgentControlServiceServer(gs, master)
	})
	t.Cleanup(stopMaster)

	drv := newFakeGCDriver()
	drv.setReady("repo/cached:v1", true)
	drv.pinErr["repo/cached-pin-fail:v1"] = domain.MarkPermanent(errors.New("pin denied"))

	var (
		pinAtReadyCached   atomic.Int32
		pinAtCreateCached  atomic.Int32
		readyCallsPinFail  atomic.Int32
		createCallsPinFail atomic.Int32
	)
	drv.isReadyHook = func(image string) {
		switch image {
		case "repo/cached:v1":
			pinAtReadyCached.Store(int32(drv.pinCount(image)))
		case "repo/cached-pin-fail:v1":
			readyCallsPinFail.Add(1)
		}
	}
	drv.createHook = func(_ context.Context, spec runtime.ContainerSpec) {
		switch spec.Image {
		case "repo/cached:v1":
			pinAtCreateCached.Store(int32(drv.pinCount(spec.Image)))
		case "repo/cached-pin-fail:v1":
			createCallsPinFail.Add(1)
		}
	}

	ag, err := agent.New(agent.Config{
		NodeID:     "node-cache-pin",
		MasterAddr: "bufconn",
		Dialer: func(ctx context.Context, _ string) (*grpc.ClientConn, error) {
			return apiv1.Dial(ctx, "passthrough:///bufconn",
				grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
					return masterLis.Dial()
				}),
				grpc.WithTransportCredentials(insecureCredentials()),
			)
		},
	}, drv)
	if err != nil {
		t.Fatalf("agent.New failed: %v", err)
	}
	agentSrv := grpc.NewServer()
	ag.RegisterOnGRPC(agentSrv)
	agLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen agent grpc: %v", err)
	}
	go func() { _ = agentSrv.Serve(agLis) }()
	t.Cleanup(func() { agentSrv.Stop(); _ = agLis.Close() })

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- ag.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		_ = <-done
	})

	cc, err := apiv1.Dial(context.Background(), agLis.Addr().String(), grpc.WithTransportCredentials(insecureCredentials()))
	if err != nil {
		t.Fatalf("dial agent: %v", err)
	}
	defer func() { _ = cc.Close() }()
	client := apiv1.NewNodeAgentServiceClient(cc)

	if _, err := client.DispatchContainer(context.Background(), &apiv1.DispatchReq{
		Assignment: apiv1.ContainerAssignment{ContainerID: "ctr-cached", Epoch: 1, Spec: baseSpec("repo/cached:v1", domain.RestartNever, 0)},
	}); err != nil {
		t.Fatalf("DispatchContainer(ctr-cached) failed: %v", err)
	}
	if got := pinAtReadyCached.Load(); got < 1 {
		t.Fatalf("expected PinImage to be held before IsImageReady on cache hit, got pinCount=%d", got)
	}
	if got := pinAtCreateCached.Load(); got < 1 {
		t.Fatalf("expected PinImage to remain held during CreateAndStart on cache hit, got pinCount=%d", got)
	}
	if pins, unpins := drv.pinStats("repo/cached:v1"); pins != 1 || unpins != 1 || drv.pinCount("repo/cached:v1") != 0 {
		t.Fatalf("expected single pin/unpin lifecycle on cache hit, got pins=%d unpins=%d count=%d", pins, unpins, drv.pinCount("repo/cached:v1"))
	}

	// PinImage 失败必须在调用 IsImageReady / CreateAndStart 之前 fail-closed。
	if _, err := client.DispatchContainer(context.Background(), &apiv1.DispatchReq{
		Assignment: apiv1.ContainerAssignment{ContainerID: "ctr-cached-pin-fail", Epoch: 1, Spec: baseSpec("repo/cached-pin-fail:v1", domain.RestartAlways, 0)},
	}); err != nil {
		t.Fatalf("DispatchContainer(ctr-cached-pin-fail) unexpected rpc error: %v", err)
	}
	if readyCallsPinFail.Load() != 0 || createCallsPinFail.Load() != 0 {
		t.Fatalf("IsImageReady/CreateAndStart must not run when PinImage fails, got ready=%d create=%d",
			readyCallsPinFail.Load(), createCallsPinFail.Load())
	}
}
