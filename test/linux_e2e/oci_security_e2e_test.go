//go:build linux

package linux_e2e_test

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/agent"
	"github.com/zixiliuyue/container-provisioner/internal/controlplane"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/runtime"
	"github.com/zixiliuyue/container-provisioner/internal/runtime/linux"
)

const (
	p5Bridge1       = "railp5n1"
	p5CIDR1         = "10.90.1.0/24"
	p5IPPrefix1     = "10.90.1."
	p5CgroupPrefix1 = "rail-p5-1"
	p5PortStart1    = int32(26200)
	p5PortEnd1      = int32(26299)

	p5Bridge2       = "railp5n2"
	p5CIDR2         = "10.90.2.0/24"
	p5CgroupPrefix2 = "rail-p5-2"
	p5PortStart2    = int32(26300)
	p5PortEnd2      = int32(26399)
)

// tcpToggleProxy 在 Agent 与 Master 之间提供可瞬时断连/恢复的 TCP 透传代理：
// 模拟真实网络分区触发租约超时进入 NodeUnreachable，避免优雅取消 Agent 触发 DeregisterNode 直接进入 NodeOffline。
type tcpToggleProxy struct {
	upstream string
	ln       net.Listener
	blocked  atomic.Bool

	mu     sync.Mutex
	conns  map[net.Conn]struct{}
	closed bool
	wg     sync.WaitGroup
}

func newTCPToggleProxy(t *testing.T, upstream string) *tcpToggleProxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcpToggleProxy: %v", err)
	}
	p := &tcpToggleProxy{
		upstream: upstream,
		ln:       ln,
		conns:    make(map[net.Conn]struct{}),
	}
	p.wg.Add(1)
	go p.acceptLoop()
	t.Cleanup(p.Close)
	return p
}

func (p *tcpToggleProxy) Addr() string {
	return p.ln.Addr().String()
}

func (p *tcpToggleProxy) SetBlocked(block bool) {
	p.blocked.Store(block)
	if !block {
		return
	}
	p.mu.Lock()
	for c := range p.conns {
		_ = c.Close()
		delete(p.conns, c)
	}
	p.mu.Unlock()
}

func (p *tcpToggleProxy) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	_ = p.ln.Close()
	for c := range p.conns {
		_ = c.Close()
		delete(p.conns, c)
	}
	p.mu.Unlock()
	p.wg.Wait()
}

func (p *tcpToggleProxy) trackConn(c net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.blocked.Load() {
		_ = c.Close()
		return false
	}
	p.conns[c] = struct{}{}
	return true
}

func (p *tcpToggleProxy) untrackConn(c net.Conn) {
	p.mu.Lock()
	delete(p.conns, c)
	p.mu.Unlock()
	_ = c.Close()
}

func (p *tcpToggleProxy) acceptLoop() {
	defer p.wg.Done()
	for {
		client, err := p.ln.Accept()
		if err != nil {
			return
		}
		if p.blocked.Load() || !p.trackConn(client) {
			_ = client.Close()
			continue
		}
		upstream, err := net.DialTimeout("tcp", p.upstream, time.Second)
		if err != nil {
			p.untrackConn(client)
			continue
		}
		if !p.trackConn(upstream) {
			p.untrackConn(client)
			continue
		}
		p.wg.Add(2)
		go p.pipe(client, upstream)
		go p.pipe(upstream, client)
	}
}

func (p *tcpToggleProxy) pipe(dst, src net.Conn) {
	defer p.wg.Done()
	_, _ = io.Copy(dst, src)
	p.untrackConn(dst)
	p.untrackConn(src)
}

// asyncPullTestDriver 同时实现 RuntimeDriver 与 ImageDriver，用于在无特权环境验证
// 控制面 + Agent 异步镜像拉取（不阻塞心跳续租）、ImagePulling/ImagePulled 事件及带卷节点固定语义。
type asyncPullTestDriver struct {
	mu          sync.Mutex
	ready       map[string]bool
	containers  map[string]runtime.RuntimeStatus
	nextPID     atomic.Int64
	nextPort    atomic.Int32
	pullStarted chan string
	releasePull chan struct{}
	releaseOnce sync.Once
	pullCalls   atomic.Int32
}

var (
	_ runtime.RuntimeDriver = (*asyncPullTestDriver)(nil)
	_ runtime.ImageDriver   = (*asyncPullTestDriver)(nil)
)

func newAsyncPullTestDriver(portStart int32) *asyncPullTestDriver {
	d := &asyncPullTestDriver{
		ready:       make(map[string]bool),
		containers:  make(map[string]runtime.RuntimeStatus),
		pullStarted: make(chan string, 8),
		releasePull: make(chan struct{}),
	}
	d.nextPID.Store(4000)
	d.nextPort.Store(portStart)
	return d
}

func (d *asyncPullTestDriver) ReleasePull() {
	d.releaseOnce.Do(func() {
		close(d.releasePull)
	})
}

func (d *asyncPullTestDriver) Name() string {
	return "async-pull-test"
}

func (d *asyncPullTestDriver) IsImageReady(image string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.ready[image]
}

func (d *asyncPullTestDriver) EnsureImage(ctx context.Context, image string) error {
	d.pullCalls.Add(1)
	select {
	case d.pullStarted <- image:
	default:
	}
	select {
	case <-d.releasePull:
	case <-ctx.Done():
		return ctx.Err()
	}
	d.mu.Lock()
	d.ready[image] = true
	d.mu.Unlock()
	return nil
}

func (d *asyncPullTestDriver) CreateAndStart(_ context.Context, spec runtime.ContainerSpec) (runtime.RuntimeStatus, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if prev, ok := d.containers[spec.ID]; ok && prev.State == runtime.StateRunning {
		return runtime.RuntimeStatus{}, runtime.ErrContainerExists
	}
	ports := make([]domain.PortMapping, len(spec.Ports))
	for i, p := range spec.Ports {
		p = p.Normalized()
		if p.HostPort == 0 {
			p.HostPort = d.nextPort.Add(1) - 1
		}
		ports[i] = p
	}
	st := runtime.RuntimeStatus{
		ID:            spec.ID,
		Epoch:         spec.Epoch,
		State:         runtime.StateRunning,
		Pid:           int(d.nextPID.Add(1)),
		AssignedPorts: ports,
		IPAddress:     "10.200.0.2",
		UpdatedAt:     time.Now(),
	}
	d.containers[spec.ID] = st
	return st, nil
}

func (d *asyncPullTestDriver) Stop(_ context.Context, id string, _ time.Duration) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	st, ok := d.containers[id]
	if !ok {
		return nil
	}
	st.State = runtime.StateExited
	st.ExitCode = 0
	st.UpdatedAt = time.Now()
	d.containers[id] = st
	return nil
}

func (d *asyncPullTestDriver) Remove(_ context.Context, id string) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	delete(d.containers, id)
	return nil
}

func (d *asyncPullTestDriver) Inspect(_ context.Context, id string) (runtime.RuntimeStatus, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	st, ok := d.containers[id]
	if !ok {
		return runtime.RuntimeStatus{}, runtime.ErrContainerNotFound
	}
	return st, nil
}

func (d *asyncPullTestDriver) List(_ context.Context) ([]runtime.RuntimeStatus, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]runtime.RuntimeStatus, 0, len(d.containers))
	for _, st := range d.containers {
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func (d *asyncPullTestDriver) StreamLogs(_ context.Context, id string, _ bool) (<-chan runtime.LogLine, error) {
	d.mu.Lock()
	_, ok := d.containers[id]
	d.mu.Unlock()
	if !ok {
		return nil, runtime.ErrContainerNotFound
	}
	ch := make(chan runtime.LogLine)
	close(ch)
	return ch, nil
}

func (d *asyncPullTestDriver) Stats(_ context.Context, id string) (domain.ContainerStats, error) {
	d.mu.Lock()
	st, ok := d.containers[id]
	d.mu.Unlock()
	if !ok {
		return domain.ContainerStats{}, runtime.ErrContainerNotFound
	}
	return domain.ContainerStats{
		ContainerID: id,
		Epoch:       st.Epoch,
		MemoryBytes: 1024 * 1024,
		CollectedAt: time.Now(),
	}, nil
}

func (d *asyncPullTestDriver) Exec(_ context.Context, id string, _ runtime.ExecOptions) (int, error) {
	d.mu.Lock()
	st, ok := d.containers[id]
	d.mu.Unlock()
	if !ok {
		return -1, runtime.ErrContainerNotFound
	}
	if st.State != runtime.StateRunning {
		return -1, runtime.ErrContainerNotRunning
	}
	return 0, nil
}

// startPhase5Master 仅在 Phase 5 端到端测试中使用更宽松的 LeaseTTL（2500ms），
// 避免全量 20 包并行 -race 压测时 node-1 在异步拉取尚未上报 ImagePulling 前误触发租约过期被围栏移除。
func startPhase5Master(t *testing.T, dataDir string) *masterHandle {
	t.Helper()
	srv, err := controlplane.New(controlplane.Config{
		ListenAddr:        "127.0.0.1:0",
		DataDir:           dataDir,
		Strategy:          domain.StrategySpread,
		HeartbeatInterval: 150 * time.Millisecond,
		LeaseTTL:          2500 * time.Millisecond,
		ReconcileInterval: 100 * time.Millisecond,
		CompactThreshold:  64,
	})
	if err != nil {
		t.Fatalf("controlplane.New failed: %v", err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		srv.Stop()
		t.Fatalf("listen controlplane: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	h := &masterHandle{
		srv:    srv,
		addr:   lis.Addr().String(),
		cancel: cancel,
		done:   done,
	}
	go func() {
		defer close(done)
		if serveErr := srv.ServeListener(ctx, lis); serveErr != nil {
			t.Errorf("controlplane ServeListener error: %v", serveErr)
		}
	}()
	t.Cleanup(func() {
		h.stopOnce.Do(func() {
			h.cancel()
			h.srv.Stop()
			<-h.done
		})
	})
	return h
}

// TestControlPlaneAgentAsyncPullAndVolumePinningE2E 在无特权 Linux 环境通过真实 gRPC 控制面与双 Agent 验证：
// 1. 慢速 OCI 镜像拉取异步执行，不阻塞节点心跳续租，并先后发出 ImagePulling 与 ImagePulled 事件；
// 2. 不设 NodeSelector 的带卷容器在所属节点失联（NodeUnreachable）期间仅停泊 Pending，绝不迁移至健康备节点；
// 3. 原节点网络恢复后以递增 PlacementEpoch 重新调度回原节点并恢复 ActualRunning。
func TestControlPlaneAgentAsyncPullAndVolumePinningE2E(t *testing.T) {
	tmpDir := t.TempDir()
	master := startPhase5Master(t, filepath.Join(tmpDir, "master-data"))
	proxy1 := newTCPToggleProxy(t, master.addr)
	client := dialControlPlane(t, master.addr)

	drv1 := newAsyncPullTestDriver(27000)
	drv2 := newAsyncPullTestDriver(27100)

	// 赋予 node-1 更大容量（且容器不指定 NodeSelector），使 StrategySpread 确定性落点 node-1，
	// 从而严格证明断联期间阻止迁移到健康 node-2 的唯一约束是 PinnedNodeID。
	startAgent(t, agent.Config{
		NodeID:         "node-1",
		MasterAddr:     proxy1.Addr(),
		Capacity:       domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 2048, DiskMB: 1024},
		PortRangeStart: 27000,
		PortRangeEnd:   27099,
		Labels:         map[string]string{"zone": "a"},
	}, drv1)
	startAgent(t, agent.Config{
		NodeID:         "node-2",
		MasterAddr:     master.addr,
		Capacity:       domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 1024, DiskMB: 512},
		PortRangeStart: 27100,
		PortRangeEnd:   27199,
		Labels:         map[string]string{"zone": "b"},
	}, drv2)

	waitNodesReady(t, client, "node-1", "node-2")

	const ociImg = "127.0.0.1:5000/demo/stateful:v1"
	noNewPrivs := true
	createCtx, createCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer createCancel()
	created, err := client.CreateContainer(createCtx, &apiv1.CreateContainerReq{
		Name: "async-pin-app",
		Spec: domain.ContainerSpec{
			Image:     ociImg,
			Command:   []string{"/bin/app", "-mode=serve"},
			Resources: domain.ResourceSpec{CPUMillis: 500, MemoryMB: 256, DiskMB: 128},
			Ports:     []domain.PortMapping{{ContainerPort: 8080, HostPort: 0, Protocol: "tcp"}},
			Volumes: []domain.VolumeMount{
				{Type: domain.VolumeTypeVolume, Name: "state-vol", Target: "/data"},
			},
			Security: &domain.SecuritySpec{
				User:           "1000:1000",
				NoNewPrivs:     &noNewPrivs,
				CapDrop:        []string{"ALL"},
				SeccompProfile: domain.SeccompDefault,
				ReadOnlyRootfs: true,
			},
			RestartPolicy: domain.RestartOnFailure,
			MaxRestarts:   3,
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer failed: %v", err)
	}
	ctrID := created.Container.ID
	if created.Container.NodeID != "node-1" || created.Container.PinnedNodeID != "node-1" {
		t.Fatalf("expected initial placement and pin on node-1, got node=%q pinned=%q",
			created.Container.NodeID, created.Container.PinnedNodeID)
	}
	epoch1 := created.Container.PlacementEpoch

	select {
	case gotImg := <-drv1.pullStarted:
		if gotImg != ociImg {
			t.Fatalf("EnsureImage got %q, want %q", gotImg, ociImg)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for async EnsureImage to start on node-1")
	}

	// 确认慢拉取期间心跳仍正常上报，node-1 保持 Ready 且控制面已收到 ImagePulling 事件。
	waitEventReason(t, client, ctrID, "ImagePulling")
	waitNodesReady(t, client, "node-1", "node-2")

	drv1.ReleasePull()
	waitEventReason(t, client, ctrID, "ImagePulled")

	waitUntil(t, 15*time.Second, "container running after async image pull", func() (bool, string) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		resp, err := client.GetContainer(ctx, &apiv1.GetContainerReq{ID: ctrID})
		if err != nil {
			return false, err.Error()
		}
		cur := resp.Container
		if cur.ActualState != domain.ActualRunning || cur.NodeID != "node-1" || cur.PinnedNodeID != "node-1" {
			return false, fmt.Sprintf("node=%s pinned=%s actual=%s msg=%s", cur.NodeID, cur.PinnedNodeID, cur.ActualState, cur.StatusMessage)
		}
		return true, ""
	})

	// 切断 node-1 心跳连接触发租约过期（NodeUnreachable），验证带卷容器严格停泊 Pending 不迁移。
	proxy1.SetBlocked(true)
	waitUntil(t, 12*time.Second, "node-1 unreachable and pinned container pending", func() (bool, string) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		nodesResp, err := client.ListNodes(ctx, &apiv1.ListNodesReq{})
		if err != nil {
			return false, err.Error()
		}
		var n1State domain.NodeConnectivity
		for _, n := range nodesResp.Nodes {
			if n.ID == "node-1" {
				n1State = n.Connectivity
			}
		}
		if n1State != domain.NodeUnreachable {
			return false, fmt.Sprintf("node-1 connectivity=%q, want Unreachable", n1State)
		}
		ctrResp, err := client.GetContainer(ctx, &apiv1.GetContainerReq{ID: ctrID})
		if err != nil {
			return false, err.Error()
		}
		cur := ctrResp.Container
		if cur.ActualState != domain.ActualPending || cur.NodeID != "" || cur.PinnedNodeID != "node-1" {
			return false, fmt.Sprintf("node=%s pinned=%s actual=%s msg=%s", cur.NodeID, cur.PinnedNodeID, cur.ActualState, cur.StatusMessage)
		}
		if cur.StatusMessage != "pinned node node-1 unavailable" {
			return false, fmt.Sprintf("status_message=%q", cur.StatusMessage)
		}
		return true, ""
	})

	// 持续观察多轮对账周期，确保健康 node-2 绝不会接管固定在 node-1 上的带卷容器。
	for i := 0; i < 4; i++ {
		time.Sleep(120 * time.Millisecond)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		ctrResp, err := client.GetContainer(ctx, &apiv1.GetContainerReq{ID: ctrID})
		cancel()
		if err != nil {
			t.Fatalf("GetContainer during partition failed: %v", err)
		}
		if ctrResp.Container.ActualState != domain.ActualPending || ctrResp.Container.NodeID != "" || ctrResp.Container.PinnedNodeID != "node-1" {
			t.Fatalf("pinned container migrated while node-1 unreachable: %+v", ctrResp.Container)
		}
	}

	// 恢复 node-1 连接，验证控制面将其重新调度回 node-1 并递增 PlacementEpoch。
	proxy1.SetBlocked(false)
	waitNodesReady(t, client, "node-1", "node-2")
	waitUntil(t, 15*time.Second, "pinned container rescheduled to node-1 with higher epoch", func() (bool, string) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		ctrResp, err := client.GetContainer(ctx, &apiv1.GetContainerReq{ID: ctrID})
		if err != nil {
			return false, err.Error()
		}
		cur := ctrResp.Container
		if cur.NodeID != "node-1" || cur.PinnedNodeID != "node-1" || cur.PlacementEpoch <= epoch1 || cur.ActualState != domain.ActualRunning {
			return false, fmt.Sprintf("node=%s pinned=%s epoch=%d(want>%d) actual=%s msg=%s",
				cur.NodeID, cur.PinnedNodeID, cur.PlacementEpoch, epoch1, cur.ActualState, cur.StatusMessage)
		}
		return true, ""
	})
}

type e2eOCITarEntry struct {
	name  string
	isDir bool
	mode  int64
	body  []byte
}

type e2eProbeFileCheck struct {
	Path   string `json:"path"`
	Exists bool   `json:"exists"`
	Data   string `json:"data,omitempty"`
	Error  string `json:"error,omitempty"`
}

type e2eProbeWriteCheck struct {
	Path    string `json:"path"`
	OK      bool   `json:"ok"`
	Errno   string `json:"errno,omitempty"`
	IsEROFS bool   `json:"is_erofs,omitempty"`
	Error   string `json:"error,omitempty"`
}

type e2eProbeReport struct {
	PID          int                 `json:"pid"`
	UID          int                 `json:"uid"`
	GID          int                 `json:"gid"`
	EUID         int                 `json:"euid"`
	EGID         int                 `json:"egid"`
	ROWrite      *e2eProbeWriteCheck `json:"ro_write,omitempty"`
	TmpWriteOK   bool                `json:"tmp_write_ok"`
	TmpData      string              `json:"tmp_data,omitempty"`
	TmpError     string              `json:"tmp_error,omitempty"`
	ROVolWrite   *e2eProbeWriteCheck `json:"ro_vol_write,omitempty"`
	RWVolWrite   *e2eProbeWriteCheck `json:"rw_vol_write,omitempty"`
	RWVolRead    *e2eProbeFileCheck  `json:"rw_vol_read,omitempty"`
	Absent       []e2eProbeFileCheck `json:"absent,omitempty"`
	Present      []e2eProbeFileCheck `json:"present,omitempty"`
	UnshareErrno string              `json:"unshare_errno,omitempty"`
	UnshareEPERM bool                `json:"unshare_eperm"`
	UnshareError string              `json:"unshare_error,omitempty"`
	SeccompMode  int                 `json:"seccomp_mode"`
	SeccompError string              `json:"seccomp_error,omitempty"`
}

func buildStaticTestWorkload(t *testing.T) string {
	t.Helper()
	workloadBin := filepath.Join(t.TempDir(), "testworkload")
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	cmd := exec.Command("go", "build", "-o", workloadBin, "./cmd/testworkload")
	cmd.Dir = repoRoot
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build testworkload failed: %v\n%s", err, string(out))
	}
	return workloadBin
}

func buildOCIGzipLayer(t *testing.T, entries []e2eOCITarEntry) []byte {
	t.Helper()
	var buf bytes.Buffer
	gzw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gzw)
	for _, e := range entries {
		hdr := &tar.Header{Name: e.name, Mode: e.mode}
		if e.isDir {
			hdr.Typeflag = tar.TypeDir
		} else {
			hdr.Typeflag = tar.TypeReg
			hdr.Size = int64(len(e.body))
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("write tar header %s: %v", e.name, err)
		}
		if !e.isDir && len(e.body) > 0 {
			if _, err := tw.Write(e.body); err != nil {
				t.Fatalf("write tar body %s: %v", e.name, err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("close tar writer: %v", err)
	}
	if err := gzw.Close(); err != nil {
		t.Fatalf("close gzip writer: %v", err)
	}
	return buf.Bytes()
}

func digestBytes(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func startE2EOCIRegistry(t *testing.T, workloadBin, repo, tag, user string) (host, ref string) {
	t.Helper()
	binBytes, err := os.ReadFile(workloadBin)
	if err != nil {
		t.Fatalf("read workload binary: %v", err)
	}
	layer0 := buildOCIGzipLayer(t, []e2eOCITarEntry{
		{name: "bin/", isDir: true, mode: 0o755},
		{name: "bin/app", mode: 0o755, body: binBytes},
		{name: "etc/", isDir: true, mode: 0o755},
		{name: "etc/hosts", mode: 0o644, body: []byte("127.0.0.1 localhost\n")},
		{name: "etc/hostname", mode: 0o644, body: []byte("oci-e2e\n")},
		{name: "proc/", isDir: true, mode: 0o755},
		{name: "sys/", isDir: true, mode: 0o755},
		{name: "dev/", isDir: true, mode: 0o755},
		{name: "tmp/", isDir: true, mode: 0o1777},
		{name: "app/", isDir: true, mode: 0o755},
		{name: "app/keep.txt", mode: 0o644, body: []byte("from-base")},
		{name: "app/removed.txt", mode: 0o644, body: []byte("should-be-deleted")},
		{name: "app/opaque/", isDir: true, mode: 0o755},
		{name: "app/opaque/old.txt", mode: 0o644, body: []byte("old-opaque-file")},
		{name: "data/", isDir: true, mode: 0o755},
		{name: "ro-bind/", isDir: true, mode: 0o755},
	})
	layer1 := buildOCIGzipLayer(t, []e2eOCITarEntry{
		{name: "app/", isDir: true, mode: 0o755},
		{name: "app/.wh.removed.txt", mode: 0o644},
		{name: "app/opaque/", isDir: true, mode: 0o755},
		{name: "app/opaque/.wh..wh..opq", mode: 0o644},
		{name: "app/opaque/new.txt", mode: 0o644, body: []byte("new-opaque-file")},
		{name: "app/upper.txt", mode: 0o644, body: []byte("from-upper")},
	})

	cfgBytes, err := json.Marshal(map[string]any{
		"architecture": goruntime.GOARCH,
		"os":           "linux",
		"config": map[string]any{
			"Entrypoint": []string{"/bin/app"},
			"Env":        []string{"OCI_E2E=1"},
			"WorkingDir": "/app",
			"User":       user,
		},
	})
	if err != nil {
		t.Fatalf("marshal oci config: %v", err)
	}
	cfgDigest := digestBytes(cfgBytes)
	l0Digest := digestBytes(layer0)
	l1Digest := digestBytes(layer1)

	manifestBytes, err := json.Marshal(map[string]any{
		"schemaVersion": 2,
		"mediaType":     "application/vnd.oci.image.manifest.v1+json",
		"config": map[string]any{
			"mediaType": "application/vnd.oci.image.config.v1+json",
			"digest":    cfgDigest,
			"size":      len(cfgBytes),
		},
		"layers": []map[string]any{
			{"mediaType": "application/vnd.oci.image.layer.v1.tar+gzip", "digest": l0Digest, "size": len(layer0)},
			{"mediaType": "application/vnd.oci.image.layer.v1.tar+gzip", "digest": l1Digest, "size": len(layer1)},
		},
	})
	if err != nil {
		t.Fatalf("marshal oci manifest: %v", err)
	}
	manifestDigest := digestBytes(manifestBytes)

	blobs := map[string][]byte{
		cfgDigest: cfgBytes,
		l0Digest:  layer0,
		l1Digest:  layer1,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/v2/"+repo+"/manifests/"+tag, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
		w.Header().Set("Docker-Content-Digest", manifestDigest)
		_, _ = w.Write(manifestBytes)
	})
	mux.HandleFunc("/v2/"+repo+"/blobs/", func(w http.ResponseWriter, r *http.Request) {
		d := strings.TrimPrefix(r.URL.Path, "/v2/"+repo+"/blobs/")
		blob, ok := blobs[d]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Docker-Content-Digest", d)
		_, _ = w.Write(blob)
	})

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	host = srv.Listener.Addr().String()
	ref = fmt.Sprintf("%s/%s:%s", host, repo, tag)
	return host, ref
}

func waitEventReason(t *testing.T, client apiv1.ControlPlaneServiceClient, resourceID, reason string) {
	t.Helper()
	waitUntil(t, 15*time.Second, fmt.Sprintf("event %s for %s", reason, resourceID), func() (bool, string) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		resp, err := client.ListEvents(ctx, &apiv1.ListEventsReq{
			ResourceID: resourceID,
			Reason:     reason,
			Limit:      20,
		})
		if err != nil {
			return false, err.Error()
		}
		if len(resp.Events) == 0 {
			return false, "no matching event yet"
		}
		return true, ""
	})
}

func runProbeContainerAndVerify(t *testing.T, client apiv1.ControlPlaneServiceClient, name, imgRef, roSrcDir, writeData, wantPersist string) {
	t.Helper()
	noNewPrivs := true
	args := []string{
		"-mode=probe",
		"-probe-ro-path=/probe-ro-test",
		"-probe-tmp-path=/tmp/tmpfs-probe.txt",
		"-probe-check-absent=/app/removed.txt,/app/opaque/old.txt",
		"-probe-check-present=/app/keep.txt,/app/upper.txt,/app/opaque/new.txt,/ro-bind/hello.txt",
		"-probe-ro-vol=/ro-bind/write-deny.txt",
		"-probe-rw-vol=/data/persist.txt",
		"-probe-seccomp=true",
	}
	if writeData != "" {
		args = append(args, "-probe-write-data="+writeData)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	created, err := client.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: name,
		Spec: domain.ContainerSpec{
			Image:        imgRef,
			Args:         args,
			Resources:    domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 32},
			NodeSelector: map[string]string{"zone": "a"},
			Volumes: []domain.VolumeMount{
				{Type: domain.VolumeTypeVolume, Name: "e2e-data", Target: "/data"},
				{Type: domain.VolumeTypeBind, Source: roSrcDir, Target: "/ro-bind", ReadOnly: true},
			},
			Security: &domain.SecuritySpec{
				User:           "1000:1000",
				NoNewPrivs:     &noNewPrivs,
				CapDrop:        []string{"ALL"},
				SeccompProfile: domain.SeccompDefault,
				ReadOnlyRootfs: true,
			},
			RestartPolicy: domain.RestartNever,
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer(%s) failed: %v", name, err)
	}
	id := created.Container.ID
	defer func() {
		delCtx, delCancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, _ = client.DeleteContainer(delCtx, &apiv1.DeleteContainerReq{ID: id})
		delCancel()
		waitContainerNotFound(t, client, id)
	}()

	waitUntil(t, 15*time.Second, fmt.Sprintf("probe container %s exit 0", name), func() (bool, string) {
		gCtx, gCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer gCancel()
		resp, err := client.GetContainer(gCtx, &apiv1.GetContainerReq{ID: id})
		if err != nil {
			return false, err.Error()
		}
		cur := resp.Container
		if cur.ActualState == domain.ActualStopped && cur.ExitCode == 0 {
			return true, ""
		}
		if cur.ActualState == domain.ActualFailed {
			t.Fatalf("probe container %s entered Failed: %s", name, cur.StatusMessage)
		}
		return false, fmt.Sprintf("node=%s actual=%s exit=%d msg=%s", cur.NodeID, cur.ActualState, cur.ExitCode, cur.StatusMessage)
	})

	var rep e2eProbeReport
	waitUntil(t, 10*time.Second, fmt.Sprintf("probe JSON log for %s", name), func() (bool, string) {
		lCtx, lCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer lCancel()
		stream, err := client.StreamContainerLogs(lCtx, &apiv1.StreamLogsReq{
			ContainerID: id,
			Follow:      false,
			Tail:        20,
		})
		if err != nil {
			return false, err.Error()
		}
		var lines []string
		for {
			entry, recvErr := stream.Recv()
			if errors.Is(recvErr, io.EOF) {
				break
			}
			if recvErr != nil {
				return false, recvErr.Error()
			}
			lines = append(lines, entry.Line)
		}
		for _, line := range lines {
			var candidate e2eProbeReport
			if err := json.Unmarshal([]byte(line), &candidate); err == nil && candidate.PID > 0 {
				rep = candidate
				return true, ""
			}
		}
		return false, fmt.Sprintf("logs=%q", strings.Join(lines, "\n"))
	})

	if rep.PID != 1 || rep.UID != 1000 || rep.GID != 1000 || rep.EUID != 1000 || rep.EGID != 1000 {
		t.Fatalf("%s unexpected PID/UID/GID: %+v", name, rep)
	}
	if rep.ROWrite == nil || !rep.ROWrite.IsEROFS {
		t.Fatalf("%s expected EROFS on RO rootfs: %+v", name, rep.ROWrite)
	}
	if !rep.TmpWriteOK {
		t.Fatalf("%s expected writable /tmp tmpfs: data=%q err=%q", name, rep.TmpData, rep.TmpError)
	}
	if rep.ROVolWrite == nil || !rep.ROVolWrite.IsEROFS {
		t.Fatalf("%s expected EROFS on RO bind: %+v", name, rep.ROVolWrite)
	}
	if writeData != "" && (rep.RWVolWrite == nil || !rep.RWVolWrite.OK) {
		t.Fatalf("%s expected writable named volume: %+v", name, rep.RWVolWrite)
	}
	if rep.RWVolRead == nil || !rep.RWVolRead.Exists || rep.RWVolRead.Data != wantPersist {
		t.Fatalf("%s expected persisted data %q, got %+v", name, wantPersist, rep.RWVolRead)
	}
	wantAbsent := map[string]struct{}{
		"/app/removed.txt":    {},
		"/app/opaque/old.txt": {},
	}
	if len(rep.Absent) != len(wantAbsent) {
		t.Fatalf("%s absent count mismatch: got %d (%+v), want %d", name, len(rep.Absent), rep.Absent, len(wantAbsent))
	}
	seenAbsent := make(map[string]bool, len(wantAbsent))
	for _, a := range rep.Absent {
		if _, ok := wantAbsent[a.Path]; !ok {
			t.Fatalf("%s unexpected absent path %s: %+v", name, a.Path, a)
		}
		if seenAbsent[a.Path] {
			t.Fatalf("%s duplicate absent path %s: %+v", name, a.Path, rep.Absent)
		}
		if a.Exists || a.Error != "" {
			t.Fatalf("%s expected whiteout %s absent, got %+v", name, a.Path, a)
		}
		seenAbsent[a.Path] = true
	}
	for p := range wantAbsent {
		if !seenAbsent[p] {
			t.Fatalf("%s missing absent result for %s: %+v", name, p, rep.Absent)
		}
	}

	wantPresent := map[string]string{
		"/app/keep.txt":       "from-base",
		"/app/upper.txt":      "from-upper",
		"/app/opaque/new.txt": "new-opaque-file",
		"/ro-bind/hello.txt":  "ro-bind-content",
	}
	if len(rep.Present) != len(wantPresent) {
		t.Fatalf("%s present count mismatch: got %d (%+v), want %d", name, len(rep.Present), rep.Present, len(wantPresent))
	}
	seenPresent := make(map[string]bool, len(wantPresent))
	for _, p := range rep.Present {
		wantData, ok := wantPresent[p.Path]
		if !ok {
			t.Fatalf("%s unexpected present path %s: %+v", name, p.Path, p)
		}
		if seenPresent[p.Path] {
			t.Fatalf("%s duplicate present path %s: %+v", name, p.Path, rep.Present)
		}
		if !p.Exists || p.Data != wantData {
			t.Fatalf("%s present %s mismatch: got %+v want %q", name, p.Path, p, wantData)
		}
		seenPresent[p.Path] = true
	}
	for p := range wantPresent {
		if !seenPresent[p] {
			t.Fatalf("%s missing present result for %s: %+v", name, p, rep.Present)
		}
	}
	// 非 root + CapDrop ALL 本身会使 unshare 返回 EPERM，必须联合校验 SeccompMode == 2 确认 BPF 过滤器已生效。
	if rep.SeccompMode != 2 || rep.SeccompError != "" || !rep.UnshareEPERM {
		t.Fatalf("%s expected SeccompMode=2 and unshare EPERM, got mode=%d seccompErr=%q unshareEPERM=%v errno=%q err=%q",
			name, rep.SeccompMode, rep.SeccompError, rep.UnshareEPERM, rep.UnshareErrno, rep.UnshareError)
	}
}

// TestPrivilegedOCIOverlayVolumesSeccompClusterE2E 在特权 Linux 主机上端到端验证：
// ControlPlane + 双 Agent(LinuxDriver) 拉取双层 OCI 镜像（OverlayFS + whiteout/opaque）、
// 只读 Bind 卷 EROFS、可写命名卷跨 Stop/Start 及 Delete/Create 持久化、
// ReadOnlyRootfs + 默认 Seccomp EPERM + UID/GID 1000:1000，以及断连/重连场景下的节点固定与 PlacementEpoch 递增。
func TestPrivilegedOCIOverlayVolumesSeccompClusterE2E(t *testing.T) {
	if !linux.HasContainerPrivileges() {
		t.Skip("requires CAP_SYS_ADMIN and CAP_NET_ADMIN capabilities")
	}

	tmpDir := t.TempDir()
	workloadBin := buildStaticTestWorkload(t)
	regHost, imgRef := startE2EOCIRegistry(t, workloadBin, "demo/cluster-p5", "v1", "1000:1000")

	allowedDir := filepath.Join(tmpDir, "allowed")
	roSrcDir := filepath.Join(allowedDir, "ro-src")
	if err := os.MkdirAll(roSrcDir, 0o755); err != nil {
		t.Fatalf("mkdir roSrcDir: %v", err)
	}
	if err := os.Chmod(allowedDir, 0o755); err != nil {
		t.Fatalf("chmod allowedDir: %v", err)
	}
	if err := os.Chmod(roSrcDir, 0o755); err != nil {
		t.Fatalf("chmod roSrcDir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(roSrcDir, "hello.txt"), []byte("ro-bind-content"), 0o644); err != nil {
		t.Fatalf("write hello.txt: %v", err)
	}

	t.Cleanup(func() {
		cleanupBridge(p5Bridge1)
		cleanupBridge(p5Bridge2)
		cleanupCgroupPrefix(p5CgroupPrefix1)
		cleanupCgroupPrefix(p5CgroupPrefix2)
	})

	master := startPhase5Master(t, filepath.Join(tmpDir, "master-data"))
	proxy1 := newTCPToggleProxy(t, master.addr)
	client := dialControlPlane(t, master.addr)

	drv1 := newLinuxDriver(t, linux.Config{
		StateDir:              filepath.Join(tmpDir, "node-1-state"),
		BridgeName:            p5Bridge1,
		BridgeCIDR:            p5CIDR1,
		CgroupPrefix:          p5CgroupPrefix1,
		PortAllocator:         runtime.NewPortAllocator(p5PortStart1, p5PortEnd1, true),
		PidsMax:               128,
		StorageDriver:         linux.StorageDriverOverlay,
		VolumeAllowedPrefixes: []string{allowedDir},
		OCIInsecureRegistries: []string{regHost},
	})
	drv2 := newLinuxDriver(t, linux.Config{
		StateDir:              filepath.Join(tmpDir, "node-2-state"),
		BridgeName:            p5Bridge2,
		BridgeCIDR:            p5CIDR2,
		CgroupPrefix:          p5CgroupPrefix2,
		PortAllocator:         runtime.NewPortAllocator(p5PortStart2, p5PortEnd2, true),
		PidsMax:               128,
		StorageDriver:         linux.StorageDriverOverlay,
		VolumeAllowedPrefixes: []string{allowedDir},
		OCIInsecureRegistries: []string{regHost},
	})

	startAgent(t, agent.Config{
		NodeID:         "node-1",
		MasterAddr:     proxy1.Addr(),
		Capacity:       domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 2048, DiskMB: 1024},
		PortRangeStart: p5PortStart1,
		PortRangeEnd:   p5PortEnd1,
		Labels:         map[string]string{"zone": "a", "driver": "linux"},
	}, drv1)
	startAgent(t, agent.Config{
		NodeID:         "node-2",
		MasterAddr:     master.addr,
		Capacity:       domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 1024, DiskMB: 512},
		PortRangeStart: p5PortStart2,
		PortRangeEnd:   p5PortEnd2,
		Labels:         map[string]string{"zone": "b", "driver": "linux"},
	}, drv2)

	waitNodesReady(t, client, "node-1", "node-2")

	// 1. 创建常驻服务容器（无 NodeSelector，依靠更大容量落点 node-1，验证纯卷固定行为）。
	noNewPrivs := true
	createCtx, createCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer createCancel()
	created, err := client.CreateContainer(createCtx, &apiv1.CreateContainerReq{
		Name: "p5-svc",
		Spec: domain.ContainerSpec{
			Image:     imgRef,
			Args:      []string{"-mode=serve", "-addr=:8080"},
			Resources: domain.ResourceSpec{CPUMillis: 500, MemoryMB: 128, DiskMB: 32},
			Ports:     []domain.PortMapping{{ContainerPort: 8080, HostPort: 0, Protocol: "tcp"}},
			Volumes: []domain.VolumeMount{
				{Type: domain.VolumeTypeVolume, Name: "e2e-data", Target: "/data"},
				{Type: domain.VolumeTypeBind, Source: roSrcDir, Target: "/ro-bind", ReadOnly: true},
			},
			Security: &domain.SecuritySpec{
				User:           "1000:1000",
				NoNewPrivs:     &noNewPrivs,
				CapDrop:        []string{"ALL"},
				SeccompProfile: domain.SeccompDefault,
				ReadOnlyRootfs: true,
			},
			RestartPolicy: domain.RestartOnFailure,
			MaxRestarts:   3,
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer(p5-svc) failed: %v", err)
	}
	svcID := created.Container.ID
	waitEventReason(t, client, svcID, "ImagePulling")
	waitEventReason(t, client, svcID, "ImagePulled")

	var svc domain.ContainerRecord
	waitUntil(t, 20*time.Second, "p5-svc running on node-1", func() (bool, string) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		resp, err := client.GetContainer(ctx, &apiv1.GetContainerReq{ID: svcID})
		if err != nil {
			return false, err.Error()
		}
		cur := resp.Container
		if cur.ActualState != domain.ActualRunning || cur.NodeID != "node-1" || cur.PinnedNodeID != "node-1" || len(cur.AssignedPorts) != 1 {
			return false, fmt.Sprintf("node=%s pinned=%s actual=%s ports=%+v msg=%s",
				cur.NodeID, cur.PinnedNodeID, cur.ActualState, cur.AssignedPorts, cur.StatusMessage)
		}
		svc = cur
		return true, ""
	})
	epoch1 := svc.PlacementEpoch
	assertHTTPServeIsolated(t, svc.AssignedPorts[0].HostPort, svcID, p5IPPrefix1)

	// 2. 通过一次性探针容器以 PID 1 直接校验 whiteout、RO 根、/tmp、RO bind、Seccomp EPERM、UID 1000 并写入命名卷。
	runProbeContainerAndVerify(t, client, "p5-probe-write", imgRef, roSrcDir, "cluster-e2e-v1", "cluster-e2e-v1")

	// 3. Stop/Start 后确认命名卷数据保持且服务仍在 node-1 恢复 HTTP 访问。
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
	_, err = client.StopContainer(stopCtx, &apiv1.StopContainerReq{ID: svcID})
	stopCancel()
	if err != nil {
		t.Fatalf("StopContainer(%s) failed: %v", svcID, err)
	}
	waitUntil(t, 10*time.Second, "p5-svc stopped", func() (bool, string) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		resp, err := client.GetContainer(ctx, &apiv1.GetContainerReq{ID: svcID})
		if err != nil {
			return false, err.Error()
		}
		return resp.Container.ActualState == domain.ActualStopped, string(resp.Container.ActualState)
	})
	startCtx, startCancel := context.WithTimeout(context.Background(), 5*time.Second)
	_, err = client.StartContainer(startCtx, &apiv1.StartContainerReq{ID: svcID})
	startCancel()
	if err != nil {
		t.Fatalf("StartContainer(%s) failed: %v", svcID, err)
	}
	waitUntil(t, 15*time.Second, "p5-svc restarted on node-1", func() (bool, string) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		resp, err := client.GetContainer(ctx, &apiv1.GetContainerReq{ID: svcID})
		if err != nil {
			return false, err.Error()
		}
		cur := resp.Container
		if cur.ActualState != domain.ActualRunning || cur.NodeID != "node-1" || len(cur.AssignedPorts) != 1 {
			return false, fmt.Sprintf("node=%s actual=%s msg=%s", cur.NodeID, cur.ActualState, cur.StatusMessage)
		}
		svc = cur
		return true, ""
	})
	assertHTTPServeIsolated(t, svc.AssignedPorts[0].HostPort, svcID, p5IPPrefix1)
	runProbeContainerAndVerify(t, client, "p5-probe-after-stop", imgRef, roSrcDir, "", "cluster-e2e-v1")

	// 4. 模拟 node-1 失联与重连：确认断联期间不迁移，恢复后回到 node-1 且 PlacementEpoch 递增。
	proxy1.SetBlocked(true)
	waitUntil(t, 12*time.Second, "node-1 unreachable and p5-svc pinned pending", func() (bool, string) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		resp, err := client.GetContainer(ctx, &apiv1.GetContainerReq{ID: svcID})
		if err != nil {
			return false, err.Error()
		}
		cur := resp.Container
		if cur.ActualState != domain.ActualPending || cur.NodeID != "" || cur.PinnedNodeID != "node-1" {
			return false, fmt.Sprintf("node=%s pinned=%s actual=%s msg=%s", cur.NodeID, cur.PinnedNodeID, cur.ActualState, cur.StatusMessage)
		}
		return true, ""
	})

	proxy1.SetBlocked(false)
	waitNodesReady(t, client, "node-1", "node-2")
	waitUntil(t, 20*time.Second, "p5-svc rescheduled back to node-1 with higher epoch", func() (bool, string) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		resp, err := client.GetContainer(ctx, &apiv1.GetContainerReq{ID: svcID})
		if err != nil {
			return false, err.Error()
		}
		cur := resp.Container
		if cur.NodeID != "node-1" || cur.PinnedNodeID != "node-1" || cur.PlacementEpoch <= epoch1 || cur.ActualState != domain.ActualRunning || len(cur.AssignedPorts) != 1 {
			return false, fmt.Sprintf("node=%s pinned=%s epoch=%d(want>%d) actual=%s msg=%s",
				cur.NodeID, cur.PinnedNodeID, cur.PlacementEpoch, epoch1, cur.ActualState, cur.StatusMessage)
		}
		svc = cur
		return true, ""
	})
	assertHTTPServeIsolated(t, svc.AssignedPorts[0].HostPort, svcID, p5IPPrefix1)

	// 5. 删除服务容器并重建探针容器复用同名命名卷，确认数据跨越 Delete/Create 生命周期持久化。
	delCtx, delCancel := context.WithTimeout(context.Background(), 5*time.Second)
	_, err = client.DeleteContainer(delCtx, &apiv1.DeleteContainerReq{ID: svcID})
	delCancel()
	if err != nil {
		t.Fatalf("DeleteContainer(%s) failed: %v", svcID, err)
	}
	waitContainerNotFound(t, client, svcID)

	runProbeContainerAndVerify(t, client, "p5-probe-after-delete", imgRef, roSrcDir, "", "cluster-e2e-v1")
}
