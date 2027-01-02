package sim

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/runtime"
)

const defaultLogCapacity = 512

// 编译期断言确保 SimDriver 严格满足 RuntimeDriver 与 ProbeExecutor 契约。
var (
	_ runtime.RuntimeDriver = (*Driver)(nil)
	_ runtime.ProbeExecutor = (*Driver)(nil)
)

// SimConfig 定义内存模拟驱动的故障注入与端口池配置。
// FailStartImages 用于模拟镜像拉取/创建失败；InitialExitByImage 用于模拟启动即退出（如崩溃循环测试）；
// ExecHandler 允许单测自定义模拟 Exec 的输入输出与退出码。
type SimConfig struct {
	PortAllocator      *runtime.PortAllocator
	FailStartImages    map[string]error
	InitialExitByImage map[string]int
	StartDelay         time.Duration
	LogCapacity        int
	ExecHandler        func(ctx context.Context, id string, opts runtime.ExecOptions) (int, error)
}

type simContainer struct {
	spec    runtime.ContainerSpec
	status  runtime.RuntimeStatus
	logs    *logBuffer
	stopped bool // 标记在 StartDelay 期间是否已被 Stop 介入，避免并发 Stop 后被误置回 Running
}

// Driver 是纯内存、确定性的 RuntimeDriver 实现，供控制面单测、Agent 退避测试与混沌演练使用。
type Driver struct {
	mu             sync.Mutex
	alloc          *runtime.PortAllocator
	failImages     map[string]error
	initialExits   map[string]int
	startDelay     time.Duration
	logCap         int
	execHandler    func(ctx context.Context, id string, opts runtime.ExecOptions) (int, error)
	nextPID        atomic.Int64
	containers     map[string]*simContainer
	startCounts    map[string]int // 独立保留累计启动次数，Remove 后仍可供 Agent 退避测试断言
	statsOverrides map[string]domain.ContainerStats
	probeFailures  map[string]map[string]error
}

// NewDriver 构造 SimDriver；会拷贝配置中的故障映射，避免调用方后续修改引发数据竞争。
func NewDriver(cfg SimConfig) *Driver {
	alloc := cfg.PortAllocator
	if alloc == nil {
		// 模拟驱动默认不探测宿主机真实端口，以免无特权并发单测受本机端口环境干扰。
		alloc = runtime.NewPortAllocator(0, 0, false)
	}
	failCopy := make(map[string]error, len(cfg.FailStartImages))
	for k, v := range cfg.FailStartImages {
		failCopy[k] = v
	}
	exitCopy := make(map[string]int, len(cfg.InitialExitByImage))
	for k, v := range cfg.InitialExitByImage {
		exitCopy[k] = v
	}
	logCap := cfg.LogCapacity
	if logCap <= 0 {
		logCap = defaultLogCapacity
	}
	d := &Driver{
		alloc:          alloc,
		failImages:     failCopy,
		initialExits:   exitCopy,
		startDelay:     cfg.StartDelay,
		logCap:         logCap,
		execHandler:    cfg.ExecHandler,
		containers:     make(map[string]*simContainer),
		startCounts:    make(map[string]int),
		statsOverrides: make(map[string]domain.ContainerStats),
		probeFailures:  make(map[string]map[string]error),
	}
	d.nextPID.Store(10000)
	return d
}

// Name 返回驱动名称 "sim"。
func (d *Driver) Name() string {
	return "sim"
}

// CreateAndStart 分配端口、模拟可选启动延迟与故障注入，并在失败或 ctx 取消时回滚端口与占位记录。
func (d *Driver) CreateAndStart(ctx context.Context, spec runtime.ContainerSpec) (runtime.RuntimeStatus, error) {
	if spec.ID == "" {
		return runtime.RuntimeStatus{}, fmt.Errorf("container id must not be empty")
	}
	// SimDriver 仅在内存中模拟生命周期，无法落实卷挂载或 seccomp/降权约束；
	// 必须在占位与分配端口前 fail-closed 返回永久错误，杜绝静默忽略安全配置或泄漏资源。
	if len(spec.Volumes) > 0 || spec.Security != nil {
		return runtime.RuntimeStatus{}, domain.MarkPermanent(
			fmt.Errorf("sim driver does not support volumes or security specs (volumes=%d, security=%t)",
				len(spec.Volumes), spec.Security != nil),
		)
	}
	if err := ctx.Err(); err != nil {
		return runtime.RuntimeStatus{}, err
	}

	// 先在锁内占用 Creating 占位，防止同一 ID 的并发 CreateAndStart 穿透 StartDelay 相互覆盖。
	d.mu.Lock()
	if prev, exists := d.containers[spec.ID]; exists {
		if prev.status.State == runtime.StateCreating || prev.status.State == runtime.StateRunning {
			d.mu.Unlock()
			return runtime.RuntimeStatus{}, fmt.Errorf("%w: %s", runtime.ErrContainerExists, spec.ID)
		}
		// 覆盖已退出记录前关闭旧日志缓冲，避免旧实例的追尾订阅 goroutine 挂起。
		prev.logs.Close()
	}
	entry := &simContainer{
		spec: spec,
		status: runtime.RuntimeStatus{
			ID:        spec.ID,
			Epoch:     spec.Epoch,
			State:     runtime.StateCreating,
			IPAddress: "127.0.0.1",
			UpdatedAt: time.Now(),
		},
		logs: newLogBuffer(d.logCap),
	}
	d.containers[spec.ID] = entry
	d.mu.Unlock()

	cleanupPlaceholder := func() {
		d.mu.Lock()
		if d.containers[spec.ID] == entry {
			d.alloc.Release(spec.ID)
			delete(d.containers, spec.ID)
		}
		d.mu.Unlock()
		entry.logs.Close()
	}

	ports, err := d.alloc.Allocate(spec.ID, spec.Ports)
	if err != nil {
		cleanupPlaceholder()
		return runtime.RuntimeStatus{}, err
	}

	if d.startDelay > 0 {
		timer := time.NewTimer(d.startDelay)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			cleanupPlaceholder()
			return runtime.RuntimeStatus{}, ctx.Err()
		}
	} else if err := ctx.Err(); err != nil {
		cleanupPlaceholder()
		return runtime.RuntimeStatus{}, err
	}

	if failErr, shouldFail := d.failImages[spec.Image]; shouldFail && failErr != nil {
		cleanupPlaceholder()
		return runtime.RuntimeStatus{}, failErr
	}

	now := time.Now()
	exitCode, immediateExit := d.initialExits[spec.Image]

	d.mu.Lock()
	// 若 StartDelay 期间已被并发 Stop/Remove 或新实例替换，直接返回当前状态且不再拉起；
	// 在 d.mu 内原子释放端口（锁序恒为 d.mu -> alloc.mu），防止延迟释放误删新实例端口。
	if d.containers[spec.ID] != entry || entry.stopped {
		if d.containers[spec.ID] == entry {
			d.alloc.Release(spec.ID)
		}
		st := cloneStatus(entry.status)
		d.mu.Unlock()
		return st, nil
	}

	d.startCounts[spec.ID]++
	entry.status.AssignedPorts = clonePorts(ports)
	entry.status.UpdatedAt = now
	if immediateExit {
		entry.status.State = runtime.StateExited
		entry.status.Pid = 0
		entry.status.ExitCode = exitCode
		entry.status.Message = fmt.Sprintf("exited immediately with code %d", exitCode)
		// 立即退出的模拟容器不保留端口占用，原子释放后再解锁，确保紧随其后的重启可复用端口。
		d.alloc.Release(spec.ID)
		st := cloneStatus(entry.status)
		d.mu.Unlock()
		entry.logs.Close()
		return st, nil
	}

	entry.status.State = runtime.StateRunning
	entry.status.Pid = int(d.nextPID.Add(1))
	entry.status.ExitCode = 0
	entry.status.Message = "running"
	st := cloneStatus(entry.status)
	d.mu.Unlock()
	return st, nil
}

// Stop 幂等停止指定容器、释放端口并关闭日志追尾流；保留容器记录供后续 Inspect 查询退出态。
func (d *Driver) Stop(_ context.Context, id string, _ time.Duration) error {
	d.mu.Lock()
	entry, exists := d.containers[id]
	if !exists {
		d.mu.Unlock()
		return nil
	}
	if entry.status.State == runtime.StateExited || entry.status.State == runtime.StateFailed {
		d.mu.Unlock()
		return nil
	}
	entry.stopped = true
	entry.status.State = runtime.StateExited
	entry.status.Pid = 0
	entry.status.Message = "stopped"
	entry.status.UpdatedAt = time.Now()
	d.alloc.Release(id)
	d.mu.Unlock()

	entry.logs.Close()
	return nil
}

// Remove 幂等移除容器记录、释放端口并关闭日志流；不清除 startCounts 以支持重启计数断言。
func (d *Driver) Remove(_ context.Context, id string) error {
	d.mu.Lock()
	entry, exists := d.containers[id]
	if !exists {
		d.mu.Unlock()
		return nil
	}
	entry.stopped = true
	d.alloc.Release(id)
	delete(d.containers, id)
	d.mu.Unlock()

	entry.logs.Close()
	return nil
}

// Inspect 返回容器当前状态的深拷贝；不存在时返回 ErrContainerNotFound。
func (d *Driver) Inspect(_ context.Context, id string) (runtime.RuntimeStatus, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	entry, exists := d.containers[id]
	if !exists {
		return runtime.RuntimeStatus{}, fmt.Errorf("%w: %s", runtime.ErrContainerNotFound, id)
	}
	return cloneStatus(entry.status), nil
}

// List 返回所有容器状态快照（按 ID 排序以保证结果确定性）。
func (d *Driver) List(_ context.Context) ([]runtime.RuntimeStatus, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	out := make([]runtime.RuntimeStatus, 0, len(d.containers))
	for _, entry := range d.containers {
		out = append(out, cloneStatus(entry.status))
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out, nil
}

// StreamLogs 回放容器历史日志，并在 follow=true 时追尾 EmitLog 推送的实时日志直至退出或 ctx 取消。
func (d *Driver) StreamLogs(ctx context.Context, id string, follow bool) (<-chan runtime.LogLine, error) {
	d.mu.Lock()
	entry, exists := d.containers[id]
	d.mu.Unlock()
	if !exists {
		return nil, fmt.Errorf("%w: %s", runtime.ErrContainerNotFound, id)
	}
	return entry.logs.Stream(ctx, follow), nil
}

// SimulateExit 供测试主动注入运行期异常或正常退出，立即释放端口并通知日志追尾方关闭通道。
func (d *Driver) SimulateExit(id string, code int) error {
	d.mu.Lock()
	entry, exists := d.containers[id]
	if !exists {
		d.mu.Unlock()
		return fmt.Errorf("%w: %s", runtime.ErrContainerNotFound, id)
	}
	entry.stopped = true
	entry.status.State = runtime.StateExited
	entry.status.Pid = 0
	entry.status.ExitCode = code
	entry.status.Message = fmt.Sprintf("simulated exit with code %d", code)
	entry.status.UpdatedAt = time.Now()
	d.alloc.Release(id)
	d.mu.Unlock()

	entry.logs.Close()
	return nil
}

// EmitLog 向指定容器的日志缓冲区写入一行模拟日志并唤醒实时订阅者。
func (d *Driver) EmitLog(id, stream, line string) error {
	d.mu.Lock()
	entry, exists := d.containers[id]
	d.mu.Unlock()
	if !exists {
		return fmt.Errorf("%w: %s", runtime.ErrContainerNotFound, id)
	}
	entry.logs.Append(runtime.LogLine{
		Timestamp: time.Now(),
		Stream:    stream,
		Line:      line,
	})
	return nil
}

// StartCount 返回指定容器 ID 累计成功启动的次数（含 InitialExitByImage 触发的立即退出）。
func (d *Driver) StartCount(id string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.startCounts[id]
}

// SetStatsOverride 为指定容器注入确定性 Stats 快照，供单测或监控验证使用。
// 覆盖项跨 Remove/重启保留，由调用方按需显式更新。
func (d *Driver) SetStatsOverride(id string, st domain.ContainerStats) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.statsOverrides[id] = st
}

// SetProbeFailure 注入或清除指定容器的探针故障。
// kind 为空字符串时同时作用于 liveness 与 readiness；err 为 nil 时清除对应故障（kind 为空则清空全部）。
// 故障记录不随 Remove 自动清理，确保重启测试可在多轮拉起间保持注入语义直至测试显式清除。
func (d *Driver) SetProbeFailure(id, kind string, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	normKind := strings.ToLower(strings.TrimSpace(kind))
	if normKind == "" {
		if err == nil {
			delete(d.probeFailures, id)
			return
		}
		m := d.probeFailures[id]
		if m == nil {
			m = make(map[string]error, 2)
			d.probeFailures[id] = m
		}
		m["liveness"] = err
		m["readiness"] = err
		return
	}

	if err == nil {
		if m := d.probeFailures[id]; m != nil {
			delete(m, normKind)
			if len(m) == 0 {
				delete(d.probeFailures, id)
			}
		}
		return
	}
	m := d.probeFailures[id]
	if m == nil {
		m = make(map[string]error, 2)
		d.probeFailures[id] = m
	}
	m[normKind] = err
}

// Stats 返回注入覆盖值或按容器资源规格计算的确定性指标快照。
func (d *Driver) Stats(ctx context.Context, id string) (domain.ContainerStats, error) {
	if err := ctx.Err(); err != nil {
		return domain.ContainerStats{}, err
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	entry, exists := d.containers[id]
	if !exists {
		return domain.ContainerStats{}, fmt.Errorf("%w: %s", runtime.ErrContainerNotFound, id)
	}

	now := time.Now()
	if override, ok := d.statsOverrides[id]; ok {
		if override.ContainerID == "" {
			override.ContainerID = id
		}
		if override.Epoch == 0 {
			override.Epoch = entry.status.Epoch
		}
		if override.CollectedAt.IsZero() {
			override.CollectedAt = now
		}
		return override, nil
	}

	memLimit := entry.spec.Resources.MemoryMB * 1024 * 1024
	if memLimit < 0 {
		memLimit = 0
	}
	pidsLimit := entry.spec.PidsMax
	if pidsLimit < 0 {
		pidsLimit = 0
	}
	if entry.status.State != runtime.StateRunning {
		return domain.ContainerStats{
			ContainerID:      id,
			Epoch:            entry.status.Epoch,
			MemoryLimitBytes: memLimit,
			PidsLimit:        pidsLimit,
			CollectedAt:      now,
		}, nil
	}

	cpuPercent := 5.0
	if entry.spec.Resources.CPUMillis > 0 {
		cpuPercent = float64(entry.spec.Resources.CPUMillis) / 100.0
	}
	memBytes := memLimit / 4
	if memBytes <= 0 {
		memBytes = 16 * 1024 * 1024
	}
	return domain.ContainerStats{
		ContainerID:      id,
		Epoch:            entry.status.Epoch,
		CPUUsageNanos:    uint64(cpuPercent * 1e7),
		CPUPercent:       cpuPercent,
		MemoryBytes:      memBytes,
		MemoryLimitBytes: memLimit,
		PidsCurrent:      1,
		PidsLimit:        pidsLimit,
		CollectedAt:      now,
	}, nil
}

// Exec 校验容器存在性、运行态与非空命令后，委托 ExecHandler 执行（未设置回调时默认返回 0）。
// 调用 ExecHandler 前释放 d.mu，防止回调内部反向调用 Inspect/Stop 触发死锁。
func (d *Driver) Exec(ctx context.Context, id string, opts runtime.ExecOptions) (int, error) {
	if err := ctx.Err(); err != nil {
		return -1, err
	}

	d.mu.Lock()
	entry, exists := d.containers[id]
	if !exists {
		d.mu.Unlock()
		return -1, fmt.Errorf("%w: %s", runtime.ErrContainerNotFound, id)
	}
	running := entry.status.State == runtime.StateRunning
	handler := d.execHandler
	d.mu.Unlock()

	if !running {
		return -1, fmt.Errorf("%w: %s", runtime.ErrContainerNotRunning, id)
	}
	if len(opts.Command) == 0 || strings.TrimSpace(opts.Command[0]) == "" {
		return -1, fmt.Errorf("exec command must not be empty")
	}
	if handler != nil {
		return handler(ctx, id, opts)
	}
	return 0, ctx.Err()
}

// ExecuteProbe 实现 runtime.ProbeExecutor，在模拟驱动内直接返回注入的探针故障或健康结果。
func (d *Driver) ExecuteProbe(ctx context.Context, containerID, kind string, _ domain.ProbeSpec) (bool, error) {
	if err := ctx.Err(); err != nil {
		return true, err
	}

	d.mu.Lock()
	defer d.mu.Unlock()

	entry, exists := d.containers[containerID]
	if !exists {
		return true, fmt.Errorf("%w: %s", runtime.ErrContainerNotFound, containerID)
	}
	if entry.status.State != runtime.StateRunning {
		return true, fmt.Errorf("%w: %s", runtime.ErrContainerNotRunning, containerID)
	}
	normKind := strings.ToLower(strings.TrimSpace(kind))
	if failures := d.probeFailures[containerID]; failures != nil {
		if err := failures[normKind]; err != nil {
			return true, err
		}
	}
	return true, nil
}

func cloneStatus(st runtime.RuntimeStatus) runtime.RuntimeStatus {
	st.AssignedPorts = clonePorts(st.AssignedPorts)
	return st
}

func clonePorts(ports []domain.PortMapping) []domain.PortMapping {
	if len(ports) == 0 {
		return nil
	}
	cp := make([]domain.PortMapping, len(ports))
	copy(cp, ports)
	return cp
}

// logBuffer 是基于固定容量环形数组与广播 notify channel 的线程安全日志缓冲。
// 采用单调序号 + 广播替换模式，确保写入方永不被慢订阅者阻塞且回放无重复/漏行。
type logBuffer struct {
	mu      sync.Mutex
	lines   []runtime.LogLine
	cap     int
	start   int
	count   int
	baseSeq uint64
	nextSeq uint64
	closed  bool
	notify  chan struct{}
}

func newLogBuffer(capacity int) *logBuffer {
	if capacity <= 0 {
		capacity = defaultLogCapacity
	}
	return &logBuffer{
		lines:  make([]runtime.LogLine, capacity),
		cap:    capacity,
		notify: make(chan struct{}),
	}
}

func (b *logBuffer) Append(line runtime.LogLine) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	if b.count < b.cap {
		b.lines[(b.start+b.count)%b.cap] = line
		b.count++
	} else {
		// 缓冲区已满时覆写最旧一行并推进 baseSeq，慢消费者会自动跳至最新保留窗口。
		b.lines[b.start] = line
		b.start = (b.start + 1) % b.cap
		b.baseSeq++
	}
	b.nextSeq++
	close(b.notify)
	b.notify = make(chan struct{})
}

func (b *logBuffer) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.closed = true
	close(b.notify)
}

func (b *logBuffer) snapshotFrom(sinceSeq uint64) ([]runtime.LogLine, uint64, bool, <-chan struct{}) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if sinceSeq < b.baseSeq {
		sinceSeq = b.baseSeq
	}
	n := int(b.nextSeq - sinceSeq)
	var batch []runtime.LogLine
	if n > 0 {
		batch = make([]runtime.LogLine, n)
		offset := int(sinceSeq - b.baseSeq)
		for i := 0; i < n; i++ {
			batch[i] = b.lines[(b.start+offset+i)%b.cap]
		}
	}
	return batch, b.nextSeq, b.closed, b.notify
}

func (b *logBuffer) Stream(ctx context.Context, follow bool) <-chan runtime.LogLine {
	if !follow {
		batch, _, _, _ := b.snapshotFrom(0)
		out := make(chan runtime.LogLine, len(batch))
		for _, line := range batch {
			out <- line
		}
		close(out)
		return out
	}

	out := make(chan runtime.LogLine, 64)
	go func() {
		defer close(out)
		var seq uint64
		for {
			batch, nextSeq, closed, notify := b.snapshotFrom(seq)
			seq = nextSeq
			for _, line := range batch {
				select {
				case out <- line:
				case <-ctx.Done():
					return
				}
			}
			if closed {
				return
			}
			select {
			case <-notify:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out
}
