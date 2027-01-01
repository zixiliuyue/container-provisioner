package proc

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/runtime"
)

const (
	defaultLogCapacity = 512
	maxLogLineBytes    = 1024 * 1024
	removeStopGrace    = 100 * time.Millisecond
	ioDrainTimeout     = 300 * time.Millisecond
)

// 编译期断言确保 ProcDriver 严格满足 RuntimeDriver 契约。
var _ runtime.RuntimeDriver = (*Driver)(nil)

type procContainer struct {
	status  runtime.RuntimeStatus
	workDir string
	pgid    int
	exited  bool
	done    chan struct{} // 进程被 Wait 回收、状态更新且端口释放完成后关闭
	logs    *logBuffer
}

// Driver 通过 os/exec 管理真实宿主机子进程（不依赖 unshare/mount/chroot），
// 适用于无特权容器环境下完整验证控制面、端口探测、日志追尾与进程组信号回收。
type Driver struct {
	mu         sync.Mutex
	baseDir    string
	alloc      *runtime.PortAllocator
	logCap     int
	containers map[string]*procContainer
}

// NewDriver 创建 ProcDriver 并确保基础目录存在；alloc 为空时默认启用 OS 端口探测。
func NewDriver(baseDir string, alloc *runtime.PortAllocator) (*Driver, error) {
	if strings.TrimSpace(baseDir) == "" {
		return nil, fmt.Errorf("baseDir must not be empty")
	}
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		return nil, fmt.Errorf("resolve baseDir: %w", err)
	}
	if err := os.MkdirAll(absBase, 0o755); err != nil {
		return nil, fmt.Errorf("create baseDir %s: %w", absBase, err)
	}
	if alloc == nil {
		alloc = runtime.NewPortAllocator(0, 0, true)
	}
	return &Driver{
		baseDir:    absBase,
		alloc:      alloc,
		logCap:     defaultLogCapacity,
		containers: make(map[string]*procContainer),
	}, nil
}

// Name 返回驱动名称 "proc"。
func (d *Driver) Name() string {
	return "proc"
}

// CreateAndStart 创建容器隔离工作目录、分配端口并拉起独立进程组子进程。
// 注意不使用 exec.CommandContext 绑定启动 ctx：ctx 仅约束启动过程，启动成功后容器必须持续运行。
func (d *Driver) CreateAndStart(ctx context.Context, spec runtime.ContainerSpec) (runtime.RuntimeStatus, error) {
	if err := validateContainerID(spec.ID); err != nil {
		return runtime.RuntimeStatus{}, err
	}
	exe, args, err := resolveCommand(spec)
	if err != nil {
		return runtime.RuntimeStatus{}, err
	}
	if err := ctx.Err(); err != nil {
		return runtime.RuntimeStatus{}, err
	}

	workDir := filepath.Join(d.baseDir, spec.ID)

	// 先占位防止并发 CreateAndStart 同名 ID 相互覆盖工作目录与端口映射。
	d.mu.Lock()
	if prev, exists := d.containers[spec.ID]; exists {
		if !prev.exited {
			d.mu.Unlock()
			return runtime.RuntimeStatus{}, fmt.Errorf("%w: %s", runtime.ErrContainerExists, spec.ID)
		}
		prev.logs.Close()
	}
	entry := &procContainer{
		status: runtime.RuntimeStatus{
			ID:        spec.ID,
			Epoch:     spec.Epoch,
			State:     runtime.StateCreating,
			IPAddress: "127.0.0.1",
			UpdatedAt: time.Now(),
		},
		workDir: workDir,
		done:    make(chan struct{}),
		logs:    newLogBuffer(d.logCap),
	}
	d.containers[spec.ID] = entry
	d.mu.Unlock()

	workDirCreated := false
	cleanupFailure := func() {
		if workDirCreated {
			_ = os.RemoveAll(workDir)
		}
		d.mu.Lock()
		entry.exited = true
		entry.status.State = runtime.StateFailed
		if d.containers[spec.ID] == entry {
			d.alloc.Release(spec.ID)
			delete(d.containers, spec.ID)
		}
		close(entry.done)
		d.mu.Unlock()
		entry.logs.Close()
	}

	ports, err := d.alloc.Allocate(spec.ID, spec.Ports)
	if err != nil {
		cleanupFailure()
		return runtime.RuntimeStatus{}, err
	}

	if err := os.MkdirAll(workDir, 0o755); err != nil {
		cleanupFailure()
		return runtime.RuntimeStatus{}, fmt.Errorf("create container workdir: %w", err)
	}
	workDirCreated = true

	// 使用独立 os.Pipe 接管 stdout/stderr，避免 cmd.Wait() 提前关闭读端导致尾部日志丢失。
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		cleanupFailure()
		return runtime.RuntimeStatus{}, fmt.Errorf("create stdout pipe: %w", err)
	}
	stderrR, stderrW, err := os.Pipe()
	if err != nil {
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		cleanupFailure()
		return runtime.RuntimeStatus{}, fmt.Errorf("create stderr pipe: %w", err)
	}
	closePipes := func() {
		_ = stdoutR.Close()
		_ = stdoutW.Close()
		_ = stderrR.Close()
		_ = stderrW.Close()
	}

	// 启动前再次检查 ctx，避免调用方已取消仍派生子进程。
	if err := ctx.Err(); err != nil {
		closePipes()
		cleanupFailure()
		return runtime.RuntimeStatus{}, err
	}

	cmd := exec.Command(exe, args...)
	cmd.Dir = workDir
	if spec.WorkDir != "" {
		cmd.Dir = spec.WorkDir
	}
	cmd.Env = mergeEnv(os.Environ(), spec.Env)
	cmd.Stdout = stdoutW
	cmd.Stderr = stderrW
	// Setpgid 使子进程成为新进程组组长（pgid == pid），便于 Stop 向 -pgid 发送信号一并清理孙进程。
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	if err := cmd.Start(); err != nil {
		closePipes()
		cleanupFailure()
		return runtime.RuntimeStatus{}, fmt.Errorf("start process %q: %w", exe, err)
	}
	// 父进程必须立即关闭写端，否则子进程退出后读端永远无法读到 EOF。
	_ = stdoutW.Close()
	_ = stderrW.Close()

	pid := cmd.Process.Pid
	d.mu.Lock()
	entry.pgid = pid
	entry.status.State = runtime.StateRunning
	entry.status.Pid = pid
	entry.status.AssignedPorts = clonePorts(ports)
	entry.status.Message = "running"
	entry.status.UpdatedAt = time.Now()
	st := cloneStatus(entry.status)
	d.mu.Unlock()

	var ioWG sync.WaitGroup
	ioWG.Add(2)
	go pumpStream(stdoutR, "stdout", entry.logs, &ioWG)
	go pumpStream(stderrR, "stderr", entry.logs, &ioWG)

	go d.reapProcess(spec.ID, entry, cmd, pid, stdoutR, stderrR, &ioWG)
	return st, nil
}

// reapProcess 负责回收子进程：
//  1. 先通过 Linux waitid(P_PID, pid, WEXITED|WNOWAIT) 等待主进程退出但保持其僵尸态，
//     确保向 -pgid 发送 SIGKILL 清理同组残留孙进程期间 pgid 不会被内核回收复用；
//  2. 再调用 cmd.Wait() 回收主进程、取得退出码，在 d.mu 内原子释放端口并关闭 entry.done；
//  3. 最后对 stdout/stderr 排空设短暂超时兜底，防止脱离进程组（setsid）的孙进程永久占住写端
//     导致 pumpStream、reapProcess 泄漏及 StreamLogs 挂死。
func (d *Driver) reapProcess(id string, entry *procContainer, cmd *exec.Cmd, pgid int, stdoutR, stderrR *os.File, ioWG *sync.WaitGroup) {
	if err := waitMainProcessWithoutReaping(pgid); err == nil {
		// 主进程仍为僵尸态，pgid 尚不会被复用，可安全向整组发 SIGKILL 清理后台孙进程。
		_ = signalProcessGroup(pgid, syscall.SIGKILL)
	}

	waitErr := cmd.Wait()
	exitCode := -1
	if cmd.ProcessState != nil {
		exitCode = cmd.ProcessState.ExitCode()
	}

	// 在 d.mu 内原子释放端口并更新状态（锁序恒为 d.mu -> alloc.mu），
	// 确保 Stop 返回前端口已释放且不会误释新启动的同名容器端口。
	d.mu.Lock()
	if d.containers[id] == entry {
		d.alloc.Release(id)
	}
	entry.exited = true
	entry.status.State = runtime.StateExited
	entry.status.Pid = 0
	entry.status.ExitCode = exitCode
	entry.status.UpdatedAt = time.Now()
	if waitErr != nil {
		entry.status.Message = waitErr.Error()
	} else {
		entry.status.Message = "exited"
	}
	close(entry.done)
	d.mu.Unlock()

	ioDone := make(chan struct{})
	go func() {
		ioWG.Wait()
		close(ioDone)
	}()

	timer := time.NewTimer(ioDrainTimeout)
	select {
	case <-ioDone:
		timer.Stop()
	case <-timer.C:
		// 极少数调用 setsid 脱离进程组的孙进程仍持有 pipe 写端时，
		// 主动关闭读端唤醒阻塞中的 scanner.Scan()，保证 pumpStream 与日志流必然收敛关闭。
		_ = stdoutR.Close()
		_ = stderrR.Close()
		<-ioDone
	}
	entry.logs.Close()
}

// Stop 向容器进程组（-pgid）先发送 SIGTERM，超时 gracePeriod 后升级 SIGKILL。
// 容器不存在或已退出时幂等返回 nil。
func (d *Driver) Stop(ctx context.Context, id string, gracePeriod time.Duration) error {
	d.mu.Lock()
	entry, exists := d.containers[id]
	if !exists || entry.exited {
		d.mu.Unlock()
		return nil
	}
	pgid := entry.pgid
	done := entry.done
	d.mu.Unlock()

	if pgid <= 0 {
		// 严禁对 pgid<=0 调用 syscall.Kill(-pgid)，否则可能误向当前进程组发信号。
		return fmt.Errorf("container %s is still starting", id)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	_ = signalProcessGroup(pgid, syscall.SIGTERM)

	if gracePeriod <= 0 {
		_ = signalProcessGroup(pgid, syscall.SIGKILL)
		return waitExit(ctx, done)
	}

	timer := time.NewTimer(gracePeriod)
	defer timer.Stop()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		// 宽限期满进程仍未退出，向整个进程组发送 SIGKILL 兜底防止忽略 SIGTERM 或遗留孙进程。
		_ = signalProcessGroup(pgid, syscall.SIGKILL)
		return waitExit(ctx, done)
	}
}

// Remove 若容器仍在运行则先强制停止，随后清理隔离工作目录、端口占用与内存记录。
func (d *Driver) Remove(ctx context.Context, id string) error {
	d.mu.Lock()
	entry, exists := d.containers[id]
	if !exists {
		d.mu.Unlock()
		return nil
	}
	running := !entry.exited
	d.mu.Unlock()

	if running {
		if err := d.Stop(ctx, id, removeStopGrace); err != nil {
			return err
		}
	}

	d.mu.Lock()
	if d.containers[id] == entry {
		d.alloc.Release(id)
		delete(d.containers, id)
	}
	d.mu.Unlock()

	entry.logs.Close()

	if err := os.RemoveAll(entry.workDir); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove workdir %s: %w", entry.workDir, err)
	}
	return nil
}

// Inspect 返回指定容器当前状态的深拷贝；不存在时返回 ErrContainerNotFound。
func (d *Driver) Inspect(_ context.Context, id string) (runtime.RuntimeStatus, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	entry, exists := d.containers[id]
	if !exists {
		return runtime.RuntimeStatus{}, fmt.Errorf("%w: %s", runtime.ErrContainerNotFound, id)
	}
	return cloneStatus(entry.status), nil
}

// List 返回所有容器状态快照（按 ID 字典序排列）。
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

// StreamLogs 回放历史环形日志；follow=true 时继续追尾实时输出直到进程输出关闭或 ctx 取消。
func (d *Driver) StreamLogs(ctx context.Context, id string, follow bool) (<-chan runtime.LogLine, error) {
	d.mu.Lock()
	entry, exists := d.containers[id]
	d.mu.Unlock()
	if !exists {
		return nil, fmt.Errorf("%w: %s", runtime.ErrContainerNotFound, id)
	}
	return entry.logs.Stream(ctx, follow), nil
}

// validateContainerID 防止空 ID 或路径穿越字符导致误删 baseDir 之外的目录。
func validateContainerID(id string) error {
	if id == "" || id == "." || id == ".." || strings.ContainsAny(id, `/\`) || filepath.Base(id) != id {
		return fmt.Errorf("invalid container id %q", id)
	}
	return nil
}

// resolveCommand 优先使用 Command；为空时回退到 Image 作为本地可执行文件路径。
func resolveCommand(spec runtime.ContainerSpec) (string, []string, error) {
	if len(spec.Command) > 0 {
		args := make([]string, 0, len(spec.Command)-1+len(spec.Args))
		args = append(args, spec.Command[1:]...)
		args = append(args, spec.Args...)
		return spec.Command[0], args, nil
	}
	if spec.Image != "" {
		args := make([]string, len(spec.Args))
		copy(args, spec.Args)
		return spec.Image, args, nil
	}
	return "", nil, fmt.Errorf("container %s requires Command or Image", spec.ID)
}

// mergeEnv 保留宿主基础环境（确保 PATH 等可用）并用 spec.Env 覆盖同名键。
func mergeEnv(base []string, overlay map[string]string) []string {
	if len(overlay) == 0 {
		return base
	}
	merged := make(map[string]string, len(base)+len(overlay))
	for _, kv := range base {
		if k, v, ok := strings.Cut(kv, "="); ok {
			merged[k] = v
		}
	}
	for k, v := range overlay {
		merged[k] = v
	}
	out := make([]string, 0, len(merged))
	for k, v := range merged {
		out = append(out, k+"="+v)
	}
	sort.Strings(out)
	return out
}

// waitMainProcessWithoutReaping 调用 Linux waitid(P_PID, pid, &siginfo, WEXITED|WNOWAIT, 0)：
// 等待主进程终止但暂不回收其僵尸项，防止向 -pgid 发送 SIGKILL 之前该 pgid 被系统回收复用。
func waitMainProcessWithoutReaping(pid int) error {
	if pid <= 0 {
		return nil
	}
	const (
		pPID    = 1
		wExited = 0x4
		wNoWait = 0x01000000
	)
	// siginfo_t 在 Linux 上固定为 128 字节；使用 [16]uint64 确保 8 字节对齐。
	var siginfo [16]uint64
	for {
		_, _, errno := syscall.Syscall6(
			syscall.SYS_WAITID,
			pPID,
			uintptr(pid),
			uintptr(unsafe.Pointer(&siginfo[0])),
			wExited|wNoWait,
			0,
			0,
		)
		if errno == syscall.EINTR {
			continue
		}
		if errno != 0 {
			return errno
		}
		return nil
	}
}

func signalProcessGroup(pgid int, sig syscall.Signal) error {
	err := syscall.Kill(-pgid, sig)
	if errors.Is(err, syscall.ESRCH) {
		return nil
	}
	return err
}

func waitExit(ctx context.Context, done <-chan struct{}) error {
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func pumpStream(r io.ReadCloser, stream string, buf *logBuffer, wg *sync.WaitGroup) {
	defer wg.Done()
	defer r.Close()

	scanner := bufio.NewScanner(r)
	// 放宽单行上限至 1MB，避免长日志行触发 ErrTooLong 而提前中断读取。
	scanner.Buffer(make([]byte, 0, 64*1024), maxLogLineBytes)
	for scanner.Scan() {
		buf.Append(runtime.LogLine{
			Timestamp: time.Now(),
			Stream:    stream,
			Line:      scanner.Text(),
		})
	}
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
// 采用单调序号 + 广播替换模式，确保读取管道永不被慢订阅者阻塞且回放无重复/漏行。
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
