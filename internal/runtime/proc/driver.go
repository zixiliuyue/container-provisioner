package proc

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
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
	defaultExecPATH    = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
	procCLKTck         = 100
)

// 编译期断言确保 ProcDriver 严格满足 RuntimeDriver 契约。
var _ runtime.RuntimeDriver = (*Driver)(nil)

type procContainer struct {
	status        runtime.RuntimeStatus
	workDir       string   // 驱动创建的容器专属隔离目录，供 Remove 清理（不可被 spec.WorkDir 覆盖）
	execDir       string   // 实际运行与 Exec 的默认工作目录
	env           []string // 仅含安全基础变量与 spec.Env，供 Exec 复用且避免泄漏宿主敏感环境变量
	memLimitBytes int64
	pidsLimit     int64
	pgid          int
	exited        bool
	prevCPUNanos  uint64
	prevSampleAt  time.Time
	hasCPUSample  bool
	done          chan struct{} // 进程被 Wait 回收、状态更新且端口释放完成后关闭
	logs          *logBuffer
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
	// ProcDriver 仅直接拉起宿主机子进程，无法落实卷挂载隔离与 seccomp/capability 约束；
	// 必须在校验命令、占位、分配端口与创建目录之前 fail-closed 返回永久错误，防止安全降级。
	if len(spec.Volumes) > 0 || spec.Security != nil {
		return runtime.RuntimeStatus{}, domain.MarkPermanent(
			fmt.Errorf("proc driver does not support volumes or security specs (volumes=%d, security=%t)",
				len(spec.Volumes), spec.Security != nil),
		)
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
	execDir := workDir
	if spec.WorkDir != "" {
		execDir = spec.WorkDir
	}
	memLimitBytes := spec.Resources.MemoryMB * 1024 * 1024
	if memLimitBytes < 0 {
		memLimitBytes = 0
	}
	pidsLimit := spec.PidsMax
	if pidsLimit < 0 {
		pidsLimit = 0
	}

	entry := &procContainer{
		status: runtime.RuntimeStatus{
			ID:        spec.ID,
			Epoch:     spec.Epoch,
			State:     runtime.StateCreating,
			IPAddress: "127.0.0.1",
			UpdatedAt: time.Now(),
		},
		workDir:       workDir,
		execDir:       execDir,
		env:           execBaseEnv(spec.Env),
		memLimitBytes: memLimitBytes,
		pidsLimit:     pidsLimit,
		done:          make(chan struct{}),
		logs:          newLogBuffer(d.logCap),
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

// Stats 通过读取 /proc/<pid>/stat、/proc/<pid>/statm 与扫描 /proc/[0-9]*/stat 中同 pgid 进程数
// 采集容器资源指标。在锁外读取 /proc 避免阻塞生命周期操作；若容器已退出或采样途中退出，
// 安全返回零 CPUPercent 快照而非报错。
func (d *Driver) Stats(ctx context.Context, id string) (domain.ContainerStats, error) {
	if err := ctx.Err(); err != nil {
		return domain.ContainerStats{}, err
	}

	d.mu.Lock()
	entry, exists := d.containers[id]
	if !exists {
		d.mu.Unlock()
		return domain.ContainerStats{}, fmt.Errorf("%w: %s", runtime.ErrContainerNotFound, id)
	}
	pid := entry.status.Pid
	pgid := entry.pgid
	epoch := entry.status.Epoch
	running := !entry.exited && entry.status.State == runtime.StateRunning
	memLimit := entry.memLimitBytes
	pidsLimit := entry.pidsLimit
	d.mu.Unlock()

	now := time.Now()
	zeroStats := domain.ContainerStats{
		ContainerID:      id,
		Epoch:            epoch,
		MemoryLimitBytes: memLimit,
		PidsLimit:        pidsLimit,
		CollectedAt:      now,
	}
	if !running || pid <= 0 {
		return zeroStats, nil
	}

	statData, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
			return zeroStats, nil
		}
		return domain.ContainerStats{}, fmt.Errorf("read /proc/%d/stat: %w", pid, err)
	}
	utime, stime, _, err := parseProcStat(statData)
	if err != nil {
		return domain.ContainerStats{}, fmt.Errorf("parse /proc/%d/stat: %w", pid, err)
	}
	cpuNanos := (utime + stime) * (1_000_000_000 / procCLKTck)

	statmData, err := os.ReadFile(fmt.Sprintf("/proc/%d/statm", pid))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
			return zeroStats, nil
		}
		return domain.ContainerStats{}, fmt.Errorf("read /proc/%d/statm: %w", pid, err)
	}
	statmFields := strings.Fields(string(statmData))
	if len(statmFields) < 2 {
		return domain.ContainerStats{}, fmt.Errorf("invalid /proc/%d/statm format", pid)
	}
	rssPages, err := strconv.ParseInt(statmFields[1], 10, 64)
	if err != nil {
		return domain.ContainerStats{}, fmt.Errorf("parse rss pages for pid %d: %w", pid, err)
	}
	memBytes := rssPages * int64(os.Getpagesize())
	pidsCurrent, err := countPgroupProcesses(ctx, pgid)
	if err != nil {
		return domain.ContainerStats{}, err
	}

	var cpuPercent float64
	d.mu.Lock()
	if d.containers[id] != entry || entry.exited {
		d.mu.Unlock()
		return zeroStats, nil
	}
	// 首样本或时间未推进时将 CPUPercent 置 0，避免除以零或计数器回退产生异常尖峰。
	if entry.hasCPUSample {
		dt := now.Sub(entry.prevSampleAt)
		if dt > 0 && cpuNanos >= entry.prevCPUNanos {
			cpuPercent = float64(cpuNanos-entry.prevCPUNanos) / float64(dt.Nanoseconds()) * 100.0
		}
	}
	// 仅在首次采样或采样时间不早于现有基线时推进基线，防止并发 Stats 中较晚入锁的旧样本回退时间线。
	if !entry.hasCPUSample || !now.Before(entry.prevSampleAt) {
		entry.prevCPUNanos = cpuNanos
		entry.prevSampleAt = now
		entry.hasCPUSample = true
	}
	d.mu.Unlock()

	return domain.ContainerStats{
		ContainerID:      id,
		Epoch:            epoch,
		CPUUsageNanos:    cpuNanos,
		CPUPercent:       cpuPercent,
		MemoryBytes:      memBytes,
		MemoryLimitBytes: memLimit,
		PidsCurrent:      pidsCurrent,
		PidsLimit:        pidsLimit,
		CollectedAt:      now,
	}, nil
}

// Exec 在运行中容器的工作目录与隔离环境变量下执行子进程，支持非 TTY 管道与 Linux PTY 模式。
// ctx 取消时会向新进程组 -execPgid 发送 SIGKILL 并回收资源，防止孤儿进程与协程泄漏。
func (d *Driver) Exec(ctx context.Context, id string, opts runtime.ExecOptions) (int, error) {
	d.mu.Lock()
	entry, exists := d.containers[id]
	if !exists {
		d.mu.Unlock()
		return -1, fmt.Errorf("%w: %s", runtime.ErrContainerNotFound, id)
	}
	if entry.exited || entry.status.State != runtime.StateRunning {
		d.mu.Unlock()
		return -1, fmt.Errorf("%w: %s", runtime.ErrContainerNotRunning, id)
	}
	baseEnv := entry.env
	workDir := entry.execDir
	d.mu.Unlock()

	if len(opts.Command) == 0 || strings.TrimSpace(opts.Command[0]) == "" {
		return -1, fmt.Errorf("exec command must not be empty")
	}
	if err := ctx.Err(); err != nil {
		return -1, err
	}
	if opts.WorkDir != "" {
		workDir = opts.WorkDir
	}

	cmd := exec.Command(opts.Command[0], opts.Command[1:]...)
	cmd.Dir = workDir
	cmd.Env = mergeEnv(baseEnv, opts.Env)

	if opts.TTY {
		return runExecPTY(ctx, cmd, opts)
	}
	return runExecPipe(ctx, cmd, opts)
}

func runExecPipe(ctx context.Context, cmd *exec.Cmd, opts runtime.ExecOptions) (int, error) {
	// 单独创建 stdin 管道，避免调用方传入长期阻塞的 Reader 时导致 cmd.Wait() 挂起。
	var stdinR, stdinW *os.File
	if opts.Stdin != nil {
		var err error
		stdinR, stdinW, err = os.Pipe()
		if err != nil {
			return -1, fmt.Errorf("create exec stdin pipe: %w", err)
		}
		cmd.Stdin = stdinR
	}
	cmd.Stdout = opts.Stdout
	cmd.Stderr = opts.Stderr
	// WaitDelay 兜底脱离进程组的孙进程占用 stdout/stderr 写端导致 Wait 永久阻塞。
	cmd.WaitDelay = 200 * time.Millisecond
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	if err := cmd.Start(); err != nil {
		if stdinR != nil {
			_ = stdinR.Close()
		}
		if stdinW != nil {
			_ = stdinW.Close()
		}
		return -1, fmt.Errorf("start exec command: %w", err)
	}
	if stdinR != nil {
		// 父进程立即关闭读端，子进程退出后写入端立即收到 EPIPE 退出。
		// 按 ExecOptions.Stdin 契约，调用方须在 Exec 结束或 ctx 取消时关闭/打断阻塞 Reader，防止后台拷贝协程滞留。
		_ = stdinR.Close()
		go func() {
			defer stdinW.Close()
			_, _ = io.Copy(stdinW, opts.Stdin)
		}()
	}

	execPgid := cmd.Process.Pid
	stopCtx := make(chan struct{})
	cancelDone := make(chan struct{})
	go func() {
		defer close(cancelDone)
		select {
		case <-ctx.Done():
			_ = signalProcessGroup(execPgid, syscall.SIGKILL)
		case <-stopCtx:
		}
	}()

	if err := waitMainProcessWithoutReaping(execPgid); err == nil {
		// 趁主进程仍为僵尸态清理同进程组残余孙进程，避免 pgid 复用误杀。
		_ = signalProcessGroup(execPgid, syscall.SIGKILL)
	}
	waitErr := cmd.Wait()
	close(stopCtx)
	<-cancelDone

	return execResult(ctx, cmd, waitErr)
}

func runExecPTY(ctx context.Context, cmd *exec.Cmd, opts runtime.ExecOptions) (int, error) {
	master, slave, err := runtime.OpenPTY(opts.Rows, opts.Cols)
	if err != nil {
		return -1, err
	}

	var masterMu sync.Mutex
	masterClosed := false
	closeMaster := func() {
		masterMu.Lock()
		if !masterClosed {
			masterClosed = true
			_ = master.Close()
		}
		masterMu.Unlock()
	}

	cmd.Stdin = slave
	cmd.Stdout = slave
	cmd.Stderr = slave
	// Setsid + Setctty + Ctty:0 让子进程成为新会话组长并将 slave(fd 0) 设为控制终端，支持 Ctrl-C/SIGWINCH。
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Setsid:  true,
		Setctty: true,
		Ctty:    0,
	}

	if err := cmd.Start(); err != nil {
		_ = slave.Close()
		closeMaster()
		return -1, fmt.Errorf("start pty exec command: %w", err)
	}
	// 子进程已继承 slave，父进程必须立即关闭副本，否则主端读不到 EOF/EIO。
	_ = slave.Close()

	execPgid := cmd.Process.Pid
	stopCtx := make(chan struct{})

	cancelDone := make(chan struct{})
	go func() {
		defer close(cancelDone)
		select {
		case <-ctx.Done():
			// 取消时同时终止 exec 进程组并关闭 master，立即解除阻塞中的读写协程。
			_ = signalProcessGroup(execPgid, syscall.SIGKILL)
			closeMaster()
		case <-stopCtx:
		}
	}()

	var resizeWG sync.WaitGroup
	if opts.ResizeCh != nil {
		resizeWG.Add(1)
		go func() {
			defer resizeWG.Done()
			for {
				select {
				case sz, ok := <-opts.ResizeCh:
					if !ok {
						return
					}
					// 用 masterMu 串行化 SetPTYWinsize 与 closeMaster，防止关闭并发导致 ioctl 误操作被复用的 fd；
					// 通过 SyscallConn().Control 获取 fd，避免调用 master.Fd() 将非阻塞 /dev/ptmx 退回阻塞模式。
					masterMu.Lock()
					if !masterClosed && (sz.Rows > 0 || sz.Cols > 0) {
						if raw, err := master.SyscallConn(); err == nil {
							_ = raw.Control(func(fd uintptr) {
								_ = runtime.SetPTYWinsize(fd, sz.Rows, sz.Cols)
							})
						}
					}
					masterMu.Unlock()
				case <-stopCtx:
					return
				}
			}
		}()
	}

	outDone := make(chan struct{})
	go func() {
		defer close(outDone)
		copyPTYOutput(opts.Stdout, master)
	}()

	if opts.Stdin != nil {
		// 按 ExecOptions.Stdin 契约，调用方须在 Exec 结束或 ctx 取消时关闭/打断阻塞 Reader，防止后台拷贝协程滞留。
		go func() {
			_, _ = io.Copy(master, opts.Stdin)
		}()
	}

	if err := waitMainProcessWithoutReaping(execPgid); err == nil {
		_ = signalProcessGroup(execPgid, syscall.SIGKILL)
	}
	waitErr := cmd.Wait()

	// 先等待主端排空内核缓冲中的尾部输出直至 EOF/EIO；若 setsid 孙进程滞留 slave 导致超时再强关 master。
	drainTimer := time.NewTimer(ioDrainTimeout)
	select {
	case <-outDone:
		drainTimer.Stop()
	case <-drainTimer.C:
		closeMaster()
		<-outDone
	}

	closeMaster()
	close(stopCtx)
	<-cancelDone
	resizeWG.Wait()

	return execResult(ctx, cmd, waitErr)
}

func execResult(ctx context.Context, cmd *exec.Cmd, waitErr error) (int, error) {
	if err := ctx.Err(); err != nil {
		return -1, err
	}
	if waitErr == nil {
		if cmd.ProcessState != nil {
			return cmd.ProcessState.ExitCode(), nil
		}
		return 0, nil
	}
	var exitErr *exec.ExitError
	if errors.As(waitErr, &exitErr) {
		return exitErr.ExitCode(), nil
	}
	return -1, waitErr
}

// copyPTYOutput 持续排空 PTY master；Linux 在最后一个 slave 关闭时会返回 EIO 而非 io.EOF，需视为正常结束。
func copyPTYOutput(dst io.Writer, master *os.File) {
	buf := make([]byte, 32*1024)
	for {
		n, err := master.Read(buf)
		if n > 0 && dst != nil {
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, syscall.EIO) {
				return
			}
			return
		}
	}
}

// parseProcStat 解析 Linux /proc/<pid>/stat 中的 utime、stime 与 pgrp。
// 进程名 comm 可包含空格与右括号，必须从最后一个 ')' 之后切片再按空白分词。
func parseProcStat(data []byte) (utime uint64, stime uint64, pgrp int, err error) {
	idx := bytes.LastIndexByte(data, ')')
	if idx < 0 || idx+2 >= len(data) {
		return 0, 0, 0, fmt.Errorf("missing comm terminator")
	}
	fields := strings.Fields(string(data[idx+1:]))
	if len(fields) <= 12 {
		return 0, 0, 0, fmt.Errorf("too few stat fields: %d", len(fields))
	}
	pgrp, err = strconv.Atoi(fields[2])
	if err != nil {
		return 0, 0, 0, fmt.Errorf("parse pgrp: %w", err)
	}
	utime, err = strconv.ParseUint(fields[11], 10, 64)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("parse utime: %w", err)
	}
	stime, err = strconv.ParseUint(fields[12], 10, 64)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("parse stime: %w", err)
	}
	return utime, stime, pgrp, nil
}

// countPgroupProcesses 扫描 /proc/[0-9]*/stat 统计属于目标进程组 pgid 的存活进程数；
// 扫描期间其他进程可能随时退出，因此忽略单个 stat 文件的读取与解析错误，
// 同时周期性检查 ctx 取消，避免高负载下全量扫描 /proc 超出上层 Stats 采样预算。
func countPgroupProcesses(ctx context.Context, pgid int) (int64, error) {
	if pgid <= 0 {
		return 0, nil
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return 0, nil
	}
	var count int64
	for i, ent := range entries {
		if i&0xF == 0 {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
		}
		name := ent.Name()
		if !isAllDigits(name) {
			continue
		}
		data, err := os.ReadFile("/proc/" + name + "/stat")
		if err != nil {
			continue
		}
		_, _, pgrp, err := parseProcStat(data)
		if err == nil && pgrp == pgid {
			count++
		}
	}
	return count, nil
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// execBaseEnv 构建 Exec 的隔离基础环境，仅保留必要安全默认值（PATH/HOME/TERM）并叠加 spec.Env，
// 防止宿主控制进程上的敏感环境变量（如凭据/Token）意外泄漏到 Exec 会话中。
func execBaseEnv(specEnv map[string]string) []string {
	pathVal := os.Getenv("PATH")
	if pathVal == "" {
		pathVal = defaultExecPATH
	}
	base := []string{"PATH=" + pathVal}
	if home := os.Getenv("HOME"); home != "" {
		base = append(base, "HOME="+home)
	}
	if term := os.Getenv("TERM"); term != "" {
		base = append(base, "TERM="+term)
	}
	return mergeEnv(base, specEnv)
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
