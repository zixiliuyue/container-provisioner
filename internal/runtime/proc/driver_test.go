package proc

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/runtime"
)

// TestProcDriverRealSubprocessAndLogStream 验证 ProcDriver 管理真实子进程、日志追尾、
// context 取消不阻塞、SIGKILL 兜底停止忽略 SIGTERM 的进程以及端口与目录清理语义。
func TestProcDriverRealSubprocessAndLogStream(t *testing.T) {
	baseDir := t.TempDir()
	alloc := runtime.NewPortAllocator(23000, 23020, true)
	drv, err := NewDriver(baseDir, alloc)
	if err != nil {
		t.Fatalf("创建 ProcDriver 失败: %v", err)
	}
	if drv.Name() != "proc" {
		t.Fatalf("期望驱动名为 proc，实际 %q", drv.Name())
	}

	ctx := context.Background()

	// 1. 启动真实短期进程：打印两行日志并带动态端口与环境变量。
	st, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:      "echo-1",
		Epoch:   1,
		Command: []string{"/bin/sh", "-c", "echo hello-1; sleep 0.2; echo hello-2; echo err-line >&2"},
		Env:     map[string]string{"TEST_MARKER": "ok"},
		Ports:   []domain.PortMapping{{ContainerPort: 8080, HostPort: 0}},
	})
	if err != nil {
		t.Fatalf("启动 echo-1 失败: %v", err)
	}
	if st.State != runtime.StateRunning || st.Pid <= 0 || len(st.AssignedPorts) != 1 {
		t.Fatalf("启动状态异常: %+v", st)
	}
	workDir := filepath.Join(baseDir, "echo-1")
	if _, err := os.Stat(workDir); err != nil {
		t.Fatalf("期望容器隔离目录 %s 存在: %v", workDir, err)
	}

	// Inspect 确认运行态与 PID。
	inspected, err := drv.Inspect(ctx, "echo-1")
	if err != nil {
		t.Fatalf("Inspect echo-1 失败: %v", err)
	}
	if inspected.State != runtime.StateRunning || inspected.Pid != st.Pid {
		t.Fatalf("Inspect 状态不匹配: got=%+v wantPid=%d", inspected, st.Pid)
	}

	// StreamLogs(follow=true) 收到 stdout 两行与 stderr 一行，并在进程退出后自动关闭 channel。
	logCtx, logCancel := context.WithTimeout(ctx, 5*time.Second)
	defer logCancel()
	ch, err := drv.StreamLogs(logCtx, "echo-1", true)
	if err != nil {
		t.Fatalf("StreamLogs 失败: %v", err)
	}
	var gotStdout, gotStderr []string
	for line := range ch {
		switch line.Stream {
		case "stdout":
			gotStdout = append(gotStdout, line.Line)
		case "stderr":
			gotStderr = append(gotStderr, line.Line)
		}
	}
	if len(gotStdout) != 2 || gotStdout[0] != "hello-1" || gotStdout[1] != "hello-2" {
		t.Fatalf("stdout 日志不符合预期: %+v", gotStdout)
	}
	if len(gotStderr) != 1 || gotStderr[0] != "err-line" {
		t.Fatalf("stderr 日志不符合预期: %+v", gotStderr)
	}

	// StreamLogs 结束后，Inspect 应已看到 Exited 和 ExitCode=0。
	exited, err := drv.Inspect(ctx, "echo-1")
	if err != nil {
		t.Fatalf("退出后 Inspect 失败: %v", err)
	}
	if exited.State != runtime.StateExited || exited.ExitCode != 0 || exited.Pid != 0 {
		t.Fatalf("期望退出码 0 的 Exited 状态，实际 %+v", exited)
	}

	// follow=false 仅回放历史并立即关闭。
	histCh, err := drv.StreamLogs(ctx, "echo-1", false)
	if err != nil {
		t.Fatalf("历史 StreamLogs 失败: %v", err)
	}
	histCount := 0
	for range histCh {
		histCount++
	}
	if histCount != 3 {
		t.Fatalf("期望历史日志共 3 行，实际 %d", histCount)
	}

	// 2. 启动长期进程 sleep 30，验证客户端取消 StreamLogs context 时不阻塞不泄露。
	longSt, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:      "long-1",
		Epoch:   1,
		Command: []string{"/bin/sh", "-c", "sleep 30"},
	})
	if err != nil {
		t.Fatalf("启动 long-1 失败: %v", err)
	}
	if _, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:      "long-1",
		Command: []string{"/bin/sh", "-c", "sleep 30"},
	}); !errors.Is(err, runtime.ErrContainerExists) {
		t.Fatalf("重复创建活跃进程应返回 ErrContainerExists，实际 %v", err)
	}
	cancelCtx, cancel := context.WithCancel(ctx)
	longLogCh, err := drv.StreamLogs(cancelCtx, "long-1", true)
	if err != nil {
		t.Fatalf("StreamLogs long-1 失败: %v", err)
	}
	cancel()
	select {
	case _, ok := <-longLogCh:
		if ok {
			t.Fatalf("取消 context 后期望日志 channel 关闭")
		}
	case <-time.After(1 * time.Second):
		t.Fatalf("取消 context 后 StreamLogs channel 未及时关闭")
	}
	if err := drv.Stop(ctx, "long-1", 200*time.Millisecond); err != nil {
		t.Fatalf("停止 long-1 失败: %v", err)
	}
	if err := drv.Stop(ctx, "long-1", 200*time.Millisecond); err != nil {
		t.Fatalf("重复停止 long-1 应幂等返回 nil，实际 %v", err)
	}
	if pidAlive(longSt.Pid) {
		t.Fatalf("long-1 进程 %d 在 Stop 后仍然存活", longSt.Pid)
	}

	// 3. 忽略 SIGTERM 的进程（含子进程）必须在 gracePeriod 后被进程组 SIGKILL 兜底终止并释放端口。
	stubbornSt, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:      "stubborn-1",
		Epoch:   1,
		Command: []string{"/bin/sh", "-c", "trap '' TERM; sleep 30"},
		Ports:   []domain.PortMapping{{ContainerPort: 9000, HostPort: 23015}},
	})
	if err != nil {
		t.Fatalf("启动 stubborn-1 失败: %v", err)
	}
	startStop := time.Now()
	if err := drv.Stop(ctx, "stubborn-1", 100*time.Millisecond); err != nil {
		t.Fatalf("Stop stubborn-1 失败: %v", err)
	}
	if elapsed := time.Since(startStop); elapsed > 2*time.Second {
		t.Fatalf("SIGKILL 兜底耗时过长: %v", elapsed)
	}
	if pidAlive(stubbornSt.Pid) {
		t.Fatalf("stubborn-1 进程 %d 在 SIGKILL 兜底后仍存活", stubbornSt.Pid)
	}
	// Stop 返回后端口 23015 应立即释放。
	if _, err := alloc.Allocate("reuse-check", []domain.PortMapping{{ContainerPort: 9000, HostPort: 23015}}); err != nil {
		t.Fatalf("Stop 后端口 23015 应已释放，实际 %v", err)
	}
	alloc.Release("reuse-check")

	// 4. Remove 删除工作目录并保持幂等。
	if err := drv.Remove(ctx, "echo-1"); err != nil {
		t.Fatalf("Remove echo-1 失败: %v", err)
	}
	if _, err := os.Stat(workDir); !os.IsNotExist(err) {
		t.Fatalf("Remove 后隔离目录 %s 应被删除，实际 err=%v", workDir, err)
	}
	if err := drv.Remove(ctx, "echo-1"); err != nil {
		t.Fatalf("重复 Remove 应幂等返回 nil，实际 %v", err)
	}
}

// TestProcDriverValidationEnvAndCleanup 验证参数校验、防路径穿越、启动失败清理、
// 创建 context 取消不影响已启动进程，以及环境变量透传和 Image 回退。
func TestProcDriverValidationEnvAndCleanup(t *testing.T) {
	baseDir := t.TempDir()
	alloc := runtime.NewPortAllocator(23100, 23110, false)
	drv, err := NewDriver(baseDir, alloc)
	if err != nil {
		t.Fatalf("创建 ProcDriver 失败: %v", err)
	}
	ctx := context.Background()

	// 非法 ID 防路径穿越与空命令校验。
	for _, badID := range []string{"", ".", "..", "../evil", "a/b"} {
		if _, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{ID: badID, Command: []string{"/bin/true"}}); err == nil {
			t.Fatalf("非法容器 ID %q 应被拒绝", badID)
		}
	}
	if _, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{ID: "no-cmd"}); err == nil {
		t.Fatalf("空 Command 且空 Image 应被拒绝")
	}

	// 启动不存在的可执行文件时，必须清理工作目录和端口占用。
	if _, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:      "bad-bin",
		Command: []string{"/nonexistent/binary/xyz"},
		Ports:   []domain.PortMapping{{ContainerPort: 80, HostPort: 23105}},
	}); err == nil {
		t.Fatalf("启动不存在的二进制应报错")
	}
	if _, err := os.Stat(filepath.Join(baseDir, "bad-bin")); !os.IsNotExist(err) {
		t.Fatalf("启动失败后应清理工作目录，实际 err=%v", err)
	}
	if _, err := alloc.Allocate("port-free-check", []domain.PortMapping{{ContainerPort: 80, HostPort: 23105}}); err != nil {
		t.Fatalf("启动失败后端口 23105 应已释放，实际 %v", err)
	}
	alloc.Release("port-free-check")

	// 已取消的 ctx 调用 CreateAndStart 不应创建目录或占用端口。
	cancelledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := drv.CreateAndStart(cancelledCtx, runtime.ContainerSpec{
		ID:      "pre-cancelled",
		Command: []string{"/bin/sh", "-c", "echo nope"},
		Ports:   []domain.PortMapping{{ContainerPort: 80, HostPort: 23106}},
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("期望返回 context.Canceled，实际 %v", err)
	}
	if _, err := alloc.Allocate("port-free-check2", []domain.PortMapping{{ContainerPort: 80, HostPort: 23106}}); err != nil {
		t.Fatalf("取消启动后端口 23106 应已释放，实际 %v", err)
	}
	alloc.Release("port-free-check2")

	// 通过 Image 回退执行命令，并透传 Env；同时验证 CreateAndStart 返回后取消原 ctx 不杀掉运行中容器。
	startCtx, startCancel := context.WithCancel(ctx)
	st, err := drv.CreateAndStart(startCtx, runtime.ContainerSpec{
		ID:    "img-env",
		Image: "/bin/sh",
		Args:  []string{"-c", "echo VAL=$CUSTOM_VAL; sleep 5"},
		Env:   map[string]string{"CUSTOM_VAL": "rail-ok"},
	})
	if err != nil {
		startCancel()
		t.Fatalf("Image 回退启动失败: %v", err)
	}
	startCancel()
	time.Sleep(150 * time.Millisecond)
	if !pidAlive(st.Pid) {
		t.Fatalf("CreateAndStart 的 ctx 取消后不应终止已启动进程 %d", st.Pid)
	}
	histCh, err := drv.StreamLogs(ctx, "img-env", false)
	if err != nil {
		t.Fatalf("读取 img-env 日志失败: %v", err)
	}
	var out strings.Builder
	for line := range histCh {
		out.WriteString(line.Line)
	}
	if !strings.Contains(out.String(), "VAL=rail-ok") {
		t.Fatalf("环境变量未正确透传，实际日志: %q", out.String())
	}
	// Remove 运行中容器应自动先终止进程再清理目录。
	if err := drv.Remove(ctx, "img-env"); err != nil {
		t.Fatalf("Remove 运行中容器失败: %v", err)
	}
	if pidAlive(st.Pid) {
		t.Fatalf("Remove 后进程 %d 不应继续存活", st.Pid)
	}
}

// pidAlive 通过信号 0 探测进程是否仍存在。
func pidAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

// TestProcDriverReapsGrandchildOnMainExit 验证主进程自行退出但留下同进程组后台孙进程
// （且继承 stdout/stderr 写端）时，reapProcess 会借助 waitid(WNOWAIT) + SIGKILL(-pgid)
// 及时清理孙进程并关闭日志流，不留下孤儿进程也不阻塞 StreamLogs。
func TestProcDriverReapsGrandchildOnMainExit(t *testing.T) {
	baseDir := t.TempDir()
	drv, err := NewDriver(baseDir, runtime.NewPortAllocator(23200, 23210, false))
	if err != nil {
		t.Fatalf("创建 ProcDriver 失败: %v", err)
	}
	ctx := context.Background()

	st, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:      "orphan-child",
		Epoch:   1,
		Command: []string{"/bin/sh", "-c", "sleep 30 & echo child=$!; exit 0"},
	})
	if err != nil {
		t.Fatalf("启动 orphan-child 失败: %v", err)
	}
	if st.Pid <= 0 {
		t.Fatalf("期望有效主进程 PID，实际 %d", st.Pid)
	}

	logCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	ch, err := drv.StreamLogs(logCtx, "orphan-child", true)
	if err != nil {
		t.Fatalf("StreamLogs 失败: %v", err)
	}

	var childPID int
	var output []string
	streamClosed := false
	for {
		select {
		case line, ok := <-ch:
			if !ok {
				streamClosed = true
				goto done
			}
			output = append(output, line.Line)
			if strings.HasPrefix(line.Line, "child=") {
				if parsed, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(line.Line, "child="))); err == nil {
					childPID = parsed
					t.Cleanup(func() {
						_ = syscall.Kill(childPID, syscall.SIGKILL)
					})
				}
			}
		case <-logCtx.Done():
			t.Fatalf("主进程退出后 StreamLogs 未在 2s 内关闭，已收输出=%v, childPID=%d", output, childPID)
		}
	}
done:
	if !streamClosed {
		t.Fatalf("期望日志 channel 已关闭")
	}
	if childPID <= 0 {
		t.Fatalf("未解析到后台孙进程 PID，日志输出=%v", output)
	}
	// 给予内核极短时间完成 SIGKILL 回收，确保孙进程不再存活。
	t.Cleanup(func() {
		_ = syscall.Kill(childPID, syscall.SIGKILL)
	})
	deadline := time.Now().Add(500 * time.Millisecond)
	for pidAlive(childPID) && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if pidAlive(childPID) {
		t.Fatalf("主进程退出后同组后台孙进程 %d 仍存活（孤儿泄漏）", childPID)
	}
	inspected, err := drv.Inspect(ctx, "orphan-child")
	if err != nil {
		t.Fatalf("Inspect 失败: %v", err)
	}
	if inspected.State != runtime.StateExited || inspected.ExitCode != 0 {
		t.Fatalf("期望退出码 0 的 Exited 状态，实际 %+v", inspected)
	}
}

// TestProcDriverDetachedGrandchildDrainTimeout 验证极少数调用 setsid 脱离进程组并仍占用
// pipe 写端的孙进程不会令 StreamLogs 与 reapProcess 永久挂死，超过排空宽限期后会主动关闭读端收敛。
func TestProcDriverDetachedGrandchildDrainTimeout(t *testing.T) {
	baseDir := t.TempDir()
	drv, err := NewDriver(baseDir, runtime.NewPortAllocator(23220, 23230, false))
	if err != nil {
		t.Fatalf("创建 ProcDriver 失败: %v", err)
	}
	ctx := context.Background()

	_, err = drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:    "setsid-child",
		Epoch: 1,
		// 在新会话的 sh 内打印 child=$$，确保主进程 exit 0 前 setsid 已完成且脱离原进程组，
		// 从而稳定命中 ioDrainTimeout（而非在 setsid 生效前被 -pgid SIGKILL 误杀）。
		Command: []string{"/bin/sh", "-c", "setsid /bin/sh -c 'echo child=$$; sleep 5' & sleep 0.1; exit 0"},
	})
	if err != nil {
		t.Fatalf("启动 setsid-child 失败: %v", err)
	}

	logCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	ch, err := drv.StreamLogs(logCtx, "setsid-child", true)
	if err != nil {
		t.Fatalf("StreamLogs 失败: %v", err)
	}

	start := time.Now()
	var childPID int
	for {
		select {
		case line, ok := <-ch:
			if !ok {
				goto finished
			}
			if strings.HasPrefix(line.Line, "child=") {
				if parsed, err := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(line.Line, "child="))); err == nil {
					childPID = parsed
					t.Cleanup(func() {
						_ = syscall.Kill(-childPID, syscall.SIGKILL)
						_ = syscall.Kill(childPID, syscall.SIGKILL)
					})
				}
			}
		case <-logCtx.Done():
			t.Fatalf("脱离进程组的孙进程占用写端时 StreamLogs 未能在排空超时后关闭，childPID=%d", childPID)
		}
	}
finished:
	if childPID <= 0 {
		t.Fatalf("未解析到 setsid 孙进程 PID")
	}
	if elapsed := time.Since(start); elapsed < 250*time.Millisecond {
		t.Fatalf("预期命中排空超时（>=250ms），实际耗时仅 %v（可能未真正进入 setsid 脱离分支）", elapsed)
	}
}

// syncBuffer 保护并发读写字节缓冲，避免 PTY/Exec 测试在 -race 下产生数据竞争。
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// countOpenFDs 统计当前进程 /proc/self/fd 打开的描述符数量，用于断言 PTY 路径无 fd 泄漏。
func countOpenFDs(t *testing.T) int {
	t.Helper()
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Fatalf("读取 /proc/self/fd 失败: %v", err)
	}
	return len(entries)
}

// TestProcDriverStatsReadsProcFS 验证 ProcDriver.Stats 能真实解析 /proc/<pid> 指标，
// 对不存在容器返回 ErrContainerNotFound，且容器退出后安全返回 CPUPercent==0。
func TestProcDriverStatsReadsProcFS(t *testing.T) {
	baseDir := t.TempDir()
	drv, err := NewDriver(baseDir, runtime.NewPortAllocator(23300, 23310, false))
	if err != nil {
		t.Fatalf("创建 ProcDriver 失败: %v", err)
	}
	ctx := context.Background()

	if _, err := drv.Stats(ctx, "missing"); !errors.Is(err, runtime.ErrContainerNotFound) {
		t.Fatalf("不存在容器 Stats 应返回 ErrContainerNotFound，实际 %v", err)
	}

	_, err = drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:      "stats-1",
		Epoch:   2,
		Command: []string{"/bin/sh", "-c", "sleep 5"},
		Resources: domain.ResourceSpec{
			MemoryMB: 256,
		},
		PidsMax: 64,
	})
	if err != nil {
		t.Fatalf("启动 stats-1 失败: %v", err)
	}
	t.Cleanup(func() {
		_ = drv.Remove(context.Background(), "stats-1")
	})

	st1, err := drv.Stats(ctx, "stats-1")
	if err != nil {
		t.Fatalf("首次 Stats 失败: %v", err)
	}
	if st1.ContainerID != "stats-1" || st1.Epoch != 2 {
		t.Fatalf("Stats 标识字段不符合预期: %+v", st1)
	}
	if st1.MemoryBytes <= 0 || st1.PidsCurrent < 1 || st1.CPUPercent != 0 {
		t.Fatalf("首次采样期望 MemoryBytes>0、PidsCurrent>=1、CPUPercent==0，实际 %+v", st1)
	}
	if st1.MemoryLimitBytes != 256*1024*1024 || st1.PidsLimit != 64 {
		t.Fatalf("资源上限透传不符合预期: %+v", st1)
	}

	time.Sleep(50 * time.Millisecond)
	st2, err := drv.Stats(ctx, "stats-1")
	if err != nil {
		t.Fatalf("二次 Stats 失败: %v", err)
	}
	if st2.MemoryBytes <= 0 || st2.PidsCurrent < 1 || st2.CPUPercent < 0 {
		t.Fatalf("二次采样指标异常: %+v", st2)
	}
	if st2.CollectedAt.Before(st1.CollectedAt) {
		t.Fatalf("采样时间应单调不减: st1=%v st2=%v", st1.CollectedAt, st2.CollectedAt)
	}

	if err := drv.Stop(ctx, "stats-1", 200*time.Millisecond); err != nil {
		t.Fatalf("停止 stats-1 失败: %v", err)
	}
	afterExit, err := drv.Stats(ctx, "stats-1")
	if err != nil {
		t.Fatalf("容器退出后 Stats 不应报错: %v", err)
	}
	if afterExit.CPUPercent != 0 || afterExit.PidsCurrent != 0 {
		t.Fatalf("退出后期望 CPUPercent==0 且 PidsCurrent==0，实际 %+v", afterExit)
	}

	// 验证 comm 含空格与右括号时仍能准确定位 pgrp/utime/stime。
	utime, stime, pgrp, err := parseProcStat([]byte("1234 (weird ) proc) S 100 5678 1234 0 -1 4194304 1 0 0 0 12 34 0 0 20 0 1 0\n"))
	if err != nil {
		t.Fatalf("parseProcStat 解析含右括号 comm 失败: %v", err)
	}
	if utime != 12 || stime != 34 || pgrp != 5678 {
		t.Fatalf("parseProcStat 解析结果异常: utime=%d stime=%d pgrp=%d", utime, stime, pgrp)
	}
}

// TestProcDriverExecCancelAndPTYResize 验证 Exec 的非 TTY 管道与退出码、非运行态保护、
// TTY/PTY 输入输出与 ResizeCh 动态窗口调整（含无 fd 泄漏），以及 ctx 取消终止 exec 进程组不泄漏协程。
func TestProcDriverExecCancelAndPTYResize(t *testing.T) {
	baseDir := t.TempDir()
	drv, err := NewDriver(baseDir, runtime.NewPortAllocator(23320, 23330, false))
	if err != nil {
		t.Fatalf("创建 ProcDriver 失败: %v", err)
	}
	ctx := context.Background()

	// 1. 缺失容器与空命令校验。
	if _, err := drv.Exec(ctx, "missing", runtime.ExecOptions{Command: []string{"/bin/true"}}); !errors.Is(err, runtime.ErrContainerNotFound) {
		t.Fatalf("不存在容器 Exec 应返回 ErrContainerNotFound，实际 %v", err)
	}

	_, err = drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:      "exec-target",
		Epoch:   1,
		Command: []string{"/bin/sh", "-c", "sleep 30"},
		Env:     map[string]string{"CONTAINER_ENV": "from-spec", "OVERRIDE_ME": "spec"},
	})
	if err != nil {
		t.Fatalf("启动 exec-target 失败: %v", err)
	}
	t.Cleanup(func() {
		_ = drv.Remove(context.Background(), "exec-target")
	})

	if _, err := drv.Exec(ctx, "exec-target", runtime.ExecOptions{}); err == nil {
		t.Fatalf("空 Command 的 Exec 应返回错误")
	}

	// 2. 非 TTY 模式：stdin/stdout/stderr、env 叠加与非零退出码透传。
	var stdout, stderr bytes.Buffer
	exitCode, err := drv.Exec(ctx, "exec-target", runtime.ExecOptions{
		Command: []string{"/bin/sh", "-c", "read line; echo out:$line; echo env:$CONTAINER_ENV:$OVERRIDE_ME; echo err >&2; exit 4"},
		Env:     map[string]string{"OVERRIDE_ME": "exec"},
		Stdin:   strings.NewReader("hello\n"),
		Stdout:  &stdout,
		Stderr:  &stderr,
	})
	if err != nil {
		t.Fatalf("非 TTY Exec 返回意外错误: %v", err)
	}
	if exitCode != 4 {
		t.Fatalf("期望退出码 4，实际 %d", exitCode)
	}
	if got := stdout.String(); got != "out:hello\nenv:from-spec:exec\n" {
		t.Fatalf("非 TTY stdout 不匹配: %q", got)
	}
	if got := stderr.String(); got != "err\n" {
		t.Fatalf("非 TTY stderr 不匹配: %q", got)
	}

	// 3. TTY 模式：验证初始 winsize(30x100)、ResizeCh(40x120)、输入输出及无 fd 泄漏。
	baseFDs := countOpenFDs(t)
	stdinR, stdinW := io.Pipe()
	resizeCh := make(chan runtime.TerminalSize, 2)
	var ptyOut syncBuffer
	ptyDone := make(chan struct{})
	var ptyCode int
	var ptyErr error
	go func() {
		defer close(ptyDone)
		ptyCode, ptyErr = drv.Exec(ctx, "exec-target", runtime.ExecOptions{
			Command:  []string{"/bin/sh", "-c", "stty size 2>/dev/null || true; read x; echo got:$x; stty size 2>/dev/null || true"},
			TTY:      true,
			Rows:     30,
			Cols:     100,
			Stdin:    stdinR,
			Stdout:   &ptyOut,
			ResizeCh: resizeCh,
		})
	}()

	waitOut := func(substr string) {
		t.Helper()
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if strings.Contains(ptyOut.String(), substr) {
				return
			}
			select {
			case <-ptyDone:
				t.Fatalf("PTY Exec 提前退出，未输出 %q: code=%d err=%v out=%q", substr, ptyCode, ptyErr, ptyOut.String())
			default:
			}
			time.Sleep(15 * time.Millisecond)
		}
		t.Fatalf("等待 PTY 输出包含 %q 超时，当前输出: %q", substr, ptyOut.String())
	}

	waitOut("30 100")
	resizeCh <- runtime.TerminalSize{Rows: 40, Cols: 120}
	time.Sleep(30 * time.Millisecond)
	_, _ = io.WriteString(stdinW, "world\n")
	_ = stdinW.Close()
	close(resizeCh)

	select {
	case <-ptyDone:
	case <-time.After(3 * time.Second):
		t.Fatalf("PTY Exec 未在 3s 内退出，输出: %q", ptyOut.String())
	}
	_ = stdinR.Close()
	if ptyErr != nil || ptyCode != 0 {
		t.Fatalf("PTY Exec 失败: code=%d err=%v out=%q", ptyCode, ptyErr, ptyOut.String())
	}
	if !strings.Contains(ptyOut.String(), "got:world") || !strings.Contains(ptyOut.String(), "40 120") {
		t.Fatalf("PTY 输出缺少期望内容: %q", ptyOut.String())
	}
	afterFDs := countOpenFDs(t)
	if afterFDs > baseFDs {
		t.Fatalf("PTY Exec 存在 fd 泄漏: before=%d after=%d", baseFDs, afterFDs)
	}

	// 4. ctx 取消必须立即终止 exec 子进程组且不泄漏协程。
	baseGoroutines := goruntime.NumGoroutine()
	cancelCtx, cancel := context.WithCancel(ctx)
	var cancelOut syncBuffer
	cancelDone := make(chan error, 1)
	go func() {
		_, err := drv.Exec(cancelCtx, "exec-target", runtime.ExecOptions{
			Command: []string{"/bin/sh", "-c", "echo pid=$$; sleep 30"},
			TTY:     true,
			Rows:    24,
			Cols:    80,
			Stdout:  &cancelOut,
		})
		cancelDone <- err
	}()
	deadline := time.Now().Add(3 * time.Second)
	execPID := 0
	for time.Now().Before(deadline) {
		out := cancelOut.String()
		if idx := strings.Index(out, "pid="); idx >= 0 {
			rest := out[idx+4:]
			if nl := strings.IndexAny(rest, "\r\n"); nl >= 0 {
				if parsed, err := strconv.Atoi(strings.TrimSpace(rest[:nl])); err == nil {
					execPID = parsed
					break
				}
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	if execPID <= 0 {
		cancel()
		t.Fatalf("未解析到 exec 子进程 PID，输出: %q", cancelOut.String())
	}
	cancel()
	select {
	case err := <-cancelDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("期望返回 context.Canceled，实际 %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("取消 ctx 后 Exec 未及时返回")
	}
	pidDeadline := time.Now().Add(1 * time.Second)
	for pidAlive(execPID) && time.Now().Before(pidDeadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if pidAlive(execPID) {
		_ = syscall.Kill(-execPID, syscall.SIGKILL)
		t.Fatalf("取消 ctx 后 exec 进程 %d 仍存活", execPID)
	}
	gDeadline := time.Now().Add(1 * time.Second)
	for goruntime.NumGoroutine() > baseGoroutines && time.Now().Before(gDeadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if got := goruntime.NumGoroutine(); got > baseGoroutines {
		t.Fatalf("取消 ctx 后疑似存在协程泄漏: before=%d after=%d", baseGoroutines, got)
	}

	// 5. 容器停止后 Exec 必须返回 ErrContainerNotRunning。
	if err := drv.Stop(ctx, "exec-target", 200*time.Millisecond); err != nil {
		t.Fatalf("停止 exec-target 失败: %v", err)
	}
	if _, err := drv.Exec(ctx, "exec-target", runtime.ExecOptions{Command: []string{"/bin/true"}}); !errors.Is(err, runtime.ErrContainerNotRunning) {
		t.Fatalf("已停止容器 Exec 应返回 ErrContainerNotRunning，实际 %v", err)
	}
}

// TestProcDriverExecPTYDetachedGrandchild 验证 PTY 子命令派生脱离进程组（setsid）且持续持有 slave 的
// 孙进程时，无论主进程退出触发 ioDrainTimeout 还是 ctx 取消，Exec 都能在有限时间内解除阻塞并退出
// （回归 OpenPTY 未设 O_NONBLOCK 以及 ResizeCh 调用 master.Fd() 退回阻塞模式导致的挂死与协程泄漏）。
func TestProcDriverExecPTYDetachedGrandchild(t *testing.T) {
	baseDir := t.TempDir()
	drv, err := NewDriver(baseDir, runtime.NewPortAllocator(23340, 23350, false))
	if err != nil {
		t.Fatalf("创建 ProcDriver 失败: %v", err)
	}
	ctx := context.Background()

	_, err = drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:      "pty-setsid-target",
		Epoch:   1,
		Command: []string{"/bin/sh", "-c", "sleep 30"},
	})
	if err != nil {
		t.Fatalf("启动 pty-setsid-target 失败: %v", err)
	}
	t.Cleanup(func() {
		_ = drv.Remove(context.Background(), "pty-setsid-target")
	})

	parseChildPID := func(out string) int {
		idx := strings.Index(out, "child=")
		if idx < 0 {
			return 0
		}
		rest := out[idx+len("child="):]
		nl := strings.IndexAny(rest, "\r\n")
		if nl < 0 {
			return 0
		}
		parsed, err := strconv.Atoi(strings.TrimSpace(rest[:nl]))
		if err != nil {
			return 0
		}
		return parsed
	}

	t.Run("drain_timeout", func(t *testing.T) {
		resizeCh := make(chan runtime.TerminalSize, 1)
		var out syncBuffer
		done := make(chan struct{})
		var exitCode int
		var execErr error
		start := time.Now()
		go func() {
			defer close(done)
			// 先输出 setsid 孙进程 PID 再由主进程 exit 0，确保孙进程脱离原进程组并滞留 slave。
			exitCode, execErr = drv.Exec(ctx, "pty-setsid-target", runtime.ExecOptions{
				Command:  []string{"/bin/sh", "-c", "setsid /bin/sh -c 'echo child=$$; sleep 5' & sleep 0.1; exit 0"},
				TTY:      true,
				Rows:     24,
				Cols:     80,
				Stdout:   &out,
				ResizeCh: resizeCh,
			})
		}()

		var childPID int
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if pid := parseChildPID(out.String()); pid > 0 {
				childPID = pid
				t.Cleanup(func() {
					_ = syscall.Kill(-childPID, syscall.SIGKILL)
					_ = syscall.Kill(childPID, syscall.SIGKILL)
				})
				break
			}
			select {
			case <-done:
				t.Fatalf("PTY Exec 提前退出，未解析到 child PID: code=%d err=%v out=%q", exitCode, execErr, out.String())
			default:
			}
			time.Sleep(15 * time.Millisecond)
		}
		if childPID <= 0 {
			t.Fatalf("未解析到 setsid 孙进程 PID，输出: %q", out.String())
		}
		// 主动下发一次 resize，防止回归：若 ResizeCh 调用 master.Fd() 把 fd 退回阻塞模式，随后 closeMaster 会挂死。
		resizeCh <- runtime.TerminalSize{Rows: 36, Cols: 110}
		close(resizeCh)

		select {
		case <-done:
		case <-time.After(1 * time.Second):
			t.Fatalf("setsid 孙进程持有 slave 时，PTY Exec 在主进程退出后超过 1s 仍挂起，out=%q", out.String())
		}
		elapsed := time.Since(start)
		if execErr != nil || exitCode != 0 {
			t.Fatalf("期望 PTY Exec 正常返回退出码 0，实际 code=%d err=%v out=%q", exitCode, execErr, out.String())
		}
		if elapsed < 250*time.Millisecond {
			t.Fatalf("预期命中 ioDrainTimeout（>=250ms），实际耗时仅 %v", elapsed)
		}
		if !pidAlive(childPID) {
			t.Fatalf("预期 setsid 孙进程 %d 在 Exec 返回时仍持有 slave（未误杀）", childPID)
		}
	})

	t.Run("ctx_cancel", func(t *testing.T) {
		cancelCtx, cancel := context.WithCancel(ctx)
		resizeCh := make(chan runtime.TerminalSize, 1)
		var out syncBuffer
		done := make(chan error, 1)
		go func() {
			_, err := drv.Exec(cancelCtx, "pty-setsid-target", runtime.ExecOptions{
				Command:  []string{"/bin/sh", "-c", "setsid /bin/sh -c 'echo child=$$; sleep 5' & sleep 30"},
				TTY:      true,
				Rows:     24,
				Cols:     80,
				Stdout:   &out,
				ResizeCh: resizeCh,
			})
			done <- err
		}()

		var childPID int
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if pid := parseChildPID(out.String()); pid > 0 {
				childPID = pid
				t.Cleanup(func() {
					_ = syscall.Kill(-childPID, syscall.SIGKILL)
					_ = syscall.Kill(childPID, syscall.SIGKILL)
				})
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if childPID <= 0 {
			cancel()
			close(resizeCh)
			t.Fatalf("未解析到 setsid 孙进程 PID，输出: %q", out.String())
		}
		resizeCh <- runtime.TerminalSize{Rows: 30, Cols: 90}
		close(resizeCh)
		time.Sleep(20 * time.Millisecond)
		cancel()

		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("取消 ctx 后期望返回 context.Canceled，实际 %v", err)
			}
		case <-time.After(1 * time.Second):
			t.Fatalf("setsid 孙进程持有 slave 时，取消 ctx 后 PTY Exec 超过 1s 仍挂起，out=%q", out.String())
		}
	})
}

// TestProcDriverStatsDoesNotRegressBaseline 验证较早采样的 Stats 不会覆盖较新的 CPU 基线，
// 并在高并发采样下保持 prevSampleAt 单调不退回。
func TestProcDriverStatsDoesNotRegressBaseline(t *testing.T) {
	baseDir := t.TempDir()
	drv, err := NewDriver(baseDir, runtime.NewPortAllocator(23360, 23370, false))
	if err != nil {
		t.Fatalf("创建 ProcDriver 失败: %v", err)
	}
	ctx := context.Background()

	_, err = drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:      "stats-baseline",
		Epoch:   1,
		Command: []string{"/bin/sh", "-c", "sleep 5"},
	})
	if err != nil {
		t.Fatalf("启动 stats-baseline 失败: %v", err)
	}
	t.Cleanup(func() {
		_ = drv.Remove(context.Background(), "stats-baseline")
	})

	// 1. 确定性复现旧样本晚入锁：预先注入未来基线，旧样本返回 CPUPercent==0 且不得回退基线。
	futureAt := time.Now().Add(1 * time.Hour)
	const futureCPUNanos uint64 = 999_999_999
	drv.mu.Lock()
	entry := drv.containers["stats-baseline"]
	entry.hasCPUSample = true
	entry.prevSampleAt = futureAt
	entry.prevCPUNanos = futureCPUNanos
	drv.mu.Unlock()

	st, err := drv.Stats(ctx, "stats-baseline")
	if err != nil {
		t.Fatalf("Stats 失败: %v", err)
	}
	if st.CPUPercent != 0 {
		t.Fatalf("样本早于基线时应返回 CPUPercent==0，实际 %v", st.CPUPercent)
	}
	drv.mu.Lock()
	gotSampleAt := entry.prevSampleAt
	gotCPUNanos := entry.prevCPUNanos
	drv.mu.Unlock()
	if !gotSampleAt.Equal(futureAt) || gotCPUNanos != futureCPUNanos {
		t.Fatalf("旧样本回退了 CPU 基线: got=(%v,%d) want=(%v,%d)", gotSampleAt, gotCPUNanos, futureAt, futureCPUNanos)
	}

	// 2. 重置基线后并发高频采样，确认无数据竞争且最终基线不早于任一已完成样本。
	drv.mu.Lock()
	entry.hasCPUSample = false
	entry.prevSampleAt = time.Time{}
	entry.prevCPUNanos = 0
	drv.mu.Unlock()

	var wg sync.WaitGroup
	var maxMu sync.Mutex
	var maxCollected time.Time
	const workers, iters = 8, 4
	errCh := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iters; j++ {
				s, err := drv.Stats(ctx, "stats-baseline")
				if err != nil {
					select {
					case errCh <- err:
					default:
					}
					return
				}
				maxMu.Lock()
				if s.CollectedAt.After(maxCollected) {
					maxCollected = s.CollectedAt
				}
				maxMu.Unlock()
			}
		}()
	}
	wg.Wait()
	select {
	case err := <-errCh:
		t.Fatalf("并发 Stats 返回错误: %v", err)
	default:
	}
	drv.mu.Lock()
	finalSampleAt := entry.prevSampleAt
	drv.mu.Unlock()
	if finalSampleAt.Before(maxCollected) {
		t.Fatalf("并发 Stats 后基线时间回退: final=%v maxCollected=%v", finalSampleAt, maxCollected)
	}
}

// TestCountPgroupProcessesRespectsContextCancel 验证进程组统计在 ctx 已取消时立即中止并返回上下文错误，
// 防止上层心跳共享 Stats 超时后仍继续全量扫描 /proc。
func TestCountPgroupProcessesRespectsContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	cnt, err := countPgroupProcesses(ctx, os.Getpid())
	if !errors.Is(err, context.Canceled) || cnt != 0 {
		t.Fatalf("期望已取消 ctx 返回 (0, context.Canceled)，实际 cnt=%d err=%v", cnt, err)
	}
}

// TestProcDriverFailClosedVolumesAndSecurity 验证 ProcDriver 对普通无卷/无安全覆盖负载保持可用，
// 而对任何声明 Volumes 或 Security 的请求必须在占位、建目录与分配端口前 fail-closed 返回 ErrPermanent。
func TestProcDriverFailClosedVolumesAndSecurity(t *testing.T) {
	baseDir := t.TempDir()
	alloc := runtime.NewPortAllocator(23400, 23410, false)
	drv, err := NewDriver(baseDir, alloc)
	if err != nil {
		t.Fatalf("创建 ProcDriver 失败: %v", err)
	}
	ctx := context.Background()

	// 1. 既有工作负载（Volumes=nil, Security=nil）必须继续成功启动与退出。
	st, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:      "p-plain",
		Epoch:   1,
		Command: []string{"/bin/sh", "-c", "sleep 5"},
	})
	if err != nil {
		t.Fatalf("期望普通容器启动成功，实际 err=%v", err)
	}
	if st.State != runtime.StateRunning {
		t.Fatalf("期望容器处于 Running，实际 %+v", st)
	}
	t.Cleanup(func() {
		_ = drv.Remove(context.Background(), "p-plain")
	})

	// 2. 声明 Volumes 或 Security 时必须返回永久错误且不创建目录、占位或占用端口。
	nnp := true
	cases := []struct {
		name string
		spec runtime.ContainerSpec
	}{
		{
			name: "with_volumes",
			spec: runtime.ContainerSpec{
				ID:      "p-vol",
				Epoch:   1,
				Image:   "busybox",
				Ports:   []domain.PortMapping{{ContainerPort: 80, HostPort: 23405}},
				Volumes: []domain.VolumeMount{{Type: domain.VolumeTypeBind, Source: baseDir, Target: "/data"}},
			},
		},
		{
			name: "with_security",
			spec: runtime.ContainerSpec{
				ID:       "p-sec",
				Epoch:    1,
				Image:    "busybox",
				Ports:    []domain.PortMapping{{ContainerPort: 80, HostPort: 23406}},
				Security: &domain.SecuritySpec{NoNewPrivs: &nnp},
			},
		},
		{
			name: "with_empty_security_struct",
			spec: runtime.ContainerSpec{
				ID:       "p-sec-empty",
				Epoch:    1,
				Image:    "busybox",
				Ports:    []domain.PortMapping{{ContainerPort: 80, HostPort: 23407}},
				Security: &domain.SecuritySpec{},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := drv.CreateAndStart(ctx, tc.spec); !domain.IsPermanent(err) {
				t.Fatalf("期望返回 domain.ErrPermanent，实际 %v", err)
			}
			if _, err := drv.Inspect(ctx, tc.spec.ID); !errors.Is(err, runtime.ErrContainerNotFound) {
				t.Fatalf("fail-closed 拒绝后不应留下容器占位记录，实际 %v", err)
			}
			if _, err := os.Stat(filepath.Join(baseDir, tc.spec.ID)); !os.IsNotExist(err) {
				t.Fatalf("fail-closed 拒绝前不应创建工作目录，实际 err=%v", err)
			}
			if _, err := alloc.Allocate("check-"+tc.spec.ID, tc.spec.Ports); err != nil {
				t.Fatalf("fail-closed 拒绝前不应占用端口，实际 %v", err)
			}
			alloc.Release("check-" + tc.spec.ID)
		})
	}
}
