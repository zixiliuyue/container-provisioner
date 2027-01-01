package proc

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"container-provisioner/internal/domain"
	"container-provisioner/internal/runtime"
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
