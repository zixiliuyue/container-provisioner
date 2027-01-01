package sim

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/runtime"
)

// TestSimDriverLifecycleAndFaultInjection 验证 SimDriver 的完整生命周期、端口释放、
// 重复创建保护、SimulateExit、FailStartImages、InitialExitByImage、StartDelay 取消以及日志流语义。
func TestSimDriverLifecycleAndFaultInjection(t *testing.T) {
	errPull := errors.New("image pull failed")
	alloc := runtime.NewPortAllocator(21000, 21010, false)
	drv := NewDriver(SimConfig{
		PortAllocator: alloc,
		FailStartImages: map[string]error{
			"bad:latest": errPull,
		},
		InitialExitByImage: map[string]int{
			"crash:latest": 2,
		},
	})
	if drv.Name() != "sim" {
		t.Fatalf("期望驱动名为 sim，实际 %q", drv.Name())
	}

	ctx := context.Background()

	// 1. FailStartImages 失败注入必须返回注入错误且清理端口与容器记录。
	_, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:    "c-fail",
		Epoch: 1,
		Image: "bad:latest",
		Ports: []domain.PortMapping{{ContainerPort: 80, HostPort: 21005}},
	})
	if !errors.Is(err, errPull) {
		t.Fatalf("期望返回注入错误 %v，实际 %v", errPull, err)
	}
	if _, err := drv.Inspect(ctx, "c-fail"); !errors.Is(err, runtime.ErrContainerNotFound) {
		t.Fatalf("启动失败后不应保留容器记录，实际 err=%v", err)
	}
	// 端口 21005 应已被释放，可供正常容器复用。
	st, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:    "c-ok",
		Epoch: 1,
		Image: "app:v1",
		Ports: []domain.PortMapping{
			{ContainerPort: 80, HostPort: 21005},
			{ContainerPort: 81, HostPort: 0},
		},
	})
	if err != nil {
		t.Fatalf("启动正常容器失败: %v", err)
	}
	if st.State != runtime.StateRunning || st.Pid <= 0 || len(st.AssignedPorts) != 2 {
		t.Fatalf("启动状态不符合预期: %+v", st)
	}
	if drv.StartCount("c-ok") != 1 {
		t.Fatalf("期望 StartCount=1，实际 %d", drv.StartCount("c-ok"))
	}

	// 2. 活跃容器重复 CreateAndStart 应返回 ErrContainerExists。
	if _, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{ID: "c-ok", Image: "app:v1"}); !errors.Is(err, runtime.ErrContainerExists) {
		t.Fatalf("期望重复创建活跃容器返回 ErrContainerExists，实际 %v", err)
	}

	// 3. EmitLog + StreamLogs（历史与追尾）+ SimulateExit(137) 通知关闭流并释放端口。
	logCtx, logCancel := context.WithTimeout(ctx, 2*time.Second)
	defer logCancel()
	if err := drv.EmitLog("c-ok", "stdout", "boot-1"); err != nil {
		t.Fatalf("EmitLog 失败: %v", err)
	}
	followCh, err := drv.StreamLogs(logCtx, "c-ok", true)
	if err != nil {
		t.Fatalf("StreamLogs 失败: %v", err)
	}
	if err := drv.EmitLog("c-ok", "stderr", "warn-2"); err != nil {
		t.Fatalf("EmitLog 失败: %v", err)
	}
	if err := drv.SimulateExit("c-ok", 137); err != nil {
		t.Fatalf("SimulateExit 失败: %v", err)
	}

	var lines []runtime.LogLine
	for l := range followCh {
		lines = append(lines, l)
	}
	if len(lines) != 2 || lines[0].Line != "boot-1" || lines[1].Line != "warn-2" || lines[1].Stream != "stderr" {
		t.Fatalf("追尾日志内容不符合预期: %+v", lines)
	}

	afterExit, err := drv.Inspect(ctx, "c-ok")
	if err != nil {
		t.Fatalf("Inspect c-ok 失败: %v", err)
	}
	if afterExit.State != runtime.StateExited || afterExit.ExitCode != 137 || afterExit.Pid != 0 {
		t.Fatalf("SimulateExit 后状态不符合预期: %+v", afterExit)
	}
	// 退出后端口 21005 应已被释放；同时验证 Stop 幂等。
	if err := drv.Stop(ctx, "c-ok", 100*time.Millisecond); err != nil {
		t.Fatalf("对已退出容器 Stop 应幂等返回 nil，实际 %v", err)
	}
	if err := drv.Stop(ctx, "c-missing", 100*time.Millisecond); err != nil {
		t.Fatalf("对不存在容器 Stop 应幂等返回 nil，实际 %v", err)
	}

	// 4. InitialExitByImage 返回退出状态与退出码，且不占用端口。
	crashSt, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:    "c-crash",
		Epoch: 1,
		Image: "crash:latest",
		Ports: []domain.PortMapping{{ContainerPort: 80, HostPort: 21005}},
	})
	if err != nil {
		t.Fatalf("InitialExitByImage 不应返回创建错误，实际 %v", err)
	}
	if crashSt.State != runtime.StateExited || crashSt.ExitCode != 2 {
		t.Fatalf("期望立即以退出码 2 退出，实际 %+v", crashSt)
	}

	// 5. Remove 幂等，且 StartCount 在 Remove 后重启仍保持累计便于 Agent 退避测试断言。
	if err := drv.Remove(ctx, "c-ok"); err != nil {
		t.Fatalf("Remove 失败: %v", err)
	}
	if err := drv.Remove(ctx, "c-ok"); err != nil {
		t.Fatalf("重复 Remove 应幂等返回 nil，实际 %v", err)
	}
	if _, err := drv.StreamLogs(ctx, "c-ok", false); !errors.Is(err, runtime.ErrContainerNotFound) {
		t.Fatalf("Remove 后 StreamLogs 应返回 ErrContainerNotFound，实际 %v", err)
	}
	if _, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{ID: "c-ok", Epoch: 2, Image: "app:v1"}); err != nil {
		t.Fatalf("重新创建 c-ok 失败: %v", err)
	}
	if drv.StartCount("c-ok") != 2 {
		t.Fatalf("期望重启后 StartCount=2，实际 %d", drv.StartCount("c-ok"))
	}

	list, err := drv.List(ctx)
	if err != nil {
		t.Fatalf("List 失败: %v", err)
	}
	if len(list) != 2 {
		t.Fatalf("期望 List 返回 2 个容器，实际 %d", len(list))
	}

	// 6. StartDelay 遇到 ctx 取消时必须中止并清理端口与占位记录。
	delayAlloc := runtime.NewPortAllocator(22000, 22005, false)
	delayDrv := NewDriver(SimConfig{
		PortAllocator: delayAlloc,
		StartDelay:    300 * time.Millisecond,
	})
	cancelCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	_, err = delayDrv.CreateAndStart(cancelCtx, runtime.ContainerSpec{
		ID:    "c-delay",
		Image: "app:v1",
		Ports: []domain.PortMapping{{ContainerPort: 80, HostPort: 22001}},
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("期望 StartDelay 超时返回 DeadlineExceeded，实际 %v", err)
	}
	if _, err := delayDrv.Inspect(ctx, "c-delay"); !errors.Is(err, runtime.ErrContainerNotFound) {
		t.Fatalf("StartDelay 取消后不应保留占位容器，实际 %v", err)
	}
	if _, err := delayAlloc.Allocate("other", []domain.PortMapping{{ContainerPort: 80, HostPort: 22001}}); err != nil {
		t.Fatalf("StartDelay 取消后端口 22001 应已释放，实际 %v", err)
	}
}
