package sim

import (
	"bytes"
	"context"
	"errors"
	"io"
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

// TestSimDriverStatsExecAndProbeOverrides 验证 SimDriver 的 Stats 确定性返回值与覆盖、
// Exec 状态守卫与 ExecHandler 回调、以及 ExecuteProbe 的失败注入与清除行为。
func TestSimDriverStatsExecAndProbeOverrides(t *testing.T) {
	errReadiness := errors.New("not ready")
	errBoth := errors.New("both failing")
	drv := NewDriver(SimConfig{
		ExecHandler: func(ctx context.Context, id string, opts runtime.ExecOptions) (int, error) {
			data, _ := io.ReadAll(opts.Stdin)
			_, _ = opts.Stdout.Write([]byte(id + ":" + opts.Command[0] + ":" + string(data)))
			return 7, nil
		},
	})
	ctx := context.Background()

	// 1. 不存在容器的 Stats / Exec / ExecuteProbe 均应返回 ErrContainerNotFound。
	if _, err := drv.Stats(ctx, "missing"); !errors.Is(err, runtime.ErrContainerNotFound) {
		t.Fatalf("缺失容器 Stats 应返回 ErrContainerNotFound，实际 %v", err)
	}
	if _, err := drv.Exec(ctx, "missing", runtime.ExecOptions{Command: []string{"echo"}}); !errors.Is(err, runtime.ErrContainerNotFound) {
		t.Fatalf("缺失容器 Exec 应返回 ErrContainerNotFound，实际 %v", err)
	}
	if handled, err := drv.ExecuteProbe(ctx, "missing", "liveness", domain.ProbeSpec{Type: domain.ProbeHTTP, Port: 80}); !handled || !errors.Is(err, runtime.ErrContainerNotFound) {
		t.Fatalf("缺失容器 ExecuteProbe 应返回 handled=true 与 ErrContainerNotFound，实际 handled=%v err=%v", handled, err)
	}

	// 2. 启动运行中容器并校验 Stats 确定性默认值与 SetStatsOverride。
	_, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:    "c-obs",
		Epoch: 3,
		Image: "app:v1",
		Resources: domain.ResourceSpec{
			CPUMillis: 500,
			MemoryMB:  128,
		},
		PidsMax: 32,
	})
	if err != nil {
		t.Fatalf("CreateAndStart 失败: %v", err)
	}

	st1, err := drv.Stats(ctx, "c-obs")
	if err != nil {
		t.Fatalf("Stats 失败: %v", err)
	}
	st2, err := drv.Stats(ctx, "c-obs")
	if err != nil {
		t.Fatalf("二次 Stats 失败: %v", err)
	}
	if st1.ContainerID != "c-obs" || st1.Epoch != 3 || st1.MemoryLimitBytes != 128*1024*1024 || st1.PidsLimit != 32 {
		t.Fatalf("默认 Stats 字段不符合预期: %+v", st1)
	}
	if st1.CPUPercent != st2.CPUPercent || st1.MemoryBytes != st2.MemoryBytes || st1.CPUUsageNanos != st2.CPUUsageNanos || st1.MemoryBytes <= 0 {
		t.Fatalf("默认 Stats 应确定性且内存大于 0: st1=%+v st2=%+v", st1, st2)
	}

	override := domain.ContainerStats{
		CPUPercent:  42.5,
		MemoryBytes: 64 * 1024 * 1024,
		PidsCurrent: 9,
	}
	drv.SetStatsOverride("c-obs", override)
	gotOverride, err := drv.Stats(ctx, "c-obs")
	if err != nil {
		t.Fatalf("覆盖后 Stats 失败: %v", err)
	}
	if gotOverride.ContainerID != "c-obs" || gotOverride.CPUPercent != 42.5 || gotOverride.MemoryBytes != 64*1024*1024 || gotOverride.PidsCurrent != 9 {
		t.Fatalf("SetStatsOverride 未生效: %+v", gotOverride)
	}

	// 3. Exec 调用 ExecHandler 并透传 Stdin/Stdout/ExitCode；空命令必须报错。
	if _, err := drv.Exec(ctx, "c-obs", runtime.ExecOptions{}); err == nil {
		t.Fatalf("空 Command 的 Exec 应返回错误")
	}
	var out bytes.Buffer
	code, err := drv.Exec(ctx, "c-obs", runtime.ExecOptions{
		Command: []string{"cat"},
		Stdin:   bytes.NewBufferString("ping"),
		Stdout:  &out,
	})
	if err != nil || code != 7 || out.String() != "c-obs:cat:ping" {
		t.Fatalf("ExecHandler 结果不符合预期: code=%d err=%v out=%q", code, err, out.String())
	}

	// 4. ExecuteProbe 失败注入（单探针与空 kind 全局）及清除。
	if handled, err := drv.ExecuteProbe(ctx, "c-obs", "readiness", domain.ProbeSpec{}); !handled || err != nil {
		t.Fatalf("默认运行态探针应成功: handled=%v err=%v", handled, err)
	}
	drv.SetProbeFailure("c-obs", "readiness", errReadiness)
	if handled, err := drv.ExecuteProbe(ctx, "c-obs", "readiness", domain.ProbeSpec{}); !handled || !errors.Is(err, errReadiness) {
		t.Fatalf("readiness 应返回注入错误: handled=%v err=%v", handled, err)
	}
	if handled, err := drv.ExecuteProbe(ctx, "c-obs", "liveness", domain.ProbeSpec{}); !handled || err != nil {
		t.Fatalf("liveness 不应受 readiness 注入影响: handled=%v err=%v", handled, err)
	}
	drv.SetProbeFailure("c-obs", "", errBoth)
	if _, err := drv.ExecuteProbe(ctx, "c-obs", "liveness", domain.ProbeSpec{}); !errors.Is(err, errBoth) {
		t.Fatalf("空 kind 应同时作用于 liveness，实际 %v", err)
	}
	if _, err := drv.ExecuteProbe(ctx, "c-obs", "readiness", domain.ProbeSpec{}); !errors.Is(err, errBoth) {
		t.Fatalf("空 kind 应同时作用于 readiness，实际 %v", err)
	}
	drv.SetProbeFailure("c-obs", "readiness", nil)
	if _, err := drv.ExecuteProbe(ctx, "c-obs", "readiness", domain.ProbeSpec{}); err != nil {
		t.Fatalf("清除 readiness 后应恢复健康，实际 %v", err)
	}
	if _, err := drv.ExecuteProbe(ctx, "c-obs", "liveness", domain.ProbeSpec{}); !errors.Is(err, errBoth) {
		t.Fatalf("单独清除 readiness 不应影响 liveness，实际 %v", err)
	}
	drv.SetProbeFailure("c-obs", "", nil)
	if _, err := drv.ExecuteProbe(ctx, "c-obs", "liveness", domain.ProbeSpec{}); err != nil {
		t.Fatalf("空 kind 传 nil 应清除全部探针故障，实际 %v", err)
	}

	// 5. 停止后 Exec 必须返回 ErrContainerNotRunning。
	if err := drv.Stop(ctx, "c-obs", 100*time.Millisecond); err != nil {
		t.Fatalf("Stop 失败: %v", err)
	}
	if _, err := drv.Exec(ctx, "c-obs", runtime.ExecOptions{Command: []string{"echo"}}); !errors.Is(err, runtime.ErrContainerNotRunning) {
		t.Fatalf("已停止容器 Exec 应返回 ErrContainerNotRunning，实际 %v", err)
	}
}

// TestSimDriverFailClosedVolumesAndSecurity 验证 SimDriver 对普通无卷/无安全覆盖负载保持可用，
// 而对任何声明 Volumes 或 Security 的请求必须在占用端口与占位记录前 fail-closed 返回 ErrPermanent。
func TestSimDriverFailClosedVolumesAndSecurity(t *testing.T) {
	alloc := runtime.NewPortAllocator(22100, 22110, false)
	drv := NewDriver(SimConfig{PortAllocator: alloc})
	ctx := context.Background()

	// 1. 既有工作负载（Volumes=nil, Security=nil）必须继续正常启动。
	st, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:    "c-plain",
		Epoch: 1,
		Image: "busybox",
	})
	if err != nil {
		t.Fatalf("期望普通 busybox 容器启动成功，实际 err=%v", err)
	}
	if st.State != runtime.StateRunning {
		t.Fatalf("期望容器处于 Running，实际 %+v", st)
	}

	// 2. 携带 Volumes 或 Security 时必须返回永久错误且不泄漏端口或容器占位记录。
	nnp := true
	cases := []struct {
		name string
		spec runtime.ContainerSpec
	}{
		{
			name: "with_volumes",
			spec: runtime.ContainerSpec{
				ID:      "c-vol",
				Epoch:   1,
				Image:   "busybox",
				Ports:   []domain.PortMapping{{ContainerPort: 80, HostPort: 22105}},
				Volumes: []domain.VolumeMount{{Type: domain.VolumeTypeVolume, Name: "data", Target: "/data"}},
			},
		},
		{
			name: "with_security",
			spec: runtime.ContainerSpec{
				ID:       "c-sec",
				Epoch:    1,
				Image:    "busybox",
				Ports:    []domain.PortMapping{{ContainerPort: 80, HostPort: 22106}},
				Security: &domain.SecuritySpec{NoNewPrivs: &nnp},
			},
		},
		{
			name: "with_empty_security_struct",
			spec: runtime.ContainerSpec{
				ID:       "c-sec-empty",
				Epoch:    1,
				Image:    "busybox",
				Ports:    []domain.PortMapping{{ContainerPort: 80, HostPort: 22107}},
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
			if _, err := alloc.Allocate("check-"+tc.spec.ID, tc.spec.Ports); err != nil {
				t.Fatalf("fail-closed 拒绝前不应占用端口，实际 %v", err)
			}
			alloc.Release("check-" + tc.spec.ID)
		})
	}
}
