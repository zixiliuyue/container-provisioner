package domain

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

// validActualTransitions 定义容器 ActualState 的合法状态转移有向图。
// 任何不在表中（且非同态幂等更新）的跃迁都应被控制面拒绝，防止状态机倒流或非法跳变。
var validActualTransitions = map[ActualState]map[ActualState]bool{
	ActualPending: {
		ActualScheduled: true, // 调度器成功绑定节点与 Epoch
		ActualFailed:    true, // 不可恢复的校验或镜像/策略错误直接失败
	},
	ActualScheduled: {
		ActualPending:  true, // 节点失联、Drain 或原地资源不足触发重新调度
		ActualStarting: true, // Agent 接单开始准备运行时
		ActualRunning:  true, // 运行时快速启动后在单次心跳周期内直接进入运行态
		ActualStopping: true, // 尚未启动完成即收到停止/删除指令
		ActualStopped:  true, // 尚未拉起即被停止，或由控制面直接收敛为已停止
		ActualFailed:   true, // 节点创建环境失败且无法重试
	},
	ActualStarting: {
		ActualPending:  true, // 启动过程中节点失联导致故障转移重调度
		ActualRunning:  true, // 进程就绪
		ActualStopping: true, // 启动阶段收到用户 Stop/Delete 请求
		ActualStopped:  true, // 正常退出且策略无需重启
		ActualFailed:   true, // 启动失败或退避重试耗尽
	},
	ActualRunning: {
		ActualPending:  true, // 节点租约超时或 Drain 驱逐触发跨节点迁移
		ActualStarting: true, // Agent 检测到异常退出后触发本地退避重启
		ActualStopping: true, // 收到 Stop/Delete 指令进入优雅停机
		ActualStopped:  true, // 进程以退出码 0 自行退出且无需重启
		ActualFailed:   true, // 进程非零退出且策略为 Never 或已达 MaxRestarts
	},
	ActualStopping: {
		ActualPending: true, // 停机确认前节点失联且期望恢复运行时触发重调度
		ActualStopped: true, // 优雅停机或 SIGKILL 清理完成
		ActualFailed:  true, // 停止阶段发生不可恢复运行时错误
	},
	ActualStopped: {
		ActualPending:   true, // StartContainer 唤醒时原节点容量不足，释放绑定进入待调度队列
		ActualScheduled: true, // StartContainer 唤醒时原节点容量充足，就地重新预留资源
	},
	ActualFailed: {
		ActualPending:   true, // StartContainer 手动重新拉起已失败容器时进入重调度
		ActualScheduled: true, // StartContainer 在原节点就地重试
	},
}

// ValidateContainerSpec 对容器运行规格执行确定性静态校验，在进入持久化或调度前拦截非法输入。
func ValidateContainerSpec(spec ContainerSpec) error {
	if strings.TrimSpace(spec.Image) == "" {
		return errors.New("container image must not be empty")
	}
	if spec.Resources.CPUMillis <= 0 {
		return fmt.Errorf("cpu_millis must be > 0, got %d", spec.Resources.CPUMillis)
	}
	if spec.Resources.MemoryMB <= 0 {
		return fmt.Errorf("memory_mb must be > 0, got %d", spec.Resources.MemoryMB)
	}
	// DiskMB 允许为 0（仅依赖默认基础镜像或无需额外磁盘限额的工作负载），但不能为负。
	if spec.Resources.DiskMB < 0 {
		return fmt.Errorf("disk_mb must be >= 0, got %d", spec.Resources.DiskMB)
	}

	switch spec.RestartPolicy {
	case RestartNever, RestartOnFailure, RestartAlways:
	default:
		return fmt.Errorf("invalid restart_policy %q", spec.RestartPolicy)
	}

	// 节点端口账本按宿主机 HostPort 维度记账，同一容器内也不允许声明重复的静态 HostPort。
	seenStaticHostPorts := make(map[int32]struct{}, len(spec.Ports))
	for i, rawPort := range spec.Ports {
		p := rawPort.Normalized()
		if p.ContainerPort <= 0 || p.ContainerPort > 65535 {
			return fmt.Errorf("ports[%d].container_port %d out of range [1, 65535]", i, p.ContainerPort)
		}
		// HostPort == 0 合法，代表委托节点 Agent 端口池在运行时动态分配。
		if p.HostPort < 0 || p.HostPort > 65535 {
			return fmt.Errorf("ports[%d].host_port %d out of range [0, 65535]", i, p.HostPort)
		}
		if p.Protocol != "tcp" && p.Protocol != "udp" {
			return fmt.Errorf("ports[%d].protocol %q must be tcp or udp", i, rawPort.Protocol)
		}
		if p.HostPort > 0 {
			if _, dup := seenStaticHostPorts[p.HostPort]; dup {
				return fmt.Errorf("duplicate static host_port %d in container spec", p.HostPort)
			}
			seenStaticHostPorts[p.HostPort] = struct{}{}
		}
	}

	if err := validateProbeSpec("liveness_probe", spec.LivenessProbe); err != nil {
		return err
	}
	if err := validateProbeSpec("readiness_probe", spec.ReadinessProbe); err != nil {
		return err
	}
	if err := validateVolumes(spec.Volumes); err != nil {
		return err
	}
	if err := validateSecuritySpec(spec.Security); err != nil {
		return err
	}
	if err := validateLabels(spec.Labels); err != nil {
		return err
	}
	if err := validateTolerations(spec.Tolerations); err != nil {
		return err
	}
	if err := validateAffinitySpec(spec.Affinity); err != nil {
		return err
	}
	return nil
}

// validateProbeSpec 在执行默认参数规范化之前校验探针原始字段，防止负周期或负阈值被默认值掩盖。
func validateProbeSpec(field string, p *ProbeSpec) error {
	if p == nil {
		return nil
	}
	if p.InitialDelay < 0 {
		return fmt.Errorf("%s.initial_delay must be >= 0, got %v", field, p.InitialDelay)
	}
	if p.Period < 0 {
		return fmt.Errorf("%s.period must be >= 0, got %v", field, p.Period)
	}
	if p.Timeout < 0 {
		return fmt.Errorf("%s.timeout must be >= 0, got %v", field, p.Timeout)
	}
	if p.FailureThreshold < 0 {
		return fmt.Errorf("%s.failure_threshold must be >= 0, got %d", field, p.FailureThreshold)
	}
	if p.SuccessThreshold < 0 {
		return fmt.Errorf("%s.success_threshold must be >= 0, got %d", field, p.SuccessThreshold)
	}

	probeType := ProbeType(strings.ToLower(strings.TrimSpace(string(p.Type))))
	switch probeType {
	case ProbeHTTP, ProbeTCP:
		if p.Port <= 0 || p.Port > 65535 {
			return fmt.Errorf("%s.port %d out of range [1, 65535]", field, p.Port)
		}
	case ProbeExec:
		if len(p.Command) == 0 || strings.TrimSpace(p.Command[0]) == "" {
			return fmt.Errorf("%s.command must contain at least one non-empty element", field)
		}
	default:
		return fmt.Errorf("%s.type %q must be http, tcp, or exec", field, p.Type)
	}
	return nil
}

// CanTransitionActual 判断容器实际状态从 from 到 to 的转移是否符合双状态机约束。
// 允许合法状态上的同态幂等更新（from == to），但禁止未定义的跨态跳变（如 Stopped 直接跳 Running）。
func CanTransitionActual(from, to ActualState) bool {
	nextStates, ok := validActualTransitions[from]
	if !ok {
		return false
	}
	if from == to {
		return true
	}
	return nextStates[to]
}

// ShouldRestart 根据容器重启策略、进程退出码与当前已重启次数，决定 Agent 是否应执行本地重启。
func ShouldRestart(policy RestartPolicy, exitCode int, restartCount, maxRestarts int) bool {
	switch policy {
	case RestartNever:
		return false
	case RestartOnFailure:
		// 退出码为 0 视为任务正常结束，OnFailure 下不再重启。
		if exitCode == 0 {
			return false
		}
		return restartCount < maxRestarts
	case RestartAlways:
		// RestartAlways 下即使退出码为 0 也需重启；maxRestarts <= 0 约定为不限制重启次数。
		if maxRestarts <= 0 {
			return true
		}
		return restartCount < maxRestarts
	default:
		return false
	}
}

// CalcRestartBackoff 按 2^attempt 指数计算重启退避等待时间，并在乘法过程中实时封顶防止 int64 溢出。
func CalcRestartBackoff(attempt int, base, max time.Duration) time.Duration {
	if base <= 0 || max <= 0 {
		return 0
	}
	if base >= max {
		return max
	}
	if attempt < 0 {
		attempt = 0
	}
	d := base
	for i := 0; i < attempt; i++ {
		// 先于 d *= 2 检查上界，避免大 attempt 导致 time.Duration(int64) 溢出变成负数。
		if d > max/2 {
			return max
		}
		d *= 2
	}
	return d
}

// IsFenced 基于所属节点与单调 PlacementEpoch 判断上报心跳的节点是否已被围栏隔离（脑裂防护）。
// 当节点失联后容器被重调度到新节点（Epoch 递增），旧节点重连携带的旧状态上报将被识别为 Fenced 并下发强制清理。
func IsFenced(assignedNode string, assignedEpoch uint64, reportingNode string, reportedEpoch uint64) bool {
	if assignedNode == "" || reportingNode == "" {
		return true
	}
	if assignedNode != reportingNode {
		return true
	}
	return assignedEpoch != reportedEpoch
}

// ResourceFits 判断节点在扣除已分配资源 Allocated 后，剩余三维容量是否足以容纳新请求 req。
// 任一维度需求为负或节点账本出现已分配大于总量时均返回 false，并在减法前防范整数加法溢出。
func ResourceFits(capacity, allocated, req ResourceSpec) bool {
	if req.CPUMillis < 0 || req.MemoryMB < 0 || req.DiskMB < 0 {
		return false
	}
	if capacity.CPUMillis < allocated.CPUMillis ||
		capacity.MemoryMB < allocated.MemoryMB ||
		capacity.DiskMB < allocated.DiskMB {
		return false
	}
	return req.CPUMillis <= capacity.CPUMillis-allocated.CPUMillis &&
		req.MemoryMB <= capacity.MemoryMB-allocated.MemoryMB &&
		req.DiskMB <= capacity.DiskMB-allocated.DiskMB
}
