package domain

import (
	"strings"
	"time"
)

// NodeConnectivity 表示节点与控制面的心跳连通性状态。
// 将连通性与运维排空（Draining）拆分为独立字段，避免节点断线重连恢复 Ready 时误清除人工排空标记。
type NodeConnectivity string

const (
	// NodeReady 表示节点租约在有效期内，可正常上报状态（是否接收新调度还需结合 Draining 判断）。
	NodeReady NodeConnectivity = "Ready"
	// NodeUnreachable 表示节点租约超时失联，控制面会触发该节点上运行容器的故障转移重调度。
	NodeUnreachable NodeConnectivity = "Unreachable"
	// NodeOffline 表示节点已通过 DeregisterNode 优雅下线，不再参与调度或等待租约过期。
	NodeOffline NodeConnectivity = "Offline"
)

// DesiredState 表示控制面记录的容器期望终态，由用户 API（Create/Start/Stop/Delete）驱动。
// 与 ActualState 严格分离，使控制面与 Agent 可基于声明式差量持续对账收敛。
type DesiredState string

const (
	// DesiredRunning 期望容器处于运行状态（若尚未调度或因节点故障脱离，需由控制面调度并拉起）。
	DesiredRunning DesiredState = "Running"
	// DesiredStopped 期望容器停止运行并释放 CPU/内存/端口，但保留磁盘预占与元数据以便后续唤醒。
	DesiredStopped DesiredState = "Stopped"
	// DesiredDeleted 期望彻底删除容器；需等待 Agent 清理或所属节点下线后再移除活跃记录与磁盘预占。
	DesiredDeleted DesiredState = "Deleted"
)

// ActualState 表示容器在执行面反馈的真实生命周期状态。
type ActualState string

const (
	// ActualPending 容器已入库但尚未绑定节点（或因故障转移/唤醒重新等待调度）。
	ActualPending ActualState = "Pending"
	// ActualScheduled 已完成调度并绑定目标节点与 PlacementEpoch，等待节点拉取启动。
	ActualScheduled ActualState = "Scheduled"
	// ActualStarting 节点已接单正在创建运行时环境或退避重启中。
	ActualStarting ActualState = "Starting"
	// ActualRunning 容器主进程正在节点上运行。
	ActualRunning ActualState = "Running"
	// ActualStopping 正在执行优雅停止（SIGTERM -> 超时 SIGKILL）与端口释放。
	ActualStopping ActualState = "Stopping"
	// ActualStopped 容器已停止且未处于重启流程（包括手动停止与 OnFailure/Never 下退出码为 0）。
	ActualStopped ActualState = "Stopped"
	// ActualFailed 容器因不可恢复错误或超过 MaxRestarts 进入永久失败终态。
	ActualFailed ActualState = "Failed"
)

// RestartPolicy 定义容器进程退出后节点 Agent 的本地重启策略。
type RestartPolicy string

const (
	// RestartNever 进程退出后永不自动重启；非零退出直接转为 ActualFailed，零退出转为 ActualStopped。
	RestartNever RestartPolicy = "Never"
	// RestartOnFailure 仅在非零退出码且未超出 MaxRestarts 时按指数退避重启（默认服务策略）。
	RestartOnFailure RestartPolicy = "OnFailure"
	// RestartAlways 无论退出码是否为 0 均持续重启（MaxRestarts > 0 时受次数上限约束，<= 0 表示不封顶）。
	RestartAlways RestartPolicy = "Always"
)

// ScheduleStrategy 定义调度器在多候选节点打分阶段使用的资源布局策略。
type ScheduleStrategy string

const (
	// StrategyBinPack 优先选择利用率更高的节点紧凑装箱，降低资源碎片，便于腾出整机节点。
	StrategyBinPack ScheduleStrategy = "BinPack"
	// StrategySpread 优先选择利用率更低的节点打散部署，提升多节点高可用隔离度。
	StrategySpread ScheduleStrategy = "Spread"
)

// ProbeType 定义容器健康探针的探测协议类型。
type ProbeType string

const (
	// ProbeHTTP 通过 HTTP GET 探测容器指定端口与路径，期望状态码落在 [200, 400)。
	ProbeHTTP ProbeType = "http"
	// ProbeTCP 通过建立 TCP 连接探测容器监听端口是否可达。
	ProbeTCP ProbeType = "tcp"
	// ProbeExec 在容器内部执行指定命令，以退出码 0 判定为健康。
	ProbeExec ProbeType = "exec"
)

// ProbeSpec 定义容器存活探针（LivenessProbe）或就绪探针（ReadinessProbe）的参数契约。
// 所有时间周期与阈值在持久化或执行前应通过 Normalized 补齐默认值，避免零值导致忙轮询或永不触发。
type ProbeSpec struct {
	Type             ProbeType     `json:"type"`
	Path             string        `json:"path,omitempty"`
	Port             int32         `json:"port,omitempty"`
	Command          []string      `json:"command,omitempty"`
	InitialDelay     time.Duration `json:"initial_delay,omitempty"`
	Period           time.Duration `json:"period,omitempty"`
	Timeout          time.Duration `json:"timeout,omitempty"`
	FailureThreshold int32         `json:"failure_threshold,omitempty"`
	SuccessThreshold int32         `json:"success_threshold,omitempty"`
}

// Normalized 返回规范化并深拷贝 Command 切片的探针副本，不会修改调用方原始对象。
// 注意：负值字段的拒绝由 ValidateContainerSpec 在规范化前完成，此处仅对 <= 0 补齐安全默认运行参数。
func (p ProbeSpec) Normalized() ProbeSpec {
	out := p
	out.Type = ProbeType(strings.ToLower(strings.TrimSpace(string(p.Type))))
	if out.Type == ProbeHTTP {
		trimmedPath := strings.TrimSpace(p.Path)
		if trimmedPath == "" {
			out.Path = "/"
		} else {
			out.Path = trimmedPath
		}
	}
	if len(p.Command) > 0 {
		out.Command = append([]string(nil), p.Command...)
	}
	if out.Period <= 0 {
		out.Period = 5 * time.Second
	}
	if out.Timeout <= 0 {
		out.Timeout = time.Second
	}
	if out.FailureThreshold <= 0 {
		out.FailureThreshold = 3
	}
	if out.SuccessThreshold <= 0 {
		out.SuccessThreshold = 1
	}
	return out
}

// EventType 表示集群结构化事件的严重级别。
type EventType string

const (
	// EventNormal 表示正常的生命周期推进、调度或健康恢复事件。
	EventNormal EventType = "Normal"
	// EventWarning 表示异常退出、探针失败、节点失联或围栏隔离等告警事件。
	EventWarning EventType = "Warning"
)

// EventRecord 表示控制面事件账本中的单条持久化事件，Seq 在集群维度单调递增用于游标分页与流式补发。
type EventRecord struct {
	ID string `json:"id"`
	// Namespace 标记事件所属租户命名空间；omitempty 保持历史事件 JSON 兼容，空值表示集群/节点/跨租户审计等非命名空间作用域事件，按租户或 default 精确过滤时会被显式排除。
	Namespace    string    `json:"namespace,omitempty"`
	Seq          uint64    `json:"seq"`
	Timestamp    time.Time `json:"timestamp"`
	Type         EventType `json:"type"`
	Reason       string    `json:"reason"`
	ResourceKind string    `json:"resource_kind"`
	ResourceID   string    `json:"resource_id"`
	NodeID       string    `json:"node_id,omitempty"`
	Epoch        uint64    `json:"epoch,omitempty"`
	Message      string    `json:"message"`
}

// ContainerStats 表示单次采样的容器运行时资源占用指标（CPU 百分比以 100.0 代表占满 1 个逻辑核）。
// 该结构仅经由心跳在内存中汇总展示，不写入 WAL 以避免高频指标造成写放大。
type ContainerStats struct {
	ContainerID      string    `json:"container_id"`
	NodeID           string    `json:"node_id,omitempty"`
	Epoch            uint64    `json:"epoch,omitempty"`
	CPUUsageNanos    uint64    `json:"cpu_usage_nanos"`
	CPUPercent       float64   `json:"cpu_percent"`
	MemoryBytes      int64     `json:"memory_bytes"`
	MemoryLimitBytes int64     `json:"memory_limit_bytes"`
	PidsCurrent      int64     `json:"pids_current"`
	PidsLimit        int64     `json:"pids_limit"`
	CollectedAt      time.Time `json:"collected_at"`
}

// ResourceSpec 描述节点容量或容器占用的三维计算与存储资源配额。
type ResourceSpec struct {
	CPUMillis int64 `json:"cpu_millis"`
	MemoryMB  int64 `json:"memory_mb"`
	DiskMB    int64 `json:"disk_mb"`
}

// Add 将两个 ResourceSpec 按维度相加，用于节点资源预扣与累计记账。
func (r ResourceSpec) Add(other ResourceSpec) ResourceSpec {
	return ResourceSpec{
		CPUMillis: r.CPUMillis + other.CPUMillis,
		MemoryMB:  r.MemoryMB + other.MemoryMB,
		DiskMB:    r.DiskMB + other.DiskMB,
	}
}

// Sub 从当前资源中扣减 other，并对各维度执行下溢保护（低于 0 时归零）。
// 防止因异常重复释放或历史数据修正导致节点 Allocated 出现负数，进而误放大可用容量。
func (r ResourceSpec) Sub(other ResourceSpec) ResourceSpec {
	res := ResourceSpec{
		CPUMillis: r.CPUMillis - other.CPUMillis,
		MemoryMB:  r.MemoryMB - other.MemoryMB,
		DiskMB:    r.DiskMB - other.DiskMB,
	}
	if res.CPUMillis < 0 {
		res.CPUMillis = 0
	}
	if res.MemoryMB < 0 {
		res.MemoryMB = 0
	}
	if res.DiskMB < 0 {
		res.DiskMB = 0
	}
	return res
}

// PortMapping 定义容器端口到宿主机端口的映射契约。
// HostPort == 0 表示由节点 Agent 端口池动态分配；HostPort > 0 表示静态指定并由调度器原子预留。
type PortMapping struct {
	ContainerPort int32  `json:"container_port"`
	HostPort      int32  `json:"host_port"`
	Protocol      string `json:"protocol"`
}

// Normalized 返回规范化后的端口映射副本：空协议默认补全为 "tcp"，并将协议统一转为小写。
func (p PortMapping) Normalized() PortMapping {
	proto := strings.ToLower(strings.TrimSpace(p.Protocol))
	if proto == "" {
		proto = "tcp"
	}
	return PortMapping{
		ContainerPort: p.ContainerPort,
		HostPort:      p.HostPort,
		Protocol:      proto,
	}
}

// ContainerSpec 描述用户声明的容器运行规格与调度约束。
type ContainerSpec struct {
	Image          string            `json:"image"`
	Command        []string          `json:"command,omitempty"`
	Args           []string          `json:"args,omitempty"`
	Env            map[string]string `json:"env,omitempty"`
	Resources      ResourceSpec      `json:"resources"`
	Ports          []PortMapping     `json:"ports,omitempty"`
	NodeSelector   map[string]string `json:"node_selector,omitempty"`
	RestartPolicy  RestartPolicy     `json:"restart_policy"`
	MaxRestarts    int               `json:"max_restarts"`
	LivenessProbe  *ProbeSpec        `json:"liveness_probe,omitempty"`
	ReadinessProbe *ProbeSpec        `json:"readiness_probe,omitempty"`
	Volumes        []VolumeMount     `json:"volumes,omitempty"`
	Security       *SecuritySpec     `json:"security,omitempty"`
	Labels         map[string]string `json:"labels,omitempty"`
	Affinity       *AffinitySpec     `json:"affinity,omitempty"`
	Tolerations    []Toleration      `json:"tolerations,omitempty"`
}

// Normalized 返回端口协议、健康探针、卷挂载与安全配置均已补全/规整的 ContainerSpec 副本。
// 同时克隆 Ports、Volumes 切片及探针/安全指针与内部切片，避免后续修改污染原始规格。
func (s ContainerSpec) Normalized() ContainerSpec {
	out := s
	if len(s.Ports) > 0 {
		out.Ports = make([]PortMapping, len(s.Ports))
		for i, p := range s.Ports {
			out.Ports[i] = p.Normalized()
		}
	}
	if s.LivenessProbe != nil {
		p := s.LivenessProbe.Normalized()
		out.LivenessProbe = &p
	}
	if s.ReadinessProbe != nil {
		p := s.ReadinessProbe.Normalized()
		out.ReadinessProbe = &p
	}
	if len(s.Volumes) > 0 {
		out.Volumes = make([]VolumeMount, len(s.Volumes))
		for i, v := range s.Volumes {
			out.Volumes[i] = v.Normalized()
		}
	}
	if s.Security != nil {
		sec := s.Security.Normalized()
		out.Security = &sec
	}
	// Phase 6 编排字段保持空值归一化为 nil，确保零值规格序列化与既有 SpecHash 字节级一致。
	out.Labels = cloneStringMap(s.Labels)
	out.Affinity = normalizeAffinitySpec(s.Affinity)
	if len(s.Tolerations) > 0 {
		out.Tolerations = normalizeTolerations(s.Tolerations)
	} else {
		out.Tolerations = nil
	}
	return out
}

// NodeRecord 表示控制面持久化的工作节点状态、资源账本与租约信息。
type NodeRecord struct {
	ID             string            `json:"id"`
	Address        string            `json:"address"`
	Connectivity   NodeConnectivity  `json:"connectivity"`
	Draining       bool              `json:"draining"`
	Capacity       ResourceSpec      `json:"capacity"`
	Allocated      ResourceSpec      `json:"allocated"`
	AllocatedPorts map[int32]string  `json:"allocated_ports,omitempty"`
	PortRangeStart int32             `json:"port_range_start"`
	PortRangeEnd   int32             `json:"port_range_end"`
	Labels         map[string]string `json:"labels,omitempty"`
	Taints         []Taint           `json:"taints,omitempty"`
	LeaseTTL       time.Duration     `json:"lease_ttl"`
	LastHeartbeat  time.Time         `json:"last_heartbeat"`
	LeaseExpiresAt time.Time         `json:"lease_expires_at"`
	// LeaseVersion 仅由节点租约续期、失联判定与注册刷新推进，与运维管理字段的 Version 解耦，
	// 避免高频心跳持续递增 Version 而饿死并发的 Drain/Uncordon/SetNodeTaints CAS 写。
	LeaseVersion uint64 `json:"lease_version,omitempty"`
	Version      uint64 `json:"version"`
}

// ContainerRecord 表示控制面持久化的容器完整状态与调度围栏信息。
// PlacementEpoch 在每次新调度或迁移至新节点时单调递增，用于拦截失联旧节点重连后的僵尸心跳。
type ContainerRecord struct {
	ID string `json:"id"`
	// Namespace 标记容器所属租户命名空间（不写入 ContainerSpec 以保持 SpecHash 稳定）；omitempty 兼容历史 JSON。
	Namespace string        `json:"namespace,omitempty"`
	Name      string        `json:"name,omitempty"`
	Spec      ContainerSpec `json:"spec"`
	NodeID    string        `json:"node_id,omitempty"`
	// PinnedNodeID 在带卷容器首次调度时固定为落点节点，防止节点排空/失联后跨节点漂移导致卷数据丢失。
	PinnedNodeID  string        `json:"pinned_node_id,omitempty"`
	DesiredState  DesiredState  `json:"desired_state"`
	ActualState   ActualState   `json:"actual_state"`
	AssignedPorts []PortMapping `json:"assigned_ports,omitempty"`
	// IPAddress 记录容器在运行时分得的容器 IP（CNI/网桥等），必须挂在 ContainerRecord 而非 ContainerSpec 中，
	// 以免影响 Phase 1-8 已固化的 SpecHash 幂等与 Deployment 滚动升级指纹计算。
	IPAddress          string `json:"ip_address,omitempty"`
	PlacementEpoch     uint64 `json:"placement_epoch"`
	RestartCount       int    `json:"restart_count"`
	Version            uint64 `json:"version"`
	StatusMessage      string `json:"status_message,omitempty"`
	Ready              bool   `json:"ready"`
	ProbeMessage       string `json:"probe_message,omitempty"`
	Pid                int    `json:"pid,omitempty"`
	ExitCode           int    `json:"exit_code,omitempty"`
	DeploymentID       string `json:"deployment_id,omitempty"`
	DeploymentRevision uint64 `json:"deployment_revision,omitempty"`
	DeploymentSpecHash string `json:"deployment_spec_hash,omitempty"`
	// OwnerKind/OwnerID/OwnerRevision/OwnerSpecHash/Ordinal/Hostname/ForceDeleted 仅挂在 ContainerRecord 上（附 omitempty），
	// 绝不写入 ContainerSpec，以保证 Phase 1-10 的 SpecHash 与既有 JSON 序列化字节级一致。
	OwnerKind       string     `json:"owner_kind,omitempty"`
	OwnerID         string     `json:"owner_id,omitempty"`
	OwnerRevision   uint64     `json:"owner_revision,omitempty"`
	OwnerSpecHash   string     `json:"owner_spec_hash,omitempty"`
	Ordinal         *int32     `json:"ordinal,omitempty"`
	Hostname        string     `json:"hostname,omitempty"`
	ForceDeleted    bool       `json:"force_deleted,omitempty"`
	TaintEvictAfter *time.Time `json:"taint_evict_after,omitempty"`
	// LastEvictedNodeID 与 LastEvictedAt 记录最近一次 NoExecute 污点驱逐源与时刻，
	// 供调度器在冷却窗口内软性避让以防止单污点乒乓重调度；跨状态流转保留且 omitempty 兼容历史 JSON。
	LastEvictedNodeID string     `json:"last_evicted_node_id,omitempty"`
	LastEvictedAt     *time.Time `json:"last_evicted_at,omitempty"`
	CreatedAt         time.Time  `json:"created_at"`
	UpdatedAt         time.Time  `json:"updated_at"`
}

// IdempotencyRecord 持久化创建请求的幂等键与规格指纹。
// Deleted 置为 true 作为墓碑保留，防止已彻底删除容器的延迟重试请求误触发容器“复活”。
type IdempotencyRecord struct {
	Key         string    `json:"key"`
	SpecHash    string    `json:"spec_hash"`
	ContainerID string    `json:"container_id"`
	Deleted     bool      `json:"deleted"`
	CreatedAt   time.Time `json:"created_at"`
}
