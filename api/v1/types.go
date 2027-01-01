package apiv1

import (
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

// 本文件定义与 api/proto/v1/provisioner.proto 一一对应的强类型 Go 消息结构体。
// 直接复用 internal/domain 的核心类型可消除冗余 DTO 转换层，并保证 JSON 线上契约与持久化字段口径一致。

// ContainerAssignment 表示控制面向节点下发的容器期望分配，包含用于脑裂围栏的 Epoch。
type ContainerAssignment struct {
	ContainerID string               `json:"container_id"`
	Epoch       uint64               `json:"epoch"`
	Spec        domain.ContainerSpec `json:"spec"`
}

// FenceStop 指示节点立即终止并清理已失效 Epoch 的僵尸容器。
type FenceStop struct {
	ContainerID string `json:"container_id"`
	Epoch       uint64 `json:"epoch"`
	Reason      string `json:"reason,omitempty"`
}

// AgentEvent 表示由节点 Agent 缓存并在下次心跳中上报的容器关键状态边沿事件。
// 通过批量缓冲并在心跳成功后确认清除，避免重启退避短于心跳周期时丢失瞬态事件。
type AgentEvent struct {
	ID          string           `json:"id"`
	Timestamp   time.Time        `json:"timestamp"`
	Type        domain.EventType `json:"type"`
	Reason      string           `json:"reason"`
	ContainerID string           `json:"container_id,omitempty"`
	Epoch       uint64           `json:"epoch,omitempty"`
	Message     string           `json:"message"`
}

// ContainerStatusReport 由节点 Agent 在心跳中上报的单个容器实时运行态快照。
// Ready 不带 omitempty，确保未就绪态 false 也能显式覆盖控制面旧快照；Stats 仅作内存态汇总，不入 WAL。
type ContainerStatusReport struct {
	ContainerID   string                 `json:"container_id"`
	Epoch         uint64                 `json:"epoch"`
	ActualState   domain.ActualState     `json:"actual_state"`
	Pid           int                    `json:"pid,omitempty"`
	ExitCode      int                    `json:"exit_code,omitempty"`
	Message       string                 `json:"message,omitempty"`
	AssignedPorts []domain.PortMapping   `json:"assigned_ports,omitempty"`
	IPAddress     string                 `json:"ip_address,omitempty"`
	Ready         bool                   `json:"ready"`
	ProbeMessage  string                 `json:"probe_message,omitempty"`
	RestartCount  int                    `json:"restart_count,omitempty"`
	Stats         *domain.ContainerStats `json:"stats,omitempty"`
}

// LogEntry 表示容器日志流中的单条结构化输出记录。
type LogEntry struct {
	Timestamp time.Time `json:"timestamp"`
	Stream    string    `json:"stream"`
	Line      string    `json:"line"`
}

// AckResp 表示 NodeAgentService 控制指令的通用受理结果。
type AckResp struct {
	Accepted bool   `json:"accepted"`
	Message  string `json:"message,omitempty"`
}

// CreateContainerReq 创建容器请求；IdempotencyKey 用于防止网络超时重试产生重复实例。
// FailFast 为 true 时，若当前无可用节点容量则直接报错返回而非停留在 Pending 等待调度。
type CreateContainerReq struct {
	IdempotencyKey string               `json:"idempotency_key,omitempty"`
	Name           string               `json:"name,omitempty"`
	Spec           domain.ContainerSpec `json:"spec"`
	FailFast       bool                 `json:"fail_fast,omitempty"`
}

// CreateContainerResp 创建容器响应；Replayed 为 true 表示命中历史幂等键并重放原结果。
type CreateContainerResp struct {
	Container domain.ContainerRecord `json:"container"`
	Replayed  bool                   `json:"replayed"`
}

// GetContainerReq 按容器 ID 查询详情请求。
type GetContainerReq struct {
	ID string `json:"id"`
}

// ContainerResp 单个容器记录响应。
type ContainerResp struct {
	Container domain.ContainerRecord `json:"container"`
}

// ListContainersReq 容器列表过滤请求；空字段表示不限制该维度。
type ListContainersReq struct {
	NodeID       string              `json:"node_id,omitempty"`
	DesiredState domain.DesiredState `json:"desired_state,omitempty"`
	ActualState  domain.ActualState  `json:"actual_state,omitempty"`
}

// ListContainersResp 容器列表响应。
type ListContainersResp struct {
	Containers []domain.ContainerRecord `json:"containers,omitempty"`
}

// StopContainerReq 停止容器请求；GracePeriodSec <= 0 时由服务端/Agent 采用默认优雅停机超时。
type StopContainerReq struct {
	ID             string `json:"id"`
	GracePeriodSec int64  `json:"grace_period_sec,omitempty"`
}

// StartContainerReq 唤醒已停止或已失败容器的请求。
type StartContainerReq struct {
	ID string `json:"id"`
}

// DeleteContainerReq 标记容器进入删除收敛流程的请求。
type DeleteContainerReq struct {
	ID string `json:"id"`
}

// StreamLogsReq 容器日志流请求，同时复用于 ControlPlaneService 与 NodeAgentService。
type StreamLogsReq struct {
	ContainerID string `json:"container_id"`
	Follow      bool   `json:"follow,omitempty"`
	Tail        int    `json:"tail,omitempty"`
}

// ListNodesReq 查询集群节点列表请求。
type ListNodesReq struct{}

// ListNodesResp 集群节点列表响应。
type ListNodesResp struct {
	Nodes []domain.NodeRecord `json:"nodes,omitempty"`
}

// DrainNodeReq 排空节点请求；Evict 为 true 时立即释放节点上运行容器并触发迁移重调度。
type DrainNodeReq struct {
	NodeID string `json:"node_id"`
	Evict  bool   `json:"evict,omitempty"`
}

// UncordonNodeReq 恢复排空节点重新接收调度的请求。
type UncordonNodeReq struct {
	NodeID string `json:"node_id"`
}

// NodeResp 单个节点状态响应。
type NodeResp struct {
	Node domain.NodeRecord `json:"node"`
}

// RegisterNodeReq 节点 Agent 向控制面注册自身容量、动态端口范围与调度标签。
type RegisterNodeReq struct {
	NodeID         string              `json:"node_id"`
	Address        string              `json:"address"`
	Capacity       domain.ResourceSpec `json:"capacity"`
	PortRangeStart int32               `json:"port_range_start"`
	PortRangeEnd   int32               `json:"port_range_end"`
	Labels         map[string]string   `json:"labels,omitempty"`
}

// RegisterNodeResp 注册响应同时下发心跳周期与租约 TTL，使节点与控制面参数保持单一真相源。
type RegisterNodeResp struct {
	Node                domain.NodeRecord `json:"node"`
	HeartbeatIntervalMs int64             `json:"heartbeat_interval_ms"`
	LeaseTTLMs          int64             `json:"lease_ttl_ms"`
}

// HeartbeatReq 节点定期心跳请求，携带当前节点所知全部容器状态上报与待确认的关键事件批次。
type HeartbeatReq struct {
	NodeID     string                  `json:"node_id"`
	Containers []ContainerStatusReport `json:"containers,omitempty"`
	Events     []AgentEvent            `json:"events,omitempty"`
}

// HeartbeatResp 心跳响应返回最新期望分配列表、需强制清理的围栏指令以及续期后的租约截止时间。
type HeartbeatResp struct {
	DesiredAssignments []ContainerAssignment `json:"desired_assignments,omitempty"`
	FenceStops         []FenceStop           `json:"fence_stops,omitempty"`
	LeaseExpiresAt     time.Time             `json:"lease_expires_at"`
}

// DeregisterNodeReq 节点优雅退出时上报下线的请求。
type DeregisterNodeReq struct {
	NodeID string `json:"node_id"`
}

// DeregisterNodeResp 节点优雅下线受理响应。
type DeregisterNodeResp struct {
	Accepted bool `json:"accepted"`
}

// DispatchReq 控制面向节点 Agent 主动下发容器分配请求。
type DispatchReq struct {
	Assignment ContainerAssignment `json:"assignment"`
}

// StopReq 控制面向节点 Agent 主动下发停止（及可选清理）容器的请求。
type StopReq struct {
	ContainerID    string `json:"container_id"`
	Epoch          uint64 `json:"epoch"`
	GracePeriodSec int64  `json:"grace_period_sec,omitempty"`
	Remove         bool   `json:"remove,omitempty"`
}

// ListEventsReq 查询或订阅集群事件的过滤参数；SinceSeq == 0 返回最新尾部窗口，> 0 用于前向游标分页。
type ListEventsReq struct {
	ResourceKind string `json:"resource_kind,omitempty"`
	ResourceID   string `json:"resource_id,omitempty"`
	NodeID       string `json:"node_id,omitempty"`
	Reason       string `json:"reason,omitempty"`
	SinceSeq     uint64 `json:"since_seq,omitempty"`
	Limit        int    `json:"limit,omitempty"`
}

// ListEventsResp 集群事件列表响应。
type ListEventsResp struct {
	Events []domain.EventRecord `json:"events,omitempty"`
}

// GetContainerStatsReq 控制面容器实时指标查询请求；空字段表示不过滤对应维度。
type GetContainerStatsReq struct {
	ContainerID string `json:"container_id,omitempty"`
	NodeID      string `json:"node_id,omitempty"`
}

// GetContainerStatsResp 控制面汇总的容器实时指标响应。
type GetContainerStatsResp struct {
	Stats []domain.ContainerStats `json:"stats,omitempty"`
}

// GetStatsReq 节点 Agent 按需实时采集容器指标请求；ContainerID 为空时返回当前节点运行中容器指标。
type GetStatsReq struct {
	ContainerID string `json:"container_id,omitempty"`
}

// GetStatsResp 节点 Agent 实时采集的容器指标响应。
type GetStatsResp struct {
	Stats []domain.ContainerStats `json:"stats,omitempty"`
}

// ExecInit 是双向流式 Exec 的握手首帧载荷，定义目标容器、命令、环境变量与终端模式。
type ExecInit struct {
	ContainerID string            `json:"container_id"`
	Command     []string          `json:"command"`
	Env         map[string]string `json:"env,omitempty"`
	WorkDir     string            `json:"work_dir,omitempty"`
	TTY         bool              `json:"tty,omitempty"`
	Rows        uint16            `json:"rows,omitempty"`
	Cols        uint16            `json:"cols,omitempty"`
}

// ExecResize 描述交互式 PTY 终端的新行列尺寸。
type ExecResize struct {
	Rows uint16 `json:"rows"`
	Cols uint16 `json:"cols"`
}

// ExecFrame 封装双向流式 Exec 的单帧消息；Data 由 JSON 编解码器自动按 base64 编解码。
// 握手约定：客户端发送的首帧必须包含非空 Init，否则服务端应立即以 InvalidArgument 终止流。
type ExecFrame struct {
	Init       *ExecInit   `json:"init,omitempty"`
	Stream     string      `json:"stream,omitempty"`
	Data       []byte      `json:"data,omitempty"`
	CloseStdin bool        `json:"close_stdin,omitempty"`
	Resize     *ExecResize `json:"resize,omitempty"`
	Exited     bool        `json:"exited,omitempty"`
	ExitCode   int32       `json:"exit_code,omitempty"`
	Error      string      `json:"error,omitempty"`
}
