package apiv1

import (
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

// 本文件定义与 api/proto/v1/provisioner.proto 一一对应的强类型 Go 消息结构体。
// 直接复用 internal/domain 的核心类型可消除冗余 DTO 转换层，并保证 JSON 线上契约与持久化字段口径一致。

// ContainerAssignment 表示控制面向节点下发的容器期望分配，包含用于脑裂围栏的 Epoch、可选命名空间与可选主机名。
type ContainerAssignment struct {
	ContainerID string               `json:"container_id"`
	Epoch       uint64               `json:"epoch"`
	Namespace   string               `json:"namespace,omitempty"`
	Hostname    string               `json:"hostname,omitempty"`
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
// Namespace 为空时保持 omitempty 兼容历史客户端，服务端按 default 命名空间归一化。
type CreateContainerReq struct {
	IdempotencyKey string               `json:"idempotency_key,omitempty"`
	Namespace      string               `json:"namespace,omitempty"`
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
	ID        string `json:"id"`
	Namespace string `json:"namespace,omitempty"`
}

// ContainerResp 单个容器记录响应。
type ContainerResp struct {
	Container domain.ContainerRecord `json:"container"`
}

// ListContainersReq 容器列表过滤请求；空字段表示不限制该维度。
type ListContainersReq struct {
	Namespace    string              `json:"namespace,omitempty"`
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
	Namespace      string `json:"namespace,omitempty"`
	GracePeriodSec int64  `json:"grace_period_sec,omitempty"`
}

// StartContainerReq 唤醒已停止或已失败容器的请求。
type StartContainerReq struct {
	ID        string `json:"id"`
	Namespace string `json:"namespace,omitempty"`
}

// DeleteContainerReq 标记容器进入删除收敛流程的请求。
type DeleteContainerReq struct {
	ID        string `json:"id"`
	Namespace string `json:"namespace,omitempty"`
}

// StreamLogsReq 容器日志流请求，同时复用于 ControlPlaneService 与 NodeAgentService。
type StreamLogsReq struct {
	ContainerID string `json:"container_id"`
	Namespace   string `json:"namespace,omitempty"`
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
// KnownServicesRevision 上报节点本地已同步的服务目录版本号，使控制面仅在目录有变更时才下发快照，避免无效全量载荷。
// DiskPressure 采用 *bool 三态语义：nil 表示旧版 Agent 未上报（控制面不改动污点），false/true 显式驱动污点解除或施加。
type HeartbeatReq struct {
	NodeID                string                  `json:"node_id"`
	Containers            []ContainerStatusReport `json:"containers,omitempty"`
	Events                []AgentEvent            `json:"events,omitempty"`
	KnownServicesRevision uint64                  `json:"known_services_revision,omitempty"`
	DiskPressure          *bool                   `json:"disk_pressure,omitempty"`
	DiskPressureNoExecute bool                    `json:"disk_pressure_no_execute,omitempty"`
}

// ServiceEndpointsSnapshot 将单个 Service 及其已计算出的就绪后端地址与 EndpointsVersion 打包，
// 保证节点数据面（ClusterIP NAT/代理）与本机 DNS 在单次心跳内原子接收一致的服务视图。
type ServiceEndpointsSnapshot struct {
	Service          domain.ServiceRecord     `json:"service"`
	ReadyAddresses   []domain.EndpointAddress `json:"ready_addresses"`
	EndpointsVersion uint64                   `json:"endpoints_version"`
}

// HeartbeatResp 心跳响应返回最新期望分配列表、需强制清理的围栏指令以及续期后的租约截止时间。
// 当服务端服务目录版本高于节点 KnownServicesRevision 时，随本次响应下发 ServicesRevision 与全量 ClusterServices 快照；
// 若版本未变化则省略 ClusterServices（omitempty），将稳态心跳带宽开销降至最低。
type HeartbeatResp struct {
	DesiredAssignments []ContainerAssignment      `json:"desired_assignments,omitempty"`
	FenceStops         []FenceStop                `json:"fence_stops,omitempty"`
	LeaseExpiresAt     time.Time                  `json:"lease_expires_at"`
	ServicesRevision   uint64                     `json:"services_revision,omitempty"`
	ClusterServices    []ServiceEndpointsSnapshot `json:"cluster_services,omitempty"`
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
	Namespace    string `json:"namespace,omitempty"`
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
	Namespace   string `json:"namespace,omitempty"`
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
	Namespace   string            `json:"namespace,omitempty"`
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

// RaftLogEntry 表示 Raft 复制日志中的单条记录；Data 按 JSON base64 编解码以无损承载任意二进制载荷。
type RaftLogEntry struct {
	Index uint64 `json:"index"`
	Term  uint64 `json:"term"`
	Type  string `json:"type"`
	Data  []byte `json:"data,omitempty"`
}

// RequestVoteReq 用于选举拉票；PreVote 为 true 时接收方不得修改本地 CurrentTerm 或 VotedFor，防止孤立节点抬高集群任期。
type RequestVoteReq struct {
	Term         uint64 `json:"term"`
	CandidateID  string `json:"candidate_id"`
	LastLogIndex uint64 `json:"last_log_index"`
	LastLogTerm  uint64 `json:"last_log_term"`
	PreVote      bool   `json:"pre_vote,omitempty"`
}

// RequestVoteResp 返回接收方当前任期与投票决定；VoteGranted 不带 omitempty 以显式序列化 false。
type RequestVoteResp struct {
	Term        uint64 `json:"term"`
	VoteGranted bool   `json:"vote_granted"`
}

// AppendEntriesReq 同时承载心跳（Entries 为空）与增量日志复制请求。
type AppendEntriesReq struct {
	Term         uint64         `json:"term"`
	LeaderID     string         `json:"leader_id"`
	PrevLogIndex uint64         `json:"prev_log_index"`
	PrevLogTerm  uint64         `json:"prev_log_term"`
	Entries      []RaftLogEntry `json:"entries,omitempty"`
	LeaderCommit uint64         `json:"leader_commit"`
}

// AppendEntriesResp 在匹配失败时携带 ConflictTerm 与 ConflictIndex，供 Leader 按任期整段快速回退而非逐条退回。
type AppendEntriesResp struct {
	Term          uint64 `json:"term"`
	Success       bool   `json:"success"`
	ConflictTerm  uint64 `json:"conflict_term,omitempty"`
	ConflictIndex uint64 `json:"conflict_index,omitempty"`
}

// InstallSnapshotReq 采用分段 Unary RPC 传输状态机快照，便于逐片超时与重试且避免长流泄漏。
// Done 不带 omitempty，确保非末片 false 语义明确；Peers 用于随快照携带成员配置以避免恢复后拓扑漂移。
type InstallSnapshotReq struct {
	Term              uint64           `json:"term"`
	LeaderID          string           `json:"leader_id"`
	LastIncludedIndex uint64           `json:"last_included_index"`
	LastIncludedTerm  uint64           `json:"last_included_term"`
	Offset            uint64           `json:"offset"`
	Data              []byte           `json:"data,omitempty"`
	Done              bool             `json:"done"`
	Peers             []RaftPeerStatus `json:"peers,omitempty"`
}

// InstallSnapshotResp 返回接收方当前任期与分片受理结果；Accepted 不带 omitempty。
type InstallSnapshotResp struct {
	Term     uint64 `json:"term"`
	Accepted bool   `json:"accepted"`
}

// RaftPeerStatus 描述单个 Raft 集群成员在当前节点视角下的复制水位与心跳健康状态。
type RaftPeerStatus struct {
	ID         string    `json:"id"`
	Address    string    `json:"address"`
	MatchIndex uint64    `json:"match_index,omitempty"`
	NextIndex  uint64    `json:"next_index,omitempty"`
	LastAckAt  time.Time `json:"last_ack_at,omitempty"`
	Healthy    bool      `json:"healthy"`
}

// ClusterStatusReq 查询控制面节点当前的 Raft 角色、日志进度与成员健康摘要。
type ClusterStatusReq struct{}

// ClusterStatusResp 返回单节点或集群模式下的 Raft 运行态快照；数值水位不带 omitempty 以便客户端区分零值。
type ClusterStatusResp struct {
	NodeID        string           `json:"node_id"`
	Role          string           `json:"role"`
	Term          uint64           `json:"term"`
	LeaderID      string           `json:"leader_id,omitempty"`
	LeaderAddr    string           `json:"leader_addr,omitempty"`
	CommitIndex   uint64           `json:"commit_index"`
	AppliedIndex  uint64           `json:"applied_index"`
	LastLogIndex  uint64           `json:"last_log_index"`
	SnapshotIndex uint64           `json:"snapshot_index"`
	Peers         []RaftPeerStatus `json:"peers,omitempty"`
}

// AddClusterMemberReq 请求控制面 Leader 将指定节点加入 Raft 成员配置。
type AddClusterMemberReq struct {
	NodeID  string `json:"node_id"`
	Address string `json:"address"`
}

// RemoveClusterMemberReq 请求控制面 Leader 将指定节点移出 Raft 成员配置。
type RemoveClusterMemberReq struct {
	NodeID string `json:"node_id"`
}

// SetNodeTaintsReq 原子更新节点污点集合；服务端按“先 Remove 后 Upsert”语义执行。
// Remove 中 Effect 为空表示清除该 Key 下的全部污点，否则精确匹配 (Key, Effect)。
type SetNodeTaintsReq struct {
	NodeID          string         `json:"node_id"`
	Upsert          []domain.Taint `json:"upsert,omitempty"`
	Remove          []domain.Taint `json:"remove,omitempty"`
	ExpectedVersion uint64         `json:"expected_version,omitempty"`
}

// CreateDeploymentReq 创建多副本 Deployment 请求；IdempotencyKey 非空时允许 LeaderPool 在 Unavailable 下安全重试。
// Replicas 不带 omitempty，确保显式传入 0 也能完整上送服务端校验。
type CreateDeploymentReq struct {
	IdempotencyKey       string                    `json:"idempotency_key,omitempty"`
	Namespace            string                    `json:"namespace,omitempty"`
	Name                 string                    `json:"name"`
	Replicas             int32                     `json:"replicas"`
	Strategy             domain.DeploymentStrategy `json:"strategy"`
	RevisionHistoryLimit int32                     `json:"revision_history_limit,omitempty"`
	Template             domain.ContainerSpec      `json:"template"`
}

// DeploymentResp 返回单个 Deployment 记录；Replayed 不带 omitempty 以对齐 CreateContainerResp 显式表达 false 语义。
type DeploymentResp struct {
	Deployment domain.DeploymentRecord `json:"deployment"`
	Replayed   bool                    `json:"replayed"`
}

// GetDeploymentReq 查询单个 Deployment 详情；服务端优先按 ID 匹配，未命中时支持回退按 Name 查找。
type GetDeploymentReq struct {
	ID        string `json:"id"`
	Namespace string `json:"namespace,omitempty"`
}

// ListDeploymentsReq 查询集群全部 Deployment 列表请求；Namespace 非空时按租户过滤。
type ListDeploymentsReq struct {
	Namespace string `json:"namespace,omitempty"`
}

// ListDeploymentsResp 返回集群 Deployment 列表。
type ListDeploymentsResp struct {
	Deployments []domain.DeploymentRecord `json:"deployments,omitempty"`
}

// UpdateDeploymentReq 更新 Deployment 模板或发布策略；Strategy 为 nil 表示保留现有策略不变。
// ExpectedVersion > 0 时启用 CAS 版本锁，此时 LeaderPool 可在 Unavailable 后安全重试而不会重复递增 Revision。
type UpdateDeploymentReq struct {
	ID                   string                     `json:"id"`
	Namespace            string                     `json:"namespace,omitempty"`
	Template             domain.ContainerSpec       `json:"template"`
	Strategy             *domain.DeploymentStrategy `json:"strategy,omitempty"`
	RevisionHistoryLimit int32                      `json:"revision_history_limit,omitempty"`
	ChangeReason         string                     `json:"change_reason,omitempty"`
	ExpectedVersion      uint64                     `json:"expected_version,omitempty"`
}

// ScaleDeploymentReq 调整 Deployment 期望副本数；Replicas 不带 omitempty 以支持缩容到 0。
type ScaleDeploymentReq struct {
	ID        string `json:"id"`
	Namespace string `json:"namespace,omitempty"`
	Replicas  int32  `json:"replicas"`
}

// RollbackDeploymentReq 将 Deployment 回滚至指定历史 Revision（为 0 时由服务端回退至上一修订）。
// ExpectedVersion > 0 时启用 CAS 版本锁，避免重试导致连环回滚。
type RollbackDeploymentReq struct {
	ID              string `json:"id"`
	Namespace       string `json:"namespace,omitempty"`
	Revision        uint64 `json:"revision,omitempty"`
	ExpectedVersion uint64 `json:"expected_version,omitempty"`
}

// PauseDeploymentReq 暂停 Deployment 滚动替换与扩缩容对账。
type PauseDeploymentReq struct {
	ID        string `json:"id"`
	Namespace string `json:"namespace,omitempty"`
}

// ResumeDeploymentReq 恢复 Deployment 继续对账收敛。
type ResumeDeploymentReq struct {
	ID        string `json:"id"`
	Namespace string `json:"namespace,omitempty"`
}

// DeleteDeploymentReq 标记 Deployment 进入级联删除收敛流程。
type DeleteDeploymentReq struct {
	ID        string `json:"id"`
	Namespace string `json:"namespace,omitempty"`
}

// CreateNamespaceReq 创建多租户命名空间及可选硬配额；IdempotencyKey 非空时允许 LeaderPool 安全重试。
type CreateNamespaceReq struct {
	IdempotencyKey string                    `json:"idempotency_key,omitempty"`
	Name           string                    `json:"name"`
	Labels         map[string]string         `json:"labels,omitempty"`
	HardQuota      *domain.ResourceQuotaSpec `json:"hard_quota,omitempty"`
}

// NamespaceResp 返回单个命名空间记录；Replayed 不带 omitempty 以显式区分首次创建与幂等重放。
type NamespaceResp struct {
	Namespace domain.NamespaceRecord `json:"namespace"`
	Replayed  bool                   `json:"replayed"`
}

// GetNamespaceReq 按名称查询命名空间详情。
type GetNamespaceReq struct {
	Name string `json:"name"`
}

// ListNamespacesReq 查询全部命名空间列表。
type ListNamespacesReq struct{}

// ListNamespacesResp 返回命名空间列表。
type ListNamespacesResp struct {
	Namespaces []domain.NamespaceRecord `json:"namespaces,omitempty"`
}

// UpdateNamespaceQuotaReq 更新命名空间标签与硬配额；ExpectedVersion > 0 时启用 CAS 版本校验。
type UpdateNamespaceQuotaReq struct {
	Name            string                    `json:"name"`
	Labels          map[string]string         `json:"labels,omitempty"`
	HardQuota       *domain.ResourceQuotaSpec `json:"hard_quota,omitempty"`
	ExpectedVersion uint64                    `json:"expected_version,omitempty"`
}

// DeleteNamespaceReq 标记命名空间进入 Deleting 状态，由服务端阻止新工作负载并推进清理。
type DeleteNamespaceReq struct {
	Name string `json:"name"`
}

// ApplyRoleReq 幂等创建或更新 Role/ClusterRole；ExpectedVersion > 0 时由服务端校验 CAS 版本避免并发覆盖。
type ApplyRoleReq struct {
	Role            domain.RoleRecord `json:"role"`
	ExpectedVersion uint64            `json:"expected_version,omitempty"`
}

// RoleResp 返回单个 Role 或 ClusterRole 记录。
type RoleResp struct {
	Role domain.RoleRecord `json:"role"`
}

// GetRoleReq 查询指定 Role 或 ClusterRole；IsClusterRole 为 true 时 Namespace 应为空。
type GetRoleReq struct {
	ID            string `json:"id"`
	Namespace     string `json:"namespace,omitempty"`
	IsClusterRole bool   `json:"is_cluster_role,omitempty"`
}

// ListRolesReq 列出命名空间级角色，IncludeCluster 为 true 时一并返回 ClusterRole。
type ListRolesReq struct {
	Namespace      string `json:"namespace,omitempty"`
	IncludeCluster bool   `json:"include_cluster,omitempty"`
}

// ListRolesResp 返回角色列表。
type ListRolesResp struct {
	Roles []domain.RoleRecord `json:"roles,omitempty"`
}

// DeleteRoleReq 删除指定 Role 或 ClusterRole。
type DeleteRoleReq struct {
	ID            string `json:"id"`
	Namespace     string `json:"namespace,omitempty"`
	IsClusterRole bool   `json:"is_cluster_role,omitempty"`
}

// ApplyRoleBindingReq 幂等创建或更新 RoleBinding/ClusterRoleBinding；ExpectedVersion > 0 时启用 CAS 版本校验。
type ApplyRoleBindingReq struct {
	RoleBinding     domain.RoleBindingRecord `json:"role_binding"`
	ExpectedVersion uint64                   `json:"expected_version,omitempty"`
}

// RoleBindingResp 返回单个角色绑定记录。
type RoleBindingResp struct {
	RoleBinding domain.RoleBindingRecord `json:"role_binding"`
}

// GetRoleBindingReq 查询指定 RoleBinding 或 ClusterRoleBinding。
type GetRoleBindingReq struct {
	ID               string `json:"id"`
	Namespace        string `json:"namespace,omitempty"`
	IsClusterBinding bool   `json:"is_cluster_binding,omitempty"`
}

// ListRoleBindingsReq 列出命名空间级绑定，IncludeCluster 为 true 时一并返回 ClusterRoleBinding。
type ListRoleBindingsReq struct {
	Namespace      string `json:"namespace,omitempty"`
	IncludeCluster bool   `json:"include_cluster,omitempty"`
}

// ListRoleBindingsResp 返回角色绑定列表。
type ListRoleBindingsResp struct {
	RoleBindings []domain.RoleBindingRecord `json:"role_bindings,omitempty"`
}

// DeleteRoleBindingReq 删除指定 RoleBinding 或 ClusterRoleBinding。
type DeleteRoleBindingReq struct {
	ID               string `json:"id"`
	Namespace        string `json:"namespace,omitempty"`
	IsClusterBinding bool   `json:"is_cluster_binding,omitempty"`
}

// CreateServiceReq 创建 Service 请求；IdempotencyKey 非空时允许 LeaderPool 在 Unavailable 下安全重试，
// 防止网络超时重试在旧 Leader 已提交后造成重复 ClusterIP 分配或冲突。
// ClusterIP 为空时由控制面从 ServiceCIDR 自动分配，显式传入 "None" 则创建 Headless Service。
type CreateServiceReq struct {
	IdempotencyKey  string               `json:"idempotency_key,omitempty"`
	Namespace       string               `json:"namespace,omitempty"`
	Name            string               `json:"name"`
	ClusterIP       string               `json:"cluster_ip,omitempty"`
	Ports           []domain.ServicePort `json:"ports"`
	Selector        map[string]string    `json:"selector,omitempty"`
	SessionAffinity string               `json:"session_affinity,omitempty"`
}

// ServiceResp 返回单个 Service 记录；Replayed 不带 omitempty，以显式区分首次创建与幂等重放。
type ServiceResp struct {
	Service  domain.ServiceRecord `json:"service"`
	Replayed bool                 `json:"replayed"`
}

// GetServiceReq 按 ID 或 Name 查询单个 Service 详情；Namespace 为空时按 default 归一化。
type GetServiceReq struct {
	Namespace string `json:"namespace,omitempty"`
	ID        string `json:"id"`
}

// ListServicesReq 查询 Service 列表请求；Namespace 非空时按租户过滤，为空时按服务端约定范围查询。
type ListServicesReq struct {
	Namespace string `json:"namespace,omitempty"`
}

// ListServicesResp 返回 Service 列表。
type ListServicesResp struct {
	Services []domain.ServiceRecord `json:"services,omitempty"`
}

// UpdateServiceReq 更新 Service 端口、标签选择器或会话亲和性配置；
// ExpectedVersion > 0 时启用 CAS 版本锁，此时 LeaderPool 可在 Unavailable 后安全重试而不会覆盖并发变更。
// Selector 不带 omitempty：nil 会序列化为 JSON null（控制面视为保留原选择器），
// 而显式空 map{} 会序列化为 JSON {}（触发清空既有选择器语义，避免被 omitempty 静默剥离）。
type UpdateServiceReq struct {
	Namespace       string               `json:"namespace,omitempty"`
	ID              string               `json:"id"`
	Ports           []domain.ServicePort `json:"ports,omitempty"`
	Selector        map[string]string    `json:"selector"`
	SessionAffinity string               `json:"session_affinity,omitempty"`
	ExpectedVersion uint64               `json:"expected_version,omitempty"`
}

// DeleteServiceReq 标记 Service 进入删除收敛流程，释放 ClusterIP 并从数据面/DNS 移除路由。
type DeleteServiceReq struct {
	Namespace string `json:"namespace,omitempty"`
	ID        string `json:"id"`
}

// GetEndpointsReq 按 Service ID（或 Name）查询其当前对账出的后端端点快照。
type GetEndpointsReq struct {
	Namespace string `json:"namespace,omitempty"`
	ServiceID string `json:"service_id"`
}

// EndpointsResp 返回单个 Service 对应的 EndpointsRecord 快照。
type EndpointsResp struct {
	Endpoints domain.EndpointsRecord `json:"endpoints"`
}

// CreateHPAReq 创建 HPA 请求；携带非空 IdempotencyKey 时允许 LeaderPool 安全切主重试。
type CreateHPAReq struct {
	IdempotencyKey       string `json:"idempotency_key,omitempty"`
	Namespace            string `json:"namespace,omitempty"`
	Name                 string `json:"name"`
	TargetDeployment     string `json:"target_deployment"`
	MinReplicas          int32  `json:"min_replicas"`
	MaxReplicas          int32  `json:"max_replicas"`
	TargetCPUPercent     int32  `json:"target_cpu_percent,omitempty"`
	TargetMemPercent     int32  `json:"target_mem_percent,omitempty"`
	ScaleUpCooldownSec   int32  `json:"scale_up_cooldown_sec,omitempty"`
	ScaleDownCooldownSec int32  `json:"scale_down_cooldown_sec,omitempty"`
}

// HPAResp 返回单个 HPA 记录；Replayed 不带 omitempty 显式区分首次创建与幂等重放。
type HPAResp struct {
	HPA      domain.HPARecord `json:"hpa"`
	Replayed bool             `json:"replayed"`
}

type GetHPAReq struct {
	Namespace string `json:"namespace,omitempty"`
	ID        string `json:"id"`
}

type ListHPAsReq struct {
	Namespace string `json:"namespace,omitempty"`
}

type ListHPAsResp struct {
	HPAs []domain.HPARecord `json:"hpas,omitempty"`
}

// UpdateHPAReq 更新 HPA 目标阈值与扩缩容边界；ExpectedVersion > 0 时启用 CAS 锁并允许故障转移重试。
type UpdateHPAReq struct {
	Namespace            string `json:"namespace,omitempty"`
	ID                   string `json:"id"`
	MinReplicas          int32  `json:"min_replicas"`
	MaxReplicas          int32  `json:"max_replicas"`
	TargetCPUPercent     int32  `json:"target_cpu_percent"`
	TargetMemPercent     int32  `json:"target_mem_percent"`
	ScaleUpCooldownSec   int32  `json:"scale_up_cooldown_sec"`
	ScaleDownCooldownSec int32  `json:"scale_down_cooldown_sec"`
	ExpectedVersion      uint64 `json:"expected_version,omitempty"`
}

type DeleteHPAReq struct {
	Namespace string `json:"namespace,omitempty"`
	ID        string `json:"id"`
}

// CreateDaemonSetReq 创建 DaemonSet 请求；携带非空 IdempotencyKey 时允许 LeaderPool 安全切主重试。
type CreateDaemonSetReq struct {
	IdempotencyKey string               `json:"idempotency_key,omitempty"`
	Namespace      string               `json:"namespace,omitempty"`
	Name           string               `json:"name"`
	Template       domain.ContainerSpec `json:"template"`
}

type DaemonSetResp struct {
	DaemonSet domain.DaemonSetRecord `json:"daemon_set"`
	Replayed  bool                   `json:"replayed"`
}

type GetDaemonSetReq struct {
	Namespace string `json:"namespace,omitempty"`
	ID        string `json:"id"`
}

type ListDaemonSetsReq struct {
	Namespace string `json:"namespace,omitempty"`
}

type ListDaemonSetsResp struct {
	DaemonSets []domain.DaemonSetRecord `json:"daemon_sets,omitempty"`
}

// UpdateDaemonSetReq 更新 DaemonSet 模板并触发滚动替换；ExpectedVersion > 0 时允许切主重试。
type UpdateDaemonSetReq struct {
	Namespace       string               `json:"namespace,omitempty"`
	ID              string               `json:"id"`
	Template        domain.ContainerSpec `json:"template"`
	ExpectedVersion uint64               `json:"expected_version,omitempty"`
}

type DeleteDaemonSetReq struct {
	Namespace string `json:"namespace,omitempty"`
	ID        string `json:"id"`
}

// CreateJobReq 创建一次性批处理 Job 请求；BackoffLimit 采用指针以区分未填（默认 6）与显式传入 0。
type CreateJobReq struct {
	IdempotencyKey string               `json:"idempotency_key,omitempty"`
	Namespace      string               `json:"namespace,omitempty"`
	Name           string               `json:"name"`
	Completions    int32                `json:"completions,omitempty"`
	Parallelism    int32                `json:"parallelism,omitempty"`
	BackoffLimit   *int32               `json:"backoff_limit,omitempty"`
	Template       domain.ContainerSpec `json:"template"`
}

type JobResp struct {
	Job      domain.JobRecord `json:"job"`
	Replayed bool             `json:"replayed"`
}

type GetJobReq struct {
	Namespace string `json:"namespace,omitempty"`
	ID        string `json:"id"`
}

type ListJobsReq struct {
	Namespace string `json:"namespace,omitempty"`
	CronJobID string `json:"cron_job_id,omitempty"`
}

type ListJobsResp struct {
	Jobs []domain.JobRecord `json:"jobs,omitempty"`
}

type DeleteJobReq struct {
	Namespace string `json:"namespace,omitempty"`
	ID        string `json:"id"`
}

// CreateCronJobReq 创建 CronJob 请求；携带非空 IdempotencyKey 时允许 LeaderPool 安全切主重试。
type CreateCronJobReq struct {
	IdempotencyKey    string                   `json:"idempotency_key,omitempty"`
	Namespace         string                   `json:"namespace,omitempty"`
	Name              string                   `json:"name"`
	Schedule          string                   `json:"schedule"`
	ConcurrencyPolicy domain.ConcurrencyPolicy `json:"concurrency_policy,omitempty"`
	Suspend           bool                     `json:"suspend,omitempty"`
	JobTemplate       domain.JobSpec           `json:"job_template"`
}

type CronJobResp struct {
	CronJob  domain.CronJobRecord `json:"cron_job"`
	Replayed bool                 `json:"replayed"`
}

type GetCronJobReq struct {
	Namespace string `json:"namespace,omitempty"`
	ID        string `json:"id"`
}

type ListCronJobsReq struct {
	Namespace string `json:"namespace,omitempty"`
}

type ListCronJobsResp struct {
	CronJobs []domain.CronJobRecord `json:"cron_jobs,omitempty"`
}

// UpdateCronJobReq 更新 CronJob 调度表达式、策略或模板；ExpectedVersion > 0 时允许故障转移重试。
type UpdateCronJobReq struct {
	Namespace         string                   `json:"namespace,omitempty"`
	ID                string                   `json:"id"`
	Schedule          string                   `json:"schedule,omitempty"`
	ConcurrencyPolicy domain.ConcurrencyPolicy `json:"concurrency_policy,omitempty"`
	Suspend           *bool                    `json:"suspend,omitempty"`
	JobTemplate       *domain.JobSpec          `json:"job_template,omitempty"`
	ExpectedVersion   uint64                   `json:"expected_version,omitempty"`
}

// SuspendCronJobReq 幂等切换 CronJob 暂停态；Suspend 不带 omitempty 以明确表达恢复 false。
type SuspendCronJobReq struct {
	Namespace string `json:"namespace,omitempty"`
	ID        string `json:"id"`
	Suspend   bool   `json:"suspend"`
}

// TriggerCronJobReq 手工立即触发一次 CronJob 子任务；仅当携带 IdempotencyKey 时允许切主重试。
type TriggerCronJobReq struct {
	IdempotencyKey string `json:"idempotency_key,omitempty"`
	Namespace      string `json:"namespace,omitempty"`
	ID             string `json:"id"`
}

type DeleteCronJobReq struct {
	Namespace string `json:"namespace,omitempty"`
	ID        string `json:"id"`
}

// CreateStatefulSetReq 创建 StatefulSet 请求；Replicas 不带 omitempty 以支持零副本预创建。
type CreateStatefulSetReq struct {
	IdempotencyKey       string                       `json:"idempotency_key,omitempty"`
	Namespace            string                       `json:"namespace,omitempty"`
	Name                 string                       `json:"name"`
	ServiceName          string                       `json:"service_name,omitempty"`
	Replicas             int32                        `json:"replicas"`
	PodManagementPolicy  domain.PodManagementPolicy   `json:"pod_management_policy,omitempty"`
	Template             domain.ContainerSpec         `json:"template"`
	VolumeClaimTemplates []domain.VolumeClaimTemplate `json:"volume_claim_templates,omitempty"`
}

type StatefulSetResp struct {
	StatefulSet domain.StatefulSetRecord `json:"stateful_set"`
	Replayed    bool                     `json:"replayed"`
}

type GetStatefulSetReq struct {
	Namespace string `json:"namespace,omitempty"`
	ID        string `json:"id"`
}

type ListStatefulSetsReq struct {
	Namespace string `json:"namespace,omitempty"`
}

type ListStatefulSetsResp struct {
	StatefulSets []domain.StatefulSetRecord `json:"stateful_sets,omitempty"`
}

// UpdateStatefulSetReq 更新 StatefulSet 副本数、策略或模板；ExpectedVersion > 0 时允许切主重试。
type UpdateStatefulSetReq struct {
	Namespace           string                     `json:"namespace,omitempty"`
	ID                  string                     `json:"id"`
	Replicas            *int32                     `json:"replicas,omitempty"`
	PodManagementPolicy domain.PodManagementPolicy `json:"pod_management_policy,omitempty"`
	Template            *domain.ContainerSpec      `json:"template,omitempty"`
	ExpectedVersion     uint64                     `json:"expected_version,omitempty"`
}

// ScaleStatefulSetReq 调整 StatefulSet 期望副本数（幂等绝对目标值）；Replicas 不带 omitempty 以支持缩容到 0。
type ScaleStatefulSetReq struct {
	Namespace string `json:"namespace,omitempty"`
	ID        string `json:"id"`
	Replicas  int32  `json:"replicas"`
}

// ForceDeleteStatefulSetPodReq 显式强制删除失联节点上的有状态副本槽位；Ordinal 不带 omitempty 支持序号 0。
type ForceDeleteStatefulSetPodReq struct {
	Namespace string `json:"namespace,omitempty"`
	ID        string `json:"id"`
	Ordinal   int32  `json:"ordinal"`
}

type DeleteStatefulSetReq struct {
	Namespace string `json:"namespace,omitempty"`
	ID        string `json:"id"`
}
