package store

import (
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

// CommandOp 定义可经单机 WAL 或 Raft 日志复制的确定性状态机操作类型。
type CommandOp string

const (
	// OpCreateContainer 创建待调度容器记录并校验/登记幂等键。
	OpCreateContainer CommandOp = "create_container"
	// OpAssignContainer 原子将容器绑定至目标节点，并预扣三维资源与静态端口。
	OpAssignContainer CommandOp = "assign_container"
	// OpUpdateContainer 在 CAS 乐观锁与双状态机校验下更新容器记录及关联节点账本。
	OpUpdateContainer CommandOp = "update_container"
	// OpFinalizeDeleteContainer 物理移除已清理容器、释放残余资源，并将关联幂等键置为墓碑。
	OpFinalizeDeleteContainer CommandOp = "finalize_delete_container"
	// OpRollbackUnscheduledContainer 无墓碑回滚未分配（Pending 且无 NodeID）的容器及其幂等键。
	OpRollbackUnscheduledContainer CommandOp = "rollback_unscheduled_container"
	// OpUpsertNode 新增或替换节点记录，自动维护单调节点版本号。
	OpUpsertNode CommandOp = "upsert_node"
	// OpUpdateNode 在 CAS 乐观锁下更新既有节点记录。
	OpUpdateNode CommandOp = "update_node"
	// OpHeartbeatNode 仅续期节点租约并推进 LeaseVersion，不修改管理版本 Version。
	OpHeartbeatNode CommandOp = "heartbeat_node"
	// OpMarkNodeUnreachable 按预期 LeaseVersion 原子判定租约过期节点失联，不修改管理版本 Version。
	OpMarkNodeUnreachable CommandOp = "mark_node_unreachable"
	// OpCreateDeployment 创建 Deployment 记录并按 "dep:" 前缀校验/登记独立命名空间幂等键。
	OpCreateDeployment CommandOp = "create_deployment"
	// OpUpdateDeployment 在 CAS 乐观锁下更新既有 Deployment 记录。
	OpUpdateDeployment CommandOp = "update_deployment"
	// OpFinalizeDeleteDeployment 在确认无残留引用容器后物理移除 Deployment 并墓碑化 "dep:" 幂等键。
	OpFinalizeDeleteDeployment CommandOp = "finalize_delete_deployment"
	// OpAppendEvent 为集群事件分配单调 Seq 并追加至有界事件账本。
	OpAppendEvent CommandOp = "append_event"
)

// Command 封装 StateEngine 执行单次确定性状态转移所需的全部输入载荷。
// 时间戳（Now）与新容器 ID 必须由调用方或 Raft Leader 在提交前生成并填入；
// StateEngine 禁止读取墙钟或随机源，以保证跨副本回放字节级一致。
type Command struct {
	Op                   CommandOp                `json:"op"`
	Now                  time.Time                `json:"now"`
	Container            *domain.ContainerRecord  `json:"container,omitempty"`
	IdempotencyKey       string                   `json:"idempotency_key,omitempty"`
	SpecHash             string                   `json:"spec_hash,omitempty"`
	ContainerID          string                   `json:"container_id,omitempty"`
	NodeID               string                   `json:"node_id,omitempty"`
	DeploymentID         string                   `json:"deployment_id,omitempty"`
	ExpectedVersion      uint64                   `json:"expected_version,omitempty"`
	ExpectedLeaseVersion *uint64                  `json:"expected_lease_version,omitempty"`
	LeaseExpiresAt       time.Time                `json:"lease_expires_at,omitempty"`
	NextContainer        *domain.ContainerRecord  `json:"next_container,omitempty"`
	Node                 *domain.NodeRecord       `json:"node,omitempty"`
	Deployment           *domain.DeploymentRecord `json:"deployment,omitempty"`
	Event                *domain.EventRecord      `json:"event,omitempty"`
}

// ApplyResult 保存单次 Command 校验或应用后的确定性输出结果。
type ApplyResult struct {
	Container  domain.ContainerRecord
	Node       domain.NodeRecord
	Deployment domain.DeploymentRecord
	Event      domain.EventRecord
	Replayed   bool
	Reclaimed  bool
}
