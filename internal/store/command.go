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
	// OpUpsertNamespace 创建新的租户命名空间并按 "ns::" 前缀校验/登记持久化幂等键（名称已存在时返回 ErrDuplicateName）。
	OpUpsertNamespace CommandOp = "upsert_namespace"
	// OpUpdateNamespace 在 CAS 乐观锁下更新既有命名空间的标签、配额或删除状态。
	OpUpdateNamespace CommandOp = "update_namespace"
	// OpFinalizeDeleteNamespace 在确认无残留容器与 Deployment 后物理移除非 default 命名空间、局部 RBAC 并墓碑化 "ns::" 幂等键。
	OpFinalizeDeleteNamespace CommandOp = "finalize_delete_namespace"
	// OpApplyRole 按 (isCluster, namespace, name) 或 ID 幂等新增/更新 Role 或 ClusterRole（ExpectedVersion > 0 时原子校验版本）。
	OpApplyRole CommandOp = "apply_role"
	// OpDeleteRole 按 ID 删除指定 Role 或 ClusterRole。
	OpDeleteRole CommandOp = "delete_role"
	// OpApplyRoleBinding 按 (isCluster, namespace, name) 或 ID 幂等新增/更新 RoleBinding 或 ClusterRoleBinding（ExpectedVersion > 0 时原子校验版本）。
	OpApplyRoleBinding CommandOp = "apply_role_binding"
	// OpDeleteRoleBinding 按 ID 删除指定 RoleBinding 或 ClusterRoleBinding。
	OpDeleteRoleBinding CommandOp = "delete_role_binding"
	// OpCreateService 创建 Service、按确定性 IPAM 分配/校验 ClusterIP，并按 "svc:" 前缀登记幂等键。
	OpCreateService CommandOp = "create_service"
	// OpUpdateService 在 CAS 乐观锁与 Name/Namespace/ClusterIP 不可变守卫下更新 Service 记录。
	OpUpdateService CommandOp = "update_service"
	// OpFinalizeDeleteService 物理移除 Service、释放 ClusterIP、级联清除 Endpoints 并墓碑化 "svc:" 幂等键。
	OpFinalizeDeleteService CommandOp = "finalize_delete_service"
	// OpUpsertEndpoints 在所属 Service 存在且 CAS（ExpectedVersion > 0）匹配时覆盖更新 Endpoints 记录。
	OpUpsertEndpoints CommandOp = "upsert_endpoints"
	// OpCreateHPA 创建 HPA 记录并按 "hpa:" 前缀校验/登记幂等键。
	OpCreateHPA CommandOp = "create_hpa"
	// OpUpdateHPA 在 CAS 乐观锁下更新 HPA 策略或控制面观测状态。
	OpUpdateHPA CommandOp = "update_hpa"
	// OpFinalizeDeleteHPA 物理移除 HPA 并墓碑化 "hpa:" 幂等键。
	OpFinalizeDeleteHPA CommandOp = "finalize_delete_hpa"
	// OpCreateDaemonSet 创建 DaemonSet 记录并按 "ds:" 前缀校验/登记幂等键。
	OpCreateDaemonSet CommandOp = "create_daemonset"
	// OpUpdateDaemonSet 在 CAS 乐观锁下更新 DaemonSet 模板或观测状态。
	OpUpdateDaemonSet CommandOp = "update_daemonset"
	// OpFinalizeDeleteDaemonSet 在确认无残留归属容器后物理移除 DaemonSet 并墓碑化 "ds:" 幂等键。
	OpFinalizeDeleteDaemonSet CommandOp = "finalize_delete_daemonset"
	// OpCreateJob 创建 Job 记录并按 "job:" 前缀校验/登记幂等键。
	OpCreateJob CommandOp = "create_job"
	// OpUpdateJob 在 CAS 乐观锁下更新 Job 状态计数或删除标记。
	OpUpdateJob CommandOp = "update_job"
	// OpFinalizeDeleteJob 在确认无残留归属容器后物理移除 Job 并墓碑化 "job:" 幂等键。
	OpFinalizeDeleteJob CommandOp = "finalize_delete_job"
	// OpCreateCronJob 创建 CronJob 记录并按 "cj:" 前缀校验/登记幂等键。
	OpCreateCronJob CommandOp = "create_cronjob"
	// OpUpdateCronJob 在 CAS 乐观锁下更新 CronJob 调度表达式、暂停标记或模板。
	OpUpdateCronJob CommandOp = "update_cronjob"
	// OpFinalizeDeleteCronJob 在确认无残留子 Job 后物理移除 CronJob 并墓碑化 "cj:" 幂等键。
	OpFinalizeDeleteCronJob CommandOp = "finalize_delete_cronjob"
	// OpScheduleCronJobRun 在单帧 WAL/Raft 条目内原子执行 CronJob 槽位校验、并发策略处置、Job 创建与 LastScheduleTime 推进。
	OpScheduleCronJobRun CommandOp = "schedule_cronjob_run"
	// OpCreateStatefulSet 创建 StatefulSet 记录并按 "sts:" 前缀校验/登记幂等键。
	OpCreateStatefulSet CommandOp = "create_statefulset"
	// OpUpdateStatefulSet 在 CAS 乐观锁下更新 StatefulSet 副本数、模板或观测状态。
	OpUpdateStatefulSet CommandOp = "update_statefulset"
	// OpFinalizeDeleteStatefulSet 在确认无残留归属容器后物理移除 StatefulSet 并墓碑化 "sts:" 幂等键。
	OpFinalizeDeleteStatefulSet CommandOp = "finalize_delete_statefulset"
	// OpAppendEvent 为集群事件分配单调 Seq 并追加至有界事件账本。
	OpAppendEvent CommandOp = "append_event"
)

// Command 封装 StateEngine 执行单次确定性状态转移所需的全部输入载荷。
// 时间戳（Now）与新容器 ID 必须由调用方或 Raft Leader 在提交前生成并填入；
// StateEngine 禁止读取墙钟或随机源，以保证跨副本回放字节级一致。
type Command struct {
	Op                   CommandOp                 `json:"op"`
	Now                  time.Time                 `json:"now"`
	Container            *domain.ContainerRecord   `json:"container,omitempty"`
	IdempotencyKey       string                    `json:"idempotency_key,omitempty"`
	SpecHash             string                    `json:"spec_hash,omitempty"`
	ContainerID          string                    `json:"container_id,omitempty"`
	NodeID               string                    `json:"node_id,omitempty"`
	DeploymentID         string                    `json:"deployment_id,omitempty"`
	ExpectedVersion      uint64                    `json:"expected_version,omitempty"`
	ExpectedLeaseVersion *uint64                   `json:"expected_lease_version,omitempty"`
	LeaseExpiresAt       time.Time                 `json:"lease_expires_at,omitempty"`
	NextContainer        *domain.ContainerRecord   `json:"next_container,omitempty"`
	Node                 *domain.NodeRecord        `json:"node,omitempty"`
	Deployment           *domain.DeploymentRecord  `json:"deployment,omitempty"`
	Namespace            *domain.NamespaceRecord   `json:"namespace,omitempty"`
	DeleteNamespaceName  string                    `json:"delete_namespace_name,omitempty"`
	Role                 *domain.RoleRecord        `json:"role,omitempty"`
	DeleteRoleID         string                    `json:"delete_role_id,omitempty"`
	RoleBinding          *domain.RoleBindingRecord `json:"role_binding,omitempty"`
	DeleteRoleBindingID  string                    `json:"delete_role_binding_id,omitempty"`
	Service              *domain.ServiceRecord     `json:"service,omitempty"`
	ServiceID            string                    `json:"service_id,omitempty"`
	Endpoints            *domain.EndpointsRecord   `json:"endpoints,omitempty"`
	HPA                  *domain.HPARecord         `json:"hpa,omitempty"`
	HPAID                string                    `json:"hpa_id,omitempty"`
	DaemonSet            *domain.DaemonSetRecord   `json:"daemon_set,omitempty"`
	DaemonSetID          string                    `json:"daemon_set_id,omitempty"`
	Job                  *domain.JobRecord         `json:"job,omitempty"`
	JobID                string                    `json:"job_id,omitempty"`
	JobName              string                    `json:"job_name,omitempty"`
	CronJob              *domain.CronJobRecord     `json:"cron_job,omitempty"`
	CronJobID            string                    `json:"cron_job_id,omitempty"`
	ScheduledAt          time.Time                 `json:"scheduled_at,omitempty"`
	StatefulSet          *domain.StatefulSetRecord `json:"stateful_set,omitempty"`
	StatefulSetID        string                    `json:"stateful_set_id,omitempty"`
	Event                *domain.EventRecord       `json:"event,omitempty"`
}

// ApplyResult 保存单次 Command 校验或应用后的确定性输出结果。
type ApplyResult struct {
	Container      domain.ContainerRecord
	Node           domain.NodeRecord
	Deployment     domain.DeploymentRecord
	Namespace      domain.NamespaceRecord
	Role           domain.RoleRecord
	RoleBinding    domain.RoleBindingRecord
	Service        domain.ServiceRecord
	Endpoints      domain.EndpointsRecord
	HPA            domain.HPARecord
	DaemonSet      domain.DaemonSetRecord
	Job            domain.JobRecord
	SupersededJobs []domain.JobRecord
	CronJob        domain.CronJobRecord
	StatefulSet    domain.StatefulSetRecord
	Event          domain.EventRecord
	Replayed       bool
	Reclaimed      bool
}
