package store

import (
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

// Backend 抽象单机 WAL 存储（*Store）与多副本 Raft 状态机存储（*RaftStore）的统一契约，
// 使控制面与调度器可以在不感知底层复制机制的前提下复用相同的读写、订阅与生命周期接口。
type Backend interface {
	CreateContainer(rec domain.ContainerRecord, idempotencyKey, specHash string) (domain.ContainerRecord, bool, error)
	AssignContainer(containerID, nodeID string, expectedContainerVersion uint64) (domain.ContainerRecord, error)
	UpdateContainerState(containerID string, expectedVersion uint64, mutate func(*domain.ContainerRecord) error) (domain.ContainerRecord, error)
	FinalizeDeleteContainer(containerID string, expectedVersion uint64) error
	RollbackUnscheduledContainer(containerID string, expectedVersion uint64) (bool, error)
	UpsertNode(node domain.NodeRecord) (domain.NodeRecord, error)
	UpdateNode(nodeID string, expectedVersion uint64, mutate func(*domain.NodeRecord) error) (domain.NodeRecord, error)
	HeartbeatNode(nodeID string, now, leaseExpiresAt time.Time) (node domain.NodeRecord, recovered bool, err error)
	MarkNodeUnreachable(nodeID string, expectedLeaseVersion uint64, now time.Time) (node domain.NodeRecord, changed bool, err error)
	CreateDeployment(rec domain.DeploymentRecord, idempotencyKey, specHash string) (domain.DeploymentRecord, bool, error)
	UpdateDeployment(id string, expectedVersion uint64, mutate func(*domain.DeploymentRecord) error) (domain.DeploymentRecord, error)
	FinalizeDeleteDeployment(id string, expectedVersion uint64) error
	GetDeployment(idOrName string) (domain.DeploymentRecord, error)
	GetDeploymentInNamespace(namespace, idOrName string) (domain.DeploymentRecord, error)
	ListDeployments() []domain.DeploymentRecord
	ListDeploymentsFiltered(filter DeploymentFilter) []domain.DeploymentRecord
	CreateNamespace(ns domain.NamespaceRecord, idempotencyKey string) (domain.NamespaceRecord, bool, error)
	UpdateNamespace(name string, expectedVersion uint64, mutate func(*domain.NamespaceRecord) error) (domain.NamespaceRecord, error)
	FinalizeDeleteNamespace(name string, expectedVersion uint64) error
	GetNamespace(name string) (domain.NamespaceRecord, error)
	ListNamespaces() []domain.NamespaceRecord
	ApplyRole(role domain.RoleRecord, expectedVersion uint64) (domain.RoleRecord, error)
	DeleteRole(id string) error
	GetRole(id string) (domain.RoleRecord, error)
	ListRoles() []domain.RoleRecord
	ApplyRoleBinding(binding domain.RoleBindingRecord, expectedVersion uint64) (domain.RoleBindingRecord, error)
	DeleteRoleBinding(id string) error
	GetRoleBinding(id string) (domain.RoleBindingRecord, error)
	ListRoleBindings() []domain.RoleBindingRecord
	CreateService(rec domain.ServiceRecord, idempotencyKey, specHash string) (domain.ServiceRecord, bool, error)
	UpdateService(id string, expectedVersion uint64, mutate func(*domain.ServiceRecord) error) (domain.ServiceRecord, error)
	FinalizeDeleteService(id string, expectedVersion uint64) error
	GetService(idOrName string) (domain.ServiceRecord, error)
	GetServiceInNamespace(namespace, idOrName string) (domain.ServiceRecord, error)
	ListServices(filter ServiceFilter) []domain.ServiceRecord
	UpsertEndpoints(ep domain.EndpointsRecord, expectedVersion uint64) (domain.EndpointsRecord, error)
	GetEndpoints(serviceIDOrName string) (domain.EndpointsRecord, error)
	GetEndpointsInNamespace(namespace, serviceIDOrName string) (domain.EndpointsRecord, error)
	ListEndpoints(filter ServiceFilter) []domain.EndpointsRecord
	CreateHPA(rec domain.HPARecord, idempotencyKey, specHash string) (domain.HPARecord, bool, error)
	UpdateHPA(id string, expectedVersion uint64, mutate func(*domain.HPARecord) error) (domain.HPARecord, error)
	FinalizeDeleteHPA(id string, expectedVersion uint64) error
	GetHPA(idOrName string) (domain.HPARecord, error)
	GetHPAInNamespace(namespace, idOrName string) (domain.HPARecord, error)
	ListHPAs(filter WorkloadFilter) []domain.HPARecord
	CreateDaemonSet(rec domain.DaemonSetRecord, idempotencyKey, specHash string) (domain.DaemonSetRecord, bool, error)
	UpdateDaemonSet(id string, expectedVersion uint64, mutate func(*domain.DaemonSetRecord) error) (domain.DaemonSetRecord, error)
	FinalizeDeleteDaemonSet(id string, expectedVersion uint64) error
	GetDaemonSet(idOrName string) (domain.DaemonSetRecord, error)
	GetDaemonSetInNamespace(namespace, idOrName string) (domain.DaemonSetRecord, error)
	ListDaemonSets(filter WorkloadFilter) []domain.DaemonSetRecord
	CreateJob(rec domain.JobRecord, idempotencyKey, specHash string) (domain.JobRecord, bool, error)
	UpdateJob(id string, expectedVersion uint64, mutate func(*domain.JobRecord) error) (domain.JobRecord, error)
	FinalizeDeleteJob(id string, expectedVersion uint64) error
	GetJob(idOrName string) (domain.JobRecord, error)
	GetJobInNamespace(namespace, idOrName string) (domain.JobRecord, error)
	ListJobs(filter JobFilter) []domain.JobRecord
	CreateCronJob(rec domain.CronJobRecord, idempotencyKey, specHash string) (domain.CronJobRecord, bool, error)
	UpdateCronJob(id string, expectedVersion uint64, mutate func(*domain.CronJobRecord) error) (domain.CronJobRecord, error)
	FinalizeDeleteCronJob(id string, expectedVersion uint64) error
	ScheduleCronJobRun(cronJobID string, expectedVersion uint64, scheduledAt time.Time, jobID, jobName string) (ScheduleCronJobResult, error)
	GetCronJob(idOrName string) (domain.CronJobRecord, error)
	GetCronJobInNamespace(namespace, idOrName string) (domain.CronJobRecord, error)
	ListCronJobs(filter WorkloadFilter) []domain.CronJobRecord
	CreateStatefulSet(rec domain.StatefulSetRecord, idempotencyKey, specHash string) (domain.StatefulSetRecord, bool, error)
	UpdateStatefulSet(id string, expectedVersion uint64, mutate func(*domain.StatefulSetRecord) error) (domain.StatefulSetRecord, error)
	FinalizeDeleteStatefulSet(id string, expectedVersion uint64) error
	GetStatefulSet(idOrName string) (domain.StatefulSetRecord, error)
	GetStatefulSetInNamespace(namespace, idOrName string) (domain.StatefulSetRecord, error)
	ListStatefulSets(filter WorkloadFilter) []domain.StatefulSetRecord
	GetContainer(id string) (domain.ContainerRecord, error)
	ListContainers(filter ContainerFilter) []domain.ContainerRecord
	GetNode(id string) (domain.NodeRecord, error)
	ListNodes() []domain.NodeRecord
	AppendEvent(ev domain.EventRecord) (domain.EventRecord, error)
	ListEvents(filter EventFilter) []domain.EventRecord
	SubscribeEvents(bufSize int) (<-chan domain.EventRecord, func())
	Compact() error
	Close() error
}

// 编译期断言 *Store 完整实现 Backend 统一接口。
var _ Backend = (*Store)(nil)
