package store

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

// 存储层标准错误哨兵，供调度器与控制面精确映射重试或 gRPC 状态码。
var (
	// ErrNotFound 表示请求的节点或容器不存在。
	ErrNotFound = errors.New("record not found")
	// ErrVersionConflict 表示 CAS 乐观锁 expectedVersion 与当前记录版本不一致。
	ErrVersionConflict = errors.New("version conflict")
	// ErrIdempotencyConflict 表示同一幂等键被用于不同规格哈希的创建请求。
	ErrIdempotencyConflict = errors.New("idempotency key conflict with different spec hash")
	// ErrIdempotencyDeleted 表示幂等键对应的容器已被彻底删除，墓碑禁止延迟重试误复活。
	ErrIdempotencyDeleted = errors.New("idempotency key belongs to a deleted container")
	// ErrInsufficientResource 表示目标节点剩余三维容量不足以容纳请求。
	ErrInsufficientResource = errors.New("insufficient node resources")
	// ErrPortConflict 表示请求的静态或动态 HostPort 已被同一节点上的其他容器占用。
	ErrPortConflict = errors.New("host port conflict on node")
	// ErrNodeNotSchedulable 表示目标节点处于非 Ready 或 Draining 状态，拒绝新调度分配。
	ErrNodeNotSchedulable = errors.New("node is not schedulable")
	// ErrNodeOffline 表示节点已通过 DeregisterNode 优雅下线，拒绝延迟心跳将其复活为 Ready。
	ErrNodeOffline = errors.New("node is offline")
	// ErrDuplicateName 表示同一活跃资源命名空间内已存在相同名称的记录。
	ErrDuplicateName = errors.New("duplicate active name")
	// ErrDeploymentDeleting 表示目标 Deployment 已进入级联删除状态，拒绝继续创建托管容器。
	ErrDeploymentDeleting = errors.New("deployment is deleting")
	// ErrDeploymentHasContainers 表示目标 Deployment 仍存在未终结删除的关联容器，拒绝摘除主记录。
	ErrDeploymentHasContainers = errors.New("deployment still has containers")
	// ErrDeploymentReferencedByHPA 表示目标 Deployment 仍被未删除的 HPA 引用，拒绝终结删除以免悬空。
	ErrDeploymentReferencedByHPA = errors.New("deployment is referenced by hpa")
	// ErrWorkloadDeleting 表示目标工作负载已进入删除流程，拒绝继续创建子容器或子 Job。
	ErrWorkloadDeleting = errors.New("workload is deleting")
	// ErrWorkloadHasContainers 表示 DaemonSet/Job/StatefulSet 仍存在未终结删除的归属容器，拒绝摘除主记录。
	ErrWorkloadHasContainers = errors.New("workload still has containers")
	// ErrCronJobHasJobs 表示 CronJob 仍存在未终结删除的子 Job，拒绝摘除主记录。
	ErrCronJobHasJobs = errors.New("cronjob still has jobs")
	// ErrQuotaExceeded 表示目标命名空间内容器/部署数量或三维资源申请超出 HardQuota 上限。
	ErrQuotaExceeded = errors.New("namespace resource quota exceeded")
	// ErrNamespaceNotEmpty 表示目标命名空间仍存在未终结删除的容器、Deployment 或 Service，拒绝物理删除。
	ErrNamespaceNotEmpty = errors.New("namespace still contains active resources")
	// ErrCannotDeleteDefaultNamespace 表示禁止标记删除或物理移除系统保留的 default 命名空间。
	ErrCannotDeleteDefaultNamespace = errors.New("cannot delete default namespace")
	// ErrClusterIPExhausted 表示 Service ClusterIP 网段可用主机池已耗尽。
	ErrClusterIPExhausted = errors.New("service cluster ip pool exhausted")
	// ErrClusterIPConflict 表示显式指定的 ClusterIP 已被占用、为保留地址或超出 ServiceCIDR 范围。
	ErrClusterIPConflict = errors.New("cluster ip conflict or out of range")
	// ErrWALCorrupted 表示 WAL 非末尾记录或帧头校验失败，拒绝静默丢数据启动。
	ErrWALCorrupted = errors.New("wal corrupted")
	// ErrCompactFailed 表示业务事务已成功写入 WAL 并提交内存，仅随后的自动快照压缩失败；
	// 调用方严禁将该错误当作未提交而重试写请求，否则可能引发 ErrVersionConflict 或重复递增版本。
	ErrCompactFailed = errors.New("wal committed but auto compact failed")

	errStoreClosed = errors.New("store is closed")
)

const (
	defaultCompactThreshold = 128
	defaultMaxEvents        = 1000
	defaultEventListLimit   = 200
	maxEventListLimit       = 1000
	defaultEventSubBufSize  = 64
)

// StoreConfig 定义存储引擎的落盘目录、WAL 自动压缩阈值与有界事件账本容量。
type StoreConfig struct {
	DataDir          string
	CompactThreshold int
	// MaxEvents 限制内存、WAL 回放与快照中保留的最大事件条数；<= 0 时回落至 defaultMaxEvents(1000)。
	MaxEvents int
	// ServiceCIDR 定义 Service ClusterIP 分配网段；为空时回落至 domain.DefaultServiceCIDR("10.96.0.0/16")。
	ServiceCIDR string
}

// EventFilter 定义集群事件查询过滤与游标分页条件；空字符串字段表示不限制对应维度。
// SinceSeq == 0 时按尾部窗口返回最新 Limit 条（结果仍保持 Seq 升序）；
// SinceSeq > 0 时按前向游标返回 Seq > SinceSeq 中最早的 Limit 条（结果保持 Seq 升序）。
type EventFilter struct {
	Namespace    string
	ResourceKind string
	ResourceID   string
	NodeID       string
	Reason       string
	SinceSeq     uint64
	Limit        int
}

// ContainerFilter 定义容器列表查询的等值过滤条件；空字段表示不限制该维度。
type ContainerFilter struct {
	Namespace    string
	NodeID       string
	DeploymentID string
	OwnerKind    string
	OwnerID      string
	DesiredState domain.DesiredState
	ActualState  domain.ActualState
}

// DeploymentFilter 定义 Deployment 列表查询的等值过滤条件；空字段表示不限制该维度。
type DeploymentFilter struct {
	Namespace string
}

// ServiceFilter 定义 Service 与 Endpoints 列表查询的等值过滤条件；空字段表示不限制该维度。
type ServiceFilter struct {
	Namespace string
}

// WorkloadFilter 定义 HPA/DaemonSet/CronJob/StatefulSet 列表查询的等值过滤条件。
type WorkloadFilter struct {
	Namespace string
}

// JobFilter 定义 Job 列表查询的等值过滤条件（支持按命名空间与所属 CronJobID 过滤）。
type JobFilter struct {
	Namespace string
	CronJobID string
}

// ScheduleCronJobResult 描述 CronJob 单帧原子调度的输出结果。
type ScheduleCronJobResult struct {
	Job            domain.JobRecord
	CronJob        domain.CronJobRecord
	SupersededJobs []domain.JobRecord
	Created        bool
	Replayed       bool
}

// Store 提供基于 StateEngine + CRC32 WAL 先写刷盘 + 原子快照压缩的单机强一致事务存储。
// 所有写操作在 mu 写锁保护下按“StateEngine.PrepareCommand 干跑校验 -> WAL Append+Sync -> ApplyWALRecord -> 按需 Compact”提交，
// 保证落盘失败时内存状态绝不出现脏改，读操作均由 StateEngine 返回深拷贝防止外部无锁修改引发竞态。
type Store struct {
	mu         sync.RWMutex
	cfg        StoreConfig
	snapPath   string
	wal        *walLog
	walRecords int
	engine     *StateEngine
	closed     bool
}

// Open 初始化数据目录、加载最近原子快照并重放增量 WAL 恢复完整 StateEngine 状态。
func Open(cfg StoreConfig) (*Store, error) {
	if cfg.DataDir == "" {
		return nil, errors.New("store data dir must not be empty")
	}
	if cfg.CompactThreshold <= 0 {
		cfg.CompactThreshold = defaultCompactThreshold
	}
	if cfg.MaxEvents <= 0 {
		cfg.MaxEvents = defaultMaxEvents
	}
	// 在创建目录与打开 WAL 之前校验并构造状态机，保证非法 ServiceCIDR 直接 fail-closed 退出。
	engine, err := NewStateEngineWithConfig(cfg.MaxEvents, cfg.ServiceCIDR)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("create store data dir %s: %w", cfg.DataDir, err)
	}

	snapPath := filepath.Join(cfg.DataDir, snapFileName)
	snap, err := loadSnapshot(snapPath)
	if err != nil {
		return nil, err
	}

	walPath := filepath.Join(cfg.DataDir, walFileName)
	wal, err := openWAL(walPath)
	if err != nil {
		return nil, err
	}

	records, err := wal.replay()
	if err != nil {
		_ = wal.close()
		return nil, err
	}

	engine.RestoreSnapshot(snap)
	for _, rec := range records {
		// 若上次 Compact 已完成 state.snap 原子重命名但在清空 WAL 前崩溃，
		// WAL 中可能残留 seq <= snap.LastSeq 的已快照记录，跳过以保持幂等恢复。
		if rec.Seq <= engine.LastSeq() {
			continue
		}
		engine.ApplyWALRecord(rec)
	}

	return &Store{
		cfg:        cfg,
		snapPath:   snapPath,
		wal:        wal,
		walRecords: len(records),
		engine:     engine,
	}, nil
}

// Close 幂等关闭所有事件订阅通道与底层 WAL 文件句柄，并阻止后续写入。
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	// 持写锁摘除并关闭全部订阅者通道，防止与并发 unsubscribe() 或 AppendEvent 广播产生 double-close/send-on-closed 竞态。
	s.engine.CloseSubscribers()
	return s.wal.close()
}

// CreateContainer 创建待调度容器记录，并原子校验/持久化幂等键。
// 若返回 errors.Is(err, ErrCompactFailed)，表示事务已提交落盘，仅自动快照压缩失败，不应重试。
func (s *Store) CreateContainer(rec domain.ContainerRecord, idempotencyKey, specHash string) (domain.ContainerRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.ContainerRecord{}, false, errStoreClosed
	}

	res, walRec, noOp, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op:             OpCreateContainer,
		Now:            time.Now().UTC(),
		Container:      &rec,
		IdempotencyKey: idempotencyKey,
		SpecHash:       specHash,
	})
	if err != nil {
		return domain.ContainerRecord{}, false, err
	}
	if noOp {
		return res.Container, res.Replayed, nil
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.ContainerRecord{}, false, err
	}
	return res.Container, false, compactErr
}

// AssignContainer 原子将容器分配至目标节点，并在同一 WAL 事务内完成容量、端口与 PlacementEpoch 更新。
// 若返回 errors.Is(err, ErrCompactFailed)，表示事务已提交落盘，仅自动快照压缩失败，不应重试。
func (s *Store) AssignContainer(containerID, nodeID string, expectedContainerVersion uint64) (domain.ContainerRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.ContainerRecord{}, errStoreClosed
	}

	res, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op:              OpAssignContainer,
		Now:             time.Now().UTC(),
		ContainerID:     containerID,
		NodeID:          nodeID,
		ExpectedVersion: expectedContainerVersion,
	})
	if err != nil {
		return domain.ContainerRecord{}, err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.ContainerRecord{}, err
	}
	return res.Container, compactErr
}

// UpdateContainerState 在 CAS 乐观锁保护下执行 mutate 回调，再委托 StateEngine 校验状态转移与节点账本并落盘。
// mutate 返回的自定义哨兵错误（如控制面 errNoOp）会原样透传且不会修改内存或写入 WAL。
// 若返回 errors.Is(err, ErrCompactFailed)，表示事务已提交落盘，仅自动快照压缩失败，不应重试。
func (s *Store) UpdateContainerState(containerID string, expectedVersion uint64, mutate func(*domain.ContainerRecord) error) (domain.ContainerRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.ContainerRecord{}, errStoreClosed
	}

	oldC, ok := s.engine.containers[containerID]
	if !ok {
		return domain.ContainerRecord{}, ErrNotFound
	}
	if oldC.Version != expectedVersion {
		return domain.ContainerRecord{}, ErrVersionConflict
	}

	nextC := cloneContainer(oldC)
	if err := mutate(&nextC); err != nil {
		return domain.ContainerRecord{}, err
	}

	res, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op:              OpUpdateContainer,
		Now:             time.Now().UTC(),
		ContainerID:     containerID,
		ExpectedVersion: expectedVersion,
		NextContainer:   &nextC,
	})
	if err != nil {
		return domain.ContainerRecord{}, err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.ContainerRecord{}, err
	}
	return res.Container, compactErr
}

// FinalizeDeleteContainer 在容器完成清理确认后释放全部残余资源与端口，删除记录并写入幂等墓碑。
// 若返回 errors.Is(err, ErrCompactFailed)，表示事务已提交落盘，仅自动快照压缩失败，不应重试。
func (s *Store) FinalizeDeleteContainer(containerID string, expectedVersion uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errStoreClosed
	}

	_, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op:              OpFinalizeDeleteContainer,
		Now:             time.Now().UTC(),
		ContainerID:     containerID,
		ExpectedVersion: expectedVersion,
	})
	if err != nil {
		return err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return err
	}
	return compactErr
}

// RollbackUnscheduledContainer 在 FailFast 未能成功调度时，无墓碑原子撤销 Pending 且未绑定节点的容器与幂等键。
// 若返回 errors.Is(err, ErrCompactFailed) 且 reclaimed=true，表示回滚事务已提交落盘，仅自动压缩失败，不应重试。
func (s *Store) RollbackUnscheduledContainer(containerID string, expectedVersion uint64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false, errStoreClosed
	}

	res, walRec, noOp, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op:              OpRollbackUnscheduledContainer,
		Now:             time.Now().UTC(),
		ContainerID:     containerID,
		ExpectedVersion: expectedVersion,
	})
	if err != nil {
		return false, err
	}
	if noOp {
		return res.Reclaimed, nil
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return false, err
	}
	return true, compactErr
}

// UpsertNode 新增或替换节点记录，并自动维护单调递增的节点版本号。
// 若返回 errors.Is(err, ErrCompactFailed)，表示事务已提交落盘，仅自动快照压缩失败，不应重试。
func (s *Store) UpsertNode(node domain.NodeRecord) (domain.NodeRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.NodeRecord{}, errStoreClosed
	}

	res, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op:   OpUpsertNode,
		Now:  time.Now().UTC(),
		Node: &node,
	})
	if err != nil {
		return domain.NodeRecord{}, err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.NodeRecord{}, err
	}
	return res.Node, compactErr
}

// UpdateNode 在 CAS 乐观锁保护下执行 mutate 回调，再委托 StateEngine 校验并写入节点更新。
// mutate 返回的自定义哨兵错误（如控制面 errNoOp）会原样透传且不会修改内存或写入 WAL。
// 若返回 errors.Is(err, ErrCompactFailed)，表示事务已提交落盘，仅自动快照压缩失败，不应重试。
func (s *Store) UpdateNode(nodeID string, expectedVersion uint64, mutate func(*domain.NodeRecord) error) (domain.NodeRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.NodeRecord{}, errStoreClosed
	}

	oldN, ok := s.engine.nodes[nodeID]
	if !ok {
		return domain.NodeRecord{}, ErrNotFound
	}
	if oldN.Version != expectedVersion {
		return domain.NodeRecord{}, ErrVersionConflict
	}

	nextN := cloneNode(oldN)
	if err := mutate(&nextN); err != nil {
		return domain.NodeRecord{}, err
	}

	res, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op:              OpUpdateNode,
		Now:             time.Now().UTC(),
		NodeID:          nodeID,
		ExpectedVersion: expectedVersion,
		Node:            &nextN,
	})
	if err != nil {
		return domain.NodeRecord{}, err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.NodeRecord{}, err
	}
	return res.Node, compactErr
}

// HeartbeatNode 续期节点租约并仅递增独立 LeaseVersion，不修改管理版本 Version。
// 若节点由 NodeUnreachable 恢复为 NodeReady（保留 Draining），返回 recovered=true；
// 若节点处于 NodeOffline，则返回 ErrNodeOffline。
// 若返回 errors.Is(err, ErrCompactFailed)，表示事务已提交落盘，仅自动快照压缩失败，不应重试。
func (s *Store) HeartbeatNode(nodeID string, now, leaseExpiresAt time.Time) (domain.NodeRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.NodeRecord{}, false, errStoreClosed
	}

	res, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op:             OpHeartbeatNode,
		Now:            now.UTC(),
		NodeID:         nodeID,
		LeaseExpiresAt: leaseExpiresAt.UTC(),
	})
	if err != nil {
		return domain.NodeRecord{}, false, err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.NodeRecord{}, false, err
	}
	return res.Node, res.Reclaimed, compactErr
}

// MarkNodeUnreachable 按预期 LeaseVersion 原子判定租约过期节点失联，仅递增 LeaseVersion。
// 节点已非 Ready 或租约未过期时返回 changed=false；租约版本不匹配时返回 ErrVersionConflict。
// 若返回 errors.Is(err, ErrCompactFailed) 且 changed=true，表示事务已提交落盘，仅自动快照压缩失败，不应重试。
func (s *Store) MarkNodeUnreachable(nodeID string, expectedLeaseVersion uint64, now time.Time) (domain.NodeRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.NodeRecord{}, false, errStoreClosed
	}

	expVer := expectedLeaseVersion
	res, walRec, noOp, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op:                   OpMarkNodeUnreachable,
		Now:                  now.UTC(),
		NodeID:               nodeID,
		ExpectedLeaseVersion: &expVer,
	})
	if err != nil {
		return domain.NodeRecord{}, false, err
	}
	if noOp {
		return res.Node, false, nil
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.NodeRecord{}, false, err
	}
	return res.Node, true, compactErr
}

// GetContainer 返回指定容器的深拷贝副本；不存在时返回 ErrNotFound。
func (s *Store) GetContainer(id string) (domain.ContainerRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.GetContainer(id)
}

// ListContainers 按过滤条件返回容器深拷贝切片，按 CreatedAt 升序、ID 升序稳定排序。
func (s *Store) ListContainers(filter ContainerFilter) []domain.ContainerRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.ListContainers(filter)
}

// GetNode 返回指定节点的深拷贝副本；不存在时返回 ErrNotFound。
func (s *Store) GetNode(id string) (domain.NodeRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.GetNode(id)
}

// ListNodes 返回全部节点的深拷贝切片，按 ID 字典序稳定排序。
func (s *Store) ListNodes() []domain.NodeRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.ListNodes()
}

// CreateDeployment 创建 Deployment 记录并按 "dep:" 命名空间校验/持久化幂等键。
// 若返回 errors.Is(err, ErrCompactFailed)，表示事务已提交落盘，仅自动快照压缩失败，不应重试。
func (s *Store) CreateDeployment(rec domain.DeploymentRecord, idempotencyKey, specHash string) (domain.DeploymentRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.DeploymentRecord{}, false, errStoreClosed
	}

	res, walRec, noOp, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op:             OpCreateDeployment,
		Now:            time.Now().UTC(),
		Deployment:     &rec,
		IdempotencyKey: idempotencyKey,
		SpecHash:       specHash,
	})
	if err != nil {
		return domain.DeploymentRecord{}, false, err
	}
	if noOp {
		return res.Deployment, res.Replayed, nil
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.DeploymentRecord{}, false, err
	}
	return res.Deployment, false, compactErr
}

// UpdateDeployment 在 CAS 乐观锁保护下执行 mutate 回调，再委托 StateEngine 校验并写入 Deployment 更新。
// mutate 返回的自定义哨兵错误会原样透传且不会修改内存或写入 WAL。
// 若返回 errors.Is(err, ErrCompactFailed)，表示事务已提交落盘，仅自动快照压缩失败，不应重试。
func (s *Store) UpdateDeployment(id string, expectedVersion uint64, mutate func(*domain.DeploymentRecord) error) (domain.DeploymentRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.DeploymentRecord{}, errStoreClosed
	}

	oldD, ok := s.engine.deployments[id]
	if !ok {
		return domain.DeploymentRecord{}, ErrNotFound
	}
	if oldD.Version != expectedVersion {
		return domain.DeploymentRecord{}, ErrVersionConflict
	}

	nextD := cloneDeployment(oldD)
	if err := mutate(&nextD); err != nil {
		return domain.DeploymentRecord{}, err
	}

	res, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op:              OpUpdateDeployment,
		Now:             time.Now().UTC(),
		DeploymentID:    id,
		ExpectedVersion: expectedVersion,
		Deployment:      &nextD,
	})
	if err != nil {
		return domain.DeploymentRecord{}, err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.DeploymentRecord{}, err
	}
	return res.Deployment, compactErr
}

// FinalizeDeleteDeployment 在确认无残留引用容器后物理移除 Deployment 并墓碑化 "dep:" 幂等键。
// 若返回 errors.Is(err, ErrCompactFailed)，表示事务已提交落盘，仅自动快照压缩失败，不应重试。
func (s *Store) FinalizeDeleteDeployment(id string, expectedVersion uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errStoreClosed
	}

	_, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op:              OpFinalizeDeleteDeployment,
		Now:             time.Now().UTC(),
		DeploymentID:    id,
		ExpectedVersion: expectedVersion,
	})
	if err != nil {
		return err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return err
	}
	return compactErr
}

// GetDeployment 先按 ID 精确匹配，未命中时回退至 default 命名空间活跃名称索引。
func (s *Store) GetDeployment(idOrName string) (domain.DeploymentRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.GetDeployment(idOrName)
}

// GetDeploymentInNamespace 在指定命名空间内按 ID 或名称查询 Deployment，拦截跨命名空间越界访问。
func (s *Store) GetDeploymentInNamespace(namespace, idOrName string) (domain.DeploymentRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.GetDeploymentInNamespace(namespace, idOrName)
}

// ListDeployments 返回全部 Deployment 深拷贝切片，按 ID 字典序稳定排列。
func (s *Store) ListDeployments() []domain.DeploymentRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.ListDeployments()
}

// ListDeploymentsFiltered 按过滤条件返回 Deployment 深拷贝切片，按 ID 字典序稳定排列。
func (s *Store) ListDeploymentsFiltered(filter DeploymentFilter) []domain.DeploymentRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.ListDeploymentsFiltered(filter)
}

// CreateNamespace 创建新的多租户命名空间记录并持久化可选幂等键；若名称已存在则返回 ErrDuplicateName。
func (s *Store) CreateNamespace(ns domain.NamespaceRecord, idempotencyKey string) (domain.NamespaceRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.NamespaceRecord{}, false, errStoreClosed
	}

	var specHash string
	if idempotencyKey != "" {
		var err error
		specHash, err = computeNamespaceCreateHash(ns)
		if err != nil {
			return domain.NamespaceRecord{}, false, err
		}
	}

	res, walRec, noOp, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op:             OpUpsertNamespace,
		Now:            time.Now().UTC(),
		Namespace:      &ns,
		IdempotencyKey: idempotencyKey,
		SpecHash:       specHash,
	})
	if err != nil {
		return domain.NamespaceRecord{}, false, err
	}
	if noOp {
		return res.Namespace, res.Replayed, nil
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.NamespaceRecord{}, false, err
	}
	return res.Namespace, false, compactErr
}

// UpdateNamespace 在 CAS 乐观锁保护下执行 mutate 回调并校验/持久化命名空间变更。
func (s *Store) UpdateNamespace(name string, expectedVersion uint64, mutate func(*domain.NamespaceRecord) error) (domain.NamespaceRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.NamespaceRecord{}, errStoreClosed
	}

	oldNS, ok := s.engine.namespaces[name]
	if !ok {
		return domain.NamespaceRecord{}, ErrNotFound
	}
	if oldNS.Version != expectedVersion {
		return domain.NamespaceRecord{}, ErrVersionConflict
	}

	nextNS := domain.CloneNamespaceRecord(oldNS)
	if err := mutate(&nextNS); err != nil {
		return domain.NamespaceRecord{}, err
	}
	if nextNS.Name != oldNS.Name {
		return domain.NamespaceRecord{}, errors.New("namespace name is immutable")
	}

	res, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op:              OpUpdateNamespace,
		Now:             time.Now().UTC(),
		ExpectedVersion: expectedVersion,
		Namespace:       &nextNS,
	})
	if err != nil {
		return domain.NamespaceRecord{}, err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.NamespaceRecord{}, err
	}
	return res.Namespace, compactErr
}

// FinalizeDeleteNamespace 在确认无残留容器与 Deployment 后物理删除非 default 命名空间及其局部 RBAC。
func (s *Store) FinalizeDeleteNamespace(name string, expectedVersion uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errStoreClosed
	}

	_, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op:                  OpFinalizeDeleteNamespace,
		Now:                 time.Now().UTC(),
		DeleteNamespaceName: name,
		ExpectedVersion:     expectedVersion,
	})
	if err != nil {
		return err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return err
	}
	return compactErr
}

// GetNamespace 返回指定命名空间的深拷贝副本；不存在时返回 ErrNotFound。
func (s *Store) GetNamespace(name string) (domain.NamespaceRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.GetNamespace(name)
}

// ListNamespaces 返回全部命名空间的深拷贝切片，按 Name 字典序稳定排列。
func (s *Store) ListNamespaces() []domain.NamespaceRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.ListNamespaces()
}

// ApplyRole 按 (isCluster, namespace, name) 或 ID 幂等创建/更新 Role 或 ClusterRole；
// expectedVersion > 0 时在 StateEngine 内原子校验版本，防止并发删除后复活。
func (s *Store) ApplyRole(role domain.RoleRecord, expectedVersion uint64) (domain.RoleRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.RoleRecord{}, errStoreClosed
	}

	res, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op:              OpApplyRole,
		Now:             time.Now().UTC(),
		Role:            &role,
		ExpectedVersion: expectedVersion,
	})
	if err != nil {
		return domain.RoleRecord{}, err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.RoleRecord{}, err
	}
	return res.Role, compactErr
}

// DeleteRole 按 ID 删除指定 Role 或 ClusterRole。
func (s *Store) DeleteRole(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errStoreClosed
	}

	_, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op:           OpDeleteRole,
		Now:          time.Now().UTC(),
		DeleteRoleID: id,
	})
	if err != nil {
		return err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return err
	}
	return compactErr
}

// GetRole 返回指定 Role/ClusterRole 的深拷贝副本；不存在时返回 ErrNotFound。
func (s *Store) GetRole(id string) (domain.RoleRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.GetRole(id)
}

// ListRoles 返回全部 Role/ClusterRole 深拷贝切片，按 ID 字典序稳定排列。
func (s *Store) ListRoles() []domain.RoleRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.ListRoles()
}

// ApplyRoleBinding 按 (isCluster, namespace, name) 或 ID 幂等创建/更新 RoleBinding 或 ClusterRoleBinding；
// expectedVersion > 0 时在 StateEngine 内原子校验版本，防止并发删除后复活。
func (s *Store) ApplyRoleBinding(binding domain.RoleBindingRecord, expectedVersion uint64) (domain.RoleBindingRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.RoleBindingRecord{}, errStoreClosed
	}

	res, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op:              OpApplyRoleBinding,
		Now:             time.Now().UTC(),
		RoleBinding:     &binding,
		ExpectedVersion: expectedVersion,
	})
	if err != nil {
		return domain.RoleBindingRecord{}, err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.RoleBindingRecord{}, err
	}
	return res.RoleBinding, compactErr
}

// DeleteRoleBinding 按 ID 删除指定 RoleBinding 或 ClusterRoleBinding。
func (s *Store) DeleteRoleBinding(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errStoreClosed
	}

	_, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op:                  OpDeleteRoleBinding,
		Now:                 time.Now().UTC(),
		DeleteRoleBindingID: id,
	})
	if err != nil {
		return err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return err
	}
	return compactErr
}

// GetRoleBinding 返回指定 RoleBinding/ClusterRoleBinding 的深拷贝副本；不存在时返回 ErrNotFound。
func (s *Store) GetRoleBinding(id string) (domain.RoleBindingRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.GetRoleBinding(id)
}

// ListRoleBindings 返回全部 RoleBinding/ClusterRoleBinding 深拷贝切片，按 ID 字典序稳定排列。
func (s *Store) ListRoleBindings() []domain.RoleBindingRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.ListRoleBindings()
}

// CreateService 创建 Service 记录，按确定性 IPAM 分配/校验 ClusterIP 并按 "svc:" 分桶登记幂等键。
// 若返回 errors.Is(err, ErrCompactFailed)，表示事务已提交落盘，仅自动快照压缩失败，不应重试。
func (s *Store) CreateService(rec domain.ServiceRecord, idempotencyKey, specHash string) (domain.ServiceRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.ServiceRecord{}, false, errStoreClosed
	}

	res, walRec, noOp, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op:             OpCreateService,
		Now:            time.Now().UTC(),
		Service:        &rec,
		IdempotencyKey: idempotencyKey,
		SpecHash:       specHash,
	})
	if err != nil {
		return domain.ServiceRecord{}, false, err
	}
	if noOp {
		return res.Service, res.Replayed, nil
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.ServiceRecord{}, false, err
	}
	return res.Service, false, compactErr
}

// UpdateService 在 CAS 乐观锁保护下执行 mutate 回调，再委托 StateEngine 校验不可变字段并落盘。
// mutate 返回的自定义哨兵错误会原样透传且不会修改内存或写入 WAL。
func (s *Store) UpdateService(id string, expectedVersion uint64, mutate func(*domain.ServiceRecord) error) (domain.ServiceRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.ServiceRecord{}, errStoreClosed
	}

	oldS, ok := s.engine.services[id]
	if !ok {
		return domain.ServiceRecord{}, ErrNotFound
	}
	if oldS.Version != expectedVersion {
		return domain.ServiceRecord{}, ErrVersionConflict
	}

	nextS := domain.CloneServiceRecord(oldS)
	if err := mutate(&nextS); err != nil {
		return domain.ServiceRecord{}, err
	}

	res, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op:              OpUpdateService,
		Now:             time.Now().UTC(),
		ServiceID:       id,
		ExpectedVersion: expectedVersion,
		Service:         &nextS,
	})
	if err != nil {
		return domain.ServiceRecord{}, err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.ServiceRecord{}, err
	}
	return res.Service, compactErr
}

// FinalizeDeleteService 物理移除 Service、释放 ClusterIP、级联删除关联 Endpoints 并墓碑化 "svc:" 幂等键。
func (s *Store) FinalizeDeleteService(id string, expectedVersion uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errStoreClosed
	}

	_, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op:              OpFinalizeDeleteService,
		Now:             time.Now().UTC(),
		ServiceID:       id,
		ExpectedVersion: expectedVersion,
	})
	if err != nil {
		return err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return err
	}
	return compactErr
}

// GetService 先按 ID 精确匹配，未命中时回退至 default 命名空间活跃名称索引。
func (s *Store) GetService(idOrName string) (domain.ServiceRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.GetService(idOrName)
}

// GetServiceInNamespace 在指定命名空间内按 ID 或名称查询 Service，拦截跨命名空间越界访问。
func (s *Store) GetServiceInNamespace(namespace, idOrName string) (domain.ServiceRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.GetServiceInNamespace(namespace, idOrName)
}

// ListServices 按过滤条件返回 Service 深拷贝切片，按 ID 字典序稳定排列。
func (s *Store) ListServices(filter ServiceFilter) []domain.ServiceRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.ListServices(filter)
}

// UpsertEndpoints 在所属 Service 存在且 CAS（expectedVersion > 0）匹配时覆盖持久化 Endpoints。
func (s *Store) UpsertEndpoints(ep domain.EndpointsRecord, expectedVersion uint64) (domain.EndpointsRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.EndpointsRecord{}, errStoreClosed
	}

	res, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op:              OpUpsertEndpoints,
		Now:             time.Now().UTC(),
		ExpectedVersion: expectedVersion,
		Endpoints:       &ep,
	})
	if err != nil {
		return domain.EndpointsRecord{}, err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.EndpointsRecord{}, err
	}
	return res.Endpoints, compactErr
}

// GetEndpoints 先按 ServiceID 精确匹配，未命中时回退至 default 命名空间 Service 名称解析。
func (s *Store) GetEndpoints(serviceIDOrName string) (domain.EndpointsRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.GetEndpoints(serviceIDOrName)
}

// GetEndpointsInNamespace 在指定命名空间内按 ServiceID 或名称查询 Endpoints，拦截跨命名空间越界访问。
func (s *Store) GetEndpointsInNamespace(namespace, serviceIDOrName string) (domain.EndpointsRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.GetEndpointsInNamespace(namespace, serviceIDOrName)
}

// ListEndpoints 按过滤条件返回 Endpoints 深拷贝切片，按 ServiceID 字典序稳定排列。
func (s *Store) ListEndpoints(filter ServiceFilter) []domain.EndpointsRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.ListEndpoints(filter)
}

// CreateHPA 创建 HPA 记录并按 "hpa:" 分桶登记幂等键。
func (s *Store) CreateHPA(rec domain.HPARecord, idempotencyKey, specHash string) (domain.HPARecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.HPARecord{}, false, errStoreClosed
	}
	res, walRec, noOp, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op: OpCreateHPA, Now: time.Now().UTC(), HPA: &rec, IdempotencyKey: idempotencyKey, SpecHash: specHash,
	})
	if err != nil {
		return domain.HPARecord{}, false, err
	}
	if noOp {
		return res.HPA, res.Replayed, nil
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.HPARecord{}, false, err
	}
	return res.HPA, false, compactErr
}

// UpdateHPA 在 CAS 乐观锁保护下执行 mutate 并持久化 HPA 变更。
func (s *Store) UpdateHPA(id string, expectedVersion uint64, mutate func(*domain.HPARecord) error) (domain.HPARecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.HPARecord{}, errStoreClosed
	}
	oldH, ok := s.engine.hpas[id]
	if !ok {
		return domain.HPARecord{}, ErrNotFound
	}
	if oldH.Version != expectedVersion {
		return domain.HPARecord{}, ErrVersionConflict
	}
	nextH := domain.CloneHPARecord(oldH)
	if err := mutate(&nextH); err != nil {
		return domain.HPARecord{}, err
	}
	res, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op: OpUpdateHPA, Now: time.Now().UTC(), HPAID: id, ExpectedVersion: expectedVersion, HPA: &nextH,
	})
	if err != nil {
		return domain.HPARecord{}, err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.HPARecord{}, err
	}
	return res.HPA, compactErr
}

// FinalizeDeleteHPA 物理移除 HPA 并墓碑化 "hpa:" 幂等键。
func (s *Store) FinalizeDeleteHPA(id string, expectedVersion uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errStoreClosed
	}
	_, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op: OpFinalizeDeleteHPA, Now: time.Now().UTC(), HPAID: id, ExpectedVersion: expectedVersion,
	})
	if err != nil {
		return err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return err
	}
	return compactErr
}

func (s *Store) GetHPA(idOrName string) (domain.HPARecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.GetHPA(idOrName)
}

func (s *Store) GetHPAInNamespace(namespace, idOrName string) (domain.HPARecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.GetHPAInNamespace(namespace, idOrName)
}

func (s *Store) ListHPAs(filter WorkloadFilter) []domain.HPARecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.ListHPAs(filter)
}

// CreateDaemonSet 创建 DaemonSet 记录并按 "ds:" 分桶登记幂等键。
func (s *Store) CreateDaemonSet(rec domain.DaemonSetRecord, idempotencyKey, specHash string) (domain.DaemonSetRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.DaemonSetRecord{}, false, errStoreClosed
	}
	res, walRec, noOp, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op: OpCreateDaemonSet, Now: time.Now().UTC(), DaemonSet: &rec, IdempotencyKey: idempotencyKey, SpecHash: specHash,
	})
	if err != nil {
		return domain.DaemonSetRecord{}, false, err
	}
	if noOp {
		return res.DaemonSet, res.Replayed, nil
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.DaemonSetRecord{}, false, err
	}
	return res.DaemonSet, false, compactErr
}

// UpdateDaemonSet 在 CAS 乐观锁保护下执行 mutate 并持久化 DaemonSet 变更。
func (s *Store) UpdateDaemonSet(id string, expectedVersion uint64, mutate func(*domain.DaemonSetRecord) error) (domain.DaemonSetRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.DaemonSetRecord{}, errStoreClosed
	}
	oldDS, ok := s.engine.daemonSets[id]
	if !ok {
		return domain.DaemonSetRecord{}, ErrNotFound
	}
	if oldDS.Version != expectedVersion {
		return domain.DaemonSetRecord{}, ErrVersionConflict
	}
	nextDS := domain.CloneDaemonSetRecord(oldDS)
	if err := mutate(&nextDS); err != nil {
		return domain.DaemonSetRecord{}, err
	}
	res, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op: OpUpdateDaemonSet, Now: time.Now().UTC(), DaemonSetID: id, ExpectedVersion: expectedVersion, DaemonSet: &nextDS,
	})
	if err != nil {
		return domain.DaemonSetRecord{}, err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.DaemonSetRecord{}, err
	}
	return res.DaemonSet, compactErr
}

// FinalizeDeleteDaemonSet 在确认无残留归属容器后物理移除 DaemonSet 并墓碑化 "ds:" 幂等键。
func (s *Store) FinalizeDeleteDaemonSet(id string, expectedVersion uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errStoreClosed
	}
	_, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op: OpFinalizeDeleteDaemonSet, Now: time.Now().UTC(), DaemonSetID: id, ExpectedVersion: expectedVersion,
	})
	if err != nil {
		return err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return err
	}
	return compactErr
}

func (s *Store) GetDaemonSet(idOrName string) (domain.DaemonSetRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.GetDaemonSet(idOrName)
}

func (s *Store) GetDaemonSetInNamespace(namespace, idOrName string) (domain.DaemonSetRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.GetDaemonSetInNamespace(namespace, idOrName)
}

func (s *Store) ListDaemonSets(filter WorkloadFilter) []domain.DaemonSetRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.ListDaemonSets(filter)
}

// CreateJob 创建 Job 记录并按 "job:" 分桶登记幂等键。
func (s *Store) CreateJob(rec domain.JobRecord, idempotencyKey, specHash string) (domain.JobRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.JobRecord{}, false, errStoreClosed
	}
	res, walRec, noOp, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op: OpCreateJob, Now: time.Now().UTC(), Job: &rec, IdempotencyKey: idempotencyKey, SpecHash: specHash,
	})
	if err != nil {
		return domain.JobRecord{}, false, err
	}
	if noOp {
		return res.Job, res.Replayed, nil
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.JobRecord{}, false, err
	}
	return res.Job, false, compactErr
}

// UpdateJob 在 CAS 乐观锁保护下执行 mutate 并持久化 Job 状态变更。
func (s *Store) UpdateJob(id string, expectedVersion uint64, mutate func(*domain.JobRecord) error) (domain.JobRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.JobRecord{}, errStoreClosed
	}
	oldJ, ok := s.engine.jobs[id]
	if !ok {
		return domain.JobRecord{}, ErrNotFound
	}
	if oldJ.Version != expectedVersion {
		return domain.JobRecord{}, ErrVersionConflict
	}
	nextJ := domain.CloneJobRecord(oldJ)
	if err := mutate(&nextJ); err != nil {
		return domain.JobRecord{}, err
	}
	res, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op: OpUpdateJob, Now: time.Now().UTC(), JobID: id, ExpectedVersion: expectedVersion, Job: &nextJ,
	})
	if err != nil {
		return domain.JobRecord{}, err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.JobRecord{}, err
	}
	return res.Job, compactErr
}

// FinalizeDeleteJob 在确认无残留归属容器后物理移除 Job 并墓碑化 "job:" 幂等键。
func (s *Store) FinalizeDeleteJob(id string, expectedVersion uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errStoreClosed
	}
	_, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op: OpFinalizeDeleteJob, Now: time.Now().UTC(), JobID: id, ExpectedVersion: expectedVersion,
	})
	if err != nil {
		return err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return err
	}
	return compactErr
}

func (s *Store) GetJob(idOrName string) (domain.JobRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.GetJob(idOrName)
}

func (s *Store) GetJobInNamespace(namespace, idOrName string) (domain.JobRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.GetJobInNamespace(namespace, idOrName)
}

func (s *Store) ListJobs(filter JobFilter) []domain.JobRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.ListJobs(filter)
}

// CreateCronJob 创建 CronJob 记录并按 "cj:" 分桶登记幂等键。
func (s *Store) CreateCronJob(rec domain.CronJobRecord, idempotencyKey, specHash string) (domain.CronJobRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.CronJobRecord{}, false, errStoreClosed
	}
	res, walRec, noOp, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op: OpCreateCronJob, Now: time.Now().UTC(), CronJob: &rec, IdempotencyKey: idempotencyKey, SpecHash: specHash,
	})
	if err != nil {
		return domain.CronJobRecord{}, false, err
	}
	if noOp {
		return res.CronJob, res.Replayed, nil
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.CronJobRecord{}, false, err
	}
	return res.CronJob, false, compactErr
}

// UpdateCronJob 在 CAS 乐观锁保护下执行 mutate 并持久化 CronJob 变更。
func (s *Store) UpdateCronJob(id string, expectedVersion uint64, mutate func(*domain.CronJobRecord) error) (domain.CronJobRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.CronJobRecord{}, errStoreClosed
	}
	oldCJ, ok := s.engine.cronJobs[id]
	if !ok {
		return domain.CronJobRecord{}, ErrNotFound
	}
	if oldCJ.Version != expectedVersion {
		return domain.CronJobRecord{}, ErrVersionConflict
	}
	nextCJ := domain.CloneCronJobRecord(oldCJ)
	if err := mutate(&nextCJ); err != nil {
		return domain.CronJobRecord{}, err
	}
	res, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op: OpUpdateCronJob, Now: time.Now().UTC(), CronJobID: id, ExpectedVersion: expectedVersion, CronJob: &nextCJ,
	})
	if err != nil {
		return domain.CronJobRecord{}, err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.CronJobRecord{}, err
	}
	return res.CronJob, compactErr
}

// FinalizeDeleteCronJob 在确认无残留子 Job 后物理移除 CronJob 并墓碑化 "cj:" 幂等键。
func (s *Store) FinalizeDeleteCronJob(id string, expectedVersion uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errStoreClosed
	}
	_, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op: OpFinalizeDeleteCronJob, Now: time.Now().UTC(), CronJobID: id, ExpectedVersion: expectedVersion,
	})
	if err != nil {
		return err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return err
	}
	return compactErr
}

// ScheduleCronJobRun 在单条 WAL 帧中原子执行 CronJob 槽位校验、并发策略处置、子 Job 派生与 LastScheduleTime 推进。
func (s *Store) ScheduleCronJobRun(cronJobID string, expectedVersion uint64, scheduledAt time.Time, jobID, jobName string) (ScheduleCronJobResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ScheduleCronJobResult{}, errStoreClosed
	}
	res, walRec, noOp, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op:              OpScheduleCronJobRun,
		Now:             time.Now().UTC(),
		CronJobID:       cronJobID,
		ExpectedVersion: expectedVersion,
		ScheduledAt:     scheduledAt.UTC().Truncate(time.Minute),
		JobID:           jobID,
		JobName:         jobName,
	})
	if err != nil {
		return ScheduleCronJobResult{}, err
	}
	if noOp {
		return ScheduleCronJobResult{CronJob: res.CronJob, Replayed: res.Replayed}, nil
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return ScheduleCronJobResult{}, err
	}
	return ScheduleCronJobResult{
		Job:            res.Job,
		CronJob:        res.CronJob,
		SupersededJobs: res.SupersededJobs,
		Created:        !res.Replayed,
		Replayed:       res.Replayed,
	}, compactErr
}

func (s *Store) GetCronJob(idOrName string) (domain.CronJobRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.GetCronJob(idOrName)
}

func (s *Store) GetCronJobInNamespace(namespace, idOrName string) (domain.CronJobRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.GetCronJobInNamespace(namespace, idOrName)
}

func (s *Store) ListCronJobs(filter WorkloadFilter) []domain.CronJobRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.ListCronJobs(filter)
}

// CreateStatefulSet 创建 StatefulSet 记录并按 "sts:" 分桶登记幂等键。
func (s *Store) CreateStatefulSet(rec domain.StatefulSetRecord, idempotencyKey, specHash string) (domain.StatefulSetRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.StatefulSetRecord{}, false, errStoreClosed
	}
	res, walRec, noOp, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op: OpCreateStatefulSet, Now: time.Now().UTC(), StatefulSet: &rec, IdempotencyKey: idempotencyKey, SpecHash: specHash,
	})
	if err != nil {
		return domain.StatefulSetRecord{}, false, err
	}
	if noOp {
		return res.StatefulSet, res.Replayed, nil
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.StatefulSetRecord{}, false, err
	}
	return res.StatefulSet, false, compactErr
}

// UpdateStatefulSet 在 CAS 乐观锁保护下执行 mutate 并持久化 StatefulSet 变更。
func (s *Store) UpdateStatefulSet(id string, expectedVersion uint64, mutate func(*domain.StatefulSetRecord) error) (domain.StatefulSetRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.StatefulSetRecord{}, errStoreClosed
	}
	oldSTS, ok := s.engine.statefulSets[id]
	if !ok {
		return domain.StatefulSetRecord{}, ErrNotFound
	}
	if oldSTS.Version != expectedVersion {
		return domain.StatefulSetRecord{}, ErrVersionConflict
	}
	nextSTS := domain.CloneStatefulSetRecord(oldSTS)
	if err := mutate(&nextSTS); err != nil {
		return domain.StatefulSetRecord{}, err
	}
	res, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op: OpUpdateStatefulSet, Now: time.Now().UTC(), StatefulSetID: id, ExpectedVersion: expectedVersion, StatefulSet: &nextSTS,
	})
	if err != nil {
		return domain.StatefulSetRecord{}, err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.StatefulSetRecord{}, err
	}
	return res.StatefulSet, compactErr
}

// FinalizeDeleteStatefulSet 在确认无残留归属容器后物理移除 StatefulSet 并墓碑化 "sts:" 幂等键。
func (s *Store) FinalizeDeleteStatefulSet(id string, expectedVersion uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errStoreClosed
	}
	_, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op: OpFinalizeDeleteStatefulSet, Now: time.Now().UTC(), StatefulSetID: id, ExpectedVersion: expectedVersion,
	})
	if err != nil {
		return err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return err
	}
	return compactErr
}

func (s *Store) GetStatefulSet(idOrName string) (domain.StatefulSetRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.GetStatefulSet(idOrName)
}

func (s *Store) GetStatefulSetInNamespace(namespace, idOrName string) (domain.StatefulSetRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.GetStatefulSetInNamespace(namespace, idOrName)
}

func (s *Store) ListStatefulSets(filter WorkloadFilter) []domain.StatefulSetRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.ListStatefulSets(filter)
}

// AppendEvent 为事件分配单调递增的 Seq，经 WAL 同步落盘后更新有界事件账本并向订阅者非阻塞广播。
// 当返回 errors.Is(err, ErrCompactFailed) 时，WAL 刷盘、内存更新与订阅者广播均已完成，调用方不应重试追加。
func (s *Store) AppendEvent(ev domain.EventRecord) (domain.EventRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.EventRecord{}, errStoreClosed
	}

	res, walRec, _, err := s.engine.PrepareCommand(s.engine.LastSeq()+1, Command{
		Op:    OpAppendEvent,
		Now:   time.Now().UTC(),
		Event: &ev,
	})
	if err != nil {
		return domain.EventRecord{}, err
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.EventRecord{}, err
	}
	return res.Event, compactErr
}

// ListEvents 按过滤条件与游标窗口返回事件副本切片，结果始终按 Seq 升序排列。
func (s *Store) ListEvents(filter EventFilter) []domain.EventRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.engine.ListEvents(filter)
}

// SubscribeEvents 注册实时事件订阅通道并返回幂等的 unsubscribe 函数。
// 慢消费者缓冲满时新事件会被丢弃而非阻塞 AppendEvent；通道会在 unsubscribe 或 Store.Close 时安全关闭。
func (s *Store) SubscribeEvents(bufSize int) (<-chan domain.EventRecord, func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		closedCh := make(chan domain.EventRecord)
		close(closedCh)
		return closedCh, func() {}
	}

	id, ch := s.engine.AddSubscriber(bufSize)
	var once sync.Once
	unsubscribe := func() {
		once.Do(func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			// 与 Close() 共用写锁并复核存在性，确保并发退订与关闭时通道只会关闭一次。
			s.engine.RemoveSubscriber(id)
		})
	}
	return ch, unsubscribe
}

// Compact 持锁生成当前全量内存状态的原子快照并清空已覆盖的 WAL。
func (s *Store) Compact() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errStoreClosed
	}
	return s.compactLocked()
}

// commitWAL 严格遵循“先 WAL 刷盘再改内存”，提交后广播实时事件，若达到压缩阈值则立即执行原子快照压缩。
// 广播必须在 compactLocked 之前执行，确保即使返回 ErrCompactFailed，订阅者也已收到该已提交事件。
// 返回值拆分 compactErr 与 walErr：walErr 非空表示事务未提交；compactErr 非空表示事务已提交但后台压缩失败。
func (s *Store) commitWAL(rec walRecord) (compactErr error, walErr error) {
	if err := s.wal.append(rec); err != nil {
		return nil, err
	}
	s.engine.ApplyWALRecord(rec)
	if rec.Event != nil {
		s.engine.BroadcastEvent(*rec.Event)
	}
	s.walRecords++
	if s.walRecords >= s.cfg.CompactThreshold {
		if err := s.compactLocked(); err != nil {
			// 包装 ErrCompactFailed 哨兵，让调用方明确区分“未提交”与“已提交但自动压缩失败”。
			return fmt.Errorf("%w: after seq=%d: %w", ErrCompactFailed, rec.Seq, err), nil
		}
	}
	return nil, nil
}

// compactLocked 在持有 Store.mu 写锁期间执行快照替换与 WAL 轮转，防止并发写入在压缩窗口内丢失。
func (s *Store) compactLocked() error {
	if err := saveSnapshot(s.snapPath, s.engine.ExportSnapshot()); err != nil {
		return err
	}
	if err := s.wal.reset(); err != nil {
		return err
	}
	s.walRecords = 0
	return nil
}
