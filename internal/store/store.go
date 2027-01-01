package store

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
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
}

// EventFilter 定义集群事件查询过滤与游标分页条件；空字符串字段表示不限制对应维度。
// SinceSeq == 0 时按尾部窗口返回最新 Limit 条（结果仍保持 Seq 升序）；
// SinceSeq > 0 时按前向游标返回 Seq > SinceSeq 中最早的 Limit 条（结果保持 Seq 升序）。
type EventFilter struct {
	ResourceKind string
	ResourceID   string
	NodeID       string
	Reason       string
	SinceSeq     uint64
	Limit        int
}

// ContainerFilter 定义容器列表查询的等值过滤条件；空字段表示不限制该维度。
type ContainerFilter struct {
	NodeID       string
	DesiredState domain.DesiredState
	ActualState  domain.ActualState
}

// Store 提供基于内存镜像 + CRC32 WAL 先写刷盘 + 原子快照压缩的单机强一致事务存储。
// 所有写操作在 mu 写锁保护下按“克隆校验 -> WAL Append+Sync -> 更新内存 -> 按需 Compact”顺序提交，
// 保证落盘失败时内存状态绝不出现脏改，读操作均返回深拷贝防止外部无锁修改引发数据竞态。
type Store struct {
	mu          sync.RWMutex
	cfg         StoreConfig
	snapPath    string
	wal         *walLog
	walRecords  int
	lastSeq     uint64
	nodes       map[string]domain.NodeRecord
	containers  map[string]domain.ContainerRecord
	idempotency map[string]domain.IdempotencyRecord
	// eventSeq 为独立于 WAL 事务 lastSeq 的事件单调序列号，避免节点/容器变更造成事件游标无谓跳号。
	eventSeq    uint64
	events      []domain.EventRecord
	nextSubID   uint64
	subscribers map[uint64]chan domain.EventRecord
	closed      bool
}

// Open 初始化数据目录、加载最近原子快照并重放增量 WAL 恢复完整内存状态。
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

	s := &Store{
		cfg:         cfg,
		snapPath:    snapPath,
		wal:         wal,
		walRecords:  len(records),
		lastSeq:     snap.LastSeq,
		nodes:       snap.Nodes,
		containers:  snap.Containers,
		idempotency: snap.Idempotency,
		events:      cloneEventsSlice(snap.Events),
		subscribers: make(map[uint64]chan domain.EventRecord),
	}
	// 先从快照事件中恢复最大 Seq，再执行裁剪；这样即使重启时调小了 MaxEvents，也不会丢失序列号单调性。
	for _, ev := range s.events {
		if ev.Seq > s.eventSeq {
			s.eventSeq = ev.Seq
		}
	}
	s.trimEventsLocked()

	for _, rec := range records {
		// 若上次 Compact 已完成 state.snap 原子重命名但在清空 WAL 前崩溃，
		// WAL 中可能残留 seq <= snap.LastSeq 的已快照记录，跳过以保持幂等恢复。
		if rec.Seq <= s.lastSeq {
			continue
		}
		s.applyWALRecord(rec)
	}
	return s, nil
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
	for id, ch := range s.subscribers {
		delete(s.subscribers, id)
		close(ch)
	}
	return s.wal.close()
}

// CreateContainer 创建待调度容器记录，并原子校验/持久化幂等键。
// 若幂等键命中未删除且 specHash 一致的已有记录，直接返回原记录且 replayed=true；
// 若命中不同 specHash 返回 ErrIdempotencyConflict；若命中已删除墓碑返回 ErrIdempotencyDeleted。
// 为防止绕过节点资源与端口预扣，新建记录严禁预填 NodeID，且初始 ActualState 仅允许为空或 ActualPending。
// 若返回 errors.Is(err, ErrCompactFailed)，表示事务已提交落盘，仅自动快照压缩失败，不应重试。
func (s *Store) CreateContainer(rec domain.ContainerRecord, idempotencyKey, specHash string) (domain.ContainerRecord, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.ContainerRecord{}, false, errStoreClosed
	}

	if idempotencyKey != "" {
		if idem, ok := s.idempotency[idempotencyKey]; ok {
			if idem.Deleted {
				return domain.ContainerRecord{}, false, ErrIdempotencyDeleted
			}
			if idem.SpecHash != specHash {
				return domain.ContainerRecord{}, false, ErrIdempotencyConflict
			}
			existing, exists := s.containers[idem.ContainerID]
			if !exists {
				// 理论不变量兜底：索引指向已移除容器时视同墓碑，防止误创建。
				return domain.ContainerRecord{}, false, ErrIdempotencyDeleted
			}
			return cloneContainer(existing), true, nil
		}
	}

	if rec.ID == "" {
		return domain.ContainerRecord{}, false, errors.New("container id must not be empty")
	}
	if _, exists := s.containers[rec.ID]; exists {
		return domain.ContainerRecord{}, false, fmt.Errorf("container %s already exists", rec.ID)
	}
	// 创建入口只接受待调度容器，避免调用方预填 NodeID 或活跃状态绕过 AssignContainer 的资源/端口预扣。
	if rec.NodeID != "" {
		return domain.ContainerRecord{}, false, fmt.Errorf("create container %s must not pre-assign node_id %q", rec.ID, rec.NodeID)
	}
	if rec.ActualState != "" && rec.ActualState != domain.ActualPending {
		return domain.ContainerRecord{}, false, fmt.Errorf("create container %s initial actual_state must be empty or %q, got %q", rec.ID, domain.ActualPending, rec.ActualState)
	}

	now := time.Now().UTC()
	next := cloneContainer(rec)
	next.Spec = next.Spec.Normalized()
	next.AssignedPorts = normalizePorts(next.AssignedPorts)
	if next.DesiredState == "" {
		next.DesiredState = domain.DesiredRunning
	}
	if next.ActualState == "" {
		next.ActualState = domain.ActualPending
	}
	if next.Version == 0 {
		next.Version = 1
	}
	if next.CreatedAt.IsZero() {
		next.CreatedAt = now
	}
	if next.UpdatedAt.IsZero() {
		next.UpdatedAt = next.CreatedAt
	}

	walRec := walRecord{
		Seq:       s.lastSeq + 1,
		Type:      walOpCreateContainer,
		Container: ptrContainer(cloneContainer(next)),
	}
	if idempotencyKey != "" {
		walRec.Idempotencies = []domain.IdempotencyRecord{{
			Key:         idempotencyKey,
			SpecHash:    specHash,
			ContainerID: next.ID,
			Deleted:     false,
			CreatedAt:   now,
		}}
	}

	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.ContainerRecord{}, false, err
	}
	return cloneContainer(next), false, compactErr
}

// AssignContainer 原子将容器分配至目标节点：
// 校验容器版本、节点 Ready 且未 Draining、三维资源充足以及静态 HostPort 无冲突，
// 同时递增 Container.Version 与 PlacementEpoch 并预扣节点资源与端口。
// 若容器原先在同节点 Stopped/Failed 保留了 DiskMB，会先扣除旧持有再计入完整需求，避免原地唤醒双扣磁盘。
// 若返回 errors.Is(err, ErrCompactFailed)，表示事务已提交落盘，仅自动快照压缩失败，不应重试。
func (s *Store) AssignContainer(containerID, nodeID string, expectedContainerVersion uint64) (domain.ContainerRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.ContainerRecord{}, errStoreClosed
	}

	oldC, ok := s.containers[containerID]
	if !ok {
		return domain.ContainerRecord{}, ErrNotFound
	}
	if oldC.Version != expectedContainerVersion {
		return domain.ContainerRecord{}, ErrVersionConflict
	}
	if oldC.DesiredState == domain.DesiredDeleted {
		return domain.ContainerRecord{}, fmt.Errorf("cannot assign deleted container %s", containerID)
	}

	targetNode, ok := s.nodes[nodeID]
	if !ok {
		return domain.ContainerRecord{}, ErrNotFound
	}
	if targetNode.Connectivity != domain.NodeReady || targetNode.Draining {
		return domain.ContainerRecord{}, fmt.Errorf("%w: node=%s connectivity=%s draining=%v",
			ErrNodeNotSchedulable, nodeID, targetNode.Connectivity, targetNode.Draining)
	}

	oldHeld := containerHeldResources(oldC)
	nextTarget := cloneNode(targetNode)
	var modifiedNodes []domain.NodeRecord

	if oldC.NodeID == nodeID {
		// 同节点重分配（典型场景：Stop 后原地 Start）：先释放已保留的 DiskMB 再校验完整三维需求，防止双扣磁盘。
		nextTarget.Allocated = nextTarget.Allocated.Sub(oldHeld)
		removePortsByOwner(nextTarget.AllocatedPorts, oldC.ID)
	} else if oldC.NodeID != "" {
		// 跨节点迁移：同步释放原节点上的残余资源（含磁盘）与端口占用。
		if oldNode, exists := s.nodes[oldC.NodeID]; exists {
			nextOld := cloneNode(oldNode)
			nextOld.Allocated = nextOld.Allocated.Sub(oldHeld)
			removePortsByOwner(nextOld.AllocatedPorts, oldC.ID)
			nextOld.Version++
			modifiedNodes = append(modifiedNodes, nextOld)
		}
	}

	if !domain.ResourceFits(nextTarget.Capacity, nextTarget.Allocated, oldC.Spec.Resources) {
		return domain.ContainerRecord{}, fmt.Errorf("%w: node=%s container=%s", ErrInsufficientResource, nodeID, containerID)
	}
	if err := reservePorts(&nextTarget, oldC.ID, staticHostPorts(oldC.Spec.Ports)); err != nil {
		return domain.ContainerRecord{}, err
	}
	nextTarget.Allocated = nextTarget.Allocated.Add(oldC.Spec.Resources)
	nextTarget.Version++
	modifiedNodes = append(modifiedNodes, nextTarget)

	nextC := cloneContainer(oldC)
	nextC.NodeID = nodeID
	nextC.ActualState = domain.ActualScheduled
	// 每次重新绑定调度均单调递增 PlacementEpoch，用于围栏拦截旧节点滞后的僵尸心跳。
	nextC.PlacementEpoch++
	nextC.Version++
	nextC.AssignedPorts = nil
	nextC.StatusMessage = ""
	nextC.Pid = 0
	nextC.ExitCode = 0
	nextC.UpdatedAt = time.Now().UTC()

	walRec := walRecord{
		Seq:       s.lastSeq + 1,
		Type:      walOpUpdateContainer,
		Nodes:     modifiedNodes,
		Container: ptrContainer(cloneContainer(nextC)),
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.ContainerRecord{}, err
	}
	return cloneContainer(nextC), compactErr
}

// UpdateContainerState 在 CAS 乐观锁保护下执行容器状态变更，并在同一 WAL 事务中维护节点资源与端口账本：
//   - 进入 ActualPending 时强制清空 NodeID 与 AssignedPorts，并释放原节点全部资源（含 DiskMB）与端口；
//   - 进入 ActualStopped/ActualFailed 时清空 AssignedPorts，释放 CPU/内存与全部端口，保留 DiskMB 直到删除或迁移；
//   - 活跃状态下上报动态 AssignedPorts 时，原子校验冲突并同步更新 NodeRecord.AllocatedPorts。
//
// 若返回 errors.Is(err, ErrCompactFailed)，表示事务已提交落盘，仅自动快照压缩失败，不应重试。
func (s *Store) UpdateContainerState(containerID string, expectedVersion uint64, mutate func(*domain.ContainerRecord) error) (domain.ContainerRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.ContainerRecord{}, errStoreClosed
	}

	oldC, ok := s.containers[containerID]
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
	if nextC.ID != oldC.ID {
		return domain.ContainerRecord{}, errors.New("container id is immutable")
	}

	nextC.Spec = nextC.Spec.Normalized()
	nextC.AssignedPorts = normalizePorts(nextC.AssignedPorts)
	// Pending 表示脱离任何节点等待重调度；Stopped/Failed 表示进程已停止，清理动态端口防账本残留。
	if nextC.ActualState == domain.ActualPending {
		nextC.NodeID = ""
		nextC.AssignedPorts = nil
	} else if nextC.ActualState == domain.ActualStopped || nextC.ActualState == domain.ActualFailed {
		nextC.AssignedPorts = nil
	}

	modifiedNodes, err := s.reconcileNodesForContainerChange(oldC, nextC)
	if err != nil {
		return domain.ContainerRecord{}, err
	}

	nextC.Version = oldC.Version + 1
	if nextC.UpdatedAt.Equal(oldC.UpdatedAt) {
		nextC.UpdatedAt = time.Now().UTC()
	}

	walRec := walRecord{
		Seq:       s.lastSeq + 1,
		Type:      walOpUpdateContainer,
		Nodes:     modifiedNodes,
		Container: ptrContainer(cloneContainer(nextC)),
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.ContainerRecord{}, err
	}
	return cloneContainer(nextC), compactErr
}

// FinalizeDeleteContainer 在容器完成清理确认后释放其全部残余资源（含保留的 DiskMB）与端口，
// 删除活跃容器记录，并将关联的幂等键标记为 Deleted=true 墓碑防止延迟重试误复活。
// 若返回 errors.Is(err, ErrCompactFailed)，表示事务已提交落盘，仅自动快照压缩失败，不应重试。
func (s *Store) FinalizeDeleteContainer(containerID string, expectedVersion uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errStoreClosed
	}

	oldC, ok := s.containers[containerID]
	if !ok {
		return ErrNotFound
	}
	if oldC.Version != expectedVersion {
		return ErrVersionConflict
	}

	var modifiedNodes []domain.NodeRecord
	if oldC.NodeID != "" {
		if node, exists := s.nodes[oldC.NodeID]; exists {
			nextNode := cloneNode(node)
			nextNode.Allocated = nextNode.Allocated.Sub(containerHeldResources(oldC))
			removePortsByOwner(nextNode.AllocatedPorts, oldC.ID)
			nextNode.Version++
			modifiedNodes = append(modifiedNodes, nextNode)
		}
	}

	var tombstones []domain.IdempotencyRecord
	for _, idem := range s.idempotency {
		if idem.ContainerID == containerID && !idem.Deleted {
			idem.Deleted = true
			tombstones = append(tombstones, idem)
		}
	}

	walRec := walRecord{
		Seq:               s.lastSeq + 1,
		Type:              walOpDeleteContainer,
		Nodes:             modifiedNodes,
		DeleteContainerID: containerID,
		Idempotencies:     tombstones,
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return err
	}
	return compactErr
}

// RollbackUnscheduledContainer 在 FailFast 创建未能成功调度时，无墓碑地原子撤销未分配容器及其幂等键：
// 仅当记录存在、Version 匹配且处于 ActualPending && NodeID == "" 时才物理删除容器与对应 IdempotencyRecord，
// 避免像 FinalizeDeleteContainer 那样留下 Deleted=true 墓碑导致容量恢复后同一幂等键无法重试。
// 若记录不存在、版本已变或已被并发调度绑定节点，则不做任何修改并返回 reclaimed=false, err=nil。
// 若返回 errors.Is(err, ErrCompactFailed) 且 reclaimed=true，表示回滚事务已提交落盘，仅自动压缩失败，不应重试。
func (s *Store) RollbackUnscheduledContainer(containerID string, expectedVersion uint64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return false, errStoreClosed
	}

	oldC, ok := s.containers[containerID]
	if !ok {
		return false, nil
	}
	if oldC.Version != expectedVersion {
		return false, nil
	}
	// 写锁内复核容器仍未脱离 Pending 且未绑定任何节点，防止误删刚被后台 SchedulePending 抢先调度的实例。
	if oldC.ActualState != domain.ActualPending || oldC.NodeID != "" {
		return false, nil
	}

	var delKeys []string
	for key, idem := range s.idempotency {
		// 仅物理移除尚未墓碑化的关联幂等键，保持已删除历史墓碑的不变性。
		if idem.ContainerID == containerID && !idem.Deleted {
			delKeys = append(delKeys, key)
		}
	}
	sort.Strings(delKeys)

	walRec := walRecord{
		Seq:                   s.lastSeq + 1,
		Type:                  walOpRollbackContainer,
		DeleteContainerID:     containerID,
		DeleteIdempotencyKeys: delKeys,
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return false, err
	}
	return true, compactErr
}

// UpsertNode 新增或替换节点记录，并自动维护单调递增的节点版本号。
// 注意：若节点重连注册需保留既有 Allocated、AllocatedPorts 与 Draining 标记，调用方应使用 UpdateNode。
// 若返回 errors.Is(err, ErrCompactFailed)，表示事务已提交落盘，仅自动快照压缩失败，不应重试。
func (s *Store) UpsertNode(node domain.NodeRecord) (domain.NodeRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.NodeRecord{}, errStoreClosed
	}
	if node.ID == "" {
		return domain.NodeRecord{}, errors.New("node id must not be empty")
	}

	next := cloneNode(node)
	if existing, exists := s.nodes[node.ID]; exists {
		next.Version = existing.Version + 1
	} else if next.Version == 0 {
		next.Version = 1
	}

	walRec := walRecord{
		Seq:   s.lastSeq + 1,
		Type:  walOpUpsertNode,
		Nodes: []domain.NodeRecord{cloneNode(next)},
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.NodeRecord{}, err
	}
	return cloneNode(next), compactErr
}

// UpdateNode 在 CAS 乐观锁保护下修改节点记录（如续约心跳、切换 Draining 或更新连通性状态）。
// 若返回 errors.Is(err, ErrCompactFailed)，表示事务已提交落盘，仅自动快照压缩失败，不应重试。
func (s *Store) UpdateNode(nodeID string, expectedVersion uint64, mutate func(*domain.NodeRecord) error) (domain.NodeRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.NodeRecord{}, errStoreClosed
	}

	oldN, ok := s.nodes[nodeID]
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
	if nextN.ID != oldN.ID {
		return domain.NodeRecord{}, errors.New("node id is immutable")
	}
	nextN.Version = oldN.Version + 1

	walRec := walRecord{
		Seq:   s.lastSeq + 1,
		Type:  walOpUpsertNode,
		Nodes: []domain.NodeRecord{cloneNode(nextN)},
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.NodeRecord{}, err
	}
	return cloneNode(nextN), compactErr
}

// GetContainer 返回指定容器的深拷贝副本；不存在时返回 ErrNotFound。
func (s *Store) GetContainer(id string) (domain.ContainerRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, ok := s.containers[id]
	if !ok {
		return domain.ContainerRecord{}, ErrNotFound
	}
	return cloneContainer(rec), nil
}

// ListContainers 按过滤条件返回容器深拷贝切片，并按 CreatedAt 升序、ID 升序稳定排序，便于 FIFO 调度。
func (s *Store) ListContainers(filter ContainerFilter) []domain.ContainerRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]domain.ContainerRecord, 0, len(s.containers))
	for _, rec := range s.containers {
		if filter.NodeID != "" && rec.NodeID != filter.NodeID {
			continue
		}
		if filter.DesiredState != "" && rec.DesiredState != filter.DesiredState {
			continue
		}
		if filter.ActualState != "" && rec.ActualState != filter.ActualState {
			continue
		}
		out = append(out, cloneContainer(rec))
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].ID < out[j].ID
	})
	return out
}

// GetNode 返回指定节点的深拷贝副本；不存在时返回 ErrNotFound。
func (s *Store) GetNode(id string) (domain.NodeRecord, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	node, ok := s.nodes[id]
	if !ok {
		return domain.NodeRecord{}, ErrNotFound
	}
	return cloneNode(node), nil
}

// ListNodes 返回全部节点的深拷贝切片，按 ID 字典序稳定排序。
func (s *Store) ListNodes() []domain.NodeRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make([]domain.NodeRecord, 0, len(s.nodes))
	for _, node := range s.nodes {
		out = append(out, cloneNode(node))
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

// AppendEvent 为事件分配单调递增的 Seq，经 WAL 同步落盘后更新有界事件账本并向订阅者非阻塞广播。
// 当返回 errors.Is(err, ErrCompactFailed) 时，WAL 刷盘、内存更新与订阅者广播均已完成，调用方不应重试追加。
func (s *Store) AppendEvent(ev domain.EventRecord) (domain.EventRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return domain.EventRecord{}, errStoreClosed
	}

	next := cloneEvent(ev)
	next.Seq = s.eventSeq + 1
	if next.ID == "" {
		next.ID = fmt.Sprintf("ev-%d", next.Seq)
	}
	if next.Timestamp.IsZero() {
		next.Timestamp = time.Now().UTC()
	}
	if next.Type == "" {
		// 未显式指定严重级别时默认归为 Normal，避免空枚举值污染展示与过滤。
		next.Type = domain.EventNormal
	}

	walRec := walRecord{
		Seq:   s.lastSeq + 1,
		Type:  walOpAppendEvent,
		Event: ptrEvent(cloneEvent(next)),
	}
	compactErr, err := s.commitWAL(walRec)
	if err != nil {
		return domain.EventRecord{}, err
	}
	return cloneEvent(next), compactErr
}

// ListEvents 按过滤条件与游标窗口返回事件副本切片，结果始终按 Seq 升序排列。
// SinceSeq == 0 时从尾部倒序扫描最新 Limit 条后反转，确保监控看板与 CLI 默认看到最新动态；
// SinceSeq > 0 时从头正序扫描 Seq > SinceSeq 中最早的 Limit 条，保障游标翻页无遗漏。
func (s *Store) ListEvents(filter EventFilter) []domain.EventRecord {
	s.mu.RLock()
	defer s.mu.RUnlock()

	limit := filter.Limit
	if limit <= 0 {
		limit = defaultEventListLimit
	} else if limit > maxEventListLimit {
		limit = maxEventListLimit
	}

	if filter.SinceSeq > 0 {
		out := make([]domain.EventRecord, 0, min(limit, len(s.events)))
		for _, ev := range s.events {
			if ev.Seq <= filter.SinceSeq || !matchEvent(ev, filter) {
				continue
			}
			out = append(out, cloneEvent(ev))
			if len(out) >= limit {
				break
			}
		}
		return out
	}

	out := make([]domain.EventRecord, 0, min(limit, len(s.events)))
	for i := len(s.events) - 1; i >= 0; i-- {
		ev := s.events[i]
		if !matchEvent(ev, filter) {
			continue
		}
		out = append(out, cloneEvent(ev))
		if len(out) >= limit {
			break
		}
	}
	// 倒序采集后原地反转，使返回窗口保持与其他查询一致的 Seq 升序契约。
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return out
}

// SubscribeEvents 注册实时事件订阅通道并返回幂等的 unsubscribe 函数。
// 慢消费者缓冲满时新事件会被丢弃而非阻塞 AppendEvent；通道会在 unsubscribe 或 Store.Close 时安全关闭。
func (s *Store) SubscribeEvents(bufSize int) (<-chan domain.EventRecord, func()) {
	if bufSize <= 0 {
		bufSize = defaultEventSubBufSize
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		closedCh := make(chan domain.EventRecord)
		close(closedCh)
		return closedCh, func() {}
	}

	id := s.nextSubID
	s.nextSubID++
	ch := make(chan domain.EventRecord, bufSize)
	s.subscribers[id] = ch

	var once sync.Once
	unsubscribe := func() {
		once.Do(func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			// 与 Close() 共用写锁并复核存在性，确保并发退订与关闭时通道只会关闭一次。
			if sub, ok := s.subscribers[id]; ok {
				delete(s.subscribers, id)
				close(sub)
			}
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
	s.applyWALRecord(rec)
	if rec.Event != nil {
		s.broadcastEventLocked(*rec.Event)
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

// applyWALRecord 将已落盘的 WAL 记录幂等应用至内存索引并推进 lastSeq。
func (s *Store) applyWALRecord(rec walRecord) {
	for _, node := range rec.Nodes {
		s.nodes[node.ID] = cloneNode(node)
	}
	if rec.Container != nil {
		s.containers[rec.Container.ID] = cloneContainer(*rec.Container)
	}
	if rec.DeleteContainerID != "" {
		delete(s.containers, rec.DeleteContainerID)
	}
	for _, idem := range rec.Idempotencies {
		s.idempotency[idem.Key] = idem
	}
	for _, key := range rec.DeleteIdempotencyKeys {
		delete(s.idempotency, key)
	}
	if rec.Event != nil {
		ev := cloneEvent(*rec.Event)
		if ev.Seq > s.eventSeq {
			s.eventSeq = ev.Seq
		}
		s.events = append(s.events, ev)
		s.trimEventsLocked()
	}
	s.lastSeq = rec.Seq
}

// trimEventsLocked 在超出 MaxEvents 时淘汰最旧头部事件并拷贝至新切片，
// 避免长期只前移切片头指针导致旧底层数组无法被 GC 回收。
func (s *Store) trimEventsLocked() {
	if len(s.events) <= s.cfg.MaxEvents {
		return
	}
	excess := len(s.events) - s.cfg.MaxEvents
	trimmed := make([]domain.EventRecord, s.cfg.MaxEvents)
	copy(trimmed, s.events[excess:])
	s.events = trimmed
}

// broadcastEventLocked 在持有 Store.mu 写锁期间向全部活跃订阅者非阻塞投递事件。
// 因 Close 与 unsubscribe 同样持写锁移除并关闭通道，此处发送不存在向已关闭通道写入的竞态。
func (s *Store) broadcastEventLocked(ev domain.EventRecord) {
	for _, ch := range s.subscribers {
		select {
		case ch <- cloneEvent(ev):
		default:
			// 慢消费者缓冲已满时直接丢弃，防止单个客户端卡死 Store 写锁。
		}
	}
}

// compactLocked 在持有 Store.mu 写锁期间执行快照替换与 WAL 轮转，防止并发写入在压缩窗口内丢失。
func (s *Store) compactLocked() error {
	snap := StateSnapshot{
		LastSeq:     s.lastSeq,
		Nodes:       make(map[string]domain.NodeRecord, len(s.nodes)),
		Containers:  make(map[string]domain.ContainerRecord, len(s.containers)),
		Idempotency: make(map[string]domain.IdempotencyRecord, len(s.idempotency)),
		Events:      cloneEventsSlice(s.events),
	}
	for k, v := range s.nodes {
		snap.Nodes[k] = cloneNode(v)
	}
	for k, v := range s.containers {
		snap.Containers[k] = cloneContainer(v)
	}
	for k, v := range s.idempotency {
		snap.Idempotency[k] = v
	}

	if err := saveSnapshot(s.snapPath, snap); err != nil {
		return err
	}
	if err := s.wal.reset(); err != nil {
		return err
	}
	s.walRecords = 0
	return nil
}

// reconcileNodesForContainerChange 根据变更前后的 ContainerRecord 计算并校验关联节点的资源与端口变更。
func (s *Store) reconcileNodesForContainerChange(oldC, nextC domain.ContainerRecord) ([]domain.NodeRecord, error) {
	oldHeld := containerHeldResources(oldC)
	newHeld := containerHeldResources(nextC)

	var modified []domain.NodeRecord
	if oldC.NodeID != nextC.NodeID {
		if oldC.NodeID != "" {
			if oldNode, exists := s.nodes[oldC.NodeID]; exists {
				nextOld := cloneNode(oldNode)
				nextOld.Allocated = nextOld.Allocated.Sub(oldHeld)
				removePortsByOwner(nextOld.AllocatedPorts, oldC.ID)
				nextOld.Version++
				modified = append(modified, nextOld)
			}
		}
		if nextC.NodeID != "" {
			newNode, exists := s.nodes[nextC.NodeID]
			if !exists {
				return nil, fmt.Errorf("%w: target node %s", ErrNotFound, nextC.NodeID)
			}
			nextNew := cloneNode(newNode)
			if !domain.ResourceFits(nextNew.Capacity, nextNew.Allocated, newHeld) {
				return nil, fmt.Errorf("%w: node=%s container=%s", ErrInsufficientResource, nextC.NodeID, nextC.ID)
			}
			if isContainerActiveState(nextC.ActualState) {
				if err := reservePorts(&nextNew, nextC.ID, desiredActivePorts(nextC)); err != nil {
					return nil, err
				}
			}
			nextNew.Allocated = nextNew.Allocated.Add(newHeld)
			nextNew.Version++
			modified = append(modified, nextNew)
		}
		return modified, nil
	}

	if nextC.NodeID == "" {
		return nil, nil
	}
	node, exists := s.nodes[nextC.NodeID]
	if !exists {
		return nil, nil
	}

	nextNode := cloneNode(node)
	changed := false
	if oldHeld != newHeld {
		released := nextNode.Allocated.Sub(oldHeld)
		// 仅当某维度预占量较变更前增大时校验容量，避免纯释放或元数据更新被历史超卖阻断。
		if newHeld.CPUMillis > oldHeld.CPUMillis ||
			newHeld.MemoryMB > oldHeld.MemoryMB ||
			newHeld.DiskMB > oldHeld.DiskMB {
			if !domain.ResourceFits(nextNode.Capacity, released, newHeld) {
				return nil, fmt.Errorf("%w: node=%s container=%s", ErrInsufficientResource, nextC.NodeID, nextC.ID)
			}
		}
		nextNode.Allocated = released.Add(newHeld)
		changed = true
	}

	if isContainerActiveState(nextC.ActualState) {
		portChanged, err := syncPortsForOwner(&nextNode, nextC.ID, desiredActivePorts(nextC))
		if err != nil {
			return nil, err
		}
		if portChanged {
			changed = true
		}
	} else {
		if removePortsByOwner(nextNode.AllocatedPorts, nextC.ID) {
			changed = true
		}
	}

	if !changed {
		return nil, nil
	}
	nextNode.Version++
	return []domain.NodeRecord{nextNode}, nil
}

// containerHeldResources 定义容器在其绑定节点上的资源预占口径，是全部资源加减的唯一真相来源：
//   - 未绑定节点或 Pending：0；
//   - Stopped / Failed 终态：仅保留 DiskMB，释放 CPU 与内存；
//   - 其余活跃状态（Scheduled/Starting/Running/Stopping）：持有全部三维资源。
func containerHeldResources(c domain.ContainerRecord) domain.ResourceSpec {
	if c.NodeID == "" || c.ActualState == domain.ActualPending {
		return domain.ResourceSpec{}
	}
	if c.ActualState == domain.ActualStopped || c.ActualState == domain.ActualFailed {
		return domain.ResourceSpec{DiskMB: c.Spec.Resources.DiskMB}
	}
	return c.Spec.Resources
}

func isContainerActiveState(state domain.ActualState) bool {
	return state != domain.ActualPending && state != domain.ActualStopped && state != domain.ActualFailed
}

func staticHostPorts(ports []domain.PortMapping) []int32 {
	var out []int32
	for _, p := range ports {
		if p.HostPort > 0 {
			out = append(out, p.HostPort)
		}
	}
	return out
}

// desiredActivePorts 汇总活跃容器需要占用的宿主机端口：静态声明端口与 Agent 上报的动态端口并集。
func desiredActivePorts(c domain.ContainerRecord) []int32 {
	out := staticHostPorts(c.Spec.Ports)
	for _, p := range c.AssignedPorts {
		if p.HostPort > 0 {
			out = append(out, p.HostPort)
		}
	}
	return out
}

// reservePorts 为容器原子校验并登记一组端口；若同一容器内出现重复端口或已被其他容器占用则返回 ErrPortConflict。
func reservePorts(node *domain.NodeRecord, ownerID string, ports []int32) error {
	if len(ports) == 0 {
		return nil
	}
	seen := make(map[int32]struct{}, len(ports))
	for _, port := range ports {
		if _, dup := seen[port]; dup {
			return fmt.Errorf("%w: duplicate host port %d for container %s", ErrPortConflict, port, ownerID)
		}
		seen[port] = struct{}{}
		if holder, taken := node.AllocatedPorts[port]; taken && holder != ownerID {
			return fmt.Errorf("%w: node=%s port=%d owned_by=%s requested_by=%s",
				ErrPortConflict, node.ID, port, holder, ownerID)
		}
	}
	if node.AllocatedPorts == nil {
		node.AllocatedPorts = make(map[int32]string, len(ports))
	}
	for _, port := range ports {
		node.AllocatedPorts[port] = ownerID
	}
	return nil
}

// syncPortsForOwner 将节点上归属 ownerID 的端口集合精确对账至 desiredPorts，返回是否发生实际变更。
func syncPortsForOwner(node *domain.NodeRecord, ownerID string, desiredPorts []int32) (bool, error) {
	desiredSet := make(map[int32]struct{}, len(desiredPorts))
	for _, port := range desiredPorts {
		if holder, taken := node.AllocatedPorts[port]; taken && holder != ownerID {
			return false, fmt.Errorf("%w: node=%s port=%d owned_by=%s requested_by=%s",
				ErrPortConflict, node.ID, port, holder, ownerID)
		}
		desiredSet[port] = struct{}{}
	}

	changed := false
	for port, holder := range node.AllocatedPorts {
		if holder != ownerID {
			continue
		}
		if _, keep := desiredSet[port]; !keep {
			delete(node.AllocatedPorts, port)
			changed = true
		}
	}
	if len(desiredSet) > 0 && node.AllocatedPorts == nil {
		node.AllocatedPorts = make(map[int32]string, len(desiredSet))
	}
	for port := range desiredSet {
		if node.AllocatedPorts[port] != ownerID {
			node.AllocatedPorts[port] = ownerID
			changed = true
		}
	}
	return changed, nil
}

// removePortsByOwner 释放节点上所有归属 ownerID 的宿主机端口，返回是否实际移除了条目。
func removePortsByOwner(allocatedPorts map[int32]string, ownerID string) bool {
	if len(allocatedPorts) == 0 {
		return false
	}
	removed := false
	for port, holder := range allocatedPorts {
		if holder == ownerID {
			delete(allocatedPorts, port)
			removed = true
		}
	}
	return removed
}

func normalizePorts(ports []domain.PortMapping) []domain.PortMapping {
	if len(ports) == 0 {
		return nil
	}
	out := make([]domain.PortMapping, len(ports))
	for i, p := range ports {
		out[i] = p.Normalized()
	}
	return out
}

func ptrContainer(c domain.ContainerRecord) *domain.ContainerRecord {
	return &c
}

func ptrEvent(ev domain.EventRecord) *domain.EventRecord {
	return &ev
}

func matchEvent(ev domain.EventRecord, filter EventFilter) bool {
	if filter.ResourceKind != "" && ev.ResourceKind != filter.ResourceKind {
		return false
	}
	if filter.ResourceID != "" && ev.ResourceID != filter.ResourceID {
		return false
	}
	if filter.NodeID != "" && ev.NodeID != filter.NodeID {
		return false
	}
	if filter.Reason != "" && ev.Reason != filter.Reason {
		return false
	}
	return true
}

// cloneEvent 当前 EventRecord 仅包含值类型字段，独立封装以保持与 cloneNode/cloneContainer 一致的隔离契约。
func cloneEvent(ev domain.EventRecord) domain.EventRecord {
	return ev
}

func cloneEventsSlice(src []domain.EventRecord) []domain.EventRecord {
	if len(src) == 0 {
		return nil
	}
	out := make([]domain.EventRecord, len(src))
	copy(out, src)
	return out
}

func cloneNode(n domain.NodeRecord) domain.NodeRecord {
	out := n
	if n.AllocatedPorts != nil {
		out.AllocatedPorts = make(map[int32]string, len(n.AllocatedPorts))
		for k, v := range n.AllocatedPorts {
			out.AllocatedPorts[k] = v
		}
	}
	if n.Labels != nil {
		out.Labels = make(map[string]string, len(n.Labels))
		for k, v := range n.Labels {
			out.Labels[k] = v
		}
	}
	return out
}

func cloneContainer(c domain.ContainerRecord) domain.ContainerRecord {
	out := c
	if c.Spec.Command != nil {
		out.Spec.Command = append([]string(nil), c.Spec.Command...)
	}
	if c.Spec.Args != nil {
		out.Spec.Args = append([]string(nil), c.Spec.Args...)
	}
	if c.Spec.Env != nil {
		out.Spec.Env = make(map[string]string, len(c.Spec.Env))
		for k, v := range c.Spec.Env {
			out.Spec.Env[k] = v
		}
	}
	if c.Spec.Ports != nil {
		out.Spec.Ports = append([]domain.PortMapping(nil), c.Spec.Ports...)
	}
	if c.Spec.NodeSelector != nil {
		out.Spec.NodeSelector = make(map[string]string, len(c.Spec.NodeSelector))
		for k, v := range c.Spec.NodeSelector {
			out.Spec.NodeSelector[k] = v
		}
	}
	if c.AssignedPorts != nil {
		out.AssignedPorts = append([]domain.PortMapping(nil), c.AssignedPorts...)
	}
	return out
}
