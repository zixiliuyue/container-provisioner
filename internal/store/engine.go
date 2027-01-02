package store

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

// deploymentIdempotencyPrefix 将 Deployment 幂等键与单容器幂等键隔离在同一 idempotency 表内，
// 防止两者使用相同原始幂等键或 ID 时相互覆盖或误写删除墓碑。
const deploymentIdempotencyPrefix = "dep:"

// StateEngine 持有控制面全部内存索引、确定性状态转移、资源/端口对账、有界事件账本与实时订阅分发。
// 单机 *Store 与多副本 *RaftStore 复用同一 StateEngine 实现，消除领域规则重复与行为分叉。
// 内部不读墙钟也不使用随机源，且不自带互斥锁；并发访问必须由外层（如 Store.mu / RaftStore.mu）串行保护。
type StateEngine struct {
	maxEvents       int
	lastSeq         uint64
	nodes           map[string]domain.NodeRecord
	containers      map[string]domain.ContainerRecord
	deployments     map[string]domain.DeploymentRecord
	deploymentNames map[string]string
	idempotency     map[string]domain.IdempotencyRecord
	// eventSeq 为独立于 WAL/Raft 事务 lastSeq 的事件单调序列号，避免节点/容器变更造成事件游标无谓跳号。
	eventSeq    uint64
	events      []domain.EventRecord
	nextSubID   uint64
	subscribers map[uint64]chan domain.EventRecord
}

// NewStateEngine 创建已完成 map 初始化的空状态机；maxEvents <= 0 时回落至 defaultMaxEvents(1000)。
func NewStateEngine(maxEvents int) *StateEngine {
	if maxEvents <= 0 {
		maxEvents = defaultMaxEvents
	}
	return &StateEngine{
		maxEvents:       maxEvents,
		nodes:           make(map[string]domain.NodeRecord),
		containers:      make(map[string]domain.ContainerRecord),
		deployments:     make(map[string]domain.DeploymentRecord),
		deploymentNames: make(map[string]string),
		idempotency:     make(map[string]domain.IdempotencyRecord),
		subscribers:     make(map[uint64]chan domain.EventRecord),
	}
}

// LastSeq 返回最近一次已应用到内存状态机的事务/日志序号。
func (e *StateEngine) LastSeq() uint64 {
	return e.lastSeq
}

// EventSeq 返回当前已分配的最大事件序列号。
func (e *StateEngine) EventSeq() uint64 {
	return e.eventSeq
}

// PrepareCommand 对单条 Command 执行无副作用校验并计算确定性 walRecord 与 ApplyResult。
// 调用前不会修改 StateEngine 任何内存状态，便于 *Store 在 wal.append 失败时保持零脏改，
// 也确保冲突/非法状态转移在任意副本上都返回相同结果而不污染状态机。
// 当返回 noOp=true 且 err=nil（如幂等重放或回滚未命中）时，调用方应跳过持久化与 ApplyWALRecord。
func (e *StateEngine) PrepareCommand(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	switch cmd.Op {
	case OpCreateContainer:
		return e.prepareCreateContainer(seq, cmd)
	case OpAssignContainer:
		return e.prepareAssignContainer(seq, cmd)
	case OpUpdateContainer:
		return e.prepareUpdateContainer(seq, cmd)
	case OpFinalizeDeleteContainer:
		return e.prepareFinalizeDeleteContainer(seq, cmd)
	case OpRollbackUnscheduledContainer:
		return e.prepareRollbackUnscheduledContainer(seq, cmd)
	case OpUpsertNode:
		return e.prepareUpsertNode(seq, cmd)
	case OpUpdateNode:
		return e.prepareUpdateNode(seq, cmd)
	case OpHeartbeatNode:
		return e.prepareHeartbeatNode(seq, cmd)
	case OpMarkNodeUnreachable:
		return e.prepareMarkNodeUnreachable(seq, cmd)
	case OpCreateDeployment:
		return e.prepareCreateDeployment(seq, cmd)
	case OpUpdateDeployment:
		return e.prepareUpdateDeployment(seq, cmd)
	case OpFinalizeDeleteDeployment:
		return e.prepareFinalizeDeleteDeployment(seq, cmd)
	case OpAppendEvent:
		return e.prepareAppendEvent(seq, cmd)
	default:
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("unknown command op %q", cmd.Op)
	}
}

// ApplyCommand 组合执行 PrepareCommand -> ApplyWALRecord -> 事件非阻塞广播。
// 若校验报错或判定为 noOp，保证内存状态机零修改并返回空 walRecord。
func (e *StateEngine) ApplyCommand(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	res, rec, noOp, err := e.PrepareCommand(seq, cmd)
	if err != nil || noOp {
		return res, walRecord{}, noOp, err
	}
	e.ApplyWALRecord(rec)
	if rec.Event != nil {
		e.BroadcastEvent(*rec.Event)
	}
	return res, rec, false, nil
}

// ApplyWALRecord 将已落盘或已提交的 walRecord 幂等应用至内存索引并推进 lastSeq 与 eventSeq。
func (e *StateEngine) ApplyWALRecord(rec walRecord) {
	for _, node := range rec.Nodes {
		e.nodes[node.ID] = cloneNode(node)
	}
	if rec.Container != nil {
		e.containers[rec.Container.ID] = cloneContainer(*rec.Container)
	}
	if rec.DeleteContainerID != "" {
		delete(e.containers, rec.DeleteContainerID)
	}
	if rec.Deployment != nil {
		nextDep := cloneDeployment(*rec.Deployment)
		// 同步维护名称唯一索引；若记录发生更名仅在索引仍指向自身时摘除旧名。
		if prev, exists := e.deployments[nextDep.ID]; exists && prev.Name != nextDep.Name {
			if e.deploymentNames[prev.Name] == prev.ID {
				delete(e.deploymentNames, prev.Name)
			}
		}
		e.deployments[nextDep.ID] = nextDep
		if nextDep.Name != "" {
			e.deploymentNames[nextDep.Name] = nextDep.ID
		}
	}
	if rec.DeleteDeploymentID != "" {
		if prev, exists := e.deployments[rec.DeleteDeploymentID]; exists {
			if e.deploymentNames[prev.Name] == prev.ID {
				delete(e.deploymentNames, prev.Name)
			}
			delete(e.deployments, rec.DeleteDeploymentID)
		}
	}
	for _, idem := range rec.Idempotencies {
		e.idempotency[idem.Key] = idem
	}
	for _, key := range rec.DeleteIdempotencyKeys {
		delete(e.idempotency, key)
	}
	if rec.Event != nil {
		ev := cloneEvent(*rec.Event)
		if ev.Seq > e.eventSeq {
			e.eventSeq = ev.Seq
		}
		e.events = append(e.events, ev)
		e.trimEvents()
	}
	e.lastSeq = rec.Seq
}

// ExportSnapshot 导出当前状态机的深拷贝快照，保证外部读写或 JSON 序列化不会污染内存状态。
func (e *StateEngine) ExportSnapshot() StateSnapshot {
	snap := StateSnapshot{
		LastSeq:     e.lastSeq,
		Nodes:       make(map[string]domain.NodeRecord, len(e.nodes)),
		Containers:  make(map[string]domain.ContainerRecord, len(e.containers)),
		Deployments: make(map[string]domain.DeploymentRecord, len(e.deployments)),
		Idempotency: make(map[string]domain.IdempotencyRecord, len(e.idempotency)),
		Events:      cloneEventsSlice(e.events),
	}
	for k, v := range e.nodes {
		snap.Nodes[k] = cloneNode(v)
	}
	for k, v := range e.containers {
		snap.Containers[k] = cloneContainer(v)
	}
	for k, v := range e.deployments {
		snap.Deployments[k] = cloneDeployment(v)
	}
	for k, v := range e.idempotency {
		snap.Idempotency[k] = v
	}
	return snap
}

// RestoreSnapshot 用目标快照全量替换内存业务状态，并对旧订阅者通道执行安全关闭与重置。
// 恢复时先按快照事件推进 eventSeq 再裁剪至 maxEvents，且保留既有更高的 eventSeq，
// 防止重启调小 MaxEvents 或安装旧/空事件快照时破坏事件游标单调性；
// 同时保留 nextSubID 单调递增，确保快照前的旧退订闭包不会误关恢复后的新订阅者。
func (e *StateEngine) RestoreSnapshot(snap StateSnapshot) {
	nodes := make(map[string]domain.NodeRecord, len(snap.Nodes))
	for k, v := range snap.Nodes {
		nodes[k] = cloneNode(v)
	}
	containers := make(map[string]domain.ContainerRecord, len(snap.Containers))
	for k, v := range snap.Containers {
		containers[k] = cloneContainer(v)
	}
	deployments := make(map[string]domain.DeploymentRecord, len(snap.Deployments))
	deploymentNames := make(map[string]string, len(snap.Deployments))
	// 按 ID 字典序重建名称索引，确保异常重复名快照在各副本上的索引结果完全一致。
	depIDs := make([]string, 0, len(snap.Deployments))
	for id := range snap.Deployments {
		depIDs = append(depIDs, id)
	}
	sort.Strings(depIDs)
	for _, id := range depIDs {
		dep := cloneDeployment(snap.Deployments[id])
		deployments[id] = dep
		if dep.Name != "" {
			deploymentNames[dep.Name] = dep.ID
		}
	}
	idempotency := make(map[string]domain.IdempotencyRecord, len(snap.Idempotency))
	for k, v := range snap.Idempotency {
		idempotency[k] = v
	}

	e.lastSeq = snap.LastSeq
	e.nodes = nodes
	e.containers = containers
	e.deployments = deployments
	e.deploymentNames = deploymentNames
	e.idempotency = idempotency
	e.events = cloneEventsSlice(snap.Events)

	for _, ev := range e.events {
		if ev.Seq > e.eventSeq {
			e.eventSeq = ev.Seq
		}
	}
	e.trimEvents()
	// 快照安装可能跨越事件序列区间，关闭旧订阅通道促使流式监听方重连对齐最新状态。
	e.CloseSubscribers()
}

// GetContainer 返回指定容器的深拷贝副本；不存在时返回 ErrNotFound。
func (e *StateEngine) GetContainer(id string) (domain.ContainerRecord, error) {
	rec, ok := e.containers[id]
	if !ok {
		return domain.ContainerRecord{}, ErrNotFound
	}
	return cloneContainer(rec), nil
}

// ListContainers 按过滤条件返回容器深拷贝切片，并按 CreatedAt 升序、ID 升序稳定排序，便于 FIFO 调度。
func (e *StateEngine) ListContainers(filter ContainerFilter) []domain.ContainerRecord {
	out := make([]domain.ContainerRecord, 0, len(e.containers))
	for _, rec := range e.containers {
		if filter.NodeID != "" && rec.NodeID != filter.NodeID {
			continue
		}
		if filter.DeploymentID != "" && rec.DeploymentID != filter.DeploymentID {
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
func (e *StateEngine) GetNode(id string) (domain.NodeRecord, error) {
	node, ok := e.nodes[id]
	if !ok {
		return domain.NodeRecord{}, ErrNotFound
	}
	return cloneNode(node), nil
}

// ListNodes 返回全部节点的深拷贝切片，按 ID 字典序稳定排序。
func (e *StateEngine) ListNodes() []domain.NodeRecord {
	out := make([]domain.NodeRecord, 0, len(e.nodes))
	for _, node := range e.nodes {
		out = append(out, cloneNode(node))
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

// GetDeployment 先按 ID 精确匹配；未命中时回退至唯一活跃名称索引 deploymentNames。
func (e *StateEngine) GetDeployment(idOrName string) (domain.DeploymentRecord, error) {
	if dep, ok := e.deployments[idOrName]; ok {
		return cloneDeployment(dep), nil
	}
	if id, ok := e.deploymentNames[idOrName]; ok {
		if dep, exists := e.deployments[id]; exists {
			return cloneDeployment(dep), nil
		}
	}
	return domain.DeploymentRecord{}, ErrNotFound
}

// ListDeployments 返回全部 Deployment 深拷贝切片，按 ID 字典序稳定排序。
func (e *StateEngine) ListDeployments() []domain.DeploymentRecord {
	out := make([]domain.DeploymentRecord, 0, len(e.deployments))
	for _, dep := range e.deployments {
		out = append(out, cloneDeployment(dep))
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

// ListEvents 按过滤条件与游标窗口返回事件副本切片，结果始终按 Seq 升序排列。
// SinceSeq == 0 时从尾部倒序采集最新 Limit 条后反转；SinceSeq > 0 时正序返回游标之后最早的 Limit 条。
func (e *StateEngine) ListEvents(filter EventFilter) []domain.EventRecord {
	limit := filter.Limit
	if limit <= 0 {
		limit = defaultEventListLimit
	} else if limit > maxEventListLimit {
		limit = maxEventListLimit
	}

	if filter.SinceSeq > 0 {
		out := make([]domain.EventRecord, 0, min(limit, len(e.events)))
		for _, ev := range e.events {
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

	out := make([]domain.EventRecord, 0, min(limit, len(e.events)))
	for i := len(e.events) - 1; i >= 0; i-- {
		ev := e.events[i]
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

// AddSubscriber 注册实时事件订阅缓冲通道并返回全局单调订阅 ID（由外层持锁调用）。
func (e *StateEngine) AddSubscriber(bufSize int) (uint64, chan domain.EventRecord) {
	if bufSize <= 0 {
		bufSize = defaultEventSubBufSize
	}
	if e.subscribers == nil {
		e.subscribers = make(map[uint64]chan domain.EventRecord)
	}
	id := e.nextSubID
	e.nextSubID++
	ch := make(chan domain.EventRecord, bufSize)
	e.subscribers[id] = ch
	return id, ch
}

// RemoveSubscriber 安全摘除并关闭指定订阅通道；若已被 CloseSubscribers 或并发退订移除则幂等忽略。
func (e *StateEngine) RemoveSubscriber(id uint64) {
	if sub, ok := e.subscribers[id]; ok {
		delete(e.subscribers, id)
		close(sub)
	}
}

// CloseSubscribers 摘除并关闭全部活跃订阅通道，并确保 subscribers map 仍可用（不重置 nextSubID）。
func (e *StateEngine) CloseSubscribers() {
	for id, ch := range e.subscribers {
		delete(e.subscribers, id)
		close(ch)
	}
	if e.subscribers == nil {
		e.subscribers = make(map[uint64]chan domain.EventRecord)
	}
}

// BroadcastEvent 向全部活跃订阅者非阻塞投递事件副本。
// 慢消费者缓冲满时丢弃而非阻塞外层写锁；须与 RemoveSubscriber/CloseSubscribers 处于同一互斥锁下调用。
func (e *StateEngine) BroadcastEvent(ev domain.EventRecord) {
	for _, ch := range e.subscribers {
		select {
		case ch <- cloneEvent(ev):
		default:
		}
	}
}

func (e *StateEngine) prepareCreateContainer(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	if cmd.IdempotencyKey != "" {
		if idem, ok := e.idempotency[cmd.IdempotencyKey]; ok {
			if idem.Deleted {
				return ApplyResult{}, walRecord{}, false, ErrIdempotencyDeleted
			}
			if idem.SpecHash != cmd.SpecHash {
				return ApplyResult{}, walRecord{}, false, ErrIdempotencyConflict
			}
			existing, exists := e.containers[idem.ContainerID]
			if !exists {
				// 理论不变量兜底：索引指向已移除容器时视同墓碑，防止误创建。
				return ApplyResult{}, walRecord{}, false, ErrIdempotencyDeleted
			}
			return ApplyResult{Container: cloneContainer(existing), Replayed: true}, walRecord{}, true, nil
		}
	}

	if cmd.Container == nil {
		return ApplyResult{}, walRecord{}, false, errors.New("create container command requires container")
	}
	rec := *cmd.Container
	if rec.ID == "" {
		return ApplyResult{}, walRecord{}, false, errors.New("container id must not be empty")
	}
	if _, exists := e.containers[rec.ID]; exists {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("container %s already exists", rec.ID)
	}
	// 创建入口只接受待调度容器，避免预填 NodeID 或活跃状态绕过 AssignContainer 的资源/端口预扣。
	if rec.NodeID != "" {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("create container %s must not pre-assign node_id %q", rec.ID, rec.NodeID)
	}
	if rec.ActualState != "" && rec.ActualState != domain.ActualPending {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("create container %s initial actual_state must be empty or %q, got %q", rec.ID, domain.ActualPending, rec.ActualState)
	}
	// 引用完整性守卫：托管容器创建时必须指向存在的非删除态 Deployment，防止与级联删除竞争遗留孤儿。
	if rec.DeploymentID != "" {
		dep, exists := e.deployments[rec.DeploymentID]
		if !exists {
			return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: deployment %s", ErrNotFound, rec.DeploymentID)
		}
		if dep.Deleting {
			return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: deployment %s", ErrDeploymentDeleting, rec.DeploymentID)
		}
	}

	// 严格使用调用方传入的确定性时间戳 cmd.Now，禁止读取系统墙钟。
	now := cmd.Now.UTC()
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
		Seq:       seq,
		Type:      walOpCreateContainer,
		Container: ptrContainer(cloneContainer(next)),
	}
	if cmd.IdempotencyKey != "" {
		walRec.Idempotencies = []domain.IdempotencyRecord{{
			Key:         cmd.IdempotencyKey,
			SpecHash:    cmd.SpecHash,
			ContainerID: next.ID,
			Deleted:     false,
			CreatedAt:   now,
		}}
	}
	return ApplyResult{Container: cloneContainer(next)}, walRec, false, nil
}

func (e *StateEngine) prepareAssignContainer(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	oldC, ok := e.containers[cmd.ContainerID]
	if !ok {
		return ApplyResult{}, walRecord{}, false, ErrNotFound
	}
	if oldC.Version != cmd.ExpectedVersion {
		return ApplyResult{}, walRecord{}, false, ErrVersionConflict
	}
	if oldC.DesiredState == domain.DesiredDeleted {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("cannot assign deleted container %s", cmd.ContainerID)
	}
	// 带卷容器在首次落点后绑定 PinnedNodeID，状态机入口硬拦截跨节点重新分配以防止本地卷数据丢失。
	if len(oldC.Spec.Volumes) > 0 && oldC.PinnedNodeID != "" && cmd.NodeID != oldC.PinnedNodeID {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: container=%s pinned_node=%s requested_node=%s",
			ErrNodeNotSchedulable, cmd.ContainerID, oldC.PinnedNodeID, cmd.NodeID)
	}

	targetNode, ok := e.nodes[cmd.NodeID]
	if !ok {
		return ApplyResult{}, walRecord{}, false, ErrNotFound
	}
	if targetNode.Connectivity != domain.NodeReady || targetNode.Draining {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: node=%s connectivity=%s draining=%v",
			ErrNodeNotSchedulable, cmd.NodeID, targetNode.Connectivity, targetNode.Draining)
	}
	// 状态机事务级硬约束兜底：即使多节点并发或绕过调度器直调 AssignContainer，也绝不允许违背污点与硬亲和。
	if ok, _ := domain.MatchNodeTaintsForSchedule(targetNode.Taints, oldC.Spec.Tolerations); !ok {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: node=%s container=%s untolerated taint",
			ErrNodeNotSchedulable, cmd.NodeID, cmd.ContainerID)
	}
	if aff := oldC.Spec.Affinity; aff != nil {
		if !domain.MatchNodeAffinityRequired(aff.NodeAffinity, targetNode.Labels) {
			return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: node=%s container=%s node affinity mismatch",
				ErrNodeNotSchedulable, cmd.NodeID, cmd.ContainerID)
		}
		hasAffReq := aff.ContainerAffinity != nil && len(aff.ContainerAffinity.RequiredDuringScheduling) > 0
		hasAntiReq := aff.ContainerAntiAffinity != nil && len(aff.ContainerAntiAffinity.RequiredDuringScheduling) > 0
		if hasAffReq || hasAntiReq {
			// 构建活跃占位容器列表时必须排除候选容器自身，防止迁移或同机重分配误判自我冲突。
			activePeers := make([]domain.ContainerRecord, 0, len(e.containers))
			for _, p := range e.containers {
				if p.ID != oldC.ID && p.NodeID != "" && domain.IsActivePlacementState(p.ActualState) {
					activePeers = append(activePeers, p)
				}
			}
			if hasAffReq {
				for _, term := range aff.ContainerAffinity.RequiredDuringScheduling {
					if !domain.MatchContainerAffinityTerm(term, targetNode, activePeers, e.nodes, false) {
						return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: node=%s container=%s container affinity mismatch",
							ErrNodeNotSchedulable, cmd.NodeID, cmd.ContainerID)
					}
				}
			}
			if hasAntiReq {
				for _, term := range aff.ContainerAntiAffinity.RequiredDuringScheduling {
					if !domain.MatchContainerAffinityTerm(term, targetNode, activePeers, e.nodes, true) {
						return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: node=%s container=%s container anti-affinity conflict",
							ErrNodeNotSchedulable, cmd.NodeID, cmd.ContainerID)
					}
				}
			}
		}
	}

	oldHeld := containerHeldResources(oldC)
	nextTarget := cloneNode(targetNode)
	var modifiedNodes []domain.NodeRecord

	if oldC.NodeID == cmd.NodeID {
		// 同节点重分配（典型场景：Stop 后原地 Start）：先释放已保留的 DiskMB 再校验完整三维需求，防止双扣磁盘。
		nextTarget.Allocated = nextTarget.Allocated.Sub(oldHeld)
		removePortsByOwner(nextTarget.AllocatedPorts, oldC.ID)
	} else if oldC.NodeID != "" {
		// 跨节点迁移：同步释放原节点上的残余资源（含磁盘）与端口占用。
		if oldNode, exists := e.nodes[oldC.NodeID]; exists {
			nextOld := cloneNode(oldNode)
			nextOld.Allocated = nextOld.Allocated.Sub(oldHeld)
			removePortsByOwner(nextOld.AllocatedPorts, oldC.ID)
			nextOld.Version++
			modifiedNodes = append(modifiedNodes, nextOld)
		}
	}

	if !domain.ResourceFits(nextTarget.Capacity, nextTarget.Allocated, oldC.Spec.Resources) {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: node=%s container=%s", ErrInsufficientResource, cmd.NodeID, cmd.ContainerID)
	}
	if err := reservePorts(&nextTarget, oldC.ID, staticHostPorts(oldC.Spec.Ports)); err != nil {
		return ApplyResult{}, walRecord{}, false, err
	}
	nextTarget.Allocated = nextTarget.Allocated.Add(oldC.Spec.Resources)
	nextTarget.Version++
	modifiedNodes = append(modifiedNodes, nextTarget)

	nextC := cloneContainer(oldC)
	if len(oldC.Spec.Volumes) > 0 && nextC.PinnedNodeID == "" {
		// 带卷容器首次调度成功时记录固定节点，后续排空或失联释放仅清空 NodeID 而保留 PinnedNodeID。
		nextC.PinnedNodeID = cmd.NodeID
	}
	nextC.NodeID = cmd.NodeID
	nextC.ActualState = domain.ActualScheduled
	// 每次重新绑定调度均单调递增 PlacementEpoch，用于围栏拦截旧节点滞后的僵尸心跳。
	nextC.PlacementEpoch++
	nextC.Version++
	nextC.AssignedPorts = nil
	// 重新绑定节点时无条件清零旧节点的 NoExecute 宽限截止时间，防止历史定时器污染新落点。
	nextC.TaintEvictAfter = nil
	nextC.StatusMessage = ""
	nextC.Pid = 0
	nextC.ExitCode = 0
	nextC.UpdatedAt = cmd.Now.UTC()

	walRec := walRecord{
		Seq:       seq,
		Type:      walOpUpdateContainer,
		Nodes:     modifiedNodes,
		Container: ptrContainer(cloneContainer(nextC)),
	}
	return ApplyResult{Container: cloneContainer(nextC), Node: cloneNode(nextTarget)}, walRec, false, nil
}

func (e *StateEngine) prepareUpdateContainer(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	oldC, ok := e.containers[cmd.ContainerID]
	if !ok {
		return ApplyResult{}, walRecord{}, false, ErrNotFound
	}
	if oldC.Version != cmd.ExpectedVersion {
		return ApplyResult{}, walRecord{}, false, ErrVersionConflict
	}
	if cmd.NextContainer == nil {
		return ApplyResult{}, walRecord{}, false, errors.New("update container command requires next_container")
	}

	nextC := cloneContainer(*cmd.NextContainer)
	if nextC.ID != oldC.ID {
		return ApplyResult{}, walRecord{}, false, errors.New("container id is immutable")
	}
	// 禁止原地变更容器归属的 DeploymentID，防止跨 Deployment 越界篡改或绕过级联删除引用计数检查。
	if nextC.DeploymentID != oldC.DeploymentID {
		return ApplyResult{}, walRecord{}, false, errors.New("container deployment_id is immutable")
	}
	// 在状态机入口统一守卫双状态机合法跃迁，防止跨副本或直接调用绕过控制面校验产生非法状态跳变。
	if nextC.ActualState != oldC.ActualState && !domain.CanTransitionActual(oldC.ActualState, nextC.ActualState) {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("invalid container state transition %q -> %q for %s",
			oldC.ActualState, nextC.ActualState, oldC.ID)
	}

	nextC.Spec = nextC.Spec.Normalized()
	nextC.AssignedPorts = normalizePorts(nextC.AssignedPorts)
	// Pending 表示脱离任何节点等待重调度；Stopped/Failed 表示进程已停止，清理动态端口防账本残留。
	// 三者均不再参与在运行容器的 NoExecute 倒计时，同步清零 TaintEvictAfter；
	// 故意保留 LastEvictedNodeID/LastEvictedAt，确保冷却窗口内的多跳重调度仍会避让刚驱逐的节点。
	if nextC.ActualState == domain.ActualPending {
		nextC.NodeID = ""
		nextC.AssignedPorts = nil
		nextC.TaintEvictAfter = nil
	} else if nextC.ActualState == domain.ActualStopped || nextC.ActualState == domain.ActualFailed {
		nextC.AssignedPorts = nil
		nextC.TaintEvictAfter = nil
	}

	modifiedNodes, err := e.reconcileNodesForContainerChange(oldC, nextC)
	if err != nil {
		return ApplyResult{}, walRecord{}, false, err
	}

	nextC.Version = oldC.Version + 1
	if nextC.UpdatedAt.Equal(oldC.UpdatedAt) {
		nextC.UpdatedAt = cmd.Now.UTC()
	}

	res := ApplyResult{Container: cloneContainer(nextC)}
	if len(modifiedNodes) > 0 {
		res.Node = cloneNode(modifiedNodes[len(modifiedNodes)-1])
	}
	walRec := walRecord{
		Seq:       seq,
		Type:      walOpUpdateContainer,
		Nodes:     modifiedNodes,
		Container: ptrContainer(cloneContainer(nextC)),
	}
	return res, walRec, false, nil
}

func (e *StateEngine) prepareFinalizeDeleteContainer(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	oldC, ok := e.containers[cmd.ContainerID]
	if !ok {
		return ApplyResult{}, walRecord{}, false, ErrNotFound
	}
	if oldC.Version != cmd.ExpectedVersion {
		return ApplyResult{}, walRecord{}, false, ErrVersionConflict
	}

	var modifiedNodes []domain.NodeRecord
	if oldC.NodeID != "" {
		if node, exists := e.nodes[oldC.NodeID]; exists {
			nextNode := cloneNode(node)
			nextNode.Allocated = nextNode.Allocated.Sub(containerHeldResources(oldC))
			removePortsByOwner(nextNode.AllocatedPorts, oldC.ID)
			nextNode.Version++
			modifiedNodes = append(modifiedNodes, nextNode)
		}
	}

	var tombstones []domain.IdempotencyRecord
	for _, idem := range e.idempotency {
		// 跳过 "dep:" 命名空间，避免单容器删除误墓碑化同 ID Deployment 的幂等键。
		if strings.HasPrefix(idem.Key, deploymentIdempotencyPrefix) {
			continue
		}
		if idem.ContainerID == cmd.ContainerID && !idem.Deleted {
			idem.Deleted = true
			tombstones = append(tombstones, idem)
		}
	}
	// 对墓碑记录按 Key 稳定排序，消除 Go map 遍历随机性，确保多副本 walRecord JSON 字节完全一致。
	sort.Slice(tombstones, func(i, j int) bool {
		return tombstones[i].Key < tombstones[j].Key
	})

	res := ApplyResult{Container: cloneContainer(oldC)}
	if len(modifiedNodes) > 0 {
		res.Node = cloneNode(modifiedNodes[len(modifiedNodes)-1])
	}
	walRec := walRecord{
		Seq:               seq,
		Type:              walOpDeleteContainer,
		Nodes:             modifiedNodes,
		DeleteContainerID: cmd.ContainerID,
		Idempotencies:     tombstones,
	}
	return res, walRec, false, nil
}

func (e *StateEngine) prepareRollbackUnscheduledContainer(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	oldC, ok := e.containers[cmd.ContainerID]
	if !ok {
		return ApplyResult{Reclaimed: false}, walRecord{}, true, nil
	}
	if oldC.Version != cmd.ExpectedVersion {
		return ApplyResult{Reclaimed: false}, walRecord{}, true, nil
	}
	// 复核容器仍未脱离 Pending 且未绑定任何节点，防止误删刚被后台 SchedulePending 抢先调度的实例。
	if oldC.ActualState != domain.ActualPending || oldC.NodeID != "" {
		return ApplyResult{Reclaimed: false}, walRecord{}, true, nil
	}

	var delKeys []string
	for key, idem := range e.idempotency {
		// 跳过 "dep:" 命名空间且仅物理移除尚未墓碑化的单容器关联幂等键。
		if strings.HasPrefix(key, deploymentIdempotencyPrefix) {
			continue
		}
		if idem.ContainerID == cmd.ContainerID && !idem.Deleted {
			delKeys = append(delKeys, key)
		}
	}
	sort.Strings(delKeys)

	walRec := walRecord{
		Seq:                   seq,
		Type:                  walOpRollbackContainer,
		DeleteContainerID:     cmd.ContainerID,
		DeleteIdempotencyKeys: delKeys,
	}
	return ApplyResult{Container: cloneContainer(oldC), Reclaimed: true}, walRec, false, nil
}

func (e *StateEngine) prepareUpsertNode(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	if cmd.Node == nil {
		return ApplyResult{}, walRecord{}, false, errors.New("upsert node command requires node")
	}
	if cmd.Node.ID == "" {
		return ApplyResult{}, walRecord{}, false, errors.New("node id must not be empty")
	}

	next := cloneNode(*cmd.Node)
	if existing, exists := e.nodes[next.ID]; exists {
		next.Version = existing.Version + 1
		next.LeaseVersion = existing.LeaseVersion + 1
	} else {
		if next.Version == 0 {
			next.Version = 1
		}
		if next.LeaseVersion == 0 {
			next.LeaseVersion = 1
		}
	}

	walRec := walRecord{
		Seq:   seq,
		Type:  walOpUpsertNode,
		Nodes: []domain.NodeRecord{cloneNode(next)},
	}
	return ApplyResult{Node: cloneNode(next)}, walRec, false, nil
}

func (e *StateEngine) prepareUpdateNode(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	oldN, ok := e.nodes[cmd.NodeID]
	if !ok {
		return ApplyResult{}, walRecord{}, false, ErrNotFound
	}
	if oldN.Version != cmd.ExpectedVersion {
		return ApplyResult{}, walRecord{}, false, ErrVersionConflict
	}
	if cmd.Node == nil {
		return ApplyResult{}, walRecord{}, false, errors.New("update node command requires node")
	}

	nextN := cloneNode(*cmd.Node)
	if nextN.ID != oldN.ID {
		return ApplyResult{}, walRecord{}, false, errors.New("node id is immutable")
	}
	if !nextN.LastHeartbeat.After(oldN.LastHeartbeat) {
		// 调用方未推进心跳（如 Drain/Uncordon/SetNodeTaints，或并发落后的 RegisterNode）：
		// 保留在途 OpHeartbeatNode / OpMarkNodeUnreachable 写入的租约字段、LeaseVersion 及连通性跃迁，
		// 避免无心跳推进权限的普通运维写覆写并发心跳或失联判定更新后的租约状态。
		nextN.LastHeartbeat = oldN.LastHeartbeat
		if oldN.LeaseExpiresAt.After(nextN.LeaseExpiresAt) {
			nextN.LeaseExpiresAt = oldN.LeaseExpiresAt
		}
		nextN.LeaseVersion = oldN.LeaseVersion
		if (nextN.Connectivity == domain.NodeUnreachable && oldN.Connectivity == domain.NodeReady) ||
			(nextN.Connectivity == domain.NodeReady && oldN.Connectivity == domain.NodeUnreachable) {
			nextN.Connectivity = oldN.Connectivity
		}
	} else {
		// 调用方显式推进了 LastHeartbeat（典型如 RegisterNode 刷新租约）：同步递增独立租约版本。
		nextN.LeaseVersion = max(oldN.LeaseVersion, nextN.LeaseVersion) + 1
	}
	nextN.Version = oldN.Version + 1

	walRec := walRecord{
		Seq:   seq,
		Type:  walOpUpsertNode,
		Nodes: []domain.NodeRecord{cloneNode(nextN)},
	}
	return ApplyResult{Node: cloneNode(nextN)}, walRec, false, nil
}

func (e *StateEngine) prepareHeartbeatNode(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	oldN, ok := e.nodes[cmd.NodeID]
	if !ok {
		return ApplyResult{}, walRecord{}, false, ErrNotFound
	}
	// 已优雅下线的节点拒绝延迟心跳复活，必须由存活节点重新执行 RegisterNode 上线。
	if oldN.Connectivity == domain.NodeOffline {
		return ApplyResult{}, walRecord{}, false, ErrNodeOffline
	}

	nextN := cloneNode(oldN)
	nextHB := cmd.Now.UTC()
	// 防御 NTP 回调或乱序提议导致的租约时间倒拨。
	if oldN.LastHeartbeat.After(nextHB) {
		nextHB = oldN.LastHeartbeat
	}
	nextExp := cmd.LeaseExpiresAt.UTC()
	if oldN.LeaseExpiresAt.After(nextExp) {
		nextExp = oldN.LeaseExpiresAt
	}
	nextN.LastHeartbeat = nextHB
	nextN.LeaseExpiresAt = nextExp

	recovered := false
	// 仅恢复连通性为 Ready，绝不清除运维人工设置的 Draining 标记。
	if oldN.Connectivity == domain.NodeUnreachable {
		nextN.Connectivity = domain.NodeReady
		recovered = true
	}
	// 仅递增独立租约版本 LeaseVersion，保持管理版本 Version 不变，消除与运维 CAS 写的互相饥饿。
	nextN.LeaseVersion = oldN.LeaseVersion + 1

	walRec := walRecord{
		Seq:   seq,
		Type:  walOpHeartbeatNode,
		Nodes: []domain.NodeRecord{cloneNode(nextN)},
	}
	return ApplyResult{Node: cloneNode(nextN), Reclaimed: recovered}, walRec, false, nil
}

func (e *StateEngine) prepareMarkNodeUnreachable(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	oldN, ok := e.nodes[cmd.NodeID]
	if !ok {
		return ApplyResult{}, walRecord{}, false, ErrNotFound
	}
	if cmd.ExpectedLeaseVersion == nil {
		return ApplyResult{}, walRecord{}, false, errors.New("mark node unreachable requires expected_lease_version")
	}
	if oldN.LeaseVersion != *cmd.ExpectedLeaseVersion {
		return ApplyResult{}, walRecord{}, false, ErrVersionConflict
	}
	now := cmd.Now.UTC()
	// 复核节点仍为 Ready 且租约已真实过期，避免无租约记录或临界续约被误判失联。
	if oldN.Connectivity != domain.NodeReady || oldN.LeaseExpiresAt.IsZero() || !now.After(oldN.LeaseExpiresAt) {
		return ApplyResult{Node: cloneNode(oldN)}, walRecord{}, true, nil
	}

	nextN := cloneNode(oldN)
	nextN.Connectivity = domain.NodeUnreachable
	// 失联判定仅推进 LeaseVersion，保持管理版本 Version 不变。
	nextN.LeaseVersion = oldN.LeaseVersion + 1

	walRec := walRecord{
		Seq:   seq,
		Type:  walOpMarkNodeUnreachable,
		Nodes: []domain.NodeRecord{cloneNode(nextN)},
	}
	return ApplyResult{Node: cloneNode(nextN)}, walRec, false, nil
}

func (e *StateEngine) prepareCreateDeployment(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	if cmd.IdempotencyKey != "" {
		scopedKey := deploymentIdempotencyPrefix + cmd.IdempotencyKey
		if idem, ok := e.idempotency[scopedKey]; ok {
			if idem.Deleted {
				return ApplyResult{}, walRecord{}, false, ErrIdempotencyDeleted
			}
			if idem.SpecHash != cmd.SpecHash {
				return ApplyResult{}, walRecord{}, false, ErrIdempotencyConflict
			}
			existing, exists := e.deployments[idem.ContainerID]
			if !exists {
				// 索引指向已清除记录时按墓碑处理，防止延迟重试误重建。
				return ApplyResult{}, walRecord{}, false, ErrIdempotencyDeleted
			}
			return ApplyResult{Deployment: cloneDeployment(existing), Replayed: true}, walRecord{}, true, nil
		}
	}

	if cmd.Deployment == nil {
		return ApplyResult{}, walRecord{}, false, errors.New("create deployment command requires deployment")
	}
	rec := *cmd.Deployment
	if rec.ID == "" {
		return ApplyResult{}, walRecord{}, false, errors.New("deployment id must not be empty")
	}
	if strings.TrimSpace(rec.Name) == "" {
		return ApplyResult{}, walRecord{}, false, errors.New("deployment name must not be empty")
	}
	if _, exists := e.deployments[rec.ID]; exists {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("deployment %s already exists", rec.ID)
	}
	if _, exists := e.deploymentNames[rec.Name]; exists {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: deployment name %q already exists", ErrDuplicateName, rec.Name)
	}

	now := cmd.Now.UTC()
	next := cloneDeployment(rec)
	next.Strategy = next.Strategy.Normalized()
	next.Template = domain.NormalizeDeploymentTemplate(next.Name, next.Template)
	if next.RevisionHistoryLimit <= 0 {
		next.RevisionHistoryLimit = domain.DefaultDeploymentRevisionHistoryLimit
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
		Seq:        seq,
		Type:       walOpCreateDeployment,
		Deployment: ptrDeployment(cloneDeployment(next)),
	}
	if cmd.IdempotencyKey != "" {
		walRec.Idempotencies = []domain.IdempotencyRecord{{
			Key:         deploymentIdempotencyPrefix + cmd.IdempotencyKey,
			SpecHash:    cmd.SpecHash,
			ContainerID: next.ID,
			Deleted:     false,
			CreatedAt:   now,
		}}
	}
	return ApplyResult{Deployment: cloneDeployment(next)}, walRec, false, nil
}

func (e *StateEngine) prepareUpdateDeployment(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	oldD, ok := e.deployments[cmd.DeploymentID]
	if !ok {
		return ApplyResult{}, walRecord{}, false, ErrNotFound
	}
	if oldD.Version != cmd.ExpectedVersion {
		return ApplyResult{}, walRecord{}, false, ErrVersionConflict
	}
	if cmd.Deployment == nil {
		return ApplyResult{}, walRecord{}, false, errors.New("update deployment command requires deployment")
	}

	nextD := cloneDeployment(*cmd.Deployment)
	if nextD.ID != oldD.ID {
		return ApplyResult{}, walRecord{}, false, errors.New("deployment id is immutable")
	}
	if nextD.Name != oldD.Name {
		return ApplyResult{}, walRecord{}, false, errors.New("deployment name is immutable")
	}
	nextD.Strategy = nextD.Strategy.Normalized()
	nextD.Template = domain.NormalizeDeploymentTemplate(nextD.Name, nextD.Template)
	if nextD.RevisionHistoryLimit <= 0 {
		nextD.RevisionHistoryLimit = domain.DefaultDeploymentRevisionHistoryLimit
	}
	nextD.Version = oldD.Version + 1
	if nextD.UpdatedAt.Equal(oldD.UpdatedAt) {
		nextD.UpdatedAt = cmd.Now.UTC()
	}

	walRec := walRecord{
		Seq:        seq,
		Type:       walOpUpdateDeployment,
		Deployment: ptrDeployment(cloneDeployment(nextD)),
	}
	return ApplyResult{Deployment: cloneDeployment(nextD)}, walRec, false, nil
}

func (e *StateEngine) prepareFinalizeDeleteDeployment(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	oldD, ok := e.deployments[cmd.DeploymentID]
	if !ok {
		return ApplyResult{}, walRecord{}, false, ErrNotFound
	}
	if oldD.Version != cmd.ExpectedVersion {
		return ApplyResult{}, walRecord{}, false, ErrVersionConflict
	}

	// 原子核查仍引用该 Deployment 的容器并排序 ID，彻底封堵级联删除遗留孤儿并保持跨副本错误确定。
	var remaining []string
	for id, c := range e.containers {
		if c.DeploymentID == cmd.DeploymentID {
			remaining = append(remaining, id)
		}
	}
	if len(remaining) > 0 {
		sort.Strings(remaining)
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: deployment=%s containers=%v",
			ErrDeploymentHasContainers, cmd.DeploymentID, remaining)
	}

	var tombstones []domain.IdempotencyRecord
	for _, idem := range e.idempotency {
		// 仅墓碑化 "dep:" 命名空间内归属该 Deployment 的活跃幂等键，隔离单容器命名空间。
		if strings.HasPrefix(idem.Key, deploymentIdempotencyPrefix) && idem.ContainerID == cmd.DeploymentID && !idem.Deleted {
			idem.Deleted = true
			tombstones = append(tombstones, idem)
		}
	}
	sort.Slice(tombstones, func(i, j int) bool {
		return tombstones[i].Key < tombstones[j].Key
	})

	walRec := walRecord{
		Seq:                seq,
		Type:               walOpDeleteDeployment,
		DeleteDeploymentID: cmd.DeploymentID,
		Idempotencies:      tombstones,
	}
	return ApplyResult{Deployment: cloneDeployment(oldD)}, walRec, false, nil
}

func (e *StateEngine) prepareAppendEvent(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	if cmd.Event == nil {
		return ApplyResult{}, walRecord{}, false, errors.New("append event command requires event")
	}

	next := cloneEvent(*cmd.Event)
	next.Seq = e.eventSeq + 1
	if next.ID == "" {
		next.ID = fmt.Sprintf("ev-%d", next.Seq)
	}
	if next.Timestamp.IsZero() {
		next.Timestamp = cmd.Now.UTC()
	}
	if next.Type == "" {
		// 未显式指定严重级别时默认归为 Normal，避免空枚举值污染展示与过滤。
		next.Type = domain.EventNormal
	}

	walRec := walRecord{
		Seq:   seq,
		Type:  walOpAppendEvent,
		Event: ptrEvent(cloneEvent(next)),
	}
	return ApplyResult{Event: cloneEvent(next)}, walRec, false, nil
}

// trimEvents 在超出 maxEvents 时淘汰最旧头部事件并拷贝至新切片，
// 避免长期只前移切片头指针导致旧底层数组无法被 GC 回收。
func (e *StateEngine) trimEvents() {
	if len(e.events) <= e.maxEvents {
		return
	}
	excess := len(e.events) - e.maxEvents
	trimmed := make([]domain.EventRecord, e.maxEvents)
	copy(trimmed, e.events[excess:])
	e.events = trimmed
}

// reconcileNodesForContainerChange 根据变更前后的 ContainerRecord 计算并校验关联节点的资源与端口变更。
func (e *StateEngine) reconcileNodesForContainerChange(oldC, nextC domain.ContainerRecord) ([]domain.NodeRecord, error) {
	oldHeld := containerHeldResources(oldC)
	newHeld := containerHeldResources(nextC)

	var modified []domain.NodeRecord
	if oldC.NodeID != nextC.NodeID {
		if oldC.NodeID != "" {
			if oldNode, exists := e.nodes[oldC.NodeID]; exists {
				nextOld := cloneNode(oldNode)
				nextOld.Allocated = nextOld.Allocated.Sub(oldHeld)
				removePortsByOwner(nextOld.AllocatedPorts, oldC.ID)
				nextOld.Version++
				modified = append(modified, nextOld)
			}
		}
		if nextC.NodeID != "" {
			newNode, exists := e.nodes[nextC.NodeID]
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
	node, exists := e.nodes[nextC.NodeID]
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

func ptrDeployment(d domain.DeploymentRecord) *domain.DeploymentRecord {
	return &d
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
	out.Taints = domain.CloneTaints(n.Taints)
	return out
}

func cloneDeployment(d domain.DeploymentRecord) domain.DeploymentRecord {
	return domain.CloneDeploymentRecord(d)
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
	if c.Spec.Volumes != nil {
		out.Spec.Volumes = append([]domain.VolumeMount(nil), c.Spec.Volumes...)
	}
	if c.Spec.Security != nil {
		out.Spec.Security = cloneSecuritySpec(c.Spec.Security)
	}
	if c.Spec.Labels != nil {
		out.Spec.Labels = make(map[string]string, len(c.Spec.Labels))
		for k, v := range c.Spec.Labels {
			out.Spec.Labels[k] = v
		}
	}
	out.Spec.Affinity = domain.CloneAffinitySpec(c.Spec.Affinity)
	out.Spec.Tolerations = domain.CloneTolerations(c.Spec.Tolerations)
	if c.AssignedPorts != nil {
		out.AssignedPorts = append([]domain.PortMapping(nil), c.AssignedPorts...)
	}
	out.TaintEvictAfter = cloneTimePtr(c.TaintEvictAfter)
	out.LastEvictedAt = cloneTimePtr(c.LastEvictedAt)
	return out
}

func cloneTimePtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	v := *t
	return &v
}

// cloneSecuritySpec 执行无损深拷贝（不调用 Normalized 改写原始大小写/空白），
// 确保 CreateContainer/AssignContainer/快照导入导出之间的指针与切片完全隔离。
func cloneSecuritySpec(in *domain.SecuritySpec) *domain.SecuritySpec {
	if in == nil {
		return nil
	}
	out := *in
	if in.NoNewPrivs != nil {
		v := *in.NoNewPrivs
		out.NoNewPrivs = &v
	}
	if in.CapDrop != nil {
		out.CapDrop = append([]string(nil), in.CapDrop...)
	}
	if in.CapAdd != nil {
		out.CapAdd = append([]string(nil), in.CapAdd...)
	}
	return &out
}
