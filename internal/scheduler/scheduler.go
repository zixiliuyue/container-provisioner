package scheduler

import (
	"errors"
	"fmt"
	"sort"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/store"
)

const insufficientCapacityMessage = "insufficient capacity"

// errSkipStatusUpdate 用于在 UpdateContainerState 回调内短路幂等检查，避免无变化的冗余 WAL 写入。
var errSkipStatusUpdate = errors.New("skip status message update")

// schedulerStore 抽象调度器依赖的最小存储操作集合，默认由 *store.Store 实现，
// 同时允许单元测试在真实存储调用前插入并发冲突以确定性验证错误透传语义。
type schedulerStore interface {
	GetContainer(id string) (domain.ContainerRecord, error)
	ListContainers(filter store.ContainerFilter) []domain.ContainerRecord
	ListNodes() []domain.NodeRecord
	AssignContainer(containerID, nodeID string, expectedContainerVersion uint64) (domain.ContainerRecord, error)
	UpdateContainerState(containerID string, expectedVersion uint64, mutate func(*domain.ContainerRecord) error) (domain.ContainerRecord, error)
}

// Scheduler 根据节点健康状态、标签选择器、静态端口冲突及三维资源容量执行容器过滤、打分与原子调度。
// 自身不持有额外可变状态，并发零超卖由 Store.AssignContainer 在写锁与 WAL 事务内统一保证。
type Scheduler struct {
	store    schedulerStore
	strategy domain.ScheduleStrategy
}

type scoredNode struct {
	node  domain.NodeRecord
	score float64
}

// New 创建绑定指定存储后端（*store.Store 或 *store.RaftStore）与布局策略的调度器；空策略默认回退为 StrategyBinPack 以降低资源碎片。
func New(st store.Backend, strategy domain.ScheduleStrategy) *Scheduler {
	if strategy == "" {
		strategy = domain.StrategyBinPack
	}
	return &Scheduler{
		store:    st,
		strategy: strategy,
	}
}

// FilterNodes 按连通性、排空状态、有效三维容量、静态 HostPort 与标签选择器筛选可承载容器 c 的候选节点。
// 返回保留输入顺序的新切片，不修改传入的 nodes 切片。
func (s *Scheduler) FilterNodes(c domain.ContainerRecord, nodes []domain.NodeRecord) []domain.NodeRecord {
	candidates := make([]domain.NodeRecord, 0, len(nodes))
	for _, n := range nodes {
		// 固定节点的持久化卷容器仅允许落点至 PinnedNodeID，防止节点故障或排空时漂移到其他节点。
		if c.PinnedNodeID != "" && n.ID != c.PinnedNodeID {
			continue
		}
		// 仅 Ready 且未被运维排空的节点允许接收新调度或原地唤醒。
		if n.Connectivity != domain.NodeReady || n.Draining {
			continue
		}
		if !domain.ResourceFits(n.Capacity, effectiveAllocated(c, n), c.Spec.Resources) {
			continue
		}
		if hasStaticPortConflict(c, n) {
			continue
		}
		if !matchesNodeSelector(c.Spec.NodeSelector, n.Labels) {
			continue
		}
		candidates = append(candidates, n)
	}
	return candidates
}

// ScoreNode 计算容器 c 放置到节点 n 后的三维平均利用率得分（范围 [0, 100]）：
// 仅对容量大于 0 的维度求均值以防止除零（若全维度容量均 <= 0，则利用率视为 0）；
// StrategyBinPack（默认）偏向高利用率紧凑装箱，StrategySpread 偏向低利用率打散部署。
func (s *Scheduler) ScoreNode(c domain.ContainerRecord, n domain.NodeRecord) float64 {
	after := effectiveAllocated(c, n).Add(c.Spec.Resources)

	var sum float64
	var dims int
	if r, ok := dimRatio(after.CPUMillis, n.Capacity.CPUMillis); ok {
		sum += r
		dims++
	}
	if r, ok := dimRatio(after.MemoryMB, n.Capacity.MemoryMB); ok {
		sum += r
		dims++
	}
	if r, ok := dimRatio(after.DiskMB, n.Capacity.DiskMB); ok {
		sum += r
		dims++
	}

	var uAfter float64
	if dims > 0 {
		uAfter = sum / float64(dims)
	}

	if s.strategy == domain.StrategySpread {
		return 100 * (1 - uAfter)
	}
	return 100 * uAfter
}

// ScheduleOne 尝试为单个待调度（或需重新唤醒）的容器挑选最高分节点并通过 Store.AssignContainer 原子预扣。
// 调用边界：对 ActualStopped/ActualFailed 的调度仅用于显式 StartContainer 唤醒，不得用于后台无条件巡检，
// 否则会把已停止/永久失败但 DesiredState 仍为 Running 的容器错误拉起。
// 若遇并发争抢导致候选节点返回 ErrInsufficientResource、ErrPortConflict 或 ErrNodeNotSchedulable，
// 会自动顺延尝试次优候选节点；全部候选不可用时保持原状态不变并记录 StatusMessage = "insufficient capacity"。
// 注意：若 errors.Is(err, store.ErrCompactFailed) 且返回 true，表示节点分配已提交成功，仅自动快照压缩失败，不应重试。
func (s *Scheduler) ScheduleOne(containerID string) (domain.ContainerRecord, bool, error) {
	c, err := s.store.GetContainer(containerID)
	if err != nil {
		return domain.ContainerRecord{}, false, err
	}
	if c.DesiredState != domain.DesiredRunning || !isSchedulableActualState(c.ActualState) {
		return c, false, nil
	}

	ranked := s.rankCandidates(c, s.store.ListNodes())
	for _, cand := range ranked {
		updated, assignErr := s.store.AssignContainer(c.ID, cand.node.ID, c.Version)
		if assignErr == nil {
			return updated, true, nil
		}
		if errors.Is(assignErr, store.ErrCompactFailed) {
			// AssignContainer 已将分配事务落盘提交，必须返回 scheduled=true，避免调用方误判为未调度。
			return updated, true, assignErr
		}
		if errors.Is(assignErr, store.ErrInsufficientResource) ||
			errors.Is(assignErr, store.ErrPortConflict) ||
			errors.Is(assignErr, store.ErrNodeNotSchedulable) {
			// 快照读取与原子提交之间节点容量、端口或排空状态可能已被并发变更，顺延尝试下一候选节点。
			continue
		}
		// ErrVersionConflict、ErrNotFound 或底层 WAL 错误均原样返回，避免覆盖并发变更或掩盖故障。
		return c, false, assignErr
	}

	return s.markInsufficientCapacity(c)
}

// SchedulePending 按 CreatedAt 升序（相同时间戳按 ID 升序，由 Store.ListContainers 保证）
// 依次调度所有 DesiredRunning && ActualPending 容器，返回成功分配的容器数量。
// 单个容器因并发变更触发 ErrVersionConflict/ErrNotFound 时跳过并继续处理后续容器，避免阻断队列。
func (s *Scheduler) SchedulePending() (int, error) {
	pending := s.store.ListContainers(store.ContainerFilter{
		DesiredState: domain.DesiredRunning,
		ActualState:  domain.ActualPending,
	})
	scheduled := 0
	for _, c := range pending {
		_, ok, err := s.ScheduleOne(c.ID)
		if ok {
			scheduled++
		}
		if err != nil {
			if errors.Is(err, store.ErrVersionConflict) || errors.Is(err, store.ErrNotFound) {
				continue
			}
			return scheduled, err
		}
	}
	return scheduled, nil
}

// rankCandidates 过滤节点并按得分降序排列；
// 同分决胜时，对仍绑定原节点的 Stopped/Failed 容器优先选择原节点 c.NodeID 以避免无谓跨节点迁移与磁盘重建，
// 其余情况按节点 ID 字典序升序决胜，保证同分结果确定可复现。
func (s *Scheduler) rankCandidates(c domain.ContainerRecord, nodes []domain.NodeRecord) []scoredNode {
	candidates := s.FilterNodes(c, nodes)
	ranked := make([]scoredNode, len(candidates))
	for i, n := range candidates {
		ranked[i] = scoredNode{
			node:  n,
			score: s.ScoreNode(c, n),
		}
	}
	preferHome := (c.ActualState == domain.ActualStopped || c.ActualState == domain.ActualFailed) && c.NodeID != ""
	sort.Slice(ranked, func(i, j int) bool {
		if ranked[i].score != ranked[j].score {
			return ranked[i].score > ranked[j].score
		}
		if preferHome {
			iHome := ranked[i].node.ID == c.NodeID
			jHome := ranked[j].node.ID == c.NodeID
			if iHome != jHome {
				return iHome
			}
		}
		return ranked[i].node.ID < ranked[j].node.ID
	})
	return ranked
}

// markInsufficientCapacity 在无可用节点时幂等记录失败原因，避免重复无变化写入消耗 WAL 与版本号。
// 对于固定节点容器，若原节点缺失、失联或正在排空，则明确记录 "pinned node <id> unavailable" 而非笼统归因为容量不足；
// 若在提交前容器被并发修改或删除（ErrVersionConflict/ErrNotFound），必须与 AssignContainer 分支保持一致原样透传错误，
// 防止向上层返回过期的旧 Pending 快照。
func (s *Scheduler) markInsufficientCapacity(c domain.ContainerRecord) (domain.ContainerRecord, bool, error) {
	// 在进入 UpdateContainerState 回调前计算原因，避免持有存储锁期间重入 ListNodes。
	reason := s.unavailableReason(c)
	if c.StatusMessage == reason {
		return c, false, nil
	}
	updated, err := s.store.UpdateContainerState(c.ID, c.Version, func(rec *domain.ContainerRecord) error {
		if rec.DesiredState != domain.DesiredRunning || !isSchedulableActualState(rec.ActualState) {
			return errSkipStatusUpdate
		}
		if rec.StatusMessage == reason {
			return errSkipStatusUpdate
		}
		rec.StatusMessage = reason
		return nil
	})
	if err != nil {
		if errors.Is(err, errSkipStatusUpdate) {
			return c, false, nil
		}
		if errors.Is(err, store.ErrCompactFailed) {
			// 状态说明已成功落盘，仅自动快照压缩失败，返回最新记录及压缩错误供调用方显式感知。
			return updated, false, err
		}
		// ErrVersionConflict、ErrNotFound 及底层 WAL 错误均原样返回，避免吞掉并发状态变更或返回过期快照。
		return c, false, err
	}
	return updated, false, nil
}

func (s *Scheduler) unavailableReason(c domain.ContainerRecord) string {
	if c.PinnedNodeID != "" {
		for _, n := range s.store.ListNodes() {
			if n.ID == c.PinnedNodeID {
				if n.Connectivity != domain.NodeReady || n.Draining {
					return fmt.Sprintf("pinned node %s unavailable", c.PinnedNodeID)
				}
				return insufficientCapacityMessage
			}
		}
		return fmt.Sprintf("pinned node %s unavailable", c.PinnedNodeID)
	}
	return insufficientCapacityMessage
}

// effectiveAllocated 计算与 Store.AssignContainer 一致的节点基准已分配资源：
// 当容器仍绑定在目标节点且处于 Stopped/Failed 保留了 DiskMB 时，先扣除该容器已占用的磁盘，避免过滤与打分双扣。
func effectiveAllocated(c domain.ContainerRecord, n domain.NodeRecord) domain.ResourceSpec {
	if c.NodeID == n.ID && (c.ActualState == domain.ActualStopped || c.ActualState == domain.ActualFailed) {
		return n.Allocated.Sub(domain.ResourceSpec{DiskMB: c.Spec.Resources.DiskMB})
	}
	return n.Allocated
}

// hasStaticPortConflict 检查容器声明的静态宿主机端口（HostPort > 0）是否已被节点上其他容器占用。
// 动态端口（HostPort == 0）由节点 Agent 运行时从端口池分配，不参与静态端口冲突过滤。
func hasStaticPortConflict(c domain.ContainerRecord, n domain.NodeRecord) bool {
	for _, p := range c.Spec.Ports {
		if p.HostPort <= 0 {
			continue
		}
		if owner, taken := n.AllocatedPorts[p.HostPort]; taken && owner != c.ID {
			return true
		}
	}
	return false
}

// matchesNodeSelector 要求 NodeSelector 中每个键都必须在节点 Labels 中显式存在且值相等，
// 防止选择器值为空字符串 "" 时误匹配缺失该标签的节点。
func matchesNodeSelector(selector, labels map[string]string) bool {
	for k, v := range selector {
		actual, ok := labels[k]
		if !ok || actual != v {
			return false
		}
	}
	return true
}

// dimRatio 计算单维资源利用率并裁剪至 [0, 1]；容量 <= 0 时返回 ok=false 以便上层跳过该维度防止除零。
func dimRatio(used, capacity int64) (float64, bool) {
	if capacity <= 0 {
		return 0, false
	}
	r := float64(used) / float64(capacity)
	if r < 0 {
		return 0, true
	}
	if r > 1 {
		return 1, true
	}
	return r, true
}

func isSchedulableActualState(state domain.ActualState) bool {
	return state == domain.ActualPending ||
		state == domain.ActualStopped ||
		state == domain.ActualFailed
}
