package controlplane

import (
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"github.com/zixiliuyue/container-provisioner/internal/store"
)

// reconcileStatefulSetsLocked 在持有 reconcileMu 期间对账全部 StatefulSet：
//   - Deleting 态：OrderedReady 逆序逐个删除，Parallel 并行标删；严守失联节点防脑裂围栏；
//   - 缩容（ord >= Replicas）：OrderedReady 仅删除当前最大序号并等待彻底消失后再继续递减；
//   - 扩容/创建（0..Replicas-1）：若槽位仍存在任何记录（含失联围栏态），绝不创建重复实例；
//     OrderedReady 要求前序 0..i-1 均已 Running & Ready（仅当不存在旧版本待更新副本时再额外要求匹配 sts.Revision，
//     以免逆序滚动更新 N-1 -> 0 在重建 N-1 时被 0..N-2 旧版本死锁）；
//   - 滚动更新：待 0..Replicas-1 全部就绪后按 N-1 -> 0 逆序逐个替换落后 Revision 的副本；
//   - 每个副本绑定确定性名称/Hostname (<sts>-<ord>) 及经 StatefulSetVolumeName 哈希隔离的独占持久化卷。
func (s *Server) reconcileStatefulSetsLocked(ctx context.Context) {
	sets := s.store.ListStatefulSets(store.WorkloadFilter{})
	if len(sets) == 0 {
		return
	}
	nodes := s.store.ListNodes()
	nodeReady := make(map[string]bool, len(nodes))
	for _, n := range nodes {
		nodeReady[n.ID] = n.Connectivity == domain.NodeReady
	}

	for _, sts := range sets {
		if ctx != nil && ctx.Err() != nil {
			return
		}
		children := s.store.ListContainers(store.ContainerFilter{
			OwnerKind: domain.OwnerKindStatefulSet,
			OwnerID:   sts.ID,
		})
		policy := sts.PodManagementPolicy
		if policy == "" {
			policy = domain.OrderedReady
		}

		if sts.Deleting {
			if err := s.reconcileStatefulSetDeleteLocked(sts, children, policy); errors.Is(err, raft.ErrNotLeader) {
				return
			}
			continue
		}

		byOrdinal := make(map[int32][]domain.ContainerRecord, len(children))
		maxOrdinal := int32(-1)
		for _, c := range children {
			if c.Ordinal == nil {
				continue
			}
			ord := *c.Ordinal
			byOrdinal[ord] = append(byOrdinal[ord], c)
			if ord > maxOrdinal {
				maxOrdinal = ord
			}
			// 先尝试终结已标记 DesiredDeleted 且不受失联围栏保护的副本。
			if c.DesiredState == domain.DesiredDeleted && s.canFinalizeImmediately(c.NodeID) && !s.isStatefulSetFenced(c) {
				if err := s.finalizeDeleteCAS(c.ID); errors.Is(err, raft.ErrNotLeader) {
					return
				}
			}
		}

		// 若本轮终结了部分待删容器，重读最新视图再执行扩缩与更新判定。
		children = s.store.ListContainers(store.ContainerFilter{
			OwnerKind: domain.OwnerKindStatefulSet,
			OwnerID:   sts.ID,
		})
		byOrdinal = make(map[int32][]domain.ContainerRecord, len(children))
		maxOrdinal = int32(-1)
		for _, c := range children {
			if c.Ordinal == nil {
				continue
			}
			ord := *c.Ordinal
			byOrdinal[ord] = append(byOrdinal[ord], c)
			if ord > maxOrdinal {
				maxOrdinal = ord
			}
		}

		desired := sts.Replicas
		surplusBlocked := false
		if maxOrdinal >= desired {
			if policy == domain.OrderedReady {
				surplusBlocked = true
				for _, c := range byOrdinal[maxOrdinal] {
					if c.DesiredState != domain.DesiredDeleted {
						if err := s.deleteWorkloadContainerLocked(c.ID); errors.Is(err, raft.ErrNotLeader) {
							return
						}
					}
				}
			} else {
				for ord := desired; ord <= maxOrdinal; ord++ {
					for _, c := range byOrdinal[ord] {
						if c.DesiredState != domain.DesiredDeleted {
							if err := s.deleteWorkloadContainerLocked(c.ID); errors.Is(err, raft.ErrNotLeader) {
								return
							}
						}
					}
				}
			}
		}

		if !surplusBlocked {
			// 先清理健康节点上意外停机/失败的副本记录（不触碰失联围栏态副本），随后触发重建。
			for ord := int32(0); ord < desired; ord++ {
				for _, c := range byOrdinal[ord] {
					if c.DesiredState == domain.DesiredRunning &&
						(c.ActualState == domain.ActualStopped || c.ActualState == domain.ActualFailed) &&
						!s.isStatefulSetFenced(c) {
						if err := s.deleteWorkloadContainerLocked(c.ID); errors.Is(err, raft.ErrNotLeader) {
							return
						}
					}
				}
			}

			// 判断是否存在待逆序滚动更新的旧版本副本，决定新建槽位时前序槽位是否必须已达当前 Revision。
			hasOutdatedLower := func(limit int32) bool {
				for k := int32(0); k < limit; k++ {
					for _, c := range byOrdinal[k] {
						if c.DesiredState == domain.DesiredRunning && c.OwnerRevision < sts.Revision {
							return true
						}
					}
				}
				return false
			}
			slotReady := func(ord int32, requireCurrentRev bool) bool {
				list := byOrdinal[ord]
				if len(list) != 1 {
					return false
				}
				c := list[0]
				if c.DesiredState != domain.DesiredRunning || c.ActualState != domain.ActualRunning || !c.Ready || !nodeReady[c.NodeID] {
					return false
				}
				if requireCurrentRev && c.OwnerRevision != sts.Revision {
					return false
				}
				return true
			}

			// 阶段 1：创建缺失槽位（若槽位已有任何记录含失联围栏副本，绝对禁止新建重复实例）。
			allSlotsPresentAndReady := true
			for ord := int32(0); ord < desired; ord++ {
				if ctx != nil && ctx.Err() != nil {
					return
				}
				if len(byOrdinal[ord]) > 0 {
					if !slotReady(ord, false) {
						allSlotsPresentAndReady = false
					}
					continue
				}
				allSlotsPresentAndReady = false
				canCreate := true
				if policy == domain.OrderedReady {
					requireCurRev := !hasOutdatedLower(ord)
					for prev := int32(0); prev < ord; prev++ {
						if !slotReady(prev, requireCurRev) {
							canCreate = false
							break
						}
					}
				}
				if !canCreate {
					break
				}
				if _, err := s.createAndScheduleStatefulSetPodLocked(ctx, sts, ord); err != nil {
					if errors.Is(err, raft.ErrNotLeader) {
						return
					}
					if errors.Is(err, store.ErrWorkloadDeleting) || errors.Is(err, store.ErrNotFound) {
						break
					}
					log.Printf("controlplane: create statefulset %s ordinal %d failed: %v", sts.ID, ord, err)
					if policy == domain.OrderedReady {
						break
					}
				}
				if policy == domain.OrderedReady {
					// 新建槽位尚未 Ready，立即停止推进后续序号。
					break
				}
			}

			// 阶段 2：全部期望槽位均存在且 Running & Ready 时，按 N-1 -> 0 逆序逐个滚动替换旧 Revision 副本。
			if allSlotsPresentAndReady {
				for ord := desired - 1; ord >= 0; ord-- {
					list := byOrdinal[ord]
					if len(list) != 1 {
						break
					}
					c := list[0]
					if c.OwnerRevision < sts.Revision {
						if err := s.deleteWorkloadContainerLocked(c.ID); errors.Is(err, raft.ErrNotLeader) {
							return
						}
						break
					}
					if !slotReady(ord, true) {
						break
					}
				}
			}
		}

		// 重读最新子容器并回写 CurrentReplicas / ReadyReplicas。
		fresh := s.store.ListContainers(store.ContainerFilter{
			OwnerKind: domain.OwnerKindStatefulSet,
			OwnerID:   sts.ID,
		})
		var currentCount, readyCount int32
		for _, c := range fresh {
			if c.DesiredState != domain.DesiredRunning {
				continue
			}
			currentCount++
			if c.ActualState == domain.ActualRunning && c.Ready && nodeReady[c.NodeID] {
				readyCount++
			}
		}
		_, _, updErr := s.updateStatefulSetCAS(sts.ID, func(cur *domain.StatefulSetRecord) error {
			if cur.Deleting {
				return errNoOp
			}
			if cur.CurrentReplicas == currentCount && cur.ReadyReplicas == readyCount {
				return errNoOp
			}
			cur.CurrentReplicas = currentCount
			cur.ReadyReplicas = readyCount
			return nil
		})
		if errors.Is(updErr, raft.ErrNotLeader) {
			return
		}
		if updErr != nil && !errors.Is(updErr, store.ErrNotFound) {
			log.Printf("controlplane: update statefulset %s status failed: %v", sts.ID, updErr)
		}
	}
}

func (s *Server) reconcileStatefulSetDeleteLocked(sts domain.StatefulSetRecord, children []domain.ContainerRecord, policy domain.PodManagementPolicy) error {
	if policy == domain.Parallel {
		for _, c := range children {
			if c.DesiredState == domain.DesiredDeleted {
				if s.canFinalizeImmediately(c.NodeID) && !s.isStatefulSetFenced(c) {
					if err := s.finalizeDeleteCAS(c.ID); errors.Is(err, raft.ErrNotLeader) {
						return err
					}
				}
				continue
			}
			if err := s.deleteWorkloadContainerLocked(c.ID); errors.Is(err, raft.ErrNotLeader) {
				return err
			}
		}
	} else {
		// OrderedReady 删除必须严格按最大序号递减，且高序号尚未终结前不得删除低序号。
		var highest *domain.ContainerRecord
		var highestOrd int32 = -1
		for i := range children {
			ord := int32(0)
			if children[i].Ordinal != nil {
				ord = *children[i].Ordinal
			}
			if highest == nil || ord > highestOrd {
				highest = &children[i]
				highestOrd = ord
			}
		}
		if highest != nil {
			for i := range children {
				ord := int32(0)
				if children[i].Ordinal != nil {
					ord = *children[i].Ordinal
				}
				if ord != highestOrd {
					continue
				}
				c := children[i]
				if c.DesiredState == domain.DesiredDeleted {
					if s.canFinalizeImmediately(c.NodeID) && !s.isStatefulSetFenced(c) {
						if err := s.finalizeDeleteCAS(c.ID); errors.Is(err, raft.ErrNotLeader) {
							return err
						}
					}
					continue
				}
				if err := s.deleteWorkloadContainerLocked(c.ID); errors.Is(err, raft.ErrNotLeader) {
					return err
				}
			}
		}
	}

	if len(s.store.ListContainers(store.ContainerFilter{OwnerKind: domain.OwnerKindStatefulSet, OwnerID: sts.ID})) > 0 {
		return nil
	}
	if err := s.finalizeDeleteStatefulSetCAS(sts.ID); err != nil {
		return err
	}
	s.emitEvent(domain.EventRecord{
		Type:         domain.EventNormal,
		Reason:       "StatefulSetDeleted",
		ResourceKind: "StatefulSet",
		ResourceID:   sts.ID,
		Namespace:    sts.Namespace,
		Message:      fmt.Sprintf("statefulset %s (%s) deleted", sts.Name, sts.ID),
	})
	return nil
}

func (s *Server) createAndScheduleStatefulSetPodLocked(ctx context.Context, sts domain.StatefulSetRecord, ordinal int32) (domain.ContainerRecord, error) {
	if ctx != nil && ctx.Err() != nil {
		return domain.ContainerRecord{}, ctx.Err()
	}
	id, err := generateContainerID()
	if err != nil {
		return domain.ContainerRecord{}, err
	}
	spec := sts.Template.Normalized()
	// 将 VolumeClaimTemplates 派生为带命名空间+序号短哈希隔离的独占命名卷，防止跨副本/跨命名空间卷碰撞。
	for _, vt := range sts.VolumeClaimTemplates {
		volName := domain.StatefulSetVolumeName(sts.Namespace, sts.Name, vt.Name, ordinal)
		spec.Volumes = append(spec.Volumes, domain.VolumeMount{
			Type:     domain.VolumeTypeVolume,
			Name:     volName,
			Target:   vt.Target,
			ReadOnly: vt.ReadOnly,
		})
	}
	podName := fmt.Sprintf("%s-%d", sts.Name, ordinal)
	ordCopy := ordinal
	rec := domain.ContainerRecord{
		ID:            id,
		Namespace:     sts.Namespace,
		Name:          podName,
		Spec:          spec,
		DesiredState:  domain.DesiredRunning,
		ActualState:   domain.ActualPending,
		OwnerKind:     domain.OwnerKindStatefulSet,
		OwnerID:       sts.ID,
		OwnerRevision: sts.Revision,
		OwnerSpecHash: sts.SpecHash,
		Ordinal:       &ordCopy,
		Hostname:      podName,
	}
	return s.createAndScheduleWorkloadContainerLocked(rec, fmt.Sprintf("statefulset %s (ordinal=%d, rev=%d)", sts.ID, ordinal, sts.Revision))
}

// createAndScheduleWorkloadContainerLocked 为 DaemonSet/Job/StatefulSet 统一执行“入库 Pending -> 同步选点调度 -> 锁外异步 Dispatch”。
func (s *Server) createAndScheduleWorkloadContainerLocked(rec domain.ContainerRecord, ownerDesc string) (domain.ContainerRecord, error) {
	created, _, err := s.store.CreateContainer(rec, "", rec.OwnerSpecHash)
	if err != nil {
		if errors.Is(err, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after creating container %s for %s: %v", created.ID, ownerDesc, err)
		} else {
			return domain.ContainerRecord{}, err
		}
	}
	s.emitEvent(domain.EventRecord{
		Type:         domain.EventNormal,
		Reason:       "Created",
		ResourceKind: "Container",
		ResourceID:   created.ID,
		Namespace:    created.Namespace,
		Message:      fmt.Sprintf("container %s created for %s", created.ID, ownerDesc),
	})

	var (
		scheduledRec domain.ContainerRecord
		scheduled    bool
	)
	for attempt := 0; attempt < maxCASRetries; attempt++ {
		var schedErr error
		scheduledRec, scheduled, schedErr = s.scheduleOneSerialized(created.ID)
		if schedErr == nil {
			break
		}
		if errors.Is(schedErr, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after scheduling container %s: %v", created.ID, schedErr)
			break
		}
		if errors.Is(schedErr, raft.ErrNotLeader) {
			return created, schedErr
		}
		if errors.Is(schedErr, store.ErrVersionConflict) {
			latest, getErr := s.store.GetContainer(created.ID)
			if getErr != nil {
				return created, getErr
			}
			if latest.NodeID != "" || latest.ActualState != domain.ActualPending || latest.DesiredState != domain.DesiredRunning {
				if latest.NodeID != "" && isDesiredActiveState(latest.ActualState) {
					s.dispatchAsync(latest)
				}
				return latest, nil
			}
			scheduledRec = latest
			continue
		}
		return created, schedErr
	}

	if scheduled {
		s.clearScheduleFailed(scheduledRec.ID)
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "Scheduled",
			ResourceKind: "Container",
			ResourceID:   scheduledRec.ID,
			Namespace:    scheduledRec.Namespace,
			NodeID:       scheduledRec.NodeID,
			Epoch:        scheduledRec.PlacementEpoch,
			Message:      fmt.Sprintf("scheduled onto node %s (epoch=%d)", scheduledRec.NodeID, scheduledRec.PlacementEpoch),
		})
		s.dispatchAsync(scheduledRec)
		return scheduledRec, nil
	}
	if scheduledRec.ID != "" {
		s.emitScheduleFailedThrottled(created.Namespace, created.ID, scheduledRec.StatusMessage)
		return scheduledRec, nil
	}
	s.emitScheduleFailedThrottled(created.Namespace, created.ID, "")
	return created, nil
}

// deleteWorkloadContainerLocked 标记工作负载子容器为 DesiredDeleted；
// 对未 ForceDeleted 且位于失联/离线节点的 StatefulSet 副本跳过立即终结，保留防脑裂围栏。
func (s *Server) deleteWorkloadContainerLocked(containerID string) error {
	updated, _, err := s.updateContainerCAS(containerID, func(c *domain.ContainerRecord) error {
		nextActual := c.ActualState
		if c.NodeID != "" && isDesiredActiveState(c.ActualState) &&
			domain.CanTransitionActual(c.ActualState, domain.ActualStopping) {
			nextActual = domain.ActualStopping
		}
		if c.DesiredState == domain.DesiredDeleted && c.ActualState == nextActual {
			return errNoOp
		}
		c.DesiredState = domain.DesiredDeleted
		c.ActualState = nextActual
		c.Ready = false
		return nil
	})
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil
		}
		return err
	}
	s.evictContainerStats(updated.ID)
	s.clearScheduleFailed(updated.ID)
	if s.canFinalizeImmediately(updated.NodeID) && !s.isStatefulSetFenced(updated) {
		return s.finalizeDeleteCAS(updated.ID)
	}
	s.stopAsync(updated, 0, true)
	return nil
}

func (s *Server) finalizeDeleteStatefulSetCAS(stsID string) error {
	for i := 0; i < maxCASRetries; i++ {
		cur, err := s.store.GetStatefulSet(stsID)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return nil
			}
			return err
		}
		err = s.store.FinalizeDeleteStatefulSet(stsID, cur.Version)
		if err == nil || errors.Is(err, store.ErrCompactFailed) {
			if errors.Is(err, store.ErrCompactFailed) {
				log.Printf("controlplane: auto compact failed after finalizing statefulset %s: %v", stsID, err)
			}
			return nil
		}
		if errors.Is(err, store.ErrNotFound) {
			return nil
		}
		if errors.Is(err, store.ErrVersionConflict) {
			continue
		}
		return err
	}
	return fmt.Errorf("%w: finalize statefulset %s", store.ErrVersionConflict, stsID)
}
