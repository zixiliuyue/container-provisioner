package controlplane

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sort"
	"strings"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"github.com/zixiliuyue/container-provisioner/internal/store"
)

// reconcileDaemonSetsLocked 在持有 reconcileMu 期间对账全部 DaemonSet：
//   - Deleting 态：标删全部归属容器，待零残留后 FinalizeDeleteDaemonSet；
//   - 稳态：按节点 ID 升序计算健康且匹配选择器/亲和性/污点容忍的节点集合；
//     移出不再匹配的副本、去重同节点多余副本、对 Revision 落后副本先删旧等待确认再建新；
//     对缺失当前版本副本的合格节点创建 PinnedNodeID=node.ID 的确定性容器并立即尝试调度。
func (s *Server) reconcileDaemonSetsLocked(ctx context.Context) {
	daemonSets := s.store.ListDaemonSets(store.WorkloadFilter{})
	if len(daemonSets) == 0 {
		return
	}
	nodes := s.store.ListNodes()
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID < nodes[j].ID })

	for _, ds := range daemonSets {
		if ctx != nil && ctx.Err() != nil {
			return
		}
		children := s.store.ListContainers(store.ContainerFilter{
			OwnerKind: domain.OwnerKindDaemonSet,
			OwnerID:   ds.ID,
		})
		if ds.Deleting {
			if err := s.reconcileDaemonSetDeleteLocked(ds, children); errors.Is(err, raft.ErrNotLeader) {
				return
			}
			continue
		}

		eligibleNodes := make([]domain.NodeRecord, 0, len(nodes))
		eligibleSet := make(map[string]bool, len(nodes))
		for _, n := range nodes {
			if !daemonSetNodeEligible(n, ds.Template) {
				continue
			}
			eligibleNodes = append(eligibleNodes, n)
			eligibleSet[n.ID] = true
		}

		byNode := make(map[string][]domain.ContainerRecord, len(children))
		terminatingOnNode := make(map[string]bool)
		for _, c := range children {
			targetNode := c.PinnedNodeID
			if targetNode == "" {
				targetNode = c.NodeID
			}
			if c.DesiredState == domain.DesiredDeleted {
				terminatingOnNode[targetNode] = true
				if s.canFinalizeImmediately(c.NodeID) {
					if err := s.finalizeDeleteCAS(c.ID); errors.Is(err, raft.ErrNotLeader) {
						return
					}
				}
				continue
			}
			byNode[targetNode] = append(byNode[targetNode], c)
		}

		activeAtCurrentRev := make(map[string]bool, len(eligibleNodes))
		for nodeID, list := range byNode {
			if !eligibleSet[nodeID] {
				// 节点失联、排空、标签变更或新增未容忍污点：清理已不再匹配的副本。
				for _, c := range list {
					if err := s.deleteWorkloadContainerLocked(c.ID); errors.Is(err, raft.ErrNotLeader) {
						return
					}
					terminatingOnNode[nodeID] = true
				}
				continue
			}
			// 按“当前版本优先、就绪优先、运行中优先、创建更早优先”排序，保留首个最优副本其余去重。
			sortDaemonSetKeepOrder(list, ds.Revision)
			kept := false
			for _, c := range list {
				isTerminal := c.ActualState == domain.ActualStopped || c.ActualState == domain.ActualFailed
				if c.OwnerRevision < ds.Revision || isTerminal || kept {
					if err := s.deleteWorkloadContainerLocked(c.ID); errors.Is(err, raft.ErrNotLeader) {
						return
					}
					terminatingOnNode[nodeID] = true
					continue
				}
				kept = true
				activeAtCurrentRev[nodeID] = true
			}
		}

		for _, n := range eligibleNodes {
			if ctx != nil && ctx.Err() != nil {
				return
			}
			// 若该节点仍有旧版本或待删容器尚未退出，暂不创建新副本，避免同节点 HostPort/资源冲突。
			if activeAtCurrentRev[n.ID] || terminatingOnNode[n.ID] {
				continue
			}
			if _, err := s.createAndScheduleDaemonSetPodLocked(ctx, ds, n.ID); err != nil {
				if errors.Is(err, raft.ErrNotLeader) {
					return
				}
				if errors.Is(err, store.ErrWorkloadDeleting) || errors.Is(err, store.ErrNotFound) {
					break
				}
				log.Printf("controlplane: create daemonset %s pod on node %s failed: %v", ds.ID, n.ID, err)
			}
		}

		// 重读最新子容器集合，按当前合格节点口径回写状态计数。
		freshChildren := s.store.ListContainers(store.ContainerFilter{
			OwnerKind: domain.OwnerKindDaemonSet,
			OwnerID:   ds.ID,
		})
		desiredCount := int32(len(eligibleNodes))
		var currentCount, readyCount int32
		for _, c := range freshChildren {
			if c.DesiredState != domain.DesiredRunning || c.OwnerRevision != ds.Revision {
				continue
			}
			targetNode := c.PinnedNodeID
			if targetNode == "" {
				targetNode = c.NodeID
			}
			if !eligibleSet[targetNode] {
				continue
			}
			currentCount++
			if c.ActualState == domain.ActualRunning && c.Ready && eligibleSet[c.NodeID] {
				readyCount++
			}
		}
		_, _, updErr := s.updateDaemonSetCAS(ds.ID, func(cur *domain.DaemonSetRecord) error {
			if cur.Deleting {
				return errNoOp
			}
			if cur.DesiredNumberScheduled == desiredCount &&
				cur.CurrentNumberScheduled == currentCount &&
				cur.NumberReady == readyCount {
				return errNoOp
			}
			cur.DesiredNumberScheduled = desiredCount
			cur.CurrentNumberScheduled = currentCount
			cur.NumberReady = readyCount
			return nil
		})
		if errors.Is(updErr, raft.ErrNotLeader) {
			return
		}
		if updErr != nil && !errors.Is(updErr, store.ErrNotFound) {
			log.Printf("controlplane: update daemonset %s status failed: %v", ds.ID, updErr)
		}
	}
}

func (s *Server) reconcileDaemonSetDeleteLocked(ds domain.DaemonSetRecord, children []domain.ContainerRecord) error {
	for _, c := range children {
		if c.DesiredState == domain.DesiredDeleted {
			if s.canFinalizeImmediately(c.NodeID) {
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
	if len(s.store.ListContainers(store.ContainerFilter{OwnerKind: domain.OwnerKindDaemonSet, OwnerID: ds.ID})) > 0 {
		return nil
	}
	if err := s.finalizeDeleteDaemonSetCAS(ds.ID); err != nil {
		return err
	}
	s.emitEvent(domain.EventRecord{
		Type:         domain.EventNormal,
		Reason:       "DaemonSetDeleted",
		ResourceKind: "DaemonSet",
		ResourceID:   ds.ID,
		Namespace:    ds.Namespace,
		Message:      fmt.Sprintf("daemonset %s (%s) deleted", ds.Name, ds.ID),
	})
	return nil
}

func (s *Server) createAndScheduleDaemonSetPodLocked(ctx context.Context, ds domain.DaemonSetRecord, nodeID string) (domain.ContainerRecord, error) {
	if ctx != nil && ctx.Err() != nil {
		return domain.ContainerRecord{}, ctx.Err()
	}
	id, err := generateContainerID()
	if err != nil {
		return domain.ContainerRecord{}, err
	}
	rec := domain.ContainerRecord{
		ID:            id,
		Namespace:     ds.Namespace,
		Name:          fmt.Sprintf("%s-%s-r%d-%s", ds.Name, nodeID, ds.Revision, strings.TrimPrefix(id, "ctr-")),
		Spec:          ds.Template,
		PinnedNodeID:  nodeID,
		DesiredState:  domain.DesiredRunning,
		ActualState:   domain.ActualPending,
		OwnerKind:     domain.OwnerKindDaemonSet,
		OwnerID:       ds.ID,
		OwnerRevision: ds.Revision,
		OwnerSpecHash: ds.SpecHash,
	}
	return s.createAndScheduleWorkloadContainerLocked(rec, fmt.Sprintf("daemonset %s (node=%s, rev=%d)", ds.ID, nodeID, ds.Revision))
}

func daemonSetNodeEligible(n domain.NodeRecord, tmpl domain.ContainerSpec) bool {
	if n.Connectivity != domain.NodeReady || n.Draining {
		return false
	}
	if !matchNodeSelectorMap(tmpl.NodeSelector, n.Labels) {
		return false
	}
	if tmpl.Affinity != nil && !domain.MatchNodeAffinityRequired(tmpl.Affinity.NodeAffinity, n.Labels) {
		return false
	}
	ok, _ := domain.MatchNodeTaintsForSchedule(n.Taints, tmpl.Tolerations)
	return ok
}

func matchNodeSelectorMap(selector, labels map[string]string) bool {
	for k, want := range selector {
		if got, ok := labels[k]; !ok || got != want {
			return false
		}
	}
	return true
}

func sortDaemonSetKeepOrder(list []domain.ContainerRecord, targetRev uint64) {
	sort.Slice(list, func(i, j int) bool {
		a, b := list[i], list[j]
		aCur := a.OwnerRevision == targetRev
		bCur := b.OwnerRevision == targetRev
		if aCur != bCur {
			return aCur
		}
		aReady := a.ActualState == domain.ActualRunning && a.Ready
		bReady := b.ActualState == domain.ActualRunning && b.Ready
		if aReady != bReady {
			return aReady
		}
		aRun := a.ActualState == domain.ActualRunning
		bRun := b.ActualState == domain.ActualRunning
		if aRun != bRun {
			return aRun
		}
		if !a.CreatedAt.Equal(b.CreatedAt) {
			return a.CreatedAt.Before(b.CreatedAt)
		}
		return a.ID < b.ID
	})
}

func (s *Server) finalizeDeleteDaemonSetCAS(dsID string) error {
	for i := 0; i < maxCASRetries; i++ {
		cur, err := s.store.GetDaemonSet(dsID)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return nil
			}
			return err
		}
		err = s.store.FinalizeDeleteDaemonSet(dsID, cur.Version)
		if err == nil || errors.Is(err, store.ErrCompactFailed) {
			if errors.Is(err, store.ErrCompactFailed) {
				log.Printf("controlplane: auto compact failed after finalizing daemonset %s: %v", dsID, err)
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
	return fmt.Errorf("%w: finalize daemonset %s", store.ErrVersionConflict, dsID)
}
