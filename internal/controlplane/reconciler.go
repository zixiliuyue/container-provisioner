package controlplane

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"github.com/zixiliuyue/container-provisioner/internal/store"
)

// StartReconciler 幂等启动后台对账与故障转移循环。
// 外部 ctx 取消或调用 Server.Stop() 均会触发该循环收敛退出。
func (s *Server) StartReconciler(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	if s.reconcilerStarted || s.stopped {
		s.mu.Unlock()
		return
	}
	rCtx, rCancel := context.WithCancel(ctx)
	done := make(chan struct{})
	s.reconcilerStarted = true
	s.reconcileCancel = rCancel
	s.reconcileDone = done
	s.bgWG.Add(1)
	s.mu.Unlock()

	go func() {
		defer s.bgWG.Done()
		defer close(done)
		defer rCancel()
		s.runReconciler(rCtx)
	}()
}

func (s *Server) stopReconciler() {
	s.mu.Lock()
	cancel := s.reconcileCancel
	done := s.reconcileDone
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
	s.mu.Lock()
	if s.reconcileDone == done {
		s.reconcilerStarted = false
		s.reconcileCancel = nil
		s.reconcileDone = nil
	}
	s.mu.Unlock()
}

func (s *Server) runReconciler(ctx context.Context) {
	ticker := time.NewTicker(s.cfg.ReconcileInterval)
	defer ticker.Stop()
	log.Printf("controlplane: reconciler started (interval=%s, lease_ttl=%s)", s.cfg.ReconcileInterval, s.cfg.LeaseTTL)
	for {
		select {
		case <-ctx.Done():
			log.Printf("controlplane: reconciler stopped")
			return
		case <-ticker.C:
			s.reconcileOnceWithContext(ctx)
		case <-s.reconcileWakeCh:
			s.reconcileOnceWithContext(ctx)
		}
	}
}

// reconcileOnce 执行一轮基于当前领导权上下文的串行化对账。
func (s *Server) reconcileOnce() {
	s.reconcileOnceWithContext(s.currentLeaderContext())
}

// reconcileOnceWithContext 执行一轮确定性串行化对账：
//  1. 探测租约超时节点（尊重切主宽限窗口）并置为 NodeUnreachable，释放非 StatefulSet 围栏容器及终结 DesiredDeleted 墓碑；
//     并对已经处于 Unreachable/Offline 的节点执行幂等清理，修补并发 AssignContainer 或控制面重启留下的孤儿分配；
//  2. 评估节点 NoExecute 污点对在运行容器的驱逐与宽限截止时间（reconcileNoExecuteTaintsLocked）；
//  3. 终结所属节点已消失或不可达的非围栏 DesiredDeleted 墓碑；
//  4. 执行 Deployment 声明式控制器对账；
//  5. 按顺序执行 HPA -> DaemonSet -> Job -> CronJob -> StatefulSet 工作负载控制器对账；
//  6. 唤醒队列中 DesiredRunning && ActualPending 的容器执行调度（不触碰 Stopped/Failed）；
//  7. 执行 Service/Endpoints 对账（删除收尾清理与按容器就绪态实时摘流）。
func (s *Server) reconcileOnceWithContext(ctx context.Context) {
	s.reconcileMu.Lock()
	defer s.reconcileMu.Unlock()

	if ctx != nil && ctx.Err() != nil {
		return
	}

	now := s.now()
	for _, n := range s.store.ListNodes() {
		if ctx != nil && ctx.Err() != nil {
			return
		}
		if n.Connectivity == domain.NodeReady && !n.LeaseExpiresAt.IsZero() && now.After(n.LeaseExpiresAt) {
			if s.inNodeGraceWindow(n.ID, now) {
				// 新 Leader 当选初期对切换前健康节点授予 [leaderElectedAt, leaderElectedAt+LeaseTTL] 宽限窗口，
				// 避免选主耗尽原租约余量时误判失联并触发无效迁移风暴。
				continue
			}
			_, transitioned, err := s.store.MarkNodeUnreachable(n.ID, n.LeaseVersion, now)
			if err != nil {
				if errors.Is(err, store.ErrCompactFailed) {
					// 失联状态已落盘提交，仅自动压缩失败，记录日志后继续发出事件与释放容器。
					log.Printf("controlplane: auto compact failed after marking node %s unreachable: %v", n.ID, err)
				} else if errors.Is(err, store.ErrVersionConflict) || errors.Is(err, store.ErrNotFound) {
					// 并发心跳或重新注册已推进 LeaseVersion（或节点已移除），跳过过期失联判定待下轮复核。
					continue
				} else if errors.Is(err, raft.ErrNotLeader) || (ctx != nil && ctx.Err() != nil) {
					return
				} else {
					log.Printf("controlplane: mark node %s unreachable failed: %v", n.ID, err)
					continue
				}
			}
			if transitioned {
				log.Printf("controlplane: node %s lease expired (expired_at=%s), marked Unreachable",
					n.ID, n.LeaseExpiresAt.Format(time.RFC3339Nano))
				s.evictNodeStats(n.ID)
				s.emitEvent(domain.EventRecord{
					Type:         domain.EventWarning,
					Reason:       "NodeUnreachable",
					ResourceKind: "Node",
					ResourceID:   n.ID,
					NodeID:       n.ID,
					Message:      fmt.Sprintf("node %s lease expired at %s", n.ID, n.LeaseExpiresAt.Format(time.RFC3339)),
				})
				s.releaseNodeContainers(n.ID, "node unreachable", true)
			}
			continue
		}

		// 自愈兜底：若并发调度刚把容器绑上随后才转 Unreachable 的节点，或控制面重启前未释放完，本轮补齐释放。
		if n.Connectivity == domain.NodeUnreachable || n.Connectivity == domain.NodeOffline {
			reason := "node unreachable"
			if n.Connectivity == domain.NodeOffline {
				reason = "node offline"
			}
			s.evictNodeStats(n.ID)
			s.releaseNodeContainers(n.ID, reason, true)
		}
	}

	if ctx != nil && ctx.Err() != nil {
		return
	}
	s.reconcileNoExecuteTaintsLocked(ctx, now)

	for _, c := range s.store.ListContainers(store.ContainerFilter{DesiredState: domain.DesiredDeleted}) {
		if ctx != nil && ctx.Err() != nil {
			return
		}
		s.finalizeDeleteIfUnreachable(c.ID)
	}

	if ctx != nil && ctx.Err() != nil {
		return
	}
	s.reconcileDeploymentsLocked(ctx)

	if ctx != nil && ctx.Err() != nil {
		return
	}
	s.reconcileHPAsLocked(ctx, now)

	if ctx != nil && ctx.Err() != nil {
		return
	}
	s.reconcileDaemonSetsLocked(ctx)

	if ctx != nil && ctx.Err() != nil {
		return
	}
	s.reconcileJobsLocked(ctx)

	if ctx != nil && ctx.Err() != nil {
		return
	}
	s.reconcileCronJobsLocked(ctx, now)

	if ctx != nil && ctx.Err() != nil {
		return
	}
	s.reconcileStatefulSetsLocked(ctx)

	if ctx != nil && ctx.Err() != nil {
		return
	}
	s.schedulePendingBestEffort()

	if ctx != nil && ctx.Err() != nil {
		return
	}
	s.reconcileServicesLocked(ctx)
}

// releaseNodeContainers 释放指定节点上活跃的 DesiredRunning 容器回 Pending 以触发重调度；
// 清空 NodeID 后保留原有 PlacementEpoch，这样即使容器尚未落到新节点，旧节点重连心跳也会立即被 IsFenced 拦截。
// finalizeDeleted 仅在节点已失联或下线时传 true，Drain 排空（节点仍 Ready）时必须传 false 以等待 Agent 确认移除。
func (s *Server) releaseNodeContainers(nodeID, reason string, finalizeDeleted bool) {
	// 在锁与 CAS 回调之外读取一次节点连通性，避免在 Store 写锁回调内嵌套读存储引发死锁。
	nodeUnconfirmed := finalizeDeleted
	if node, err := s.store.GetNode(nodeID); err == nil {
		if node.Connectivity == domain.NodeUnreachable || node.Connectivity == domain.NodeOffline {
			nodeUnconfirmed = true
		}
	}
	containers := s.store.ListContainers(store.ContainerFilter{NodeID: nodeID})
	for _, c := range containers {
		// 防脑裂围栏：节点失联或离线（无法确认旧进程已退出）时，未显式 ForceDeleted 的 StatefulSet 副本
		// 既不得终结删除也不得释放回 Pending 迁往其他节点，防止同一序号在双节点并发挂载独占持久化卷。
		if c.OwnerKind == domain.OwnerKindStatefulSet && !c.ForceDeleted && nodeUnconfirmed {
			continue
		}
		if c.DesiredState == domain.DesiredDeleted {
			if finalizeDeleted {
				s.finalizeDeleteOnNodeAbsence(c.ID, nodeID)
			}
			continue
		}
		if c.DesiredState != domain.DesiredRunning || !isReleasableActualState(c.ActualState) {
			continue
		}
		_, released, err := s.updateContainerCAS(c.ID, func(cur *domain.ContainerRecord) error {
			if cur.NodeID != nodeID || cur.DesiredState != domain.DesiredRunning || !isReleasableActualState(cur.ActualState) {
				return errNoOp
			}
			if cur.OwnerKind == domain.OwnerKindStatefulSet && !cur.ForceDeleted && nodeUnconfirmed {
				return errNoOp
			}
			// 防御性保留带卷容器与 StatefulSet 副本（含无卷）的节点固定归属，防止排空/失联后跨节点漂移。
			if (len(cur.Spec.Volumes) > 0 || cur.OwnerKind == domain.OwnerKindStatefulSet) && cur.PinnedNodeID == "" {
				cur.PinnedNodeID = nodeID
			}
			cur.ActualState = domain.ActualPending
			cur.NodeID = ""
			cur.AssignedPorts = nil
			cur.IPAddress = ""
			cur.Pid = 0
			cur.Ready = false
			cur.ProbeMessage = ""
			cur.StatusMessage = reason
			return nil
		})
		if err != nil {
			if errors.Is(err, raft.ErrNotLeader) {
				return
			}
			if !errors.Is(err, store.ErrNotFound) {
				log.Printf("controlplane: release container %s from node %s failed: %v", c.ID, nodeID, err)
			}
			continue
		}
		if released {
			s.evictContainerStats(c.ID)
			s.clearScheduleFailed(c.ID)
			s.emitEvent(domain.EventRecord{
				Type:         domain.EventWarning,
				Reason:       "MigrationTriggered",
				ResourceKind: "Container",
				ResourceID:   c.ID,
				Namespace:    c.Namespace,
				NodeID:       nodeID,
				Epoch:        c.PlacementEpoch,
				Message:      fmt.Sprintf("released container %s from node %s for rescheduling (%s)", c.ID, nodeID, reason),
			})
			log.Printf("controlplane: released container %s from node %s to Pending (%s)", c.ID, nodeID, reason)
		}
	}
}

func (s *Server) finalizeDeleteIfUnreachable(containerID string) {
	for i := 0; i < maxCASRetries; i++ {
		cur, err := s.store.GetContainer(containerID)
		if err != nil {
			if !errors.Is(err, store.ErrNotFound) {
				log.Printf("controlplane: get deleted container %s failed: %v", containerID, err)
			}
			return
		}
		if cur.DesiredState != domain.DesiredDeleted || !s.canFinalizeImmediately(cur.NodeID) || s.isStatefulSetFenced(cur) {
			return
		}
		err = s.store.FinalizeDeleteContainer(containerID, cur.Version)
		if err == nil || errors.Is(err, store.ErrCompactFailed) {
			if errors.Is(err, store.ErrCompactFailed) {
				log.Printf("controlplane: auto compact failed after finalizing unreachable deleted container %s: %v", containerID, err)
			}
			s.evictContainerStats(containerID)
			s.clearScheduleFailed(containerID)
			s.emitEvent(domain.EventRecord{
				Type:         domain.EventNormal,
				Reason:       "Deleted",
				ResourceKind: "Container",
				ResourceID:   containerID,
				Namespace:    cur.Namespace,
				NodeID:       cur.NodeID,
				Epoch:        cur.PlacementEpoch,
				Message:      fmt.Sprintf("container %s deleted (node unreachable/offline)", containerID),
			})
			return
		}
		if errors.Is(err, raft.ErrNotLeader) || errors.Is(err, context.Canceled) {
			return
		}
		if errors.Is(err, store.ErrNotFound) {
			return
		}
		if errors.Is(err, store.ErrVersionConflict) {
			continue
		}
		log.Printf("controlplane: finalize unreachable deleted container %s failed: %v", containerID, err)
		return
	}
}

func (s *Server) schedulePendingBestEffort() {
	pending := s.store.ListContainers(store.ContainerFilter{
		DesiredState: domain.DesiredRunning,
		ActualState:  domain.ActualPending,
	})
	scheduled := 0
	for _, c := range pending {
		rec, ok, err := s.scheduleOneSerialized(c.ID)
		if err != nil {
			if errors.Is(err, store.ErrCompactFailed) {
				log.Printf("controlplane: auto compact failed during ScheduleOne(%s): %v", c.ID, err)
			} else if errors.Is(err, raft.ErrNotLeader) {
				return
			} else if errors.Is(err, store.ErrVersionConflict) || errors.Is(err, store.ErrNotFound) {
				continue
			} else {
				log.Printf("controlplane: ScheduleOne(%s) failed: %v", c.ID, err)
				break
			}
		}
		if ok {
			scheduled++
			s.clearScheduleFailed(rec.ID)
			s.emitEvent(domain.EventRecord{
				Type:         domain.EventNormal,
				Reason:       "Scheduled",
				ResourceKind: "Container",
				ResourceID:   rec.ID,
				Namespace:    rec.Namespace,
				NodeID:       rec.NodeID,
				Epoch:        rec.PlacementEpoch,
				Message:      fmt.Sprintf("scheduled onto node %s (epoch=%d)", rec.NodeID, rec.PlacementEpoch),
			})
			continue
		}
		// 仅在仍为 Pending 且 DesiredRunning 时记录节流告警，避免并发 Stop/Delete 后误报。
		if rec.DesiredState == domain.DesiredRunning && rec.ActualState == domain.ActualPending {
			s.emitScheduleFailedThrottled(rec.Namespace, rec.ID, rec.StatusMessage)
		}
	}
	if scheduled > 0 {
		log.Printf("controlplane: scheduled %d pending container(s)", scheduled)
	}
}
