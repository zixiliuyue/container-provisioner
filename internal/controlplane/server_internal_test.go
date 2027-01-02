package controlplane

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/store"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type dispatchRecorderAgent struct {
	dispatched chan *apiv1.DispatchReq
}

func (a *dispatchRecorderAgent) DispatchContainer(_ context.Context, req *apiv1.DispatchReq) (*apiv1.AckResp, error) {
	select {
	case a.dispatched <- req:
	default:
	}
	return &apiv1.AckResp{Accepted: true}, nil
}

func (a *dispatchRecorderAgent) StopContainer(context.Context, *apiv1.StopReq) (*apiv1.AckResp, error) {
	return &apiv1.AckResp{Accepted: true}, nil
}

func (a *dispatchRecorderAgent) StreamLogs(*apiv1.StreamLogsReq, apiv1.NodeAgentService_StreamLogsServer) error {
	return status.Error(codes.Unimplemented, "unused")
}

func (a *dispatchRecorderAgent) Exec(apiv1.NodeAgentService_ExecServer) error {
	return status.Error(codes.Unimplemented, "unused")
}

func (a *dispatchRecorderAgent) GetStats(context.Context, *apiv1.GetStatsReq) (*apiv1.GetStatsResp, error) {
	return &apiv1.GetStatsResp{}, nil
}

// TestCreateContainerFailFastErrVersionConflictDeterministic 确定性复现并验证：
// CreateContainer 调度阶段命中 store.ErrVersionConflict 时必须重读最新快照并区分
// “仍处 Pending && NodeID==””与“已被后台调度绑定”。
func TestCreateContainerFailFastErrVersionConflictDeterministic(t *testing.T) {
	ctx := context.Background()

	t.Run("conflict while still pending retries and rolls back on FailFast", func(t *testing.T) {
		srv, err := New(Config{
			DataDir:           t.TempDir(),
			Strategy:          domain.StrategyBinPack,
			HeartbeatInterval: time.Second,
			LeaseTTL:          10 * time.Second,
			ReconcileInterval: time.Hour,
		})
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}
		t.Cleanup(srv.Stop)

		if _, err := srv.RegisterNode(ctx, &apiv1.RegisterNodeReq{
			NodeID:   "node-small",
			Address:  "127.0.0.1:19991",
			Capacity: domain.ResourceSpec{CPUMillis: 500, MemoryMB: 512, DiskMB: 500},
		}); err != nil {
			t.Fatalf("RegisterNode failed: %v", err)
		}

		// 模拟后台 reconciler.schedulePendingBestEffort 抢先调用 ScheduleOne -> markInsufficientCapacity
		// 刷新了 StatusMessage 并递增 Version（仍保持 ActualPending && NodeID==""），
		// 导致 CreateContainer 首次 ScheduleOne 命中 store.ErrVersionConflict。
		var calls atomic.Int32
		srv.scheduleOneFn = func(id string) (domain.ContainerRecord, bool, error) {
			n := calls.Add(1)
			if n == 1 {
				if _, scheduled, sErr := srv.scheduler.ScheduleOne(id); sErr != nil || scheduled {
					t.Errorf("simulated reconciler ScheduleOne got scheduled=%v err=%v", scheduled, sErr)
				}
				return domain.ContainerRecord{}, false, store.ErrVersionConflict
			}
			return srv.scheduler.ScheduleOne(id)
		}

		spec := domain.ContainerSpec{
			Image:     "app:big",
			Resources: domain.ResourceSpec{CPUMillis: 800, MemoryMB: 256, DiskMB: 100},
		}
		_, err = srv.CreateContainer(ctx, &apiv1.CreateContainerReq{
			IdempotencyKey: "k-conflict-pending",
			Name:           "conflict-pending",
			Spec:           spec,
			FailFast:       true,
		})
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("expected ResourceExhausted after conflict on Pending FailFast, got %v", err)
		}
		if got := calls.Load(); got != 2 {
			t.Fatalf("expected bounded retry of ScheduleOne (2 calls), got %d", got)
		}
		if leftovers := srv.store.ListContainers(store.ContainerFilter{}); len(leftovers) != 0 {
			t.Fatalf("expected container rolled back with no leftovers, got %+v", leftovers)
		}

		// 容量恢复后，原幂等键必须未被墓碑化且可正常重新创建。
		srv.scheduleOneFn = nil
		if _, err := srv.RegisterNode(ctx, &apiv1.RegisterNodeReq{
			NodeID:   "node-large",
			Address:  "127.0.0.1:19992",
			Capacity: domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2000},
		}); err != nil {
			t.Fatalf("RegisterNode node-large failed: %v", err)
		}
		retryResp, err := srv.CreateContainer(ctx, &apiv1.CreateContainerReq{
			IdempotencyKey: "k-conflict-pending",
			Name:           "conflict-pending",
			Spec:           spec,
			FailFast:       true,
		})
		if err != nil {
			t.Fatalf("expected retry with same IdempotencyKey to succeed, got %v", err)
		}
		if retryResp.Replayed || retryResp.Container.NodeID != "node-large" {
			t.Fatalf("unexpected retry response: %+v", retryResp)
		}
	})

	t.Run("exhausted conflicts while pending still roll back with latest version", func(t *testing.T) {
		srv, err := New(Config{
			DataDir:           t.TempDir(),
			Strategy:          domain.StrategyBinPack,
			HeartbeatInterval: time.Second,
			LeaseTTL:          10 * time.Second,
			ReconcileInterval: time.Hour,
		})
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}
		t.Cleanup(srv.Stop)

		var calls atomic.Int32
		srv.scheduleOneFn = func(id string) (domain.ContainerRecord, bool, error) {
			n := calls.Add(1)
			// 每次均推进版本号但维持 Pending && NodeID==""，模拟持续并发冲突直到耗尽 maxCASRetries。
			if _, err := srv.store.UpdateContainerState(id, uint64(n), func(c *domain.ContainerRecord) error {
				c.StatusMessage = "insufficient capacity"
				return nil
			}); err != nil {
				t.Errorf("bump pending version failed at attempt %d: %v", n, err)
			}
			return domain.ContainerRecord{}, false, store.ErrVersionConflict
		}

		_, err = srv.CreateContainer(ctx, &apiv1.CreateContainerReq{
			IdempotencyKey: "k-conflict-exhaust",
			Name:           "conflict-exhaust",
			Spec: domain.ContainerSpec{
				Image:     "app:big",
				Resources: domain.ResourceSpec{CPUMillis: 800, MemoryMB: 256, DiskMB: 100},
			},
			FailFast: true,
		})
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("expected ResourceExhausted after exhausting conflict retries, got %v", err)
		}
		if got := calls.Load(); got != maxCASRetries {
			t.Fatalf("expected exactly maxCASRetries (%d) calls, got %d", maxCASRetries, got)
		}
		if leftovers := srv.store.ListContainers(store.ContainerFilter{}); len(leftovers) != 0 {
			t.Fatalf("expected no lingering container after exhausted retries rollback, got %+v", leftovers)
		}
	})

	t.Run("conflict after concurrent assignment returns latest and dispatches async", func(t *testing.T) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen stub agent failed: %v", err)
		}
		agentGS := apiv1.NewServer()
		recAgent := &dispatchRecorderAgent{dispatched: make(chan *apiv1.DispatchReq, 1)}
		apiv1.RegisterNodeAgentServiceServer(agentGS, recAgent)
		go func() { _ = agentGS.Serve(lis) }()
		t.Cleanup(agentGS.Stop)

		srv, err := New(Config{
			DataDir:           t.TempDir(),
			Strategy:          domain.StrategyBinPack,
			HeartbeatInterval: time.Second,
			LeaseTTL:          10 * time.Second,
			ReconcileInterval: time.Hour,
		})
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}
		t.Cleanup(srv.Stop)

		if _, err := srv.RegisterNode(ctx, &apiv1.RegisterNodeReq{
			NodeID:   "node-ok",
			Address:  lis.Addr().String(),
			Capacity: domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2000},
		}); err != nil {
			t.Fatalf("RegisterNode failed: %v", err)
		}

		// 模拟后台 reconciler 在本次 ScheduleOne 冲突前已完成原子节点绑定。
		var calls atomic.Int32
		srv.scheduleOneFn = func(id string) (domain.ContainerRecord, bool, error) {
			calls.Add(1)
			if _, scheduled, sErr := srv.scheduler.ScheduleOne(id); sErr != nil || !scheduled {
				t.Errorf("simulated concurrent assign got scheduled=%v err=%v", scheduled, sErr)
			}
			return domain.ContainerRecord{}, false, store.ErrVersionConflict
		}

		resp, err := srv.CreateContainer(ctx, &apiv1.CreateContainerReq{
			IdempotencyKey: "k-conflict-assigned",
			Name:           "conflict-assigned",
			Spec: domain.ContainerSpec{
				Image:     "app:ok",
				Resources: domain.ResourceSpec{CPUMillis: 400, MemoryMB: 256, DiskMB: 100},
			},
			FailFast: true,
		})
		if err != nil {
			t.Fatalf("expected success when concurrently assigned, got %v", err)
		}
		if resp.Container.NodeID != "node-ok" || resp.Container.ActualState != domain.ActualScheduled {
			t.Fatalf("unexpected container after concurrent assign conflict: %+v", resp.Container)
		}
		if got := calls.Load(); got != 1 {
			t.Fatalf("expected single ScheduleOne call when already assigned, got %d", got)
		}
		select {
		case req := <-recAgent.dispatched:
			if req.Assignment.ContainerID != resp.Container.ID || req.Assignment.Epoch != resp.Container.PlacementEpoch {
				t.Fatalf("unexpected dispatch req: %+v", req)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for async dispatch after concurrent assignment conflict")
		}
	})

	t.Run("conflict then retry with ErrCompactFailed treats committed assignment as success", func(t *testing.T) {
		srv, err := New(Config{
			DataDir:           t.TempDir(),
			Strategy:          domain.StrategyBinPack,
			HeartbeatInterval: time.Second,
			LeaseTTL:          10 * time.Second,
			ReconcileInterval: time.Hour,
		})
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}
		t.Cleanup(srv.Stop)

		if _, err := srv.RegisterNode(ctx, &apiv1.RegisterNodeReq{
			NodeID:   "node-ok",
			Address:  "127.0.0.1:19999",
			Capacity: domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2000},
		}); err != nil {
			t.Fatalf("RegisterNode failed: %v", err)
		}

		var calls atomic.Int32
		srv.scheduleOneFn = func(id string) (domain.ContainerRecord, bool, error) {
			n := calls.Add(1)
			if n == 1 {
				if _, err := srv.store.UpdateContainerState(id, 1, func(c *domain.ContainerRecord) error {
					c.StatusMessage = "insufficient capacity"
					return nil
				}); err != nil {
					t.Errorf("bump pending version failed: %v", err)
				}
				return domain.ContainerRecord{}, false, store.ErrVersionConflict
			}
			rec, scheduled, sErr := srv.scheduler.ScheduleOne(id)
			if sErr != nil {
				return rec, scheduled, sErr
			}
			return rec, scheduled, store.ErrCompactFailed
		}

		resp, err := srv.CreateContainer(ctx, &apiv1.CreateContainerReq{
			IdempotencyKey: "k-conflict-compact",
			Name:           "conflict-compact",
			Spec: domain.ContainerSpec{
				Image:     "app:compact",
				Resources: domain.ResourceSpec{CPUMillis: 400, MemoryMB: 256, DiskMB: 100},
			},
			FailFast: true,
		})
		if err != nil {
			t.Fatalf("expected committed assignment with ErrCompactFailed to succeed, got %v", err)
		}
		if got := calls.Load(); got != 2 {
			t.Fatalf("expected 2 ScheduleOne calls, got %d", got)
		}
		if resp.Container.NodeID != "node-ok" || resp.Container.ActualState != domain.ActualScheduled {
			t.Fatalf("unexpected container: %+v", resp.Container)
		}
	})
}

func newWhiteBoxServer(t *testing.T, clock *time.Time) *Server {
	t.Helper()
	srv, err := New(Config{
		DataDir:           t.TempDir(),
		Strategy:          domain.StrategySpread,
		HeartbeatInterval: time.Second,
		LeaseTTL:          time.Hour,
		ReconcileInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if clock != nil {
		srv.nowFn = func() time.Time { return *clock }
	}
	t.Cleanup(srv.Stop)
	return srv
}

func int32Ptr(v int32) *int32 { return &v }
func int64Ptr(v int64) *int64 { return &v }

func reportContainerState(t *testing.T, srv *Server, nodeID string, c domain.ContainerRecord, state domain.ActualState, ready bool, msg string) {
	t.Helper()
	ctx := context.Background()
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: nodeID,
		Containers: []apiv1.ContainerStatusReport{{
			ContainerID: c.ID,
			Epoch:       c.PlacementEpoch,
			ActualState: state,
			Ready:       ready,
			Message:     msg,
		}},
	}); err != nil {
		t.Fatalf("Heartbeat(%s, %s, %s) failed: %v", nodeID, c.ID, state, err)
	}
}

func countEventsByReason(srv *Server, resourceID, reason string) int {
	evs := srv.store.ListEvents(store.EventFilter{ResourceID: resourceID, Reason: reason, Limit: 100})
	return len(evs)
}

func antiAffinityOnNode(app string) *domain.AffinitySpec {
	return &domain.AffinitySpec{
		ContainerAntiAffinity: &domain.ContainerAffinityRule{
			RequiredDuringScheduling: []domain.ContainerAffinityTerm{{
				TopologyKey: "node",
				LabelSelector: domain.LabelSelector{
					MatchLabels: map[string]string{"app": app},
				},
			}},
		},
	}
}

// TestReconcilerNoExecuteEvictionTightensAndClears 验证 NoExecute 污点对账的完整宽限生命周期：
// 1. 未容忍 NoExecute 立即驱逐回 Pending（保留有卷容器 PinnedNodeID，下一次调度递增 Epoch）；
// 2. 有限宽限仅首次写入一次 TaintEvictAfter 并记录 TaintEvictScheduled，空转对账不递增版本号；
// 3. 注入更短宽限污点时收紧截止时间；撤销全部污点后清零 TaintEvictAfter；
// 4. 伪时钟越过截止时间后触发 TaintEvicted 驱逐并清零 TaintEvictAfter。
func TestReconcilerNoExecuteEvictionTightensAndClears(t *testing.T) {
	ctx := context.Background()
	fakeNow := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	srv := newWhiteBoxServer(t, &fakeNow)

	for _, id := range []string{"node-1", "node-2"} {
		if _, err := srv.RegisterNode(ctx, &apiv1.RegisterNodeReq{
			NodeID:   id,
			Address:  "127.0.0.1:0",
			Capacity: domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4096},
		}); err != nil {
			t.Fatalf("RegisterNode(%s) failed: %v", id, err)
		}
	}

	// 容器 A：无容忍 + 持久化卷（用于校验驱逐时保留 PinnedNodeID 与下拍调度递增 Epoch）。
	volResp, err := srv.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "ctr-untolerated-vol",
		Spec: domain.ContainerSpec{
			Image:     "busybox:1",
			Command:   []string{"sleep", "60"},
			Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 128},
			Volumes:   []domain.VolumeMount{{Type: domain.VolumeTypeVolume, Name: "data", Target: "/data"}},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer A failed: %v", err)
	}
	ctrA := volResp.Container
	nodeA := ctrA.NodeID
	epochA1 := ctrA.PlacementEpoch
	reportContainerState(t, srv, nodeA, ctrA, domain.ActualRunning, true, "")

	// 给 nodeA 打未容忍 NoExecute 污点，确认立即驱逐但保留 PinnedNodeID 与旧 Epoch（等待下一轮重调度）。
	if _, err := srv.SetNodeTaints(ctx, &apiv1.SetNodeTaintsReq{
		NodeID: nodeA,
		Upsert: []domain.Taint{{Key: "evict", Value: "now", Effect: domain.TaintEffectNoExecute}},
	}); err != nil {
		t.Fatalf("SetNodeTaints immediate failed: %v", err)
	}
	srv.reconcileOnce()

	afterA, err := srv.store.GetContainer(ctrA.ID)
	if err != nil {
		t.Fatalf("GetContainer A failed: %v", err)
	}
	if afterA.ActualState != domain.ActualPending || afterA.NodeID != "" || afterA.PinnedNodeID != nodeA || afterA.TaintEvictAfter != nil {
		t.Fatalf("expected immediate eviction preserving PinnedNodeID=%s, got %+v", nodeA, afterA)
	}
	if afterA.PlacementEpoch != epochA1 {
		t.Fatalf("expected PlacementEpoch preserved during eviction (%d), got %d", epochA1, afterA.PlacementEpoch)
	}
	if countEventsByReason(srv, ctrA.ID, "TaintEvicted") != 1 {
		t.Fatalf("expected 1 TaintEvicted event for A, got %d", countEventsByReason(srv, ctrA.ID, "TaintEvicted"))
	}

	// 移除 nodeA 污点后再次对账，应重调度回原固定节点并递增 Epoch。
	if _, err := srv.SetNodeTaints(ctx, &apiv1.SetNodeTaintsReq{
		NodeID: nodeA,
		Remove: []domain.Taint{{Key: "evict"}},
	}); err != nil {
		t.Fatalf("SetNodeTaints remove evict failed: %v", err)
	}
	srv.reconcileOnce()
	reschedA, _ := srv.store.GetContainer(ctrA.ID)
	if reschedA.NodeID != nodeA || reschedA.PlacementEpoch <= epochA1 {
		t.Fatalf("expected A rescheduled to %s with epoch > %d, got %+v", nodeA, epochA1, reschedA)
	}

	// 容器 B：容忍 t1 30s、容忍 t2 10s。
	tolResp, err := srv.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "ctr-tolerated",
		Spec: domain.ContainerSpec{
			Image:     "busybox:1",
			Command:   []string{"sleep", "60"},
			Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 128},
			Tolerations: []domain.Toleration{
				{Key: "t1", Operator: domain.TolerationOpExists, Effect: domain.TaintEffectNoExecute, TolerationSeconds: int64Ptr(30)},
				{Key: "t2", Operator: domain.TolerationOpExists, Effect: domain.TaintEffectNoExecute, TolerationSeconds: int64Ptr(10)},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer B failed: %v", err)
	}
	ctrB := tolResp.Container
	nodeB := ctrB.NodeID
	reportContainerState(t, srv, nodeB, ctrB, domain.ActualRunning, true, "")

	// 添加 t1 (30s)，连续多拍对账应只写一次 TaintEvictAfter 与一次 TaintEvictScheduled。
	if _, err := srv.SetNodeTaints(ctx, &apiv1.SetNodeTaintsReq{
		NodeID: nodeB,
		Upsert: []domain.Taint{{Key: "t1", Value: "v", Effect: domain.TaintEffectNoExecute}},
	}); err != nil {
		t.Fatalf("SetNodeTaints t1 failed: %v", err)
	}
	srv.reconcileOnce()
	b1, _ := srv.store.GetContainer(ctrB.ID)
	wantDeadline30 := fakeNow.Add(30 * time.Second)
	if b1.TaintEvictAfter == nil || !b1.TaintEvictAfter.Equal(wantDeadline30) {
		t.Fatalf("expected TaintEvictAfter=%s, got %+v", wantDeadline30, b1.TaintEvictAfter)
	}
	verAfterFirst := b1.Version
	fakeNow = fakeNow.Add(2 * time.Second)
	srv.reconcileOnce()
	fakeNow = fakeNow.Add(2 * time.Second)
	srv.reconcileOnce()
	bIdle, _ := srv.store.GetContainer(ctrB.ID)
	if bIdle.Version != verAfterFirst {
		t.Fatalf("expected idle ticks not to bump Version (%d), got %d", verAfterFirst, bIdle.Version)
	}
	if countEventsByReason(srv, ctrB.ID, "TaintEvictScheduled") != 1 {
		t.Fatalf("expected 1 TaintEvictScheduled event, got %d", countEventsByReason(srv, ctrB.ID, "TaintEvictScheduled"))
	}

	// 叠加更短宽限的 t2 (10s)，必须将截止时间收紧至 fakeNow+10s。
	if _, err := srv.SetNodeTaints(ctx, &apiv1.SetNodeTaintsReq{
		NodeID: nodeB,
		Upsert: []domain.Taint{{Key: "t2", Value: "v", Effect: domain.TaintEffectNoExecute}},
	}); err != nil {
		t.Fatalf("SetNodeTaints t2 failed: %v", err)
	}
	srv.reconcileOnce()
	bTight, _ := srv.store.GetContainer(ctrB.ID)
	wantDeadline10 := fakeNow.Add(10 * time.Second)
	if bTight.TaintEvictAfter == nil || !bTight.TaintEvictAfter.Equal(wantDeadline10) {
		t.Fatalf("expected tightened TaintEvictAfter=%s, got %+v", wantDeadline10, bTight.TaintEvictAfter)
	}

	// 撤销全部污点后，必须清零 TaintEvictAfter。
	if _, err := srv.SetNodeTaints(ctx, &apiv1.SetNodeTaintsReq{
		NodeID: nodeB,
		Remove: []domain.Taint{{Key: "t1"}, {Key: "t2"}},
	}); err != nil {
		t.Fatalf("SetNodeTaints clear failed: %v", err)
	}
	srv.reconcileOnce()
	bCleared, _ := srv.store.GetContainer(ctrB.ID)
	if bCleared.TaintEvictAfter != nil {
		t.Fatalf("expected TaintEvictAfter cleared to nil, got %+v", bCleared.TaintEvictAfter)
	}

	// 重新注入 t2 (10s) 并推进伪时钟越过截止点，必须触发 TaintEvicted 且清零截止时间。
	if _, err := srv.SetNodeTaints(ctx, &apiv1.SetNodeTaintsReq{
		NodeID: nodeB,
		Upsert: []domain.Taint{{Key: "t2", Value: "v", Effect: domain.TaintEffectNoExecute}},
	}); err != nil {
		t.Fatalf("SetNodeTaints re-add t2 failed: %v", err)
	}
	srv.reconcileOnce()
	bReSched, _ := srv.store.GetContainer(ctrB.ID)
	if bReSched.TaintEvictAfter == nil {
		t.Fatalf("expected TaintEvictAfter set on re-add")
	}
	fakeNow = bReSched.TaintEvictAfter.Add(time.Second)
	// 先独立验证步骤 2 的驱逐结果：退回 ActualPending、清空 NodeID 与 TaintEvictAfter 并记录 TaintEvicted；
	// 完整 reconcileOnce 的步骤 5 因 TolerationSeconds(10)>0 允许新落点，可能在同一拍将其重调度并递增 Epoch。
	srv.reconcileMu.Lock()
	srv.reconcileNoExecuteTaintsLocked(ctx, fakeNow)
	srv.reconcileMu.Unlock()
	bEvicted, _ := srv.store.GetContainer(ctrB.ID)
	if bEvicted.ActualState != domain.ActualPending || bEvicted.NodeID != "" {
		t.Fatalf("expected container B evicted to Pending from %s after grace expired, got %+v", nodeB, bEvicted)
	}
	if bEvicted.TaintEvictAfter != nil {
		t.Fatalf("expected TaintEvictAfter cleared after eviction, got %+v", bEvicted.TaintEvictAfter)
	}
	if countEventsByReason(srv, ctrB.ID, "TaintEvicted") != 1 {
		t.Fatalf("expected 1 TaintEvicted event for B, got %d", countEventsByReason(srv, ctrB.ID, "TaintEvicted"))
	}
	// 随后执行完整对账，确认重新调度时 PlacementEpoch 单调递增以围栏隔离旧落点。
	srv.reconcileOnce()
	bResched, _ := srv.store.GetContainer(ctrB.ID)
	if bResched.NodeID == "" || bResched.PlacementEpoch <= bReSched.PlacementEpoch {
		t.Fatalf("expected rescheduled B with epoch > %d, got %+v", bReSched.PlacementEpoch, bResched)
	}
}

// TestDeploymentRollingUpdateSurgeZeroUnavailableAndFailedV2Stall 验证：
// 1. 4 节点 + 3 副本 + 反亲和(node) + MaxSurge=1/MaxUnavailable=0 首拍串行分散至 3 个不同节点；
// 2. 升级到故障 V2 时仅激增第 4 节点，V2 失败后保留槽位且绝不淘汰健康 V1（AvailableReplicas 维持 3）；
// 3. 升级到修复版 V3 后严格计入在途 DesiredDeleted 副本于 totalExisting，全程 AvailableReplicas >= 3；
// 4. RollbackDeployment 回滚至 V1 时递增 CurrentRevision、遵守 [2, 50] 历史上限，并复用同 SpecHash 健康副本。
func TestDeploymentRollingUpdateSurgeZeroUnavailableAndFailedV2Stall(t *testing.T) {
	ctx := context.Background()
	fakeNow := time.Date(2027, 1, 2, 12, 10, 0, 0, time.UTC)
	srv := newWhiteBoxServer(t, &fakeNow)

	for i := 1; i <= 4; i++ {
		if _, err := srv.RegisterNode(ctx, &apiv1.RegisterNodeReq{
			NodeID:   fmt.Sprintf("w-%d", i),
			Address:  "127.0.0.1:0",
			Capacity: domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4096},
		}); err != nil {
			t.Fatalf("RegisterNode w-%d failed: %v", i, err)
		}
	}

	makeTmpl := func(img string) domain.ContainerSpec {
		return domain.ContainerSpec{
			Image:     img,
			Resources: domain.ResourceSpec{CPUMillis: 500, MemoryMB: 512, DiskMB: 256},
			Labels:    map[string]string{"app": "web"},
			Affinity:  antiAffinityOnNode("web"),
		}
	}

	createResp, err := srv.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		IdempotencyKey: "dep-web-v1",
		Name:           "web",
		Replicas:       3,
		Strategy: domain.DeploymentStrategy{
			Type: domain.StrategyRollingUpdate,
			RollingUpdate: &domain.RollingUpdateStrategy{
				MaxSurge:       int32Ptr(1),
				MaxUnavailable: int32Ptr(0),
			},
		},
		RevisionHistoryLimit: 3,
		Template:             makeTmpl("web:v1"),
	})
	if err != nil {
		t.Fatalf("CreateDeployment failed: %v", err)
	}
	dep := createResp.Deployment
	v1Hash := dep.SpecHash

	// 验证 CreateDeployment 幂等哈希覆盖全建参（仅修改 Replicas 重试必须报 AlreadyExists）。
	if _, err := srv.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		IdempotencyKey: "dep-web-v1",
		Name:           "web",
		Replicas:       2,
		Strategy:       dep.Strategy,
		Template:       makeTmpl("web:v1"),
	}); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("expected AlreadyExists for mismatched create idempotency args, got %v", err)
	}

	// 单拍对账即完成 3 个副本串行落盘至 3 个不同节点。
	srv.reconcileOnce()
	v1Ctrs := srv.store.ListContainers(store.ContainerFilter{DeploymentID: dep.ID})
	if len(v1Ctrs) != 3 {
		t.Fatalf("expected 3 V1 replicas in 1 cycle, got %d", len(v1Ctrs))
	}
	seenNodes := make(map[string]struct{}, 3)
	for _, c := range v1Ctrs {
		if c.NodeID == "" {
			t.Fatalf("expected replica %s scheduled, got Pending", c.ID)
		}
		if _, dup := seenNodes[c.NodeID]; dup {
			t.Fatalf("anti-affinity violated: duplicate placement on node %s", c.NodeID)
		}
		seenNodes[c.NodeID] = struct{}{}
		reportContainerState(t, srv, c.NodeID, c, domain.ActualRunning, true, "")
	}
	srv.reconcileOnce()
	gotDep, err := srv.GetDeployment(ctx, &apiv1.GetDeploymentReq{ID: "web"})
	if err != nil {
		t.Fatalf("GetDeployment by name failed: %v", err)
	}
	if gotDep.Deployment.Status.AvailableReplicas != 3 || gotDep.Deployment.Status.ReadyReplicas != 3 || gotDep.Deployment.Status.UnavailableReplicas != 0 {
		t.Fatalf("expected AvailableReplicas=3 ReadyReplicas=3 UnavailableReplicas=0, got %+v", gotDep.Deployment.Status)
	}

	// 仅修改 RevisionHistoryLimit（模板未变）不得递增 CurrentRevision。
	noopUpdate, err := srv.UpdateDeployment(ctx, &apiv1.UpdateDeploymentReq{
		ID:                   dep.ID,
		Template:             makeTmpl("web:v1"),
		RevisionHistoryLimit: 4,
		ExpectedVersion:      gotDep.Deployment.Version,
	})
	if err != nil {
		t.Fatalf("strategy/limit-only UpdateDeployment failed: %v", err)
	}
	if noopUpdate.Deployment.CurrentRevision != 1 || len(noopUpdate.Deployment.Revisions) != 1 {
		t.Fatalf("expected no revision bump on identical template, got rev=%d len=%d",
			noopUpdate.Deployment.CurrentRevision, len(noopUpdate.Deployment.Revisions))
	}

	// 升级到故障 V2（未就绪 -> ActualFailed）。
	updV2, err := srv.UpdateDeployment(ctx, &apiv1.UpdateDeploymentReq{
		ID:              dep.ID,
		Template:        makeTmpl("web:v2-broken"),
		ChangeReason:    "deploy broken v2",
		ExpectedVersion: noopUpdate.Deployment.Version,
	})
	if err != nil {
		t.Fatalf("UpdateDeployment v2 failed: %v", err)
	}
	v2Hash := updV2.Deployment.SpecHash
	srv.reconcileOnce()

	all := srv.store.ListContainers(store.ContainerFilter{DeploymentID: dep.ID})
	if len(all) != 4 {
		t.Fatalf("expected totalExisting=4 during surge, got %d", len(all))
	}
	var v2Ctr domain.ContainerRecord
	for _, c := range all {
		if c.DeploymentSpecHash == v2Hash {
			v2Ctr = c
		}
	}
	if v2Ctr.ID == "" || v2Ctr.NodeID == "" {
		t.Fatalf("expected V2 replica scheduled on 4th node, got %+v", v2Ctr)
	}
	if _, exists := seenNodes[v2Ctr.NodeID]; exists {
		t.Fatalf("expected V2 on 4th distinct node, got %s", v2Ctr.NodeID)
	}

	reportContainerState(t, srv, v2Ctr.NodeID, v2Ctr, domain.ActualFailed, false, "crash loop")
	srv.reconcileOnce()
	srv.reconcileOnce()
	all = srv.store.ListContainers(store.ContainerFilter{DeploymentID: dep.ID})
	if len(all) != 4 {
		t.Fatalf("expected failed V2 held in place (totalExisting=4), got %d", len(all))
	}
	foundV2Failed := false
	v1Alive := 0
	for _, c := range all {
		if c.ID == v2Ctr.ID && c.ActualState == domain.ActualFailed && c.DesiredState == domain.DesiredRunning {
			foundV2Failed = true
		}
		if c.DeploymentSpecHash == v1Hash && c.DesiredState == domain.DesiredRunning {
			v1Alive++
		}
	}
	if !foundV2Failed || v1Alive != 3 {
		t.Fatalf("expected failed V2 preserved and all 3 V1 alive, foundV2Failed=%v v1Alive=%d", foundV2Failed, v1Alive)
	}
	depAfterV2, _ := srv.store.GetDeployment(dep.ID)
	// 激增期间 replicas(4) > dep.Replicas(3)，UnavailableReplicas 须按 max(dep.Replicas, replicas)-ready = 1 计算，
	// 避免误按 dep.Replicas-ready 算成 0 而掩盖失败的 V2 副本。
	if depAfterV2.Status.Replicas != 4 || depAfterV2.Status.AvailableReplicas != 3 || depAfterV2.Status.UnavailableReplicas != 1 {
		t.Fatalf("expected Replicas=4 AvailableReplicas=3 UnavailableReplicas=1 on broken V2 surge, got %+v", depAfterV2.Status)
	}

	// 修复为 V3 并逐个滚动，校验在途 DesiredDeleted 计入 totalExisting 且全程 AvailableReplicas >= 3。
	updV3, err := srv.UpdateDeployment(ctx, &apiv1.UpdateDeploymentReq{
		ID:              dep.ID,
		Template:        makeTmpl("web:v3"),
		ChangeReason:    "fix with v3",
		ExpectedVersion: depAfterV2.Version,
	})
	if err != nil {
		t.Fatalf("UpdateDeployment v3 failed: %v", err)
	}
	v3Hash := updV3.Deployment.SpecHash

	// 首拍应先淘汰失败 V2 腾出槽位（不提前新建 V3）。
	srv.reconcileOnce()
	// 模拟 Agent 移除失败 V2 后心跳确认终结删除。
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: v2Ctr.NodeID}); err != nil {
		t.Fatalf("Heartbeat confirm remove failed V2: %v", err)
	}

	for step := 0; step < 3; step++ {
		srv.reconcileOnce()
		all = srv.store.ListContainers(store.ContainerFilter{DeploymentID: dep.ID})
		if len(all) != 4 {
			t.Fatalf("step %d: expected totalExisting=4 after surging V3, got %d", step, len(all))
		}
		var newestV3 domain.ContainerRecord
		for _, c := range all {
			if c.DeploymentSpecHash == v3Hash && c.ActualState != domain.ActualRunning {
				newestV3 = c
			}
		}
		if newestV3.ID == "" {
			t.Fatalf("step %d: expected a new V3 replica created", step)
		}
		reportContainerState(t, srv, newestV3.NodeID, newestV3, domain.ActualRunning, true, "")
		srv.reconcileOnce()

		// 此时恰有 1 个旧 V1 被置 DesiredDeleted 且尚未被心跳移除，totalExisting 必须仍为 4，
		// 再执行一拍对账不得超配新建下一个 V3（Review Focus #4）。
		all = srv.store.ListContainers(store.ContainerFilter{DeploymentID: dep.ID})
		var terminatingOld domain.ContainerRecord
		for _, c := range all {
			if c.DesiredState == domain.DesiredDeleted {
				terminatingOld = c
			}
		}
		if terminatingOld.ID == "" || len(all) != 4 {
			t.Fatalf("step %d: expected 1 terminating V1 with totalExisting=4, got len=%d term=%s", step, len(all), terminatingOld.ID)
		}
		srv.reconcileOnce()
		if got := len(srv.store.ListContainers(store.ContainerFilter{DeploymentID: dep.ID})); got != 4 {
			t.Fatalf("step %d: reconciler surged past maxTotal while old replica terminating: got %d", step, got)
		}
		dSnap, _ := srv.store.GetDeployment(dep.ID)
		if dSnap.Status.AvailableReplicas < 3 {
			t.Fatalf("step %d: AvailableReplicas dropped below 3: %+v", step, dSnap.Status)
		}

		// 确认旧 V1 移除（保留其他仍在同节点运行的其他容器）。
		var keepReports []apiv1.ContainerStatusReport
		for _, c := range srv.store.ListContainers(store.ContainerFilter{NodeID: terminatingOld.NodeID}) {
			if c.ID != terminatingOld.ID && c.DesiredState == domain.DesiredRunning {
				keepReports = append(keepReports, apiv1.ContainerStatusReport{
					ContainerID: c.ID, Epoch: c.PlacementEpoch, ActualState: c.ActualState, Ready: c.Ready,
				})
			}
		}
		if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: terminatingOld.NodeID, Containers: keepReports}); err != nil {
			t.Fatalf("step %d: Heartbeat confirm old V1 removal failed: %v", step, err)
		}
	}

	// 验证 RollbackDeployment 回滚至 revision 1（先验证 RevisionHistoryLimit 仅保留最新 4 条），
	// 并确认当仍存在匹配 v1Hash 的健康容器时直接复用而不重建。
	rbResp, err := srv.RollbackDeployment(ctx, &apiv1.RollbackDeploymentReq{
		ID:       dep.ID,
		Revision: 1,
	})
	if err != nil {
		t.Fatalf("RollbackDeployment to v1 failed: %v", err)
	}
	if rbResp.Deployment.CurrentRevision != 4 || rbResp.Deployment.SpecHash != v1Hash {
		t.Fatalf("unexpected rollback deployment: rev=%d hash=%s (want 4, %s)",
			rbResp.Deployment.CurrentRevision, rbResp.Deployment.SpecHash, v1Hash)
	}
	if len(rbResp.Deployment.Revisions) != 4 || len(rbResp.Deployment.Revisions) < 2 || len(rbResp.Deployment.Revisions) > 50 {
		t.Fatalf("expected bounded Revisions within [2, 50] (4), got %d", len(rbResp.Deployment.Revisions))
	}

	// 人工将 1 个 V3 的 SpecHash 场景对照：缩小 Limit 至 2 后更新，确认历史严格截断到 2 条；
	// 并在回滚到 v1Hash 之前模拟 1 个健康 V1 副本仍存活，验证直接复用而非重建。
	srv.reconcileOnce()
	afterRB := srv.store.ListContainers(store.ContainerFilter{DeploymentID: dep.ID})
	var v1AfterRB domain.ContainerRecord
	for _, c := range afterRB {
		if c.DeploymentSpecHash == v1Hash {
			v1AfterRB = c
			break
		}
	}
	if v1AfterRB.ID == "" {
		t.Fatalf("expected rollback to spawn V1 replica")
	}
	reportContainerState(t, srv, v1AfterRB.NodeID, v1AfterRB, domain.ActualRunning, true, "")
	// 再次更新到 V3 然后立刻回滚到 v1Hash，确认存活的健康 V1 被复用且未重复创建。
	updReuse, err := srv.UpdateDeployment(ctx, &apiv1.UpdateDeploymentReq{
		ID:                   dep.ID,
		Template:             makeTmpl("web:v3"),
		RevisionHistoryLimit: 2,
	})
	if err != nil {
		t.Fatalf("UpdateDeployment reuse check failed: %v", err)
	}
	if len(updReuse.Deployment.Revisions) != 2 {
		t.Fatalf("expected Revisions trimmed to 2, got %d", len(updReuse.Deployment.Revisions))
	}
	if _, err := srv.RollbackDeployment(ctx, &apiv1.RollbackDeploymentReq{ID: dep.ID, Revision: 4}); err != nil {
		t.Fatalf("RollbackDeployment to rev 4 (v1Hash) failed: %v", err)
	}
	srv.reconcileOnce()
	if _, err := srv.store.GetContainer(v1AfterRB.ID); err != nil {
		t.Fatalf("expected healthy V1 replica %s reused across rollback, got err=%v", v1AfterRB.ID, err)
	}
}

// TestDeploymentRecreateWaitsForTerminatingOldReplicas 验证 Recreate 策略严格等待所有旧版本容器
// （包含已标记 DesiredDeleted 且仍处 ActualStopping 的在途副本）从存储彻底摘除后才新建新版本（Review Focus #4）。
func TestDeploymentRecreateWaitsForTerminatingOldReplicas(t *testing.T) {
	ctx := context.Background()
	fakeNow := time.Date(2027, 1, 2, 12, 20, 0, 0, time.UTC)
	srv := newWhiteBoxServer(t, &fakeNow)

	for _, id := range []string{"r-1", "r-2"} {
		if _, err := srv.RegisterNode(ctx, &apiv1.RegisterNodeReq{
			NodeID:   id,
			Address:  "127.0.0.1:0",
			Capacity: domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4096},
		}); err != nil {
			t.Fatalf("RegisterNode(%s) failed: %v", id, err)
		}
	}

	makeTmpl := func(img string) domain.ContainerSpec {
		return domain.ContainerSpec{
			Image:     img,
			Resources: domain.ResourceSpec{CPUMillis: 500, MemoryMB: 256, DiskMB: 256},
		}
	}

	createResp, err := srv.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		Name:     "db",
		Replicas: 2,
		Strategy: domain.DeploymentStrategy{Type: domain.StrategyRecreate},
		Template: makeTmpl("db:v1"),
	})
	if err != nil {
		t.Fatalf("CreateDeployment failed: %v", err)
	}
	dep := createResp.Deployment
	srv.reconcileOnce()
	v1Ctrs := srv.store.ListContainers(store.ContainerFilter{DeploymentID: dep.ID})
	if len(v1Ctrs) != 2 {
		t.Fatalf("expected 2 V1 replicas, got %d", len(v1Ctrs))
	}
	for _, c := range v1Ctrs {
		reportContainerState(t, srv, c.NodeID, c, domain.ActualRunning, true, "")
	}

	updResp, err := srv.UpdateDeployment(ctx, &apiv1.UpdateDeploymentReq{
		ID:       dep.ID,
		Template: makeTmpl("db:v2"),
	})
	if err != nil {
		t.Fatalf("UpdateDeployment v2 failed: %v", err)
	}
	v2Hash := updResp.Deployment.SpecHash

	// 首拍标记旧 V1 为 DesiredDeleted + ActualStopping，不创建 V2；
	// 此时活跃副本为 0 但期望副本数为 2，UnavailableReplicas 必须如实反映停机缺额 2 而非 0。
	srv.reconcileOnce()
	all := srv.store.ListContainers(store.ContainerFilter{DeploymentID: dep.ID})
	if len(all) != 2 {
		t.Fatalf("expected 2 terminating V1 replicas and 0 V2, got %d", len(all))
	}
	for _, c := range all {
		if c.DeploymentSpecHash == v2Hash {
			t.Fatalf("expected 0 V2 replicas while V1 terminating")
		}
		if c.DesiredState != domain.DesiredDeleted || c.ActualState != domain.ActualStopping {
			t.Fatalf("expected V1 DesiredDeleted+ActualStopping, got %+v", c)
		}
	}
	depGap, err := srv.store.GetDeployment(dep.ID)
	if err != nil {
		t.Fatalf("GetDeployment during recreate gap failed: %v", err)
	}
	if depGap.Status.Replicas != 0 || depGap.Status.AvailableReplicas != 0 || depGap.Status.UnavailableReplicas != 2 {
		t.Fatalf("expected Replicas=0 AvailableReplicas=0 UnavailableReplicas=2 during recreate downtime gap, got %+v", depGap.Status)
	}

	// 再执行一拍对账（旧 V1 仍在停止中）仍不得创建任何 V2；仅确认 1 个移除时仍需继续等待。
	srv.reconcileOnce()
	if got := len(srv.store.ListContainers(store.ContainerFilter{DeploymentID: dep.ID})); got != 2 {
		t.Fatalf("expected still waiting for terminating V1, got %d containers", got)
	}
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: v1Ctrs[0].NodeID}); err != nil {
		t.Fatalf("Heartbeat confirm V1[0] removed failed: %v", err)
	}
	srv.reconcileOnce()
	for _, c := range srv.store.ListContainers(store.ContainerFilter{DeploymentID: dep.ID}) {
		if c.DeploymentSpecHash == v2Hash {
			t.Fatalf("expected 0 V2 replicas while second V1 still terminating")
		}
	}

	// 第二个旧 V1 彻底摘除后，下一拍必须立刻创建并调度 2 个 V2 副本。
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: v1Ctrs[1].NodeID}); err != nil {
		t.Fatalf("Heartbeat confirm V1[1] removed failed: %v", err)
	}
	srv.reconcileOnce()
	v2Ctrs := srv.store.ListContainers(store.ContainerFilter{DeploymentID: dep.ID})
	if len(v2Ctrs) != 2 {
		t.Fatalf("expected 2 V2 replicas after all V1 finalized, got %d", len(v2Ctrs))
	}
	for _, c := range v2Ctrs {
		if c.DeploymentSpecHash != v2Hash || c.NodeID == "" {
			t.Fatalf("expected scheduled V2 replica, got %+v", c)
		}
	}
}

// TestUpdateDeploymentLeaderStepDownDuringWakeupNoDuplicate 验证：
// CreateDeployment / UpdateDeployment 在提交存储后若异步唤醒失败或瞬间失主，
// 绝不得返回 FailedPrecondition+LeaderHint 诱导调用方重放造成重复 Revision（Review Focus #5）。
func TestUpdateDeploymentLeaderStepDownDuringWakeupNoDuplicate(t *testing.T) {
	ctx := context.Background()
	srv := newWhiteBoxServer(t, nil)

	wakeCalls := 0
	srv.reconcileWakeFn = func() {
		wakeCalls++
		// 模拟提交后唤醒瞬间失主。
		srv.mu.Lock()
		srv.leaderActive = false
		srv.mu.Unlock()
	}

	createResp, err := srv.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		IdempotencyKey: "k-stepdown",
		Name:           "api",
		Replicas:       1,
		Strategy:       domain.DeploymentStrategy{Type: domain.StrategyRollingUpdate},
		Template: domain.ContainerSpec{
			Image:     "api:v1",
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 128, DiskMB: 64},
		},
	})
	if err != nil {
		t.Fatalf("CreateDeployment should succeed even if post-commit wakeup sees stepdown, got %v", err)
	}
	if createResp.Deployment.CurrentRevision != 1 || len(createResp.Deployment.Revisions) != 1 {
		t.Fatalf("unexpected created deployment revision state: %+v", createResp.Deployment)
	}

	updResp, err := srv.UpdateDeployment(ctx, &apiv1.UpdateDeploymentReq{
		ID: createResp.Deployment.ID,
		Template: domain.ContainerSpec{
			Image:     "api:v2",
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 128, DiskMB: 64},
		},
		ExpectedVersion: createResp.Deployment.Version,
	})
	if err != nil {
		t.Fatalf("UpdateDeployment must not fail after commit on wakeup stepdown, got code=%s err=%v", status.Code(err), err)
	}
	if updResp.Deployment.CurrentRevision != 2 || len(updResp.Deployment.Revisions) != 2 {
		t.Fatalf("expected single revision bump to 2, got rev=%d len=%d",
			updResp.Deployment.CurrentRevision, len(updResp.Deployment.Revisions))
	}
	if wakeCalls != 2 {
		t.Fatalf("expected 2 post-commit wake calls, got %d", wakeCalls)
	}

	stored, err := srv.store.GetDeployment(createResp.Deployment.ID)
	if err != nil {
		t.Fatalf("GetDeployment from store failed: %v", err)
	}
	if stored.CurrentRevision != 2 || len(stored.Revisions) != 2 {
		t.Fatalf("expected no duplicate revisions persisted, got rev=%d len=%d",
			stored.CurrentRevision, len(stored.Revisions))
	}

	// 顺带验证 ExpectedVersion 过期时返回 Aborted 且不递增版本。
	if _, err := srv.UpdateDeployment(ctx, &apiv1.UpdateDeploymentReq{
		ID: createResp.Deployment.ID,
		Template: domain.ContainerSpec{
			Image:     "api:v3",
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 128, DiskMB: 64},
		},
		ExpectedVersion: createResp.Deployment.Version,
	}); status.Code(err) != codes.Aborted {
		t.Fatalf("expected Aborted for stale ExpectedVersion, got %v", err)
	}
}

// TestReconcilerNoExecuteCooldownPreventsSingleTaintPingPong 验证仅挂单一 NoExecute 污点时，
// 容器在宽限到期被驱逐后能在同一轮 reconcileOnce 内直接迁往干净节点 node-2（即便 node-1 资源分更高），
// 并在冷却期内保持稳定不再回弹乒乓。
func TestReconcilerNoExecuteCooldownPreventsSingleTaintPingPong(t *testing.T) {
	ctx := context.Background()
	fakeNow := time.Date(2027, 1, 2, 14, 0, 0, 0, time.UTC)
	srv := newWhiteBoxServer(t, &fakeNow)

	for _, id := range []string{"node-1", "node-2"} {
		if _, err := srv.RegisterNode(ctx, &apiv1.RegisterNodeReq{
			NodeID:   id,
			Address:  "127.0.0.1:0",
			Capacity: domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4096},
		}); err != nil {
			t.Fatalf("RegisterNode(%s) failed: %v", id, err)
		}
	}

	// 先在 node-2 放一个占位容器，使 Spread 策略下 node-1 资源分严格高于 node-2。
	filler, err := srv.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "filler",
		Spec: domain.ContainerSpec{
			Image:        "busybox:1",
			Command:      []string{"sleep", "60"},
			Resources:    domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 512},
			NodeSelector: map[string]string{},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer filler failed: %v", err)
	}
	// 如果 filler 落在 node-1，再创建一个确保 node-2 负载更高；或者直接给 node-2 增加已用资源。
	if filler.Container.NodeID == "node-1" {
		if _, err := srv.store.UpdateNode("node-2", 1, func(n *domain.NodeRecord) error {
			n.Allocated = domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2048}
			return nil
		}); err != nil {
			t.Fatalf("seed node-2 load failed: %v", err)
		}
	}

	resp, err := srv.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "ctr-pingpong",
		Spec: domain.ContainerSpec{
			Image:     "busybox:1",
			Command:   []string{"sleep", "60"},
			Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 128},
			Tolerations: []domain.Toleration{{
				Key:               "maint",
				Operator:          domain.TolerationOpExists,
				Effect:            domain.TaintEffectNoExecute,
				TolerationSeconds: int64Ptr(10),
			}},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer ctr-pingpong failed: %v", err)
	}
	ctr := resp.Container
	if ctr.NodeID != "node-1" {
		t.Fatalf("expected initial placement on higher-score node-1, got %s", ctr.NodeID)
	}
	reportContainerState(t, srv, "node-1", ctr, domain.ActualRunning, true, "")

	// 仅设置单一 NoExecute 污点（无 NoSchedule）。
	if _, err := srv.SetNodeTaints(ctx, &apiv1.SetNodeTaintsReq{
		NodeID: "node-1",
		Upsert: []domain.Taint{{Key: "maint", Value: "true", Effect: domain.TaintEffectNoExecute}},
	}); err != nil {
		t.Fatalf("SetNodeTaints failed: %v", err)
	}
	srv.reconcileOnce()
	scheduled, _ := srv.store.GetContainer(ctr.ID)
	if scheduled.TaintEvictAfter == nil || !scheduled.TaintEvictAfter.Equal(fakeNow.Add(10*time.Second)) {
		t.Fatalf("expected TaintEvictAfter=%s, got %v", fakeNow.Add(10*time.Second), scheduled.TaintEvictAfter)
	}

	// 推进伪时钟越过 10s 宽限期，单轮 reconcileOnce 必须完成驱逐并直接迁往干净 node-2。
	evictTime := fakeNow.Add(11 * time.Second)
	fakeNow = evictTime
	srv.reconcileOnce()

	migrated, _ := srv.store.GetContainer(ctr.ID)
	if migrated.NodeID != "node-2" || migrated.ActualState != domain.ActualScheduled {
		t.Fatalf("expected same-pass migration to clean node-2 without ping-pong, got node=%q state=%s",
			migrated.NodeID, migrated.ActualState)
	}
	if migrated.TaintEvictAfter != nil {
		t.Fatalf("expected TaintEvictAfter cleared after migration, got %v", migrated.TaintEvictAfter)
	}
	if migrated.LastEvictedNodeID != "node-1" || migrated.LastEvictedAt == nil || !migrated.LastEvictedAt.Equal(evictTime) {
		t.Fatalf("expected LastEvicted=(node-1, %s), got (%q, %v)",
			evictTime, migrated.LastEvictedNodeID, migrated.LastEvictedAt)
	}
	if migrated.PlacementEpoch <= ctr.PlacementEpoch {
		t.Fatalf("expected PlacementEpoch bumped (%d -> %d)", ctr.PlacementEpoch, migrated.PlacementEpoch)
	}
	if countEventsByReason(srv, ctr.ID, "TaintEvicted") != 1 {
		t.Fatalf("expected 1 TaintEvicted event, got %d", countEventsByReason(srv, ctr.ID, "TaintEvicted"))
	}

	// 冷却期内再次对账应保持在 node-2，无额外驱逐或 Epoch 抖动。
	fakeNow = fakeNow.Add(5 * time.Second)
	srv.reconcileOnce()
	stable, _ := srv.store.GetContainer(ctr.ID)
	if stable.NodeID != "node-2" || stable.PlacementEpoch != migrated.PlacementEpoch {
		t.Fatalf("expected container stable on node-2 at epoch %d, got node=%q epoch=%d",
			migrated.PlacementEpoch, stable.NodeID, stable.PlacementEpoch)
	}
}

// TestReconcilerClearsTaintEvictAfterOnStoppedContainerAndStopsOnCanceledCtx 验证：
// 1. 不再满足 DesiredRunning && 已绑定 && 可释放条件的容器若遗留 TaintEvictAfter，对账器必须将其清零；
// 2. reconcileNoExecuteTaintsLocked 在 ctx 已取消时立即退出，不执行任何驱逐或截止时间写入。
func TestReconcilerClearsTaintEvictAfterOnStoppedContainerAndStopsOnCanceledCtx(t *testing.T) {
	ctx := context.Background()
	fakeNow := time.Date(2027, 1, 2, 14, 30, 0, 0, time.UTC)
	srv := newWhiteBoxServer(t, &fakeNow)

	if _, err := srv.RegisterNode(ctx, &apiv1.RegisterNodeReq{
		NodeID:   "node-1",
		Address:  "127.0.0.1:0",
		Capacity: domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4096},
	}); err != nil {
		t.Fatalf("RegisterNode failed: %v", err)
	}
	if _, err := srv.SetNodeTaints(ctx, &apiv1.SetNodeTaintsReq{
		NodeID: "node-1",
		Upsert: []domain.Taint{{Key: "maint", Value: "true", Effect: domain.TaintEffectNoExecute}},
	}); err != nil {
		t.Fatalf("SetNodeTaints failed: %v", err)
	}

	resp, err := srv.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "ctr-stop-clear",
		Spec: domain.ContainerSpec{
			Image:     "busybox:1",
			Command:   []string{"sleep", "60"},
			Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 128},
			Tolerations: []domain.Toleration{{
				Key:               "maint",
				Operator:          domain.TolerationOpExists,
				Effect:            domain.TaintEffectNoExecute,
				TolerationSeconds: int64Ptr(10),
			}},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer failed: %v", err)
	}
	ctr := resp.Container
	reportContainerState(t, srv, "node-1", ctr, domain.ActualRunning, true, "")
	srv.reconcileOnce()

	withTimer, _ := srv.store.GetContainer(ctr.ID)
	if withTimer.TaintEvictAfter == nil {
		t.Fatalf("expected TaintEvictAfter set before stop")
	}

	// 置为 DesiredStopped（仍处于 ActualRunning 停机过渡态）保留了 TaintEvictAfter，
	// 随后执行对账必须清理该过期截止时间。
	if _, err := srv.store.UpdateContainerState(ctr.ID, withTimer.Version, func(cur *domain.ContainerRecord) error {
		cur.DesiredState = domain.DesiredStopped
		return nil
	}); err != nil {
		t.Fatalf("mark DesiredStopped failed: %v", err)
	}

	// 先以已取消 ctx 调用，验证立即退出且保留原有状态（不执行清理）。
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	srv.reconcileMu.Lock()
	srv.reconcileNoExecuteTaintsLocked(canceledCtx, fakeNow)
	srv.reconcileMu.Unlock()
	stillDirty, _ := srv.store.GetContainer(ctr.ID)
	if stillDirty.TaintEvictAfter == nil {
		t.Fatal("expected canceled ctx to abort reconcileNoExecuteTaintsLocked before clearing deadline")
	}

	// 正常 ctx 下执行对账，必须清零 TaintEvictAfter。
	srv.reconcileMu.Lock()
	srv.reconcileNoExecuteTaintsLocked(ctx, fakeNow)
	srv.reconcileMu.Unlock()
	cleared, _ := srv.store.GetContainer(ctr.ID)
	if cleared.TaintEvictAfter != nil {
		t.Fatalf("expected TaintEvictAfter cleared for DesiredStopped container, got %v", cleared.TaintEvictAfter)
	}

	// 额外确认：已取消 ctx 也不会给新的 Running 容器写入截止时间或驱逐。
	unCtxCtr, err := srv.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "ctr-canceled-no-evict",
		Spec: domain.ContainerSpec{
			Image:     "busybox:1",
			Command:   []string{"sleep", "60"},
			Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 128},
			Tolerations: []domain.Toleration{{
				Key:               "maint",
				Operator:          domain.TolerationOpExists,
				Effect:            domain.TaintEffectNoExecute,
				TolerationSeconds: int64Ptr(10),
			}},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer ctr-canceled-no-evict failed: %v", err)
	}
	reportContainerState(t, srv, "node-1", unCtxCtr.Container, domain.ActualRunning, true, "")
	srv.reconcileMu.Lock()
	srv.reconcileNoExecuteTaintsLocked(canceledCtx, fakeNow)
	srv.reconcileMu.Unlock()
	untouched, _ := srv.store.GetContainer(unCtxCtr.Container.ID)
	if untouched.TaintEvictAfter != nil || untouched.ActualState != domain.ActualRunning {
		t.Fatalf("expected canceled ctx not to mutate running container, got %+v", untouched)
	}
}

type conflictNodeStore struct {
	store.Backend
	attempts   atomic.Int32
	onConflict func(attempt int32)
}

func (c *conflictNodeStore) UpdateNode(_ string, _ uint64, _ func(*domain.NodeRecord) error) (domain.NodeRecord, error) {
	n := c.attempts.Add(1)
	if c.onConflict != nil {
		c.onConflict(n)
	}
	return domain.NodeRecord{}, store.ErrVersionConflict
}

// TestUpdateNodeCASCanceledContext 验证 updateNodeCAS 在预取消与退避等待期间均立即响应 ctx 取消，
// 不再空耗剩余重试次数，且 mapMutationErr/mapDeploymentErr 能将原始及包装后的上下文错误映射为正确 gRPC 状态码。
func TestUpdateNodeCASCanceledContext(t *testing.T) {
	t.Run("pre-canceled context aborts before UpdateNode", func(t *testing.T) {
		srv := newWhiteBoxServer(t, nil)
		base := srv.store
		if _, err := base.UpsertNode(domain.NodeRecord{
			ID:           "n-cas",
			Connectivity: domain.NodeReady,
		}); err != nil {
			t.Fatalf("UpsertNode failed: %v", err)
		}
		stub := &conflictNodeStore{Backend: base}
		srv.store = stub
		t.Cleanup(func() { srv.store = base })

		canceledCtx, cancel := context.WithCancel(context.Background())
		cancel()

		_, changed, err := srv.updateNodeCAS(canceledCtx, "n-cas", func(n *domain.NodeRecord) error {
			n.Draining = true
			return nil
		})
		if changed || !errors.Is(err, context.Canceled) {
			t.Fatalf("expected (false, context.Canceled), got (%v, %v)", changed, err)
		}
		if got := stub.attempts.Load(); got != 0 {
			t.Fatalf("expected 0 UpdateNode attempts on pre-canceled ctx, got %d", got)
		}
	})

	t.Run("cancel during backoff exits after first conflict", func(t *testing.T) {
		srv := newWhiteBoxServer(t, nil)
		base := srv.store
		if _, err := base.UpsertNode(domain.NodeRecord{
			ID:           "n-cas-backoff",
			Connectivity: domain.NodeReady,
		}); err != nil {
			t.Fatalf("UpsertNode failed: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		stub := &conflictNodeStore{
			Backend: base,
			onConflict: func(attempt int32) {
				if attempt == 1 {
					go func() {
						time.Sleep(time.Millisecond)
						cancel()
					}()
				}
			},
		}
		srv.store = stub
		t.Cleanup(func() { srv.store = base })

		start := time.Now()
		_, changed, err := srv.updateNodeCAS(ctx, "n-cas-backoff", func(n *domain.NodeRecord) error {
			n.Draining = true
			return nil
		})
		elapsed := time.Since(start)
		if changed || !errors.Is(err, context.Canceled) {
			t.Fatalf("expected (false, context.Canceled), got (%v, %v)", changed, err)
		}
		if got := stub.attempts.Load(); got != 1 {
			t.Fatalf("expected immediate stop after 1 conflict attempt, got %d", got)
		}
		if elapsed > 200*time.Millisecond {
			t.Fatalf("expected prompt backoff cancellation, took %v", elapsed)
		}
	})

	t.Run("deadline exceeded during backoff stops promptly", func(t *testing.T) {
		srv := newWhiteBoxServer(t, nil)
		base := srv.store
		if _, err := base.UpsertNode(domain.NodeRecord{
			ID:           "n-cas-deadline",
			Connectivity: domain.NodeReady,
		}); err != nil {
			t.Fatalf("UpsertNode failed: %v", err)
		}
		stub := &conflictNodeStore{Backend: base}
		srv.store = stub
		t.Cleanup(func() { srv.store = base })

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Millisecond)
		defer cancel()

		_, changed, err := srv.updateNodeCAS(ctx, "n-cas-deadline", func(n *domain.NodeRecord) error {
			n.Draining = true
			return nil
		})
		if changed || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected (false, context.DeadlineExceeded), got (%v, %v)", changed, err)
		}
		if got := stub.attempts.Load(); got != 1 {
			t.Fatalf("expected 1 attempt before deadline fired during backoff, got %d", got)
		}
	})

	t.Run("mapMutationErr and mapDeploymentErr preserve context error codes", func(t *testing.T) {
		srv := newWhiteBoxServer(t, nil)
		ctx := context.Background()
		cases := []struct {
			name string
			err  error
			want codes.Code
		}{
			{name: "raw canceled", err: context.Canceled, want: codes.Canceled},
			{name: "wrapped canceled", err: fmt.Errorf("wrap: %w", context.Canceled), want: codes.Canceled},
			{name: "raw deadline", err: context.DeadlineExceeded, want: codes.DeadlineExceeded},
			{name: "wrapped deadline", err: fmt.Errorf("wrap: %w", context.DeadlineExceeded), want: codes.DeadlineExceeded},
		}
		for _, tc := range cases {
			if got := status.Code(srv.mapMutationErr(ctx, tc.err, "op", "target")); got != tc.want {
				t.Fatalf("mapMutationErr(%s): got code %s, want %s", tc.name, got, tc.want)
			}
			if got := status.Code(srv.mapDeploymentErr(ctx, tc.err, "op", "target")); got != tc.want {
				t.Fatalf("mapDeploymentErr(%s): got code %s, want %s", tc.name, got, tc.want)
			}
		}
	})
}

// TestSetOrTightenTaintEvictDeadlineUsesLatestEpoch 验证并发推进容器 PlacementEpoch 后，
// TaintEvictScheduled 事件上报的是 CAS 回调内读取到的最新 Epoch，而非调用前持有的旧快照。
func TestSetOrTightenTaintEvictDeadlineUsesLatestEpoch(t *testing.T) {
	ctx := context.Background()
	fakeNow := time.Date(2027, 1, 2, 15, 0, 0, 0, time.UTC)
	srv := newWhiteBoxServer(t, &fakeNow)

	if _, err := srv.RegisterNode(ctx, &apiv1.RegisterNodeReq{
		NodeID:   "node-1",
		Address:  "127.0.0.1:0",
		Capacity: domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4096},
	}); err != nil {
		t.Fatalf("RegisterNode failed: %v", err)
	}
	resp, err := srv.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "ctr-epoch",
		Spec: domain.ContainerSpec{
			Image:     "busybox:1",
			Command:   []string{"sleep", "60"},
			Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 128},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer failed: %v", err)
	}
	staleCtr := resp.Container
	if _, err := srv.store.UpdateContainerState(staleCtr.ID, staleCtr.Version, func(cur *domain.ContainerRecord) error {
		cur.PlacementEpoch = staleCtr.PlacementEpoch + 1
		return nil
	}); err != nil {
		t.Fatalf("bump PlacementEpoch failed: %v", err)
	}

	srv.reconcileMu.Lock()
	err = srv.setOrTightenTaintEvictDeadlineLocked(staleCtr, staleCtr.NodeID, fakeNow.Add(30*time.Second), "tightened")
	srv.reconcileMu.Unlock()
	if err != nil {
		t.Fatalf("setOrTightenTaintEvictDeadlineLocked failed: %v", err)
	}
	evs := srv.store.ListEvents(store.EventFilter{ResourceID: staleCtr.ID, Reason: "TaintEvictScheduled", Limit: 10})
	if len(evs) != 1 {
		t.Fatalf("expected 1 TaintEvictScheduled event, got %+v", evs)
	}
	wantEpoch := staleCtr.PlacementEpoch + 1
	if evs[0].Epoch != wantEpoch {
		t.Fatalf("expected event Epoch=%d (latest), got %d", wantEpoch, evs[0].Epoch)
	}
}

// TestRegisterNodeStaleDoesNotEmitNodeRecovered 验证当落后的 RegisterNode 被状态机保留为 NodeUnreachable 时，
// 控制面不得误发 NodeRecovered 恢复事件。
func TestRegisterNodeStaleDoesNotEmitNodeRecovered(t *testing.T) {
	ctx := context.Background()
	srv := newWhiteBoxServer(t, nil)
	future := time.Now().UTC().Add(time.Minute)
	if _, err := srv.store.UpsertNode(domain.NodeRecord{
		ID:             "n-stale",
		Address:        "127.0.0.1:0",
		Connectivity:   domain.NodeUnreachable,
		Capacity:       domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 1024},
		LastHeartbeat:  future,
		LeaseExpiresAt: future.Add(time.Hour),
	}); err != nil {
		t.Fatalf("UpsertNode failed: %v", err)
	}

	resp, err := srv.RegisterNode(ctx, &apiv1.RegisterNodeReq{
		NodeID:   "n-stale",
		Address:  "127.0.0.1:0",
		Capacity: domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 1024},
	})
	if err != nil {
		t.Fatalf("RegisterNode failed: %v", err)
	}
	if resp.Node.Connectivity != domain.NodeUnreachable {
		t.Fatalf("expected stale register to keep NodeUnreachable, got %s", resp.Node.Connectivity)
	}
	if got := countEventsByReason(srv, "n-stale", "NodeRecovered"); got != 0 {
		t.Fatalf("expected 0 NodeRecovered events for stale register, got %d", got)
	}
}
