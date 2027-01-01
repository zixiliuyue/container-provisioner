package controlplane

import (
	"context"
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
