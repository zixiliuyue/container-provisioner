package agent

import (
	"context"
	"errors"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/runtime"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// 编译期断言确保 grpcServer 完整实现 NodeAgentServiceServer 契约。
var _ apiv1.NodeAgentServiceServer = (*grpcServer)(nil)

type grpcServer struct {
	agent *Agent
}

// DispatchContainer 接收控制面主动推送的容器分配，按 Epoch 幂等接管并立即尝试拉起。
func (s *grpcServer) DispatchContainer(ctx context.Context, req *apiv1.DispatchReq) (*apiv1.AckResp, error) {
	if req == nil || req.Assignment.ContainerID == "" {
		return nil, status.Error(codes.InvalidArgument, "assignment container_id must not be empty")
	}

	a := s.agent
	a.reconcileMu.Lock()
	defer a.reconcileMu.Unlock()

	if a.isStopping() {
		return nil, status.Error(codes.Unavailable, "agent is shutting down")
	}

	assign := req.Assignment
	a.mu.Lock()
	entry, exists := a.managed[assign.ContainerID]
	var entryEpoch uint64
	if exists {
		entryEpoch = entry.Epoch
	}
	a.mu.Unlock()

	if exists {
		if assign.Epoch < entryEpoch {
			return &apiv1.AckResp{Accepted: false, Message: "stale epoch ignored"}, nil
		}
		if assign.Epoch == entryEpoch {
			// 同 Epoch 重复推送保持幂等，不重置退避计数或重启正在运行的容器。
			return &apiv1.AckResp{Accepted: true, Message: "already managed"}, nil
		}
	}

	msg, started := a.startNewAssignmentLocked(ctx, assign, entry)
	if !started {
		return nil, status.Errorf(codes.Internal, "replace container %s: %s", assign.ContainerID, msg)
	}
	return &apiv1.AckResp{Accepted: true, Message: msg}, nil
}

// StopContainer 接收控制面主动停机或删除指令，严格校验 Epoch 避免误杀已重新调度的更高 Epoch 实例。
func (s *grpcServer) StopContainer(ctx context.Context, req *apiv1.StopReq) (*apiv1.AckResp, error) {
	if req == nil || req.ContainerID == "" {
		return nil, status.Error(codes.InvalidArgument, "container_id must not be empty")
	}

	grace := time.Duration(req.GracePeriodSec) * time.Second
	if grace <= 0 {
		grace = defaultGracePeriod
	}

	a := s.agent
	a.reconcileMu.Lock()
	defer a.reconcileMu.Unlock()

	a.mu.Lock()
	entry, exists := a.managed[req.ContainerID]
	var entryEpoch uint64
	if exists {
		entryEpoch = entry.Epoch
	}
	a.mu.Unlock()

	if exists {
		if req.Epoch > 0 && entryEpoch != req.Epoch {
			return &apiv1.AckResp{Accepted: false, Message: "epoch mismatch ignored"}, nil
		}
		if err := a.drv.Stop(ctx, req.ContainerID, grace); err != nil {
			return nil, status.Errorf(codes.Internal, "stop container %s: %v", req.ContainerID, err)
		}
		if req.Remove {
			if err := a.drv.Remove(ctx, req.ContainerID); err != nil {
				// Stop 已成功而 Remove 失败时，先收敛为 ActualStopped 终态并保留托管记录，
				// 既防止 RestartAlways/OnFailure 或退避循环误重启待删容器，也避免心跳漏报导致控制面提前终结删除。
				a.markStoppedOnRemoveFailure(entry, "remove failed: "+err.Error())
				return nil, status.Errorf(codes.Internal, "remove container %s: %v", req.ContainerID, err)
			}
			fenceEpoch := req.Epoch
			if fenceEpoch == 0 {
				fenceEpoch = entryEpoch
			}
			a.mu.Lock()
			if a.managed[req.ContainerID] == entry {
				delete(a.managed, req.ContainerID)
			}
			a.removedAfterStart[req.ContainerID] = stopFence{epoch: fenceEpoch, seq: a.nextSeqLocked()}
			a.mu.Unlock()
			a.signalWake()
			return &apiv1.AckResp{Accepted: true, Message: "stopped and removed"}, nil
		}

		// 非删除停机保留 RuntimeDriver 记录与 managed 终态，供心跳向控制面上报 ActualStopped。
		a.mu.Lock()
		if a.managed[req.ContainerID] == entry {
			entry.State = domain.ActualStopped
			entry.Pid = 0
			entry.AssignedPorts = nil
			entry.NextRestartAt = time.Time{}
			entry.LastMessage = "stopped"
			entry.mutationSeq = a.nextSeqLocked()
		}
		a.mu.Unlock()
		a.signalWake()
		return &apiv1.AckResp{Accepted: true, Message: "stopped"}, nil
	}

	// 容器不在 managed 时仍检查底层驱动，幂等清理可能残留的孤儿实例并保护更高 Epoch。
	st, err := a.drv.Inspect(ctx, req.ContainerID)
	if err != nil {
		if errors.Is(err, runtime.ErrContainerNotFound) {
			if req.Remove {
				a.mu.Lock()
				a.removedAfterStart[req.ContainerID] = stopFence{epoch: req.Epoch, seq: a.nextSeqLocked()}
				a.mu.Unlock()
			}
			return &apiv1.AckResp{Accepted: true, Message: "not found"}, nil
		}
		return nil, status.Errorf(codes.Internal, "inspect container %s: %v", req.ContainerID, err)
	}
	if req.Epoch > 0 && st.Epoch != 0 && st.Epoch != req.Epoch {
		return &apiv1.AckResp{Accepted: false, Message: "epoch mismatch ignored"}, nil
	}
	if err := a.drv.Stop(ctx, req.ContainerID, grace); err != nil {
		return nil, status.Errorf(codes.Internal, "stop unmanaged container %s: %v", req.ContainerID, err)
	}
	if req.Remove {
		if err := a.drv.Remove(ctx, req.ContainerID); err != nil {
			return nil, status.Errorf(codes.Internal, "remove unmanaged container %s: %v", req.ContainerID, err)
		}
		a.mu.Lock()
		a.removedAfterStart[req.ContainerID] = stopFence{epoch: req.Epoch, seq: a.nextSeqLocked()}
		a.mu.Unlock()
	}
	return &apiv1.AckResp{Accepted: true, Message: "stopped unmanaged"}, nil
}

// StreamLogs 将 RuntimeDriver 的日志通道转发为 gRPC 服务端流，不加 reconcileMu 以免阻塞心跳与停机控制。
// 注意：受当前 RuntimeDriver.StreamLogs(ctx, id, follow) 接口未拆分历史与实时边界限制，
// Follow=true 时 Tail 参数暂按全量追尾处理（保持 Task 5 已定型的 RuntimeDriver 签名不变）。
func (s *grpcServer) StreamLogs(req *apiv1.StreamLogsReq, stream apiv1.NodeAgentService_StreamLogsServer) error {
	if req == nil || req.ContainerID == "" {
		return status.Error(codes.InvalidArgument, "container_id must not be empty")
	}

	ctx := stream.Context()
	ch, err := s.agent.drv.StreamLogs(ctx, req.ContainerID, req.Follow)
	if err != nil {
		if errors.Is(err, runtime.ErrContainerNotFound) {
			return status.Errorf(codes.NotFound, "container %s not found", req.ContainerID)
		}
		return status.Errorf(codes.Internal, "stream logs %s: %v", req.ContainerID, err)
	}

	if req.Tail > 0 && !req.Follow {
		// 对非 follow 模式的 Tail 施加硬上限并按需扩容，防止超大 req.Tail（如 1<<30）一次性预分配巨型切片触发 OOM。
		const (
			maxTailLines = 10000
			initRingCap  = 64
		)
		tailLimit := req.Tail
		if tailLimit > maxTailLines {
			tailLimit = maxTailLines
		}
		initCap := tailLimit
		if initCap > initRingCap {
			initCap = initRingCap
		}
		ring := make([]runtime.LogLine, 0, initCap)
		var start int
		for {
			select {
			case <-ctx.Done():
				return status.FromContextError(ctx.Err()).Err()
			case line, ok := <-ch:
				if !ok {
					for i := 0; i < len(ring); i++ {
						entry := ring[(start+i)%len(ring)]
						if err := stream.Send(&apiv1.LogEntry{
							Timestamp: entry.Timestamp,
							Stream:    entry.Stream,
							Line:      entry.Line,
						}); err != nil {
							return err
						}
					}
					return nil
				}
				if len(ring) < tailLimit {
					ring = append(ring, line)
				} else {
					ring[start] = line
					start = (start + 1) % tailLimit
				}
			}
		}
	}

	for {
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case line, ok := <-ch:
			if !ok {
				return nil
			}
			if err := stream.Send(&apiv1.LogEntry{
				Timestamp: line.Timestamp,
				Stream:    line.Stream,
				Line:      line.Line,
			}); err != nil {
				return err
			}
		}
	}
}
