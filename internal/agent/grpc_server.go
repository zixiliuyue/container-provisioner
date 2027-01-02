package agent

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"sort"
	"strings"
	"sync"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/runtime"
	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// 编译期断言确保 grpcServer 完整实现 NodeAgentServiceServer 契约。
var _ apiv1.NodeAgentServiceServer = (*grpcServer)(nil)

type grpcServer struct {
	agent *Agent
}

// newGRPCServer 构建 Agent 入站 NodeAgentService 的 gRPC 服务端。
// 当启用 ServerTLS 时强制挂载 TLS 凭据与 AuthInterceptor，限定仅持有 master OU 的证书可访问
// /provisioner.v1.NodeAgentService/ 及兜底 "/" 前缀，并把 TLS/鉴权选项置后以防被外部 ServerOpts 覆盖降级。
func (a *Agent) newGRPCServer() (*grpc.Server, error) {
	opts := append([]grpc.ServerOption(nil), a.cfg.ServerOpts...)
	if a.cfg.ServerTLS != nil && a.cfg.ServerTLS.Enabled() {
		tlsOpt, err := tlsx.NewGRPCServerOption(*a.cfg.ServerTLS)
		if err != nil {
			return nil, fmt.Errorf("agent build server tls option: %w", err)
		}
		unaryAuth, streamAuth := tlsx.NewAuthInterceptors([]tlsx.MethodAuthRule{
			{
				Prefix:     "/provisioner.v1.NodeAgentService/",
				AllowedOUs: []string{tlsx.RoleMaster},
			},
			{
				// 默认拒绝所有未登记服务前缀的非 master 证书，保持 fail-closed 安全边界。
				Prefix:     "/",
				AllowedOUs: []string{tlsx.RoleMaster},
			},
		})
		opts = append(opts,
			tlsOpt,
			grpc.ChainUnaryInterceptor(unaryAuth),
			grpc.ChainStreamInterceptor(streamAuth),
		)
	}
	return apiv1.NewServer(opts...), nil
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
		// 停机前先失效并取消该容器探针与在途异步镜像拉取，避免宽限期停机过程中误触发 liveness 重启或拉取完成后复活。
		a.mu.Lock()
		var unpin func()
		if a.managed[req.ContainerID] == entry {
			unpin = a.cancelPullLocked(entry)
			a.cancelProbeLocked(entry, true)
			entry.Ready = false
		}
		a.mu.Unlock()
		if unpin != nil {
			unpin()
		}
		if err := a.drv.Stop(ctx, req.ContainerID, grace); err != nil {
			// cancelPullLocked 已复位 pulling，Stop 失败时推迟 NextRestartAt 以防紧接着的心跳立即重拉。
			a.deferRestartAfterStopFailure(entry)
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
			entry.Ready = false
			entry.ProbeMessage = ""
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

// GetStats 按需实时采集单容器或当前节点全部运行中容器的 Stats 指标，不获取 reconcileMu 以避免被慢控制操作阻塞。
func (s *grpcServer) GetStats(ctx context.Context, req *apiv1.GetStatsReq) (*apiv1.GetStatsResp, error) {
	a := s.agent
	if req != nil && req.ContainerID != "" {
		st, err := a.drv.Stats(ctx, req.ContainerID)
		if err != nil {
			if errors.Is(err, runtime.ErrContainerNotFound) {
				return nil, status.Errorf(codes.NotFound, "container %s not found", req.ContainerID)
			}
			if ctx.Err() != nil {
				return nil, status.FromContextError(ctx.Err()).Err()
			}
			return nil, status.Errorf(codes.Internal, "stats container %s: %v", req.ContainerID, err)
		}
		if st.ContainerID == "" {
			st.ContainerID = req.ContainerID
		}
		if st.NodeID == "" {
			st.NodeID = a.cfg.NodeID
		}
		if st.Epoch == 0 {
			a.mu.Lock()
			if entry, ok := a.managed[req.ContainerID]; ok {
				st.Epoch = entry.Epoch
			}
			a.mu.Unlock()
		}
		return &apiv1.GetStatsResp{Stats: []domain.ContainerStats{st}}, nil
	}

	a.mu.Lock()
	targets := make([]runningTarget, 0, len(a.managed))
	for _, entry := range a.managed {
		if entry.State == domain.ActualRunning && !entry.PermanentFail {
			targets = append(targets, runningTarget{id: entry.ID, epoch: entry.Epoch})
		}
	}
	a.mu.Unlock()
	sort.Slice(targets, func(i, j int) bool {
		return targets[i].id < targets[j].id
	})

	out := make([]domain.ContainerStats, 0, len(targets))
	for _, t := range targets {
		if ctx.Err() != nil {
			return nil, status.FromContextError(ctx.Err()).Err()
		}
		st, err := a.drv.Stats(ctx, t.id)
		if err != nil {
			if ctx.Err() != nil {
				return nil, status.FromContextError(ctx.Err()).Err()
			}
			// 单个容器在快照与采集之间刚退出时跳过，保证全量查询可用。
			if !errors.Is(err, runtime.ErrContainerNotFound) {
				log.Printf("agent[%s]: get stats for %s failed: %v", a.cfg.NodeID, t.id, err)
			}
			continue
		}
		if st.ContainerID == "" {
			st.ContainerID = t.id
		}
		if st.NodeID == "" {
			st.NodeID = a.cfg.NodeID
		}
		if st.Epoch == 0 {
			st.Epoch = t.epoch
		}
		out = append(out, st)
	}
	return &apiv1.GetStatsResp{Stats: out}, nil
}

// execStreamWriter 将子进程 stdout/stderr 分块封装为 ExecFrame 并经由共享发送函数串行写入 gRPC 流。
type execStreamWriter struct {
	stream string
	send   func(*apiv1.ExecFrame) error
	cancel context.CancelFunc
}

func (w *execStreamWriter) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	// 复制切片防止底层驱动复用缓冲区造成跨帧数据竞争或内容覆盖。
	data := append([]byte(nil), p...)
	if err := w.send(&apiv1.ExecFrame{
		Stream: w.stream,
		Data:   data,
	}); err != nil {
		w.cancel()
		return 0, err
	}
	return len(p), nil
}

// Exec 实现 NodeAgentService 双向流式容器命令执行。
// 握手首帧必须包含非空 Init(ContainerID, Command)；全程通过 sendMu 串行化流发送，
// 并在 EOF/CloseStdin/错误/结束时关闭 stdinW 以满足 RuntimeDriver.ExecOptions.Stdin 所有权契约。
func (s *grpcServer) Exec(stream apiv1.NodeAgentService_ExecServer) error {
	first, err := stream.Recv()
	if err != nil {
		if ctxErr := stream.Context().Err(); ctxErr != nil {
			return status.FromContextError(ctxErr).Err()
		}
		return status.Errorf(codes.InvalidArgument, "read exec init frame: %v", err)
	}
	if first == nil || first.Init == nil ||
		strings.TrimSpace(first.Init.ContainerID) == "" ||
		len(first.Init.Command) == 0 ||
		strings.TrimSpace(first.Init.Command[0]) == "" {
		return status.Error(codes.InvalidArgument, "first exec frame must contain non-empty init container_id and command")
	}

	init := first.Init
	ctx, cancel := context.WithCancel(stream.Context())
	defer cancel()

	// 在启动管道和接收协程前先快速检查容器状态，减少非法请求下的冗余 goroutine 创建。
	st, err := s.agent.drv.Inspect(ctx, init.ContainerID)
	if err != nil {
		if errors.Is(err, runtime.ErrContainerNotFound) {
			return status.Errorf(codes.NotFound, "container %s not found", init.ContainerID)
		}
		if ctx.Err() != nil {
			return status.FromContextError(ctx.Err()).Err()
		}
		return status.Errorf(codes.Internal, "inspect container %s: %v", init.ContainerID, err)
	}
	if st.State != runtime.StateRunning {
		return status.Errorf(codes.FailedPrecondition, "container %s is not running (state=%s)", init.ContainerID, st.State)
	}

	var sendMu sync.Mutex
	sendFrame := func(frame *apiv1.ExecFrame) error {
		sendMu.Lock()
		defer sendMu.Unlock()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return stream.Send(frame)
	}

	stdinR, stdinW := io.Pipe()
	var closeStdinOnce sync.Once
	closeStdin := func() {
		closeStdinOnce.Do(func() {
			_ = stdinW.Close()
		})
	}
	// 按 LIFO 顺序退出：先关写端 stdinW 让驱动读协程收到正常 io.EOF，再关读端 stdinR 释放资源并解除潜在阻塞写入。
	defer func() {
		_ = stdinR.Close()
	}()
	defer closeStdin()
	// 任意 ctx 取消（含 sendFrame 失败引发的内部 cancel）均立即关闭 stdinW，
	// 避免客户端未关闭发送端时 stream.Recv() 协程阻塞导致驱动 stdin 无法及时收到 io.EOF。
	stopAfter := context.AfterFunc(ctx, closeStdin)
	defer stopAfter()

	if first.CloseStdin {
		closeStdin()
	}

	// resizeCh 不由服务端关闭，避免与仍在接收的客户端协程并发 send-on-closed-channel；
	// 驱动在自身 Exec 结束时自动退出 resize 监听协程。
	resizeCh := make(chan runtime.TerminalSize, 8)
	pushResize := func(sz runtime.TerminalSize) {
		if sz.Rows == 0 && sz.Cols == 0 {
			return
		}
		select {
		case resizeCh <- sz:
		default:
			// 快速拖拽窗口导致缓冲满时丢弃最旧尺寸，保证不阻塞 stdin 且保留最新窗口尺寸。
			select {
			case <-resizeCh:
			default:
			}
			select {
			case resizeCh <- sz:
			default:
			}
		}
	}

	if !first.CloseStdin {
		go func() {
			defer closeStdin()
			for {
				frame, recvErr := stream.Recv()
				if recvErr != nil {
					return
				}
				if frame.Resize != nil {
					pushResize(runtime.TerminalSize{Rows: frame.Resize.Rows, Cols: frame.Resize.Cols})
				}
				if len(frame.Data) > 0 {
					if _, werr := stdinW.Write(frame.Data); werr != nil {
						return
					}
				}
				if frame.CloseStdin {
					return
				}
			}
		}()
	}

	stdoutW := &execStreamWriter{stream: "stdout", send: sendFrame, cancel: cancel}
	stderrW := &execStreamWriter{stream: "stderr", send: sendFrame, cancel: cancel}
	opts := runtime.ExecOptions{
		Command:  append([]string(nil), init.Command...),
		Env:      cloneStringMap(init.Env),
		WorkDir:  init.WorkDir,
		TTY:      init.TTY,
		Rows:     init.Rows,
		Cols:     init.Cols,
		Stdin:    stdinR,
		Stdout:   stdoutW,
		Stderr:   stderrW,
		ResizeCh: resizeCh,
	}

	exitCode, execErr := s.agent.drv.Exec(ctx, init.ContainerID, opts)
	if errors.Is(execErr, runtime.ErrContainerNotFound) {
		return status.Errorf(codes.NotFound, "container %s not found", init.ContainerID)
	}
	if errors.Is(execErr, runtime.ErrContainerNotRunning) {
		return status.Errorf(codes.FailedPrecondition, "container %s is not running", init.ContainerID)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return status.FromContextError(ctxErr).Err()
	}

	var errMsg string
	if execErr != nil {
		errMsg = execErr.Error()
	}
	if sendErr := sendFrame(&apiv1.ExecFrame{
		Exited:   true,
		ExitCode: int32(exitCode),
		Error:    errMsg,
	}); sendErr != nil {
		return sendErr
	}
	return nil
}
