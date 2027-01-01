package controlplane

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/scheduler"
	"github.com/zixiliuyue/container-provisioner/internal/store"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const (
	defaultHeartbeatInterval = time.Second
	defaultLeaseTTL          = 5 * time.Second
	defaultReconcileInterval = 500 * time.Millisecond
	defaultCompactThreshold  = 128
	defaultMaxRestarts       = 3
	defaultAgentPushTimeout  = 2 * time.Second
	defaultStopGracePeriod   = 2 * time.Second
	maxCASRetries            = 8
)

var (
	// errNoOp 用于在 CAS 回调内短路幂等检查，避免无实际状态变化时产生冗余 WAL 刷盘与版本号递增。
	errNoOp = errors.New("no-op update")
	// errFenced 表示 CAS 重读最新记录后发现上报节点或 Epoch 已被围栏隔离，必须下发 FenceStop 且不得修改状态。
	errFenced = errors.New("report fenced by newer placement")
	// errDeleted 表示 CAS 重读最新记录后发现容器已处于 DesiredDeleted，需转为下发 deleted 围栏指令。
	errDeleted = errors.New("container is marked deleted")
	// errNodeOffline 表示节点已优雅下线，拒绝在途延迟心跳将其复活为 NodeReady。
	errNodeOffline = errors.New("node is offline")
	// errPrecondition 用于将领域前置条件违例统一映射为 gRPC FailedPrecondition。
	errPrecondition = errors.New("precondition failed")

	_ apiv1.ControlPlaneServiceServer = (*Server)(nil)
	_ apiv1.AgentControlServiceServer = (*Server)(nil)
)

// Config 定义控制面服务的监听地址、持久化目录、调度策略与租约/对账周期参数。
type Config struct {
	ListenAddr        string
	DataDir           string
	Strategy          domain.ScheduleStrategy
	HeartbeatInterval time.Duration
	LeaseTTL          time.Duration
	ReconcileInterval time.Duration
	CompactThreshold  int
	// AgentDialOpts 为可选的 NodeAgentService 拨号选项（便于测试注入 bufconn/TLS）；
	// 为空时默认使用 insecure 传输凭据。
	AgentDialOpts []grpc.DialOption
}

// Server 实现 ControlPlaneService 与 AgentControlService 两个 gRPC 服务，
// 并持有底层强一致 Store、调度器及后台对账故障转移循环。
type Server struct {
	cfg       Config
	store     *store.Store
	scheduler *scheduler.Scheduler

	mu                sync.Mutex
	grpcServer        *grpc.Server
	reconcileMu       sync.Mutex // 串行化单次对账扫描，避免慢盘或短间隔下多个 tick 重叠执行
	registerMu        sync.Mutex // 串行化 RegisterNode 的查改/首次 UpsertNode，防止并发首次注册互相覆盖账本或 Draining
	baseCtx           context.Context
	baseCancel        context.CancelFunc
	reconcilerStarted bool
	reconcileCancel   context.CancelFunc
	reconcileDone     chan struct{}
	bgWG              sync.WaitGroup // 等待对账循环与所有异步 best-effort 推送结束后再关闭 Store
	stopped           bool
}

// New 初始化控制面配置默认值、打开持久化 Store 并构造调度器。
// 后台对账循环与 gRPC 监听需通过 Start / ServeListener / StartReconciler 显式启动，
// 以便单测在 bufconn 模式下灵活控制生命周期并避免 goroutine 泄漏。
func New(cfg Config) (*Server, error) {
	cfg = normalizeConfig(cfg)
	st, err := store.Open(store.StoreConfig{
		DataDir:          cfg.DataDir,
		CompactThreshold: cfg.CompactThreshold,
	})
	if err != nil {
		return nil, err
	}
	baseCtx, baseCancel := context.WithCancel(context.Background())
	return &Server{
		cfg:        cfg,
		store:      st,
		scheduler:  scheduler.New(st, cfg.Strategy),
		baseCtx:    baseCtx,
		baseCancel: baseCancel,
	}, nil
}

func normalizeConfig(cfg Config) Config {
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = defaultHeartbeatInterval
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = defaultLeaseTTL
	}
	if cfg.ReconcileInterval <= 0 {
		cfg.ReconcileInterval = defaultReconcileInterval
	}
	if cfg.CompactThreshold <= 0 {
		cfg.CompactThreshold = defaultCompactThreshold
	}
	if len(cfg.AgentDialOpts) > 0 {
		// 深拷贝切片，防止外部调用方后续修改引发并发数据竞态。
		cfg.AgentDialOpts = append([]grpc.DialOption(nil), cfg.AgentDialOpts...)
	}
	return cfg
}

// RegisterOnGRPC 将控制面全部对外与对 Agent 的 gRPC 服务注册到指定 Server 上。
func (s *Server) RegisterOnGRPC(gs *grpc.Server) {
	apiv1.RegisterControlPlaneServiceServer(gs, s)
	apiv1.RegisterAgentControlServiceServer(gs, s)
}

// Start 在 cfg.ListenAddr 上创建 TCP 监听器并阻塞运行 gRPC 服务与对账循环，直至 ctx 取消或调用 Stop。
func (s *Server) Start(ctx context.Context) error {
	if s.cfg.ListenAddr == "" {
		return errors.New("controlplane listen address must not be empty")
	}
	lis, err := net.Listen("tcp", s.cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", s.cfg.ListenAddr, err)
	}
	return s.ServeListener(ctx, lis)
}

// ServeListener 在给定监听器上阻塞运行 gRPC 服务并启动后台对账循环。
// 支持传入真实 TCP listener 或 bufconn listener；当 ctx 取消或调用 Stop() 时收敛退出并返回 nil。
func (s *Server) ServeListener(ctx context.Context, lis net.Listener) error {
	if ctx == nil {
		ctx = context.Background()
	}
	gs := apiv1.NewServer()
	// 先完成全部服务注册再写入 s.grpcServer，防止并发 Stop() 调用 gs.Stop() 与 RegisterService 竞态。
	s.RegisterOnGRPC(gs)

	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return errors.New("controlplane server is stopped")
	}
	s.grpcServer = gs
	s.mu.Unlock()

	s.StartReconciler(ctx)

	serveDone := make(chan struct{})
	watcherDone := make(chan struct{})
	go func() {
		defer close(watcherDone)
		select {
		case <-ctx.Done():
			gs.Stop()
			s.stopReconciler()
		case <-serveDone:
		}
	}()

	err := gs.Serve(lis)
	close(serveDone)
	<-watcherDone
	s.stopReconciler()

	s.mu.Lock()
	if s.grpcServer == gs {
		s.grpcServer = nil
	}
	s.mu.Unlock()

	if errors.Is(err, grpc.ErrServerStopped) || ctx.Err() != nil {
		return nil
	}
	return err
}

// Stop 幂等停止控制面：先取消后台任务上下文并停止 gRPC 服务，等待全部后台 goroutine 退出后再关闭 Store，
// 确保关闭期间不会再有对账或异步推送访问已关闭的 WAL。
func (s *Server) Stop() {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return
	}
	s.stopped = true
	baseCancel := s.baseCancel
	reconcileCancel := s.reconcileCancel
	gs := s.grpcServer
	s.mu.Unlock()

	baseCancel()
	if reconcileCancel != nil {
		reconcileCancel()
	}
	if gs != nil {
		gs.Stop()
	}
	s.bgWG.Wait()
	if err := s.store.Close(); err != nil {
		log.Printf("controlplane: close store failed: %v", err)
	}
}

// CreateContainer 规范化并校验容器规格，按幂等键防重入库后立即触发单容器调度；
// 若命中相同幂等键与规格哈希则直接重放已有记录，若命中已删除墓碑则拒绝复活。
func (s *Server) CreateContainer(_ context.Context, req *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request must not be nil")
	}

	spec := req.Spec
	// 仅在调用方未指定 RestartPolicy 时补全默认值 OnFailure 与 MaxRestarts=3；
	// 若显式传入 RestartOnFailure 且 MaxRestarts=0，保留其“非零退出不重试”的语义。
	if spec.RestartPolicy == "" {
		spec.RestartPolicy = domain.RestartOnFailure
		if spec.MaxRestarts == 0 {
			spec.MaxRestarts = defaultMaxRestarts
		}
	}
	spec = spec.Normalized()
	if err := domain.ValidateContainerSpec(spec); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	specHash, err := computeSpecHash(spec)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "hash container spec: %v", err)
	}

	id, err := generateContainerID()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "generate container id: %v", err)
	}

	created, replayed, err := s.store.CreateContainer(domain.ContainerRecord{
		ID:           id,
		Name:         req.Name,
		Spec:         spec,
		DesiredState: domain.DesiredRunning,
		ActualState:  domain.ActualPending,
	}, req.IdempotencyKey, specHash)
	if err != nil {
		if errors.Is(err, store.ErrCompactFailed) {
			// CreateContainer 已将记录写入 WAL 并提交内存，仅自动快照压缩失败，严禁失败返回以免客户端重试。
			log.Printf("controlplane: auto compact failed after create container %s: %v", created.ID, err)
		} else if errors.Is(err, store.ErrIdempotencyConflict) {
			return nil, status.Error(codes.AlreadyExists, err.Error())
		} else if errors.Is(err, store.ErrIdempotencyDeleted) {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		} else {
			return nil, status.Errorf(codes.Internal, "create container: %v", err)
		}
	}
	if replayed {
		return &apiv1.CreateContainerResp{Container: created, Replayed: true}, nil
	}

	scheduledRec, scheduled, schedErr := s.scheduler.ScheduleOne(created.ID)
	if schedErr != nil {
		if errors.Is(schedErr, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after scheduling container %s: %v", created.ID, schedErr)
		} else if errors.Is(schedErr, store.ErrVersionConflict) {
			// 后台对账可能同时抢先调度了该容器，重新读取最新快照避免误报错。
			if latest, getErr := s.store.GetContainer(created.ID); getErr == nil {
				return &apiv1.CreateContainerResp{Container: latest, Replayed: false}, nil
			}
			return nil, status.Errorf(codes.Aborted, "schedule container %s conflict: %v", created.ID, schedErr)
		} else {
			return nil, status.Errorf(codes.Internal, "schedule container %s: %v", created.ID, schedErr)
		}
	}

	if !scheduled && req.FailFast {
		// FailFast 失败后执行无墓碑回滚：仅在容器仍处 Pending && NodeID=="" 时删除记录与幂等键，
		// 使容量恢复后调用方可用同一 IdempotencyKey 重试；若期间已被后台调度抢先绑定则直接返回该已调度记录。
		reclaimed, latest, rbErr := s.rollbackFailFastContainer(created.ID, scheduledRec.Version)
		if rbErr != nil {
			return nil, status.Errorf(codes.Internal, "rollback fail-fast container %s: %v", created.ID, rbErr)
		}
		if !reclaimed {
			if latest.NodeID != "" && isDesiredActiveState(latest.ActualState) {
				s.dispatchAsync(latest)
			}
			return &apiv1.CreateContainerResp{Container: latest, Replayed: false}, nil
		}
		return nil, status.Errorf(codes.ResourceExhausted, "insufficient capacity for container %s", created.ID)
	}

	if scheduled {
		s.dispatchAsync(scheduledRec)
	}
	return &apiv1.CreateContainerResp{Container: scheduledRec, Replayed: false}, nil
}

// GetContainer 按 ID 返回容器当前持久化快照。
func (s *Server) GetContainer(_ context.Context, req *apiv1.GetContainerReq) (*apiv1.ContainerResp, error) {
	if req == nil || req.ID == "" {
		return nil, status.Error(codes.InvalidArgument, "container id must not be empty")
	}
	rec, err := s.store.GetContainer(req.ID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "container %s not found", req.ID)
		}
		return nil, status.Errorf(codes.Internal, "get container %s: %v", req.ID, err)
	}
	return &apiv1.ContainerResp{Container: rec}, nil
}

// ListContainers 按节点或双状态条件返回容器列表。
func (s *Server) ListContainers(_ context.Context, req *apiv1.ListContainersReq) (*apiv1.ListContainersResp, error) {
	var filter store.ContainerFilter
	if req != nil {
		filter = store.ContainerFilter{
			NodeID:       req.NodeID,
			DesiredState: req.DesiredState,
			ActualState:  req.ActualState,
		}
	}
	return &apiv1.ListContainersResp{Containers: s.store.ListContainers(filter)}, nil
}

// StopContainer 将容器期望态置为 DesiredStopped：
// 未绑定节点的 Pending 容器直接保留 Pending；已调度/运行中容器转为 ActualStopping，
// 通过异步 best-effort Stop RPC 与后续心跳省略 DesiredAssignments 驱动 Agent 优雅停机并释放 CPU/内存/端口（保留 DiskMB）。
func (s *Server) StopContainer(_ context.Context, req *apiv1.StopContainerReq) (*apiv1.ContainerResp, error) {
	if req == nil || req.ID == "" {
		return nil, status.Error(codes.InvalidArgument, "container id must not be empty")
	}
	var shouldPushStop bool
	updated, changed, err := s.updateContainerCAS(req.ID, func(c *domain.ContainerRecord) error {
		if c.DesiredState == domain.DesiredDeleted {
			return fmt.Errorf("%w: container %s is deleted", errPrecondition, c.ID)
		}
		if c.ActualState == domain.ActualPending && c.NodeID == "" {
			if c.DesiredState == domain.DesiredStopped && c.StatusMessage == "" {
				return errNoOp
			}
			c.DesiredState = domain.DesiredStopped
			c.StatusMessage = ""
			return nil
		}
		if c.ActualState == domain.ActualStopped || c.ActualState == domain.ActualFailed {
			if c.DesiredState == domain.DesiredStopped {
				return errNoOp
			}
			c.DesiredState = domain.DesiredStopped
			return nil
		}
		c.DesiredState = domain.DesiredStopped
		if domain.CanTransitionActual(c.ActualState, domain.ActualStopping) {
			c.ActualState = domain.ActualStopping
		}
		shouldPushStop = true
		return nil
	})
	if err != nil {
		return nil, mapMutationErr(err, "stop container", req.ID)
	}
	if (changed && shouldPushStop) || (!changed && updated.ActualState == domain.ActualStopping && updated.NodeID != "") {
		s.stopAsync(updated, req.GracePeriodSec, false)
	}
	return &apiv1.ContainerResp{Container: updated}, nil
}

// StartContainer 唤醒已停止或已失败容器（重置 RestartCount 并清除 StatusMessage），
// 随后调用调度器重新分配：原节点容量不足、排空或失联时会自动迁移至其他 Ready 节点并递增 PlacementEpoch。
func (s *Server) StartContainer(_ context.Context, req *apiv1.StartContainerReq) (*apiv1.ContainerResp, error) {
	if req == nil || req.ID == "" {
		return nil, status.Error(codes.InvalidArgument, "container id must not be empty")
	}
	cur, _, err := s.updateContainerCAS(req.ID, func(c *domain.ContainerRecord) error {
		if c.DesiredState == domain.DesiredDeleted {
			return fmt.Errorf("%w: container %s is deleted", errPrecondition, c.ID)
		}
		// 停机尚未收敛时禁止改写为 DesiredRunning：否则 Agent 随后上报 ActualStopped 后，
		// 容器会永久停留在 DesiredRunning + ActualStopped（心跳不再下发，SchedulePending 也不再拾取）。
		if c.ActualState == domain.ActualStopping {
			return fmt.Errorf("%w: container %s is stopping, retry after stopped", errPrecondition, c.ID)
		}
		if c.DesiredState == domain.DesiredRunning &&
			c.RestartCount == 0 &&
			c.StatusMessage == "" &&
			isDesiredActiveState(c.ActualState) {
			return errNoOp
		}
		c.DesiredState = domain.DesiredRunning
		c.RestartCount = 0
		c.StatusMessage = ""
		return nil
	})
	if err != nil {
		return nil, mapMutationErr(err, "start container", req.ID)
	}

	var (
		scheduledRec domain.ContainerRecord
		scheduled    bool
		schedErr     error
	)
	// 对 ScheduleOne 的 ErrVersionConflict 做有界重试，避免并发心跳或短暂状态变更导致吞错返回旧 Epoch。
	for i := 0; i < maxCASRetries; i++ {
		scheduledRec, scheduled, schedErr = s.scheduler.ScheduleOne(req.ID)
		if schedErr == nil {
			break
		}
		if errors.Is(schedErr, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after start-scheduling container %s: %v", req.ID, schedErr)
			break
		}
		if errors.Is(schedErr, store.ErrVersionConflict) {
			latest, getErr := s.store.GetContainer(req.ID)
			if getErr != nil {
				if errors.Is(getErr, store.ErrNotFound) {
					return nil, status.Errorf(codes.NotFound, "container %s not found", req.ID)
				}
				return nil, status.Errorf(codes.Internal, "get container %s after schedule conflict: %v", req.ID, getErr)
			}
			// 若已被并发改离 DesiredRunning 或已进入活跃调度/运行态，直接返回最新记录避免重复调度。
			if latest.DesiredState != domain.DesiredRunning || isDesiredActiveState(latest.ActualState) {
				return &apiv1.ContainerResp{Container: latest}, nil
			}
			continue
		}
		if errors.Is(schedErr, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "container %s not found", req.ID)
		}
		return nil, status.Errorf(codes.Internal, "schedule container %s: %v", req.ID, schedErr)
	}
	if errors.Is(schedErr, store.ErrVersionConflict) {
		return nil, status.Errorf(codes.Aborted, "schedule container %s conflict: %v", req.ID, schedErr)
	}
	if scheduled {
		s.dispatchAsync(scheduledRec)
		return &apiv1.ContainerResp{Container: scheduledRec}, nil
	}

	// 集群临时满载（schedErr==nil 或仅 ErrCompactFailed 已提交）时，将仍处 Stopped/Failed 的 DesiredRunning
	// 容器推进为 ActualPending 并清空 NodeID 以释放原节点保留的 DiskMB，使 Reconciler.SchedulePending
	// 在资源恢复后能够自动延迟调度唤醒，避免容器永久滞留在 {DesiredRunning, ActualStopped/Failed}。
	parked, _, parkErr := s.updateContainerCAS(req.ID, func(c *domain.ContainerRecord) error {
		if c.DesiredState != domain.DesiredRunning ||
			(c.ActualState != domain.ActualStopped && c.ActualState != domain.ActualFailed) {
			return errNoOp
		}
		c.ActualState = domain.ActualPending
		c.NodeID = ""
		c.AssignedPorts = nil
		c.Pid = 0
		c.ExitCode = 0
		c.StatusMessage = "insufficient capacity"
		return nil
	})
	if parkErr != nil {
		return nil, mapMutationErr(parkErr, "park container pending", req.ID)
	}
	if parked.ID != "" {
		return &apiv1.ContainerResp{Container: parked}, nil
	}
	if scheduledRec.ID != "" {
		return &apiv1.ContainerResp{Container: scheduledRec}, nil
	}
	return &apiv1.ContainerResp{Container: cur}, nil
}

// DeleteContainer 幂等标记容器为 DesiredDeleted：
// 若容器未绑定节点或所属节点已离线/失联，则立即终结删除并写入幂等墓碑；
// 否则异步通知 Agent 执行停止清理，等待后续心跳确认容器不再上报后再彻底删除记录与磁盘预占。
func (s *Server) DeleteContainer(_ context.Context, req *apiv1.DeleteContainerReq) (*apiv1.ContainerResp, error) {
	if req == nil || req.ID == "" {
		return nil, status.Error(codes.InvalidArgument, "container id must not be empty")
	}
	updated, _, err := s.updateContainerCAS(req.ID, func(c *domain.ContainerRecord) error {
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
		return nil
	})
	if err != nil {
		return nil, mapMutationErr(err, "delete container", req.ID)
	}

	if s.canFinalizeImmediately(updated.NodeID) {
		if err := s.finalizeDeleteCAS(updated.ID); err != nil {
			return nil, status.Errorf(codes.Internal, "finalize delete container %s: %v", updated.ID, err)
		}
		updated.DesiredState = domain.DesiredDeleted
		updated.ActualState = domain.ActualStopped
		updated.AssignedPorts = nil
		return &apiv1.ContainerResp{Container: updated}, nil
	}

	s.stopAsync(updated, 0, true)
	return &apiv1.ContainerResp{Container: updated}, nil
}

// StreamContainerLogs 校验容器已分配到节点后，透明代理转发对应 NodeAgentService.StreamLogs 输出流。
func (s *Server) StreamContainerLogs(req *apiv1.StreamLogsReq, stream apiv1.ControlPlaneService_StreamContainerLogsServer) error {
	if req == nil || req.ContainerID == "" {
		return status.Error(codes.InvalidArgument, "container_id must not be empty")
	}
	c, err := s.store.GetContainer(req.ContainerID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return status.Errorf(codes.NotFound, "container %s not found", req.ContainerID)
		}
		return status.Errorf(codes.Internal, "get container %s: %v", req.ContainerID, err)
	}
	if c.NodeID == "" {
		return status.Errorf(codes.FailedPrecondition, "container %s is not assigned to any node", req.ContainerID)
	}
	node, err := s.store.GetNode(c.NodeID)
	if err != nil {
		return status.Errorf(codes.FailedPrecondition, "node %s for container %s not found", c.NodeID, req.ContainerID)
	}
	if node.Address == "" {
		return status.Errorf(codes.FailedPrecondition, "node %s has empty address", node.ID)
	}

	ctx := stream.Context()
	conn, err := apiv1.Dial(ctx, node.Address, s.agentDialOpts()...)
	if err != nil {
		return status.Errorf(codes.Unavailable, "dial node %s (%s): %v", node.ID, node.Address, err)
	}
	defer conn.Close()

	agentClient := apiv1.NewNodeAgentServiceClient(conn)
	agentStream, err := agentClient.StreamLogs(ctx, req)
	if err != nil {
		return err
	}
	for {
		entry, recvErr := agentStream.Recv()
		if errors.Is(recvErr, io.EOF) {
			return nil
		}
		if recvErr != nil {
			if ctx.Err() != nil {
				return status.FromContextError(ctx.Err()).Err()
			}
			return recvErr
		}
		if err := stream.Send(entry); err != nil {
			return err
		}
	}
}

// ListNodes 返回集群全部节点记录。
func (s *Server) ListNodes(_ context.Context, _ *apiv1.ListNodesReq) (*apiv1.ListNodesResp, error) {
	return &apiv1.ListNodesResp{Nodes: s.store.ListNodes()}, nil
}

// DrainNode 将目标节点标记为排空（不再接收新调度）；当 Evict=true 时释放其上活跃的 DesiredRunning 容器并触发重调度。
func (s *Server) DrainNode(_ context.Context, req *apiv1.DrainNodeReq) (*apiv1.NodeResp, error) {
	if req == nil || req.NodeID == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id must not be empty")
	}
	node, _, err := s.updateNodeCAS(req.NodeID, func(n *domain.NodeRecord) error {
		if n.Draining {
			return errNoOp
		}
		n.Draining = true
		return nil
	})
	if err != nil {
		return nil, mapMutationErr(err, "drain node", req.NodeID)
	}
	if req.Evict {
		// 节点仍处于 Ready，仅驱逐 DesiredRunning 容器；DesiredDeleted 容器继续等待 Agent 清理确认。
		s.releaseNodeContainers(req.NodeID, "node drained", false)
		s.schedulePendingBestEffort()
		if latest, getErr := s.store.GetNode(req.NodeID); getErr == nil {
			node = latest
		}
	}
	return &apiv1.NodeResp{Node: node}, nil
}

// UncordonNode 解除节点排空标记并主动唤醒等待中的 Pending 容器。
func (s *Server) UncordonNode(_ context.Context, req *apiv1.UncordonNodeReq) (*apiv1.NodeResp, error) {
	if req == nil || req.NodeID == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id must not be empty")
	}
	node, _, err := s.updateNodeCAS(req.NodeID, func(n *domain.NodeRecord) error {
		if !n.Draining {
			return errNoOp
		}
		n.Draining = false
		return nil
	})
	if err != nil {
		return nil, mapMutationErr(err, "uncordon node", req.NodeID)
	}
	s.schedulePendingBestEffort()
	return &apiv1.NodeResp{Node: node}, nil
}

// RegisterNode 注册新节点或更新既有节点元信息与租约。
// 节点重启或网络抖动重连重新注册时，必须保留既有的 Allocated、AllocatedPorts 与人工排空标记 Draining，
// 防止账本清零引发超卖或误取消运维维护态。
func (s *Server) RegisterNode(_ context.Context, req *apiv1.RegisterNodeReq) (*apiv1.RegisterNodeResp, error) {
	if req == nil || req.NodeID == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id must not be empty")
	}
	// 持 registerMu 串行化“查改/首次创建”路径并在此后采集时间，防止并发首次注册互相覆盖账本/Draining，
	// 也避免较早排队的请求以过期时间戳回写 LastHeartbeat/LeaseExpiresAt。
	s.registerMu.Lock()
	defer s.registerMu.Unlock()

	now := time.Now().UTC()
	leaseExp := now.Add(s.cfg.LeaseTTL)

	node, _, err := s.updateNodeCAS(req.NodeID, func(n *domain.NodeRecord) error {
		n.Address = req.Address
		n.Capacity = req.Capacity
		n.PortRangeStart = req.PortRangeStart
		n.PortRangeEnd = req.PortRangeEnd
		n.Labels = cloneStringMap(req.Labels)
		n.Connectivity = domain.NodeReady
		n.LeaseTTL = s.cfg.LeaseTTL
		n.LastHeartbeat = now
		n.LeaseExpiresAt = leaseExp
		return nil
	})
	if errors.Is(err, store.ErrNotFound) {
		var upsertErr error
		node, upsertErr = s.store.UpsertNode(domain.NodeRecord{
			ID:             req.NodeID,
			Address:        req.Address,
			Connectivity:   domain.NodeReady,
			Draining:       false,
			Capacity:       req.Capacity,
			PortRangeStart: req.PortRangeStart,
			PortRangeEnd:   req.PortRangeEnd,
			Labels:         cloneStringMap(req.Labels),
			LeaseTTL:       s.cfg.LeaseTTL,
			LastHeartbeat:  now,
			LeaseExpiresAt: leaseExp,
		})
		if upsertErr != nil {
			if errors.Is(upsertErr, store.ErrCompactFailed) {
				log.Printf("controlplane: auto compact failed after registering node %s: %v", req.NodeID, upsertErr)
			} else {
				return nil, status.Errorf(codes.Internal, "register node %s: %v", req.NodeID, upsertErr)
			}
		}
	} else if err != nil {
		return nil, mapMutationErr(err, "register node", req.NodeID)
	}

	return &apiv1.RegisterNodeResp{
		Node:                node,
		HeartbeatIntervalMs: s.cfg.HeartbeatInterval.Milliseconds(),
		LeaseTTLMs:          s.cfg.LeaseTTL.Milliseconds(),
	}, nil
}

// Heartbeat 续期节点租约、基于 PlacementEpoch 围栏处理容器状态上报、终结已确认移除的删除记录，
// 并返回该节点当前全部 DesiredRunning 的期望分配清单与需强制终止的 FenceStops。
func (s *Server) Heartbeat(_ context.Context, req *apiv1.HeartbeatReq) (*apiv1.HeartbeatResp, error) {
	if req == nil || req.NodeID == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id must not be empty")
	}
	now := time.Now().UTC()
	leaseExp := now.Add(s.cfg.LeaseTTL)

	node, _, err := s.updateNodeCAS(req.NodeID, func(n *domain.NodeRecord) error {
		// 拒绝被在途延迟心跳把已优雅下线的节点复活为 NodeReady；若进程实际仍存活重启，
		// Agent 收到 NotFound 后会自动重走幂等 RegisterNode 重新上线。
		if n.Connectivity == domain.NodeOffline {
			return errNodeOffline
		}
		n.LastHeartbeat = now
		n.LeaseExpiresAt = leaseExp
		// 仅恢复连通性为 Ready，绝不能在重连时清除运维人工设置的 Draining 标记。
		if n.Connectivity == domain.NodeUnreachable {
			n.Connectivity = domain.NodeReady
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, errNodeOffline) {
			return nil, status.Errorf(codes.NotFound, "node %s is offline", req.NodeID)
		}
		return nil, mapMutationErr(err, "heartbeat node", req.NodeID)
	}

	reported := make(map[string]apiv1.ContainerStatusReport, len(req.Containers))
	var fenceStops []apiv1.FenceStop

	for _, rep := range req.Containers {
		reported[rep.ContainerID] = rep
		fs, procErr := s.processContainerReport(req.NodeID, rep)
		if procErr != nil {
			return nil, status.Errorf(codes.Internal, "process report for container %s: %v", rep.ContainerID, procErr)
		}
		if fs != nil {
			fenceStops = append(fenceStops, *fs)
		}
	}

	assigned := s.store.ListContainers(store.ContainerFilter{NodeID: req.NodeID})
	var desiredAssignments []apiv1.ContainerAssignment
	for _, c := range assigned {
		if c.DesiredState == domain.DesiredDeleted {
			// Agent 已将标记删除的容器从心跳上报中移除，视为清理确认，终结删除并保留幂等墓碑。
			if _, stillPresent := reported[c.ID]; !stillPresent {
				s.finalizeDeleteOnNodeAbsence(c.ID, req.NodeID)
			}
			continue
		}
		// 仅下发仍处于活跃态的 DesiredRunning 容器；Stopped/Failed 终态不会通过心跳被意外拉起。
		if c.DesiredState == domain.DesiredRunning && isDesiredActiveState(c.ActualState) {
			desiredAssignments = append(desiredAssignments, apiv1.ContainerAssignment{
				ContainerID: c.ID,
				Epoch:       c.PlacementEpoch,
				Spec:        c.Spec,
			})
		}
	}

	return &apiv1.HeartbeatResp{
		DesiredAssignments: desiredAssignments,
		FenceStops:         fenceStops,
		LeaseExpiresAt:     node.LeaseExpiresAt,
	}, nil
}

// processContainerReport 处理单个容器的心跳上报，严格在 CAS 回调内复核 Epoch 围栏与删除状态，
// 防止并发故障转移/删除期间旧心跳覆盖新节点状态。
func (s *Server) processContainerReport(nodeID string, rep apiv1.ContainerStatusReport) (*apiv1.FenceStop, error) {
	c, err := s.store.GetContainer(rep.ContainerID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return &apiv1.FenceStop{ContainerID: rep.ContainerID, Epoch: rep.Epoch, Reason: "unknown container"}, nil
		}
		return nil, err
	}

	if domain.IsFenced(c.NodeID, c.PlacementEpoch, nodeID, rep.Epoch) {
		return &apiv1.FenceStop{ContainerID: rep.ContainerID, Epoch: rep.Epoch, Reason: "fenced"}, nil
	}

	if c.DesiredState == domain.DesiredDeleted {
		// 对仍处本节点有效 Epoch 的待删除容器仅顺带同步合法的实际状态，并下发 deleted 围栏催促 Agent 移除。
		_, _, syncErr := s.updateContainerCAS(rep.ContainerID, func(cur *domain.ContainerRecord) error {
			if domain.IsFenced(cur.NodeID, cur.PlacementEpoch, nodeID, rep.Epoch) {
				return errNoOp
			}
			return applyReportFields(cur, rep)
		})
		if syncErr != nil && !errors.Is(syncErr, store.ErrNotFound) && !errors.Is(syncErr, store.ErrPortConflict) {
			log.Printf("controlplane: sync deleted container %s state failed: %v", rep.ContainerID, syncErr)
		}
		return &apiv1.FenceStop{ContainerID: rep.ContainerID, Epoch: rep.Epoch, Reason: "deleted"}, nil
	}

	_, _, err = s.updateContainerCAS(rep.ContainerID, func(cur *domain.ContainerRecord) error {
		if domain.IsFenced(cur.NodeID, cur.PlacementEpoch, nodeID, rep.Epoch) {
			return errFenced
		}
		if cur.DesiredState == domain.DesiredDeleted {
			return errDeleted
		}
		return applyReportFields(cur, rep)
	})
	if err != nil {
		switch {
		case errors.Is(err, store.ErrNotFound):
			return &apiv1.FenceStop{ContainerID: rep.ContainerID, Epoch: rep.Epoch, Reason: "unknown container"}, nil
		case errors.Is(err, errFenced):
			return &apiv1.FenceStop{ContainerID: rep.ContainerID, Epoch: rep.Epoch, Reason: "fenced"}, nil
		case errors.Is(err, errDeleted):
			return &apiv1.FenceStop{ContainerID: rep.ContainerID, Epoch: rep.Epoch, Reason: "deleted"}, nil
		case errors.Is(err, store.ErrPortConflict):
			// 上报的动态端口与节点已有占用冲突时，显式将容器置 Failed 记录原因并下发 FenceStop，避免静默吞错。
			s.markReportPortConflict(nodeID, rep, err)
			return &apiv1.FenceStop{ContainerID: rep.ContainerID, Epoch: rep.Epoch, Reason: "port conflict"}, nil
		default:
			return nil, err
		}
	}
	return nil, nil
}

func applyReportFields(cur *domain.ContainerRecord, rep apiv1.ContainerStatusReport) error {
	// Agent 心跳绝不应将已绑定容器回退为 Pending 或空状态；
	// 否则 Store.UpdateContainerState 会清空 NodeID/AssignedPorts 并错误释放 DiskMB 预占。
	if rep.ActualState == "" || rep.ActualState == domain.ActualPending {
		log.Printf("controlplane: ignoring invalid heartbeat actual_state=%q for container %s", rep.ActualState, cur.ID)
		return errNoOp
	}
	if !domain.CanTransitionActual(cur.ActualState, rep.ActualState) {
		// 例如控制面已置 ActualStopping 时收到在途的旧 ActualRunning 心跳，必须忽略防止状态倒流。
		return errNoOp
	}
	if cur.DesiredState == domain.DesiredRunning &&
		(cur.ActualState == domain.ActualStopped || cur.ActualState == domain.ActualFailed) &&
		rep.ActualState == cur.ActualState {
		// StartContainer 已将期望态置为 DesiredRunning 但尚未完成调度时，忽略同终态滞后心跳，
		// 防止覆盖刚清空的 StatusMessage 或递增 Version 抢走 ScheduleOne 的 CAS 乐观锁。
		return errNoOp
	}
	var nextPorts []domain.PortMapping
	if rep.ActualState != domain.ActualStopped &&
		rep.ActualState != domain.ActualFailed &&
		rep.ActualState != domain.ActualPending {
		nextPorts = clonePorts(rep.AssignedPorts)
	}
	if cur.ActualState == rep.ActualState &&
		cur.Pid == rep.Pid &&
		cur.ExitCode == rep.ExitCode &&
		cur.StatusMessage == rep.Message &&
		portsEqual(cur.AssignedPorts, nextPorts) {
		// 稳态心跳无变化时跳过 WAL 写入，避免频繁无效落盘与压缩抖动。
		return errNoOp
	}
	cur.ActualState = rep.ActualState
	cur.Pid = rep.Pid
	cur.ExitCode = rep.ExitCode
	cur.StatusMessage = rep.Message
	cur.AssignedPorts = nextPorts
	return nil
}

func (s *Server) markReportPortConflict(nodeID string, rep apiv1.ContainerStatusReport, conflictErr error) {
	_, _, err := s.updateContainerCAS(rep.ContainerID, func(cur *domain.ContainerRecord) error {
		if domain.IsFenced(cur.NodeID, cur.PlacementEpoch, nodeID, rep.Epoch) ||
			cur.DesiredState == domain.DesiredDeleted {
			return errNoOp
		}
		if domain.CanTransitionActual(cur.ActualState, domain.ActualFailed) {
			cur.ActualState = domain.ActualFailed
		}
		cur.AssignedPorts = nil
		cur.Pid = 0
		cur.StatusMessage = conflictErr.Error()
		return nil
	})
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		log.Printf("controlplane: mark port conflict for container %s failed: %v", rep.ContainerID, err)
	}
}

// DeregisterNode 处理节点优雅下线：立即置为 NodeOffline、释放其运行中容器触发迁移并终结已标记删除的容器。
func (s *Server) DeregisterNode(_ context.Context, req *apiv1.DeregisterNodeReq) (*apiv1.DeregisterNodeResp, error) {
	if req == nil || req.NodeID == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id must not be empty")
	}
	_, _, err := s.updateNodeCAS(req.NodeID, func(n *domain.NodeRecord) error {
		if n.Connectivity == domain.NodeOffline {
			return errNoOp
		}
		n.Connectivity = domain.NodeOffline
		return nil
	})
	if err != nil {
		return nil, mapMutationErr(err, "deregister node", req.NodeID)
	}
	s.releaseNodeContainers(req.NodeID, "node offline", true)
	s.schedulePendingBestEffort()
	return &apiv1.DeregisterNodeResp{Accepted: true}, nil
}

func (s *Server) dispatchAsync(c domain.ContainerRecord) {
	if c.NodeID == "" {
		return
	}
	node, err := s.store.GetNode(c.NodeID)
	if err != nil || node.Connectivity != domain.NodeReady || node.Address == "" {
		return
	}
	assignment := apiv1.ContainerAssignment{
		ContainerID: c.ID,
		Epoch:       c.PlacementEpoch,
		Spec:        c.Spec,
	}
	s.runAsyncPush(defaultAgentPushTimeout, func(ctx context.Context) {
		conn, err := apiv1.Dial(ctx, node.Address, s.agentDialOpts()...)
		if err != nil {
			log.Printf("controlplane: best-effort dispatch dial node=%s addr=%s container=%s failed: %v",
				node.ID, node.Address, assignment.ContainerID, err)
			return
		}
		defer conn.Close()
		client := apiv1.NewNodeAgentServiceClient(conn)
		if _, err := client.DispatchContainer(ctx, &apiv1.DispatchReq{Assignment: assignment}); err != nil {
			log.Printf("controlplane: best-effort dispatch node=%s container=%s epoch=%d failed: %v",
				node.ID, assignment.ContainerID, assignment.Epoch, err)
		}
	})
}

func (s *Server) stopAsync(c domain.ContainerRecord, gracePeriodSec int64, remove bool) {
	if c.NodeID == "" {
		return
	}
	node, err := s.store.GetNode(c.NodeID)
	if err != nil || node.Connectivity != domain.NodeReady || node.Address == "" {
		return
	}
	stopReq := &apiv1.StopReq{
		ContainerID:    c.ID,
		Epoch:          c.PlacementEpoch,
		GracePeriodSec: gracePeriodSec,
		Remove:         remove,
	}
	grace := defaultStopGracePeriod
	if gracePeriodSec > 0 {
		// 防御超大 GracePeriodSec 造成 time.Duration 乘法或加余量时发生 int64 溢出。
		const maxGraceSec = int64((1<<63 - 1 - int64(2*time.Second)) / int64(time.Second))
		if gracePeriodSec > maxGraceSec {
			grace = time.Duration(maxGraceSec) * time.Second
		} else {
			grace = time.Duration(gracePeriodSec) * time.Second
		}
	}
	// RPC 超时必须覆盖 Agent 停机宽限期并留出 2s SIGKILL/收尾余量，避免提前取消上下文。
	s.runAsyncPush(grace+2*time.Second, func(ctx context.Context) {
		conn, err := apiv1.Dial(ctx, node.Address, s.agentDialOpts()...)
		if err != nil {
			log.Printf("controlplane: best-effort stop dial node=%s addr=%s container=%s failed: %v",
				node.ID, node.Address, stopReq.ContainerID, err)
			return
		}
		defer conn.Close()
		client := apiv1.NewNodeAgentServiceClient(conn)
		if _, err := client.StopContainer(ctx, stopReq); err != nil {
			log.Printf("controlplane: best-effort stop node=%s container=%s epoch=%d remove=%v failed: %v",
				node.ID, stopReq.ContainerID, stopReq.Epoch, stopReq.Remove, err)
		}
	})
}

func (s *Server) runAsyncPush(timeout time.Duration, fn func(ctx context.Context)) {
	// 在 s.mu 下检查 stopped 并执行 bgWG.Add(1)，防止与 Stop() 中的 bgWG.Wait() 产生竞态。
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return
	}
	baseCtx := s.baseCtx
	s.bgWG.Add(1)
	s.mu.Unlock()

	go func() {
		defer s.bgWG.Done()
		ctx, cancel := context.WithTimeout(baseCtx, timeout)
		defer cancel()
		fn(ctx)
	}()
}

func (s *Server) agentDialOpts() []grpc.DialOption {
	if len(s.cfg.AgentDialOpts) > 0 {
		return append([]grpc.DialOption(nil), s.cfg.AgentDialOpts...)
	}
	return []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
}

func (s *Server) updateContainerCAS(id string, mutate func(*domain.ContainerRecord) error) (domain.ContainerRecord, bool, error) {
	for i := 0; i < maxCASRetries; i++ {
		cur, err := s.store.GetContainer(id)
		if err != nil {
			return domain.ContainerRecord{}, false, err
		}
		updated, err := s.store.UpdateContainerState(id, cur.Version, mutate)
		if err == nil {
			return updated, true, nil
		}
		if errors.Is(err, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after updating container %s: %v", id, err)
			return updated, true, nil
		}
		if errors.Is(err, errNoOp) {
			return cur, false, nil
		}
		if errors.Is(err, store.ErrVersionConflict) {
			continue
		}
		return cur, false, err
	}
	return domain.ContainerRecord{}, false, fmt.Errorf("%w: update container %s", store.ErrVersionConflict, id)
}

func (s *Server) updateNodeCAS(id string, mutate func(*domain.NodeRecord) error) (domain.NodeRecord, bool, error) {
	for i := 0; i < maxCASRetries; i++ {
		cur, err := s.store.GetNode(id)
		if err != nil {
			return domain.NodeRecord{}, false, err
		}
		updated, err := s.store.UpdateNode(id, cur.Version, mutate)
		if err == nil {
			return updated, true, nil
		}
		if errors.Is(err, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after updating node %s: %v", id, err)
			return updated, true, nil
		}
		if errors.Is(err, errNoOp) {
			return cur, false, nil
		}
		if errors.Is(err, store.ErrVersionConflict) {
			continue
		}
		return cur, false, err
	}
	return domain.NodeRecord{}, false, fmt.Errorf("%w: update node %s", store.ErrVersionConflict, id)
}

func (s *Server) rollbackFailFastContainer(containerID string, initialVersion uint64) (bool, domain.ContainerRecord, error) {
	expectedVersion := initialVersion
	for i := 0; i < maxCASRetries; i++ {
		reclaimed, err := s.store.RollbackUnscheduledContainer(containerID, expectedVersion)
		if err != nil {
			if errors.Is(err, store.ErrCompactFailed) && reclaimed {
				// 回滚已落盘提交，仅自动快照压缩失败，不应再重试或向上层报错。
				log.Printf("controlplane: auto compact failed after rolling back fail-fast container %s: %v", containerID, err)
				return true, domain.ContainerRecord{}, nil
			}
			return false, domain.ContainerRecord{}, err
		}
		if reclaimed {
			return true, domain.ContainerRecord{}, nil
		}

		// 回滚未生效：复核最新记录是否已被后台调度器抢先绑定，还是仅在 Pending 态推进了版本号。
		latest, getErr := s.store.GetContainer(containerID)
		if getErr != nil {
			if errors.Is(getErr, store.ErrNotFound) {
				return true, domain.ContainerRecord{}, nil
			}
			return false, domain.ContainerRecord{}, getErr
		}
		if latest.ActualState != domain.ActualPending || latest.NodeID != "" {
			return false, latest, nil
		}
		expectedVersion = latest.Version
	}
	return false, domain.ContainerRecord{}, fmt.Errorf("%w: rollback fail-fast container %s", store.ErrVersionConflict, containerID)
}

func (s *Server) finalizeDeleteCAS(containerID string) error {
	for i := 0; i < maxCASRetries; i++ {
		cur, err := s.store.GetContainer(containerID)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return nil
			}
			return err
		}
		err = s.store.FinalizeDeleteContainer(containerID, cur.Version)
		if err == nil {
			return nil
		}
		if errors.Is(err, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after finalizing container %s: %v", containerID, err)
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
	return fmt.Errorf("%w: finalize container %s", store.ErrVersionConflict, containerID)
}

func (s *Server) finalizeDeleteOnNodeAbsence(containerID, nodeID string) {
	for i := 0; i < maxCASRetries; i++ {
		cur, err := s.store.GetContainer(containerID)
		if err != nil {
			if !errors.Is(err, store.ErrNotFound) {
				log.Printf("controlplane: get deleted container %s failed: %v", containerID, err)
			}
			return
		}
		// 复核容器仍属于该节点且仍处 DesiredDeleted，防止并发迁移或变更后误删。
		if cur.DesiredState != domain.DesiredDeleted || cur.NodeID != nodeID {
			return
		}
		err = s.store.FinalizeDeleteContainer(containerID, cur.Version)
		if err == nil {
			return
		}
		if errors.Is(err, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after finalizing deleted container %s: %v", containerID, err)
			return
		}
		if errors.Is(err, store.ErrNotFound) {
			return
		}
		if errors.Is(err, store.ErrVersionConflict) {
			continue
		}
		log.Printf("controlplane: finalize deleted container %s failed: %v", containerID, err)
		return
	}
}

func (s *Server) canFinalizeImmediately(nodeID string) bool {
	if nodeID == "" {
		return true
	}
	node, err := s.store.GetNode(nodeID)
	if errors.Is(err, store.ErrNotFound) {
		return true
	}
	if err != nil {
		return false
	}
	return node.Connectivity == domain.NodeOffline || node.Connectivity == domain.NodeUnreachable
}

func mapMutationErr(err error, action, target string) error {
	switch {
	case errors.Is(err, store.ErrNotFound):
		return status.Errorf(codes.NotFound, "%s %s not found", action, target)
	case errors.Is(err, errPrecondition):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, store.ErrVersionConflict):
		return status.Errorf(codes.Aborted, "%s %s: %v", action, target, err)
	default:
		return status.Errorf(codes.Internal, "%s %s: %v", action, target, err)
	}
}

func isDesiredActiveState(state domain.ActualState) bool {
	return state == domain.ActualScheduled ||
		state == domain.ActualStarting ||
		state == domain.ActualRunning
}

func isReleasableActualState(state domain.ActualState) bool {
	return state == domain.ActualScheduled ||
		state == domain.ActualStarting ||
		state == domain.ActualRunning ||
		state == domain.ActualStopping
}

func computeSpecHash(spec domain.ContainerSpec) (string, error) {
	// Go encoding/json 对 map 键执行字典序排序，因此规范化后的 spec 序列化哈希具有确定性。
	data, err := json.Marshal(spec)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

func generateContainerID() (string, error) {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return "ctr-" + hex.EncodeToString(raw[:]), nil
}

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func clonePorts(in []domain.PortMapping) []domain.PortMapping {
	if len(in) == 0 {
		return nil
	}
	out := make([]domain.PortMapping, len(in))
	for i, p := range in {
		out[i] = p.Normalized()
	}
	return out
}

func portsEqual(a, b []domain.PortMapping) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
