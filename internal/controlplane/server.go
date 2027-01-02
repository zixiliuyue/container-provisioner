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
	randv2 "math/rand/v2"
	"net"
	"sort"
	"strings"
	"sync"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"github.com/zixiliuyue/container-provisioner/internal/scheduler"
	"github.com/zixiliuyue/container-provisioner/internal/store"
	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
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
	maxNodeCASRetries        = 12
	nodeCASBackoffMin        = 5 * time.Millisecond
	nodeCASBackoffMax        = 25 * time.Millisecond
	maxSeenAgentEvents       = 2048
	eventStreamBufSize       = 128
	eventReplayPageSize      = 1000
)

var (
	// errNoOp 用于在 CAS 回调内短路幂等检查，避免无实际状态变化时产生冗余 WAL 刷盘与版本号递增。
	errNoOp = errors.New("no-op update")
	// errFenced 表示 CAS 重读最新记录后发现上报节点或 Epoch 已被围栏隔离，必须下发 FenceStop 且不得修改状态。
	errFenced = errors.New("report fenced by newer placement")
	// errDeleted 表示 CAS 重读最新记录后发现容器已处于 DesiredDeleted，需转为下发 deleted 围栏指令。
	errDeleted = errors.New("container is marked deleted")
	// errPrecondition 用于将领域前置条件违例统一映射为 gRPC FailedPrecondition。
	errPrecondition = errors.New("precondition failed")

	_ apiv1.ControlPlaneServiceServer = (*Server)(nil)
	_ apiv1.AgentControlServiceServer = (*Server)(nil)
)

// RBACConfig 控制控制面多租户 RBAC 鉴权开关与启动期集群管理员白名单。
// Enabled 默认为 false，确保既有 Phase 1~7 部署与单测零改动向后兼容。
type RBACConfig struct {
	Enabled                bool
	BootstrapClusterAdmins []string
}

// Config 定义控制面服务的监听地址、持久化目录、调度策略、租约/对账周期及可选 Raft/mTLS/RBAC 配置。
type Config struct {
	ListenAddr string
	DataDir    string
	Strategy   domain.ScheduleStrategy
	// ServiceCIDR 定义 Service ClusterIP 分配网段；为空时回落至 domain.DefaultServiceCIDR，非法值在启动期 fail-closed。
	ServiceCIDR           string
	HeartbeatInterval     time.Duration
	LeaseTTL              time.Duration
	ReconcileInterval     time.Duration
	CompactThreshold      int
	NodeID                string
	Peers                 []raft.Peer
	SnapshotThreshold     int
	RaftElectionTimeout   time.Duration
	RaftHeartbeatInterval time.Duration
	// TLS 同时作为 gRPC 服务端 mTLS 与 Raft Peer 客户端 mTLS 配置；nil 表示明文模式。
	TLS *tlsx.Config
	// TLSReloadInterval 控制 New 内部创建的 CertReloader 后台轮询周期；0 表示仅依赖 SIGHUP 或外部手动 Reload。
	TLSReloadInterval time.Duration
	// RBAC 控制是否基于已校验 mTLS 客户端证书 Principal 强制执行命名空间与集群级授权。
	RBAC RBACConfig
	// AgentServerName 可选覆盖控制面回连 Agent NodeAgentService 的目标证书 SAN 校验名。
	AgentServerName string
	// PeerDialOpts 为可选的 Raft Peer 拨号选项（便于测试注入 bufconn）。
	PeerDialOpts []grpc.DialOption
	// AgentDialOpts 为可选的 NodeAgentService 拨号选项（便于测试注入 bufconn/TLS）；
	// 为空且 TLS != nil 时自动按 TLS + AgentServerName 构建，否则默认使用 insecure 凭据。
	AgentDialOpts []grpc.DialOption
}

// Server 实现 ControlPlaneService 与 AgentControlService 两个 gRPC 服务，
// 并在启用 Raft 时注册 RaftService；底层复用 store.Backend 抽象兼容单机与多副本 HA 模式。
type Server struct {
	cfg         Config
	store       store.Backend
	raftBackend *store.RaftStore
	scheduler   *scheduler.Scheduler
	selfAddr    string

	mu                sync.Mutex
	grpcServer        *grpc.Server
	reconcileMu       sync.Mutex // 串行化单次对账扫描，避免慢盘或短间隔下多个 tick 重叠执行
	schedMu           sync.Mutex // 串行化调度选点与绑定，锁序严格为 reconcileMu -> schedMu，严禁持锁执行远程 gRPC 推送
	registerMu        sync.Mutex // 串行化 RegisterNode 的查改/首次 UpsertNode，防止并发首次注册互相覆盖账本或 Draining
	rbacMu            sync.Mutex // 串行化 ApplyRole/ApplyRoleBinding 的 ExpectedVersion 预校验与写入，避免单 Leader 并发覆盖
	reconcileWakeCh   chan struct{}
	baseCtx           context.Context
	baseCancel        context.CancelFunc
	leaderActive      bool
	leaderTerm        uint64
	leaderCtx         context.Context
	leaderCancel      context.CancelFunc
	leaderElectedAt   time.Time
	nodeGrace         map[string]time.Time
	nodeRefreshedTerm map[string]uint64
	reconcilerStarted bool
	reconcileCancel   context.CancelFunc
	reconcileDone     chan struct{}
	bgWG              sync.WaitGroup // 等待对账循环与所有异步 best-effort 推送结束后再关闭存储
	stopped           bool

	// tlsReloader 保存当前生效的动态证书重载器；仅当由 New 内部构造时 tlsReloaderOwned=true，
	// 确保 Stop() 绝不会误关调用方外部持有并共享的 Reloader。
	tlsReloader      *tlsx.CertReloader
	tlsReloaderOwned bool
	tlsUnregChange   func()
	tlsUnregError    func()

	// statsMu 保护纯内存态容器指标缓存（绝不落 WAL/快照，避免高频指标造成写放大）。
	statsMu     sync.RWMutex
	latestStats map[string]domain.ContainerStats

	// seenEventsMu 保护有界 FIFO 去重环与并发重试协调表，拦截 Agent 心跳超时重试携带的重复 AgentEvent.ID。
	// 严禁跨越 s.store.AppendEvent 的 Raft 共识 RTT 持有此锁；锁序严格为 seenEventsMu -> mu。
	seenEventsMu      sync.Mutex
	seenEventSet      map[string]struct{}
	seenEventOrder    []string
	seenEventHead     int
	seenEventInFlight map[string]chan struct{}

	// schedFailMu 保护每个 Pending 周期内的 ScheduleFailed 节流标记，避免对账 tick 刷屏事件账本。
	schedFailMu         sync.Mutex
	schedFailedNotified map[string]struct{}

	// rbacDenyMu 保护 RBACDenied 审计事件的时间窗口节流表，避免租户连续越权探测刷爆 Raft/WAL。
	rbacDenyMu       sync.Mutex
	rbacDeniedLastAt map[rbacDeniedThrottleKey]time.Time

	// scheduleOneFn 仅用于包内白盒单测确定性注入 ScheduleOne 并发冲突；生产路径为 nil 并走 s.scheduler.ScheduleOne。
	scheduleOneFn func(containerID string) (domain.ContainerRecord, bool, error)
	// nowFn 仅用于包内白盒单测注入可控时钟验证 NoExecute 宽限驱逐；生产路径为 nil 并走 time.Now().UTC()。
	nowFn func() time.Time
	// reconcileWakeFn 仅用于包内白盒单测拦截部署提交后的异步唤醒；生产路径为 nil 并走非阻塞 reconcileWakeCh。
	reconcileWakeFn func()
}

// New 初始化控制面配置默认值、校验 TLS Fail-Closed 约束、打开底层 Store/RaftStore 并构造调度器。
// 后台对账循环与 gRPC 监听需通过 Start / ServeListener / StartReconciler 显式启动，
// 以便单测在 bufconn 或多节点模式下灵活控制生命周期并避免 goroutine 泄漏。
func New(cfg Config) (*Server, error) {
	cfg = normalizeConfig(cfg)
	if cfg.TLSReloadInterval < 0 {
		return nil, fmt.Errorf("controlplane: invalid tls reload interval %s (must be >= 0)", cfg.TLSReloadInterval)
	}
	var (
		tlsReloader      *tlsx.CertReloader
		tlsReloaderOwned bool
	)
	if cfg.TLS != nil {
		if err := cfg.TLS.Validate(); err != nil {
			return nil, fmt.Errorf("controlplane: invalid tls config: %w", err)
		}
		if cfg.TLS.Enabled() {
			if cfg.TLS.Reloader == nil {
				// 内部创建 reloader 时置空 ServerName，保留 cfg.TLS.ServerName 仅作用于 Raft Peer，
				// 使 AgentServerName 为空时 agentDialOpts 仍按 targetAddr 校验节点证书 SAN。
				reloaderCfg := *cfg.TLS
				reloaderCfg.ServerName = ""
				reloader, err := tlsx.NewCertReloader(reloaderCfg)
				if err != nil {
					return nil, fmt.Errorf("controlplane: init tls cert reloader: %w", err)
				}
				cfg.TLS.Reloader = reloader
				tlsReloader = reloader
				tlsReloaderOwned = true
			} else {
				tlsReloader = cfg.TLS.Reloader
			}
			// 在启动期即校验服务端证书与私钥可用性，避免等到监听端口后才 fail-closed 退出。
			if _, err := tlsx.NewGRPCServerOption(*cfg.TLS); err != nil {
				if tlsReloaderOwned {
					_ = tlsReloader.Close()
				}
				return nil, fmt.Errorf("controlplane: build server tls option: %w", err)
			}
		}
	}

	baseCtx, baseCancel := context.WithCancel(context.Background())
	srv := &Server{
		cfg:                 cfg,
		reconcileWakeCh:     make(chan struct{}, 1),
		baseCtx:             baseCtx,
		baseCancel:          baseCancel,
		latestStats:         make(map[string]domain.ContainerStats),
		seenEventSet:        make(map[string]struct{}, maxSeenAgentEvents),
		seenEventOrder:      make([]string, maxSeenAgentEvents),
		schedFailedNotified: make(map[string]struct{}),
		tlsReloader:         tlsReloader,
		tlsReloaderOwned:    tlsReloaderOwned,
	}

	cleanupOnErr := func() {
		baseCancel()
		if tlsReloaderOwned && tlsReloader != nil {
			_ = tlsReloader.Close()
		}
	}
	registerTLSCallbacks := func() {
		if srv.tlsReloader == nil {
			return
		}
		// 凭据实际切换后重置 Raft 长连接池以触发使用新证书/CA 按需重拨；同时显式记录轮换失败日志。
		srv.tlsUnregChange = srv.tlsReloader.AddOnChange(func() {
			if srv.raftBackend != nil {
				if err := srv.raftBackend.ResetTransportConns(); err != nil {
					log.Printf("controlplane: reset raft transport conns after tls reload failed: %v", err)
				}
			}
		})
		srv.tlsUnregError = srv.tlsReloader.AddOnError(func(err error) {
			log.Printf("controlplane: tls cert reload failed (keeping last-good bundle): %v", err)
		})
	}

	if len(cfg.Peers) > 0 {
		// Raft 模式未激活前 leaderCtx 必须处于已取消态，确保任何竞态到达的流式 RPC 会立即退出。
		lCtx, lCancel := context.WithCancel(baseCtx)
		lCancel()
		srv.leaderCtx = lCtx
		srv.leaderCancel = lCancel
		srv.selfAddr = resolveSelfAddr(cfg)

		peerDialOpts, err := buildPeerDialOpts(cfg)
		if err != nil {
			cleanupOnErr()
			return nil, err
		}
		rs, err := store.OpenRaft(store.RaftStoreConfig{
			NodeID:            cfg.NodeID,
			Peers:             cfg.Peers,
			DataDir:           cfg.DataDir,
			ServiceCIDR:       cfg.ServiceCIDR,
			ElectionTimeout:   cfg.RaftElectionTimeout,
			HeartbeatInterval: cfg.RaftHeartbeatInterval,
			SnapshotThreshold: cfg.SnapshotThreshold,
			PeerDialOpts:      peerDialOpts,
			OnLeaderChange:    srv.onLeaderChange,
		})
		if err != nil {
			cleanupOnErr()
			return nil, err
		}
		srv.raftBackend = rs
		srv.store = rs
		srv.scheduler = scheduler.New(rs, cfg.Strategy)
		// 统一复用控制面时钟源，确保驱逐冷却窗口在伪时钟单测中保持确定性。
		srv.scheduler.SetNowFn(srv.now)
		registerTLSCallbacks()
		return srv, nil
	}

	st, err := store.Open(store.StoreConfig{
		DataDir:          cfg.DataDir,
		CompactThreshold: cfg.CompactThreshold,
		ServiceCIDR:      cfg.ServiceCIDR,
	})
	if err != nil {
		cleanupOnErr()
		return nil, err
	}
	srv.leaderActive = true
	srv.leaderCtx = baseCtx
	srv.leaderCancel = baseCancel
	srv.selfAddr = cfg.ListenAddr
	srv.store = st
	srv.scheduler = scheduler.New(st, cfg.Strategy)
	srv.scheduler.SetNowFn(srv.now)
	registerTLSCallbacks()
	return srv, nil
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
	if len(cfg.Peers) > 0 {
		cfg.Peers = append([]raft.Peer(nil), cfg.Peers...)
	}
	if len(cfg.PeerDialOpts) > 0 {
		cfg.PeerDialOpts = append([]grpc.DialOption(nil), cfg.PeerDialOpts...)
	}
	if len(cfg.AgentDialOpts) > 0 {
		// 深拷贝切片，防止外部调用方后续修改引发并发数据竞态。
		cfg.AgentDialOpts = append([]grpc.DialOption(nil), cfg.AgentDialOpts...)
	}
	if cfg.TLS != nil {
		copied := *cfg.TLS
		if len(cfg.TLS.AllowedClientOUs) > 0 {
			copied.AllowedClientOUs = append([]string(nil), cfg.TLS.AllowedClientOUs...)
		}
		cfg.TLS = &copied
	}
	if len(cfg.RBAC.BootstrapClusterAdmins) > 0 {
		// 深拷贝启动管理员名单，避免外部修改配置切片引发数据竞态或权限漂移。
		cfg.RBAC.BootstrapClusterAdmins = append([]string(nil), cfg.RBAC.BootstrapClusterAdmins...)
	}
	return cfg
}

func buildPeerDialOpts(cfg Config) ([]grpc.DialOption, error) {
	opts := append([]grpc.DialOption(nil), cfg.PeerDialOpts...)
	if cfg.TLS != nil && cfg.TLS.Enabled() {
		// 传空 targetAddr 使 tls.Config.ServerName 在未显式覆盖时由 gRPC 按各 Peer 的 authority 自动校验 SAN。
		tlsOpt, err := tlsx.NewGRPCDialOption(*cfg.TLS, "")
		if err != nil {
			return nil, fmt.Errorf("controlplane: build raft peer tls dial option: %w", err)
		}
		// 启用 TLS 时将 TLS 凭据置后，防止调用方注入的测试 DialOpts 误降级为明文。
		opts = append(opts, tlsOpt)
		return opts, nil
	}
	if len(opts) == 0 {
		opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
	return opts, nil
}

func resolveSelfAddr(cfg Config) string {
	for _, p := range cfg.Peers {
		if p.ID == cfg.NodeID && p.Address != "" {
			return p.Address
		}
	}
	return cfg.ListenAddr
}

func (s *Server) newGRPCServer() (*grpc.Server, error) {
	if s.cfg.TLS == nil || !s.cfg.TLS.Enabled() {
		return apiv1.NewServer(), nil
	}
	tlsOpt, err := tlsx.NewGRPCServerOption(*s.cfg.TLS)
	if err != nil {
		return nil, fmt.Errorf("controlplane: build server tls option: %w", err)
	}
	unaryAuth, streamAuth := tlsx.NewAuthInterceptors([]tlsx.MethodAuthRule{
		{
			Prefix:     "/provisioner.v1.RaftService/",
			AllowedOUs: []string{tlsx.RoleMaster},
		},
		{
			Prefix:       "/provisioner.v1.AgentControlService/",
			AllowedOUs:   []string{tlsx.RoleAgent, tlsx.RoleMaster},
			VerifyNodeID: extractAgentNodeID,
		},
		{
			Prefix:     "/provisioner.v1.ControlPlaneService/",
			AllowedOUs: []string{tlsx.RoleCLI, tlsx.RoleMaster},
		},
		{
			// 默认拒绝未登记服务前缀的非 master 证书，保持 fail-closed 安全边界。
			Prefix:     "/",
			AllowedOUs: []string{tlsx.RoleMaster},
		},
	})
	return apiv1.NewServer(
		tlsOpt,
		grpc.ChainUnaryInterceptor(unaryAuth),
		grpc.ChainStreamInterceptor(streamAuth),
	), nil
}

func extractAgentNodeID(_ context.Context, req any) (string, bool) {
	switch r := req.(type) {
	case *apiv1.RegisterNodeReq:
		if r == nil {
			return "", false
		}
		return r.NodeID, true
	case *apiv1.HeartbeatReq:
		if r == nil {
			return "", false
		}
		return r.NodeID, true
	case *apiv1.DeregisterNodeReq:
		if r == nil {
			return "", false
		}
		return r.NodeID, true
	default:
		return "", false
	}
}

// RegisterOnGRPC 将控制面全部对外与对 Agent 的 gRPC 服务（及启用 Raft 时的 RaftService）注册到指定 Server 上。
func (s *Server) RegisterOnGRPC(gs *grpc.Server) {
	apiv1.RegisterControlPlaneServiceServer(gs, s)
	apiv1.RegisterAgentControlServiceServer(gs, s)
	if s.raftBackend != nil {
		s.raftBackend.RegisterOnGRPC(gs)
	}
}

// Start 在 cfg.ListenAddr 上创建 TCP 监听器并阻塞运行 gRPC 服务与对账/Raft 循环，直至 ctx 取消或调用 Stop。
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

// ServeListener 在给定监听器上阻塞运行 gRPC 服务：
// 单机模式直接启动对账循环；Raft 模式启动共识节点并仅在当选激活后由 OnLeaderChange 启动对账循环。
// 支持传入真实 TCP listener 或 bufconn listener；当 ctx 取消或调用 Stop() 时收敛退出并返回 nil。
func (s *Server) ServeListener(ctx context.Context, lis net.Listener) error {
	if ctx == nil {
		ctx = context.Background()
	}
	gs, err := s.newGRPCServer()
	if err != nil {
		return err
	}
	// 先完成全部服务注册再写入 s.grpcServer，防止并发 Stop() 调用 gs.Stop() 与 RegisterService 竞态。
	s.RegisterOnGRPC(gs)

	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return errors.New("controlplane server is stopped")
	}
	s.grpcServer = gs
	s.mu.Unlock()

	if s.raftBackend != nil {
		if err := s.raftBackend.Start(ctx); err != nil {
			s.mu.Lock()
			if s.grpcServer == gs {
				s.grpcServer = nil
			}
			s.mu.Unlock()
			return err
		}
	} else {
		s.StartReconciler(ctx)
	}
	// 仅在真正运行服务监听时启动内部 CertReloader 监听（New+Stop 测试不泄露后台 goroutine），
	// 并将其生命周期绑定至本次 ServeListener（与下方 stopReconciler() 对称），
	// 避免监听退出后后台轮询与 SIGHUP 订阅滞留至调用方取消 ctx 或调用 Stop()。
	if s.tlsReloaderOwned && s.tlsReloader != nil {
		watchCtx, cancelWatch := context.WithCancel(ctx)
		defer cancelWatch()
		s.tlsReloader.StartWatch(watchCtx, s.cfg.TLSReloadInterval, true)
	}

	serveDone := make(chan struct{})
	watcherDone := make(chan struct{})
	go func() {
		defer close(watcherDone)
		select {
		case <-ctx.Done():
			if s.raftBackend != nil {
				s.cancelLeaderContext()
				// 立即取消在途 Raft 提议等待，防止失联多数派下停机被 proposeTimeout（5s）拖住。
				s.raftBackend.CancelProposals()
			}
			gs.Stop()
			s.stopReconciler()
		case <-serveDone:
		}
	}()

	err = gs.Serve(lis)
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

// Stop 按确定顺序幂等停止控制面：
// 1. 置 stopped 并取消 leaderCtx/baseCtx，拒绝后续领导权回调与活跃长流；
// 2. 等待 Reconciler 退出；
// 3. 停止 gRPC 服务；
// 4. 等待全部后台异步任务退出；
// 5. 关闭底层 RaftStore / Store。
func (s *Server) Stop() {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return
	}
	s.stopped = true
	baseCancel := s.baseCancel
	leaderCancel := s.leaderCancel
	reconcileCancel := s.reconcileCancel
	reconcileDone := s.reconcileDone
	gs := s.grpcServer
	unregChange := s.tlsUnregChange
	unregError := s.tlsUnregError
	s.tlsUnregChange = nil
	s.tlsUnregError = nil
	s.mu.Unlock()

	// 先在锁外注销 reloader 回调，防止停机并发轮换触发已关闭节点上的 ResetTransportConns。
	if unregChange != nil {
		unregChange()
	}
	if unregError != nil {
		unregError()
	}

	if leaderCancel != nil {
		leaderCancel()
	}
	if reconcileCancel != nil {
		reconcileCancel()
	}
	baseCancel()
	if s.raftBackend != nil {
		// 先打断在途 Raft 提议等待，避免失联多数派下 <-reconcileDone 与 gs.Stop() 长时间阻塞至 proposeTimeout。
		s.raftBackend.CancelProposals()
	}

	if reconcileDone != nil {
		<-reconcileDone
	}
	if gs != nil {
		gs.Stop()
	}
	s.bgWG.Wait()
	// 仅关闭由控制面内部构造的 CertReloader；外部传入的 Reloader 由调用方自行管理生命周期。
	if s.tlsReloaderOwned && s.tlsReloader != nil {
		if err := s.tlsReloader.Close(); err != nil {
			log.Printf("controlplane: close tls cert reloader failed: %v", err)
		}
	}
	if err := s.store.Close(); err != nil {
		log.Printf("controlplane: close store failed: %v", err)
	}
}

// RaftStatus 返回当前控制面节点的 Raft 运行态快照；单机模式返回模拟 Leader 摘要。
func (s *Server) RaftStatus() raft.Status {
	if s.raftBackend != nil {
		return s.raftBackend.RaftStatus()
	}
	nodeID := s.cfg.NodeID
	if nodeID == "" {
		nodeID = "standalone"
	}
	return raft.Status{
		NodeID:     nodeID,
		Role:       raft.RoleLeader,
		Term:       0,
		LeaderID:   nodeID,
		LeaderAddr: s.selfAddr,
	}
}

// GetClusterStatus 返回当前节点视角的 Raft 集群角色、日志进度与成员健康摘要（在 Leader 与 Follower 上均可用）。
func (s *Server) GetClusterStatus(ctx context.Context, _ *apiv1.ClusterStatusReq) (*apiv1.ClusterStatusResp, error) {
	if _, err := s.authorizeRequest(ctx, domain.VerbGet, domain.ResourceNodes, "*", ""); err != nil {
		return nil, err
	}
	return s.buildClusterStatusResp(), nil
}

func (s *Server) onLeaderChange(isLeader bool, term uint64) {
	if isLeader {
		// 先在 s.mu 外读取当前已完成 NoOp 屏障后的全部节点快照，避免持锁访问存储层。
		nodes := s.store.ListNodes()

		s.mu.Lock()
		if s.stopped || term < s.leaderTerm || (s.leaderActive && s.leaderTerm == term) {
			s.mu.Unlock()
			return
		}
		prevCancel := s.leaderCancel
		lCtx, lCancel := context.WithCancel(s.baseCtx)
		electedAt := time.Now().UTC()
		graceDeadline := electedAt.Add(s.cfg.LeaseTTL)
		s.leaderActive = true
		s.leaderTerm = term
		s.leaderCtx = lCtx
		s.leaderCancel = lCancel
		s.leaderElectedAt = electedAt
		s.nodeGrace = make(map[string]time.Time, len(nodes))
		for _, n := range nodes {
			if n.Connectivity != domain.NodeReady {
				continue
			}
			// 若该节点已在当前任期完成过新鲜心跳/注册，不再覆盖为宽限态，确保新租约严格生效。
			if s.nodeRefreshedTerm[n.ID] == term {
				continue
			}
			s.nodeGrace[n.ID] = graceDeadline
		}
		s.mu.Unlock()

		if prevCancel != nil {
			prevCancel()
		}
		s.schedFailMu.Lock()
		s.schedFailedNotified = make(map[string]struct{})
		s.schedFailMu.Unlock()

		log.Printf("controlplane: elected leader (node=%s term=%d grace_until=%s)",
			s.cfg.NodeID, term, graceDeadline.Format(time.RFC3339Nano))
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "LeaderElected",
			ResourceKind: "Cluster",
			ResourceID:   s.cfg.NodeID,
			Message:      fmt.Sprintf("node %s elected leader (term=%d)", s.cfg.NodeID, term),
		})
		// 在 nodeGrace 完成初始化后再启动对账器，确保首轮 reconcileOnce 不会抢跑误判健康节点。
		s.StartReconciler(lCtx)
		return
	}

	s.mu.Lock()
	if s.leaderTerm != 0 && term < s.leaderTerm {
		s.mu.Unlock()
		return
	}
	s.leaderActive = false
	s.leaderElectedAt = time.Time{}
	s.nodeGrace = nil
	if s.nodeRefreshedTerm != nil {
		for id, seenTerm := range s.nodeRefreshedTerm {
			if seenTerm <= term {
				delete(s.nodeRefreshedTerm, id)
			}
		}
	}
	lCancel := s.leaderCancel
	s.leaderCancel = nil
	s.mu.Unlock()

	if lCancel != nil {
		lCancel()
	}
	s.stopReconciler()
	s.clearVolatileCaches()
	log.Printf("controlplane: stepped down from leader (node=%s term=%d)", s.cfg.NodeID, term)
}

func (s *Server) cancelLeaderContext() {
	s.mu.Lock()
	cancel := s.leaderCancel
	s.leaderCancel = nil
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (s *Server) currentLeaderContext() context.Context {
	s.mu.Lock()
	ctx := s.leaderCtx
	s.mu.Unlock()
	if ctx == nil {
		return s.baseCtx
	}
	return ctx
}

// deriveStreamContext 将 RPC 上下文与当前任期 leaderCtx 绑定；
// 节点失联退位时即使客户端未断开也会立即取消流并返回清理函数避免 AfterFunc 泄漏。
func (s *Server) deriveStreamContext(rpcCtx context.Context) (context.Context, context.Context, func()) {
	leaderCtx := s.currentLeaderContext()
	derivedCtx, cancel := context.WithCancel(rpcCtx)
	stopAfter := context.AfterFunc(leaderCtx, cancel)
	return derivedCtx, leaderCtx, func() {
		stopAfter()
		cancel()
	}
}

func (s *Server) requireLeader(ctx context.Context) error {
	if s.raftBackend == nil {
		return nil
	}
	if !s.raftBackend.IsLeader() {
		return s.notLeaderErr(ctx)
	}
	return nil
}

func (s *Server) requireLeaderRead(ctx context.Context) error {
	if s.raftBackend == nil {
		return nil
	}
	if !s.raftBackend.IsLeader() {
		return s.notLeaderErr(ctx)
	}
	if err := s.raftBackend.ReadBarrier(ctx); err != nil {
		if errors.Is(err, raft.ErrNotLeader) {
			return s.notLeaderErrFrom(ctx, err)
		}
		if errors.Is(err, raft.ErrTimeout) {
			return status.Error(codes.DeadlineExceeded, err.Error())
		}
		if errors.Is(err, raft.ErrStopped) {
			return status.Error(codes.Unavailable, err.Error())
		}
		if ctx != nil && ctx.Err() != nil {
			return status.FromContextError(ctx.Err()).Err()
		}
		return status.Error(codes.Unavailable, err.Error())
	}
	return nil
}

func (s *Server) notLeaderErr(ctx context.Context) error {
	if s.raftBackend == nil {
		return status.Error(codes.Unavailable, "raft leader unavailable")
	}
	leaderID, leaderAddr := s.raftBackend.LeaderHint()
	apiv1.AttachLeaderHint(ctx, leaderID, leaderAddr)
	return apiv1.NewNotLeaderError(leaderID, leaderAddr)
}

func (s *Server) notLeaderErrFrom(ctx context.Context, err error) error {
	var nlErr *raft.NotLeaderError
	if errors.As(err, &nlErr) && (nlErr.LeaderAddr != "" || nlErr.LeaderID != "") {
		apiv1.AttachLeaderHint(ctx, nlErr.LeaderID, nlErr.LeaderAddr)
		return apiv1.NewNotLeaderError(nlErr.LeaderID, nlErr.LeaderAddr)
	}
	return s.notLeaderErr(ctx)
}

func (s *Server) markNodeRefreshed(nodeID string) {
	if s.raftBackend == nil {
		return
	}
	curTerm := s.raftBackend.RaftStatus().Term
	s.mu.Lock()
	delete(s.nodeGrace, nodeID)
	if s.nodeRefreshedTerm == nil {
		s.nodeRefreshedTerm = make(map[string]uint64)
	}
	s.nodeRefreshedTerm[nodeID] = curTerm
	s.mu.Unlock()
}

func (s *Server) inNodeGraceWindow(nodeID string, now time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.raftBackend == nil || s.nodeGrace == nil {
		return false
	}
	until, ok := s.nodeGrace[nodeID]
	return ok && now.Before(until)
}

func (s *Server) clearVolatileCaches() {
	s.statsMu.Lock()
	s.latestStats = make(map[string]domain.ContainerStats)
	s.statsMu.Unlock()

	s.seenEventsMu.Lock()
	s.seenEventSet = make(map[string]struct{}, maxSeenAgentEvents)
	s.seenEventOrder = make([]string, maxSeenAgentEvents)
	s.seenEventHead = 0
	s.seenEventsMu.Unlock()

	s.schedFailMu.Lock()
	s.schedFailedNotified = make(map[string]struct{})
	s.schedFailMu.Unlock()

	s.rbacDenyMu.Lock()
	s.rbacDeniedLastAt = make(map[rbacDeniedThrottleKey]time.Time)
	s.rbacDenyMu.Unlock()
}

// CreateContainer 规范化并校验容器规格，按幂等键防重入库后立即触发单容器调度；
// 若命中相同幂等键与规格哈希则直接重放已有记录，若命中已删除墓碑则拒绝复活。
func (s *Server) CreateContainer(ctx context.Context, req *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request must not be nil")
	}
	ns, err := validateExplicitNamespace(req.Namespace)
	if err != nil {
		return nil, err
	}
	if _, err := s.authorizeRequest(ctx, domain.VerbCreate, domain.ResourceContainers, ns, ""); err != nil {
		return nil, err
	}
	// 保留内部幂等分桶前缀（含 "dep:"/"ns:"/"svc:"/"hpa:"/"ds:"/"job:"/"cj:"/"cjslot:"/"sts:"），防止跨资源或跨租户碰撞。
	if isReservedIdempotencyPrefix(req.IdempotencyKey) {
		return nil, status.Error(codes.InvalidArgument, reservedIdempotencyPrefixErrMsg)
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
	// 必须先对原始 spec 执行校验再规范化，防止负数探针 Period/Timeout/阈值被 Normalized() 静默覆写成正数默认值。
	if err := domain.ValidateContainerSpec(spec); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	spec = spec.Normalized()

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
		Namespace:    ns,
		Name:         req.Name,
		Spec:         spec,
		DesiredState: domain.DesiredRunning,
		ActualState:  domain.ActualPending,
	}, req.IdempotencyKey, specHash)
	if err != nil {
		if errors.Is(err, store.ErrCompactFailed) {
			// CreateContainer 已将记录写入 WAL 并提交内存，仅自动快照压缩失败，严禁失败返回以免客户端重试。
			log.Printf("controlplane: auto compact failed after create container %s: %v", created.ID, err)
		} else if errors.Is(err, raft.ErrNotLeader) {
			return nil, s.notLeaderErrFrom(ctx, err)
		} else if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "create container: %v", err)
		} else if errors.Is(err, store.ErrQuotaExceeded) {
			return nil, status.Error(codes.ResourceExhausted, err.Error())
		} else if errors.Is(err, store.ErrIdempotencyConflict) {
			return nil, status.Error(codes.AlreadyExists, err.Error())
		} else if errors.Is(err, store.ErrIdempotencyDeleted) || strings.Contains(err.Error(), "is deleting") {
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		} else {
			return nil, status.Errorf(codes.Internal, "create container: %v", err)
		}
	}
	if replayed {
		return &apiv1.CreateContainerResp{Container: created, Replayed: true}, nil
	}
	s.emitEvent(domain.EventRecord{
		Type:         domain.EventNormal,
		Reason:       "Created",
		ResourceKind: "Container",
		ResourceID:   created.ID,
		Namespace:    created.Namespace,
		Message:      fmt.Sprintf("container %s created (image=%s)", created.ID, spec.Image),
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
			// ScheduleOne 在 ErrCompactFailed 下仍按提交结果返回 scheduled，仅快照压缩失败不应重试或误回滚。
			log.Printf("controlplane: auto compact failed after scheduling container %s: %v", created.ID, schedErr)
			break
		}
		if errors.Is(schedErr, raft.ErrNotLeader) {
			// 容器已提交到 Raft 日志，严禁返回 FailedPrecondition+LeaderHint 诱导无幂等键调用方重定向双建。
			if !req.FailFast {
				return &apiv1.CreateContainerResp{Container: created, Replayed: false}, nil
			}
			return nil, status.Error(codes.Unavailable, "leadership lost after container created; check status before retrying")
		}
		if errors.Is(schedErr, store.ErrVersionConflict) {
			latest, getErr := s.store.GetContainer(created.ID)
			if getErr != nil {
				return nil, status.Errorf(codes.Aborted, "schedule container %s conflict: %v", created.ID, schedErr)
			}
			// 仅在容器已被并发绑定或已脱离 Pending 态时视为调度冲突已解决直接返回；
			// 若仍处 Pending && NodeID==""（如后台对账仅刷新 StatusMessage/Version），继续有界重试以免绕过 FailFast 回滚。
			if latest.NodeID != "" || latest.ActualState != domain.ActualPending {
				if latest.NodeID != "" && isDesiredActiveState(latest.ActualState) {
					s.dispatchAsync(latest)
				}
				// 新容器已入库并推进状态，立即唤醒对账器以免 Service Endpoints 等待 ReconcileInterval。
				s.triggerReconcileAsync()
				return &apiv1.CreateContainerResp{Container: latest, Replayed: false}, nil
			}
			if attempt == maxCASRetries-1 {
				// 达到重试上限仍未调度：回填最新快照（含最新 Version）供后续 FailFast 回滚或 Pending 返回。
				scheduledRec = latest
				scheduled = false
				break
			}
			continue
		}
		return nil, status.Errorf(codes.Internal, "schedule container %s: %v", created.ID, schedErr)
	}

	if !scheduled && req.FailFast {
		// FailFast 失败后执行无墓碑回滚：仅在容器仍处 Pending && NodeID=="" 时删除记录与幂等键，
		// 使容量恢复后调用方可用同一 IdempotencyKey 重试；若期间已被后台调度抢先绑定则直接返回该已调度记录。
		reclaimed, latest, rbErr := s.rollbackFailFastContainer(created.ID, scheduledRec.Version)
		if rbErr != nil {
			if errors.Is(rbErr, raft.ErrNotLeader) {
				// 创建已提交但回滚期间失主，避免返回 LeaderHint 诱导非幂等调用方重复创建。
				return nil, status.Error(codes.Unavailable, "leadership lost while rolling back unscheduled container; check status before retrying")
			}
			return nil, status.Errorf(codes.Internal, "rollback fail-fast container %s: %v", created.ID, rbErr)
		}
		if !reclaimed {
			if latest.NodeID != "" && isDesiredActiveState(latest.ActualState) {
				s.dispatchAsync(latest)
			}
			// 并发调度已接管该容器，唤醒对账器及时刷新 Service Endpoints。
			s.triggerReconcileAsync()
			return &apiv1.CreateContainerResp{Container: latest, Replayed: false}, nil
		}
		s.emitScheduleFailedThrottled(created.Namespace, created.ID, "insufficient capacity (fail-fast rolled back)")
		s.clearScheduleFailed(created.ID)
		return nil, status.Errorf(codes.ResourceExhausted, "insufficient capacity for container %s", created.ID)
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
	} else {
		s.emitScheduleFailedThrottled(created.Namespace, created.ID, scheduledRec.StatusMessage)
	}
	// 创建提交后立即非阻塞唤醒对账器，缩短新工作负载与 Service Endpoints 视图收敛延迟。
	s.triggerReconcileAsync()
	return &apiv1.CreateContainerResp{Container: scheduledRec, Replayed: false}, nil
}

// GetContainer 按 ID 返回容器当前持久化快照。
func (s *Server) GetContainer(ctx context.Context, req *apiv1.GetContainerReq) (*apiv1.ContainerResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	if req == nil || req.ID == "" {
		return nil, status.Error(codes.InvalidArgument, "container id must not be empty")
	}
	rec, err := s.resolveAuthorizedContainer(ctx, domain.VerbGet, domain.ResourceContainers, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}
	return &apiv1.ContainerResp{Container: rec}, nil
}

// ListContainers 按命名空间、节点或双状态条件返回容器列表；未指定命名空间时仅返回调用方授权命名空间。
func (s *Server) ListContainers(ctx context.Context, req *apiv1.ListContainersReq) (*apiv1.ListContainersResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	var filter store.ContainerFilter
	if req != nil {
		filter = store.ContainerFilter{
			NodeID:       req.NodeID,
			DesiredState: req.DesiredState,
			ActualState:  req.ActualState,
		}
		if req.Namespace != "" {
			ns, err := validateExplicitNamespace(req.Namespace)
			if err != nil {
				return nil, err
			}
			if _, err := s.authorizeRequest(ctx, domain.VerbList, domain.ResourceContainers, ns, ""); err != nil {
				return nil, err
			}
			filter.Namespace = ns
			return &apiv1.ListContainersResp{Containers: s.store.ListContainers(filter)}, nil
		}
	}
	p, bypass, err := s.resolvePrincipalForList(ctx)
	if err != nil {
		return nil, err
	}
	if bypass {
		return &apiv1.ListContainersResp{Containers: s.store.ListContainers(filter)}, nil
	}
	allNS, allowedNS := s.allowedNamespacesFor(p, domain.VerbList, domain.ResourceContainers)
	if !allNS && len(allowedNS) == 0 {
		s.emitRBACDenied(p, domain.VerbList, domain.ResourceContainers, "*", "", "no accessible namespaces")
		return nil, status.Error(codes.PermissionDenied, "permission denied: no accessible namespaces")
	}
	all := s.store.ListContainers(filter)
	if allNS {
		return &apiv1.ListContainersResp{Containers: all}, nil
	}
	filtered := make([]domain.ContainerRecord, 0, len(all))
	for _, c := range all {
		if _, ok := allowedNS[domain.NormalizeNamespace(c.Namespace)]; ok {
			filtered = append(filtered, c)
		}
	}
	return &apiv1.ListContainersResp{Containers: filtered}, nil
}

// StopContainer 将容器期望态置为 DesiredStopped：
// 未绑定节点的 Pending 容器直接保留 Pending；已调度/运行中容器转为 ActualStopping，
// 通过异步 best-effort Stop RPC 与后续心跳省略 DesiredAssignments 驱动 Agent 优雅停机并释放 CPU/内存/端口（保留 DiskMB）。
func (s *Server) StopContainer(ctx context.Context, req *apiv1.StopContainerReq) (*apiv1.ContainerResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || req.ID == "" {
		return nil, status.Error(codes.InvalidArgument, "container id must not be empty")
	}
	if _, err := s.resolveAuthorizedContainer(ctx, domain.VerbUpdate, domain.ResourceContainers, req.Namespace, req.ID); err != nil {
		return nil, err
	}
	var shouldPushStop bool
	var stopMsg string
	updated, changed, err := s.updateContainerCAS(req.ID, func(c *domain.ContainerRecord) error {
		shouldPushStop = false
		stopMsg = ""
		if c.DesiredState == domain.DesiredDeleted {
			return fmt.Errorf("%w: container %s is deleted", errPrecondition, c.ID)
		}
		if c.ActualState == domain.ActualPending && c.NodeID == "" {
			if c.DesiredState == domain.DesiredStopped && c.StatusMessage == "" && !c.Ready && c.ProbeMessage == "" {
				return errNoOp
			}
			c.DesiredState = domain.DesiredStopped
			c.StatusMessage = ""
			c.Ready = false
			c.ProbeMessage = ""
			stopMsg = "pending container stopped"
			return nil
		}
		if c.ActualState == domain.ActualStopped || c.ActualState == domain.ActualFailed {
			if c.DesiredState == domain.DesiredStopped && !c.Ready {
				return errNoOp
			}
			c.DesiredState = domain.DesiredStopped
			c.Ready = false
			stopMsg = "container marked stopped"
			return nil
		}
		c.DesiredState = domain.DesiredStopped
		c.Ready = false
		if domain.CanTransitionActual(c.ActualState, domain.ActualStopping) {
			c.ActualState = domain.ActualStopping
		}
		shouldPushStop = true
		stopMsg = "container stop requested"
		return nil
	})
	if err != nil {
		return nil, s.mapMutationErr(ctx, err, "stop container", req.ID)
	}
	if changed {
		s.clearScheduleFailed(updated.ID)
		s.evictContainerStats(updated.ID)
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "Stopped",
			ResourceKind: "Container",
			ResourceID:   updated.ID,
			Namespace:    updated.Namespace,
			NodeID:       updated.NodeID,
			Epoch:        updated.PlacementEpoch,
			Message:      stopMsg,
		})
	}
	if (changed && shouldPushStop) || (!changed && updated.ActualState == domain.ActualStopping && updated.NodeID != "") {
		s.stopAsync(updated, req.GracePeriodSec, false)
	}
	if changed {
		// 停机后容器已离开 Ready，立即唤醒对账器将旧后端移出 Service ReadyAddresses。
		s.triggerReconcileAsync()
	}
	return &apiv1.ContainerResp{Container: updated}, nil
}

// StartContainer 唤醒已停止或已失败容器（重置 RestartCount 并清除 StatusMessage），
// 随后调用调度器重新分配：原节点容量不足、排空或失联时会自动迁移至其他 Ready 节点并递增 PlacementEpoch。
func (s *Server) StartContainer(ctx context.Context, req *apiv1.StartContainerReq) (*apiv1.ContainerResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || req.ID == "" {
		return nil, status.Error(codes.InvalidArgument, "container id must not be empty")
	}
	if _, err := s.resolveAuthorizedContainer(ctx, domain.VerbUpdate, domain.ResourceContainers, req.Namespace, req.ID); err != nil {
		return nil, err
	}
	cur, startChanged, err := s.updateContainerCAS(req.ID, func(c *domain.ContainerRecord) error {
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
			!c.Ready &&
			c.ProbeMessage == "" &&
			isDesiredActiveState(c.ActualState) {
			return errNoOp
		}
		c.DesiredState = domain.DesiredRunning
		c.RestartCount = 0
		c.StatusMessage = ""
		c.Ready = false
		c.ProbeMessage = ""
		return nil
	})
	if err != nil {
		return nil, s.mapMutationErr(ctx, err, "start container", req.ID)
	}

	var (
		scheduledRec domain.ContainerRecord
		scheduled    bool
		schedErr     error
	)
	// 对 ScheduleOne 的 ErrVersionConflict 做有界重试，避免并发心跳或短暂状态变更导致吞错返回旧 Epoch。
	for i := 0; i < maxCASRetries; i++ {
		scheduledRec, scheduled, schedErr = s.scheduleOneSerialized(req.ID)
		if schedErr == nil {
			break
		}
		if errors.Is(schedErr, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after start-scheduling container %s: %v", req.ID, schedErr)
			break
		}
		if errors.Is(schedErr, raft.ErrNotLeader) {
			return nil, s.notLeaderErrFrom(ctx, schedErr)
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
		// 唤醒对账器同步最新调度节点/状态至 Service Endpoints。
		s.triggerReconcileAsync()
		return &apiv1.ContainerResp{Container: scheduledRec}, nil
	}

	// 集群临时满载（schedErr==nil 或仅 ErrCompactFailed 已提交）时，将仍处 Stopped/Failed 的 DesiredRunning
	// 容器推进为 ActualPending 并清空 NodeID 以释放原节点保留的 DiskMB，使 Reconciler.SchedulePending
	// 在资源恢复后能够自动延迟调度唤醒，避免容器永久滞留在 {DesiredRunning, ActualStopped/Failed}。
	parked, parkedChanged, parkErr := s.updateContainerCAS(req.ID, func(c *domain.ContainerRecord) error {
		if c.DesiredState != domain.DesiredRunning ||
			(c.ActualState != domain.ActualStopped && c.ActualState != domain.ActualFailed) {
			return errNoOp
		}
		// 防御性保留带卷容器的固定节点，避免停泊回 Pending 清空 NodeID 后失去卷归属约束。
		if len(c.Spec.Volumes) > 0 && c.PinnedNodeID == "" && c.NodeID != "" {
			c.PinnedNodeID = c.NodeID
		}
		c.ActualState = domain.ActualPending
		c.NodeID = ""
		c.AssignedPorts = nil
		c.IPAddress = ""
		c.Pid = 0
		c.ExitCode = 0
		c.Ready = false
		c.ProbeMessage = ""
		// 透传调度器给出的固定节点不可用原因，避免将其覆盖为笼统的 "insufficient capacity"。
		if scheduledRec.StatusMessage != "" {
			c.StatusMessage = scheduledRec.StatusMessage
		} else {
			c.StatusMessage = "insufficient capacity"
		}
		return nil
	})
	if parkErr != nil {
		return nil, s.mapMutationErr(ctx, parkErr, "park container pending", req.ID)
	}
	if parkedChanged {
		s.evictContainerStats(req.ID)
		s.emitScheduleFailedThrottled(parked.Namespace, req.ID, parked.StatusMessage)
	}
	if startChanged || parkedChanged {
		// 唤醒态或停泊回 Pending 变更后立即触发对账，确保调度与 Endpoints 一致收敛。
		s.triggerReconcileAsync()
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
func (s *Server) DeleteContainer(ctx context.Context, req *apiv1.DeleteContainerReq) (*apiv1.ContainerResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || req.ID == "" {
		return nil, status.Error(codes.InvalidArgument, "container id must not be empty")
	}
	if _, err := s.resolveAuthorizedContainer(ctx, domain.VerbDelete, domain.ResourceContainers, req.Namespace, req.ID); err != nil {
		return nil, err
	}
	updated, delChanged, err := s.updateContainerCAS(req.ID, func(c *domain.ContainerRecord) error {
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
		return nil, s.mapMutationErr(ctx, err, "delete container", req.ID)
	}
	s.evictContainerStats(updated.ID)
	s.clearScheduleFailed(updated.ID)

	if s.canFinalizeImmediately(updated.NodeID) && !s.isStatefulSetFenced(updated) {
		if err := s.finalizeDeleteCAS(updated.ID); err != nil {
			if errors.Is(err, raft.ErrNotLeader) {
				return nil, s.notLeaderErrFrom(ctx, err)
			}
			return nil, status.Errorf(codes.Internal, "finalize delete container %s: %v", updated.ID, err)
		}
		updated.DesiredState = domain.DesiredDeleted
		updated.ActualState = domain.ActualStopped
		updated.AssignedPorts = nil
		updated.IPAddress = ""
		// 立即终结删除后唤醒对账器从 Endpoints 移除该容器。
		s.triggerReconcileAsync()
		return &apiv1.ContainerResp{Container: updated}, nil
	}

	s.stopAsync(updated, 0, true)
	if delChanged {
		// DesiredDeleted 必须在等待 Agent 停机前即刻从 ReadyAddresses 摘流，避免删除过渡期流量误入。
		s.triggerReconcileAsync()
	}
	return &apiv1.ContainerResp{Container: updated}, nil
}

// StreamContainerLogs 校验容器已分配到节点后，透明代理转发对应 NodeAgentService.StreamLogs 输出流。
func (s *Server) StreamContainerLogs(req *apiv1.StreamLogsReq, stream apiv1.ControlPlaneService_StreamContainerLogsServer) error {
	rpcCtx := stream.Context()
	if err := s.requireLeaderRead(rpcCtx); err != nil {
		return err
	}
	if req == nil || req.ContainerID == "" {
		return status.Error(codes.InvalidArgument, "container_id must not be empty")
	}
	c, err := s.resolveAuthorizedContainer(rpcCtx, domain.VerbLogs, domain.ResourceContainersLogs, req.Namespace, req.ContainerID)
	if err != nil {
		return err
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

	ctx, leaderCtx, cleanup := s.deriveStreamContext(rpcCtx)
	defer cleanup()

	dialOpts, err := s.agentDialOpts(node.Address)
	if err != nil {
		return status.Errorf(codes.Internal, "build agent dial options for node %s: %v", node.ID, err)
	}
	conn, err := apiv1.Dial(ctx, node.Address, dialOpts...)
	if err != nil {
		if leaderCtx.Err() != nil && rpcCtx.Err() == nil {
			return s.notLeaderErr(rpcCtx)
		}
		return status.Errorf(codes.Unavailable, "dial node %s (%s): %v", node.ID, node.Address, err)
	}
	defer conn.Close()

	agentClient := apiv1.NewNodeAgentServiceClient(conn)
	agentStream, err := agentClient.StreamLogs(ctx, req)
	if err != nil {
		if leaderCtx.Err() != nil && rpcCtx.Err() == nil {
			return s.notLeaderErr(rpcCtx)
		}
		return err
	}
	for {
		entry, recvErr := agentStream.Recv()
		if errors.Is(recvErr, io.EOF) {
			return nil
		}
		if recvErr != nil {
			if leaderCtx.Err() != nil && rpcCtx.Err() == nil {
				return s.notLeaderErr(rpcCtx)
			}
			if rpcCtx.Err() != nil {
				return status.FromContextError(rpcCtx.Err()).Err()
			}
			return recvErr
		}
		if err := stream.Send(entry); err != nil {
			return err
		}
	}
}

// ListNodes 返回集群全部节点记录。
func (s *Server) ListNodes(ctx context.Context, _ *apiv1.ListNodesReq) (*apiv1.ListNodesResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	if _, err := s.authorizeRequest(ctx, domain.VerbList, domain.ResourceNodes, "*", ""); err != nil {
		return nil, err
	}
	return &apiv1.ListNodesResp{Nodes: s.store.ListNodes()}, nil
}

// DrainNode 将目标节点标记为排空（不再接收新调度）；当 Evict=true 时释放其上活跃的 DesiredRunning 容器并触发重调度。
func (s *Server) DrainNode(ctx context.Context, req *apiv1.DrainNodeReq) (*apiv1.NodeResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || req.NodeID == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id must not be empty")
	}
	if _, err := s.authorizeRequest(ctx, domain.VerbDrain, domain.ResourceNodes, "*", req.NodeID); err != nil {
		return nil, err
	}
	node, changed, err := s.updateNodeCAS(ctx, req.NodeID, func(n *domain.NodeRecord) error {
		if n.Draining {
			return errNoOp
		}
		n.Draining = true
		return nil
	})
	if err != nil {
		return nil, s.mapMutationErr(ctx, err, "drain node", req.NodeID)
	}
	if changed {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "NodeDrained",
			ResourceKind: "Node",
			ResourceID:   req.NodeID,
			NodeID:       req.NodeID,
			Message:      fmt.Sprintf("node %s drained (evict=%v)", req.NodeID, req.Evict),
		})
	}
	if req.Evict {
		// 节点仍处于 Ready，仅驱逐 DesiredRunning 容器；DesiredDeleted 容器继续等待 Agent 清理确认。
		s.releaseNodeContainers(req.NodeID, "node drained", false)
		s.schedulePendingBestEffort()
		if latest, getErr := s.store.GetNode(req.NodeID); getErr == nil {
			node = latest
		}
	}
	if changed || req.Evict {
		// 排空或驱逐可能释放容器并变更节点归属，立即唤醒对账器刷新 Endpoints 与后续调度。
		s.triggerReconcileAsync()
	}
	return &apiv1.NodeResp{Node: node}, nil
}

// UncordonNode 解除节点排空标记并主动唤醒等待中的 Pending 容器。
func (s *Server) UncordonNode(ctx context.Context, req *apiv1.UncordonNodeReq) (*apiv1.NodeResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || req.NodeID == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id must not be empty")
	}
	if _, err := s.authorizeRequest(ctx, domain.VerbDrain, domain.ResourceNodes, "*", req.NodeID); err != nil {
		return nil, err
	}
	node, changed, err := s.updateNodeCAS(ctx, req.NodeID, func(n *domain.NodeRecord) error {
		if !n.Draining {
			return errNoOp
		}
		n.Draining = false
		return nil
	})
	if err != nil {
		return nil, s.mapMutationErr(ctx, err, "uncordon node", req.NodeID)
	}
	if changed {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "NodeUncordoned",
			ResourceKind: "Node",
			ResourceID:   req.NodeID,
			NodeID:       req.NodeID,
			Message:      fmt.Sprintf("node %s uncordoned", req.NodeID),
		})
	}
	s.schedulePendingBestEffort()
	if changed {
		// 节点恢复可调度后立即唤醒对账器，加速 Pending 容器调度与 Endpoints 补齐。
		s.triggerReconcileAsync()
	}
	return &apiv1.NodeResp{Node: node}, nil
}

// SnapshotNodes 返回本地状态机视图下的全部节点记录副本，不触发 Raft 线性一致读屏障。
// 供进程内只读 Web UI 与 Prometheus 指标在 Follower 节点上展示已复制状态；对外 gRPC ListNodes 仍严格走 requireLeaderRead。
func (s *Server) SnapshotNodes() []domain.NodeRecord {
	return s.store.ListNodes()
}

// SnapshotContainers 返回本地状态机视图下的全部容器记录副本，不触发 Raft 线性一致读屏障。
// 供进程内只读 Web UI 与 Prometheus 指标在 Follower 节点上展示已复制状态；对外 gRPC ListContainers 仍严格走 requireLeaderRead。
func (s *Server) SnapshotContainers() []domain.ContainerRecord {
	return s.store.ListContainers(store.ContainerFilter{})
}

// SnapshotEvents 按过滤条件与游标窗口返回集群事件快照副本（默认尾部最新窗口，SinceSeq>0 时为前向游标）。
// 因 *Server 直接实现 gRPC ControlPlaneServiceServer.ListEvents，进程内只读辅助方法命名为 SnapshotEvents，
// 与 SnapshotStats 保持对称命名避免 Go 方法名冲突。
func (s *Server) SnapshotEvents(filter store.EventFilter) []domain.EventRecord {
	return s.store.ListEvents(filter)
}

// SubscribeEvents 注册实时事件订阅通道，供 Web UI SSE 等进程内只读视图无轮询消费。
func (s *Server) SubscribeEvents(bufSize int) (<-chan domain.EventRecord, func()) {
	return s.store.SubscribeEvents(bufSize)
}

// SnapshotStats 返回当前内存态容器资源指标缓存的只读深拷贝快照。
func (s *Server) SnapshotStats() map[string]domain.ContainerStats {
	s.statsMu.RLock()
	defer s.statsMu.RUnlock()
	out := make(map[string]domain.ContainerStats, len(s.latestStats))
	for id, st := range s.latestStats {
		out[id] = st
	}
	return out
}

// ListEvents 处理 ControlPlaneService.ListEvents 集群事件查询请求；未指定命名空间时严格过滤至调用方授权命名空间。
func (s *Server) ListEvents(ctx context.Context, req *apiv1.ListEventsReq) (*apiv1.ListEventsResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	var filter store.EventFilter
	if req != nil {
		filter = store.EventFilter{
			ResourceKind: req.ResourceKind,
			ResourceID:   req.ResourceID,
			NodeID:       req.NodeID,
			Reason:       req.Reason,
			SinceSeq:     req.SinceSeq,
			Limit:        req.Limit,
		}
		if req.Namespace != "" {
			ns, err := validateExplicitNamespace(req.Namespace)
			if err != nil {
				return nil, err
			}
			if _, err := s.authorizeRequest(ctx, domain.VerbList, domain.ResourceEvents, ns, ""); err != nil {
				return nil, err
			}
			filter.Namespace = ns
			return &apiv1.ListEventsResp{Events: s.store.ListEvents(filter)}, nil
		}
	}
	p, bypass, err := s.resolvePrincipalForList(ctx)
	if err != nil {
		return nil, err
	}
	if bypass {
		return &apiv1.ListEventsResp{Events: s.store.ListEvents(filter)}, nil
	}
	allNS, allowedNS := s.allowedNamespacesFor(p, domain.VerbList, domain.ResourceEvents)
	if !allNS && len(allowedNS) == 0 {
		s.emitRBACDenied(p, domain.VerbList, domain.ResourceEvents, "*", "", "no accessible namespaces")
		return nil, status.Error(codes.PermissionDenied, "permission denied: no accessible namespaces")
	}
	if allNS {
		return &apiv1.ListEventsResp{Events: s.store.ListEvents(filter)}, nil
	}
	return &apiv1.ListEventsResp{Events: s.listEventsInAllowedNamespaces(filter, allowedNS)}, nil
}

// StreamEvents 实现 ControlPlaneService.StreamEvents 服务端流式事件推送。
// 必须先调用 SubscribeEvents(128) 再读取历史事件，配合 lastSentSeq 单调去重闭合回放与实时窗口之间的竞态缝隙：
//   - SinceSeq > 0：无遗漏地循环分页回放 Seq > SinceSeq 的全部历史事件后再推送实时增量（忽略 Limit，防止截断产生 Seq 缺口）；
//   - SinceSeq == 0 && Limit > 0：Limit 仅作用于此处初始尾部窗口，回放最新 Limit 条匹配事件后再推送实时增量；
//   - SinceSeq == 0 && Limit == 0：仅推送订阅建立后的实时事件。
func (s *Server) StreamEvents(req *apiv1.ListEventsReq, stream apiv1.ControlPlaneService_StreamEventsServer) error {
	rpcCtx := stream.Context()
	if err := s.requireLeaderRead(rpcCtx); err != nil {
		return err
	}
	var (
		filter    store.EventFilter
		bypass    = true
		allNS     = true
		allowedNS map[string]struct{}
	)
	if req != nil {
		filter = store.EventFilter{
			ResourceKind: req.ResourceKind,
			ResourceID:   req.ResourceID,
			NodeID:       req.NodeID,
			Reason:       req.Reason,
			SinceSeq:     req.SinceSeq,
			Limit:        req.Limit,
		}
		if req.Namespace != "" {
			ns, err := validateExplicitNamespace(req.Namespace)
			if err != nil {
				return err
			}
			if _, err := s.authorizeRequest(rpcCtx, domain.VerbList, domain.ResourceEvents, ns, ""); err != nil {
				return err
			}
			filter.Namespace = ns
		}
	}
	if filter.Namespace == "" {
		p, isBypass, err := s.resolvePrincipalForList(rpcCtx)
		if err != nil {
			return err
		}
		bypass = isBypass
		if !bypass {
			allNS, allowedNS = s.allowedNamespacesFor(p, domain.VerbList, domain.ResourceEvents)
			if !allNS && len(allowedNS) == 0 {
				s.emitRBACDenied(p, domain.VerbList, domain.ResourceEvents, "*", "", "no accessible namespaces")
				return status.Error(codes.PermissionDenied, "permission denied: no accessible namespaces")
			}
		}
	}

	ctx, leaderCtx, cleanup := s.deriveStreamContext(rpcCtx)
	defer cleanup()
	// 先订阅再读历史，确保在历史查询期间提交的事件也能通过 live channel 补齐而不丢事件。
	subCh, unsubscribe := s.store.SubscribeEvents(eventStreamBufSize)
	defer unsubscribe()

	var lastSentSeq uint64
	if filter.SinceSeq > 0 {
		lastSentSeq = filter.SinceSeq
		// SinceSeq > 0 语义为从游标处前向无缺口追平至实时流：统一按最大页大小循环前向回放，
		// 避免传入较小 Limit（或历史超过默认 200 条）时在回放截断点与实时事件之间产生静默 Seq 断档；
		// Req.Limit 仅作用于 SinceSeq == 0 的初始尾部窗口。
		cursor := filter.SinceSeq
		for {
			pageFilter := filter
			pageFilter.SinceSeq = cursor
			pageFilter.Limit = eventReplayPageSize
			history := s.store.ListEvents(pageFilter)
			if len(history) == 0 {
				break
			}
			for i := range history {
				if ctx.Err() != nil {
					if leaderCtx.Err() != nil && rpcCtx.Err() == nil {
						return s.notLeaderErr(rpcCtx)
					}
					return status.FromContextError(ctx.Err()).Err()
				}
				ev := history[i]
				// 即使该事件因跨租户过滤被跳过，仍须推进游标与去重水位以免死循环回放。
				lastSentSeq = ev.Seq
				cursor = ev.Seq
				if !allowedEventForPrincipal(ev, bypass, allNS, allowedNS) {
					continue
				}
				if err := stream.Send(&ev); err != nil {
					return err
				}
			}
			if len(history) < eventReplayPageSize {
				break
			}
		}
	} else if filter.Limit > 0 {
		var history []domain.EventRecord
		if filter.Namespace == "" && !bypass && !allNS {
			history = s.listEventsInAllowedNamespaces(filter, allowedNS)
		} else {
			history = s.store.ListEvents(filter)
		}
		for i := range history {
			if ctx.Err() != nil {
				if leaderCtx.Err() != nil && rpcCtx.Err() == nil {
					return s.notLeaderErr(rpcCtx)
				}
				return status.FromContextError(ctx.Err()).Err()
			}
			ev := history[i]
			if err := stream.Send(&ev); err != nil {
				return err
			}
			lastSentSeq = ev.Seq
		}
	}

	for {
		select {
		case <-ctx.Done():
			if leaderCtx.Err() != nil && rpcCtx.Err() == nil {
				return s.notLeaderErr(rpcCtx)
			}
			return status.FromContextError(ctx.Err()).Err()
		case ev, ok := <-subCh:
			if !ok {
				if leaderCtx.Err() != nil && rpcCtx.Err() == nil {
					return s.notLeaderErr(rpcCtx)
				}
				return nil
			}
			if ev.Seq <= lastSentSeq || !matchEventFilter(ev, filter) || !allowedEventForPrincipal(ev, bypass, allNS, allowedNS) {
				continue
			}
			if err := stream.Send(&ev); err != nil {
				return err
			}
			lastSentSeq = ev.Seq
		}
	}
}

// GetContainerStats 从内存态指标缓存中过滤并返回容器实时资源占用（按 ContainerID 升序排列）。
func (s *Server) GetContainerStats(ctx context.Context, req *apiv1.GetContainerStatsReq) (*apiv1.GetContainerStatsResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	var (
		filterNS  string
		bypass    = true
		allNS     = true
		allowedNS map[string]struct{}
	)
	if req != nil && req.Namespace != "" {
		var err error
		filterNS, err = validateExplicitNamespace(req.Namespace)
		if err != nil {
			return nil, err
		}
		if _, err := s.authorizeRequest(ctx, domain.VerbList, domain.ResourceStats, filterNS, ""); err != nil {
			return nil, err
		}
	} else {
		p, isBypass, err := s.resolvePrincipalForList(ctx)
		if err != nil {
			return nil, err
		}
		bypass = isBypass
		if !bypass {
			allNS, allowedNS = s.allowedNamespacesFor(p, domain.VerbList, domain.ResourceStats)
			if !allNS && len(allowedNS) == 0 {
				s.emitRBACDenied(p, domain.VerbList, domain.ResourceStats, "*", "", "no accessible namespaces")
				return nil, status.Error(codes.PermissionDenied, "permission denied: no accessible namespaces")
			}
		}
	}
	snapshot := s.SnapshotStats()
	out := make([]domain.ContainerStats, 0, len(snapshot))
	for _, st := range snapshot {
		if req != nil {
			if req.ContainerID != "" && st.ContainerID != req.ContainerID {
				continue
			}
			if req.NodeID != "" && st.NodeID != req.NodeID {
				continue
			}
		}
		if filterNS != "" || (!bypass && !allNS) {
			// 按容器持久化记录解析归属命名空间；记录已消失时 fail-closed 跳过以防残留指标跨租户泄漏。
			c, err := s.store.GetContainer(st.ContainerID)
			if err != nil {
				continue
			}
			cNS := domain.NormalizeNamespace(c.Namespace)
			if filterNS != "" && cNS != filterNS {
				continue
			}
			if !bypass && !allNS {
				if _, ok := allowedNS[cNS]; !ok {
					continue
				}
			}
		}
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ContainerID < out[j].ContainerID
	})
	return &apiv1.GetContainerStatsResp{Stats: out}, nil
}

// ExecContainer 透明双向代理 ControlPlane -> NodeAgent 的流式 Exec 会话。
// 握手首帧必须包含非空 Init(ContainerID, Command)；仅允许接入处于 ActualRunning 且所在节点 NodeReady 的容器。
// 退出时始终取消 proxyCtx 并关闭上游连接，防止客户端早退导致节点侧子进程或代理协程悬挂。
func (s *Server) ExecContainer(stream apiv1.ControlPlaneService_ExecContainerServer) error {
	rpcCtx := stream.Context()
	if err := s.requireLeaderRead(rpcCtx); err != nil {
		return err
	}
	first, err := stream.Recv()
	if err != nil {
		if ctxErr := rpcCtx.Err(); ctxErr != nil {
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

	ctrID := first.Init.ContainerID
	// 必须在拨号 Agent 之前完成基于目标容器真实命名空间的 exec 鉴权，防止跨租户执行命令。
	c, err := s.resolveAuthorizedContainer(rpcCtx, domain.VerbExec, domain.ResourceContainersExec, first.Init.Namespace, ctrID)
	if err != nil {
		return err
	}
	if c.NodeID == "" {
		return status.Errorf(codes.FailedPrecondition, "container %s is not assigned to any node", ctrID)
	}
	if c.ActualState != domain.ActualRunning {
		return status.Errorf(codes.FailedPrecondition, "container %s is not running (state=%s)", ctrID, c.ActualState)
	}
	node, err := s.store.GetNode(c.NodeID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return status.Errorf(codes.FailedPrecondition, "node %s for container %s not found", c.NodeID, ctrID)
		}
		return status.Errorf(codes.Internal, "get node %s: %v", c.NodeID, err)
	}
	if node.Connectivity != domain.NodeReady {
		return status.Errorf(codes.Unavailable, "node %s is not ready (connectivity=%s)", node.ID, node.Connectivity)
	}
	if node.Address == "" {
		return status.Errorf(codes.FailedPrecondition, "node %s has empty address", node.ID)
	}

	baseStreamCtx, leaderCtx, cleanupLeader := s.deriveStreamContext(rpcCtx)
	defer cleanupLeader()
	proxyCtx, cancelProxy := context.WithCancel(baseStreamCtx)
	defer cancelProxy()

	dialOpts, err := s.agentDialOpts(node.Address)
	if err != nil {
		return status.Errorf(codes.Internal, "build agent dial options for node %s: %v", node.ID, err)
	}
	conn, err := apiv1.Dial(proxyCtx, node.Address, dialOpts...)
	if err != nil {
		if leaderCtx.Err() != nil && rpcCtx.Err() == nil {
			return s.notLeaderErr(rpcCtx)
		}
		return status.Errorf(codes.Unavailable, "dial node %s (%s): %v", node.ID, node.Address, err)
	}
	defer conn.Close()

	agentClient := apiv1.NewNodeAgentServiceClient(conn)
	agentStream, err := agentClient.Exec(proxyCtx)
	if err != nil {
		if leaderCtx.Err() != nil && rpcCtx.Err() == nil {
			return s.notLeaderErr(rpcCtx)
		}
		if ctxErr := rpcCtx.Err(); ctxErr != nil {
			return status.FromContextError(ctxErr).Err()
		}
		return err
	}

	// 先在当前协程完成首帧转发与可选半关闭，再启动单写者转发协程，确保 agentStream.Send/CloseSend 无并发调用。
	if err := agentStream.Send(first); err != nil {
		if leaderCtx.Err() != nil && rpcCtx.Err() == nil {
			return s.notLeaderErr(rpcCtx)
		}
		if ctxErr := rpcCtx.Err(); ctxErr != nil {
			return status.FromContextError(ctxErr).Err()
		}
		return err
	}

	clientErrCh := make(chan error, 1)
	if first.CloseStdin {
		_ = agentStream.CloseSend()
	} else {
		// 不在 handler 返回前阻塞等待该协程：远端命令结束时客户端可能仍挂在 Send 侧，
		// gRPC 在 handler 返回后会自动中止挂起的 stream.Recv()，避免代理双向死锁。
		go func() {
			for {
				frame, recvErr := stream.Recv()
				if errors.Is(recvErr, io.EOF) {
					_ = agentStream.CloseSend()
					return
				}
				if recvErr != nil {
					clientErrCh <- recvErr
					cancelProxy()
					return
				}
				if sendErr := agentStream.Send(frame); sendErr != nil {
					return
				}
			}
		}()
	}

	for {
		frame, recvErr := agentStream.Recv()
		if errors.Is(recvErr, io.EOF) {
			return nil
		}
		if recvErr != nil {
			if leaderCtx.Err() != nil && rpcCtx.Err() == nil {
				return s.notLeaderErr(rpcCtx)
			}
			if ctxErr := rpcCtx.Err(); ctxErr != nil {
				return status.FromContextError(ctxErr).Err()
			}
			select {
			case clientErr := <-clientErrCh:
				return clientErr
			default:
			}
			if proxyCtx.Err() != nil {
				return status.FromContextError(proxyCtx.Err()).Err()
			}
			return recvErr
		}
		if sendErr := stream.Send(frame); sendErr != nil {
			cancelProxy()
			if leaderCtx.Err() != nil && rpcCtx.Err() == nil {
				return s.notLeaderErr(rpcCtx)
			}
			if ctxErr := rpcCtx.Err(); ctxErr != nil {
				return status.FromContextError(ctxErr).Err()
			}
			return sendErr
		}
	}
}

// RegisterNode 注册新节点或更新既有节点元信息与租约。
// 节点重启或网络抖动重连重新注册时，必须保留既有的 Allocated、AllocatedPorts 与人工排空标记 Draining，
// 防止账本清零引发超卖或误取消运维维护态。
func (s *Server) RegisterNode(ctx context.Context, req *apiv1.RegisterNodeReq) (*apiv1.RegisterNodeResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || req.NodeID == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id must not be empty")
	}
	// 持 registerMu 串行化“查改/首次创建”路径并在此后采集时间，防止并发首次注册互相覆盖账本/Draining，
	// 也避免较早排队的请求以过期时间戳回写 LastHeartbeat/LeaseExpiresAt。
	s.registerMu.Lock()
	defer s.registerMu.Unlock()

	now := time.Now().UTC()
	leaseExp := now.Add(s.cfg.LeaseTTL)

	var prevConnectivity domain.NodeConnectivity
	node, _, err := s.updateNodeCAS(ctx, req.NodeID, func(n *domain.NodeRecord) error {
		prevConnectivity = n.Connectivity
		n.Address = req.Address
		n.Capacity = req.Capacity
		n.PortRangeStart = req.PortRangeStart
		n.PortRangeEnd = req.PortRangeEnd
		n.Labels = cloneStringMap(req.Labels)
		// 显式保留控制面持久化的节点污点，防止节点重启或重连注册清空运维设置的 Taints。
		n.Taints = domain.CloneTaints(n.Taints)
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
			} else if errors.Is(upsertErr, raft.ErrNotLeader) {
				return nil, s.notLeaderErrFrom(ctx, upsertErr)
			} else {
				return nil, status.Errorf(codes.Internal, "register node %s: %v", req.NodeID, upsertErr)
			}
		}
		s.markNodeRefreshed(req.NodeID)
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "NodeRegistered",
			ResourceKind: "Node",
			ResourceID:   req.NodeID,
			NodeID:       req.NodeID,
			Message:      fmt.Sprintf("node %s registered (addr=%s)", req.NodeID, req.Address),
		})
	} else if err != nil {
		return nil, s.mapMutationErr(ctx, err, "register node", req.NodeID)
	} else {
		s.markNodeRefreshed(req.NodeID)
		// 仅当本次注册确实将节点从 NodeUnreachable 恢复至 NodeReady 时才发 NodeRecovered，
		// 避免时间戳落后的并发 RegisterNode 在状态机保留失联态后误报恢复事件。
		if prevConnectivity == domain.NodeUnreachable && node.Connectivity == domain.NodeReady {
			s.emitEvent(domain.EventRecord{
				Type:         domain.EventNormal,
				Reason:       "NodeRecovered",
				ResourceKind: "Node",
				ResourceID:   req.NodeID,
				NodeID:       req.NodeID,
				Message:      fmt.Sprintf("node %s recovered via register", req.NodeID),
			})
		} else if prevConnectivity == domain.NodeOffline {
			s.emitEvent(domain.EventRecord{
				Type:         domain.EventNormal,
				Reason:       "NodeRegistered",
				ResourceKind: "Node",
				ResourceID:   req.NodeID,
				NodeID:       req.NodeID,
				Message:      fmt.Sprintf("node %s re-registered from offline", req.NodeID),
			})
		}
	}

	return &apiv1.RegisterNodeResp{
		Node:                node,
		HeartbeatIntervalMs: s.cfg.HeartbeatInterval.Milliseconds(),
		LeaseTTLMs:          s.cfg.LeaseTTL.Milliseconds(),
	}, nil
}

// Heartbeat 续期节点租约、基于 PlacementEpoch 围栏处理容器状态上报、终结已确认移除的删除记录，
// 并返回该节点当前全部 DesiredRunning 的期望分配清单与需强制终止的 FenceStops。
func (s *Server) Heartbeat(ctx context.Context, req *apiv1.HeartbeatReq) (*apiv1.HeartbeatResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || req.NodeID == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id must not be empty")
	}
	now := time.Now().UTC()
	leaseExp := now.Add(s.cfg.LeaseTTL)

	node, recovered, err := s.store.HeartbeatNode(req.NodeID, now, leaseExp)
	if err != nil {
		if errors.Is(err, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after heartbeat node %s: %v", req.NodeID, err)
		} else if errors.Is(err, store.ErrNodeOffline) {
			// 拒绝在途延迟心跳将已优雅下线节点复活为 Ready；沿用 NotFound 契约触发存活 Agent 重走 RegisterNode。
			return nil, status.Errorf(codes.NotFound, "node %s is offline", req.NodeID)
		} else {
			return nil, s.mapMutationErr(ctx, err, "heartbeat node", req.NodeID)
		}
	}
	s.markNodeRefreshed(req.NodeID)
	if recovered {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "NodeRecovered",
			ResourceKind: "Node",
			ResourceID:   req.NodeID,
			NodeID:       req.NodeID,
			Message:      fmt.Sprintf("node %s recovered via heartbeat", req.NodeID),
		})
	}

	reconcileNeeded := false
	// 仅在显式携带 DiskPressure 三态指针时按需收敛内置磁盘压力污点：
	// 先与当前快照做 TaintsEqual 短路比较，避免稳态心跳触发多余 updateNodeCAS 与 WAL/Raft 写放大。
	if req.DiskPressure != nil {
		pressure := *req.DiskPressure
		noExec := req.DiskPressureNoExecute
		desiredTaints, taintErr := applyDiskPressureTaints(node.Taints, pressure, noExec)
		if taintErr != nil {
			return nil, status.Errorf(codes.Internal, "compute disk pressure taints for node %s: %v", req.NodeID, taintErr)
		}
		if !domain.TaintsEqual(node.Taints, desiredTaints) {
			updatedNode, changed, casErr := s.updateNodeCAS(ctx, req.NodeID, func(n *domain.NodeRecord) error {
				nextTaints, err := applyDiskPressureTaints(n.Taints, pressure, noExec)
				if err != nil {
					return err
				}
				if domain.TaintsEqual(n.Taints, nextTaints) {
					return errNoOp
				}
				n.Taints = nextTaints
				return nil
			})
			if casErr != nil {
				return nil, s.mapMutationErr(ctx, casErr, "update disk pressure taints", req.NodeID)
			}
			node = updatedNode
			if changed {
				reconcileNeeded = true
				if pressure {
					s.emitEvent(domain.EventRecord{
						Type:         domain.EventWarning,
						Reason:       "NodeDiskPressure",
						ResourceKind: "Node",
						ResourceID:   req.NodeID,
						NodeID:       req.NodeID,
						Message:      fmt.Sprintf("node %s reported disk pressure (no_execute=%t)", req.NodeID, noExec),
					})
				} else {
					s.emitEvent(domain.EventRecord{
						Type:         domain.EventNormal,
						Reason:       "NodeDiskPressureCleared",
						ResourceKind: "Node",
						ResourceID:   req.NodeID,
						NodeID:       req.NodeID,
						Message:      fmt.Sprintf("node %s disk pressure cleared", req.NodeID),
					})
				}
			}
		}
	}

	// 预先收集同心跳批次内合法（非围栏）的 AgentEvent 原因，避免与状态跃迁合成的 Started/Failed 重复落盘。
	agentEventReasons := s.collectValidAgentEventReasons(req.NodeID, req.Events)

	reported := make(map[string]apiv1.ContainerStatusReport, len(req.Containers))
	var fenceStops []apiv1.FenceStop

	for _, rep := range req.Containers {
		reported[rep.ContainerID] = rep
		fs, changed, procErr := s.processContainerReport(req.NodeID, rep, agentEventReasons)
		if procErr != nil {
			if errors.Is(procErr, raft.ErrNotLeader) {
				return nil, s.notLeaderErrFrom(ctx, procErr)
			}
			return nil, status.Errorf(codes.Internal, "process report for container %s: %v", rep.ContainerID, procErr)
		}
		if changed {
			reconcileNeeded = true
		}
		if fs != nil {
			fenceStops = append(fenceStops, *fs)
		}
	}

	for _, ev := range req.Events {
		if evErr := s.appendAgentEvent(ctx, req.NodeID, ev); evErr != nil {
			return nil, s.mapMutationErr(ctx, evErr, "append agent event", ev.ContainerID)
		}
	}

	assigned := s.store.ListContainers(store.ContainerFilter{NodeID: req.NodeID})
	var desiredAssignments []apiv1.ContainerAssignment
	for _, c := range assigned {
		if c.DesiredState == domain.DesiredDeleted {
			// Agent 已将标记删除的容器从心跳上报中移除，视为清理确认，终结删除并保留幂等墓碑。
			if _, stillPresent := reported[c.ID]; !stillPresent {
				if s.finalizeDeleteOnNodeAbsence(c.ID, req.NodeID) {
					reconcileNeeded = true
				}
			}
			continue
		}
		// 仅下发仍处于活跃态的 DesiredRunning 容器；Stopped/Failed 终态不会通过心跳被意外拉起。
		if c.DesiredState == domain.DesiredRunning && isDesiredActiveState(c.ActualState) {
			desiredAssignments = append(desiredAssignments, apiv1.ContainerAssignment{
				ContainerID: c.ID,
				Epoch:       c.PlacementEpoch,
				Namespace:   domain.NormalizeNamespace(c.Namespace),
				Hostname:    c.Hostname,
				Spec:        c.Spec,
			})
		}
	}

	if reconcileNeeded {
		// 容器状态/就绪度/IP 变更或删除终结后立即唤醒对账器，避免 Endpoints 摘流或更新拖延一个 ReconcileInterval。
		s.triggerReconcileAsync()
	}

	// 仅在节点上报的 KnownServicesRevision 与基于复制状态计算的确定性版本不一致时才附带全量服务快照。
	servicesRev, clusterServices := s.buildClusterServicesSnapshot(req.KnownServicesRevision)

	return &apiv1.HeartbeatResp{
		DesiredAssignments: desiredAssignments,
		FenceStops:         fenceStops,
		LeaseExpiresAt:     node.LeaseExpiresAt,
		ServicesRevision:   servicesRev,
		ClusterServices:    clusterServices,
	}, nil
}

type agentEventKey struct {
	containerID string
	epoch       uint64
	reason      string
}

// processContainerReport 处理单个容器的心跳上报，严格在 CAS 回调内复核 Epoch 围栏与删除状态，
// 防止并发故障转移/删除期间旧心跳覆盖新节点状态；同时驱动内存态 Stats 更新/驱逐及标准生命周期事件记录。
func (s *Server) processContainerReport(nodeID string, rep apiv1.ContainerStatusReport, agentEventReasons map[agentEventKey]struct{}) (*apiv1.FenceStop, bool, error) {
	c, err := s.store.GetContainer(rep.ContainerID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return &apiv1.FenceStop{ContainerID: rep.ContainerID, Epoch: rep.Epoch, Reason: "unknown container"}, false, nil
		}
		return nil, false, err
	}

	if domain.IsFenced(c.NodeID, c.PlacementEpoch, nodeID, rep.Epoch) {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventWarning,
			Reason:       "Fenced",
			ResourceKind: "Container",
			ResourceID:   rep.ContainerID,
			Namespace:    c.Namespace,
			NodeID:       nodeID,
			Epoch:        rep.Epoch,
			Message:      fmt.Sprintf("fenced report from node %s epoch=%d (active node=%s epoch=%d)", nodeID, rep.Epoch, c.NodeID, c.PlacementEpoch),
		})
		return &apiv1.FenceStop{ContainerID: rep.ContainerID, Epoch: rep.Epoch, Reason: "fenced"}, false, nil
	}

	if c.DesiredState == domain.DesiredDeleted {
		// 对仍处本节点有效 Epoch 的待删除容器仅顺带同步合法的实际状态，并下发 deleted 围栏催促 Agent 移除。
		_, syncChanged, syncErr := s.updateContainerCAS(rep.ContainerID, func(cur *domain.ContainerRecord) error {
			if domain.IsFenced(cur.NodeID, cur.PlacementEpoch, nodeID, rep.Epoch) {
				return errNoOp
			}
			return applyReportFields(cur, rep)
		})
		if syncErr != nil && !errors.Is(syncErr, store.ErrNotFound) && !errors.Is(syncErr, store.ErrPortConflict) {
			log.Printf("controlplane: sync deleted container %s state failed: %v", rep.ContainerID, syncErr)
		}
		s.evictContainerStats(rep.ContainerID)
		return &apiv1.FenceStop{ContainerID: rep.ContainerID, Epoch: rep.Epoch, Reason: "deleted"}, syncChanged, nil
	}

	var (
		prevState       domain.ActualState
		nextState       domain.ActualState
		nextDesired     domain.DesiredState
		acceptedRunning bool
		changed         bool
	)
	_, changed, err = s.updateContainerCAS(rep.ContainerID, func(cur *domain.ContainerRecord) error {
		prevState = ""
		nextState = ""
		nextDesired = ""
		acceptedRunning = false
		if domain.IsFenced(cur.NodeID, cur.PlacementEpoch, nodeID, rep.Epoch) {
			return errFenced
		}
		if cur.DesiredState == domain.DesiredDeleted {
			return errDeleted
		}
		prevState = cur.ActualState
		if applyErr := applyReportFields(cur, rep); applyErr != nil {
			// 稳态 Running 心跳即使被 errNoOp 短路跳过 WAL 写入，仍须刷新内存态 Stats。
			if errors.Is(applyErr, errNoOp) &&
				cur.ActualState == domain.ActualRunning &&
				rep.ActualState == domain.ActualRunning {
				acceptedRunning = true
			}
			return applyErr
		}
		nextState = cur.ActualState
		nextDesired = cur.DesiredState
		acceptedRunning = cur.ActualState == domain.ActualRunning
		return nil
	})
	if err != nil {
		switch {
		case errors.Is(err, store.ErrNotFound):
			return &apiv1.FenceStop{ContainerID: rep.ContainerID, Epoch: rep.Epoch, Reason: "unknown container"}, false, nil
		case errors.Is(err, errFenced):
			s.emitEvent(domain.EventRecord{
				Type:         domain.EventWarning,
				Reason:       "Fenced",
				ResourceKind: "Container",
				ResourceID:   rep.ContainerID,
				Namespace:    c.Namespace,
				NodeID:       nodeID,
				Epoch:        rep.Epoch,
				Message:      fmt.Sprintf("fenced report from node %s epoch=%d during CAS", nodeID, rep.Epoch),
			})
			return &apiv1.FenceStop{ContainerID: rep.ContainerID, Epoch: rep.Epoch, Reason: "fenced"}, false, nil
		case errors.Is(err, errDeleted):
			s.evictContainerStats(rep.ContainerID)
			return &apiv1.FenceStop{ContainerID: rep.ContainerID, Epoch: rep.Epoch, Reason: "deleted"}, false, nil
		case errors.Is(err, store.ErrPortConflict):
			// 上报的动态端口与节点已有占用冲突时，显式将容器置 Failed 记录原因并下发 FenceStop，避免静默吞错。
			conflictChanged := s.markReportPortConflict(nodeID, rep, err)
			return &apiv1.FenceStop{ContainerID: rep.ContainerID, Epoch: rep.Epoch, Reason: "port conflict"}, conflictChanged, nil
		default:
			return nil, false, err
		}
	}

	if acceptedRunning {
		if rep.Stats != nil {
			s.updateContainerStats(nodeID, rep.ContainerID, rep.Epoch, rep.Stats)
		}
	} else if rep.ActualState != "" && rep.ActualState != domain.ActualPending && rep.ActualState != domain.ActualRunning {
		s.evictContainerStats(rep.ContainerID)
	}

	if changed {
		if prevState != domain.ActualRunning && nextState == domain.ActualRunning {
			if _, hasAgentEv := agentEventReasons[agentEventKey{containerID: rep.ContainerID, epoch: rep.Epoch, reason: "Started"}]; !hasAgentEv {
				s.emitEvent(domain.EventRecord{
					Type:         domain.EventNormal,
					Reason:       "Started",
					ResourceKind: "Container",
					ResourceID:   rep.ContainerID,
					Namespace:    c.Namespace,
					NodeID:       nodeID,
					Epoch:        rep.Epoch,
					Message:      fmt.Sprintf("container started on node %s (pid=%d)", nodeID, rep.Pid),
				})
			}
		} else if prevState != domain.ActualFailed && nextState == domain.ActualFailed {
			if _, hasAgentEv := agentEventReasons[agentEventKey{containerID: rep.ContainerID, epoch: rep.Epoch, reason: "Failed"}]; !hasAgentEv {
				msg := rep.Message
				if msg == "" {
					msg = fmt.Sprintf("container failed (exit_code=%d)", rep.ExitCode)
				}
				s.emitEvent(domain.EventRecord{
					Type:         domain.EventWarning,
					Reason:       "Failed",
					ResourceKind: "Container",
					ResourceID:   rep.ContainerID,
					Namespace:    c.Namespace,
					NodeID:       nodeID,
					Epoch:        rep.Epoch,
					Message:      msg,
				})
			}
		} else if prevState != domain.ActualStopped && nextState == domain.ActualStopped &&
			prevState != domain.ActualStopping && nextDesired != domain.DesiredDeleted {
			msg := rep.Message
			if msg == "" {
				msg = fmt.Sprintf("container stopped (exit_code=%d)", rep.ExitCode)
			}
			s.emitEvent(domain.EventRecord{
				Type:         domain.EventNormal,
				Reason:       "Stopped",
				ResourceKind: "Container",
				ResourceID:   rep.ContainerID,
				Namespace:    c.Namespace,
				NodeID:       nodeID,
				Epoch:        rep.Epoch,
				Message:      msg,
			})
		}
	}
	return nil, changed, nil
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
	// IPAddress 仅在 Starting/Running 态保留并更新；一旦进入 Stopping/Stopped/Failed 立即清空，
	// 确保正在停机退出的容器不会继续携带过期容器 IP 暴露在 Service Endpoints 中。
	nextIP := ""
	if rep.ActualState == domain.ActualStarting || rep.ActualState == domain.ActualRunning {
		nextIP = strings.TrimSpace(rep.IPAddress)
	}
	nextReady := rep.Ready
	if rep.ActualState != domain.ActualRunning {
		// 只要离开运行态就强制清零 Ready，避免旧就绪状态残留在 Starting/Stopping/Stopped/Failed 中。
		nextReady = false
	}
	nextRestartCount := rep.RestartCount
	if nextRestartCount < 0 {
		// 防御异常负值上报破坏重启计数单调口径。
		nextRestartCount = cur.RestartCount
	}
	if cur.ActualState == rep.ActualState &&
		cur.Pid == rep.Pid &&
		cur.ExitCode == rep.ExitCode &&
		cur.StatusMessage == rep.Message &&
		cur.Ready == nextReady &&
		cur.ProbeMessage == rep.ProbeMessage &&
		cur.RestartCount == nextRestartCount &&
		cur.IPAddress == nextIP &&
		portsEqual(cur.AssignedPorts, nextPorts) {
		// 稳态心跳无变化（含 IP、探针与重启计数均未变）时跳过 WAL 写入，避免频繁无效落盘与压缩抖动。
		return errNoOp
	}
	cur.ActualState = rep.ActualState
	cur.Pid = rep.Pid
	cur.ExitCode = rep.ExitCode
	cur.StatusMessage = rep.Message
	cur.Ready = nextReady
	cur.ProbeMessage = rep.ProbeMessage
	cur.RestartCount = nextRestartCount
	cur.IPAddress = nextIP
	cur.AssignedPorts = nextPorts
	return nil
}

func (s *Server) markReportPortConflict(nodeID string, rep apiv1.ContainerStatusReport, conflictErr error) bool {
	var failedNS string
	_, changed, err := s.updateContainerCAS(rep.ContainerID, func(cur *domain.ContainerRecord) error {
		if domain.IsFenced(cur.NodeID, cur.PlacementEpoch, nodeID, rep.Epoch) ||
			cur.DesiredState == domain.DesiredDeleted {
			return errNoOp
		}
		failedNS = cur.Namespace
		if domain.CanTransitionActual(cur.ActualState, domain.ActualFailed) {
			cur.ActualState = domain.ActualFailed
		}
		cur.AssignedPorts = nil
		cur.IPAddress = ""
		cur.Pid = 0
		cur.Ready = false
		cur.StatusMessage = conflictErr.Error()
		return nil
	})
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		log.Printf("controlplane: mark port conflict for container %s failed: %v", rep.ContainerID, err)
		return false
	}
	s.evictContainerStats(rep.ContainerID)
	if changed {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventWarning,
			Reason:       "Failed",
			ResourceKind: "Container",
			ResourceID:   rep.ContainerID,
			Namespace:    failedNS,
			NodeID:       nodeID,
			Epoch:        rep.Epoch,
			Message:      conflictErr.Error(),
		})
	}
	return changed
}

// DeregisterNode 处理节点优雅下线：立即置为 NodeOffline、释放其运行中容器触发迁移并终结已标记删除的容器。
func (s *Server) DeregisterNode(ctx context.Context, req *apiv1.DeregisterNodeReq) (*apiv1.DeregisterNodeResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || req.NodeID == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id must not be empty")
	}
	_, changed, err := s.updateNodeCAS(ctx, req.NodeID, func(n *domain.NodeRecord) error {
		if n.Connectivity == domain.NodeOffline {
			return errNoOp
		}
		n.Connectivity = domain.NodeOffline
		return nil
	})
	if err != nil {
		return nil, s.mapMutationErr(ctx, err, "deregister node", req.NodeID)
	}
	s.evictNodeStats(req.NodeID)
	if changed {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "NodeDeregistered",
			ResourceKind: "Node",
			ResourceID:   req.NodeID,
			NodeID:       req.NodeID,
			Message:      fmt.Sprintf("node %s deregistered", req.NodeID),
		})
	}
	s.releaseNodeContainers(req.NodeID, "node offline", true)
	s.schedulePendingBestEffort()
	// 节点下线可能释放多个运行中容器或终结删除墓碑，立即唤醒对账器收敛 Service Endpoints。
	s.triggerReconcileAsync()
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
		Namespace:   domain.NormalizeNamespace(c.Namespace),
		Hostname:    c.Hostname,
		Spec:        c.Spec,
	}
	s.runAsyncPush(defaultAgentPushTimeout, func(ctx context.Context) {
		dialOpts, err := s.agentDialOpts(node.Address)
		if err != nil {
			log.Printf("controlplane: build agent dial options for dispatch node=%s failed: %v", node.ID, err)
			return
		}
		conn, err := apiv1.Dial(ctx, node.Address, dialOpts...)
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
		dialOpts, err := s.agentDialOpts(node.Address)
		if err != nil {
			log.Printf("controlplane: build agent dial options for stop node=%s failed: %v", node.ID, err)
			return
		}
		conn, err := apiv1.Dial(ctx, node.Address, dialOpts...)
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

func (s *Server) agentDialOpts(targetAddr string) ([]grpc.DialOption, error) {
	if len(s.cfg.AgentDialOpts) > 0 {
		return append([]grpc.DialOption(nil), s.cfg.AgentDialOpts...), nil
	}
	if s.cfg.TLS != nil && s.cfg.TLS.Enabled() {
		agentTLS := *s.cfg.TLS
		// AgentServerName 为空时由 tlsx.NewGRPCDialOption 从 targetAddr 提取主机或 IP 校验 SAN。
		agentTLS.ServerName = s.cfg.AgentServerName
		tlsOpt, err := tlsx.NewGRPCDialOption(agentTLS, targetAddr)
		if err != nil {
			return nil, err
		}
		return []grpc.DialOption{tlsOpt}, nil
	}
	return []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}, nil
}

func (s *Server) scheduleOne(containerID string) (domain.ContainerRecord, bool, error) {
	if s.scheduleOneFn != nil {
		return s.scheduleOneFn(containerID)
	}
	return s.scheduler.ScheduleOne(containerID)
}

// scheduleOneSerialized 在 schedMu 互斥保护下执行单容器选点与原子绑定，
// 防止并发 CreateContainer、StartContainer 与 Deployment 对账读取陈旧同伴视图而击穿反亲和约束。
// 调用方严禁在持有 schedMu 期间调用 dispatchAsync/stopAsync 或反向获取 reconcileMu。
func (s *Server) scheduleOneSerialized(containerID string) (domain.ContainerRecord, bool, error) {
	s.schedMu.Lock()
	defer s.schedMu.Unlock()
	return s.scheduleOne(containerID)
}

func (s *Server) now() time.Time {
	if s.nowFn != nil {
		return s.nowFn().UTC()
	}
	return time.Now().UTC()
}

// triggerReconcileAsync 在 Deployment/Taint 提交完成后做非阻塞、尽力而为的对账唤醒，
// 绝不会阻塞请求线程，也绝不会因 Raft 切主而返回错误或 LeaderHint 诱导调用方重放。
func (s *Server) triggerReconcileAsync() {
	if s.reconcileWakeFn != nil {
		s.reconcileWakeFn()
		return
	}
	if s.reconcileWakeCh == nil {
		return
	}
	select {
	case s.reconcileWakeCh <- struct{}{}:
	default:
	}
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

func (s *Server) updateNodeCAS(ctx context.Context, id string, mutate func(*domain.NodeRecord) error) (domain.NodeRecord, bool, error) {
	for i := 0; i < maxNodeCASRetries; i++ {
		// 每轮读取与重试前检查调用方上下文，避免已取消或超时请求继续打存储层。
		if err := ctx.Err(); err != nil {
			return domain.NodeRecord{}, false, err
		}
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
			// 在并发运维写（Drain/Uncordon/SetNodeTaints）争用同一管理 Version 时加入 5~25ms 抖动退避，
			// 避免多协程齐步重试反复撞车耗尽重试次数；退避期间响应 ctx 取消并安全排空定时器通道。
			if i < maxNodeCASRetries-1 {
				timer := time.NewTimer(nodeCASBackoffMin + randv2.N(nodeCASBackoffMax-nodeCASBackoffMin+1))
				select {
				case <-ctx.Done():
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					return domain.NodeRecord{}, false, ctx.Err()
				case <-timer.C:
				}
			}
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
		if err == nil || errors.Is(err, store.ErrCompactFailed) {
			if errors.Is(err, store.ErrCompactFailed) {
				log.Printf("controlplane: auto compact failed after finalizing container %s: %v", containerID, err)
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
				Message:      fmt.Sprintf("container %s deleted", containerID),
			})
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

func (s *Server) finalizeDeleteOnNodeAbsence(containerID, nodeID string) bool {
	for i := 0; i < maxCASRetries; i++ {
		cur, err := s.store.GetContainer(containerID)
		if err != nil {
			if !errors.Is(err, store.ErrNotFound) {
				log.Printf("controlplane: get deleted container %s failed: %v", containerID, err)
			}
			return false
		}
		// 复核容器仍属于该节点且仍处 DesiredDeleted，防止并发迁移或变更后误删。
		if cur.DesiredState != domain.DesiredDeleted || cur.NodeID != nodeID {
			return false
		}
		err = s.store.FinalizeDeleteContainer(containerID, cur.Version)
		if err == nil || errors.Is(err, store.ErrCompactFailed) {
			if errors.Is(err, store.ErrCompactFailed) {
				log.Printf("controlplane: auto compact failed after finalizing deleted container %s: %v", containerID, err)
			}
			s.evictContainerStats(containerID)
			s.clearScheduleFailed(containerID)
			s.emitEvent(domain.EventRecord{
				Type:         domain.EventNormal,
				Reason:       "Deleted",
				ResourceKind: "Container",
				ResourceID:   containerID,
				Namespace:    cur.Namespace,
				NodeID:       nodeID,
				Epoch:        cur.PlacementEpoch,
				Message:      fmt.Sprintf("container %s deleted after node %s confirmation/absence", containerID, nodeID),
			})
			return true
		}
		if errors.Is(err, store.ErrNotFound) {
			return false
		}
		if errors.Is(err, store.ErrVersionConflict) {
			continue
		}
		log.Printf("controlplane: finalize deleted container %s failed: %v", containerID, err)
		return false
	}
	return false
}

func (s *Server) emitEvent(ev domain.EventRecord) {
	if _, err := s.store.AppendEvent(ev); err != nil {
		if errors.Is(err, store.ErrCompactFailed) {
			// 事件已提交 WAL 并广播订阅者，仅自动快照压缩失败，严禁影响主状态机流程。
			log.Printf("controlplane: auto compact failed after appending event %s (%s/%s): %v",
				ev.Reason, ev.ResourceKind, ev.ResourceID, err)
			return
		}
		log.Printf("controlplane: append event %s (%s/%s) failed: %v",
			ev.Reason, ev.ResourceKind, ev.ResourceID, err)
	}
}

func (s *Server) collectValidAgentEventReasons(nodeID string, events []apiv1.AgentEvent) map[agentEventKey]struct{} {
	if len(events) == 0 {
		return nil
	}
	reasons := make(map[agentEventKey]struct{}, len(events))
	for _, ev := range events {
		if ev.ContainerID == "" || ev.Reason == "" {
			continue
		}
		c, err := s.store.GetContainer(ev.ContainerID)
		if err != nil || domain.IsFenced(c.NodeID, c.PlacementEpoch, nodeID, ev.Epoch) {
			continue
		}
		reasons[agentEventKey{containerID: ev.ContainerID, epoch: ev.Epoch, reason: ev.Reason}] = struct{}{}
	}
	return reasons
}

func (s *Server) appendAgentEvent(ctx context.Context, nodeID string, ev apiv1.AgentEvent) error {
	if ev.ContainerID == "" || ev.Reason == "" {
		return nil
	}
	c, err := s.store.GetContainer(ev.ContainerID)
	if err != nil || domain.IsFenced(c.NodeID, c.PlacementEpoch, nodeID, ev.Epoch) {
		return nil
	}

	// 入口处先快照当前领导权与任期，避免将上一任期的在途事件误计入新任期去重环。
	var (
		capturedActive bool
		capturedTerm   uint64
		leaderCtx      context.Context
	)
	if s.raftBackend != nil {
		st := s.raftBackend.RaftStatus()
		if !s.raftBackend.IsLeader() || st.Role != raft.RoleLeader {
			return raft.ErrNotLeader
		}
		capturedTerm = st.Term
		s.mu.Lock()
		stopped := s.stopped
		capturedActive = s.leaderActive && s.leaderTerm == capturedTerm
		leaderCtx = s.leaderCtx
		s.mu.Unlock()
		if stopped {
			return raft.ErrStopped
		}
		if capturedActive && leaderCtx != nil && leaderCtx.Err() != nil {
			return raft.ErrNotLeader
		}
	} else {
		s.mu.Lock()
		stopped := s.stopped
		s.mu.Unlock()
		if stopped {
			return raft.ErrStopped
		}
	}

	dedupKey := ""
	if ev.ID != "" {
		// 使用 nodeID 作为命名空间前缀，避免不同节点测试桩或异常实现碰撞相同事件 ID。
		dedupKey = nodeID + "\x00" + ev.ID
	}

	// 不跨越 s.store.AppendEvent 的 Raft 共识 RTT 持有 seenEventsMu，防止失联退位时 clearVolatileCaches 被阻塞；
	// 并发重试同一 dedupKey 通过 seenEventInFlight 通道协调，确保首个提议未提交前不会误判重复而吞错。
	var inFlightCh chan struct{}
	if dedupKey != "" {
		for {
			s.seenEventsMu.Lock()
			if !s.canCommitAgentEvent(capturedActive, capturedTerm, leaderCtx) {
				s.seenEventsMu.Unlock()
				if s.raftBackend != nil {
					return raft.ErrNotLeader
				}
				return raft.ErrStopped
			}
			if _, dup := s.seenEventSet[dedupKey]; dup {
				s.seenEventsMu.Unlock()
				return nil
			}
			if ch, busy := s.seenEventInFlight[dedupKey]; busy {
				s.seenEventsMu.Unlock()
				if waitErr := waitInFlightEvent(ctx, capturedActive, leaderCtx, s.baseCtx, ch, s.raftBackend != nil); waitErr != nil {
					return waitErr
				}
				continue
			}
			inFlightCh = make(chan struct{})
			if s.seenEventInFlight == nil {
				s.seenEventInFlight = make(map[string]chan struct{})
			}
			s.seenEventInFlight[dedupKey] = inFlightCh
			s.seenEventsMu.Unlock()
			break
		}
		defer func() {
			s.seenEventsMu.Lock()
			delete(s.seenEventInFlight, dedupKey)
			close(inFlightCh)
			s.seenEventsMu.Unlock()
		}()
	}

	rec := domain.EventRecord{
		ID:           ev.ID,
		Namespace:    c.Namespace,
		Timestamp:    ev.Timestamp,
		Type:         ev.Type,
		Reason:       ev.Reason,
		ResourceKind: "Container",
		ResourceID:   ev.ContainerID,
		NodeID:       nodeID,
		Epoch:        ev.Epoch,
		Message:      ev.Message,
	}
	if _, err := s.store.AppendEvent(rec); err != nil {
		if errors.Is(err, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after appending agent event %s (%s): %v",
				ev.Reason, ev.ContainerID, err)
		} else {
			// WAL/Raft 未提交成功时不记录去重键并显式返回错误，使 Agent 保留 pendingEvents 并在新 Leader 上重试。
			log.Printf("controlplane: append agent event %s (%s) failed: %v",
				ev.Reason, ev.ContainerID, err)
			return err
		}
	}
	if dedupKey != "" {
		s.seenEventsMu.Lock()
		// 仅当领导权与任期仍有效（leaderCtx 未取消）时写入去重环，防止退位清空缓存后被在途提交重新污染。
		if s.canCommitAgentEvent(capturedActive, capturedTerm, leaderCtx) {
			s.recordSeenAgentEventLocked(dedupKey)
		}
		s.seenEventsMu.Unlock()
	}
	return nil
}

// canCommitAgentEvent 在持有 seenEventsMu 时复核领导权与任期有效性（严格遵循 seenEventsMu -> mu 单向锁序）。
// 兼顾刚当选但异步 OnLeaderChange(true) 尚未执行的瞬态窗口，同时拦截任何退位/切任期后的在途回写。
func (s *Server) canCommitAgentEvent(capturedActive bool, capturedTerm uint64, leaderCtx context.Context) bool {
	s.mu.Lock()
	stopped := s.stopped
	leaderActive := s.leaderActive
	leaderTerm := s.leaderTerm
	curLeaderCtx := s.leaderCtx
	s.mu.Unlock()
	if stopped {
		return false
	}
	if s.raftBackend == nil {
		return true
	}
	if !s.raftBackend.IsLeader() || s.raftBackend.RaftStatus().Term != capturedTerm {
		return false
	}
	if capturedActive {
		return leaderActive && leaderTerm == capturedTerm && curLeaderCtx == leaderCtx && leaderCtx != nil && leaderCtx.Err() == nil
	}
	if leaderActive && leaderTerm != capturedTerm {
		return false
	}
	return true
}

func waitInFlightEvent(ctx context.Context, capturedActive bool, leaderCtx, baseCtx context.Context, ch <-chan struct{}, isRaft bool) error {
	var cancelCh <-chan struct{}
	if capturedActive && leaderCtx != nil {
		cancelCh = leaderCtx.Done()
	} else if baseCtx != nil {
		cancelCh = baseCtx.Done()
	}
	var rpcDone <-chan struct{}
	if ctx != nil {
		rpcDone = ctx.Done()
	}
	select {
	case <-ch:
		return nil
	case <-cancelCh:
		if isRaft {
			return raft.ErrNotLeader
		}
		return raft.ErrStopped
	case <-rpcDone:
		return ctx.Err()
	}
}

func (s *Server) canUpdateVolatileStats() bool {
	s.mu.Lock()
	stopped := s.stopped
	leaderActive := s.leaderActive
	leaderCtx := s.leaderCtx
	s.mu.Unlock()
	if stopped {
		return false
	}
	if s.raftBackend == nil {
		return true
	}
	// 退位后 Raft IsLeader() 立即置 false；若已进入回调激活态则同时校验 leaderCtx 未被取消。
	if !s.raftBackend.IsLeader() {
		return false
	}
	if leaderActive && leaderCtx != nil && leaderCtx.Err() != nil {
		return false
	}
	return true
}

func (s *Server) recordSeenAgentEventLocked(key string) {
	if len(s.seenEventOrder) == 0 {
		return
	}
	if old := s.seenEventOrder[s.seenEventHead]; old != "" {
		delete(s.seenEventSet, old)
	}
	s.seenEventOrder[s.seenEventHead] = key
	s.seenEventSet[key] = struct{}{}
	s.seenEventHead = (s.seenEventHead + 1) % len(s.seenEventOrder)
}

func (s *Server) updateContainerStats(nodeID, containerID string, epoch uint64, stats *domain.ContainerStats) {
	if stats == nil {
		return
	}
	// 先持 statsMu 再复核领导权与 store 状态（严格遵循 statsMu -> mu / statsMu -> store.mu 单向锁序），
	// 使状态复核、退位缓存清理与写缓存原子衔接，防止释放/停止或失联退位后的在途心跳回写过期样本。
	s.statsMu.Lock()
	defer s.statsMu.Unlock()
	if !s.canUpdateVolatileStats() {
		return
	}
	cur, err := s.store.GetContainer(containerID)
	if err != nil ||
		cur.DesiredState == domain.DesiredDeleted ||
		cur.ActualState != domain.ActualRunning ||
		domain.IsFenced(cur.NodeID, cur.PlacementEpoch, nodeID, epoch) {
		return
	}

	cp := *stats
	cp.ContainerID = containerID
	cp.NodeID = nodeID
	cp.Epoch = epoch
	if cp.CollectedAt.IsZero() {
		cp.CollectedAt = time.Now().UTC()
	}

	if existing, ok := s.latestStats[containerID]; ok && existing.Epoch > cp.Epoch {
		return
	}
	s.latestStats[containerID] = cp
}

func (s *Server) evictContainerStats(containerID string) {
	s.statsMu.Lock()
	delete(s.latestStats, containerID)
	s.statsMu.Unlock()
}

func (s *Server) evictNodeStats(nodeID string) {
	s.statsMu.Lock()
	for id, st := range s.latestStats {
		if st.NodeID == nodeID {
			delete(s.latestStats, id)
		}
	}
	s.statsMu.Unlock()
}

func (s *Server) emitScheduleFailedThrottled(namespace, containerID, msg string) {
	if containerID == "" {
		return
	}
	s.schedFailMu.Lock()
	if _, notified := s.schedFailedNotified[containerID]; notified {
		s.schedFailMu.Unlock()
		return
	}
	s.schedFailedNotified[containerID] = struct{}{}
	s.schedFailMu.Unlock()

	if msg == "" {
		msg = "insufficient capacity"
	}
	s.emitEvent(domain.EventRecord{
		Type:         domain.EventWarning,
		Reason:       "ScheduleFailed",
		ResourceKind: "Container",
		ResourceID:   containerID,
		Namespace:    namespace,
		Message:      msg,
	})
}

func (s *Server) clearScheduleFailed(containerID string) {
	s.schedFailMu.Lock()
	delete(s.schedFailedNotified, containerID)
	s.schedFailMu.Unlock()
}

func matchEventFilter(ev domain.EventRecord, filter store.EventFilter) bool {
	// 与存储层 EventFilter 语义一致：Namespace 精确匹配，防止空 Namespace 集群事件泄漏进租户流。
	if filter.Namespace != "" && ev.Namespace != filter.Namespace {
		return false
	}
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

// isStatefulSetFenced 判断有状态副本是否处于失联/离线节点防脑裂围栏中。
// 未被运维显式 ForceDelete 的 StatefulSet 副本在所在节点失联或离线期间严禁自动终结删除或释放重调度，
// 以保证同一序号至多运行一个实例、避免双节点并发挂载独占持久化卷。
func (s *Server) isStatefulSetFenced(c domain.ContainerRecord) bool {
	if c.OwnerKind != domain.OwnerKindStatefulSet || c.ForceDeleted || c.NodeID == "" {
		return false
	}
	node, err := s.store.GetNode(c.NodeID)
	if errors.Is(err, store.ErrNotFound) {
		// 节点记录缺失时按 fail-closed 维持围栏，避免未收到退出确认或显式 ForceDelete 前误放行重调度。
		return true
	}
	if err != nil {
		return false
	}
	return node.Connectivity == domain.NodeUnreachable || node.Connectivity == domain.NodeOffline
}

func (s *Server) mapMutationErr(ctx context.Context, err error, action, target string) error {
	switch {
	case errors.Is(err, raft.ErrNotLeader):
		return s.notLeaderErrFrom(ctx, err)
	case errors.Is(err, raft.ErrTimeout):
		return status.Error(codes.DeadlineExceeded, err.Error())
	case errors.Is(err, raft.ErrStopped):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		// 显式映射而非 status.FromContextError，防止被 %w 包装后的上下文错误退化为 codes.Unknown。
		return status.Error(codes.DeadlineExceeded, err.Error())
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	case errors.Is(err, store.ErrNotFound):
		return status.Errorf(codes.NotFound, "%s %s not found", action, target)
	case errors.Is(err, store.ErrQuotaExceeded):
		return status.Error(codes.ResourceExhausted, err.Error())
	case errors.Is(err, store.ErrNamespaceNotEmpty), errors.Is(err, store.ErrCannotDeleteDefaultNamespace):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, store.ErrDuplicateName):
		return status.Error(codes.AlreadyExists, err.Error())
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
