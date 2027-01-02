package agent

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/runtime"
	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	defaultBackoffBase       = 500 * time.Millisecond
	defaultBackoffMax        = 10 * time.Second
	defaultPortRangeStart    = int32(20000)
	defaultPortRangeEnd      = int32(29999)
	defaultHeartbeatInterval = time.Second
	defaultGracePeriod       = 2 * time.Second
	defaultRetryInterval     = 200 * time.Millisecond
	defaultRPCTimeout        = 3 * time.Second
	deregisterTimeout        = 2 * time.Second
	maxPendingEvents         = 512
	statsSampleTimeout       = 500 * time.Millisecond
)

// Config 定义 Node Agent 的身份、控制面地址列表、可选监听/通告地址、mTLS 策略与热轮换周期、容量端口账本、本地退避重启及磁盘 GC 参数。
type Config struct {
	NodeID            string
	MasterAddr        string
	MasterAddrs       []string
	ListenAddr        string
	AdvertiseAddr     string
	Capacity          domain.ResourceSpec
	PortRangeStart    int32
	PortRangeEnd      int32
	Labels            map[string]string
	BackoffBase       time.Duration
	BackoffMax        time.Duration
	DialOpts          []grpc.DialOption
	ServerOpts        []grpc.ServerOption
	ServerTLS         *tlsx.Config
	ClientTLS         *tlsx.Config
	TLSReloadInterval time.Duration
	Dialer            apiv1.LeaderDialFunc
	DNS               *DNSConfig
	ServiceProxy      *ServiceProxyConfig
	DiskPressure      NodeDiskPressureConfig
}

// managedContainer 记录 Agent 本地纳管的单个容器运行态、Epoch 围栏与指数退避重试上下文。
type managedContainer struct {
	ID        string
	Namespace string
	// Hostname 保存控制面下发的可选容器主机名，随 Epoch 换代原子替换并透传至 RuntimeDriver。
	Hostname          string
	Epoch             uint64
	Spec              domain.ContainerSpec
	State             domain.ActualState // 仅取 Starting/Running/Stopping/Stopped/Failed，严禁向控制面上报 Pending
	RestartCount      int
	NextRestartAt     time.Time
	LastExitCode      int
	LastMessage       string
	Pid               int
	AssignedPorts     []domain.PortMapping
	IPAddress         string
	Ready             bool
	ProbeMessage      string
	PermanentFail     bool   // 已因重启策略、MaxRestarts 上限或不可恢复启动错误进入终态，本 Epoch 内不再拉起
	mutationSeq       uint64 // 单调变更序号，防止在途心跳响应误停刚刚由 DispatchContainer 下发的新容器
	runGeneration     uint64 // 每次进入/离开 ActualRunning 时递增，隔离旧代次滞后探针结果
	pulling           bool   // 异步镜像拉取进行中标记，期间禁止心跳或退避定时器重复触发拉取/重启
	pullGen           uint64 // 单调拉取尝试代次，隔离已取消或旧代次 runAsyncPull 避免误释放新拉取的 pullUnpin
	pullCancel        context.CancelFunc
	pullUnpin         func() // 从发起异步拉取起持续持有至 cancelPullLocked 或 launchContainerLocked 完成，消除交接窗口
	probeCancel       context.CancelFunc
	livenessFailedGen uint64 // 非零且等于 runGeneration 时表示存活探针耗尽，交由 reconcileWorker 停机与重启
	livenessFailedMsg string
}

// stopFence 记录在途心跳发出后被本地 Stop(Remove=true) 或 FenceStop 删除的容器 Epoch，
// 避免并发到达的旧 HeartbeatResp 将已删除容器重新拉起。
type stopFence struct {
	epoch uint64
	seq   uint64
}

// pendingHeartbeat 保存已收到但尚未被 reconcileWorker 消费的最新心跳响应；
// FenceStops 采用并集保留，避免高频心跳在容器慢停机期间覆盖丢弃单次围栏指令。
type pendingHeartbeat struct {
	desired []apiv1.ContainerAssignment
	fences  []apiv1.FenceStop
	hbSeq   uint64
	hasData bool
}

// Agent 管理单机容器生命周期、向控制面注册与续租心跳、执行 Fence 清理以及本地指数退避重启。
type Agent struct {
	cfg            Config
	drv            runtime.RuntimeDriver
	dnsServer      *DNSServer
	svcProxy       *ServiceProxy
	ownedReloaders []*tlsx.CertReloader // 仅记录由 agent.New 自建的 Reloader，退出时严禁 Close 调用方外部传入的 Reloader

	// 锁序约定：reconcileMu -> mu。所有对 drv 的变更与对账必须持有 reconcileMu，
	// 而 mu 仅用于保护内存字段读写，严禁在持有 mu 期间执行 gRPC 或 RuntimeDriver I/O。
	reconcileMu sync.Mutex

	// knownServicesRev 仅由 heartbeatOnce 与 applyServicesSnapshot 原子读写，独立于 reconcileMu/mu，
	// 确保慢镜像拉取或容器 Stop 期间仍能即时同步集群 Service/Endpoints 快照。
	knownServicesRev atomic.Uint64

	// diskPressure 由 gcCheckOnce 更新并由 heartbeatOnce 读取，独立于 reconcileMu/mu 以免 GC 阻塞心跳。
	diskPressure atomic.Bool

	mu                   sync.Mutex
	advertiseAddr        string
	managed              map[string]*managedContainer
	removedAfterStart    map[string]stopFence
	pendingHB            pendingHeartbeat
	pendingEvents        []apiv1.AgentEvent
	pendingEventsDropped uint64
	eventSeq             atomic.Uint64
	mutationSeq          uint64
	stopping             bool
	lifeCtx              context.Context // Agent.Run 传入的生命周期上下文；未经过 Run 的直调单测回退至 context.Background()

	// wakeCh 用于在收到新 HeartbeatResp、DispatchContainer 或状态进入退避等待后唤醒 reconcileWorker。
	wakeCh chan struct{}
	// hbWakeCh 用于在磁盘压力状态翻转时立即唤醒心跳循环上报污点变更。
	hbWakeCh chan struct{}
}

// New 校验配置、补全默认值并构造绑定指定 RuntimeDriver 的 Agent 实例。
func New(cfg Config, drv runtime.RuntimeDriver) (*Agent, error) {
	if cfg.NodeID == "" {
		return nil, errors.New("agent node_id must not be empty")
	}
	masterAddrs, err := resolveMasterAddrs(cfg.MasterAddr, cfg.MasterAddrs)
	if err != nil {
		return nil, err
	}
	if drv == nil {
		return nil, errors.New("agent runtime driver must not be nil")
	}

	if cfg.BackoffBase <= 0 {
		cfg.BackoffBase = defaultBackoffBase
	}
	if cfg.BackoffMax <= 0 {
		cfg.BackoffMax = defaultBackoffMax
	}
	if cfg.PortRangeStart <= 0 {
		cfg.PortRangeStart = defaultPortRangeStart
	}
	if cfg.PortRangeEnd <= 0 {
		cfg.PortRangeEnd = defaultPortRangeEnd
	}
	if cfg.PortRangeEnd < cfg.PortRangeStart {
		return nil, fmt.Errorf("invalid port range [%d, %d]", cfg.PortRangeStart, cfg.PortRangeEnd)
	}
	if cfg.TLSReloadInterval < 0 {
		return nil, fmt.Errorf("agent invalid tls_reload_interval %s (must be >= 0)", cfg.TLSReloadInterval)
	}
	cfg.DiskPressure, err = normalizeDiskPressureConfig(cfg.DiskPressure)
	if err != nil {
		return nil, err
	}

	var ownedReloaders []*tlsx.CertReloader
	closeOwnedReloaders := func() {
		for _, r := range ownedReloaders {
			_ = r.Close()
		}
	}

	if cfg.ServerTLS != nil {
		cfg.ServerTLS = cloneTLSConfig(cfg.ServerTLS)
		if err := cfg.ServerTLS.Validate(); err != nil {
			return nil, fmt.Errorf("agent invalid server_tls: %w", err)
		}
		if cfg.ServerTLS.Enabled() {
			// 在构造阶段即校验服务端证书/私钥可用性，避免监听端口后才 fail-closed 退出。
			if _, err := tlsx.NewGRPCServerOption(*cfg.ServerTLS); err != nil {
				return nil, fmt.Errorf("agent build server_tls option: %w", err)
			}
			// 仅当调用方未提供 Reloader 时按 ServerTLS 自身完整策略自建自有 Reloader，
			// 保持 RequireClientCert/AllowedClientOUs 与 tlsx.Config.Validate() 100% 一致。
			if cfg.ServerTLS.Reloader == nil {
				r, err := tlsx.NewCertReloader(*cfg.ServerTLS)
				if err != nil {
					return nil, fmt.Errorf("agent init server_tls reloader: %w", err)
				}
				cfg.ServerTLS.Reloader = r
				ownedReloaders = append(ownedReloaders, r)
			}
		}
	}
	if cfg.ClientTLS != nil {
		cfg.ClientTLS = cloneTLSConfig(cfg.ClientTLS)
		if err := cfg.ClientTLS.Validate(); err != nil {
			closeOwnedReloaders()
			return nil, fmt.Errorf("agent invalid client_tls: %w", err)
		}
		// ClientTLS 通常为 RequireClientCert=false，与 ServerTLS 策略不同，故独立创建自有 Reloader；
		// 仅在配置了证书/私钥对时启用热轮换（纯 CA 单向 TLS 无本地证书可轮换）。
		if cfg.ClientTLS.Enabled() && cfg.ClientTLS.Reloader == nil && strings.TrimSpace(cfg.ClientTLS.CertFile) != "" {
			r, err := tlsx.NewCertReloader(*cfg.ClientTLS)
			if err != nil {
				closeOwnedReloaders()
				return nil, fmt.Errorf("agent init client_tls reloader: %w", err)
			}
			cfg.ClientTLS.Reloader = r
			ownedReloaders = append(ownedReloaders, r)
		}
	}
	cfg.MasterAddrs = masterAddrs
	cfg.Labels = cloneStringMap(cfg.Labels)
	if len(cfg.DialOpts) > 0 {
		// 深拷贝切片，防止调用方后续修改引发并发数据竞争；空切片留给 LeaderPool 按 ClientTLS/insecure 策略填充。
		cfg.DialOpts = append([]grpc.DialOption(nil), cfg.DialOpts...)
	}
	if len(cfg.ServerOpts) > 0 {
		cfg.ServerOpts = append([]grpc.ServerOption(nil), cfg.ServerOpts...)
	}

	var dnsSrv *DNSServer
	if cfg.DNS != nil {
		dnsCfg := *cfg.DNS
		if len(cfg.DNS.UpstreamServers) > 0 {
			dnsCfg.UpstreamServers = append([]string(nil), cfg.DNS.UpstreamServers...)
		}
		cfg.DNS = &dnsCfg
		if dnsCfg.Enabled {
			dnsSrv, err = NewDNSServer(dnsCfg)
			if err != nil {
				closeOwnedReloaders()
				return nil, fmt.Errorf("agent init dns server: %w", err)
			}
		}
	}

	var svcProxy *ServiceProxy
	if cfg.ServiceProxy != nil {
		proxyCfg := *cfg.ServiceProxy
		if proxyCfg.NodeID == "" {
			proxyCfg.NodeID = cfg.NodeID
		}
		cfg.ServiceProxy = &proxyCfg
		if proxyCfg.Enabled {
			svcProxy, err = NewServiceProxy(proxyCfg)
			if err != nil {
				closeOwnedReloaders()
				return nil, fmt.Errorf("agent init service proxy: %w", err)
			}
		}
	}

	return &Agent{
		cfg:               cfg,
		drv:               drv,
		dnsServer:         dnsSrv,
		svcProxy:          svcProxy,
		ownedReloaders:    ownedReloaders,
		advertiseAddr:     cfg.AdvertiseAddr,
		managed:           make(map[string]*managedContainer),
		removedAfterStart: make(map[string]stopFence),
		wakeCh:            make(chan struct{}, 1),
		hbWakeCh:          make(chan struct{}, 1),
	}, nil
}

// DNSServer 返回 Agent 持有的可选 Cluster DNS 服务实例（未启用时返回 nil），指针在构造后不可变故并发安全。
func (a *Agent) DNSServer() *DNSServer {
	return a.dnsServer
}

// ServiceProxy 返回 Agent 持有的可选 L4 ServiceProxy 实例（未启用时返回 nil），指针在构造后不可变故并发安全。
func (a *Agent) ServiceProxy() *ServiceProxy {
	return a.svcProxy
}

// RegisterOnGRPC 将 NodeAgentService 服务端实现注册到外部提供的 gRPC Server 上（便于 bufconn 测试或宿主复用）。
func (a *Agent) RegisterOnGRPC(s *grpc.Server) {
	apiv1.RegisterNodeAgentServiceServer(s, &grpcServer{agent: a})
}

// Run 启动可选本地 gRPC 服务（当 ListenAddr 非空时先绑定并回填真实通告端口）、
// 向控制面注册并维持心跳与局部退避重启循环，直到 ctx 取消后执行优雅停机与 DeregisterNode。
func (a *Agent) Run(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	var (
		lis       net.Listener
		gs        *grpc.Server
		serveDone chan struct{}
	)
	if a.cfg.ListenAddr != "" {
		var err error
		// 先构建服务端（含 mTLS 与鉴权拦截器）再绑定端口，配置异常时 fail-fast 不占用监听端口。
		gs, err = a.newGRPCServer()
		if err != nil {
			return err
		}
		lis, err = net.Listen("tcp", a.cfg.ListenAddr)
		if err != nil {
			return fmt.Errorf("agent listen %s: %w", a.cfg.ListenAddr, err)
		}
		// 若使用 :0 动态端口，必须在 RegisterNode 前用真实监听端口回填通告地址，确保控制面可拨号回连。
		a.setAdvertiseAddr(resolveAdvertiseAddr(a.cfg.AdvertiseAddr, lis.Addr().String()))
		a.RegisterOnGRPC(gs)
		serveDone = make(chan struct{})
		go func() {
			defer close(serveDone)
			if serveErr := gs.Serve(lis); serveErr != nil && !errors.Is(serveErr, grpc.ErrServerStopped) {
				log.Printf("agent[%s]: grpc serve exited with error: %v", a.cfg.NodeID, serveErr)
			}
		}()
	}

	stopInternalGRPC := func() {
		if gs != nil {
			gs.Stop()
		}
		if lis != nil {
			_ = lis.Close()
		}
		if serveDone != nil {
			<-serveDone
		}
	}

	a.mu.Lock()
	a.lifeCtx = ctx
	a.stopping = false
	a.pendingHB = pendingHeartbeat{}
	a.mu.Unlock()

	if err := ctx.Err(); err != nil {
		a.markStopping()
		stopInternalGRPC()
		a.stopAllManaged()
		return nil
	}

	stopServiceDataPlane := func() {
		if a.svcProxy != nil {
			if err := a.svcProxy.Stop(); err != nil {
				log.Printf("agent[%s]: service proxy stop error: %v", a.cfg.NodeID, err)
			}
		}
		if a.dnsServer != nil {
			if err := a.dnsServer.Stop(); err != nil {
				log.Printf("agent[%s]: dns server stop error: %v", a.cfg.NodeID, err)
			}
		}
	}

	pool, err := apiv1.NewLeaderPool(a.cfg.MasterAddrs, a.cfg.ClientTLS, a.cfg.DialOpts, a.cfg.Dialer)
	if err != nil {
		a.markStopping()
		stopInternalGRPC()
		a.stopAllManaged()
		if ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("agent init leader pool %v: %w", a.cfg.MasterAddrs, err)
	}

	// 先挂载热轮换回调再启动自有 Reloader 监听；退出时严格按“cancel -> Close 自有 Reloader -> 注销全部回调 -> pool.Close”收尾，
	// 既保证外部传入的 Reloader 绝不被 Close，也防止轮换回调访问已关闭的连接池。
	var unregReloaders []func()
	var clientReloader *tlsx.CertReloader
	if a.cfg.ClientTLS != nil && a.cfg.ClientTLS.Reloader != nil {
		clientReloader = a.cfg.ClientTLS.Reloader
		unregReloaders = append(unregReloaders, clientReloader.AddOnChange(func() {
			if resetErr := pool.ResetConns(); resetErr != nil {
				log.Printf("agent[%s]: reset leader pool after TLS reload failed: %v", a.cfg.NodeID, resetErr)
				return
			}
			log.Printf("agent[%s]: TLS rotated, leader pool connections reset", a.cfg.NodeID)
		}))
		unregReloaders = append(unregReloaders, clientReloader.AddOnError(func(reloadErr error) {
			log.Printf("agent[%s]: client TLS reload failed (keeping last-good): %v", a.cfg.NodeID, reloadErr)
		}))
	}
	if a.cfg.ServerTLS != nil && a.cfg.ServerTLS.Reloader != nil && a.cfg.ServerTLS.Reloader != clientReloader {
		unregReloaders = append(unregReloaders, a.cfg.ServerTLS.Reloader.AddOnError(func(reloadErr error) {
			log.Printf("agent[%s]: server TLS reload failed (keeping last-good): %v", a.cfg.NodeID, reloadErr)
		}))
	}
	watchCtx, watchCancel := context.WithCancel(ctx)
	for _, r := range a.ownedReloaders {
		r.StartWatch(watchCtx, a.cfg.TLSReloadInterval, true)
	}
	var tlsStopOnce sync.Once
	stopTLSWatch := func() {
		tlsStopOnce.Do(func() {
			watchCancel()
			for _, r := range a.ownedReloaders {
				_ = r.Close()
			}
			for _, unreg := range unregReloaders {
				unreg()
			}
			unregReloaders = nil
		})
	}

	if a.dnsServer != nil {
		if err := a.dnsServer.Start(ctx); err != nil {
			a.markStopping()
			stopInternalGRPC()
			a.stopAllManaged()
			stopTLSWatch()
			_ = pool.Close()
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("agent start dns server: %w", err)
		}
	}
	if a.svcProxy != nil {
		if err := a.svcProxy.Start(ctx); err != nil {
			a.markStopping()
			stopInternalGRPC()
			a.stopAllManaged()
			stopServiceDataPlane()
			stopTLSWatch()
			_ = pool.Close()
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("agent start service proxy: %w", err)
		}
	}

	log.Printf("agent[%s]: started (masters=%v, advertise=%s, driver=%s)",
		a.cfg.NodeID, a.cfg.MasterAddrs, a.getAdvertiseAddr(), a.drv.Name())

	// 将耗时的容器对账/启停/退避重启拆分为独立 reconcileWorker 协程，
	// 使心跳发送循环仅短锁 a.mu 读取快照并准时续租，绝不会因慢 Stop(SIGTERM->SIGKILL) 突破 LeaseTTL。
	workerCtx, workerCancel := context.WithCancel(ctx)
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		a.runReconcileWorker(workerCtx)
	}()

	var (
		gcCancel context.CancelFunc
		gcDone   chan struct{}
	)
	if a.cfg.DiskPressure.Enabled {
		var gcCtx context.Context
		gcCtx, gcCancel = context.WithCancel(ctx)
		gcDone = make(chan struct{})
		go func() {
			defer close(gcDone)
			a.runGCLoop(gcCtx)
		}()
	}

	hbInterval := defaultHeartbeatInterval
	registered := false
	hbTimer := time.NewTimer(0)
	defer stopTimer(hbTimer)

	resetHeartbeatTimer := func(d time.Duration) {
		stopTimer(hbTimer)
		hbTimer.Reset(d)
	}

loop:
	for {
		if ctx.Err() != nil {
			break loop
		}

		if !registered {
			interval, regErr := a.registerOnce(ctx, pool)
			if regErr != nil {
				if ctx.Err() != nil {
					break loop
				}
				log.Printf("agent[%s]: register to %v failed: %v (retrying in %s)",
					a.cfg.NodeID, a.cfg.MasterAddrs, regErr, defaultRetryInterval)
				if !sleepWithContext(ctx, defaultRetryInterval) {
					break loop
				}
				continue
			}
			registered = true
			if interval > 0 {
				hbInterval = interval
			}
			log.Printf("agent[%s]: registered (heartbeat_interval=%s)", a.cfg.NodeID, hbInterval)
			// 注册成功后立即发首拍心跳，快速同步存量分配或清理指令。
			resetHeartbeatTimer(0)
		}

		select {
		case <-ctx.Done():
			break loop
		case <-a.hbWakeCh:
			// 磁盘压力状态翻转时立即触发心跳上报，缩短节点污点生效与摘除延迟。
			resetHeartbeatTimer(0)
		case <-hbTimer.C:
			hbErr := a.heartbeatOnce(ctx, pool)
			if hbErr != nil {
				if ctx.Err() != nil {
					break loop
				}
				log.Printf("agent[%s]: heartbeat failed: %v", a.cfg.NodeID, hbErr)
				code := status.Code(hbErr)
				// 控制面重启丢内存、选主空档切主或节点失联重建时，重新执行幂等 RegisterNode 以恢复节点记录。
				if code == codes.NotFound || code == codes.Unavailable || code == codes.FailedPrecondition {
					registered = false
				}
				resetHeartbeatTimer(defaultRetryInterval)
				continue
			}
			resetHeartbeatTimer(hbInterval)
		}
	}

	// 优雅退出顺序：先置 stopping -> 关闭入站 gRPC 阻止新 Dispatch/StreamLogs ->
	// 取消并等待 reconcileWorker 与 GC 协程退出 -> 并发停止全部托管容器 ->
	// 再停止 ServiceProxy 与 DNSServer（确保运行中容器退场前仍可访问 DNS/VIP）->
	// best-effort DeregisterNode -> 停止 TLS 监听并注销回调 -> 关闭连接池。
	a.markStopping()
	stopInternalGRPC()
	workerCancel()
	if gcCancel != nil {
		gcCancel()
	}
	<-workerDone
	if gcDone != nil {
		<-gcDone
	}
	a.stopAllManaged()
	stopServiceDataPlane()
	a.deregisterBestEffort(pool)
	stopTLSWatch()
	_ = pool.Close()
	log.Printf("agent[%s]: stopped gracefully", a.cfg.NodeID)
	return nil
}

// runReconcileWorker 串行执行状态巡检、心跳响应收敛与局部退避重启，
// 所有底层 RuntimeDriver 阻塞操作均局限在本协程内，避免阻塞心跳发送协程。
func (a *Agent) runReconcileWorker(ctx context.Context) {
	var backoffTimer *time.Timer
	defer func() {
		stopTimer(backoffTimer)
	}()

	resetBackoffTimer := func() <-chan time.Time {
		earliest, ok := a.earliestBackoff()
		if !ok {
			stopTimer(backoffTimer)
			return nil
		}
		wait := time.Until(earliest)
		if wait < 0 {
			wait = 0
		}
		if backoffTimer == nil {
			backoffTimer = time.NewTimer(wait)
		} else {
			stopTimer(backoffTimer)
			backoffTimer.Reset(wait)
		}
		return backoffTimer.C
	}

	for {
		if ctx.Err() != nil || a.isStopping() {
			return
		}
		// 每轮循环开头优先排空待处理心跳，随后立即消费亚心跳存活探针失败，避免等待下一次心跳周期。
		if pending, ok := a.takePendingHeartbeat(); ok {
			a.reconcilePendingHeartbeat(ctx, pending)
			continue
		}
		if a.hasPendingLivenessFailure() {
			a.reconcileLivenessFailures(ctx)
			continue
		}
		backoffCh := resetBackoffTimer()
		select {
		case <-ctx.Done():
			return
		case <-backoffCh:
			a.retryDueBackoffs(ctx)
		case <-a.wakeCh:
		}
	}
}

func (a *Agent) reconcilePendingHeartbeat(ctx context.Context, pending pendingHeartbeat) {
	a.reconcileMu.Lock()
	defer a.reconcileMu.Unlock()
	if ctx.Err() != nil || a.isStopping() {
		return
	}
	a.refreshManagedLocked(ctx)
	if ctx.Err() != nil || a.isStopping() {
		return
	}
	a.applyHeartbeatRespLocked(ctx, &apiv1.HeartbeatResp{
		DesiredAssignments: pending.desired,
		FenceStops:         pending.fences,
	}, pending.hbSeq)
	// 不再因 a.hasPendingHeartbeat() 全局让出，交由 handleLivenessFailuresLocked 按容器精确暂缓
	// 被 pendingHB 明确围栏、停机或换代的目标，避免持续慢对账 + 无变更心跳下存活失败被无限饿死。
	if ctx.Err() != nil || a.isStopping() {
		return
	}
	a.handleLivenessFailuresLocked(ctx)
}

func (a *Agent) registerOnce(ctx context.Context, pool *apiv1.LeaderPool) (time.Duration, error) {
	var resp *apiv1.RegisterNodeResp
	err := pool.Invoke(ctx, true, func(callCtx context.Context, cc *grpc.ClientConn, setHeaderTrailer func(*metadata.MD, *metadata.MD) []grpc.CallOption) error {
		// 每次故障转移尝试独立分配 RPC 超时，避免首个卡死节点耗尽后续候选的拨号预算。
		rpcCtx, cancel := context.WithTimeout(callCtx, defaultRPCTimeout)
		defer cancel()
		var header, trailer metadata.MD
		var rpcErr error
		resp, rpcErr = apiv1.NewAgentControlServiceClient(cc).RegisterNode(rpcCtx, &apiv1.RegisterNodeReq{
			NodeID:         a.cfg.NodeID,
			Address:        a.getAdvertiseAddr(),
			Capacity:       a.cfg.Capacity,
			PortRangeStart: a.cfg.PortRangeStart,
			PortRangeEnd:   a.cfg.PortRangeEnd,
			Labels:         cloneStringMap(a.cfg.Labels),
		}, setHeaderTrailer(&header, &trailer)...)
		return rpcErr
	})
	if err != nil {
		return 0, err
	}
	if resp != nil && resp.HeartbeatIntervalMs > 0 {
		return time.Duration(resp.HeartbeatIntervalMs) * time.Millisecond, nil
	}
	return defaultHeartbeatInterval, nil
}

func (a *Agent) heartbeatOnce(ctx context.Context, pool *apiv1.LeaderPool) error {
	// 仅短锁 a.mu 读取上报快照、待发送事件批次与变更序号，完全不触碰 reconcileMu 或在锁内执行 RuntimeDriver I/O，
	// 确保即使其他容器正在执行长耗时 SIGTERM->SIGKILL 或启停操作，心跳仍能准时续租。
	hbSeq, reports, runningTargets, events, dropBase, sentCount := a.snapshotHeartbeatLocked()
	if ctx.Err() != nil {
		return ctx.Err()
	}

	// 在 a.mu 锁外按短超时采集运行中容器 Stats，避免单个慢驱动或系统调用拖慢全局锁。
	a.attachStats(ctx, reports, runningTargets)
	if ctx.Err() != nil {
		return ctx.Err()
	}

	var resp *apiv1.HeartbeatResp
	knownRev := a.knownServicesRev.Load()
	var (
		diskPressurePtr *bool
		diskNoExecute   bool
	)
	// 仅在启用磁盘压力检测时携带指针字段，关闭状态下维持 nil 以保持 100% 向后兼容。
	if a.cfg.DiskPressure.Enabled {
		pressure := a.diskPressure.Load()
		diskPressurePtr = &pressure
		diskNoExecute = a.cfg.DiskPressure.EvictNoExecute
	}
	err := pool.Invoke(ctx, true, func(callCtx context.Context, cc *grpc.ClientConn, setHeaderTrailer func(*metadata.MD, *metadata.MD) []grpc.CallOption) error {
		// 心跳携稳定 AgentEvent.ID 且服务端按 ID 去重，允许切主期间跨候选重试。
		rpcCtx, cancel := context.WithTimeout(callCtx, defaultRPCTimeout)
		defer cancel()
		var header, trailer metadata.MD
		var rpcErr error
		resp, rpcErr = apiv1.NewAgentControlServiceClient(cc).Heartbeat(rpcCtx, &apiv1.HeartbeatReq{
			NodeID:                a.cfg.NodeID,
			Containers:            reports,
			Events:                events,
			KnownServicesRevision: knownRev,
			DiskPressure:          diskPressurePtr,
			DiskPressureNoExecute: diskNoExecute,
		}, setHeaderTrailer(&header, &trailer)...)
		return rpcErr
	})
	if err != nil {
		return err
	}

	// 仅在 Heartbeat RPC 成功返回后精确清除已发送前缀，保证切主、FailedPrecondition 或 Unavailable 时事件不丢失。
	if sentCount > 0 {
		a.mu.Lock()
		a.ackPendingEventsLocked(dropBase, sentCount)
		a.mu.Unlock()
	}

	if ctx.Err() != nil || a.isStopping() {
		return ctx.Err()
	}
	// 在 reconcileMu 与 a.mu 锁外直接同步服务目录快照至本机 DNS 与 ServiceProxy，
	// 避免慢镜像拉取或容器停机阻塞服务发现与故障端点摘除。
	a.applyServicesSnapshot(resp)
	a.enqueuePendingHeartbeat(resp, hbSeq)
	return nil
}

// applyServicesSnapshot 在完全不持有 reconcileMu/mu 的前提下原子推送集群服务快照。
// 即使 ClusterServices 为空（如最后一个 Service 被删除），只要 ServicesRevision 推进或携带了显式切片即触发更新。
func (a *Agent) applyServicesSnapshot(resp *apiv1.HeartbeatResp) {
	if resp == nil || resp.ServicesRevision == 0 {
		return
	}
	prevRev := a.knownServicesRev.Load()
	if resp.ServicesRevision != prevRev || resp.ClusterServices != nil {
		if a.dnsServer != nil {
			a.dnsServer.UpdateSnapshot(resp.ServicesRevision, resp.ClusterServices)
		}
		if a.svcProxy != nil {
			a.svcProxy.UpdateSnapshot(resp.ServicesRevision, resp.ClusterServices)
		}
		a.knownServicesRev.Store(resp.ServicesRevision)
	}
}

type runningTarget struct {
	id    string
	epoch uint64
}

func (a *Agent) attachStats(ctx context.Context, reports []apiv1.ContainerStatusReport, targets []runningTarget) {
	if len(targets) == 0 {
		return
	}
	reportIdx := make(map[runningTarget]int, len(reports))
	for i, rep := range reports {
		reportIdx[runningTarget{id: rep.ContainerID, epoch: rep.Epoch}] = i
	}
	// 整批运行中容器共享单次心跳的 Stats 总采样预算，避免多慢驱动串联累加超时拖垮租约续期。
	totalCtx, totalCancel := context.WithTimeout(ctx, statsSampleTimeout)
	defer totalCancel()

	for i, t := range targets {
		if totalCtx.Err() != nil {
			if ctx.Err() == nil {
				log.Printf("agent[%s]: stats batch budget (%s) exhausted before sampling %d remaining container(s)",
					a.cfg.NodeID, statsSampleTimeout, len(targets)-i)
			}
			return
		}
		idx, ok := reportIdx[t]
		if !ok {
			continue
		}
		st, err := a.drv.Stats(totalCtx, t.id)
		if err != nil {
			if ctx.Err() != nil || totalCtx.Err() != nil {
				return
			}
			// 容器可能在快照与采样之间刚退出，忽略单个采集失败而不阻断心跳续租。
			if !errors.Is(err, runtime.ErrContainerNotFound) {
				log.Printf("agent[%s]: collect stats for %s failed: %v", a.cfg.NodeID, t.id, err)
			}
			continue
		}
		// 快照与锁外 Stats 采样之间若发生 DispatchContainer 换代，丢弃跨代样本避免错挂旧/新 Epoch 指标。
		if st.Epoch != 0 && st.Epoch != t.epoch {
			log.Printf("agent[%s]: drop cross-epoch stats for %s (target_epoch=%d stats_epoch=%d)",
				a.cfg.NodeID, t.id, t.epoch, st.Epoch)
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
		reports[idx].Stats = &st
	}
}

func (a *Agent) enqueuePendingHeartbeat(resp *apiv1.HeartbeatResp, hbSeq uint64) {
	if resp == nil {
		return
	}
	a.mu.Lock()
	a.pendingHB.desired = append([]apiv1.ContainerAssignment(nil), resp.DesiredAssignments...)
	if len(resp.FenceStops) > 0 {
		// 合并尚未被 reconcileWorker 消费的 FenceStops，避免高频心跳覆盖丢弃单次围栏清理指令。
		for _, fs := range resp.FenceStops {
			if !containsFenceStop(a.pendingHB.fences, fs) {
				a.pendingHB.fences = append(a.pendingHB.fences, fs)
			}
		}
	}
	if hbSeq >= a.pendingHB.hbSeq {
		a.pendingHB.hbSeq = hbSeq
	}
	a.pendingHB.hasData = true
	a.mu.Unlock()
	a.signalWake()
}

func (a *Agent) takePendingHeartbeat() (pendingHeartbeat, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.pendingHB.hasData {
		return pendingHeartbeat{}, false
	}
	out := a.pendingHB
	a.pendingHB = pendingHeartbeat{}
	return out, true
}

func containsFenceStop(list []apiv1.FenceStop, target apiv1.FenceStop) bool {
	for _, item := range list {
		if item.ContainerID == target.ContainerID && item.Epoch == target.Epoch {
			return true
		}
	}
	return false
}

// refreshManagedLocked 仅巡检当前标记为 ActualRunning 的容器并同步真实 Inspect 状态；
// 跳过处于 ActualStarting 退避等待期的容器，避免重复消费 RestartCount。
func (a *Agent) refreshManagedLocked(ctx context.Context) {
	type target struct {
		id    string
		epoch uint64
		entry *managedContainer
	}
	a.mu.Lock()
	targets := make([]target, 0, len(a.managed))
	for _, entry := range a.managed {
		if entry.State == domain.ActualRunning && !entry.PermanentFail {
			targets = append(targets, target{id: entry.ID, epoch: entry.Epoch, entry: entry})
		}
	}
	a.mu.Unlock()

	sort.Slice(targets, func(i, j int) bool {
		return targets[i].id < targets[j].id
	})

	now := time.Now()
	for _, t := range targets {
		if ctx.Err() != nil {
			return
		}
		st, err := a.drv.Inspect(ctx, t.id)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if errors.Is(err, runtime.ErrContainerNotFound) {
				// 运行时实例意外消失时按非零退出交由重启策略裁决，避免持续误报 ActualRunning。
				a.handleExitLocked(t.entry, runtime.RuntimeStatus{
					ID:       t.id,
					Epoch:    t.epoch,
					State:    runtime.StateExited,
					ExitCode: -1,
					Message:  "container disappeared from runtime",
				}, now, false)
			} else {
				log.Printf("agent[%s]: inspect container %s failed: %v", a.cfg.NodeID, t.id, err)
			}
			continue
		}

		if st.State == runtime.StateExited || st.State == runtime.StateFailed {
			a.handleExitLocked(t.entry, st, now, false)
			continue
		}

		a.mu.Lock()
		if a.managed[t.id] == t.entry && t.entry.State == domain.ActualRunning {
			t.entry.Pid = st.Pid
			t.entry.AssignedPorts = clonePorts(st.AssignedPorts)
			t.entry.IPAddress = st.IPAddress
			t.entry.LastMessage = st.Message
		}
		a.mu.Unlock()
	}
}

func (a *Agent) snapshotHeartbeatLocked() (uint64, []apiv1.ContainerStatusReport, []runningTarget, []apiv1.AgentEvent, uint64, int) {
	a.mu.Lock()
	defer a.mu.Unlock()

	reports := make([]apiv1.ContainerStatusReport, 0, len(a.managed))
	runningTargets := make([]runningTarget, 0, len(a.managed))
	for _, entry := range a.managed {
		// 兜底防线：严禁向控制面上报空状态或 ActualPending，以免触发 Store 回退清空 NodeID/DiskMB。
		state := entry.State
		if state == "" || state == domain.ActualPending {
			state = domain.ActualStarting
		}
		ready := entry.Ready && state == domain.ActualRunning
		reports = append(reports, apiv1.ContainerStatusReport{
			ContainerID:   entry.ID,
			Epoch:         entry.Epoch,
			ActualState:   state,
			Pid:           entry.Pid,
			ExitCode:      entry.LastExitCode,
			Message:       entry.LastMessage,
			AssignedPorts: clonePorts(entry.AssignedPorts),
			IPAddress:     entry.IPAddress,
			Ready:         ready,
			ProbeMessage:  entry.ProbeMessage,
			RestartCount:  entry.RestartCount,
		})
		if state == domain.ActualRunning && !entry.PermanentFail {
			runningTargets = append(runningTargets, runningTarget{id: entry.ID, epoch: entry.Epoch})
		}
	}
	sort.Slice(reports, func(i, j int) bool {
		return reports[i].ContainerID < reports[j].ContainerID
	})
	sort.Slice(runningTargets, func(i, j int) bool {
		return runningTargets[i].id < runningTargets[j].id
	})

	var events []apiv1.AgentEvent
	if len(a.pendingEvents) > 0 {
		events = append([]apiv1.AgentEvent(nil), a.pendingEvents...)
	}
	return a.mutationSeq, reports, runningTargets, events, a.pendingEventsDropped, len(events)
}

// applyHeartbeatRespLocked 按严格顺序收敛心跳指令：
// A. 执行 FenceStops（强制 Stop + Remove 僵尸与待删除实例）；
// B. 隐式停机不在 DesiredAssignments 中且未在本次心跳后被本地新变更的活跃容器（仅 Stop 不 Remove）；
// C. 幂等补齐 DesiredAssignments（新分配、高 Epoch 唤醒或已到期的局部退避重启）。
func (a *Agent) applyHeartbeatRespLocked(ctx context.Context, resp *apiv1.HeartbeatResp, hbSeq uint64) {
	if resp == nil {
		return
	}

	fencedOrFailedInBatch := make(map[string]struct{}, len(resp.FenceStops))
	for _, fs := range resp.FenceStops {
		if ctx.Err() != nil {
			return
		}
		if fenced, skipRestart := a.executeFenceStopLocked(ctx, fs); fenced || skipRestart {
			fencedOrFailedInBatch[fs.ContainerID] = struct{}{}
		}
	}

	desiredMap := make(map[string]apiv1.ContainerAssignment, len(resp.DesiredAssignments))
	desiredIDs := make([]string, 0, len(resp.DesiredAssignments))
	for _, assign := range resp.DesiredAssignments {
		if assign.ContainerID == "" {
			continue
		}
		if _, dup := desiredMap[assign.ContainerID]; !dup {
			desiredIDs = append(desiredIDs, assign.ContainerID)
		}
		desiredMap[assign.ContainerID] = assign
	}
	sort.Strings(desiredIDs)

	// Step B: 隐式 DesiredStopped —— 停止但不 Remove，以便 Heartbeat 上报 ActualStopped 且保留磁盘。
	a.mu.Lock()
	var toStop []*managedContainer
	for _, entry := range a.managed {
		if _, wanted := desiredMap[entry.ID]; wanted {
			continue
		}
		// 若该容器在心跳发出后刚被本地 DispatchContainer 更新，跳过本轮隐式停机避免误杀。
		if entry.mutationSeq > hbSeq {
			continue
		}
		if entry.State == domain.ActualStarting || entry.State == domain.ActualRunning || entry.State == domain.ActualStopping {
			toStop = append(toStop, entry)
		}
	}
	a.mu.Unlock()

	sort.Slice(toStop, func(i, j int) bool {
		return toStop[i].ID < toStop[j].ID
	})
	for _, entry := range toStop {
		if ctx.Err() != nil {
			return
		}
		// 停机前立即失效并取消该容器探针与在途异步镜像拉取，防止停机窗口内误触发 liveness 重启、拉取复活或覆盖 Ready 状态。
		a.mu.Lock()
		var unpin func()
		if a.managed[entry.ID] == entry {
			unpin = a.cancelPullLocked(entry)
			a.cancelProbeLocked(entry, true)
			entry.Ready = false
		}
		a.mu.Unlock()
		if unpin != nil {
			unpin()
		}
		if err := a.drv.Stop(ctx, entry.ID, defaultGracePeriod); err != nil {
			if ctx.Err() != nil {
				return
			}
			a.deferRestartAfterStopFailure(entry)
			log.Printf("agent[%s]: implicit stop container %s failed: %v", a.cfg.NodeID, entry.ID, err)
			continue
		}
		a.mu.Lock()
		if a.managed[entry.ID] == entry {
			entry.State = domain.ActualStopped
			entry.Ready = false
			entry.ProbeMessage = ""
			entry.Pid = 0
			entry.AssignedPorts = nil
			entry.NextRestartAt = time.Time{}
			entry.LastMessage = "stopped by desired state"
			entry.mutationSeq = a.nextSeqLocked()
		}
		a.mu.Unlock()
	}

	// Step C: 收敛期望分配清单。
	now := time.Now()
	for _, id := range desiredIDs {
		if ctx.Err() != nil {
			return
		}
		if _, skip := fencedOrFailedInBatch[id]; skip {
			continue
		}
		assign := desiredMap[id]
		if a.isBlockedByRemovalLocked(assign.ContainerID, assign.Epoch, hbSeq) {
			continue
		}

		a.mu.Lock()
		entry, exists := a.managed[id]
		var (
			entryEpoch uint64
			entryState domain.ActualState
			permFail   bool
			pulling    bool
			nextRetry  time.Time
		)
		if exists {
			entryEpoch = entry.Epoch
			entryState = entry.State
			permFail = entry.PermanentFail
			pulling = entry.pulling
			nextRetry = entry.NextRestartAt
		}
		a.mu.Unlock()

		if !exists {
			a.startNewAssignmentLocked(ctx, assign, nil)
			continue
		}
		if assign.Epoch < entryEpoch {
			// 忽略在途旧心跳携带的低 Epoch 分配，防止回退覆盖高 Epoch 实例。
			continue
		}
		if assign.Epoch > entryEpoch {
			a.startNewAssignmentLocked(ctx, assign, entry)
			continue
		}
		// 相同 Epoch 下已进入终态时不再重启，等待控制面消费终态心跳后移出 DesiredAssignments。
		if permFail || entryState == domain.ActualStopped || entryState == domain.ActualFailed {
			continue
		}
		// 异步镜像拉取期间跳过心跳重试触发，避免重复派生 EnsureImage 或误清理在途拉取状态。
		if entryState == domain.ActualStarting && !pulling && (nextRetry.IsZero() || !now.Before(nextRetry)) {
			a.restartBackoffEntryLocked(ctx, entry)
		}
	}

	// 清理已被本轮心跳时间点覆盖的删除围栏记录，防止 map 无限增长。
	a.mu.Lock()
	for id, fence := range a.removedAfterStart {
		if fence.seq <= hbSeq {
			delete(a.removedAfterStart, id)
		}
	}
	a.mu.Unlock()
}

// executeFenceStopLocked 执行单次围栏清理；返回 fenced 表示已完成停删，
// skipRestart 为 true 时（含已围栏及匹配当前实例的 Stop/Remove 失败）要求本拍 Step C 跳过重启/重拉。
func (a *Agent) executeFenceStopLocked(ctx context.Context, fs apiv1.FenceStop) (fenced bool, skipRestart bool) {
	if fs.ContainerID == "" {
		return false, false
	}

	a.mu.Lock()
	entry, exists := a.managed[fs.ContainerID]
	var entryEpoch uint64
	if exists {
		entryEpoch = entry.Epoch
	}
	a.mu.Unlock()

	if exists {
		// 围栏指定了非零 Epoch 且与本地新 Epoch 不匹配时，严禁误杀新实例。
		if fs.Epoch != 0 && entryEpoch != fs.Epoch {
			log.Printf("agent[%s]: ignore stale fence stop for container %s (fence_epoch=%d local_epoch=%d reason=%s)",
				a.cfg.NodeID, fs.ContainerID, fs.Epoch, entryEpoch, fs.Reason)
			return false, false
		}
		a.mu.Lock()
		var unpin func()
		if a.managed[fs.ContainerID] == entry {
			unpin = a.cancelPullLocked(entry)
			a.cancelProbeLocked(entry, true)
			entry.Ready = false
		}
		a.mu.Unlock()
		if unpin != nil {
			unpin()
		}
		if err := a.drv.Stop(ctx, fs.ContainerID, defaultGracePeriod); err != nil {
			// cancelPullLocked 已复位 pulling，若 Stop 临时失败需推迟 NextRestartAt 并跳过本拍 Step C，避免立刻重拉。
			a.deferRestartAfterStopFailure(entry)
			log.Printf("agent[%s]: fence stop container %s failed: %v", a.cfg.NodeID, fs.ContainerID, err)
			return false, true
		}
		if err := a.drv.Remove(ctx, fs.ContainerID); err != nil {
			// Stop 成功但 Remove 失败时暂留托管记录（转为 ActualStopped 终态），确保下轮心跳继续重试清理而非误重启或提前确认删除。
			log.Printf("agent[%s]: fence remove container %s failed: %v", a.cfg.NodeID, fs.ContainerID, err)
			a.markStoppedOnRemoveFailure(entry, fmt.Sprintf("fence remove failed: %v", err))
			return false, true
		}
		fenceEpoch := fs.Epoch
		if fenceEpoch == 0 {
			fenceEpoch = entryEpoch
		}
		a.mu.Lock()
		if a.managed[fs.ContainerID] == entry {
			delete(a.managed, fs.ContainerID)
		}
		a.removedAfterStart[fs.ContainerID] = stopFence{epoch: fenceEpoch, seq: a.nextSeqLocked()}
		a.mu.Unlock()
		log.Printf("agent[%s]: fenced and removed container %s (epoch=%d reason=%s)",
			a.cfg.NodeID, fs.ContainerID, fenceEpoch, fs.Reason)
		return true, true
	}

	// 不在 managed 中的实例也执行 best-effort Inspect 核对与清理，以消除重启遗留或注入的孤儿僵尸容器。
	st, err := a.drv.Inspect(ctx, fs.ContainerID)
	if err != nil {
		if !errors.Is(err, runtime.ErrContainerNotFound) {
			log.Printf("agent[%s]: inspect unmanaged fenced container %s failed: %v", a.cfg.NodeID, fs.ContainerID, err)
		}
		return false, false
	}
	if fs.Epoch != 0 && st.Epoch != 0 && st.Epoch != fs.Epoch {
		log.Printf("agent[%s]: ignore stale fence stop for unmanaged container %s (fence_epoch=%d runtime_epoch=%d)",
			a.cfg.NodeID, fs.ContainerID, fs.Epoch, st.Epoch)
		return false, false
	}
	if err := a.drv.Stop(ctx, fs.ContainerID, defaultGracePeriod); err != nil {
		log.Printf("agent[%s]: fence stop unmanaged container %s failed: %v", a.cfg.NodeID, fs.ContainerID, err)
		return false, true
	}
	if err := a.drv.Remove(ctx, fs.ContainerID); err != nil {
		log.Printf("agent[%s]: fence remove unmanaged container %s failed: %v", a.cfg.NodeID, fs.ContainerID, err)
		return false, true
	}
	log.Printf("agent[%s]: fenced and removed unmanaged container %s (epoch=%d reason=%s)",
		a.cfg.NodeID, fs.ContainerID, fs.Epoch, fs.Reason)
	return true, true
}

func (a *Agent) startNewAssignmentLocked(ctx context.Context, assign apiv1.ContainerAssignment, oldEntry *managedContainer) (string, bool) {
	if oldEntry != nil {
		// 替换旧 Epoch 前先取消旧代次在途镜像拉取并失效旧探针，避免旧拉取/旧探针在停机移除期间回写状态。
		a.mu.Lock()
		var unpin func()
		if a.managed[assign.ContainerID] == oldEntry {
			unpin = a.cancelPullLocked(oldEntry)
			a.cancelProbeLocked(oldEntry, true)
			oldEntry.Ready = false
		}
		a.mu.Unlock()
		if unpin != nil {
			unpin()
		}
		// 更高 Epoch 接管前先彻底停止并移除旧实例，防止端口占用冲突或旧进程残留。
		if err := a.drv.Stop(ctx, assign.ContainerID, defaultGracePeriod); err != nil {
			a.deferRestartAfterStopFailure(oldEntry)
			log.Printf("agent[%s]: stop old epoch %d container %s failed: %v",
				a.cfg.NodeID, oldEntry.Epoch, assign.ContainerID, err)
			return err.Error(), false
		}
		if err := a.drv.Remove(ctx, assign.ContainerID); err != nil {
			log.Printf("agent[%s]: remove old epoch %d container %s failed: %v",
				a.cfg.NodeID, oldEntry.Epoch, assign.ContainerID, err)
			// Stop 已成功而 Remove 失败时，将旧 Epoch 锁定为终态 Stopped，避免下轮巡检误按旧规格重启。
			a.markStoppedOnRemoveFailure(oldEntry, fmt.Sprintf("remove old epoch %d failed: %v", oldEntry.Epoch, err))
			return err.Error(), false
		}
	}

	entry := &managedContainer{
		ID:        assign.ContainerID,
		Namespace: domain.NormalizeNamespace(assign.Namespace),
		// 与 Namespace 一并按分配记录更新，覆盖 DispatchContainer 与心跳对账的首次拉起及 Epoch 换代。
		Hostname: strings.TrimSpace(assign.Hostname),
		Epoch:    assign.Epoch,
		Spec:     assign.Spec.Normalized(),
		State:    domain.ActualStarting,
	}
	a.mu.Lock()
	entry.mutationSeq = a.nextSeqLocked()
	a.managed[entry.ID] = entry
	delete(a.removedAfterStart, entry.ID)
	a.mu.Unlock()

	msg := a.dispatchOrPullLocked(ctx, entry)
	return msg, true
}

func (a *Agent) restartBackoffEntryLocked(ctx context.Context, entry *managedContainer) {
	a.mu.Lock()
	if a.managed[entry.ID] != entry || entry.State != domain.ActualStarting || entry.PermanentFail || entry.pulling {
		a.mu.Unlock()
		return
	}
	a.mu.Unlock()

	if err := a.drv.Remove(ctx, entry.ID); err != nil {
		if ctx.Err() != nil {
			return
		}
		log.Printf("agent[%s]: remove exited container %s before restart failed: %v", a.cfg.NodeID, entry.ID, err)
		a.mu.Lock()
		if a.managed[entry.ID] == entry && entry.State == domain.ActualStarting && !entry.PermanentFail && !entry.pulling {
			entry.NextRestartAt = time.Now().Add(defaultRetryInterval)
			entry.LastMessage = fmt.Sprintf("remove before restart failed: %v", err)
			entry.mutationSeq = a.nextSeqLocked()
		}
		a.mu.Unlock()
		a.signalWake()
		return
	}
	// 退避重试同样经由 dispatchOrPullLocked，确保临时拉取失败后的重试也异步执行而不阻塞 reconcileMu。
	a.dispatchOrPullLocked(ctx, entry)
}

// dispatchOrPullLocked 在持有 reconcileMu 的前提下决定同步启动或发起异步镜像拉取。
// 严禁在持有 reconcileMu 或 a.mu 期间调用 EnsureImage，避免慢速网络下载卡住心跳收敛与围栏清理。
func (a *Agent) dispatchOrPullLocked(ctx context.Context, entry *managedContainer) string {
	a.mu.Lock()
	if a.managed[entry.ID] != entry || entry.PermanentFail || entry.State != domain.ActualStarting {
		a.mu.Unlock()
		return ""
	}
	if entry.pulling {
		msg := entry.LastMessage
		a.mu.Unlock()
		return msg
	}
	image := entry.Spec.Image
	hasExistingPin := entry.pullUnpin != nil
	a.mu.Unlock()

	// 若驱动支持 ImagePinDriver 且当前 entry 尚未持有前序异步拉取的 pullUnpin，
	// 必须在调用 IsImageReady 之前先取得镜像 Pin（且不在 a.mu 锁内）：
	// 消除“gcCheckOnce 先快照 protectedSet -> IsImageReady 命中缓存 -> GC 删除镜像 -> CreateAndStart 前才 Pin”的 TOCTOU 竞态。
	var unpin func()
	if !hasExistingPin {
		if pinDrv, ok := a.drv.(ImagePinDriver); ok {
			var pinErr error
			unpin, pinErr = pinDrv.PinImage(image)
			if pinErr != nil {
				a.handleStartErrorLocked(entry, pinErr, time.Now())
				return pinErr.Error()
			}
		}
	}

	imgDrv, hasImgDrv := a.drv.(runtime.ImageDriver)
	if !hasImgDrv || imgDrv.IsImageReady(image) {
		return a.launchContainerLocked(ctx, entry, unpin)
	}

	a.mu.Lock()
	if a.managed[entry.ID] != entry || entry.PermanentFail || entry.State != domain.ActualStarting || a.stopping {
		a.mu.Unlock()
		if unpin != nil {
			unpin()
		}
		return ""
	}
	if entry.pulling {
		msg := entry.LastMessage
		a.mu.Unlock()
		if unpin != nil {
			unpin()
		}
		return msg
	}
	// 拉取上下文派生自 Agent 生命周期上下文（而非单次 Dispatch RPC 或短周期 backoff ctx），
	// 避免 RPC 返回后拉取被误取消，同时确保 Agent 优雅退出时联动中止在途下载。
	parentCtx := a.lifeCtx
	if parentCtx == nil {
		parentCtx = context.Background()
	}
	if parentCtx.Err() != nil {
		a.mu.Unlock()
		if unpin != nil {
			unpin()
		}
		return parentCtx.Err().Error()
	}
	pullCtx, pullCancel := context.WithCancel(parentCtx)
	msg := fmt.Sprintf("pulling image %s", image)
	// 若本次新申请了 unpin 且此前遗留旧 pullUnpin，先替换再在锁外释放旧 pin，确保零空窗期；
	// 若本次复用了前序异步拉取保留的 pullUnpin（unpin == nil），则继续保留以免丢失保护。
	var oldUnpin func()
	if unpin != nil {
		oldUnpin = entry.pullUnpin
		entry.pullUnpin = unpin
	}
	entry.pullGen++
	pullGen := entry.pullGen
	entry.pulling = true
	entry.pullCancel = pullCancel
	entry.NextRestartAt = time.Time{}
	entry.LastMessage = msg
	entry.mutationSeq = a.nextSeqLocked()
	a.recordEventLocked(domain.EventNormal, "ImagePulling", entry.ID, entry.Epoch, msg)
	a.mu.Unlock()
	if oldUnpin != nil {
		oldUnpin()
	}

	go a.runAsyncPull(pullCtx, pullCancel, imgDrv, entry, image, pullGen)
	return msg
}

// runAsyncPull 在锁外执行镜像拉取；返回后在单一 a.mu 临界区内完成代次/取消/停机核验与状态转移，
// 防止与 Stop、Fence、Epoch 替换或退避定时器产生竞态。
// 拉取成功时故意保留 entry.pullUnpin 至 launchContainerLocked 完成，彻底消除拉取与启动交接间的 GC 误删窗口。
func (a *Agent) runAsyncPull(pullCtx context.Context, pullCancel context.CancelFunc, imgDrv runtime.ImageDriver, entry *managedContainer, image string, pullGen uint64) {
	defer pullCancel()

	err := imgDrv.EnsureImage(pullCtx, image)
	if err == nil && pullCtx.Err() == nil && !imgDrv.IsImageReady(image) {
		// 在锁外复核本地镜像就绪态，防止异常驱动返回 nil 但镜像仍未就绪导致热循环重拉。
		err = fmt.Errorf("image %q is not ready after EnsureImage completed", image)
	}
	now := time.Now()

	a.mu.Lock()
	if entry.pullGen != pullGen {
		// 已被 cancelPullLocked 取消或被新一轮拉取替代，不得触碰当前代次的 pulling/pullUnpin 状态。
		a.mu.Unlock()
		return
	}
	if a.managed[entry.ID] != entry || pullCtx.Err() != nil || a.stopping || entry.State != domain.ActualStarting || entry.PermanentFail {
		unpin := entry.pullUnpin
		entry.pullUnpin = nil
		entry.pulling = false
		entry.pullCancel = nil
		a.mu.Unlock()
		if unpin != nil {
			unpin()
		}
		return
	}
	entry.pulling = false
	entry.pullCancel = nil
	if err != nil {
		unpin := entry.pullUnpin
		entry.pullUnpin = nil
		// 与清理 pulling 同临界区裁决永久/临时错误，杜绝空窗期被心跳误判为立即重拉。
		extraUnpin := a.handleStartErrorUnderLock(entry, err, now)
		a.mu.Unlock()
		if unpin != nil {
			unpin()
		}
		if extraUnpin != nil {
			extraUnpin()
		}
		a.signalWake()
		return
	}
	// 置 NextRestartAt 为当前时刻并唤醒 reconcileWorker，使容器在无新心跳时也能立刻自动拉起进入 Running。
	// 此处保留 entry.pullUnpin，直到 launchContainerLocked 完成 CreateAndStart 或 cancelPullLocked 取消时再释放。
	entry.NextRestartAt = now
	entry.LastMessage = fmt.Sprintf("image %s pulled", image)
	entry.mutationSeq = a.nextSeqLocked()
	a.recordEventLocked(domain.EventNormal, "ImagePulled", entry.ID, entry.Epoch, fmt.Sprintf("image %s pulled", image))
	a.mu.Unlock()
	a.signalWake()
}

// cancelPullLocked 在持有 a.mu 时非阻塞取消容器在途的异步镜像拉取、推进 pullGen 并取回待释放的 pullUnpin。
// 调用方必须在释放 a.mu 后执行返回的 unpin 函数，以遵守不持锁执行驱动/存储回调的约定。
func (a *Agent) cancelPullLocked(entry *managedContainer) func() {
	if entry == nil {
		return nil
	}
	entry.pullGen++
	if entry.pullCancel != nil {
		entry.pullCancel()
		entry.pullCancel = nil
	}
	entry.pulling = false
	unpin := entry.pullUnpin
	entry.pullUnpin = nil
	return unpin
}

// deferRestartAfterStopFailure 在取消异步镜像拉取后若底层 Stop 临时失败，
// 将仍处于 ActualStarting 且 NextRestartAt 为零的条目推迟至 defaultRetryInterval，
// 防止因 pulling 已复位而在下一拍心跳立即重新调用 EnsureImage。
func (a *Agent) deferRestartAfterStopFailure(entry *managedContainer) {
	a.mu.Lock()
	if a.managed[entry.ID] == entry &&
		entry.State == domain.ActualStarting &&
		!entry.PermanentFail &&
		!entry.pulling &&
		entry.NextRestartAt.IsZero() {
		entry.NextRestartAt = time.Now().Add(defaultRetryInterval)
	}
	a.mu.Unlock()
}

func (a *Agent) launchContainerLocked(ctx context.Context, entry *managedContainer, prePin func()) string {
	a.mu.Lock()
	// 接管异步拉取阶段保留的 pullUnpin；reconcileMu 保证本函数执行期间不会被并发 cancelPullLocked。
	existingUnpin := entry.pullUnpin
	entry.pullUnpin = nil
	spec := runtime.ContainerSpec{
		ID:        entry.ID,
		Namespace: domain.NormalizeNamespace(entry.Namespace),
		Hostname:  strings.TrimSpace(entry.Hostname),
		Epoch:     entry.Epoch,
		Image:     entry.Spec.Image,
		Command:   append([]string(nil), entry.Spec.Command...),
		Args:      append([]string(nil), entry.Spec.Args...),
		Env:       cloneStringMap(entry.Spec.Env),
		Resources: entry.Spec.Resources,
		Ports:     clonePorts(entry.Spec.Ports),
		// 深拷贝卷挂载与安全配置（含 NoNewPrivs/CapDrop/CapAdd），隔离驱动侧潜在修改。
		Volumes:  cloneVolumes(entry.Spec.Volumes),
		Security: cloneSecuritySpec(entry.Spec.Security),
	}
	a.mu.Unlock()

	var unpin func()
	if prePin != nil {
		if existingUnpin != nil {
			defer existingUnpin()
		}
		unpin = prePin
	} else {
		unpin = existingUnpin
	}
	if unpin == nil {
		if pinDrv, ok := a.drv.(ImagePinDriver); ok {
			p, pinErr := pinDrv.PinImage(spec.Image)
			if pinErr != nil {
				a.handleStartErrorLocked(entry, pinErr, time.Now())
				return pinErr.Error()
			}
			unpin = p
		}
	}
	if unpin != nil {
		// 保持 pin 直至 CreateAndStart 与托管状态回写全部结束后再释放，消除镜像就绪检测至容器纳管之间的 GC 竞态。
		defer unpin()
	}

	st, err := a.drv.CreateAndStart(ctx, spec)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err().Error()
		}
		a.handleStartErrorLocked(entry, err, time.Now())
		return err.Error()
	}

	if st.State == runtime.StateExited || st.State == runtime.StateFailed {
		a.handleExitLocked(entry, st, time.Now(), false)
		return st.Message
	}

	a.mu.Lock()
	if a.managed[entry.ID] == entry {
		a.cancelProbeLocked(entry, true)
		entry.State = domain.ActualRunning
		entry.NextRestartAt = time.Time{}
		entry.Pid = st.Pid
		entry.AssignedPorts = clonePorts(st.AssignedPorts)
		entry.IPAddress = st.IPAddress
		entry.LastExitCode = 0
		entry.LastMessage = st.Message
		entry.ProbeMessage = ""
		// 未配置就绪探针时，容器进入 Running 即视为就绪；配置后需等待探针达成 SuccessThreshold。
		entry.Ready = entry.Spec.ReadinessProbe == nil
		entry.mutationSeq = a.nextSeqLocked()
		a.recordEventLocked(domain.EventNormal, "Started", entry.ID, entry.Epoch, fmt.Sprintf("container started (pid=%d)", st.Pid))
		if !a.stopping && ctx.Err() == nil {
			a.startProbesLocked(entry)
		}
	}
	a.mu.Unlock()
	return st.Message
}

func (a *Agent) handleStartErrorLocked(entry *managedContainer, startErr error, now time.Time) {
	a.mu.Lock()
	residualUnpin := a.handleStartErrorUnderLock(entry, startErr, now)
	a.mu.Unlock()
	if residualUnpin != nil {
		residualUnpin()
	}
	a.signalWake()
}

// handleStartErrorUnderLock 在持有 a.mu 时裁决启动错误为退避重试或 PermanentFail 终态；
// 进入 PermanentFail 时剥离任何残余 pullUnpin 并返回给调用方在锁外释放，避免终态条目泄漏镜像 Pin。
func (a *Agent) handleStartErrorUnderLock(entry *managedContainer, startErr error, now time.Time) func() {
	const startFailExitCode = -1
	if a.managed[entry.ID] != entry {
		return nil
	}
	a.cancelProbeLocked(entry, true)
	entry.Ready = false
	entry.ProbeMessage = ""
	// 永久性错误（如 404 镜像、非法用户、驱动不支持卷/安全配置）无法通过重启恢复，
	// 即使 RestartPolicy=Always 也必须绕过 ShouldRestart 直接收敛为 ActualFailed。
	if !domain.IsPermanent(startErr) && domain.ShouldRestart(entry.Spec.RestartPolicy, startFailExitCode, entry.RestartCount, entry.Spec.MaxRestarts) {
		wait := domain.CalcRestartBackoff(entry.RestartCount, a.cfg.BackoffBase, a.cfg.BackoffMax)
		entry.RestartCount++
		entry.State = domain.ActualStarting
		entry.NextRestartAt = now.Add(wait)
		entry.LastExitCode = startFailExitCode
		entry.LastMessage = startErr.Error()
		entry.Pid = 0
		entry.AssignedPorts = nil
		entry.mutationSeq = a.nextSeqLocked()
		a.recordEventLocked(domain.EventWarning, "Restarting", entry.ID, entry.Epoch,
			fmt.Sprintf("start failed (%v), restart #%d in %s", startErr, entry.RestartCount, wait))
		log.Printf("agent[%s]: start container %s failed (%v), scheduled restart #%d in %s",
			a.cfg.NodeID, entry.ID, startErr, entry.RestartCount, wait)
		return nil
	}
	residualUnpin := a.cancelPullLocked(entry)
	entry.State = domain.ActualFailed
	entry.PermanentFail = true
	entry.NextRestartAt = time.Time{}
	entry.LastExitCode = startFailExitCode
	entry.LastMessage = startErr.Error()
	entry.Pid = 0
	entry.AssignedPorts = nil
	entry.mutationSeq = a.nextSeqLocked()
	a.recordEventLocked(domain.EventWarning, "Failed", entry.ID, entry.Epoch,
		fmt.Sprintf("start failed permanently: %v", startErr))
	log.Printf("agent[%s]: start container %s failed permanently (%v)", a.cfg.NodeID, entry.ID, startErr)
	return residualUnpin
}

func (a *Agent) handleExitLocked(entry *managedContainer, st runtime.RuntimeStatus, now time.Time, keepProbeMsg bool) {
	a.mu.Lock()
	if a.managed[entry.ID] != entry {
		a.mu.Unlock()
		return
	}
	a.cancelProbeLocked(entry, true)
	entry.Ready = false
	if !keepProbeMsg {
		entry.ProbeMessage = ""
	}
	if domain.ShouldRestart(entry.Spec.RestartPolicy, st.ExitCode, entry.RestartCount, entry.Spec.MaxRestarts) {
		wait := domain.CalcRestartBackoff(entry.RestartCount, a.cfg.BackoffBase, a.cfg.BackoffMax)
		entry.RestartCount++
		entry.State = domain.ActualStarting
		entry.NextRestartAt = now.Add(wait)
		entry.LastExitCode = st.ExitCode
		entry.LastMessage = st.Message
		entry.Pid = 0
		entry.AssignedPorts = nil
		entry.mutationSeq = a.nextSeqLocked()
		a.recordEventLocked(domain.EventWarning, "Restarting", entry.ID, entry.Epoch,
			fmt.Sprintf("exited (code=%d), restart #%d in %s: %s", st.ExitCode, entry.RestartCount, wait, st.Message))
		log.Printf("agent[%s]: container %s exited (code=%d), scheduled restart #%d in %s",
			a.cfg.NodeID, entry.ID, st.ExitCode, entry.RestartCount, wait)
	} else {
		if st.ExitCode == 0 && st.State == runtime.StateExited {
			entry.State = domain.ActualStopped
		} else {
			entry.State = domain.ActualFailed
		}
		entry.PermanentFail = true
		entry.NextRestartAt = time.Time{}
		entry.LastExitCode = st.ExitCode
		entry.LastMessage = st.Message
		entry.Pid = 0
		entry.AssignedPorts = nil
		entry.mutationSeq = a.nextSeqLocked()
		if entry.State == domain.ActualFailed {
			a.recordEventLocked(domain.EventWarning, "Failed", entry.ID, entry.Epoch,
				fmt.Sprintf("container failed (code=%d restarts=%d): %s", st.ExitCode, entry.RestartCount, st.Message))
		}
		log.Printf("agent[%s]: container %s finalized as %s (code=%d restarts=%d)",
			a.cfg.NodeID, entry.ID, entry.State, st.ExitCode, entry.RestartCount)
	}
	a.mu.Unlock()
	a.signalWake()
}

func (a *Agent) hasPendingLivenessFailure() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	for _, entry := range a.managed {
		if entry.State == domain.ActualRunning &&
			!entry.PermanentFail &&
			entry.livenessFailedGen > 0 &&
			entry.livenessFailedGen == entry.runGeneration {
			return true
		}
	}
	return false
}

func (a *Agent) reconcileLivenessFailures(ctx context.Context) {
	a.reconcileMu.Lock()
	defer a.reconcileMu.Unlock()
	if ctx.Err() != nil || a.isStopping() {
		return
	}
	a.handleLivenessFailuresLocked(ctx)
}

// shouldDeferLivenessForPendingHBLocked 判断候选容器是否被尚未消费的心跳响应明确围栏、停机或换代。
// 仅对受影响的单个容器暂缓本轮存活失败重启，留待下一轮优先消费权威心跳指令；
// 其余容器（含无变更心跳下继续保持 DesiredRunning 且 Epoch 不变的容器）照常推进，避免慢对账下饥饿。
func (a *Agent) shouldDeferLivenessForPendingHBLocked(entry *managedContainer) bool {
	if !a.pendingHB.hasData {
		return false
	}
	for _, fs := range a.pendingHB.fences {
		if fs.ContainerID == entry.ID && (fs.Epoch == 0 || fs.Epoch == entry.Epoch) {
			return true
		}
	}
	// 完整遍历以保持与 applyHeartbeatRespLocked 中 desiredMap 一致的“同 ID 后写覆盖”语义。
	wanted := false
	var desiredEpoch uint64
	for _, assign := range a.pendingHB.desired {
		if assign.ContainerID == entry.ID {
			wanted = true
			desiredEpoch = assign.Epoch
		}
	}
	if !wanted {
		// 仅当容器在心跳快照之后未被本地 DispatchContainer 更新时，Step B 才会执行隐式停机。
		return entry.mutationSeq <= a.pendingHB.hbSeq
	}
	return desiredEpoch != entry.Epoch
}

// handleLivenessFailuresLocked 在 reconcileMu 保护下消费探针写入的 livenessFailedGen 标记，
// 停机并发射 LivenessFailed 事件，随后复用 handleExitLocked 走统一的重启/退避/Failed 状态机。
func (a *Agent) handleLivenessFailuresLocked(ctx context.Context) {
	type failedTarget struct {
		id    string
		epoch uint64
		gen   uint64
		msg   string
		entry *managedContainer
	}
	a.mu.Lock()
	var targets []failedTarget
	for _, entry := range a.managed {
		if entry.State == domain.ActualRunning &&
			!entry.PermanentFail &&
			entry.livenessFailedGen > 0 &&
			entry.livenessFailedGen == entry.runGeneration &&
			!a.shouldDeferLivenessForPendingHBLocked(entry) {
			targets = append(targets, failedTarget{
				id:    entry.ID,
				epoch: entry.Epoch,
				gen:   entry.livenessFailedGen,
				msg:   entry.livenessFailedMsg,
				entry: entry,
			})
		}
	}
	a.mu.Unlock()

	sort.Slice(targets, func(i, j int) bool {
		return targets[i].id < targets[j].id
	})

	for _, t := range targets {
		if ctx.Err() != nil || a.isStopping() {
			return
		}
		a.mu.Lock()
		if a.managed[t.id] != t.entry ||
			t.entry.Epoch != t.epoch ||
			t.entry.State != domain.ActualRunning ||
			t.entry.PermanentFail ||
			t.entry.runGeneration != t.gen ||
			t.entry.livenessFailedGen != t.gen ||
			a.shouldDeferLivenessForPendingHBLocked(t.entry) {
			a.mu.Unlock()
			continue
		}
		a.cancelProbeLocked(t.entry, true)
		t.entry.Ready = false
		t.entry.ProbeMessage = t.msg
		a.recordEventLocked(domain.EventWarning, "LivenessFailed", t.id, t.epoch, t.msg)
		a.mu.Unlock()

		if err := a.drv.Stop(ctx, t.id, defaultGracePeriod); err != nil {
			if ctx.Err() != nil {
				return
			}
			// Stop 失败仍继续进入 handleExitLocked，避免容器已自行退出或驱动异常时卡死在 Running。
			log.Printf("agent[%s]: stop container %s after liveness failure failed: %v", a.cfg.NodeID, t.id, err)
		}
		a.handleExitLocked(t.entry, runtime.RuntimeStatus{
			ID:       t.id,
			Epoch:    t.epoch,
			State:    runtime.StateExited,
			ExitCode: 1,
			Message:  t.msg,
		}, time.Now(), true)
	}
}

func (a *Agent) retryDueBackoffs(ctx context.Context) {
	a.reconcileMu.Lock()
	defer a.reconcileMu.Unlock()
	if ctx.Err() != nil || a.isStopping() {
		return
	}

	now := time.Now()
	a.mu.Lock()
	var due []*managedContainer
	for _, entry := range a.managed {
		if entry.State == domain.ActualStarting &&
			!entry.PermanentFail &&
			!entry.pulling &&
			!entry.NextRestartAt.IsZero() &&
			!now.Before(entry.NextRestartAt) {
			due = append(due, entry)
		}
	}
	a.mu.Unlock()

	sort.Slice(due, func(i, j int) bool {
		return due[i].ID < due[j].ID
	})
	for _, entry := range due {
		if ctx.Err() != nil {
			return
		}
		a.restartBackoffEntryLocked(ctx, entry)
	}
}

func (a *Agent) stopAllManaged() {
	a.reconcileMu.Lock()
	defer a.reconcileMu.Unlock()

	a.mu.Lock()
	var targets []*managedContainer
	var unpins []func()
	for _, entry := range a.managed {
		if entry.State == domain.ActualStarting || entry.State == domain.ActualRunning || entry.State == domain.ActualStopping {
			if unpin := a.cancelPullLocked(entry); unpin != nil {
				unpins = append(unpins, unpin)
			}
			a.cancelProbeLocked(entry, true)
			entry.Ready = false
			targets = append(targets, entry)
		} else if unpin := a.cancelPullLocked(entry); unpin != nil {
			// 防御性清理已进入 Stopped/Failed 终态但仍残留 pullUnpin 的条目，确保停机后零 Pin 泄漏。
			unpins = append(unpins, unpin)
		}
	}
	a.mu.Unlock()
	for _, unpin := range unpins {
		unpin()
	}

	sort.Slice(targets, func(i, j int) bool {
		return targets[i].ID < targets[j].ID
	})
	if len(targets) == 0 {
		return
	}

	// 每个容器并发执行 Stop 并独立拥有完整宽限期+1s收尾余量上下文，
	// 防止首个忽略 SIGTERM 的容器耗尽共享超时后导致后续容器跳过停机并泄漏真实 OS 子进程。
	perContainerTimeout := defaultGracePeriod + time.Second
	var wg sync.WaitGroup
	for _, entry := range targets {
		wg.Add(1)
		go func(e *managedContainer) {
			defer wg.Done()
			stopCtx, cancel := context.WithTimeout(context.Background(), perContainerTimeout)
			defer cancel()
			if err := a.drv.Stop(stopCtx, e.ID, defaultGracePeriod); err != nil {
				log.Printf("agent[%s]: stop container %s during shutdown failed: %v", a.cfg.NodeID, e.ID, err)
				return
			}
			a.mu.Lock()
			if a.managed[e.ID] == e {
				e.State = domain.ActualStopped
				e.Ready = false
				e.ProbeMessage = ""
				e.Pid = 0
				e.AssignedPorts = nil
				e.NextRestartAt = time.Time{}
				e.LastMessage = "agent shutdown"
				e.mutationSeq = a.nextSeqLocked()
			}
			a.mu.Unlock()
		}(entry)
	}
	wg.Wait()
}

func (a *Agent) deregisterBestEffort(pool *apiv1.LeaderPool) {
	ctx, cancel := context.WithTimeout(context.Background(), deregisterTimeout)
	defer cancel()

	// 注销为幂等操作，启用 retryOnUnavailable 以在退出瞬间遇切主时尽量告知新 Leader 下线节点。
	err := pool.Invoke(ctx, true, func(callCtx context.Context, cc *grpc.ClientConn, setHeaderTrailer func(*metadata.MD, *metadata.MD) []grpc.CallOption) error {
		var header, trailer metadata.MD
		_, rpcErr := apiv1.NewAgentControlServiceClient(cc).DeregisterNode(callCtx, &apiv1.DeregisterNodeReq{
			NodeID: a.cfg.NodeID,
		}, setHeaderTrailer(&header, &trailer)...)
		return rpcErr
	})
	if err != nil && status.Code(err) != codes.NotFound {
		log.Printf("agent[%s]: deregister failed: %v", a.cfg.NodeID, err)
	}
}

func (a *Agent) earliestBackoff() (time.Time, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	var (
		earliest time.Time
		found    bool
	)
	for _, entry := range a.managed {
		if entry.State == domain.ActualStarting && !entry.PermanentFail && !entry.pulling && !entry.NextRestartAt.IsZero() {
			if !found || entry.NextRestartAt.Before(earliest) {
				earliest = entry.NextRestartAt
				found = true
			}
		}
	}
	return earliest, found
}

func (a *Agent) isBlockedByRemovalLocked(id string, epoch, hbSeq uint64) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	fence, ok := a.removedAfterStart[id]
	if !ok || fence.seq <= hbSeq {
		return false
	}
	return fence.epoch == 0 || epoch <= fence.epoch
}

func (a *Agent) nextSeqLocked() uint64 {
	a.mutationSeq++
	return a.mutationSeq
}

func (a *Agent) signalWake() {
	select {
	case a.wakeCh <- struct{}{}:
	default:
	}
}

func (a *Agent) signalHeartbeatWake() {
	select {
	case a.hbWakeCh <- struct{}{}:
	default:
	}
}

func (a *Agent) recordEventLocked(evType domain.EventType, reason, containerID string, epoch uint64, msg string) {
	now := time.Now().UTC()
	seq := a.eventSeq.Add(1)
	ev := apiv1.AgentEvent{
		ID:          fmt.Sprintf("%s-%d-%d", a.cfg.NodeID, now.UnixNano(), seq),
		Timestamp:   now,
		Type:        evType,
		Reason:      reason,
		ContainerID: containerID,
		Epoch:       epoch,
		Message:     msg,
	}
	if len(a.pendingEvents) >= maxPendingEvents {
		// 队列达到上限时丢弃最旧事件并累计丢弃量，供在途心跳成功确认时准确计算剩余前缀。
		drop := len(a.pendingEvents) - maxPendingEvents + 1
		copy(a.pendingEvents, a.pendingEvents[drop:])
		a.pendingEvents = a.pendingEvents[:len(a.pendingEvents)-drop]
		a.pendingEventsDropped += uint64(drop)
	}
	a.pendingEvents = append(a.pendingEvents, ev)
}

func (a *Agent) ackPendingEventsLocked(dropBase uint64, sentCount int) {
	if sentCount <= 0 || len(a.pendingEvents) == 0 {
		return
	}
	droppedSince := a.pendingEventsDropped - dropBase
	if droppedSince >= uint64(sentCount) {
		// 已发送批次在 RPC 在途期间已全部被淘汰，禁止误删队列中的新事件。
		return
	}
	removeCount := sentCount - int(droppedSince)
	if removeCount >= len(a.pendingEvents) {
		a.pendingEvents = nil
		return
	}
	remaining := make([]apiv1.AgentEvent, len(a.pendingEvents)-removeCount)
	copy(remaining, a.pendingEvents[removeCount:])
	a.pendingEvents = remaining
}

// markStoppedOnRemoveFailure 在 Stop 已成功而后续 Remove 失败时，将托管容器原子收敛为 ActualStopped 终态，
// 清空运行态与退避定时器并唤醒主循环重算 backoffTimer，既防止误重启待删/被替换实例，也保留托管记录供控制面继续重试清理。
func (a *Agent) markStoppedOnRemoveFailure(entry *managedContainer, msg string) {
	a.mu.Lock()
	var unpin func()
	if a.managed[entry.ID] == entry {
		unpin = a.cancelPullLocked(entry)
		a.cancelProbeLocked(entry, true)
		entry.State = domain.ActualStopped
		entry.Ready = false
		entry.ProbeMessage = ""
		entry.PermanentFail = true
		entry.Pid = 0
		entry.AssignedPorts = nil
		entry.NextRestartAt = time.Time{}
		entry.LastMessage = msg
		entry.mutationSeq = a.nextSeqLocked()
	}
	a.mu.Unlock()
	if unpin != nil {
		unpin()
	}
	a.signalWake()
}

func (a *Agent) markStopping() {
	a.mu.Lock()
	a.stopping = true
	a.mu.Unlock()
}

func (a *Agent) isStopping() bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.stopping
}

func (a *Agent) setAdvertiseAddr(addr string) {
	a.mu.Lock()
	a.advertiseAddr = addr
	a.mu.Unlock()
}

func (a *Agent) getAdvertiseAddr() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.advertiseAddr
}

func resolveAdvertiseAddr(configured, bound string) string {
	if configured == "" {
		return bound
	}
	host, port, err := net.SplitHostPort(configured)
	if err == nil && port == "0" {
		if _, boundPort, bErr := net.SplitHostPort(bound); bErr == nil {
			return net.JoinHostPort(host, boundPort)
		}
	}
	return configured
}

func stopTimer(t *time.Timer) {
	if t == nil {
		return
	}
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
}

func sleepWithContext(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer stopTimer(timer)
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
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
	copy(out, in)
	return out
}

func cloneVolumes(in []domain.VolumeMount) []domain.VolumeMount {
	if len(in) == 0 {
		return nil
	}
	out := make([]domain.VolumeMount, len(in))
	copy(out, in)
	return out
}

func cloneSecuritySpec(in *domain.SecuritySpec) *domain.SecuritySpec {
	if in == nil {
		return nil
	}
	cp := *in
	if in.NoNewPrivs != nil {
		v := *in.NoNewPrivs
		cp.NoNewPrivs = &v
	}
	if in.CapDrop != nil {
		cp.CapDrop = make([]string, len(in.CapDrop))
		copy(cp.CapDrop, in.CapDrop)
	}
	if in.CapAdd != nil {
		cp.CapAdd = make([]string, len(in.CapAdd))
		copy(cp.CapAdd, in.CapAdd)
	}
	return &cp
}

// resolveMasterAddrs 优先使用 MasterAddrs，否则按逗号拆分 MasterAddr，并做空白裁剪与去重。
func resolveMasterAddrs(masterAddr string, masterAddrs []string) ([]string, error) {
	if len(masterAddrs) > 0 {
		return apiv1.ParseMasterAddrs(strings.Join(masterAddrs, ","))
	}
	if strings.TrimSpace(masterAddr) == "" {
		return nil, errors.New("agent master_addr must not be empty")
	}
	return apiv1.ParseMasterAddrs(masterAddr)
}

func cloneTLSConfig(in *tlsx.Config) *tlsx.Config {
	if in == nil {
		return nil
	}
	cp := *in
	if len(in.AllowedClientOUs) > 0 {
		cp.AllowedClientOUs = append([]string(nil), in.AllowedClientOUs...)
	}
	return &cp
}
