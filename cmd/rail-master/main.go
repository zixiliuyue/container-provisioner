package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/controlplane"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
	"github.com/zixiliuyue/container-provisioner/internal/webui"
)

const (
	defaultHTTPShutdownTimeout   = 5 * time.Second
	defaultRaftSnapshotThreshold = 512
	defaultRaftHeartbeatInterval = 100 * time.Millisecond
	defaultRaftElectionTimeout   = 1000 * time.Millisecond
	defaultTLSReloadInterval     = 5 * time.Second
)

type masterConfig struct {
	ListenAddr            string
	HTTPListenAddr        string
	DataDir               string
	Strategy              domain.ScheduleStrategy
	ServiceCIDR           string
	HeartbeatInterval     time.Duration
	LeaseTTL              time.Duration
	ReconcileInterval     time.Duration
	CompactThreshold      int
	NodeID                string
	Peers                 []raft.Peer
	Join                  bool
	RaftSnapshotThreshold int
	RaftHeartbeatInterval time.Duration
	RaftElectionTimeout   time.Duration
	TLS                   *tlsx.Config
	TLSReloadInterval     time.Duration
	RBACEnabled           bool
	RBACAdmins            []string
	AgentServerName       string
	HTTPTLSConfig         *tls.Config
	HTTPTLSReloader       *tlsx.CertReloader
	HTTPTLSClientCA       string
}

func main() {
	cfg, err := parseMasterFlags(os.Args[1:])
	if err != nil {
		log.Fatalf("rail-master: %v", err)
	}

	srv, err := controlplane.New(controlplane.Config{
		ListenAddr:            cfg.ListenAddr,
		DataDir:               cfg.DataDir,
		Strategy:              cfg.Strategy,
		ServiceCIDR:           cfg.ServiceCIDR,
		HeartbeatInterval:     cfg.HeartbeatInterval,
		LeaseTTL:              cfg.LeaseTTL,
		ReconcileInterval:     cfg.ReconcileInterval,
		CompactThreshold:      cfg.CompactThreshold,
		NodeID:                cfg.NodeID,
		Peers:                 cfg.Peers,
		SnapshotThreshold:     cfg.RaftSnapshotThreshold,
		RaftHeartbeatInterval: cfg.RaftHeartbeatInterval,
		RaftElectionTimeout:   cfg.RaftElectionTimeout,
		TLS:                   cfg.TLS,
		TLSReloadInterval:     cfg.TLSReloadInterval,
		RBAC: controlplane.RBACConfig{
			Enabled:                cfg.RBACEnabled,
			BootstrapClusterAdmins: cfg.RBACAdmins,
		},
		AgentServerName: cfg.AgentServerName,
	})
	if err != nil {
		if cfg.HTTPTLSReloader != nil {
			_ = cfg.HTTPTLSReloader.Close()
		}
		log.Fatalf("rail-master: init failed: %v", err)
	}

	// 捕获 SIGINT/SIGTERM 后显式取消上下文，依次排空 HTTP/SSE 与 gRPC，再调用 srv.Stop() 关闭 WAL。
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	httpCtx, cancelHTTP := context.WithCancel(ctx)
	defer cancelHTTP()

	if cfg.HTTPTLSConfig != nil && cfg.HTTPListenAddr == "" {
		log.Printf("rail-master: WARNING HTTP TLS flags configured but -http-listen is empty; HTTPS server disabled")
	}

	var (
		httpDone           chan error
		stopHTTPReloaderFn func()
	)
	if cfg.HTTPListenAddr != "" {
		httpLis, err := net.Listen("tcp", cfg.HTTPListenAddr)
		if err != nil {
			if cfg.HTTPTLSReloader != nil {
				_ = cfg.HTTPTLSReloader.Close()
			}
			srv.Stop()
			log.Fatalf("rail-master: listen http %s failed: %v", cfg.HTTPListenAddr, err)
		}
		if cfg.HTTPTLSConfig != nil {
			httpLis = tls.NewListener(httpLis, cfg.HTTPTLSConfig)
		}
		// 仅在真正启用 HTTP 监听时启动证书热轮换 watch，避免未监听时白起后台 goroutine。
		stopHTTPReloaderFn = startHTTPReloader(httpCtx, cfg.HTTPTLSReloader, cfg.TLSReloadInterval)
		handler := webui.NewHandler(webui.NewControlPlaneAdapter(srv))
		if cfg.HTTPTLSClientCA != "" {
			// 与无 AllowedClientOUs 的 httpReloader 配合，确保合法 CA 签发的 agent 证书在应用层收到明确的 403 Forbidden。
			handler = webui.RequireClientCertOU(handler, tlsx.RoleCLI, tlsx.RoleMaster)
		}
		httpDone = make(chan error, 1)
		go func() {
			httpDone <- serveHTTP(httpCtx, httpLis, handler, defaultHTTPShutdownTimeout)
		}()
		log.Printf("rail-master: http dashboard & metrics listening on %s (tls=%v, mtls=%v)",
			httpLis.Addr().String(), cfg.HTTPTLSConfig != nil, cfg.HTTPTLSClientCA != "")
	}

	log.Printf("rail-master: starting (node_id=%s, peers=%d, join=%v, listen=%s, http_listen=%s, data_dir=%s, strategy=%s, service_cidr=%s, heartbeat=%s, lease_ttl=%s, reconcile=%s, compact_threshold=%d, raft_snapshot=%d, raft_hb=%s, raft_election=%s, tls=%v, tls_reload=%s, rbac_enabled=%v, http_tls=%v, http_mtls=%v)",
		cfg.NodeID, len(cfg.Peers), cfg.Join, cfg.ListenAddr, cfg.HTTPListenAddr, cfg.DataDir, cfg.Strategy, cfg.ServiceCIDR,
		cfg.HeartbeatInterval, cfg.LeaseTTL, cfg.ReconcileInterval, cfg.CompactThreshold,
		cfg.RaftSnapshotThreshold, cfg.RaftHeartbeatInterval, cfg.RaftElectionTimeout,
		cfg.TLS != nil, cfg.TLSReloadInterval, cfg.RBACEnabled, cfg.HTTPTLSConfig != nil, cfg.HTTPTLSClientCA != "")

	serveErr := srv.Start(ctx)
	// 先取消并等待 HTTP/SSE 全部退出，再关闭 HTTPTLSReloader 与底层 Store，避免在途监控请求访问已关闭资源。
	cancelHTTP()
	if httpDone != nil {
		var httpErr error
		httpErr = <-httpDone
		if stopHTTPReloaderFn != nil {
			stopHTTPReloaderFn()
		}
		if cfg.HTTPTLSReloader != nil {
			_ = cfg.HTTPTLSReloader.Close()
		}
		srv.Stop()
		if serveErr != nil {
			log.Fatalf("rail-master: server exited with error: %v", serveErr)
		}
		if httpErr != nil {
			log.Fatalf("rail-master: http server exited with error: %v", httpErr)
		}
		log.Printf("rail-master: stopped gracefully")
		return
	}
	if cfg.HTTPTLSReloader != nil {
		_ = cfg.HTTPTLSReloader.Close()
	}
	srv.Stop()
	if serveErr != nil {
		log.Fatalf("rail-master: server exited with error: %v", serveErr)
	}
	log.Printf("rail-master: stopped gracefully")
}

// parseMasterFlags 使用独立 FlagSet 解析启动参数并执行 Raft 集群与 TLS/mTLS fail-closed 校验，
// 方便单测直接验证默认值、半配置拒绝与参数边界。
func parseMasterFlags(args []string) (masterConfig, error) {
	fs := flag.NewFlagSet("rail-master", flag.ContinueOnError)
	listenAddr := fs.String("listen", ":9090", "gRPC 监听地址")
	httpListenAddr := fs.String("http-listen", "", "可选的内置 Web 监控看板与 Prometheus /metrics 监听地址（默认空字符串禁用）")
	dataDir := fs.String("data-dir", "/tmp/rail-master-data", "WAL 与快照持久化目录")
	strategyFlag := fs.String("strategy", string(domain.StrategyBinPack), "调度策略: BinPack 或 Spread")
	serviceCIDRFlag := fs.String("service-cidr", domain.DefaultServiceCIDR, "Service ClusterIP 分配 IPv4 CIDR（前缀长度范围 [8, 29]）")
	heartbeatInterval := fs.Duration("heartbeat-interval", time.Second, "节点心跳间隔")
	leaseTTL := fs.Duration("lease-ttl", 5*time.Second, "节点租约过期时间")
	reconcileInterval := fs.Duration("reconcile-interval", 500*time.Millisecond, "控制面对账扫描周期")
	compactThreshold := fs.Int("compact-threshold", 128, "触发自动 WAL 快照压缩的追加阈值")
	nodeIDFlag := fs.String("node-id", "", "本地节点 ID（启用 -peers 时必填；非 -join 模式下必须存在于 -peers 列表中）")
	peersFlag := fs.String("peers", "", "可选的 Raft 集群成员列表，格式 id1=addr1,id2=addr2")
	joinFlag := fs.Bool("join", false, "以新成员身份加入已有 Raft 集群（要求同时提供 -node-id 与 seed -peers，允许 -node-id 暂不在 -peers 中）")
	raftSnapshotThreshold := fs.Int("raft-snapshot-threshold", defaultRaftSnapshotThreshold, "触发自动 Raft 快照压缩的日志条数阈值")
	raftHeartbeatInterval := fs.Duration("raft-heartbeat-interval", defaultRaftHeartbeatInterval, "Raft 心跳间隔")
	raftElectionTimeout := fs.Duration("raft-election-timeout", defaultRaftElectionTimeout, "Raft 选举超时时间（必须大于 -raft-heartbeat-interval）")
	tlsCAFlag := fs.String("tls-ca", "", "gRPC 与 Raft mTLS 根 CA 证书文件路径")
	tlsCertFlag := fs.String("tls-cert", "", "gRPC 与 Raft mTLS 证书文件路径")
	tlsKeyFlag := fs.String("tls-key", "", "gRPC 与 Raft mTLS 私钥文件路径")
	tlsServerNameFlag := fs.String("tls-server-name", "", "可选覆盖 Raft Peer 连接的证书 SAN 校验名")
	tlsAgentServerNameFlag := fs.String("tls-agent-server-name", "", "可选覆盖回连 Agent NodeAgentService 的证书 SAN 校验名")
	tlsReloadIntervalFlag := fs.Duration("tls-reload-interval", defaultTLSReloadInterval, "gRPC/Raft 与 WebUI HTTPS 证书热轮换轮询周期（0 禁用定时器仅保留 SIGHUP，禁止负数）")
	rbacEnabledFlag := fs.Bool("rbac-enabled", false, "启用基于 mTLS Principal 与 Namespace Role/RoleBinding 的多租户 RBAC 鉴权")
	rbacAdminsFlag := fs.String("rbac-admins", "", "逗号分隔的初始集群管理员证书 CommonName（CN）白名单")
	httpTLSCertFlag := fs.String("http-tls-cert", "", "HTTPS 监控看板服务端证书文件路径")
	httpTLSKeyFlag := fs.String("http-tls-key", "", "HTTPS 监控看板服务端私钥文件路径")
	httpTLSClientCAFlag := fs.String("http-tls-client-ca", "", "HTTP mTLS 客户端 CA 证书文件路径（配置后仅放行 cli/master OU）")
	if err := fs.Parse(args); err != nil {
		return masterConfig{}, err
	}

	strategy, err := parseStrategy(*strategyFlag)
	if err != nil {
		return masterConfig{}, err
	}
	// 启动期即校验 ServiceCIDR，避免非法网段绕过参数解析等到打开 WAL/Raft 目录时才失败。
	serviceCIDR := strings.TrimSpace(*serviceCIDRFlag)
	if _, err := domain.ValidateServiceCIDR(serviceCIDR); err != nil {
		return masterConfig{}, fmt.Errorf("invalid -service-cidr: %w", err)
	}

	nodeID := strings.TrimSpace(*nodeIDFlag)
	var peers []raft.Peer
	if strings.TrimSpace(*peersFlag) != "" {
		peers, err = parsePeers(*peersFlag)
		if err != nil {
			return masterConfig{}, err
		}
		if nodeID == "" {
			return masterConfig{}, errors.New("-node-id is required when -peers is set")
		}
		// 非 -join 模式下仍严格校验本地 node-id 必须在初始 -peers 中，防止引导期拓扑配置笔误。
		if !*joinFlag {
			foundLocal := false
			for _, p := range peers {
				if p.ID == nodeID {
					foundLocal = true
					break
				}
			}
			if !foundLocal {
				return masterConfig{}, fmt.Errorf("local -node-id %q not found in -peers", nodeID)
			}
		}
	}
	if *joinFlag {
		// -join 模式必须显式指定新节点 ID 与已有集群 seed 列表，允许本地 node-id 尚未出现在 -peers 中。
		if nodeID == "" || len(peers) == 0 {
			return masterConfig{}, errors.New("-join requires both -node-id and -peers (seed members)")
		}
	}
	if *tlsReloadIntervalFlag < 0 {
		return masterConfig{}, fmt.Errorf("invalid -tls-reload-interval %s (must be >= 0)", *tlsReloadIntervalFlag)
	}

	if *raftSnapshotThreshold <= 0 {
		return masterConfig{}, fmt.Errorf("invalid -raft-snapshot-threshold %d (must be > 0)", *raftSnapshotThreshold)
	}
	if *raftHeartbeatInterval <= 0 {
		return masterConfig{}, fmt.Errorf("invalid -raft-heartbeat-interval %s (must be > 0)", *raftHeartbeatInterval)
	}
	if *raftElectionTimeout <= 0 {
		return masterConfig{}, fmt.Errorf("invalid -raft-election-timeout %s (must be > 0)", *raftElectionTimeout)
	}
	if *raftElectionTimeout <= *raftHeartbeatInterval {
		return masterConfig{}, fmt.Errorf("invalid raft timing: -raft-election-timeout (%s) must be greater than -raft-heartbeat-interval (%s)",
			*raftElectionTimeout, *raftHeartbeatInterval)
	}

	tlsCA := strings.TrimSpace(*tlsCAFlag)
	tlsCert := strings.TrimSpace(*tlsCertFlag)
	tlsKey := strings.TrimSpace(*tlsKeyFlag)
	tlsServerName := strings.TrimSpace(*tlsServerNameFlag)
	agentServerName := strings.TrimSpace(*tlsAgentServerNameFlag)
	var tlsCfg *tlsx.Config
	if tlsCA != "" || tlsCert != "" || tlsKey != "" || tlsServerName != "" || agentServerName != "" {
		// 任意 gRPC/Raft TLS 参数启用后必须同时提供 CA/证书/私钥，防止半配置启动或静默退化为明文；
		// 不在此处设置全局 AllowedClientOUs，由 controlplane 按服务前缀分别校验 master/agent/cli 最小权限。
		if tlsCA == "" || tlsCert == "" || tlsKey == "" {
			return masterConfig{}, errors.New("TLS enabled: -tls-ca, -tls-cert and -tls-key must all be provided")
		}
		tlsCfg = &tlsx.Config{
			CAFile:            tlsCA,
			CertFile:          tlsCert,
			KeyFile:           tlsKey,
			ServerName:        tlsServerName,
			RequireClientCert: true,
		}
		if err := tlsCfg.Validate(); err != nil {
			return masterConfig{}, fmt.Errorf("invalid tls config: %w", err)
		}
	}

	// 开启 RBAC 却未开启 gRPC mTLS 时服务端无法提取经过 CA 校验的证书 Principal，所有请求均会返回 Unauthenticated；
	// 在启动阶段 fail-closed 拦截，防止误配置上线。
	if *rbacEnabledFlag && tlsCfg == nil {
		return masterConfig{}, errors.New("-rbac-enabled requires gRPC mTLS (-tls-ca, -tls-cert, -tls-key)")
	}
	var rbacAdmins []string
	if strings.TrimSpace(*rbacAdminsFlag) != "" {
		rbacAdmins, err = parseRBACAdmins(*rbacAdminsFlag)
		if err != nil {
			return masterConfig{}, err
		}
	}

	httpTLSCert := strings.TrimSpace(*httpTLSCertFlag)
	httpTLSKey := strings.TrimSpace(*httpTLSKeyFlag)
	httpTLSClientCA := strings.TrimSpace(*httpTLSClientCAFlag)
	var (
		httpTLSCfg   *tls.Config
		httpReloader *tlsx.CertReloader
	)
	if httpTLSCert != "" || httpTLSKey != "" || httpTLSClientCA != "" {
		if httpTLSCert == "" || httpTLSKey == "" {
			return masterConfig{}, errors.New("HTTP TLS enabled: -http-tls-cert and -http-tls-key must both be provided")
		}
		// 刻意保持 AllowedClientOUs 为 nil，使合法 CA 签发的 agent 证书通过握手后由 webui.RequireClientCertOU 返回明确的 403 Forbidden。
		httpReloader, err = tlsx.NewCertReloader(tlsx.Config{
			CAFile:            httpTLSClientCA,
			CertFile:          httpTLSCert,
			KeyFile:           httpTLSKey,
			RequireClientCert: httpTLSClientCA != "",
		})
		if err != nil {
			return masterConfig{}, fmt.Errorf("invalid http tls config: %w", err)
		}
		httpTLSCfg, err = tlsx.NewHTTPServerTLSConfigWithReloader(httpReloader)
		if err != nil {
			_ = httpReloader.Close()
			return masterConfig{}, fmt.Errorf("invalid http tls config: %w", err)
		}
	}

	return masterConfig{
		ListenAddr:            *listenAddr,
		HTTPListenAddr:        strings.TrimSpace(*httpListenAddr),
		DataDir:               *dataDir,
		Strategy:              strategy,
		ServiceCIDR:           serviceCIDR,
		HeartbeatInterval:     *heartbeatInterval,
		LeaseTTL:              *leaseTTL,
		ReconcileInterval:     *reconcileInterval,
		CompactThreshold:      *compactThreshold,
		NodeID:                nodeID,
		Peers:                 peers,
		Join:                  *joinFlag,
		RaftSnapshotThreshold: *raftSnapshotThreshold,
		RaftHeartbeatInterval: *raftHeartbeatInterval,
		RaftElectionTimeout:   *raftElectionTimeout,
		TLS:                   tlsCfg,
		TLSReloadInterval:     *tlsReloadIntervalFlag,
		RBACEnabled:           *rbacEnabledFlag,
		RBACAdmins:            rbacAdmins,
		AgentServerName:       agentServerName,
		HTTPTLSConfig:         httpTLSCfg,
		HTTPTLSReloader:       httpReloader,
		HTTPTLSClientCA:       httpTLSClientCA,
	}, nil
}

// parsePeers 解析逗号分隔的 id=addr Raft 成员列表，拒绝空片段、缺失 '='、空 ID/地址或重复节点 ID。
func parsePeers(raw string) ([]raft.Peer, error) {
	items := strings.Split(raw, ",")
	peers := make([]raft.Peer, 0, len(items))
	seen := make(map[string]struct{}, len(items))
	for _, item := range items {
		part := strings.TrimSpace(item)
		if part == "" {
			return nil, fmt.Errorf("invalid -peers %q: empty peer entry", raw)
		}
		id, addr, ok := strings.Cut(part, "=")
		id = strings.TrimSpace(id)
		addr = strings.TrimSpace(addr)
		if !ok || id == "" || addr == "" {
			return nil, fmt.Errorf("invalid peer entry %q (expected id=addr)", part)
		}
		if _, dup := seen[id]; dup {
			return nil, fmt.Errorf("duplicate peer id %q in -peers", id)
		}
		seen[id] = struct{}{}
		peers = append(peers, raft.Peer{ID: id, Address: addr})
	}
	if len(peers) == 0 {
		return nil, fmt.Errorf("invalid -peers %q: no peers specified", raw)
	}
	return peers, nil
}

// parseRBACAdmins 解析逗号分隔的初始集群管理员证书 CN 白名单。
// 与 parsePeers 一致对空片段执行 fail-closed 拒绝，避免 "alice,,bob" 或尾随逗号静默吞掉配置错误；
// 重复 CN 则保序去重，避免同一管理员被重复登记。
func parseRBACAdmins(raw string) ([]string, error) {
	items := strings.Split(raw, ",")
	admins := make([]string, 0, len(items))
	seen := make(map[string]struct{}, len(items))
	for _, item := range items {
		cn := strings.TrimSpace(item)
		if cn == "" {
			return nil, fmt.Errorf("invalid -rbac-admins %q: empty admin CN entry", raw)
		}
		if _, dup := seen[cn]; dup {
			continue
		}
		seen[cn] = struct{}{}
		admins = append(admins, cn)
	}
	return admins, nil
}

// startHTTPReloader 为 WebUI HTTPS 重载器注册错误观测回调并启动后台轮询与 SIGHUP 监听；
// 返回幂等的注销函数，便于 main 与单测在退出时对称清理。
func startHTTPReloader(ctx context.Context, reloader *tlsx.CertReloader, interval time.Duration) func() {
	if reloader == nil {
		return func() {}
	}
	unregErr := reloader.AddOnError(func(err error) {
		log.Printf("rail-master: http tls cert reload failed (keeping last-good bundle): %v", err)
	})
	reloader.StartWatch(ctx, interval, true)
	return unregErr
}

// serveHTTP 在已绑定 listener 上托管看板与指标接口，并在 ctx 取消后优雅排空退出。
// 通过 BaseContext 绑定父 ctx 使在途 SSE 长连接随停机信号立即结束，同时不设 WriteTimeout 以免误切断事件/日志流。
func serveHTTP(ctx context.Context, lis net.Listener, handler http.Handler, shutdownTimeout time.Duration) error {
	if shutdownTimeout <= 0 {
		shutdownTimeout = defaultHTTPShutdownTimeout
	}
	httpSrv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		BaseContext: func(_ net.Listener) context.Context {
			return ctx
		},
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- httpSrv.Serve(lis)
	}()

	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		// Shutdown 必须使用独立超时上下文，避免已取消的父 ctx 直接跳过优雅排空。
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		shutdownErr := httpSrv.Shutdown(shutdownCtx)
		serveErr := <-errCh
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			return serveErr
		}
		return shutdownErr
	}
}

// parseStrategy 将调度策略参数规范化为受支持的领域枚举，拦截拼写错误以防静默回落。
func parseStrategy(raw string) (domain.ScheduleStrategy, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "binpack":
		return domain.StrategyBinPack, nil
	case "spread":
		return domain.StrategySpread, nil
	default:
		return "", fmt.Errorf("invalid strategy %q (supported: BinPack, Spread)", raw)
	}
}
