package main

import (
	"context"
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
	"github.com/zixiliuyue/container-provisioner/internal/webui"
)

const defaultHTTPShutdownTimeout = 5 * time.Second

type masterConfig struct {
	ListenAddr        string
	HTTPListenAddr    string
	DataDir           string
	Strategy          domain.ScheduleStrategy
	HeartbeatInterval time.Duration
	LeaseTTL          time.Duration
	ReconcileInterval time.Duration
	CompactThreshold  int
}

func main() {
	cfg, err := parseMasterFlags(os.Args[1:])
	if err != nil {
		log.Fatalf("rail-master: %v", err)
	}

	srv, err := controlplane.New(controlplane.Config{
		ListenAddr:        cfg.ListenAddr,
		DataDir:           cfg.DataDir,
		Strategy:          cfg.Strategy,
		HeartbeatInterval: cfg.HeartbeatInterval,
		LeaseTTL:          cfg.LeaseTTL,
		ReconcileInterval: cfg.ReconcileInterval,
		CompactThreshold:  cfg.CompactThreshold,
	})
	if err != nil {
		log.Fatalf("rail-master: init failed: %v", err)
	}

	// 捕获 SIGINT/SIGTERM 后显式取消上下文，依次排空 HTTP/SSE 与 gRPC，再调用 srv.Stop() 关闭 WAL。
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	httpCtx, cancelHTTP := context.WithCancel(ctx)
	defer cancelHTTP()

	var httpDone chan error
	if cfg.HTTPListenAddr != "" {
		httpLis, err := net.Listen("tcp", cfg.HTTPListenAddr)
		if err != nil {
			srv.Stop()
			log.Fatalf("rail-master: listen http %s failed: %v", cfg.HTTPListenAddr, err)
		}
		handler := webui.NewHandler(webui.NewControlPlaneAdapter(srv))
		httpDone = make(chan error, 1)
		go func() {
			httpDone <- serveHTTP(httpCtx, httpLis, handler, defaultHTTPShutdownTimeout)
		}()
		log.Printf("rail-master: http dashboard & metrics listening on %s", httpLis.Addr().String())
	}

	log.Printf("rail-master: starting (listen=%s, http_listen=%s, data_dir=%s, strategy=%s, heartbeat=%s, lease_ttl=%s, reconcile=%s, compact_threshold=%d)",
		cfg.ListenAddr, cfg.HTTPListenAddr, cfg.DataDir, cfg.Strategy, cfg.HeartbeatInterval, cfg.LeaseTTL, cfg.ReconcileInterval, cfg.CompactThreshold)

	serveErr := srv.Start(ctx)
	// 先取消并等待 HTTP/SSE 全部退出，再关闭底层 Store，避免在途监控请求访问已关闭的 WAL。
	cancelHTTP()
	var httpErr error
	if httpDone != nil {
		httpErr = <-httpDone
	}
	srv.Stop()
	if serveErr != nil {
		log.Fatalf("rail-master: server exited with error: %v", serveErr)
	}
	if httpErr != nil {
		log.Fatalf("rail-master: http server exited with error: %v", httpErr)
	}
	log.Printf("rail-master: stopped gracefully")
}

// parseMasterFlags 使用独立 FlagSet 解析启动参数，方便单测校验默认值与策略合法性。
func parseMasterFlags(args []string) (masterConfig, error) {
	fs := flag.NewFlagSet("rail-master", flag.ContinueOnError)
	listenAddr := fs.String("listen", ":9090", "gRPC 监听地址")
	httpListenAddr := fs.String("http-listen", "", "可选的内置 Web 监控看板与 Prometheus /metrics 监听地址（默认空字符串禁用）")
	dataDir := fs.String("data-dir", "/tmp/rail-master-data", "WAL 与快照持久化目录")
	strategyFlag := fs.String("strategy", string(domain.StrategyBinPack), "调度策略: BinPack 或 Spread")
	heartbeatInterval := fs.Duration("heartbeat-interval", time.Second, "节点心跳间隔")
	leaseTTL := fs.Duration("lease-ttl", 5*time.Second, "节点租约过期时间")
	reconcileInterval := fs.Duration("reconcile-interval", 500*time.Millisecond, "控制面对账扫描周期")
	compactThreshold := fs.Int("compact-threshold", 128, "触发自动 WAL 快照压缩的追加阈值")
	if err := fs.Parse(args); err != nil {
		return masterConfig{}, err
	}

	strategy, err := parseStrategy(*strategyFlag)
	if err != nil {
		return masterConfig{}, err
	}

	return masterConfig{
		ListenAddr:        *listenAddr,
		HTTPListenAddr:    strings.TrimSpace(*httpListenAddr),
		DataDir:           *dataDir,
		Strategy:          strategy,
		HeartbeatInterval: *heartbeatInterval,
		LeaseTTL:          *leaseTTL,
		ReconcileInterval: *reconcileInterval,
		CompactThreshold:  *compactThreshold,
	}, nil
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
