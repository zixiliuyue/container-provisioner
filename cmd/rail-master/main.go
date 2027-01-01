package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/controlplane"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

func main() {
	listenAddr := flag.String("listen", ":9090", "gRPC 监听地址")
	dataDir := flag.String("data-dir", "/tmp/rail-master-data", "WAL 与快照持久化目录")
	strategyFlag := flag.String("strategy", string(domain.StrategyBinPack), "调度策略: BinPack 或 Spread")
	heartbeatInterval := flag.Duration("heartbeat-interval", time.Second, "节点心跳间隔")
	leaseTTL := flag.Duration("lease-ttl", 5*time.Second, "节点租约过期时间")
	reconcileInterval := flag.Duration("reconcile-interval", 500*time.Millisecond, "控制面对账扫描周期")
	compactThreshold := flag.Int("compact-threshold", 128, "触发自动 WAL 快照压缩的追加阈值")
	flag.Parse()

	strategy, err := parseStrategy(*strategyFlag)
	if err != nil {
		log.Fatalf("rail-master: %v", err)
	}

	srv, err := controlplane.New(controlplane.Config{
		ListenAddr:        *listenAddr,
		DataDir:           *dataDir,
		Strategy:          strategy,
		HeartbeatInterval: *heartbeatInterval,
		LeaseTTL:          *leaseTTL,
		ReconcileInterval: *reconcileInterval,
		CompactThreshold:  *compactThreshold,
	})
	if err != nil {
		log.Fatalf("rail-master: init failed: %v", err)
	}

	// 捕获 SIGINT/SIGTERM 后显式取消上下文并调用 srv.Stop()，确保在途对账退出且 WAL 干净关闭。
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Printf("rail-master: starting (listen=%s, data_dir=%s, strategy=%s, heartbeat=%s, lease_ttl=%s, reconcile=%s, compact_threshold=%d)",
		*listenAddr, *dataDir, strategy, *heartbeatInterval, *leaseTTL, *reconcileInterval, *compactThreshold)

	serveErr := srv.Start(ctx)
	srv.Stop()
	if serveErr != nil {
		log.Fatalf("rail-master: server exited with error: %v", serveErr)
	}
	log.Printf("rail-master: stopped gracefully")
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
