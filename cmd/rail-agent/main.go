package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/agent"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/oci"
	"github.com/zixiliuyue/container-provisioner/internal/runtime"
	"github.com/zixiliuyue/container-provisioner/internal/runtime/linux"
	"github.com/zixiliuyue/container-provisioner/internal/runtime/proc"
	"github.com/zixiliuyue/container-provisioner/internal/runtime/sim"
	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
)

type agentFlags struct {
	NodeID                string
	MasterRaw             string
	MasterAddrs           []string
	ListenAddr            string
	AdvertiseAddr         string
	DriverName            string
	StateDir              string
	StorageDriver         string
	VolumeAllowedPrefixes []string
	OCIInsecureRegistries []string
	OCITLSCAFile          string
	OCIAuthFile           string
	Capacity              domain.ResourceSpec
	PortStart             int32
	PortEnd               int32
	Labels                map[string]string
	BackoffBase           time.Duration
	BackoffMax            time.Duration
	ServerTLS             *tlsx.Config
	ClientTLS             *tlsx.Config
}

func main() {
	// 必须在 flag.Parse() 之前检测容器自举与 Exec 哨兵参数：
	// LinuxDriver 会 re-exec /proc/self/exe 拉起隔离命名空间内的 PID 1 或执行命令，
	// 若误入正常 flag 解析流程将破坏管道握手。
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case linux.InitSentinel:
			linux.RunContainerInit()
			return
		case linux.ExecSentinel:
			linux.RunContainerExec()
			return
		}
	}

	cfg, err := parseAgentFlags(os.Args[1:])
	if err != nil {
		log.Fatalf("rail-agent: %v", err)
	}

	drv, resolvedStateDir, err := buildDriver(cfg)
	if err != nil {
		log.Fatalf("rail-agent: %v", err)
	}

	ag, err := agent.New(agent.Config{
		NodeID:         cfg.NodeID,
		MasterAddr:     cfg.MasterRaw,
		MasterAddrs:    cfg.MasterAddrs,
		ListenAddr:     cfg.ListenAddr,
		AdvertiseAddr:  cfg.AdvertiseAddr,
		Capacity:       cfg.Capacity,
		PortRangeStart: cfg.PortStart,
		PortRangeEnd:   cfg.PortEnd,
		Labels:         cfg.Labels,
		BackoffBase:    cfg.BackoffBase,
		BackoffMax:     cfg.BackoffMax,
		ServerTLS:      cfg.ServerTLS,
		ClientTLS:      cfg.ClientTLS,
	}, drv)
	if err != nil {
		log.Fatalf("rail-agent: init failed: %v", err)
	}

	// 捕获 SIGINT/SIGTERM 取消 Run(ctx)，触发优雅停机与 DeregisterNode，避免控制面误等租约超时。
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Printf("rail-agent[%s]: starting (masters=%v, listen=%s, driver=%s, storage=%s, state_dir=%s, cpu=%d, mem=%d, disk=%d, ports=%d-%d, tls=%v)",
		cfg.NodeID, cfg.MasterAddrs, cfg.ListenAddr, drv.Name(), cfg.StorageDriver, resolvedStateDir,
		cfg.Capacity.CPUMillis, cfg.Capacity.MemoryMB, cfg.Capacity.DiskMB, cfg.PortStart, cfg.PortEnd, cfg.ServerTLS != nil)

	if err := ag.Run(ctx); err != nil {
		log.Fatalf("rail-agent[%s]: run failed: %v", cfg.NodeID, err)
	}
}

// parseAgentFlags 使用独立 FlagSet 解析启动参数并执行多 Master 与 mTLS fail-closed 校验，
// 便于单测直接验证边界输入而不必拉起子进程。
func parseAgentFlags(args []string) (agentFlags, error) {
	fs := flag.NewFlagSet("rail-agent", flag.ContinueOnError)
	nodeID := fs.String("node-id", "", "节点唯一标识（为空时默认回退到主机名）")
	masterAddr := fs.String("master", "127.0.0.1:9090", "控制面 rail-master gRPC 地址（支持逗号分隔多节点列表）")
	listenAddr := fs.String("listen", "127.0.0.1:0", "NodeAgentService 本地监听地址")
	advertiseAddr := fs.String("advertise", "", "上报给控制面的可回连地址（留空则自动推导）")
	driverName := fs.String("driver", "proc", "容器运行时驱动: sim、proc 或 linux")
	stateDir := fs.String("state-dir", "", "容器工作目录（proc/linux 驱动默认 /tmp/rail-agent-<node-id>）")
	storageDriverFlag := fs.String("storage-driver", linux.StorageDriverAuto, "linux 驱动镜像存储驱动: auto、overlay 或 vfs")
	volumePrefixesFlag := fs.String("volume-allowed-prefixes", "", "允许 bind 挂载的宿主机目录前缀白名单（逗号分隔绝对路径；留空默认禁用 bind）")
	ociInsecureFlag := fs.String("oci-insecure-registries", "", "允许 HTTP 或跳过 HTTPS 强制的 OCI 镜像仓库列表（逗号分隔 host 或 host:port）")
	ociTLSCAFlag := fs.String("oci-tls-ca", "", "OCI 镜像仓库自定义 PEM CA 证书文件路径")
	ociAuthFileFlag := fs.String("oci-auth-file", "", "OCI 镜像仓库 Docker/OCI auth.json 鉴权文件路径")
	cpuMillis := fs.Int64("cpu", 4000, "节点 CPU 容量（毫核）")
	memMB := fs.Int64("mem", 4096, "节点内存容量（MB）")
	diskMB := fs.Int64("disk", 20480, "节点磁盘容量（MB）")
	portStart := fs.Int("port-start", 20000, "动态宿主机端口池起始端口")
	portEnd := fs.Int("port-end", 29999, "动态宿主机端口池结束端口")
	labelsFlag := fs.String("labels", "", "节点调度标签，格式 k1=v1,k2=v2")
	backoffBase := fs.Duration("backoff-base", 500*time.Millisecond, "容器异常退出重启退避初值")
	backoffMax := fs.Duration("backoff-max", 10*time.Second, "容器异常退出重启退避上限")
	tlsCA := fs.String("tls-ca", "", "mTLS 根 CA 证书文件路径")
	tlsCert := fs.String("tls-cert", "", "Agent 证书文件路径（同时用于服务端与客户端 mTLS）")
	tlsKey := fs.String("tls-key", "", "Agent 私钥文件路径")
	tlsServerName := fs.String("tls-server-name", "", "可选覆盖连接控制面时的证书 SAN 校验名")
	if err := fs.Parse(args); err != nil {
		return agentFlags{}, err
	}

	resolvedNodeID := strings.TrimSpace(*nodeID)
	if resolvedNodeID == "" {
		host, err := os.Hostname()
		if err != nil || strings.TrimSpace(host) == "" {
			return agentFlags{}, fmt.Errorf("-node-id is required (hostname fallback failed: %v)", err)
		}
		resolvedNodeID = strings.TrimSpace(host)
	}

	masterAddrs, err := apiv1.ParseMasterAddrs(*masterAddr)
	if err != nil {
		return agentFlags{}, fmt.Errorf("invalid -master: %w", err)
	}

	if *portStart < 1 || *portEnd > 65535 || *portEnd < *portStart {
		return agentFlags{}, fmt.Errorf("invalid port range [%d, %d] (must satisfy 1 <= start <= end <= 65535)", *portStart, *portEnd)
	}

	labels, err := parseLabels(*labelsFlag)
	if err != nil {
		return agentFlags{}, err
	}

	// 启动期提前执行 Fail-Closed 校验：即使当前未走 OCI 拉取路径，也能立即拦截非法存储驱动、
	// 非绝对挂载前缀以及缺失或损坏的 CA/auth.json 文件，避免运行期首次创建容器才暴露配置错误。
	storageDriver, err := linux.ValidateStorageDriver(*storageDriverFlag)
	if err != nil {
		return agentFlags{}, fmt.Errorf("invalid -storage-driver: %w", err)
	}
	volumePrefixes, err := parseVolumeAllowedPrefixes(*volumePrefixesFlag)
	if err != nil {
		return agentFlags{}, fmt.Errorf("invalid -volume-allowed-prefixes: %w", err)
	}
	insecureRegistries := parseCSVList(*ociInsecureFlag)
	ociCAFile := strings.TrimSpace(*ociTLSCAFlag)
	ociAuthFile := strings.TrimSpace(*ociAuthFileFlag)
	if ociCAFile != "" || ociAuthFile != "" {
		// 直接复用 oci.NewClient 的 PEM 解析与脱敏 JSON/base64 校验逻辑，保证错误消息不泄露任何凭据原文。
		if _, err := oci.NewClient(oci.ClientConfig{
			InsecureRegistries: insecureRegistries,
			TLSCAFile:          ociCAFile,
			AuthFile:           ociAuthFile,
		}); err != nil {
			return agentFlags{}, fmt.Errorf("invalid OCI client config: %w", err)
		}
	}

	caFile := strings.TrimSpace(*tlsCA)
	certFile := strings.TrimSpace(*tlsCert)
	keyFile := strings.TrimSpace(*tlsKey)
	serverName := strings.TrimSpace(*tlsServerName)
	var serverTLS, clientTLS *tlsx.Config
	if caFile != "" || certFile != "" || keyFile != "" || serverName != "" {
		// Agent 同时充当 NodeAgentService mTLS 服务端与 AgentControlService mTLS 客户端，
		// 任意 TLS 参数启用后必须同时齐备 CA、证书与私钥，防止半配置启动或静默退化为明文。
		if caFile == "" || certFile == "" || keyFile == "" {
			return agentFlags{}, errors.New("TLS enabled: -tls-ca, -tls-cert and -tls-key must all be provided")
		}
		serverTLS = &tlsx.Config{
			CAFile:            caFile,
			CertFile:          certFile,
			KeyFile:           keyFile,
			RequireClientCert: true,
			AllowedClientOUs:  []string{tlsx.RoleMaster},
		}
		clientTLS = &tlsx.Config{
			CAFile:     caFile,
			CertFile:   certFile,
			KeyFile:    keyFile,
			ServerName: serverName,
		}
		if err := serverTLS.Validate(); err != nil {
			return agentFlags{}, fmt.Errorf("invalid server tls config: %w", err)
		}
		if err := clientTLS.Validate(); err != nil {
			return agentFlags{}, fmt.Errorf("invalid client tls config: %w", err)
		}
	}

	return agentFlags{
		NodeID:                resolvedNodeID,
		MasterRaw:             *masterAddr,
		MasterAddrs:           masterAddrs,
		ListenAddr:            *listenAddr,
		AdvertiseAddr:         *advertiseAddr,
		DriverName:            *driverName,
		StateDir:              *stateDir,
		StorageDriver:         storageDriver,
		VolumeAllowedPrefixes: volumePrefixes,
		OCIInsecureRegistries: insecureRegistries,
		OCITLSCAFile:          ociCAFile,
		OCIAuthFile:           ociAuthFile,
		Capacity:              domain.ResourceSpec{CPUMillis: *cpuMillis, MemoryMB: *memMB, DiskMB: *diskMB},
		PortStart:             int32(*portStart),
		PortEnd:               int32(*portEnd),
		Labels:                labels,
		BackoffBase:           *backoffBase,
		BackoffMax:            *backoffMax,
		ServerTLS:             serverTLS,
		ClientTLS:             clientTLS,
	}, nil
}

// buildLinuxConfig 将已解析校验的 Agent 启动参数完整映射为 linux.Config。
func buildLinuxConfig(cfg agentFlags, resolvedDir string, alloc *runtime.PortAllocator) linux.Config {
	return linux.Config{
		StateDir:              resolvedDir,
		PortAllocator:         alloc,
		StorageDriver:         cfg.StorageDriver,
		VolumeAllowedPrefixes: cfg.VolumeAllowedPrefixes,
		OCIInsecureRegistries: cfg.OCIInsecureRegistries,
		OCITLSCAFile:          cfg.OCITLSCAFile,
		OCIAuthFile:           cfg.OCIAuthFile,
	}
}

// buildDriver 根据 -driver 选择纯内存 SimDriver、宿主机子进程 ProcDriver 或原生隔离 LinuxDriver。
// SimDriver 关闭 OS 真实端口探测，便于单机多节点模拟而不受本地占用端口干扰；ProcDriver/LinuxDriver 默认开启探测。
func buildDriver(cfg agentFlags) (runtime.RuntimeDriver, string, error) {
	switch strings.ToLower(strings.TrimSpace(cfg.DriverName)) {
	case "sim":
		alloc := runtime.NewPortAllocator(cfg.PortStart, cfg.PortEnd, false)
		return sim.NewDriver(sim.SimConfig{PortAllocator: alloc}), "(memory)", nil
	case "proc":
		dir := strings.TrimSpace(cfg.StateDir)
		if dir == "" {
			dir = fmt.Sprintf("/tmp/rail-agent-%s", cfg.NodeID)
		}
		alloc := runtime.NewPortAllocator(cfg.PortStart, cfg.PortEnd, true)
		drv, err := proc.NewDriver(dir, alloc)
		if err != nil {
			return nil, "", fmt.Errorf("init proc driver: %w", err)
		}
		return drv, dir, nil
	case "linux":
		dir := strings.TrimSpace(cfg.StateDir)
		if dir == "" {
			dir = fmt.Sprintf("/tmp/rail-agent-%s", cfg.NodeID)
		}
		alloc := runtime.NewPortAllocator(cfg.PortStart, cfg.PortEnd, true)
		drv, err := linux.NewDriver(buildLinuxConfig(cfg, dir, alloc))
		if err != nil {
			return nil, "", fmt.Errorf("init linux driver: %w", err)
		}
		if !linux.HasContainerPrivileges() {
			log.Printf("rail-agent[%s]: WARNING linux driver lacks CAP_SYS_ADMIN/CAP_NET_ADMIN; CreateAndStart will fail until granted", cfg.NodeID)
		}
		return drv, dir, nil
	default:
		return nil, "", fmt.Errorf("invalid driver %q (supported: sim, proc, linux)", cfg.DriverName)
	}
}

// parseCSVList 解析逗号分隔字符串并裁剪空白、忽略空片段；结果为空时返回 nil 以维持零值语义。
func parseCSVList(raw string) []string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	var out []string
	for _, item := range strings.Split(trimmed, ",") {
		part := strings.TrimSpace(item)
		if part == "" {
			continue
		}
		out = append(out, part)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// parseVolumeAllowedPrefixes 解析并校验宿主机 bind 挂载白名单前缀（与 linux.ValidateBindSource 口径一致）。
func parseVolumeAllowedPrefixes(raw string) ([]string, error) {
	prefixes := parseCSVList(raw)
	for _, p := range prefixes {
		if !filepath.IsAbs(p) || strings.ContainsRune(p, 0) {
			return nil, fmt.Errorf("prefix %q must be an absolute path without NUL", p)
		}
		// 拒绝根路径 "/"（含 "///" 等冗余写法），避免放开整个宿主机根目录 bind 挂载。
		if filepath.Clean(p) == "/" {
			return nil, fmt.Errorf("prefix %q must not be root '/'", p)
		}
	}
	return prefixes, nil
}

// parseLabels 解析逗号分隔的 k=v 标签字符串，拒绝空键或缺失 '=' 的畸形片段。
func parseLabels(raw string) (map[string]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	out := make(map[string]string)
	for _, item := range strings.Split(trimmed, ",") {
		part := strings.TrimSpace(item)
		if part == "" {
			continue
		}
		k, v, ok := strings.Cut(part, "=")
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if !ok || k == "" {
			return nil, fmt.Errorf("invalid label %q (expected key=value)", part)
		}
		out[k] = v
	}
	return out, nil
}
