package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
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

const defaultAgentDNSListen = "10.88.0.1:53"

type agentFlags struct {
	NodeID                 string
	MasterRaw              string
	MasterAddrs            []string
	ListenAddr             string
	AdvertiseAddr          string
	DriverName             string
	StateDir               string
	StorageDriver          string
	VolumeAllowedPrefixes  []string
	OCIInsecureRegistries  []string
	OCITLSCAFile           string
	OCIAuthFile            string
	Capacity               domain.ResourceSpec
	PortStart              int32
	PortEnd                int32
	Labels                 map[string]string
	BackoffBase            time.Duration
	BackoffMax             time.Duration
	ServerTLS              *tlsx.Config
	ClientTLS              *tlsx.Config
	TLSReloadInterval      time.Duration
	GCEnabled              bool
	GCHighPercent          int
	GCLowPercent           int
	GCInterval             time.Duration
	GCMaxUnusedBytes       int64
	GCEvictNoExecute       bool
	DNSEnabled             bool
	DNSListen              string
	DNSUpstreams           []string
	DNSClusterDomain       string
	ServiceProxyEnabled    bool
	ServiceProxyListenHost string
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

	ag, err := agent.New(buildAgentConfig(cfg), drv)
	if err != nil {
		log.Fatalf("rail-agent: init failed: %v", err)
	}

	// 捕获 SIGINT/SIGTERM 取消 Run(ctx)，触发优雅停机与 DeregisterNode，避免控制面误等租约超时。
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if cfg.ServiceProxyEnabled && cfg.ServiceProxyListenHost == "" && !strings.EqualFold(strings.TrimSpace(cfg.DriverName), "linux") {
		log.Printf("rail-agent[%s]: WARNING -service-proxy-enabled with -driver=%s does not auto-mount ClusterIP VIPs on lo; configure -service-proxy-listen-host or provision host VIPs manually", cfg.NodeID, cfg.DriverName)
	}

	log.Printf("rail-agent[%s]: starting (masters=%v, listen=%s, driver=%s, storage=%s, state_dir=%s, cpu=%d, mem=%d, disk=%d, ports=%d-%d, tls=%v, tls_reload_interval=%s, gc_enabled=%v, gc_high=%d%%, gc_low=%d%%, gc_interval=%s, gc_max_unused_bytes=%d, gc_no_execute=%v, dns_enabled=%v, dns_listen=%s, svc_proxy_enabled=%v)",
		cfg.NodeID, cfg.MasterAddrs, cfg.ListenAddr, drv.Name(), cfg.StorageDriver, resolvedStateDir,
		cfg.Capacity.CPUMillis, cfg.Capacity.MemoryMB, cfg.Capacity.DiskMB, cfg.PortStart, cfg.PortEnd, cfg.ServerTLS != nil,
		cfg.TLSReloadInterval, cfg.GCEnabled, cfg.GCHighPercent, cfg.GCLowPercent, cfg.GCInterval, cfg.GCMaxUnusedBytes, cfg.GCEvictNoExecute,
		cfg.DNSEnabled, cfg.DNSListen, cfg.ServiceProxyEnabled)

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
	tlsReloadInterval := fs.Duration("tls-reload-interval", 5*time.Second, "mTLS 证书与 CA 热轮换轮询周期（0 表示仅依赖 SIGHUP）")
	gcEnabled := fs.Bool("gc-enabled", false, "启用节点磁盘水位检测、OCI/容器目录 GC 与磁盘压力污点上报")
	gcHighPercent := fs.Int("gc-high-percent", 85, "触发 GC 与磁盘压力评估的使用率高水位百分比（1-99）")
	gcLowPercent := fs.Int("gc-low-percent", 75, "解除磁盘压力标记的使用率低水位百分比（1 <= low < high <= 99）")
	gcInterval := fs.Duration("gc-interval", 30*time.Second, "磁盘水位检查周期（启用 -gc-enabled 时必须 > 0）")
	gcMaxUnusedBytes := fs.Int64("gc-max-unused-bytes", 0, "GC 时保留的未引用镜像预算字节数（0 表示回收全部未引用镜像）")
	gcEvictNoExecute := fs.Bool("gc-evict-noexecute", false, "持续磁盘压力时请求控制面附加 NoExecute 污点驱动驱逐")
	dnsEnabledFlag := fs.Bool("dns-enabled", false, "启用节点本地 Cluster DNS 服务（UDP/TCP）")
	dnsListenFlag := fs.String("dns-listen", "", "Cluster DNS 监听地址 ip:port（启用 -dns-enabled 且留空时默认 10.88.0.1:53）")
	dnsUpstreamsFlag := fs.String("dns-upstreams", "", "可选的非集群域名上游 DNS 列表（逗号分隔 ip 或 ip:port）")
	dnsClusterDomainFlag := fs.String("dns-cluster-domain", domain.ClusterDomain, "Cluster DNS 权威根域名后缀")
	serviceProxyEnabledFlag := fs.Bool("service-proxy-enabled", false, "启用节点本地四层 ClusterIP ServiceProxy")
	serviceProxyListenHostFlag := fs.String("service-proxy-listen-host", "", "可选覆盖 ServiceProxy 监听 IP（留空则绑定各 Service ClusterIP）")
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

	dnsListen := strings.TrimSpace(*dnsListenFlag)
	if *dnsEnabledFlag && dnsListen == "" {
		dnsListen = defaultAgentDNSListen
	}
	dnsUpstreams := parseCSVList(*dnsUpstreamsFlag)
	rawClusterDomain := strings.TrimSpace(*dnsClusterDomainFlag)
	dnsClusterDomain := rawClusterDomain
	if dnsClusterDomain == "" {
		dnsClusterDomain = domain.ClusterDomain
	}
	if dnsListen != "" {
		if err := validateDNSListenAddr(dnsListen); err != nil {
			return agentFlags{}, fmt.Errorf("invalid -dns-listen: %w", err)
		}
	}
	// 无论 -dns-enabled 是否开启，只要显式传入监听地址、上游列表或自定义根域即复用 agent.NewDNSServer 执行 dry 校验（不绑定端口），
	// 避免错误配置潜伏至后续开启时才暴露。
	if *dnsEnabledFlag || dnsListen != "" || len(dnsUpstreams) > 0 || rawClusterDomain != domain.ClusterDomain {
		dryListen := dnsListen
		if dryListen == "" {
			dryListen = defaultAgentDNSListen
		}
		if _, err := agent.NewDNSServer(agent.DNSConfig{
			Enabled:         true,
			ListenAddr:      dryListen,
			UpstreamServers: dnsUpstreams,
			ClusterDomain:   dnsClusterDomain,
		}); err != nil {
			return agentFlags{}, fmt.Errorf("invalid DNS config: %w", err)
		}
	}

	serviceProxyListenHost := strings.TrimSpace(*serviceProxyListenHostFlag)
	if serviceProxyListenHost != "" && net.ParseIP(serviceProxyListenHost) == nil {
		return agentFlags{}, fmt.Errorf("invalid -service-proxy-listen-host %q: must be a valid IP address", *serviceProxyListenHostFlag)
	}

	// 启动期对热轮换与磁盘 GC 参数执行 fail-closed 校验，避免非法阈值或负周期潜伏到运行期才失效。
	if *tlsReloadInterval < 0 {
		return agentFlags{}, fmt.Errorf("invalid -tls-reload-interval %s (must be >= 0)", *tlsReloadInterval)
	}
	if *gcLowPercent < 1 || *gcHighPercent > 99 || *gcLowPercent >= *gcHighPercent {
		return agentFlags{}, fmt.Errorf("invalid GC thresholds low=%d high=%d (must satisfy 1 <= low < high <= 99)", *gcLowPercent, *gcHighPercent)
	}
	if *gcMaxUnusedBytes < 0 {
		return agentFlags{}, fmt.Errorf("invalid -gc-max-unused-bytes %d (must be >= 0)", *gcMaxUnusedBytes)
	}
	if *gcInterval < 0 || (*gcEnabled && *gcInterval <= 0) {
		return agentFlags{}, fmt.Errorf("invalid -gc-interval %s (must be > 0 when -gc-enabled is true and >= 0 otherwise)", *gcInterval)
	}
	if *gcEnabled && resolveAgentStateDir(*driverName, *stateDir, resolvedNodeID) == "" {
		return agentFlags{}, fmt.Errorf("invalid GC config: -gc-enabled with -driver=%s requires explicit -state-dir", *driverName)
	}

	return agentFlags{
		NodeID:                 resolvedNodeID,
		MasterRaw:              *masterAddr,
		MasterAddrs:            masterAddrs,
		ListenAddr:             *listenAddr,
		AdvertiseAddr:          *advertiseAddr,
		DriverName:             *driverName,
		StateDir:               *stateDir,
		StorageDriver:          storageDriver,
		VolumeAllowedPrefixes:  volumePrefixes,
		OCIInsecureRegistries:  insecureRegistries,
		OCITLSCAFile:           ociCAFile,
		OCIAuthFile:            ociAuthFile,
		Capacity:               domain.ResourceSpec{CPUMillis: *cpuMillis, MemoryMB: *memMB, DiskMB: *diskMB},
		PortStart:              int32(*portStart),
		PortEnd:                int32(*portEnd),
		Labels:                 labels,
		BackoffBase:            *backoffBase,
		BackoffMax:             *backoffMax,
		ServerTLS:              serverTLS,
		ClientTLS:              clientTLS,
		TLSReloadInterval:      *tlsReloadInterval,
		GCEnabled:              *gcEnabled,
		GCHighPercent:          *gcHighPercent,
		GCLowPercent:           *gcLowPercent,
		GCInterval:             *gcInterval,
		GCMaxUnusedBytes:       *gcMaxUnusedBytes,
		GCEvictNoExecute:       *gcEvictNoExecute,
		DNSEnabled:             *dnsEnabledFlag,
		DNSListen:              dnsListen,
		DNSUpstreams:           dnsUpstreams,
		DNSClusterDomain:       dnsClusterDomain,
		ServiceProxyEnabled:    *serviceProxyEnabledFlag,
		ServiceProxyListenHost: serviceProxyListenHost,
	}, nil
}

// resolveAgentStateDir 与 buildDriver 保持一致的状态目录推导口径：
// proc/linux 默认回退 /tmp/rail-agent-<node-id>，sim 纯内存驱动无默认落盘目录故返回空字符串。
func resolveAgentStateDir(driverName, stateDir, nodeID string) string {
	dir := strings.TrimSpace(stateDir)
	if dir != "" {
		return dir
	}
	switch strings.ToLower(strings.TrimSpace(driverName)) {
	case "proc", "linux":
		return fmt.Sprintf("/tmp/rail-agent-%s", nodeID)
	default:
		return ""
	}
}

// buildAgentConfig 将已校验的启动参数转换为 agent.Config；仅在对应开关开启时注入 DNS / ServiceProxy / DiskPressure 配置。
func buildAgentConfig(cfg agentFlags) agent.Config {
	agCfg := agent.Config{
		NodeID:            cfg.NodeID,
		MasterAddr:        cfg.MasterRaw,
		MasterAddrs:       cfg.MasterAddrs,
		ListenAddr:        cfg.ListenAddr,
		AdvertiseAddr:     cfg.AdvertiseAddr,
		Capacity:          cfg.Capacity,
		PortRangeStart:    cfg.PortStart,
		PortRangeEnd:      cfg.PortEnd,
		Labels:            cfg.Labels,
		BackoffBase:       cfg.BackoffBase,
		BackoffMax:        cfg.BackoffMax,
		ServerTLS:         cfg.ServerTLS,
		ClientTLS:         cfg.ClientTLS,
		TLSReloadInterval: cfg.TLSReloadInterval,
	}
	if cfg.GCEnabled {
		agCfg.DiskPressure = agent.NodeDiskPressureConfig{
			Enabled:              true,
			HighThresholdPercent: cfg.GCHighPercent,
			LowThresholdPercent:  cfg.GCLowPercent,
			CheckInterval:        cfg.GCInterval,
			MaxUnusedImageBytes:  cfg.GCMaxUnusedBytes,
			EvictNoExecute:       cfg.GCEvictNoExecute,
			StateDir:             resolveAgentStateDir(cfg.DriverName, cfg.StateDir, cfg.NodeID),
		}
	}
	if cfg.DNSEnabled {
		agCfg.DNS = &agent.DNSConfig{
			Enabled:         true,
			ListenAddr:      cfg.DNSListen,
			UpstreamServers: append([]string(nil), cfg.DNSUpstreams...),
			ClusterDomain:   cfg.DNSClusterDomain,
		}
	}
	if cfg.ServiceProxyEnabled {
		proxyCfg := &agent.ServiceProxyConfig{
			Enabled:    true,
			NodeID:     cfg.NodeID,
			ListenHost: cfg.ServiceProxyListenHost,
		}
		// linux 驱动未覆盖 -service-proxy-listen-host 时自动挂载 <ClusterIP>/32 至 lo，确保开箱可访问 ClusterIP。
		if cfg.ServiceProxyListenHost == "" && strings.EqualFold(strings.TrimSpace(cfg.DriverName), "linux") {
			proxyCfg.VIPManager = linux.NewNetlinkVIPManager("lo")
		}
		agCfg.ServiceProxy = proxyCfg
	}
	return agCfg
}

// validateDNSListenAddr 校验 host:port 格式及端口号范围 [0, 65535]，弥补 net.SplitHostPort 不校验数值端口的缺口。
func validateDNSListenAddr(addr string) error {
	_, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 0 || port > 65535 {
		return fmt.Errorf("port %q out of range [0, 65535]", portStr)
	}
	return nil
}

// resolveLinuxDNSServerIP 从 -dns-listen 提取具体的单播监听 IP 写入容器 /etc/resolv.conf；
// 未启用 DNS、监听通配地址（0.0.0.0 / ::）或省略 host 时返回空字符串，交由 LinuxDriver 回退至网桥网关 IP。
func resolveLinuxDNSServerIP(cfg agentFlags) string {
	if !cfg.DNSEnabled || cfg.DNSListen == "" {
		return ""
	}
	host, _, err := net.SplitHostPort(cfg.DNSListen)
	if err != nil || host == "" {
		return ""
	}
	ip := net.ParseIP(host)
	if ip == nil || ip.IsUnspecified() {
		return ""
	}
	return host
}

// buildLinuxConfig 将已解析校验的 Agent 启动参数完整映射为 linux.Config。
func buildLinuxConfig(cfg agentFlags, resolvedDir string, alloc *runtime.PortAllocator) linux.Config {
	var dnsUpstream []string
	// 仅在启用本地 Cluster DNS 时向容器注入备用上游，避免关闭 DNS 开关仍泄漏备用 DNS 配置。
	if cfg.DNSEnabled && len(cfg.DNSUpstreams) > 0 {
		dnsUpstream = append([]string(nil), cfg.DNSUpstreams...)
	}
	return linux.Config{
		StateDir:              resolvedDir,
		PortAllocator:         alloc,
		StorageDriver:         cfg.StorageDriver,
		VolumeAllowedPrefixes: cfg.VolumeAllowedPrefixes,
		OCIInsecureRegistries: cfg.OCIInsecureRegistries,
		OCITLSCAFile:          cfg.OCITLSCAFile,
		OCIAuthFile:           cfg.OCIAuthFile,
		DNSServerIP:           resolveLinuxDNSServerIP(cfg),
		DNSUpstream:           dnsUpstream,
		DNSClusterDomain:      cfg.DNSClusterDomain,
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
