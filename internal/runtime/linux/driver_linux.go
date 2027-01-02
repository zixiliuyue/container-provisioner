//go:build linux

package linux

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/oci"
	"github.com/zixiliuyue/container-provisioner/internal/runtime"
)

const (
	defaultPidsMax     = int64(256)
	defaultInitExe     = "/proc/self/exe"
	defaultLogCapacity = 512
	maxLogLineBytes    = 1024 * 1024
	removeStopGrace    = 100 * time.Millisecond
	ioDrainTimeout     = 300 * time.Millisecond
)

// 编译期断言确保 LinuxDriver 严格满足 RuntimeDriver 与 ImageDriver 契约。
var (
	_ runtime.RuntimeDriver = (*Driver)(nil)
	_ runtime.ImageDriver   = (*Driver)(nil)
)

// Config 描述 LinuxDriver 的初始化参数；未指定的可选字段均回退到安全默认值。
type Config struct {
	StateDir              string
	BridgeName            string
	BridgeCIDR            string
	CgroupRoot            string
	CgroupPrefix          string
	PortAllocator         *runtime.PortAllocator
	PidsMax               int64
	InitExe               string
	LogCapacity           int
	StorageDriver         string
	VolumeAllowedPrefixes []string
	OCIInsecureRegistries []string
	OCITLSCAFile          string
	OCIAuthFile           string
	// DNSServerIP 指定容器 /etc/resolv.conf 的首选 Cluster DNS IP；为空时回退至网桥网关 IP。
	DNSServerIP string
	// DNSUpstream 指定可选的备用上游 DNS IP 列表（支持 ip 或 ip:port，写入时剥离端口并去重）。
	DNSUpstream []string
	// DNSClusterDomain 指定容器 /etc/resolv.conf search 域使用的集群根域名后缀（为空时默认 domain.ClusterDomain）。
	DNSClusterDomain string
}

type linuxContainer struct {
	status           runtime.RuntimeStatus
	containerDir     string
	image            string                 // 创建容器时指定的原始镜像引用，供 GC 识别活跃镜像
	overlayLayerKeys []string               // 位于 overlay-layers/ 下的只读层键列表，防止运行中层被误清
	workDir          string                 // 容器配置的默认工作目录（为空时 Exec 切换至 "/"）
	env              map[string]string      // 容器显式声明的环境变量副本，供 Exec 复用且不泄漏宿主机环境
	security         *ProcessSecurityConfig // 创建时解析完成的安全配置快照，供 CGO Exec 沿用一致的 UID/Caps/seccomp
	pgid             int
	sigMu            sync.Mutex // 串行化 cmd.Wait() 回收与向 -pgid 发信号，防止回收后向内核复用的 PGID 误发信号
	reaped           bool       // 主进程已完成 cmd.Wait() 回收后置为 true（早于耗时的网络/cgroup/IO 清理）
	exited           bool
	removing         bool          // 标记正在锁外执行销毁，防止并发 CreateAndStart 覆盖或并发 Remove 提前返回
	removeDone       chan struct{} // 本轮销毁尝试结束（无论成败）后关闭，用于唤醒等待中的并发 Remove
	done             chan struct{} // 进程回收、网络/cgroup 销毁且状态更新完成后关闭
	logs             *logBuffer
	prevCPUNanos     uint64
	prevSampleAt     time.Time
	hasCPUSample     bool
}

// Driver 基于 Linux Namespace（UTS/PID/Mount/IPC/Net）、pivot_root、OverlayFS、Cgroup v1/v2 与 Netlink/TCP 代理
// 实现原生容器隔离运行时。
type Driver struct {
	mu                    sync.Mutex
	volMu                 sync.Mutex // 串行化命名卷首次创建与新建属主 Chown，避免并发竞态
	overlayMu             sync.Mutex // 串行化含 whiteout 的 OCI 只读层物化与 .ready 提交
	stateDir              string
	volumesDir            string
	overlayLayersDir      string
	storageDriver         string
	volumeAllowedPrefixes []string
	ociStore              *oci.Store
	cgroup                CgroupManager
	network               *NetworkManager
	dnsServerIP           string
	dnsUpstream           []string
	dnsClusterDomain      string
	pidsMax               int64
	initExe               string
	logCap                int
	containers            map[string]*linuxContainer

	// 以下可选钩子仅用于无特权单测注入权限判断、进程属性、网络清理、信号发送、waitid 与 exec 计划，生产路径均为 nil。
	hasPrivilegesFn    func() bool
	buildSysProcAttrFn func() *syscall.SysProcAttr
	teardownNetworkFn  func(id string) error
	signalPGIDFn       func(pgid int, sig syscall.Signal) error
	waitMainProcessFn  func(pid int) error
	execCmdFn          func(pid int, workDir string, command []string, env map[string]string) (*execPlan, error)
}

// NewDriver 初始化 LinuxDriver 及其 Cgroup/Network/OCI 存储管理器，并确保 StateDir 存在。
// 构造阶段提前校验存储驱动、OCI TLS CA 与 Auth 配置（Fail-Closed），但不触发内核特权操作。
func NewDriver(cfg Config) (*Driver, error) {
	if strings.TrimSpace(cfg.StateDir) == "" {
		return nil, fmt.Errorf("StateDir must not be empty")
	}
	if cfg.PidsMax < 0 {
		return nil, fmt.Errorf("PidsMax must be non-negative, got %d", cfg.PidsMax)
	}
	storageDriver, err := ValidateStorageDriver(cfg.StorageDriver)
	if err != nil {
		return nil, err
	}
	// Linux 下 auto 固定解析为 overlay；若运行期内核不支持 OverlayFS 则 Fail-Closed 报错，绝不静默降级至 vfs。
	if storageDriver == StorageDriverAuto {
		storageDriver = StorageDriverOverlay
	}

	absStateDir, err := filepath.Abs(cfg.StateDir)
	if err != nil {
		return nil, fmt.Errorf("resolve StateDir: %w", err)
	}
	if err := os.MkdirAll(absStateDir, 0o755); err != nil {
		return nil, fmt.Errorf("create StateDir %s: %w", absStateDir, err)
	}

	ociClient, err := oci.NewClient(oci.ClientConfig{
		InsecureRegistries: cfg.OCIInsecureRegistries,
		TLSCAFile:          cfg.OCITLSCAFile,
		AuthFile:           cfg.OCIAuthFile,
	})
	if err != nil {
		return nil, domain.MarkPermanent(fmt.Errorf("init oci client: %w", err))
	}
	ociStore, err := oci.NewStore(oci.StoreConfig{
		RootDir: absStateDir,
		Client:  ociClient,
	})
	if err != nil {
		return nil, fmt.Errorf("init oci store: %w", err)
	}

	pidsMax := cfg.PidsMax
	if pidsMax == 0 {
		pidsMax = defaultPidsMax
	}
	initExe := strings.TrimSpace(cfg.InitExe)
	if initExe == "" {
		initExe = defaultInitExe
	}
	logCap := cfg.LogCapacity
	if logCap <= 0 {
		logCap = defaultLogCapacity
	}

	cgMgr, err := NewCgroupManager(cfg.CgroupRoot, cfg.CgroupPrefix)
	if err != nil {
		return nil, fmt.Errorf("init cgroup manager: %w", err)
	}
	netMgr, err := NewNetworkManager(cfg.BridgeName, cfg.BridgeCIDR, cfg.PortAllocator)
	if err != nil {
		return nil, fmt.Errorf("init network manager: %w", err)
	}

	dnsServerIP := strings.TrimSpace(cfg.DNSServerIP)
	if dnsServerIP != "" && net.ParseIP(dnsServerIP) == nil {
		return nil, domain.MarkPermanent(fmt.Errorf("invalid DNSServerIP %q", cfg.DNSServerIP))
	}
	dnsClusterDomain, err := validateAndNormalizeClusterDomain(cfg.DNSClusterDomain)
	if err != nil {
		return nil, domain.MarkPermanent(err)
	}
	var dnsUpstream []string
	if len(cfg.DNSUpstream) > 0 {
		dnsUpstream = make([]string, len(cfg.DNSUpstream))
		copy(dnsUpstream, cfg.DNSUpstream)
	}

	var allowedPrefixes []string
	if len(cfg.VolumeAllowedPrefixes) > 0 {
		allowedPrefixes = make([]string, len(cfg.VolumeAllowedPrefixes))
		copy(allowedPrefixes, cfg.VolumeAllowedPrefixes)
	}

	return &Driver{
		stateDir:              absStateDir,
		volumesDir:            filepath.Join(absStateDir, volumesDirName),
		overlayLayersDir:      filepath.Join(absStateDir, overlayLayersDirName),
		storageDriver:         storageDriver,
		volumeAllowedPrefixes: allowedPrefixes,
		ociStore:              ociStore,
		cgroup:                cgMgr,
		network:               netMgr,
		dnsServerIP:           dnsServerIP,
		dnsUpstream:           dnsUpstream,
		dnsClusterDomain:      dnsClusterDomain,
		pidsMax:               pidsMax,
		initExe:               initExe,
		logCap:                logCap,
		containers:            make(map[string]*linuxContainer),
	}, nil
}

// Name 返回驱动标识 "linux"。
func (d *Driver) Name() string {
	return "linux"
}

// IsImageReady 快速判断指定镜像是否已在本地就绪；本地目录/归档源始终视为就绪，无需网络拉取。
func (d *Driver) IsImageReady(image string) bool {
	if oci.IsLocalRootfs(image) {
		return true
	}
	if d.ociStore == nil {
		return false
	}
	return d.ociStore.IsCached(image)
}

// EnsureImage 拉取并校验指定 OCI 镜像至本地内容寻址缓存；本地目录/归档源直接跳过。
func (d *Driver) EnsureImage(ctx context.Context, image string) error {
	if oci.IsLocalRootfs(image) {
		return nil
	}
	if d.ociStore == nil {
		return domain.MarkPermanent(errors.New("oci image store is not initialized"))
	}
	_, err := d.ociStore.EnsureImage(ctx, image)
	return err
}

// CreateAndStart 完成 rootfs 准备、命名空间子进程派生、Cgroup/Network 配置与双管道握手：
// - syncPipe（fd 3）：阻塞子进程直至父进程完成 Cgroup.Apply 与 Network.Setup，再写 "1" 放行或关闭触发 EOF 退出；
// - configPipe（fd 4）：独立 goroutine 异步写入 JSON 配置，防止大容量 Env 阻塞超过 64KB 管道缓冲；
// - readyPipe（fd 5）：依赖 CLOEXEC 语义，syscall.Exec 成功时父进程收到 0 字节 EOF，失败时收到根因错误文本。
// 任意阶段失败或 ctx 取消都会按逆序 kill/reap/teardown/destroy/cleanup，确保零资源残留。
func (d *Driver) CreateAndStart(ctx context.Context, spec runtime.ContainerSpec) (runtime.RuntimeStatus, error) {
	if err := validateContainerID(spec.ID); err != nil {
		return runtime.RuntimeStatus{}, err
	}
	if isReservedStateDirName(spec.ID) {
		return runtime.RuntimeStatus{}, domain.MarkPermanent(fmt.Errorf("container ID %q collides with reserved state directory", spec.ID))
	}
	if strings.TrimSpace(spec.Image) == "" {
		return runtime.RuntimeStatus{}, fmt.Errorf("container %s requires Image (rootfs dir or tar archive)", spec.ID)
	}
	isLocal := oci.IsLocalRootfs(spec.Image)
	if isLocal && (len(spec.Command) == 0 || strings.TrimSpace(spec.Command[0]) == "") {
		return runtime.RuntimeStatus{}, domain.MarkPermanent(fmt.Errorf("container %s requires Command", spec.ID))
	}
	if spec.PidsMax < 0 {
		return runtime.RuntimeStatus{}, fmt.Errorf("container %s PidsMax must be non-negative, got %d", spec.ID, spec.PidsMax)
	}
	pidsMax := spec.PidsMax
	if pidsMax == 0 {
		pidsMax = d.pidsMax
	}
	// 在检查权限、拉取镜像、复制 rootfs 与 fork 子进程之前前置校验资源、显式安全规格与 Namespace，
	// 使非法用户/能力/配额/换行注入立即以确定性错误收敛，避免无谓的磁盘/网络开销。
	if _, _, err := validateApplyArgs(0, spec.Resources, pidsMax); err != nil {
		return runtime.RuntimeStatus{}, fmt.Errorf("container %s has invalid resources: %w", spec.ID, err)
	}
	secCfg, err := ResolveProcessSecurity(spec.Security, "")
	if err != nil {
		return runtime.RuntimeStatus{}, fmt.Errorf("container %s invalid security spec: %w", spec.ID, err)
	}
	resolvConfContent, err := d.buildResolvConfForSpec(spec)
	if err != nil {
		return runtime.RuntimeStatus{}, fmt.Errorf("container %s invalid resolv.conf config: %w", spec.ID, err)
	}
	if err := ctx.Err(); err != nil {
		return runtime.RuntimeStatus{}, err
	}
	if !d.hasContainerPrivileges() {
		return runtime.RuntimeStatus{}, fmt.Errorf("linux driver requires CAP_SYS_ADMIN and CAP_NET_ADMIN capabilities")
	}

	// OCI 镜像允许直接绕过 Agent 调用 CreateAndStart：先在占位锁外完成拉取与启动参数/安全上下文解析。
	launch := oci.LaunchSpec{
		Command: spec.Command,
		Args:    spec.Args,
		Env:     spec.Env,
		WorkDir: spec.WorkDir,
	}
	if spec.Security != nil {
		launch.User = spec.Security.User
	}
	var cachedImg *oci.CachedImage
	if !isLocal {
		if d.ociStore == nil {
			return runtime.RuntimeStatus{}, domain.MarkPermanent(errors.New("oci image store is not initialized"))
		}
		// 拉取前先 pin 镜像引用并持有至挂载/回滚与容器条目登记完成，消除拉取到挂载之间的 GC 竞态窗口。
		unpin, err := d.ociStore.PinRef(spec.Image)
		if err != nil {
			return runtime.RuntimeStatus{}, fmt.Errorf("pin oci image %s for %s: %w", spec.Image, spec.ID, err)
		}
		defer unpin()
		img, err := d.ociStore.EnsureImage(ctx, spec.Image)
		if err != nil {
			return runtime.RuntimeStatus{}, fmt.Errorf("ensure oci image %s for %s: %w", spec.Image, spec.ID, err)
		}
		launch, err = oci.ResolveLaunchSpec(launch, img.Config)
		if err != nil {
			return runtime.RuntimeStatus{}, fmt.Errorf("resolve oci launch spec for %s: %w", spec.ID, err)
		}
		// 合并镜像 Config.User 后重新解析进程安全上下文，确保镜像自带的非数值用户或非 root 能力规则生效。
		secCfg, err = ResolveProcessSecurity(spec.Security, launch.User)
		if err != nil {
			return runtime.RuntimeStatus{}, fmt.Errorf("container %s invalid resolved security spec: %w", spec.ID, err)
		}
		cachedImg = &img
	}

	containerDir := filepath.Join(d.stateDir, spec.ID)

	// 先占位防止并发 CreateAndStart 同名 ID 相互覆盖 rootfs、cgroup 与网络状态；
	// 旧终态条目若仍在执行 Remove 锁外清理，同样必须拒绝覆盖，避免新容器现场被旧 Remove 拆毁。
	d.mu.Lock()
	if prev, exists := d.containers[spec.ID]; exists {
		if !prev.exited || prev.removing {
			d.mu.Unlock()
			return runtime.RuntimeStatus{}, fmt.Errorf("%w: %s", runtime.ErrContainerExists, spec.ID)
		}
		prev.logs.Close()
	}
	entry := &linuxContainer{
		status: runtime.RuntimeStatus{
			ID:        spec.ID,
			Epoch:     spec.Epoch,
			State:     runtime.StateCreating,
			UpdatedAt: time.Now(),
		},
		containerDir: containerDir,
		image:        spec.Image,
		workDir:      launch.WorkDir,
		env:          cloneEnvMap(launch.Env),
		security:     cloneProcessSecurity(&secCfg),
		done:         make(chan struct{}),
		logs:         newLogBuffer(d.logCap),
	}
	d.containers[spec.ID] = entry
	d.mu.Unlock()

	cleanupPlaceholder := func() {
		d.mu.Lock()
		entry.exited = true
		entry.status.State = runtime.StateFailed
		if d.containers[spec.ID] == entry {
			delete(d.containers, spec.ID)
		}
		close(entry.done)
		d.mu.Unlock()
		entry.logs.Close()
	}

	var (
		rootfsDir   string
		overlayOpts *OverlayMountConfig
		mergedDir   string
	)
	if isLocal {
		rootfsDir, err = PrepareContainerRootfs(containerDir, spec.Image)
	} else {
		rootfsDir, overlayOpts, err = d.prepareOCIStorage(containerDir, *cachedImg)
		if overlayOpts != nil {
			mergedDir = overlayOpts.MergedDir
			if keys := extractOverlayLayerKeys(d.overlayLayersDir, overlayOpts.LowerDirs); len(keys) > 0 {
				d.mu.Lock()
				if d.containers[spec.ID] == entry {
					entry.overlayLayerKeys = keys
				}
				d.mu.Unlock()
			}
		}
	}
	if err != nil {
		_ = CleanupRootfs(containerDir)
		_ = os.RemoveAll(containerDir)
		cleanupPlaceholder()
		return runtime.RuntimeStatus{}, fmt.Errorf("prepare rootfs for %s: %w", spec.ID, err)
	}

	preparedMounts, err := d.prepareVolumes(spec.Volumes, secCfg)
	if err != nil {
		_ = CleanupRootfs(containerDir)
		_ = os.RemoveAll(containerDir)
		cleanupPlaceholder()
		return runtime.RuntimeStatus{}, fmt.Errorf("prepare volumes for %s: %w", spec.ID, err)
	}

	cfgBytes, err := json.Marshal(initConfig{
		Hostname:          resolveContainerHostname(spec),
		RootfsDir:         rootfsDir,
		DiskMB:            spec.Resources.DiskMB,
		Command:           launch.Command,
		Args:              launch.Args,
		Env:               launch.Env,
		WorkDir:           launch.WorkDir,
		Mounts:            preparedMounts,
		OverlayOpts:       overlayOpts,
		MergedDir:         mergedDir,
		ReadOnlyRootfs:    secCfg.ReadOnlyRootfs,
		ResolvConfContent: resolvConfContent,
		Security:          cloneProcessSecurity(&secCfg),
	})
	if err != nil {
		_ = CleanupRootfs(containerDir)
		_ = os.RemoveAll(containerDir)
		cleanupPlaceholder()
		return runtime.RuntimeStatus{}, fmt.Errorf("marshal init config for %s: %w", spec.ID, err)
	}

	pipes, err := openContainerPipes()
	if err != nil {
		_ = CleanupRootfs(containerDir)
		_ = os.RemoveAll(containerDir)
		cleanupPlaceholder()
		return runtime.RuntimeStatus{}, err
	}

	if err := ctx.Err(); err != nil {
		pipes.closeAll()
		_ = CleanupRootfs(containerDir)
		_ = os.RemoveAll(containerDir)
		cleanupPlaceholder()
		return runtime.RuntimeStatus{}, err
	}

	cmd := exec.Command(d.initExe, InitSentinel)
	// 显式置为空切片（而非 nil），防止 os/exec 默认透传宿主机完整 os.Environ() 进入自举子进程。
	cmd.Env = []string{}
	cmd.Stdout = pipes.stdoutW
	cmd.Stderr = pipes.stderrW
	// ExtraFiles 严格按顺序映射为子进程 fd 3 (syncR)、fd 4 (cfgR)、fd 5 (readyW)。
	cmd.ExtraFiles = []*os.File{pipes.syncR, pipes.cfgR, pipes.readyW}
	// 同时启用 UTS/PID/Mount/IPC/Net 命名空间隔离，并设置 Setpgid=true 让子进程成为进程组长，
	// 便于后续 Stop/回滚向 -pgid 发送信号一次性清理整棵进程树。
	if d.buildSysProcAttrFn != nil {
		cmd.SysProcAttr = d.buildSysProcAttrFn()
	} else {
		cmd.SysProcAttr = &syscall.SysProcAttr{
			Cloneflags: syscall.CLONE_NEWUTS |
				syscall.CLONE_NEWPID |
				syscall.CLONE_NEWNS |
				syscall.CLONE_NEWIPC |
				syscall.CLONE_NEWNET,
			Setpgid: true,
		}
	}

	if err := cmd.Start(); err != nil {
		pipes.closeAll()
		_ = CleanupRootfs(containerDir)
		_ = os.RemoveAll(containerDir)
		cleanupPlaceholder()
		return runtime.RuntimeStatus{}, fmt.Errorf("start container init for %s: %w", spec.ID, err)
	}
	// 父进程必须立即关闭所有子进程端 fd，否则子进程退出或 exec 后读端无法观察到 EOF。
	pipes.closeChildEnds()

	pid := cmd.Process.Pid
	var ioWG sync.WaitGroup
	ioWG.Add(2)
	go pumpStream(pipes.stdoutR, "stdout", entry.logs, &ioWG)
	go pumpStream(pipes.stderrR, "stderr", entry.logs, &ioWG)

	// 异步写入 JSON 配置并立即关闭 cfgW：若配置超过 64KB 管道容量，
	// 写入协程不会阻塞父进程后续的 Cgroup/Network 配置与 syncW 放行；
	// 子进程被杀或退出时 cfgR 关闭会使写入协程立即因 EPIPE 收敛退出。
	cfgDone := make(chan error, 1)
	go func() {
		_, writeErr := pipes.cfgW.Write(cfgBytes)
		closeErr := pipes.cfgW.Close()
		if writeErr != nil {
			cfgDone <- writeErr
			return
		}
		cfgDone <- closeErr
	}()

	syncClosed := false
	closeSyncW := func() error {
		if syncClosed {
			return nil
		}
		syncClosed = true
		return pipes.syncW.Close()
	}

	var readyCh chan error
	abortAndRollback := func(cgroupAttempted, netAttempted bool, cause error) (runtime.RuntimeStatus, error) {
		_ = signalProcessGroup(pid, syscall.SIGKILL)
		_ = closeSyncW()
		_ = pipes.readyR.Close()
		// 仅等待尚未接收结果的通道，避免在 select 循环已取走结果后再读导致永久阻塞。
		if readyCh != nil {
			<-readyCh
		}
		if cfgDone != nil {
			<-cfgDone
		}
		// 必须先回收子进程，否则内核可能因 cgroup 非空导致 Destroy 返回 EBUSY。
		_ = cmd.Wait()
		drainIO(pipes.stdoutR, pipes.stderrR, &ioWG)

		// 严格按启动逆序回滚网络 -> cgroup -> rootfs，保证宿主机零残留；
		// 统一走 d.teardownNetwork 封装，确保与 Remove/reapProcess 的钩子与行为完全一致。
		if netAttempted {
			if rbErr := d.teardownNetwork(spec.ID); rbErr != nil {
				log.Printf("[WARN] linux driver rollback: network teardown failed for %s: %v", spec.ID, rbErr)
			}
		}
		if cgroupAttempted {
			if rbErr := d.cgroup.Destroy(spec.ID); rbErr != nil {
				log.Printf("[WARN] linux driver rollback: cgroup destroy failed for %s: %v", spec.ID, rbErr)
			}
		}
		_ = CleanupRootfs(containerDir)
		_ = os.RemoveAll(containerDir)
		cleanupPlaceholder()
		return runtime.RuntimeStatus{}, cause
	}

	// FSGroupManager.Apply 失败时内部已精准回滚本次 createdDirs，传 false 避免误删预先存在的同名 cgroup 目录。
	if err := d.cgroup.Apply(spec.ID, pid, spec.Resources, pidsMax); err != nil {
		return abortAndRollback(false, false, fmt.Errorf("apply cgroup for %s: %w", spec.ID, err))
	}

	// NetworkManager.Setup 失败时内部 defer 已按逆序精准回滚；此处严禁传 true 触发二次 Teardown 误删同名接口。
	ip, assignedPorts, err := d.network.Setup(ctx, spec.ID, pid, spec.Ports)
	if err != nil {
		return abortAndRollback(true, false, fmt.Errorf("setup network for %s: %w", spec.ID, err))
	}

	if err := ctx.Err(); err != nil {
		return abortAndRollback(true, true, err)
	}

	// 防御性守卫：当单测通过 buildSysProcAttrFn 覆盖进程属性且缺少 UTS/Mount 命名空间隔离时，
	// 严禁向 syncPipe 写入 "1" 放行 RunContainerInit 在宿主机命名空间执行 sethostname/pivot_root。
	const requiredHostIsolationFlags = syscall.CLONE_NEWUTS | syscall.CLONE_NEWNS
	if d.buildSysProcAttrFn != nil && (cmd.SysProcAttr == nil || cmd.SysProcAttr.Cloneflags&requiredHostIsolationFlags != requiredHostIsolationFlags) {
		return abortAndRollback(true, true, fmt.Errorf("refusing to release container init %s without UTS/Mount namespace isolation", spec.ID))
	}

	// Cgroup 与 Network 均就绪后向 syncPipe 写入 "1" 放行子进程执行 sethostname/pivot_root/exec。
	if _, err := pipes.syncW.Write([]byte("1")); err != nil {
		return abortAndRollback(true, true, fmt.Errorf("signal container init %s: %w", spec.ID, err))
	}
	if err := closeSyncW(); err != nil {
		return abortAndRollback(true, true, fmt.Errorf("close sync pipe for %s: %w", spec.ID, err))
	}

	readyCh = make(chan error, 1)
	go func() {
		readyCh <- readReadyError(pipes.readyR)
	}()

	var cfgErr error
	for cfgDone != nil || readyCh != nil {
		select {
		case err := <-readyCh:
			readyCh = nil
			if err != nil {
				return abortAndRollback(true, true, err)
			}
		case err := <-cfgDone:
			cfgDone = nil
			cfgErr = err
		case <-ctx.Done():
			return abortAndRollback(true, true, ctx.Err())
		}
	}
	_ = pipes.readyR.Close()
	if cfgErr != nil {
		return abortAndRollback(true, true, fmt.Errorf("write init config for %s: %w", spec.ID, cfgErr))
	}

	d.mu.Lock()
	entry.pgid = pid
	entry.status.State = runtime.StateRunning
	entry.status.Pid = pid
	entry.status.AssignedPorts = clonePorts(assignedPorts)
	entry.status.IPAddress = ip
	entry.status.Message = "running"
	entry.status.UpdatedAt = time.Now()
	st := cloneStatus(entry.status)
	d.mu.Unlock()

	go d.reapProcess(spec.ID, entry, cmd, pid, pipes.stdoutR, pipes.stderrR, &ioWG)
	return st, nil
}

// reapProcess 在容器主进程退出后先清杀同进程组残留孙进程并回收僵尸态，
// 在标记 entry.exited = true 之前完成网络与 cgroup 清理（锁外执行以避免阻塞全局锁），
// 从而杜绝“旧容器回收器误删同名新容器网络/cgroup”的竞态问题。
func (d *Driver) reapProcess(id string, entry *linuxContainer, cmd *exec.Cmd, pgid int, stdoutR, stderrR *os.File, ioWG *sync.WaitGroup) {
	waitIDFn := d.waitMainProcessFn
	if waitIDFn == nil {
		waitIDFn = waitMainProcessWithoutReaping
	}
	waitIDErr := waitIDFn(pgid)
	var waitErr error
	if waitIDErr == nil || errors.Is(waitIDErr, syscall.ECHILD) {
		if waitIDErr == nil {
			// 主进程已确认退出但僵尸项仍保留（WNOWAIT），先清杀同进程组残留孙进程可避免 PGID 复用误杀。
			_, _ = d.signalIfAlive(entry, pgid, syscall.SIGKILL)
		}
		// waitid 已确认主进程退出或无对应子进程（ECHILD），cmd.Wait() 会立即返回不阻塞，
		// 因此在 sigMu 保护下原子完成回收与置 entry.reaped = true，阻断并发 Stop 向复用 PGID 误发信号。
		entry.sigMu.Lock()
		waitErr = cmd.Wait()
		entry.reaped = true
		entry.sigMu.Unlock()
	} else {
		// waitid 失败且非 ECHILD（如 EPERM/ENOSYS）时主进程存活状态未知，可能仍在运行；
		// 严禁持 sigMu 阻塞于 cmd.Wait()，否则并发 Stop/Remove 会卡死在 sigMu.Lock() 而无法发信号。
		// 待 cmd.Wait() 返回后再加 sigMu 置 entry.reaped = true（以极短竞态窗口换取不死锁）。
		log.Printf("[WARN] linux driver reap: waitid without reaping failed for %s (pgid=%d), waiting without sigMu: %v", id, pgid, waitIDErr)
		waitErr = cmd.Wait()
		entry.sigMu.Lock()
		entry.reaped = true
		entry.sigMu.Unlock()
	}
	exitCode := -1
	if cmd.ProcessState != nil {
		exitCode = cmd.ProcessState.ExitCode()
	}

	// 必须先回收子进程并释放网络/cgroup，再将 entry.exited 置为 true 并关闭 entry.done，
	// 保证 Stop 返回时进程、veth、端口代理与 cgroup 目录均已回收完毕。
	if err := d.teardownNetwork(id); err != nil {
		log.Printf("[WARN] linux driver reap: network teardown failed for %s: %v", id, err)
	}
	if err := d.cgroup.Destroy(id); err != nil {
		log.Printf("[WARN] linux driver reap: cgroup destroy failed for %s: %v", id, err)
	}

	// 必须在置 entry.exited=true 与关闭 entry.done 之前排空 stdout/stderr 管道，
	// 避免调用方在 Stop 返回后立即 Remove 关闭 entry.logs 时静默丢弃进程末尾输出。
	drainIO(stdoutR, stderrR, ioWG)

	d.mu.Lock()
	entry.exited = true
	entry.status.State = runtime.StateExited
	entry.status.Pid = 0
	entry.status.ExitCode = exitCode
	entry.status.UpdatedAt = time.Now()
	if waitErr != nil {
		entry.status.Message = waitErr.Error()
	} else {
		entry.status.Message = "exited"
	}
	close(entry.done)
	d.mu.Unlock()

	entry.logs.Close()
}

// Stop 向容器进程组（-pgid）先发送 SIGTERM，超时 gracePeriod 后升级 SIGKILL；
// 容器不存在或已退出时幂等返回 nil。
func (d *Driver) Stop(ctx context.Context, id string, gracePeriod time.Duration) error {
	return d.stopEntry(ctx, id, nil, gracePeriod)
}

// stopEntry 按可选的 target 指针停止指定容器实例：
// 当 target != nil（由 Remove 内部调用）且 d.containers[id] 已被同名新容器替换时直接返回 nil，
// 消除 Remove 释放锁调用 Stop 期间的并发替换间隙；发信号前统一经 signalIfAlive 检查 entry.reaped。
func (d *Driver) stopEntry(ctx context.Context, id string, target *linuxContainer, gracePeriod time.Duration) error {
	d.mu.Lock()
	entry, exists := d.containers[id]
	if !exists || entry.exited {
		d.mu.Unlock()
		return nil
	}
	if target != nil && entry != target {
		d.mu.Unlock()
		return nil
	}
	pgid := entry.pgid
	done := entry.done
	d.mu.Unlock()

	if pgid <= 0 {
		// 严禁对 pgid<=0 调用 syscall.Kill(-pgid)，否则可能误杀当前进程组。
		return fmt.Errorf("container %s is still starting", id)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	if sent, _ := d.signalIfAlive(entry, pgid, syscall.SIGTERM); !sent {
		// 主进程已被 cmd.Wait 回收，跳过后续 SIGKILL 与 gracePeriod，直接等待网络/cgroup/IO 清理收敛。
		return waitExit(ctx, done)
	}

	if gracePeriod <= 0 {
		_, _ = d.signalIfAlive(entry, pgid, syscall.SIGKILL)
		return waitExit(ctx, done)
	}

	timer := time.NewTimer(gracePeriod)
	defer timer.Stop()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		// 容器 PID 1 若未注册 SIGTERM 处理器（Linux 内核默认忽略），需升级 SIGKILL 确保彻底终止。
		_, _ = d.signalIfAlive(entry, pgid, syscall.SIGKILL)
		return waitExit(ctx, done)
	}
}

// signalIfAlive 在持 entry.sigMu 状态下确认主进程尚未被 cmd.Wait 回收后再向 -pgid 发送信号；
// 若已回收或 pgid<=0，则跳过底层系统调用并返回 sent=false，杜绝误杀内核复用的进程组。
func (d *Driver) signalIfAlive(entry *linuxContainer, pgid int, sig syscall.Signal) (sent bool, err error) {
	entry.sigMu.Lock()
	defer entry.sigMu.Unlock()
	if entry.reaped || pgid <= 0 {
		return false, nil
	}
	fn := d.signalPGIDFn
	if fn == nil {
		fn = signalProcessGroup
	}
	return true, fn(pgid, sig)
}

// Remove 若容器仍在运行则先停止，再以 removing/removeDone 协调锁外资源销毁：
// 1. 清理期间保留 d.containers[id] 记录并置 removing=true，阻断并发 CreateAndStart 复用同 ID 破坏清理现场；
// 2. 并发 Remove 在锁外等待 removeDone（或响应 ctx.Done() 返回 ctx.Err()）后重检状态，避免提前返回 nil 或重复拆毁；
// 3. 仅当全部清理无错且 d.containers[id] 仍指向当前 entry 时删除记录；任一步失败均保留记录并复位状态，供后续重试 Remove。
func (d *Driver) Remove(ctx context.Context, id string) error {
	var target *linuxContainer
	for {
		d.mu.Lock()
		entry, exists := d.containers[id]
		if !exists {
			d.mu.Unlock()
			return nil
		}
		if target != nil && entry != target {
			// 原目标容器已销毁或被同名新容器替换，直接返回 nil 防止误停或误删新容器。
			d.mu.Unlock()
			return nil
		}
		target = entry

		if entry.removing {
			done := entry.removeDone
			d.mu.Unlock()
			select {
			case <-done:
				continue
			case <-ctx.Done():
				return ctx.Err()
			}
		}

		if !entry.exited {
			d.mu.Unlock()
			if err := d.stopEntry(ctx, id, target, removeStopGrace); err != nil {
				return err
			}
			// stopEntry 释放锁期间条目可能已退出、被并发 Remove 接管或被替换，回到锁内重新校验。
			continue
		}

		done := make(chan struct{})
		entry.removing = true
		entry.removeDone = done
		containerDir := entry.containerDir
		d.mu.Unlock()

		removeErr := d.removeContainerResources(id, entry, containerDir)

		d.mu.Lock()
		if removeErr == nil && d.containers[id] == entry {
			delete(d.containers, id)
		}
		entry.removing = false
		entry.removeDone = nil
		close(done)
		d.mu.Unlock()
		return removeErr
	}
}

// removeContainerResources 在锁外执行容器日志关闭及网络、cgroup、rootfs、状态目录清理；
// 所有步骤保持幂等，便于部分失败保留条目后安全重试。
func (d *Driver) removeContainerResources(id string, entry *linuxContainer, containerDir string) error {
	entry.logs.Close()

	var errs []error
	if err := d.teardownNetwork(id); err != nil {
		errs = append(errs, fmt.Errorf("teardown network for %s: %w", id, err))
	}
	if err := d.cgroup.Destroy(id); err != nil {
		errs = append(errs, fmt.Errorf("destroy cgroup for %s: %w", id, err))
	}
	if err := CleanupRootfs(containerDir); err != nil {
		errs = append(errs, fmt.Errorf("cleanup rootfs for %s: %w", id, err))
	}
	if err := os.RemoveAll(containerDir); err != nil && !os.IsNotExist(err) {
		errs = append(errs, fmt.Errorf("remove container dir %s: %w", containerDir, err))
	}
	return errors.Join(errs...)
}

// prepareOCIStorage 根据存储驱动策略准备容器根文件系统：vfs 模式下直接合并至 <containerDir>/rootfs，
// overlay 模式下按需物化 whiteout 兼容层并返回 OverlayFS 挂载参数，禁止失败时静默降级。
func (d *Driver) prepareOCIStorage(containerDir string, img oci.CachedImage) (string, *OverlayMountConfig, error) {
	if len(img.LayerDirs) == 0 {
		return "", nil, domain.MarkPermanent(fmt.Errorf("oci image %q contains no layers", img.Ref))
	}
	if d.storageDriver == StorageDriverVFS {
		rootfsDir := filepath.Join(containerDir, "rootfs")
		if err := oci.MergeVFSLayers(img.LayerDirs, img.LayerWhiteouts, rootfsDir); err != nil {
			return "", nil, err
		}
		return rootfsDir, nil, nil
	}

	lowerDirs := make([]string, len(img.LayerDirs))
	for i, layerDir := range img.LayerDirs {
		var wo oci.LayerWhiteouts
		if i < len(img.LayerWhiteouts) {
			wo = img.LayerWhiteouts[i]
		}
		matDir, err := materializeOverlayLayer(d.overlayLayersDir, layerDir, wo, &d.overlayMu)
		if err != nil {
			return "", nil, err
		}
		lowerDirs[i] = matDir
	}

	overlayDir := filepath.Join(containerDir, "overlay")
	upperDir := filepath.Join(overlayDir, "upper")
	workDir := filepath.Join(overlayDir, "work")
	mergedDir := filepath.Join(overlayDir, "merged")
	for _, dir := range []string{upperDir, workDir, mergedDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return "", nil, fmt.Errorf("create overlay dir %s: %w", dir, err)
		}
	}
	if _, err := BuildOverlayMountData(lowerDirs, upperDir, workDir); err != nil {
		return "", nil, err
	}
	return mergedDir, &OverlayMountConfig{
		LowerDirs: lowerDirs,
		UpperDir:  upperDir,
		WorkDir:   workDir,
		MergedDir: mergedDir,
	}, nil
}

// prepareVolumes 逐条校验并准备命名卷或受控宿主机 bind 挂载，确保目标路径无穿越、无重复且不覆盖受保护系统路径。
func (d *Driver) prepareVolumes(volumes []domain.VolumeMount, secCfg ProcessSecurityConfig) ([]PreparedMount, error) {
	if len(volumes) == 0 {
		return nil, nil
	}
	mounts := make([]PreparedMount, 0, len(volumes))
	seenTargets := make(map[string]struct{}, len(volumes))
	for i, raw := range volumes {
		if strings.ContainsRune(raw.Target, 0) || hasDotDotSegmentRaw(raw.Target) {
			return nil, domain.MarkPermanent(fmt.Errorf("volumes[%d].target %q must not contain NUL or '..'", i, raw.Target))
		}
		nm := raw.Normalized()
		if nm.Target == "" || !strings.HasPrefix(nm.Target, "/") || isForbiddenMountTargetPath(nm.Target) {
			return nil, domain.MarkPermanent(fmt.Errorf("volumes[%d].target %q is invalid or forbidden", i, raw.Target))
		}
		if _, dup := seenTargets[nm.Target]; dup {
			return nil, domain.MarkPermanent(fmt.Errorf("duplicate volume target %q", nm.Target))
		}
		seenTargets[nm.Target] = struct{}{}

		switch nm.Type {
		case domain.VolumeTypeBind:
			if strings.TrimSpace(raw.Name) != "" {
				return nil, domain.MarkPermanent(fmt.Errorf("volumes[%d].name must be empty for bind mount", i))
			}
			resolvedSrc, err := ValidateBindSource(raw.Source, d.volumeAllowedPrefixes)
			if err != nil {
				return nil, fmt.Errorf("volumes[%d] invalid bind source: %w", i, err)
			}
			mounts = append(mounts, PreparedMount{
				Source:   resolvedSrc,
				Target:   nm.Target,
				ReadOnly: nm.ReadOnly,
			})
		case domain.VolumeTypeVolume:
			if strings.TrimSpace(raw.Source) != "" {
				return nil, domain.MarkPermanent(fmt.Errorf("volumes[%d].source must be empty for volume mount", i))
			}
			volPath, err := EnsureNamedVolume(d.volumesDir, nm.Name, secCfg.UID, secCfg.GID, !nm.ReadOnly, &d.volMu)
			if err != nil {
				return nil, fmt.Errorf("volumes[%d] ensure named volume %q: %w", i, nm.Name, err)
			}
			mounts = append(mounts, PreparedMount{
				Source:   volPath,
				Target:   nm.Target,
				ReadOnly: nm.ReadOnly,
			})
		default:
			return nil, domain.MarkPermanent(fmt.Errorf("volumes[%d].type %q must be volume or bind", i, raw.Type))
		}
	}
	return mounts, nil
}

// isReservedStateDirName 阻止容器 ID 与 StateDir 下的持久化卷/镜像缓存/Overlay 层目录同名，
// 防止回滚或 Remove 执行 os.RemoveAll(containerDir) 时误删共享持久化数据。
func isReservedStateDirName(id string) bool {
	switch id {
	case volumesDirName, overlayLayersDirName, "images":
		return true
	default:
		return false
	}
}

// resolveContainerHostname 解析写入 Linux UTS Namespace 的容器主机名：
// 显式指定非空白 Hostname（如 StatefulSet 副本名 sts-0）时裁剪空白后优先使用，
// 否则回退为 spec.ID 以确保未指定主机名的既有容器 100% 向后兼容。
func resolveContainerHostname(spec runtime.ContainerSpec) string {
	if host := strings.TrimSpace(spec.Hostname); host != "" {
		return host
	}
	return spec.ID
}

// buildResolvConfForSpec 解析当前驱动的 Cluster DNS 地址（显式 DNSServerIP 优先，否则回退网桥网关），
// 生成容器专属 /etc/resolv.conf 文本。
func (d *Driver) buildResolvConfForSpec(spec runtime.ContainerSpec) (string, error) {
	dnsIP := d.dnsServerIP
	if dnsIP == "" && d.network != nil {
		dnsIP = d.network.GatewayIP()
	}
	return buildContainerResolvConf(spec.Namespace, dnsIP, d.dnsUpstream, d.dnsClusterDomain)
}

// buildContainerResolvConf 构造容器 /etc/resolv.conf 内容。
// 对非空 Namespace 与自定义 clusterDomain 直接执行 DNS-1123 标签校验（不做 TrimSpace 以防首尾换行绕过），
// 仅接收合法 IP（过滤换行/非法字符串以防配置注入），并对可选上游地址剥离端口及去重，
// search 域按 <ns>.svc.<clusterDomain> svc.<clusterDomain> <clusterDomain> 顺序排列以支持短名服务发现。
func buildContainerResolvConf(namespace, dnsIP string, upstreams []string, clusterDomain string) (string, error) {
	ns := domain.DefaultNamespace
	if namespace != "" {
		if err := domain.ValidateNamespaceName(namespace); err != nil {
			return "", domain.MarkPermanent(fmt.Errorf("invalid container namespace: %w", err))
		}
		ns = namespace
	}
	cd, err := validateAndNormalizeClusterDomain(clusterDomain)
	if err != nil {
		return "", domain.MarkPermanent(err)
	}
	primary := strings.TrimSpace(dnsIP)
	if primary == "" || net.ParseIP(primary) == nil {
		return "", nil
	}
	seen := map[string]struct{}{primary: {}}
	var b strings.Builder
	b.WriteString("nameserver ")
	b.WriteString(primary)
	b.WriteByte('\n')
	for _, raw := range upstreams {
		candidate := strings.TrimSpace(raw)
		if candidate == "" {
			continue
		}
		if host, _, err := net.SplitHostPort(candidate); err == nil {
			candidate = host
		}
		if net.ParseIP(candidate) == nil {
			continue
		}
		if _, dup := seen[candidate]; dup {
			continue
		}
		seen[candidate] = struct{}{}
		b.WriteString("nameserver ")
		b.WriteString(candidate)
		b.WriteByte('\n')
	}
	b.WriteString("search ")
	b.WriteString(ns)
	b.WriteString(".svc.")
	b.WriteString(cd)
	b.WriteString(" svc.")
	b.WriteString(cd)
	b.WriteByte(' ')
	b.WriteString(cd)
	b.WriteString("\noptions ndots:5\n")
	return b.String(), nil
}

// validateAndNormalizeClusterDomain 校验集群根域名各标签均为合法小写 DNS-1123 标签（允许单个可选尾点），
// 空串默认回退至 domain.ClusterDomain；拒绝空标签、空白、控制字符、下划线与大写字母。
func validateAndNormalizeClusterDomain(raw string) (string, error) {
	if raw == "" {
		return domain.ClusterDomain, nil
	}
	trimmed := strings.TrimSuffix(raw, ".")
	if trimmed == "" {
		return "", fmt.Errorf("invalid DNSClusterDomain %q: must not be empty", raw)
	}
	for _, label := range strings.Split(trimmed, ".") {
		if err := domain.ValidateNamespaceName(label); err != nil {
			return "", fmt.Errorf("invalid DNSClusterDomain %q: %w", raw, err)
		}
	}
	return trimmed, nil
}

func (d *Driver) hasContainerPrivileges() bool {
	if d.hasPrivilegesFn != nil {
		return d.hasPrivilegesFn()
	}
	return HasContainerPrivileges()
}

func (d *Driver) teardownNetwork(id string) error {
	if d.teardownNetworkFn != nil {
		return d.teardownNetworkFn(id)
	}
	return d.network.Teardown(id)
}

// Inspect 返回指定容器状态快照的深拷贝；不存在时返回 ErrContainerNotFound。
func (d *Driver) Inspect(_ context.Context, id string) (runtime.RuntimeStatus, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	entry, exists := d.containers[id]
	if !exists {
		return runtime.RuntimeStatus{}, fmt.Errorf("%w: %s", runtime.ErrContainerNotFound, id)
	}
	return cloneStatus(entry.status), nil
}

// List 返回所有受管容器状态快照（按 ID 字典序排列）。
func (d *Driver) List(_ context.Context) ([]runtime.RuntimeStatus, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	out := make([]runtime.RuntimeStatus, 0, len(d.containers))
	for _, entry := range d.containers {
		out = append(out, cloneStatus(entry.status))
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out, nil
}

// StreamLogs 回放历史环形日志；follow=true 时持续追尾直至输出关闭或 ctx 取消。
func (d *Driver) StreamLogs(ctx context.Context, id string, follow bool) (<-chan runtime.LogLine, error) {
	d.mu.Lock()
	entry, exists := d.containers[id]
	d.mu.Unlock()
	if !exists {
		return nil, fmt.Errorf("%w: %s", runtime.ErrContainerNotFound, id)
	}
	return entry.logs.Stream(ctx, follow), nil
}

// Stats 通过 CgroupManager.ReadStats 采集指定容器的 CPU/内存/PID 指标并基于相邻样本计算 CPUPercent。
// 锁外执行文件读取以避免阻塞生命周期操作；容器已退出或 cgroup 在采样途中消失时返回零 CPUPercent 快照。
func (d *Driver) Stats(ctx context.Context, id string) (domain.ContainerStats, error) {
	if err := ctx.Err(); err != nil {
		return domain.ContainerStats{}, err
	}

	d.mu.Lock()
	entry, exists := d.containers[id]
	if !exists {
		d.mu.Unlock()
		return domain.ContainerStats{}, fmt.Errorf("%w: %s", runtime.ErrContainerNotFound, id)
	}
	epoch := entry.status.Epoch
	running := !entry.exited && entry.status.State == runtime.StateRunning
	cg := d.cgroup
	d.mu.Unlock()

	now := time.Now()
	zeroStats := domain.ContainerStats{
		ContainerID: id,
		Epoch:       epoch,
		CollectedAt: now,
	}
	if !running {
		return zeroStats, nil
	}

	cgStats, err := cg.ReadStats(id)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return zeroStats, nil
		}
		return domain.ContainerStats{}, fmt.Errorf("read cgroup stats for %s: %w", id, err)
	}

	var cpuPercent float64
	d.mu.Lock()
	if d.containers[id] != entry || entry.exited {
		d.mu.Unlock()
		return zeroStats, nil
	}
	// 首样本、时间未推进或计数器回退时将 CPUPercent 置 0，避免除零或异常负值尖峰。
	if entry.hasCPUSample {
		dt := now.Sub(entry.prevSampleAt)
		if dt > 0 && cgStats.CPUUsageNanos >= entry.prevCPUNanos {
			cpuPercent = float64(cgStats.CPUUsageNanos-entry.prevCPUNanos) / float64(dt.Nanoseconds()) * 100.0
		}
	}
	// 仅在首次采样或采样时间不早于现有基线时推进基线，防止并发 Stats 中晚入锁的旧样本导致基线回退。
	if !entry.hasCPUSample || !now.Before(entry.prevSampleAt) {
		entry.prevCPUNanos = cgStats.CPUUsageNanos
		entry.prevSampleAt = now
		entry.hasCPUSample = true
	}
	d.mu.Unlock()

	return domain.ContainerStats{
		ContainerID:      id,
		Epoch:            epoch,
		CPUUsageNanos:    cgStats.CPUUsageNanos,
		CPUPercent:       cpuPercent,
		MemoryBytes:      cgStats.MemoryBytes,
		MemoryLimitBytes: cgStats.MemoryLimitBytes,
		PidsCurrent:      cgStats.PidsCurrent,
		PidsLimit:        cgStats.PidsLimit,
		CollectedAt:      now,
	}, nil
}

// Exec 进入运行中容器的命名空间执行命令，支持非 TTY 管道与 Linux PTY 模式。
// CGO（nsexec）与 !cgo（nsenter 包装器）两条构建路径均通过 syncPipe 握手，
// 确保 cgroup.AttachPID 先于 setns/nsenter 执行与 fork 生效，防止子进程逃逸容器 cgroup。
func (d *Driver) Exec(ctx context.Context, id string, opts runtime.ExecOptions) (int, error) {
	d.mu.Lock()
	entry, exists := d.containers[id]
	if !exists {
		d.mu.Unlock()
		return -1, fmt.Errorf("%w: %s", runtime.ErrContainerNotFound, id)
	}
	if entry.exited || entry.status.State != runtime.StateRunning {
		d.mu.Unlock()
		return -1, fmt.Errorf("%w: %s", runtime.ErrContainerNotRunning, id)
	}
	pid := entry.status.Pid
	baseEnv := cloneEnvMap(entry.env)
	workDir := entry.workDir
	sec := cloneProcessSecurity(entry.security)
	cg := d.cgroup
	d.mu.Unlock()

	if len(opts.Command) == 0 || strings.TrimSpace(opts.Command[0]) == "" {
		return -1, fmt.Errorf("exec command must not be empty")
	}
	if err := ctx.Err(); err != nil {
		return -1, err
	}
	if pid <= 0 {
		return -1, fmt.Errorf("%w: %s (invalid pid %d)", runtime.ErrContainerNotRunning, id, pid)
	}
	if !d.hasContainerPrivileges() {
		return -1, fmt.Errorf("linux driver exec requires CAP_SYS_ADMIN and CAP_NET_ADMIN capabilities")
	}

	if opts.WorkDir != "" {
		workDir = opts.WorkDir
	}
	mergedEnv := mergeEnvMap(baseEnv, opts.Env)

	var plan *execPlan
	var err error
	if d.execCmdFn != nil {
		plan, err = d.execCmdFn(pid, workDir, opts.Command, mergedEnv)
	} else {
		plan, err = buildExecPlanWithSecurity(d.initExe, pid, workDir, opts.Command, mergedEnv, sec)
	}
	if err != nil {
		return -1, err
	}
	cmd := plan.cmd

	var (
		stdinR       *os.File
		stdinW       *os.File
		master       *os.File
		slave        *os.File
		masterMu     sync.Mutex
		masterClosed bool
	)
	closeMaster := func() {
		if master == nil {
			return
		}
		masterMu.Lock()
		if !masterClosed {
			masterClosed = true
			_ = master.Close()
		}
		masterMu.Unlock()
	}

	if opts.TTY {
		master, slave, err = runtime.OpenPTY(opts.Rows, opts.Cols)
		if err != nil {
			plan.pipes.closeAll()
			return -1, err
		}
		cmd.Stdin = slave
		cmd.Stdout = slave
		cmd.Stderr = slave
		// Setsid + Setctty + Ctty:0 让辅助进程及后续 fork 出的孙进程共享该控制终端以支持 Ctrl-C/SIGWINCH。
		cmd.SysProcAttr = &syscall.SysProcAttr{
			Setsid:  true,
			Setctty: true,
			Ctty:    0,
		}
	} else {
		if opts.Stdin != nil {
			stdinR, stdinW, err = os.Pipe()
			if err != nil {
				plan.pipes.closeAll()
				return -1, fmt.Errorf("create exec stdin pipe: %w", err)
			}
			cmd.Stdin = stdinR
		}
		cmd.Stdout = opts.Stdout
		cmd.Stderr = opts.Stderr
		// WaitDelay 兜底脱离进程组的孙进程占用 stdout/stderr 写端导致 Wait 永久阻塞。
		cmd.WaitDelay = 200 * time.Millisecond
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	}

	if err := cmd.Start(); err != nil {
		closeIfNotNil(stdinR)
		closeIfNotNil(stdinW)
		closeIfNotNil(slave)
		closeMaster()
		plan.pipes.closeAll()
		return -1, fmt.Errorf("start exec helper for %s: %w", id, err)
	}
	plan.pipes.closeChildEnds()
	closeIfNotNil(stdinR)
	closeIfNotNil(slave)

	execPgid := cmd.Process.Pid
	var (
		sigMu  sync.Mutex
		reaped bool
	)
	signalFn := d.signalPGIDFn
	if signalFn == nil {
		signalFn = signalProcessGroup
	}
	waitIDFn := d.waitMainProcessFn
	if waitIDFn == nil {
		waitIDFn = waitMainProcessWithoutReaping
	}
	// 与 reapProcess/signalIfAlive 保持一致：持 sigMu 确认主进程尚未被 cmd.Wait 回收后再发信号，
	// 防止 cmd.Wait() 释放 execPgid 后、close(stopCtx) 前因 ctx 取消误杀内核复用的 PGID。
	signalExecIfAlive := func(sig syscall.Signal) {
		sigMu.Lock()
		defer sigMu.Unlock()
		if reaped || execPgid <= 0 {
			return
		}
		_ = signalFn(execPgid, sig)
	}
	waitExecAndMarkReaped := func() error {
		waitIDErr := waitIDFn(execPgid)
		if waitIDErr == nil || errors.Is(waitIDErr, syscall.ECHILD) {
			if waitIDErr == nil {
				// 趁主进程仍为僵尸态（WNOWAIT）清理同进程组残余孙进程，防止 pgid 复用误杀。
				signalExecIfAlive(syscall.SIGKILL)
			}
			// waitid 已确认主进程退出或无对应子进程（ECHILD），cmd.Wait() 会立即返回不阻塞，
			// 因此在 sigMu 保护下原子完成回收与置 reaped=true，阻断 cancelDone 向复用 PGID 误发 SIGKILL。
			sigMu.Lock()
			waitErr := cmd.Wait()
			reaped = true
			sigMu.Unlock()
			return waitErr
		}
		// waitid 失败且非 ECHILD（如 EPERM/ENOSYS）时主进程存活状态未知；
		// 严禁持 sigMu 阻塞于 cmd.Wait()，否则 cancelDone 会卡在 sigMu.Lock() 而无法发出 SIGKILL。
		log.Printf("[WARN] linux driver exec: waitid without reaping failed for %s (pgid=%d), waiting without sigMu: %v", id, execPgid, waitIDErr)
		waitErr := cmd.Wait()
		sigMu.Lock()
		reaped = true
		sigMu.Unlock()
		return waitErr
	}

	stopCtx := make(chan struct{})
	cancelDone := make(chan struct{})
	go func() {
		defer close(cancelDone)
		select {
		case <-ctx.Done():
			signalExecIfAlive(syscall.SIGKILL)
			closeMaster()
		case <-stopCtx:
		}
	}()

	var resizeWG sync.WaitGroup
	if opts.TTY && opts.ResizeCh != nil {
		resizeWG.Add(1)
		go func() {
			defer resizeWG.Done()
			for {
				select {
				case sz, ok := <-opts.ResizeCh:
					if !ok {
						return
					}
					// 用 masterMu 串行化 SetPTYWinsize 与 closeMaster，防止关闭并发导致 ioctl 误操作被复用的 fd；
					// 通过 SyscallConn().Control 获取 fd，避免调用 master.Fd() 将非阻塞 /dev/ptmx 退回阻塞模式。
					masterMu.Lock()
					if !masterClosed && (sz.Rows > 0 || sz.Cols > 0) {
						if raw, ctrlErr := master.SyscallConn(); ctrlErr == nil {
							_ = raw.Control(func(fd uintptr) {
								_ = runtime.SetPTYWinsize(fd, sz.Rows, sz.Cols)
							})
						}
					}
					masterMu.Unlock()
				case <-stopCtx:
					return
				}
			}
		}()
	}

	var outDone chan struct{}
	if opts.TTY {
		outDone = make(chan struct{})
		go func() {
			defer close(outDone)
			copyPTYOutput(opts.Stdout, master)
		}()
		if opts.Stdin != nil {
			// 按 ExecOptions.Stdin 契约，调用方须在 Exec 结束或 ctx 取消时关闭/打断阻塞 Reader，防止拷贝协程滞留。
			go func() {
				_, _ = io.Copy(master, opts.Stdin)
			}()
		}
	} else if stdinW != nil {
		go func() {
			defer stdinW.Close()
			_, _ = io.Copy(stdinW, opts.Stdin)
		}()
	}

	var cfgDone chan error
	if plan.pipes != nil {
		cfgDone = make(chan error, 1)
		go func() {
			_, writeErr := plan.pipes.cfgW.Write(plan.cfgBytes)
			closeErr := plan.pipes.cfgW.Close()
			if writeErr != nil {
				cfgDone <- writeErr
				return
			}
			cfgDone <- closeErr
		}()
	}

	syncClosed := false
	closeSyncW := func() error {
		if plan.pipes == nil || syncClosed {
			return nil
		}
		syncClosed = true
		return plan.pipes.syncW.Close()
	}

	var readyCh chan error
	abortHelper := func() {
		signalExecIfAlive(syscall.SIGKILL)
		_ = closeSyncW()
		if plan.pipes != nil {
			closeIfNotNil(plan.pipes.readyR)
		}
		if readyCh != nil {
			<-readyCh
		}
		if cfgDone != nil {
			<-cfgDone
		}
		_ = waitExecAndMarkReaped()
		if outDone != nil {
			timer := time.NewTimer(ioDrainTimeout)
			select {
			case <-outDone:
				timer.Stop()
			case <-timer.C:
				closeMaster()
				<-outDone
			}
		}
		closeMaster()
		close(stopCtx)
		<-cancelDone
		resizeWG.Wait()
	}

	if err := cg.AttachPID(id, execPgid); err != nil {
		// AttachPID 失败必须中止辅助进程且绝不放行 syncPipe，避免 Exec 进程逃逸容器资源限额。
		abortHelper()
		return -1, fmt.Errorf("attach exec pid %d to cgroup %s: %w", execPgid, id, err)
	}

	if plan.needsSync && plan.pipes != nil {
		if err := ctx.Err(); err != nil {
			abortHelper()
			return -1, err
		}
		if _, err := plan.pipes.syncW.Write([]byte("1")); err != nil {
			abortHelper()
			return -1, fmt.Errorf("signal exec helper for %s: %w", id, err)
		}
		if err := closeSyncW(); err != nil {
			abortHelper()
			return -1, fmt.Errorf("close exec sync pipe for %s: %w", id, err)
		}

		readyCh = make(chan error, 1)
		go func() {
			readyCh <- readReadyError(plan.pipes.readyR)
		}()

		var cfgErr error
		for cfgDone != nil || readyCh != nil {
			select {
			case readyErr := <-readyCh:
				readyCh = nil
				if readyErr != nil {
					abortHelper()
					return -1, readyErr
				}
			case err := <-cfgDone:
				cfgDone = nil
				cfgErr = err
			case <-ctx.Done():
				abortHelper()
				return -1, ctx.Err()
			}
		}
		closeIfNotNil(plan.pipes.readyR)
		if cfgErr != nil {
			abortHelper()
			return -1, fmt.Errorf("write exec config for %s: %w", id, cfgErr)
		}
	} else if plan.pipes != nil {
		_ = closeSyncW()
		if cfgDone != nil {
			<-cfgDone
		}
		closeIfNotNil(plan.pipes.readyR)
	}

	waitErr := waitExecAndMarkReaped()

	if outDone != nil {
		drainTimer := time.NewTimer(ioDrainTimeout)
		select {
		case <-outDone:
			drainTimer.Stop()
		case <-drainTimer.C:
			closeMaster()
			<-outDone
		}
	}

	closeMaster()
	close(stopCtx)
	<-cancelDone
	resizeWG.Wait()

	return execResult(ctx, cmd, waitErr)
}

func execResult(ctx context.Context, cmd *exec.Cmd, waitErr error) (int, error) {
	if err := ctx.Err(); err != nil {
		return -1, err
	}
	if waitErr == nil {
		if cmd.ProcessState != nil {
			return cmd.ProcessState.ExitCode(), nil
		}
		return 0, nil
	}
	var exitErr *exec.ExitError
	if errors.As(waitErr, &exitErr) {
		return exitErr.ExitCode(), nil
	}
	return -1, waitErr
}

// copyPTYOutput 持续排空 PTY master；Linux 在最后一个 slave 关闭时会返回 EIO 而非 io.EOF，需视为正常结束。
func copyPTYOutput(dst io.Writer, master *os.File) {
	buf := make([]byte, 32*1024)
	for {
		n, err := master.Read(buf)
		if n > 0 && dst != nil {
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, syscall.EIO) {
				return
			}
			return
		}
	}
}

func cloneEnvMap(src map[string]string) map[string]string {
	if len(src) == 0 {
		return nil
	}
	cp := make(map[string]string, len(src))
	for k, v := range src {
		cp[k] = v
	}
	return cp
}

func mergeEnvMap(base, overlay map[string]string) map[string]string {
	if len(base) == 0 && len(overlay) == 0 {
		return nil
	}
	merged := make(map[string]string, len(base)+len(overlay))
	for k, v := range base {
		merged[k] = v
	}
	for k, v := range overlay {
		merged[k] = v
	}
	return merged
}

type containerPipes struct {
	stdoutR *os.File
	stdoutW *os.File
	stderrR *os.File
	stderrW *os.File
	syncR   *os.File
	syncW   *os.File
	cfgR    *os.File
	cfgW    *os.File
	readyR  *os.File
	readyW  *os.File
}

func openContainerPipes() (*containerPipes, error) {
	p := &containerPipes{}
	var err error
	if p.stdoutR, p.stdoutW, err = os.Pipe(); err != nil {
		return nil, fmt.Errorf("create stdout pipe: %w", err)
	}
	if p.stderrR, p.stderrW, err = os.Pipe(); err != nil {
		p.closeAll()
		return nil, fmt.Errorf("create stderr pipe: %w", err)
	}
	if p.syncR, p.syncW, err = os.Pipe(); err != nil {
		p.closeAll()
		return nil, fmt.Errorf("create sync pipe: %w", err)
	}
	if p.cfgR, p.cfgW, err = os.Pipe(); err != nil {
		p.closeAll()
		return nil, fmt.Errorf("create config pipe: %w", err)
	}
	if p.readyR, p.readyW, err = os.Pipe(); err != nil {
		p.closeAll()
		return nil, fmt.Errorf("create ready pipe: %w", err)
	}
	return p, nil
}

func (p *containerPipes) closeChildEnds() {
	closeIfNotNil(p.stdoutW)
	closeIfNotNil(p.stderrW)
	closeIfNotNil(p.syncR)
	closeIfNotNil(p.cfgR)
	closeIfNotNil(p.readyW)
}

func (p *containerPipes) closeAll() {
	closeIfNotNil(p.stdoutR)
	closeIfNotNil(p.stdoutW)
	closeIfNotNil(p.stderrR)
	closeIfNotNil(p.stderrW)
	closeIfNotNil(p.syncR)
	closeIfNotNil(p.syncW)
	closeIfNotNil(p.cfgR)
	closeIfNotNil(p.cfgW)
	closeIfNotNil(p.readyR)
	closeIfNotNil(p.readyW)
}

func closeIfNotNil(f *os.File) {
	if f != nil {
		_ = f.Close()
	}
}

func drainIO(stdoutR, stderrR *os.File, ioWG *sync.WaitGroup) {
	ioDone := make(chan struct{})
	go func() {
		ioWG.Wait()
		close(ioDone)
	}()

	timer := time.NewTimer(ioDrainTimeout)
	select {
	case <-ioDone:
		timer.Stop()
	case <-timer.C:
		// 若极少数脱离进程组（setsid）的孙进程继续持有写端，主动关闭读端唤醒阻塞中的 scanner。
		_ = stdoutR.Close()
		_ = stderrR.Close()
		<-ioDone
	}
}

// waitMainProcessWithoutReaping 调用 Linux waitid(P_PID, pid, WEXITED|WNOWAIT) 等待主进程退出但暂留僵尸项，
// 防止向 -pgid 发送 SIGKILL 清理孙进程之前该 pgid 被系统回收复用。
func waitMainProcessWithoutReaping(pid int) error {
	if pid <= 0 {
		return nil
	}
	const (
		pPID    = 1
		wExited = 0x4
		wNoWait = 0x01000000
	)
	var siginfo [16]uint64
	for {
		_, _, errno := syscall.Syscall6(
			syscall.SYS_WAITID,
			pPID,
			uintptr(pid),
			uintptr(unsafe.Pointer(&siginfo[0])),
			wExited|wNoWait,
			0,
			0,
		)
		if errno == syscall.EINTR {
			continue
		}
		if errno != 0 {
			return errno
		}
		return nil
	}
}

func signalProcessGroup(pgid int, sig syscall.Signal) error {
	err := syscall.Kill(-pgid, sig)
	if errors.Is(err, syscall.ESRCH) {
		return nil
	}
	return err
}

func waitExit(ctx context.Context, done <-chan struct{}) error {
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func pumpStream(r io.ReadCloser, stream string, buf *logBuffer, wg *sync.WaitGroup) {
	defer wg.Done()
	defer r.Close()

	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), maxLogLineBytes)
	for scanner.Scan() {
		buf.Append(runtime.LogLine{
			Timestamp: time.Now(),
			Stream:    stream,
			Line:      scanner.Text(),
		})
	}
}

func cloneStatus(st runtime.RuntimeStatus) runtime.RuntimeStatus {
	st.AssignedPorts = clonePorts(st.AssignedPorts)
	return st
}

func clonePorts(ports []domain.PortMapping) []domain.PortMapping {
	if len(ports) == 0 {
		return nil
	}
	cp := make([]domain.PortMapping, len(ports))
	copy(cp, ports)
	return cp
}

// logBuffer 是基于固定容量环形数组与广播 notify channel 的线程安全日志缓冲。
type logBuffer struct {
	mu      sync.Mutex
	lines   []runtime.LogLine
	cap     int
	start   int
	count   int
	baseSeq uint64
	nextSeq uint64
	closed  bool
	notify  chan struct{}
}

func newLogBuffer(capacity int) *logBuffer {
	if capacity <= 0 {
		capacity = defaultLogCapacity
	}
	return &logBuffer{
		lines:  make([]runtime.LogLine, capacity),
		cap:    capacity,
		notify: make(chan struct{}),
	}
}

func (b *logBuffer) Append(line runtime.LogLine) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	if b.count < b.cap {
		b.lines[(b.start+b.count)%b.cap] = line
		b.count++
	} else {
		b.lines[b.start] = line
		b.start = (b.start + 1) % b.cap
		b.baseSeq++
	}
	b.nextSeq++
	close(b.notify)
	b.notify = make(chan struct{})
}

func (b *logBuffer) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return
	}
	b.closed = true
	close(b.notify)
}

func (b *logBuffer) snapshotFrom(sinceSeq uint64) ([]runtime.LogLine, uint64, bool, <-chan struct{}) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if sinceSeq < b.baseSeq {
		sinceSeq = b.baseSeq
	}
	n := int(b.nextSeq - sinceSeq)
	var batch []runtime.LogLine
	if n > 0 {
		batch = make([]runtime.LogLine, n)
		offset := int(sinceSeq - b.baseSeq)
		for i := 0; i < n; i++ {
			batch[i] = b.lines[(b.start+offset+i)%b.cap]
		}
	}
	return batch, b.nextSeq, b.closed, b.notify
}

func (b *logBuffer) Stream(ctx context.Context, follow bool) <-chan runtime.LogLine {
	if !follow {
		batch, _, _, _ := b.snapshotFrom(0)
		out := make(chan runtime.LogLine, len(batch))
		for _, line := range batch {
			out <- line
		}
		close(out)
		return out
	}

	out := make(chan runtime.LogLine, 64)
	go func() {
		defer close(out)
		var seq uint64
		for {
			batch, nextSeq, closed, notify := b.snapshotFrom(seq)
			seq = nextSeq
			for _, line := range batch {
				select {
				case out <- line:
				case <-ctx.Done():
					return
				}
			}
			if closed {
				return
			}
			select {
			case <-notify:
			case <-ctx.Done():
				return
			}
		}
	}()
	return out
}
