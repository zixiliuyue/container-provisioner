//go:build linux

package linux

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	// InitSentinel 是 rail-agent re-exec 自举时约定的首参数哨兵值，
	// main() 与测试 TestMain 必须在 flag 解析前检测并转入 RunContainerInit。
	InitSentinel = "__container-init__"
	// ExecSentinel 是 rail-agent CGO nsexec 进入目标容器命名空间后约定的首参数哨兵值，
	// main() 与测试 TestMain 必须在 flag 解析前检测并转入 RunContainerExec。
	ExecSentinel = "__container-exec__"

	// exec.Cmd.ExtraFiles 按索引依次映射到子进程 fd 3、4、5。
	initSyncFD   = 3
	initConfigFD = 4
	initReadyFD  = 5

	// exec 辅助子进程复用相同的 ExtraFiles 布局：fd 3 为 C 构造函数等待的同步放行端，
	// fd 4 为 JSON execConfig 读端，fd 5 为 CLOEXEC 就绪/错误回传端。
	execSyncFD   = 3
	execConfigFD = 4
	execReadyFD  = 5

	// Linux capability 位偏移（定义于 linux/capability.h）。
	capNetAdminBit   = 12
	capSysAdminBit   = 21
	capSysAdminMask  = uint64(1) << capSysAdminBit
	requiredCapsMask = (uint64(1) << capNetAdminBit) | capSysAdminMask

	// RequirePrivilegedEnv 控制特权测试在缺少内核能力时的行为：
	// 设为 1/true/yes 时强制 Fatalf（防止特权 CI 静默 SKIP 形成假绿灯），
	// 未设置或设为 0/false/no 时回退为 Skip。
	RequirePrivilegedEnv = "RAIL_REQUIRE_PRIVILEGED"
	// TestWorkloadBinEnv 允许离线特权主机直接指定预编译静态 testworkload 路径，
	// 避免运行 ./bin/linux_e2e.test 或 ./bin/linux_runtime.test 时依赖本地 go 工具链。
	TestWorkloadBinEnv = "RAIL_TESTWORKLOAD_BIN"

	maxInitErrorBytes    = 4096
	defaultContainerPath = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
)

// initConfig 通过独立匿名管道（fd 4）以 JSON 形式从父进程传递至容器自举子进程，
// 避免大容量 Env 或路径参数污染宿主机/子进程 os.Environ() 或触发 ARG_MAX 限制。
type initConfig struct {
	Hostname          string                 `json:"hostname"`
	RootfsDir         string                 `json:"rootfs_dir"`
	DiskMB            int64                  `json:"disk_mb"`
	Command           []string               `json:"command"`
	Args              []string               `json:"args"`
	Env               map[string]string      `json:"env"`
	WorkDir           string                 `json:"work_dir"`
	Mounts            []PreparedMount        `json:"mounts,omitempty"`
	OverlayOpts       *OverlayMountConfig    `json:"overlay_opts,omitempty"`
	MergedDir         string                 `json:"merged_dir,omitempty"`
	ReadOnlyRootfs    bool                   `json:"read_only_rootfs,omitempty"`
	ResolvConfContent string                 `json:"resolv_conf_content,omitempty"`
	Security          *ProcessSecurityConfig `json:"security,omitempty"`
}

// execConfig 通过独立匿名管道（fd 4）传递进入命名空间后的 Exec 参数，避免环境变量长度或 ARG_MAX 限制。
// 置于 init_linux.go 中供 CGO 与 !cgo 构建共享定义，确保 CGO_ENABLED=0 静态编译一致。
type execConfig struct {
	Command  []string               `json:"command"`
	Env      map[string]string      `json:"env"`
	WorkDir  string                 `json:"work_dir"`
	Security *ProcessSecurityConfig `json:"security,omitempty"`
}

func cloneProcessSecurity(sec *ProcessSecurityConfig) *ProcessSecurityConfig {
	if sec == nil {
		return nil
	}
	cp := *sec
	return &cp
}

func buildExecConfig(command []string, env map[string]string, workDir string, sec *ProcessSecurityConfig) execConfig {
	return execConfig{
		Command:  command,
		Env:      env,
		WorkDir:  workDir,
		Security: cloneProcessSecurity(sec),
	}
}

// execPipes 管理 Exec 辅助握手（CGO nsexec 与 !cgo nsenter 包装器共用）所需的 3 组匿名管道。
type execPipes struct {
	syncR  *os.File
	syncW  *os.File
	cfgR   *os.File
	cfgW   *os.File
	readyR *os.File
	readyW *os.File
}

// execPlan 封装 CGO（nsexec）与非 CGO（nsenter）两种构建路径共用的启动计划。
type execPlan struct {
	cmd       *exec.Cmd
	pipes     *execPipes
	cfgBytes  []byte
	needsSync bool
}

func openExecPipes() (*execPipes, error) {
	p := &execPipes{}
	var err error
	if p.syncR, p.syncW, err = os.Pipe(); err != nil {
		return nil, fmt.Errorf("create exec sync pipe: %w", err)
	}
	if p.cfgR, p.cfgW, err = os.Pipe(); err != nil {
		p.closeAll()
		return nil, fmt.Errorf("create exec config pipe: %w", err)
	}
	if p.readyR, p.readyW, err = os.Pipe(); err != nil {
		p.closeAll()
		return nil, fmt.Errorf("create exec ready pipe: %w", err)
	}
	return p, nil
}

func (p *execPipes) closeChildEnds() {
	if p == nil {
		return
	}
	closeIfNotNil(p.syncR)
	closeIfNotNil(p.cfgR)
	closeIfNotNil(p.readyW)
}

func (p *execPipes) closeAll() {
	if p == nil {
		return
	}
	closeIfNotNil(p.syncR)
	closeIfNotNil(p.syncW)
	closeIfNotNil(p.cfgR)
	closeIfNotNil(p.cfgW)
	closeIfNotNil(p.readyR)
	closeIfNotNil(p.readyW)
}

// TestingFatalSkipper 抽象 testing.TB 所需的最小子集，
// 避免在 init_linux.go 等非测试生产文件中引入 "testing" 包依赖，
// 防止 rail-agent 二进制沾染测试包或意外暴露 -test.* 命令行参数。
type TestingFatalSkipper interface {
	Helper()
	Skip(args ...any)
	Fatalf(format string, args ...any)
}

// HasContainerPrivileges 实时解析 /proc/self/status 的 CapEff 位掩码，
// 同时校验 CAP_SYS_ADMIN（mount/pivot_root/namespace）与 CAP_NET_ADMIN（网桥/veth/路由）均已生效。
func HasContainerPrivileges() bool {
	raw, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return false
	}
	return parseCapEffHasPrivileges(string(raw))
}

// HasCapSysAdmin 实时解析 /proc/self/status 的 CapEff 位掩码，仅校验 CAP_SYS_ADMIN（bit 21），
// 供仅需要 mount/pivot_root/namespace 而无需 netlink 的测试复用，避免重复实现 CapEff 解析。
func HasCapSysAdmin() bool {
	raw, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return false
	}
	return parseCapEffHasCapSysAdmin(string(raw))
}

// parseCapEffMask 统一解析 /proc/self/status 中的 CapEff 十六进制掩码，
// 缺失行或格式非法时返回 (0, false) 以确保能力判定 fail-closed。
func parseCapEffMask(status string) (uint64, bool) {
	for _, line := range strings.Split(status, "\n") {
		if !strings.HasPrefix(line, "CapEff:") {
			continue
		}
		hexVal := strings.TrimSpace(strings.TrimPrefix(line, "CapEff:"))
		caps, err := strconv.ParseUint(hexVal, 16, 64)
		if err != nil {
			return 0, false
		}
		return caps, true
	}
	return 0, false
}

func parseCapEffHasCapSysAdmin(status string) bool {
	caps, ok := parseCapEffMask(status)
	return ok && (caps&capSysAdminMask) != 0
}

func parseCapEffHasPrivileges(status string) bool {
	caps, ok := parseCapEffMask(status)
	return ok && (caps&requiredCapsMask) == requiredCapsMask
}

// parseRequirePrivilegedEnv 解析 RAIL_REQUIRE_PRIVILEGED 门禁开关，
// 对拼写错误等非法取值显式返回 error 供调用方 fail-closed 处理。
func parseRequirePrivilegedEnv(raw string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "0", "false", "no":
		return false, nil
	case "1", "true", "yes":
		return true, nil
	default:
		return false, fmt.Errorf("%s=%q (expected 1/true/yes or 0/false/no)", RequirePrivilegedEnv, raw)
	}
}

// RequirePrivilegedTestsEnabled 判断是否开启严格特权零跳过门禁；
// 当环境变量取值非法时按 fail-closed 返回 true，防止 CI 配置错误退化为静默 SKIP。
func RequirePrivilegedTestsEnabled() bool {
	enabled, err := parseRequirePrivilegedEnv(os.Getenv(RequirePrivilegedEnv))
	return enabled || err != nil
}

// RequirePrivilegedOrSkip 统一执行特权测试门禁判定：
//  1. 环境变量取值非法时立即 Fatalf（即使宿主机已具备特权也能及时暴露 CI 配置错误）；
//  2. hasPriv 为 true 时直接放行；
//  3. hasPriv 为 false 且严格门禁开启时强制 Fatalf（禁止静默 Skip 造成假绿灯）；
//  4. 默认非特权开发机下调用 Skip。
func RequirePrivilegedOrSkip(tb TestingFatalSkipper, hasPriv bool, reason string) {
	tb.Helper()
	enabled, err := parseRequirePrivilegedEnv(os.Getenv(RequirePrivilegedEnv))
	if err != nil {
		tb.Fatalf("invalid %v: %s", err, reason)
		return
	}
	if hasPriv {
		return
	}
	if enabled {
		tb.Fatalf("%s=1: %s", RequirePrivilegedEnv, reason)
		return
	}
	tb.Skip(reason)
}

// RequireContainerPrivilegesOrSkip 校验同时具备 CAP_SYS_ADMIN 与 CAP_NET_ADMIN，
// 缺权时按 RAIL_REQUIRE_PRIVILEGED 策略决定 Fatalf 或 Skip。
func RequireContainerPrivilegesOrSkip(tb TestingFatalSkipper, reason string) {
	tb.Helper()
	RequirePrivilegedOrSkip(tb, HasContainerPrivileges(), reason)
}

// ResolveTestWorkloadBinary 按优先级解析静态测试靶程序 testworkload：
//  1. 环境变量 RAIL_TESTWORKLOAD_BIN（若显式非空则必须指向可执行普通文件，否则立即报错不静默回退，也不做过期跳过）；
//  2. 仓库 <repoRoot>/bin/testworkload 或当前测试二进制同目录 testworkload（存在且可执行时复用；
//     若未显式指定环境变量、存在 fallbackDir 且 <repoRoot>/cmd/testworkload/*.go 新于 <repoRoot>/bin/testworkload，则告警并跳过过期产物）；
//  3. 回退到 CGO_ENABLED=0 go build -o <fallbackDir>/testworkload ./cmd/testworkload。
func ResolveTestWorkloadBinary(repoRoot, fallbackDir string) (string, error) {
	if raw, ok := os.LookupEnv(TestWorkloadBinEnv); ok && raw != "" {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			return "", fmt.Errorf("invalid %s: blank value", TestWorkloadBinEnv)
		}
		if _, err := checkRegularExecutableFile(trimmed); err != nil {
			return "", fmt.Errorf("invalid %s=%q: %w", TestWorkloadBinEnv, raw, err)
		}
		return filepath.Abs(trimmed)
	}

	var repoBinInfo os.FileInfo
	if strings.TrimSpace(repoRoot) != "" {
		repoBin := filepath.Join(repoRoot, "bin", "testworkload")
		if info, err := checkRegularExecutableFile(repoBin); err == nil {
			repoBinInfo = info
			// 仅在允许回退编译（fallbackDir 非空）且本地源码较新时跳过旧产物，
			// 防止误复用过期 bin/testworkload 触发难以排查的旗标不匹配报错（如 flag provided but not defined: -drain-delay）。
			if strings.TrimSpace(fallbackDir) != "" {
				if newerSrc, stale := findNewerTestWorkloadSource(repoRoot, info.ModTime()); stale {
					log.Printf("[WARN] skipping stale testworkload %s (mtime=%s) because %s is newer; falling back to go build", repoBin, info.ModTime().Format(time.RFC3339Nano), newerSrc)
				} else {
					return filepath.Abs(repoBin)
				}
			} else {
				return filepath.Abs(repoBin)
			}
		}
	}
	if selfExe, err := os.Executable(); err == nil {
		selfCandidate := filepath.Join(filepath.Dir(selfExe), "testworkload")
		if info, err := checkRegularExecutableFile(selfCandidate); err == nil {
			// 若测试二进制自身位于 <repoRoot>/bin 下（如 ./bin/linux_e2e.test），selfCandidate 与已判定过期的 repoBin
			// 为同一文件，必须一并跳过，避免绕过过期检测静默复用旧产物；独立的同级离线 testworkload 仍正常复用。
			if repoBinInfo == nil || !os.SameFile(info, repoBinInfo) {
				return filepath.Abs(selfCandidate)
			}
		}
	}

	if strings.TrimSpace(repoRoot) == "" {
		return "", fmt.Errorf("prebuilt testworkload not found and repoRoot is empty")
	}
	if strings.TrimSpace(fallbackDir) == "" {
		return "", fmt.Errorf("prebuilt testworkload not found and fallbackDir is empty")
	}
	// 在设置 cmd.Dir = repoRoot 前先归一化 fallbackDir 为绝对路径，
	// 防止相对输出路径被 go build 误解析到 repoRoot 下。
	absFallbackDir, err := filepath.Abs(fallbackDir)
	if err != nil {
		return "", fmt.Errorf("resolve fallbackDir %q: %w", fallbackDir, err)
	}
	workloadBin := filepath.Join(absFallbackDir, "testworkload")
	cmd := exec.Command("go", "build", "-o", workloadBin, "./cmd/testworkload")
	cmd.Dir = repoRoot
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		return "", fmt.Errorf("build testworkload failed: %w\n%s", err, string(out))
	}
	return workloadBin, nil
}

// findNewerTestWorkloadSource 检查 <repoRoot>/cmd/testworkload 下是否存在 mtime 晚于 binTime 的 .go 源文件；
// 源码目录不存在（如纯离线发布目录）时返回 false，以保留预编译二进制的复用能力。
func findNewerTestWorkloadSource(repoRoot string, binTime time.Time) (string, bool) {
	srcDir := filepath.Join(repoRoot, "cmd", "testworkload")
	entries, err := os.ReadDir(srcDir)
	if err != nil {
		return "", false
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") {
			continue
		}
		info, statErr := entry.Info()
		if statErr != nil {
			continue
		}
		if info.ModTime().After(binTime) {
			return filepath.Join(srcDir, entry.Name()), true
		}
	}
	return "", false
}

// checkRegularExecutableFile 校验路径为可执行普通文件（os.Stat 会跟随符号链接），
// 拒绝目录、FIFO、设备节点等不可直接拷贝进最小 rootfs 的对象，并返回文件元信息供过期判定复用。
func checkRegularExecutableFile(path string) (os.FileInfo, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("not a regular file")
	}
	if info.Mode()&0o111 == 0 {
		return nil, fmt.Errorf("permission denied (not executable)")
	}
	return info, nil
}

// RunContainerInit 接管处于新建命名空间（UTS/PID/Mount/IPC/Net）中的子进程自举流程，永不返回：
//  1. 为 fd 3/4/5 重新设置 CLOEXEC（Go os/exec 启动 ExtraFiles 时会清除 CLOEXEC），
//     确保 syscall.Exec 成功瞬间内核原子关闭 readyPipe（fd 5），父进程收到 0 字节 EOF 即确认 PID 1 就绪；
//  2. 先阻塞等待 syncPipe（fd 3）放行信号 "1"，保证父进程已完成 Cgroup 绑定与 NetNS 网络配置；
//     若收到 EOF 说明父进程初始化失败或取消，直接退出而不触碰 rootfs；
//  3. 从 configPipe（fd 4）读取 JSON 配置，设置 hostname、执行 PivotRootAndMount、切换 WorkDir、
//     构造隔离环境变量，并在新根内解析目标可执行文件后调用 syscall.Exec 替换当前进程为 PID 1。
func RunContainerInit() {
	// 锁定当前 OS 线程，防止 Go 调度器在 Chdir/PivotRoot/Exec 期间迁移线程。
	runtime.LockOSThread()

	// os/exec 为使 ExtraFiles 跨 execve 存活会清掉 O_CLOEXEC；
	// 必须显式恢复 CLOEXEC，尤其是 readyFD（fd 5），否则 syscall.Exec 成功后父进程会永久阻塞。
	syscall.CloseOnExec(initSyncFD)
	syscall.CloseOnExec(initConfigFD)
	syscall.CloseOnExec(initReadyFD)

	syncFile := os.NewFile(uintptr(initSyncFD), "init-sync")
	cfgFile := os.NewFile(uintptr(initConfigFD), "init-config")
	readyFile := os.NewFile(uintptr(initReadyFD), "init-ready")

	// syncPipe 未收到放行字节（如父进程 cgroup/network 失败关闭写端触发 EOF）时静默退出，
	// 避免覆盖父进程已掌握的根因错误。
	if err := readSyncSignal(syncFile); err != nil {
		_ = syncFile.Close()
		_ = cfgFile.Close()
		_ = readyFile.Close()
		os.Exit(1)
	}
	_ = syncFile.Close()

	// 读取至 EOF 后再反序列化，确保父进程异步写入大 JSON 配置时管道缓冲被完整排空，不触发误报 EPIPE。
	rawCfg, err := io.ReadAll(cfgFile)
	_ = cfgFile.Close()
	if err != nil {
		failInit(readyFile, fmt.Sprintf("read init config: %v", err))
	}
	var cfg initConfig
	if err := json.Unmarshal(rawCfg, &cfg); err != nil {
		failInit(readyFile, fmt.Sprintf("decode init config: %v", err))
	}

	if cfg.OverlayOpts != nil && strings.TrimSpace(cfg.OverlayOpts.MergedDir) == "" && strings.TrimSpace(cfg.MergedDir) != "" {
		cfg.OverlayOpts.MergedDir = cfg.MergedDir
	}
	if strings.TrimSpace(cfg.RootfsDir) == "" && (cfg.OverlayOpts == nil || strings.TrimSpace(cfg.OverlayOpts.MergedDir) == "") {
		failInit(readyFile, "init config missing rootfs_dir")
	}
	if len(cfg.Command) == 0 || strings.TrimSpace(cfg.Command[0]) == "" {
		failInit(readyFile, "init config missing command")
	}

	if cfg.Hostname != "" {
		if err := syscall.Sethostname([]byte(cfg.Hostname)); err != nil {
			failInit(readyFile, fmt.Sprintf("sethostname %q: %v", cfg.Hostname, err))
		}
	}

	readOnlyRootfs := cfg.ReadOnlyRootfs || (cfg.Security != nil && cfg.Security.ReadOnlyRootfs)
	if err := PivotRootAndMount(cfg.RootfsDir, cfg.DiskMB, cfg.Mounts, cfg.OverlayOpts, readOnlyRootfs, cfg.ResolvConfContent); err != nil {
		failInit(readyFile, fmt.Sprintf("pivot_root and mount: %v", err))
	}

	if cfg.WorkDir != "" {
		if err := os.Chdir(cfg.WorkDir); err != nil {
			failInit(readyFile, fmt.Sprintf("chdir %q: %v", cfg.WorkDir, err))
		}
	}

	envSlice, pathVal := buildInitEnv(cfg.Env)

	// 必须在 PivotRootAndMount 之后再解析可执行文件路径：
	// 此前路径仍指向宿主机根文件系统，无法正确命中容器镜像内的 /bin/app 或 PATH 目录。
	execPath, err := resolveExecutable(cfg.Command[0], pathVal)
	if err != nil {
		failInit(readyFile, err.Error())
	}

	// 在已 LockOSThread 绑定的线程上、紧贴 syscall.Exec 之前落地降权链与 seccomp；
	// 置于 resolveExecutable 之后可确保拒绝错误仍可在安装 seccomp 前经 readyPipe 正常回传。
	if cfg.Security != nil {
		if err := ApplyProcessSecurity(*cfg.Security); err != nil {
			failInit(readyFile, fmt.Sprintf("apply process security: %v", err))
		}
	}

	argv := make([]string, 0, len(cfg.Command)+len(cfg.Args))
	argv = append(argv, cfg.Command...)
	argv = append(argv, cfg.Args...)

	if err := syscall.Exec(execPath, argv, envSlice); err != nil {
		failInit(readyFile, fmt.Sprintf("exec %s: %v", execPath, err))
	}
}

func failInit(readyFile *os.File, msg string) {
	trimmed := strings.TrimSpace(msg)
	if len(trimmed) > maxInitErrorBytes {
		trimmed = trimmed[:maxInitErrorBytes]
	}
	if readyFile != nil {
		_, _ = io.WriteString(readyFile, trimmed+"\n")
		_ = readyFile.Close()
	}
	fmt.Fprintf(os.Stderr, "container-init error: %s\n", trimmed)
	os.Exit(1)
}

// readSyncSignal 严格读取 1 字节放行信号 "1"；EOF 或任意其他字节均视为父进程中止启动。
func readSyncSignal(r io.Reader) error {
	var buf [1]byte
	n, err := io.ReadFull(r, buf[:])
	if err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return fmt.Errorf("sync pipe closed before go signal")
		}
		return fmt.Errorf("read sync pipe: %w", err)
	}
	if n != 1 || buf[0] != '1' {
		return fmt.Errorf("unexpected sync signal byte %q", buf[0])
	}
	return nil
}

// readReadyError 读取 CLOEXEC readyPipe 读端：0 字节 EOF 表示子进程已成功 syscall.Exec，
// 非空内容表示子进程在初始化或 exec 阶段失败并回传了根因文本。
func readReadyError(r io.Reader) error {
	data, err := io.ReadAll(io.LimitReader(r, maxInitErrorBytes))
	if err != nil {
		return fmt.Errorf("read init ready pipe: %w", err)
	}
	if len(data) > 0 {
		return fmt.Errorf("container init failed: %s", strings.TrimSpace(string(data)))
	}
	return nil
}

// buildInitEnv 仅使用容器显式声明的 Env 构造隔离环境（不继承宿主机 os.Environ()），
// 若调用方未提供 PATH 则补全标准默认值，便于后续在新根内按 PATH 解析命令。
func buildInitEnv(overlay map[string]string) ([]string, string) {
	merged := make(map[string]string, len(overlay)+1)
	for k, v := range overlay {
		if k == "" || strings.ContainsRune(k, '=') {
			continue
		}
		merged[k] = v
	}
	pathVal := merged["PATH"]
	if pathVal == "" {
		pathVal = defaultContainerPath
		merged["PATH"] = pathVal
	}
	keys := make([]string, 0, len(merged))
	for k := range merged {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+merged[k])
	}
	return out, pathVal
}

// resolveExecutable 在当前根文件系统视角下查找可执行文件；
// 不依赖 os.Setenv("PATH")，也跳过空 PATH 段（避免相对当前目录意外执行）。
func resolveExecutable(cmd, pathEnv string) (string, error) {
	if strings.Contains(cmd, "/") {
		if err := checkExecutableFile(cmd); err != nil {
			return "", fmt.Errorf("executable %q invalid: %w", cmd, err)
		}
		return cmd, nil
	}
	for _, dir := range filepath.SplitList(pathEnv) {
		if dir == "" {
			continue
		}
		candidate := filepath.Join(dir, cmd)
		if err := checkExecutableFile(candidate); err == nil {
			return candidate, nil
		}
	}
	return "", fmt.Errorf("executable %q not found in PATH %q", cmd, pathEnv)
}

func checkExecutableFile(path string) error {
	info, err := os.Stat(path)
	if err != nil {
		return err
	}
	if info.IsDir() {
		return fmt.Errorf("is a directory")
	}
	if info.Mode()&0o111 == 0 {
		return fmt.Errorf("permission denied (not executable)")
	}
	return nil
}
