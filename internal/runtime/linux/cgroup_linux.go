//go:build linux

package linux

import (
	"errors"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

const (
	defaultCgroupRoot    = "/sys/fs/cgroup"
	defaultCgroupPrefix  = "rail"
	cpuPeriodUS          = int64(100000)
	cpuQuotaMultiplier   = int64(100) // 1m CPU = 0.001 核 = 每 100000us 周期内 100us 配额
	bytesPerMB           = int64(1024 * 1024)
	subtreeControlTokens = "+cpu +memory +pids"
	// Linux 内核 statfs(2) 文件系统魔数，用于区分真实 cgroupfs 与单测临时目录。
	cgroupSuperMagic  = 0x27e0eb
	cgroup2SuperMagic = 0x63677270
)

var (
	subtreeControlList = []string{"+cpu", "+memory", "+pids"}
	// v1 销毁时按创建逆序清理控制器目录，保证异常回滚与正常销毁顺序一致。
	v1DestroyOrder = []string{"pids", "memory", "cpu"}
	// 仅在非真实 cgroupfs 的普通目录（如 t.TempDir() 模拟环境）遇到 ENOTEMPTY 时按白名单清理这些常规控制文件。
	knownControlFiles = map[string]struct{}{
		"cpu.max":               {},
		"cpu.stat":              {},
		"cpuacct.usage":         {},
		"memory.max":            {},
		"pids.current":          {},
		"pids.max":              {},
		"cgroup.procs":          {},
		"memory.current":        {},
		"cpu.cfs_period_us":     {},
		"cpu.cfs_quota_us":      {},
		"memory.limit_in_bytes": {},
		"memory.usage_in_bytes": {},
		"tasks":                 {},
	}
	// Linux cgroup v1 未设内存上限时内核写入 PAGE_COUNTER_MAX 对齐后的超大哨兵值（通常 >= 1<<60）。
	unlimitedV1MemoryThreshold = uint64(1) << 60
)

// CgroupStats 表示从 cgroup v1/v2 控制文件读取的瞬时资源用量与限额快照。
// 限额字段为 0 表示未限制（如 v2 "max" 或 v1 内核超大哨兵值）或当前宿主机未启用对应控制器。
type CgroupStats struct {
	CPUUsageNanos    uint64
	MemoryBytes      int64
	MemoryLimitBytes int64
	PidsCurrent      int64
	PidsLimit        int64
}

// CgroupVersion 标识宿主机 cgroup 挂载层级版本（v1 多子系统层级或 v2 统一层级）。
type CgroupVersion string

const (
	// CgroupV1 表示传统多控制器挂载层级（如 Linux 3.10/CentOS 7 常见布局）。
	CgroupV1 CgroupVersion = "v1"
	// CgroupV2 表示统一层级（存在常规文件 <baseRoot>/cgroup.controllers）。
	CgroupV2 CgroupVersion = "v2"
)

// CgroupManager 定义容器资源限额控制器的最小操作契约，便于单测注入或后续替换实现。
type CgroupManager interface {
	// DetectVersion 探测当前 baseRoot 对应的 cgroup 版本。
	DetectVersion() CgroupVersion
	// Apply 为指定容器创建 cgroup、写入 CPU/内存/PID 上限并将 pid（>0 时）加入进程列表；中途失败需自动回滚。
	Apply(containerID string, pid int, limits domain.ResourceSpec, pidsMax int64) error
	// Destroy 幂等清理指定容器在 v2 或全部 v1 控制器下的 cgroup 目录。
	Destroy(containerID string) error
	// ReadMemoryUsage 读取容器当前内存占用字节数。
	ReadMemoryUsage(containerID string) (int64, error)
	// ReadStats 读取容器 CPU 累计纳秒、内存用量/上限及 PID 用量/上限快照。
	ReadStats(containerID string) (CgroupStats, error)
	// AttachPID 将运行中的辅助/Exec 进程迁入目标容器已存在的 cgroup，确保共享 CPU/内存/PID 限额。
	AttachPID(containerID string, pid int) error
}

// FSGroupManager 基于 sysfs 目录读写实现自适应 Cgroup v1/v2 资源限额管理。
type FSGroupManager struct {
	baseRoot    string
	groupPrefix string
}

var _ CgroupManager = (*FSGroupManager)(nil)

// NewCgroupManager 构造基于文件系统的 Cgroup 管理器；
// baseRoot 为空时默认 "/sys/fs/cgroup"，groupPrefix 为空时默认 "rail"。
func NewCgroupManager(baseRoot, groupPrefix string) (*FSGroupManager, error) {
	if strings.TrimSpace(baseRoot) == "" {
		baseRoot = defaultCgroupRoot
	}
	if strings.TrimSpace(groupPrefix) == "" {
		groupPrefix = defaultCgroupPrefix
	}
	if err := validateGroupPrefix(groupPrefix); err != nil {
		return nil, err
	}
	return &FSGroupManager{
		baseRoot:    filepath.Clean(baseRoot),
		groupPrefix: groupPrefix,
	}, nil
}

// DetectVersion 通过检查 <baseRoot>/cgroup.controllers 是否为常规文件判定 v2/v1：
// 统一层级规范要求根目录下暴露 cgroup.controllers，限制 IsRegular 可避免同名目录误判。
func (m *FSGroupManager) DetectVersion() CgroupVersion {
	info, err := os.Stat(filepath.Join(m.baseRoot, "cgroup.controllers"))
	if err == nil && info.Mode().IsRegular() {
		return CgroupV2
	}
	return CgroupV1
}

// Apply 校验参数与资源上限溢出后，按探测到的 cgroup 版本下发限额并绑定进程；
// 任意步骤失败都会调用 Destroy 回滚已创建的控制器目录，避免宿主机残留孤儿 cgroup。
func (m *FSGroupManager) Apply(containerID string, pid int, limits domain.ResourceSpec, pidsMax int64) error {
	if err := validateContainerID(containerID); err != nil {
		return err
	}
	cpuQuota, memBytes, err := validateApplyArgs(pid, limits, pidsMax)
	if err != nil {
		return err
	}

	rootInfo, err := os.Stat(m.baseRoot)
	if err != nil {
		return fmt.Errorf("stat cgroup root %s: %w", m.baseRoot, err)
	}
	if !rootInfo.IsDir() {
		return fmt.Errorf("cgroup root %s is not a directory", m.baseRoot)
	}

	if m.DetectVersion() == CgroupV2 {
		return m.applyV2(containerID, pid, limits, cpuQuota, memBytes, pidsMax)
	}
	return m.applyV1(containerID, pid, limits, cpuQuota, memBytes, pidsMax)
}

// Destroy 幂等移除容器对应的 cgroup 目录；
// v1 按已创建控制器逆序（pids -> memory -> cpu）逐个尽力删除，避免单控制器报错阻断其他控制器回收。
func (m *FSGroupManager) Destroy(containerID string) error {
	if err := validateContainerID(containerID); err != nil {
		return err
	}

	if m.DetectVersion() == CgroupV2 {
		parentDir := filepath.Join(m.baseRoot, m.groupPrefix)
		groupDir := filepath.Join(parentDir, containerID)
		if err := ensureDirectChild(parentDir, groupDir); err != nil {
			return err
		}
		return removeCgroupDir(groupDir)
	}

	var errs []error
	for _, controller := range v1DestroyOrder {
		ctrlDir, err := m.findV1ControllerDir(controller)
		if err != nil {
			// baseRoot 不存在时视为已清理完成，保持 Destroy 幂等。
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			errs = append(errs, fmt.Errorf("lookup v1 controller %s: %w", controller, err))
			continue
		}
		if ctrlDir == "" {
			continue
		}
		parentDir := filepath.Join(ctrlDir, m.groupPrefix)
		groupDir := filepath.Join(parentDir, containerID)
		if err := ensureDirectChild(parentDir, groupDir); err != nil {
			errs = append(errs, err)
			continue
		}
		if err := removeCgroupDir(groupDir); err != nil {
			errs = append(errs, fmt.Errorf("destroy v1 %s cgroup %s: %w", controller, groupDir, err))
		}
	}
	return errors.Join(errs...)
}

// ReadMemoryUsage 从 v2 的 memory.current 或 v1 的 memory.usage_in_bytes 读取容器当前内存用量（字节）。
func (m *FSGroupManager) ReadMemoryUsage(containerID string) (int64, error) {
	if err := validateContainerID(containerID); err != nil {
		return 0, err
	}

	var usagePath string
	if m.DetectVersion() == CgroupV2 {
		parentDir := filepath.Join(m.baseRoot, m.groupPrefix)
		groupDir := filepath.Join(parentDir, containerID)
		if err := ensureDirectChild(parentDir, groupDir); err != nil {
			return 0, err
		}
		usagePath = filepath.Join(groupDir, "memory.current")
	} else {
		memDir, err := m.findV1ControllerDir("memory")
		if err != nil {
			return 0, fmt.Errorf("lookup v1 memory controller: %w", err)
		}
		if memDir == "" {
			return 0, fmt.Errorf("cgroup v1 memory controller not found under %s", m.baseRoot)
		}
		parentDir := filepath.Join(memDir, m.groupPrefix)
		groupDir := filepath.Join(parentDir, containerID)
		if err := ensureDirectChild(parentDir, groupDir); err != nil {
			return 0, err
		}
		usagePath = filepath.Join(groupDir, "memory.usage_in_bytes")
	}

	raw, err := os.ReadFile(usagePath)
	if err != nil {
		return 0, fmt.Errorf("read memory usage %s: %w", usagePath, err)
	}
	val, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse memory usage from %s (%q): %w", usagePath, strings.TrimSpace(string(raw)), err)
	}
	if val < 0 {
		return 0, fmt.Errorf("invalid negative memory usage %d in %s", val, usagePath)
	}
	return val, nil
}

// ReadStats 按探测到的 cgroup 版本采集 CPU 累计纳秒、内存当前值/上限与 PID 当前值/上限：
//   - v2 读取统一目录下的 cpu.stat（usage_usec * 1000）、memory.current/max 与 pids.current/max；
//   - v1 兼容 cpu,cpuacct 合并挂载目录，memory.limit_in_bytes 超大哨兵值与 "max" 归一化为 0，
//     pids 控制器或对应目录缺失时优雅返回 0 而不报错。
func (m *FSGroupManager) ReadStats(containerID string) (CgroupStats, error) {
	if err := validateContainerID(containerID); err != nil {
		return CgroupStats{}, err
	}
	if m.DetectVersion() == CgroupV2 {
		return m.readStatsV2(containerID)
	}
	return m.readStatsV1(containerID)
}

func (m *FSGroupManager) readStatsV2(containerID string) (CgroupStats, error) {
	parentDir := filepath.Join(m.baseRoot, m.groupPrefix)
	groupDir := filepath.Join(parentDir, containerID)
	if err := ensureDirectChild(parentDir, groupDir); err != nil {
		return CgroupStats{}, err
	}
	// 先校验容器 cgroup 目录本身存在，保证容器已销毁时明确返回 os.ErrNotExist 供上层按零值收敛。
	if _, err := os.Stat(groupDir); err != nil {
		return CgroupStats{}, fmt.Errorf("stat v2 cgroup dir %s: %w", groupDir, err)
	}

	var stats CgroupStats
	cpuNanos, err := readCPUStatUsageNanos(filepath.Join(groupDir, "cpu.stat"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return CgroupStats{}, err
	}
	stats.CPUUsageNanos = cpuNanos

	memCur, err := readOptionalCgroupInt64(filepath.Join(groupDir, "memory.current"))
	if err != nil {
		return CgroupStats{}, err
	}
	stats.MemoryBytes = memCur

	memMax, err := readOptionalCgroupLimit(filepath.Join(groupDir, "memory.max"), false)
	if err != nil {
		return CgroupStats{}, err
	}
	stats.MemoryLimitBytes = memMax

	pidsCur, err := readOptionalCgroupInt64(filepath.Join(groupDir, "pids.current"))
	if err != nil {
		return CgroupStats{}, err
	}
	stats.PidsCurrent = pidsCur

	pidsMax, err := readOptionalCgroupLimit(filepath.Join(groupDir, "pids.max"), false)
	if err != nil {
		return CgroupStats{}, err
	}
	stats.PidsLimit = pidsMax

	return stats, nil
}

func (m *FSGroupManager) readStatsV1(containerID string) (CgroupStats, error) {
	var stats CgroupStats
	foundAny := false

	// v1 的 cpuacct 常与 cpu 合并挂载（如 cpu,cpuacct），findV1ControllerDir 已支持按逗号 token 匹配。
	cpuacctCtrl, err := m.findV1ControllerDir("cpuacct")
	if err != nil {
		return CgroupStats{}, fmt.Errorf("lookup v1 cpuacct controller: %w", err)
	}
	if cpuacctCtrl != "" {
		parentDir := filepath.Join(cpuacctCtrl, m.groupPrefix)
		groupDir := filepath.Join(parentDir, containerID)
		if err := ensureDirectChild(parentDir, groupDir); err != nil {
			return CgroupStats{}, err
		}
		if info, statErr := os.Stat(groupDir); statErr == nil && info.IsDir() {
			foundAny = true
			cpuUsage, readErr := readOptionalCgroupUint64(filepath.Join(groupDir, "cpuacct.usage"))
			if readErr != nil {
				return CgroupStats{}, readErr
			}
			stats.CPUUsageNanos = cpuUsage
		} else if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
			return CgroupStats{}, fmt.Errorf("stat v1 cpuacct dir %s: %w", groupDir, statErr)
		}
	}

	memCtrl, err := m.findV1ControllerDir("memory")
	if err != nil {
		return CgroupStats{}, fmt.Errorf("lookup v1 memory controller: %w", err)
	}
	if memCtrl != "" {
		parentDir := filepath.Join(memCtrl, m.groupPrefix)
		groupDir := filepath.Join(parentDir, containerID)
		if err := ensureDirectChild(parentDir, groupDir); err != nil {
			return CgroupStats{}, err
		}
		if info, statErr := os.Stat(groupDir); statErr == nil && info.IsDir() {
			foundAny = true
			memCur, readErr := readOptionalCgroupInt64(filepath.Join(groupDir, "memory.usage_in_bytes"))
			if readErr != nil {
				return CgroupStats{}, readErr
			}
			memLim, readErr := readOptionalCgroupLimit(filepath.Join(groupDir, "memory.limit_in_bytes"), true)
			if readErr != nil {
				return CgroupStats{}, readErr
			}
			stats.MemoryBytes = memCur
			stats.MemoryLimitBytes = memLim
		} else if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
			return CgroupStats{}, fmt.Errorf("stat v1 memory dir %s: %w", groupDir, statErr)
		}
	}

	pidsCtrl, err := m.findV1ControllerDir("pids")
	if err != nil {
		return CgroupStats{}, fmt.Errorf("lookup v1 pids controller: %w", err)
	}
	// CentOS 7 等旧内核可能未启用 pids 控制器；缺失时优雅保留 PidsCurrent/PidsLimit 为 0。
	if pidsCtrl != "" {
		parentDir := filepath.Join(pidsCtrl, m.groupPrefix)
		groupDir := filepath.Join(parentDir, containerID)
		if err := ensureDirectChild(parentDir, groupDir); err != nil {
			return CgroupStats{}, err
		}
		if info, statErr := os.Stat(groupDir); statErr == nil && info.IsDir() {
			foundAny = true
			pidsCur, readErr := readOptionalCgroupInt64(filepath.Join(groupDir, "pids.current"))
			if readErr != nil {
				return CgroupStats{}, readErr
			}
			pidsLim, readErr := readOptionalCgroupLimit(filepath.Join(groupDir, "pids.max"), false)
			if readErr != nil {
				return CgroupStats{}, readErr
			}
			stats.PidsCurrent = pidsCur
			stats.PidsLimit = pidsLim
		} else if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
			return CgroupStats{}, fmt.Errorf("stat v1 pids dir %s: %w", groupDir, statErr)
		}
	}

	if !foundAny {
		return CgroupStats{}, fmt.Errorf("cgroup v1 stats dirs for %s not found under %s: %w", containerID, m.baseRoot, os.ErrNotExist)
	}
	return stats, nil
}

// AttachPID 将指定存活 PID（必须 > 0）写入目标容器已有的 cgroup 进程列表；
// v1 按已存在的 cpu/memory/pids 控制器逐个迁移（复写 cgroup.procs，必要时回退 tasks）。
func (m *FSGroupManager) AttachPID(containerID string, pid int) error {
	if err := validateContainerID(containerID); err != nil {
		return err
	}
	if pid <= 0 {
		return fmt.Errorf("pid must be positive, got %d", pid)
	}

	if m.DetectVersion() == CgroupV2 {
		parentDir := filepath.Join(m.baseRoot, m.groupPrefix)
		groupDir := filepath.Join(parentDir, containerID)
		if err := ensureDirectChild(parentDir, groupDir); err != nil {
			return err
		}
		if err := writePIDFile(groupDir, pid, false); err != nil {
			return fmt.Errorf("attach pid %d to v2 cgroup %s: %w", pid, groupDir, err)
		}
		return nil
	}

	attached := 0
	for _, controller := range []string{"cpu", "memory", "pids"} {
		ctrlDir, err := m.findV1ControllerDir(controller)
		if err != nil {
			return fmt.Errorf("lookup v1 %s controller: %w", controller, err)
		}
		if ctrlDir == "" {
			continue
		}
		parentDir := filepath.Join(ctrlDir, m.groupPrefix)
		groupDir := filepath.Join(parentDir, containerID)
		if err := ensureDirectChild(parentDir, groupDir); err != nil {
			return err
		}
		info, statErr := os.Stat(groupDir)
		if statErr != nil {
			if errors.Is(statErr, os.ErrNotExist) {
				continue
			}
			return fmt.Errorf("stat v1 %s group %s: %w", controller, groupDir, statErr)
		}
		if !info.IsDir() {
			return fmt.Errorf("v1 %s group path %s is not a directory", controller, groupDir)
		}
		if err := writePIDFile(groupDir, pid, true); err != nil {
			return fmt.Errorf("attach pid %d to v1 %s group %s: %w", pid, controller, groupDir, err)
		}
		attached++
	}
	if attached == 0 {
		return fmt.Errorf("no cgroup v1 directories found for container %s under %s: %w", containerID, m.baseRoot, os.ErrNotExist)
	}
	return nil
}

func readCPUStatUsageNanos(path string) (uint64, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, fmt.Errorf("read %s: %w", path, err)
	}
	for _, line := range strings.Split(string(raw), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && fields[0] == "usage_usec" {
			usec, parseErr := strconv.ParseUint(fields[1], 10, 64)
			if parseErr != nil {
				return 0, fmt.Errorf("parse usage_usec from %s (%q): %w", path, fields[1], parseErr)
			}
			if usec > math.MaxUint64/1000 {
				return 0, fmt.Errorf("usage_usec %d overflows uint64 nanoseconds in %s", usec, path)
			}
			return usec * 1000, nil
		}
	}
	return 0, fmt.Errorf("usage_usec not found in %s", path)
}

func readOptionalCgroupUint64(path string) (uint64, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, fmt.Errorf("read %s: %w", path, err)
	}
	s := strings.TrimSpace(string(raw))
	val, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse uint64 from %s (%q): %w", path, s, err)
	}
	return val, nil
}

func readOptionalCgroupInt64(path string) (int64, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, fmt.Errorf("read %s: %w", path, err)
	}
	s := strings.TrimSpace(string(raw))
	val, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse int64 from %s (%q): %w", path, s, err)
	}
	if val < 0 {
		return 0, fmt.Errorf("invalid negative value %d in %s", val, path)
	}
	return val, nil
}

// readOptionalCgroupLimit 解析限额文件：
// - "max" 直接返回 0（表示未限制）；
// - 使用 ParseUint 避免 v1 内核无限制哨兵值（可能超过 MaxInt64，如 uint64 max）触发 ParseInt 溢出报错；
// - v1 内存上限 >= 1<<60 或任意超过 MaxInt64 的值统一归一化为 0。
func readOptionalCgroupLimit(path string, isV1Memory bool) (int64, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, fmt.Errorf("read %s: %w", path, err)
	}
	s := strings.TrimSpace(string(raw))
	if s == "max" {
		return 0, nil
	}
	val, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("parse limit from %s (%q): %w", path, s, err)
	}
	if isV1Memory && val >= unlimitedV1MemoryThreshold {
		return 0, nil
	}
	if val > math.MaxInt64 {
		return 0, nil
	}
	return int64(val), nil
}

type v1FileWrite struct {
	name    string
	content string
}

type v1ControllerPlan struct {
	controller string
	ctrlDir    string
	files      []v1FileWrite
}

func (m *FSGroupManager) applyV2(containerID string, pid int, limits domain.ResourceSpec, cpuQuota, memBytes, pidsMax int64) (retErr error) {
	parentDir := filepath.Join(m.baseRoot, m.groupPrefix)
	groupDir := filepath.Join(parentDir, containerID)
	if err := ensureDirectChild(parentDir, groupDir); err != nil {
		return err
	}

	// 真实 cgroup v2 需先在根层级与父级 group 的 subtree_control 中委派控制器，否则子目录不会暴露 cpu.max/memory.max/pids.max。
	enableSubtreeControl(filepath.Join(m.baseRoot, "cgroup.subtree_control"))
	if err := os.MkdirAll(parentDir, 0o755); err != nil {
		return fmt.Errorf("create v2 parent group %s: %w", parentDir, err)
	}
	enableSubtreeControl(filepath.Join(parentDir, "cgroup.subtree_control"))

	var createdDirs []string
	// 仅回滚本次调用真正新建的 groupDir，防止失败时误删预先存在的容器 cgroup 目录。
	defer func() {
		if retErr != nil && len(createdDirs) > 0 {
			if rbErr := rollbackCreatedDirs(createdDirs); rbErr != nil {
				retErr = fmt.Errorf("%w (rollback failed: %v)", retErr, rbErr)
			}
		}
	}()

	created, err := ensureGroupDir(groupDir)
	if err != nil {
		return fmt.Errorf("prepare v2 group %s: %w", groupDir, err)
	}
	if created {
		createdDirs = append(createdDirs, groupDir)
	}

	// 先写入全部限额文件再将 PID 迁入 cgroup.procs，避免进程在配额生效前短暂无限制运行。
	if limits.CPUMillis > 0 {
		cpuMax := fmt.Sprintf("%d %d", cpuQuota, cpuPeriodUS)
		if err := os.WriteFile(filepath.Join(groupDir, "cpu.max"), []byte(cpuMax), 0o644); err != nil {
			return fmt.Errorf("write v2 cpu.max: %w", err)
		}
	}
	if limits.MemoryMB > 0 {
		if err := os.WriteFile(filepath.Join(groupDir, "memory.max"), []byte(strconv.FormatInt(memBytes, 10)), 0o644); err != nil {
			return fmt.Errorf("write v2 memory.max: %w", err)
		}
	}
	if pidsMax > 0 {
		if err := os.WriteFile(filepath.Join(groupDir, "pids.max"), []byte(strconv.FormatInt(pidsMax, 10)), 0o644); err != nil {
			return fmt.Errorf("write v2 pids.max: %w", err)
		}
	}
	if pid > 0 {
		if err := writePIDFile(groupDir, pid, false); err != nil {
			return fmt.Errorf("write v2 cgroup.procs: %w", err)
		}
	}
	return nil
}

func (m *FSGroupManager) applyV1(containerID string, pid int, limits domain.ResourceSpec, cpuQuota, memBytes, pidsMax int64) (retErr error) {
	// 创建任何目录前先探测全部所需控制器，使缺少 cpu/memory 时快速失败而不留下半成品目录。
	var plans []v1ControllerPlan
	if limits.CPUMillis > 0 {
		cpuCtrlDir, err := m.findV1ControllerDir("cpu")
		if err != nil {
			return fmt.Errorf("lookup v1 cpu controller: %w", err)
		}
		if cpuCtrlDir == "" {
			return fmt.Errorf("cgroup v1 cpu controller not found under %s", m.baseRoot)
		}
		plans = append(plans, v1ControllerPlan{
			controller: "cpu",
			ctrlDir:    cpuCtrlDir,
			files: []v1FileWrite{
				{name: "cpu.cfs_period_us", content: strconv.FormatInt(cpuPeriodUS, 10)},
				{name: "cpu.cfs_quota_us", content: strconv.FormatInt(cpuQuota, 10)},
			},
		})
	}
	if limits.MemoryMB > 0 {
		memCtrlDir, err := m.findV1ControllerDir("memory")
		if err != nil {
			return fmt.Errorf("lookup v1 memory controller: %w", err)
		}
		if memCtrlDir == "" {
			return fmt.Errorf("cgroup v1 memory controller not found under %s", m.baseRoot)
		}
		plans = append(plans, v1ControllerPlan{
			controller: "memory",
			ctrlDir:    memCtrlDir,
			files: []v1FileWrite{
				{name: "memory.limit_in_bytes", content: strconv.FormatInt(memBytes, 10)},
			},
		})
	}
	if pidsMax > 0 {
		pidsCtrlDir, err := m.findV1ControllerDir("pids")
		if err != nil {
			return fmt.Errorf("lookup v1 pids controller: %w", err)
		}
		// 较老的 Linux 3.10 或定制内核可能未启用 pids 控制器，记录告警并优雅降级而不阻断容器启动。
		if pidsCtrlDir == "" {
			log.Printf("[WARN] cgroup v1: pids controller not found under %s, degrading gracefully without pids.max=%d for container %s", m.baseRoot, pidsMax, containerID)
		} else {
			plans = append(plans, v1ControllerPlan{
				controller: "pids",
				ctrlDir:    pidsCtrlDir,
				files: []v1FileWrite{
					{name: "pids.max", content: strconv.FormatInt(pidsMax, 10)},
				},
			})
		}
	}

	var createdDirs []string
	// 仅按逆序回滚本次新建且未迁入进程的目录，既避免误删既有 cgroup，也避免真实 v1 因非空触发 EBUSY。
	defer func() {
		if retErr != nil && len(createdDirs) > 0 {
			if rbErr := rollbackCreatedDirs(createdDirs); rbErr != nil {
				retErr = fmt.Errorf("%w (rollback failed: %v)", retErr, rbErr)
			}
		}
	}()

	// 第一阶段：先完成全部启用控制器的目录准备与限额文件写入，绝不提前迁入 PID。
	groupDirs := make([]string, 0, len(plans))
	for _, plan := range plans {
		parentDir := filepath.Join(plan.ctrlDir, m.groupPrefix)
		groupDir := filepath.Join(parentDir, containerID)
		if err := ensureDirectChild(parentDir, groupDir); err != nil {
			return err
		}
		created, err := ensureGroupDir(groupDir)
		if err != nil {
			return fmt.Errorf("prepare v1 %s group %s: %w", plan.controller, groupDir, err)
		}
		if created {
			createdDirs = append(createdDirs, groupDir)
		}
		for _, f := range plan.files {
			if err := os.WriteFile(filepath.Join(groupDir, f.name), []byte(f.content), 0o644); err != nil {
				return fmt.Errorf("write v1 %s: %w", f.name, err)
			}
		}
		groupDirs = append(groupDirs, groupDir)
	}

	// 第二阶段：全部控制器限额均生效后再统一写入 cgroup.procs（回退 tasks），
	// 防止前序控制器已绑定进程导致后续写入失败时真实 cgroup v1 的 os.Remove 返回 EBUSY 泄露。
	if pid > 0 {
		for i, groupDir := range groupDirs {
			if err := writePIDFile(groupDir, pid, true); err != nil {
				return fmt.Errorf("attach pid %d to v1 %s group %s: %w", pid, plans[i].controller, groupDir, err)
			}
		}
	}

	return nil
}

// ensureGroupDir 在调用 os.MkdirAll 前探测目录是否已存在，仅当本次调用真正创建了目录时返回 created=true。
func ensureGroupDir(groupDir string) (created bool, err error) {
	info, statErr := os.Stat(groupDir)
	if statErr == nil {
		if !info.IsDir() {
			return false, fmt.Errorf("cgroup path %s exists and is not a directory", groupDir)
		}
		return false, nil
	}
	if !errors.Is(statErr, os.ErrNotExist) {
		return false, fmt.Errorf("stat cgroup dir %s: %w", groupDir, statErr)
	}
	if err := os.MkdirAll(groupDir, 0o755); err != nil {
		return false, fmt.Errorf("create cgroup dir %s: %w", groupDir, err)
	}
	return true, nil
}

// rollbackCreatedDirs 按创建逆序清理本次 Apply 新建的目录，避免误删预先存在的容器 cgroup。
func rollbackCreatedDirs(dirs []string) error {
	var errs []error
	for i := len(dirs) - 1; i >= 0; i-- {
		if err := removeCgroupDir(dirs[i]); err != nil {
			errs = append(errs, fmt.Errorf("rollback %s: %w", dirs[i], err))
		}
	}
	return errors.Join(errs...)
}

// findV1ControllerDir 在 baseRoot 下按优先级查找控制器目录：
// 1. 精确目录名或同名符号链接（如 cpu、memory、pids）；
// 2. 逗号分隔的合并挂载目录（如 Linux 3.10 常见的 cpu,cpuacct）；
// 3. 符号链接目标 basename 按逗号拆分后命中控制器名（防止自定义别名链接）。
// 通过逗号切分做精确 token 匹配，避免将 cpuset 误判为 cpu；并用 os.Stat 过滤悬空链接与非目录项。
func (m *FSGroupManager) findV1ControllerDir(controller string) (string, error) {
	entries, err := os.ReadDir(m.baseRoot)
	if err != nil {
		return "", err
	}

	var mergedMatch string
	var symlinkMatch string
	for _, entry := range entries {
		name := entry.Name()
		candidate := filepath.Join(m.baseRoot, name)
		info, statErr := os.Stat(candidate)
		if statErr != nil || !info.IsDir() {
			continue
		}
		if name == controller {
			return candidate, nil
		}
		if mergedMatch == "" && hasControllerToken(name, controller) {
			mergedMatch = candidate
			continue
		}
		if symlinkMatch == "" && entry.Type()&os.ModeSymlink != 0 {
			target, linkErr := os.Readlink(candidate)
			if linkErr == nil && hasControllerToken(filepath.Base(target), controller) {
				symlinkMatch = candidate
			}
		}
	}

	if mergedMatch != "" {
		return mergedMatch, nil
	}
	return symlinkMatch, nil
}

func hasControllerToken(name, controller string) bool {
	for _, token := range strings.Split(name, ",") {
		if token == controller {
			return true
		}
	}
	return false
}

// enableSubtreeControl 尽力向已存在的 cgroup.subtree_control 写入 "+cpu +memory +pids"：
// 使用 O_WRONLY（不带 O_CREATE）避免在模拟临时目录中凭空创建文件；
// 若批量写入失败（如宿主机某控制器不可委派或测试环境只读），记录告警并回退逐项尝试，不阻断 Apply。
func enableSubtreeControl(path string) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_TRUNC, 0)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			log.Printf("[WARN] cgroup v2: cannot open %s for delegation: %v", path, err)
		}
		return
	}
	_, writeErr := f.WriteString(subtreeControlTokens)
	closeErr := f.Close()
	if writeErr == nil && closeErr == nil {
		return
	}
	if writeErr != nil {
		log.Printf("[WARN] cgroup v2: write %q to %s failed: %v; trying individual controllers", subtreeControlTokens, path, writeErr)
	}
	for _, token := range subtreeControlList {
		tf, openErr := os.OpenFile(path, os.O_WRONLY, 0)
		if openErr != nil {
			return
		}
		_, _ = tf.WriteString(token)
		_ = tf.Close()
	}
}

// writePIDFile 优先写入 cgroup.procs（按进程组 TGID 迁移整个进程）；
// 当 allowTasksFallback=true（cgroup v1）且遇到极老内核缺失 cgroup.procs 等失败并存在 tasks 文件时，回退写入 tasks。
func writePIDFile(groupDir string, pid int, allowTasksFallback bool) error {
	pidBytes := []byte(strconv.Itoa(pid))
	procsPath := filepath.Join(groupDir, "cgroup.procs")
	procsErr := os.WriteFile(procsPath, pidBytes, 0o644)
	if procsErr == nil || !allowTasksFallback {
		return procsErr
	}

	tasksPath := filepath.Join(groupDir, "tasks")
	tf, openErr := os.OpenFile(tasksPath, os.O_WRONLY|os.O_TRUNC, 0)
	if openErr != nil {
		return procsErr
	}
	_, writeErr := tf.Write(pidBytes)
	closeErr := tf.Close()
	if writeErr != nil {
		return procsErr
	}
	if closeErr != nil {
		return procsErr
	}
	return nil
}

// removeCgroupDir 优先直接调用 os.Remove 满足真实 cgroupfs 只能 rmdir 的内核语义；
// 若在非 cgroupfs 文件系统（如 t.TempDir() 单测目录）返回 ENOTEMPTY/EEXIST，
// 仅按白名单清理本模块创建的常规控制文件后重试 os.Remove，绝不盲目 RemoveAll 未知子目录。
func removeCgroupDir(dir string) error {
	err := os.Remove(dir)
	if err == nil || errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if (errors.Is(err, syscall.ENOTEMPTY) || errors.Is(err, syscall.EEXIST)) && !isCgroupFS(dir) {
		entries, readErr := os.ReadDir(dir)
		if readErr != nil {
			return err
		}
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			if _, ok := knownControlFiles[entry.Name()]; !ok {
				continue
			}
			if rmErr := os.Remove(filepath.Join(dir, entry.Name())); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				return rmErr
			}
		}
		err = os.Remove(dir)
		if err == nil || errors.Is(err, os.ErrNotExist) {
			return nil
		}
	}
	return err
}

func isCgroupFS(path string) bool {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(path, &stat); err != nil {
		return false
	}
	return stat.Type == cgroupSuperMagic || stat.Type == cgroup2SuperMagic
}

func validateGroupPrefix(prefix string) error {
	if strings.ContainsRune(prefix, '\x00') || strings.Contains(prefix, "\\") {
		return fmt.Errorf("invalid cgroup prefix %q", prefix)
	}
	if strings.HasPrefix(prefix, "/") {
		return fmt.Errorf("cgroup prefix must be relative: %q", prefix)
	}
	for _, seg := range strings.Split(prefix, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("invalid segment in cgroup prefix %q", prefix)
		}
	}
	return nil
}

func validateContainerID(containerID string) error {
	if strings.TrimSpace(containerID) == "" {
		return fmt.Errorf("containerID must not be empty")
	}
	if strings.TrimSpace(containerID) != containerID {
		return fmt.Errorf("containerID must not have leading or trailing whitespace: %q", containerID)
	}
	if containerID == "." || strings.Contains(containerID, "..") {
		return fmt.Errorf("containerID path traversal rejected: %q", containerID)
	}
	if strings.ContainsAny(containerID, "/\\\x00") {
		return fmt.Errorf("containerID contains forbidden separator: %q", containerID)
	}
	return nil
}

func validateApplyArgs(pid int, limits domain.ResourceSpec, pidsMax int64) (cpuQuota, memBytes int64, err error) {
	if pid < 0 {
		return 0, 0, fmt.Errorf("pid must be non-negative, got %d", pid)
	}
	if limits.CPUMillis < 0 {
		return 0, 0, fmt.Errorf("CPUMillis must be non-negative, got %d", limits.CPUMillis)
	}
	if limits.MemoryMB < 0 {
		return 0, 0, fmt.Errorf("MemoryMB must be non-negative, got %d", limits.MemoryMB)
	}
	if limits.DiskMB < 0 {
		return 0, 0, fmt.Errorf("DiskMB must be non-negative, got %d", limits.DiskMB)
	}
	if pidsMax < 0 {
		return 0, 0, fmt.Errorf("pidsMax must be non-negative, got %d", pidsMax)
	}
	if limits.CPUMillis > math.MaxInt64/cpuQuotaMultiplier {
		return 0, 0, fmt.Errorf("CPUMillis %d overflows int64 quota", limits.CPUMillis)
	}
	if limits.MemoryMB > math.MaxInt64/bytesPerMB {
		return 0, 0, fmt.Errorf("MemoryMB %d overflows int64 bytes", limits.MemoryMB)
	}
	return limits.CPUMillis * cpuQuotaMultiplier, limits.MemoryMB * bytesPerMB, nil
}

// ensureDirectChild 双重校验目标目录确为 parentDir 的直接子项，阻断任何路径穿越越界操作。
func ensureDirectChild(parentDir, groupDir string) error {
	absParent, err := filepath.Abs(parentDir)
	if err != nil {
		return fmt.Errorf("resolve parent cgroup dir %s: %w", parentDir, err)
	}
	absGroup, err := filepath.Abs(groupDir)
	if err != nil {
		return fmt.Errorf("resolve container cgroup dir %s: %w", groupDir, err)
	}
	rel, err := filepath.Rel(absParent, absGroup)
	if err != nil {
		return fmt.Errorf("check relative cgroup path: %w", err)
	}
	if rel == "." || rel == ".." || strings.ContainsRune(rel, filepath.Separator) {
		return fmt.Errorf("cgroup path %s escapes parent %s", absGroup, absParent)
	}
	return nil
}
