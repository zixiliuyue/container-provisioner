//go:build linux

package linux

import (
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

// ProcessSecurityConfig 保存已解析完成的容器进程级安全加固参数，
// 供容器自举（RunContainerInit）与命名空间 Exec（RunContainerExec）在 execve 前统一落地。
type ProcessSecurityConfig struct {
	SeccompProfile  string
	ReadOnlyRootfs  bool
	NoNewPrivs      bool
	UID             int
	GID             int
	HasUser         bool
	CapsMask        uint64
	AmbientCapsMask uint64
}

// ResolveProcessSecurity 将容器安全配置与镜像 Config.User 合并为可执行的数值化安全配置。
// 任何非法用户、越界/高危能力或违背 seccomp/no_new_privs 约束的组合均标记为 ErrPermanent。
func ResolveProcessSecurity(sec *domain.SecuritySpec, ociUser string) (ProcessSecurityConfig, error) {
	eff := domain.EffectiveSecurity(sec)
	if eff.SeccompProfile != domain.SeccompDefault && eff.SeccompProfile != domain.SeccompUnconfined {
		return ProcessSecurityConfig{}, domain.MarkPermanent(
			fmt.Errorf("security.seccomp_profile %q must be %q or %q", eff.SeccompProfile, domain.SeccompDefault, domain.SeccompUnconfined),
		)
	}
	noNewPrivs := eff.NoNewPrivs == nil || *eff.NoNewPrivs
	if eff.SeccompProfile == domain.SeccompDefault && !noNewPrivs {
		return ProcessSecurityConfig{}, domain.MarkPermanent(
			fmt.Errorf("security.seccomp_profile %q requires no_new_privs=true", domain.SeccompDefault),
		)
	}

	userSpec := eff.User
	if userSpec == "" {
		userSpec = strings.TrimSpace(ociUser)
	}
	uid, gid, hasUser, err := domain.ParseNumericUser(userSpec)
	if err != nil {
		return ProcessSecurityConfig{}, domain.MarkPermanent(err)
	}

	// 将最终生效的 userSpec 写回副本再计算能力掩码，
	// 防止 sec.User 为空但镜像 ociUser 为非 root（如 "1000"）时误授予 root 默认能力集。
	effForCaps := eff
	effForCaps.User = userSpec
	capsMask, err := domain.EffectiveCapabilities(&effForCaps)
	if err != nil {
		return ProcessSecurityConfig{}, domain.MarkPermanent(err)
	}

	var ambientMask uint64
	if uid > 0 {
		// 非 root 用户仅在显式 CapAdd 且经 Setuid 后保留时通过 ambient capability 跨 execve 生效。
		ambientMask = capsMask
	}

	return ProcessSecurityConfig{
		SeccompProfile:  eff.SeccompProfile,
		ReadOnlyRootfs:  eff.ReadOnlyRootfs,
		NoNewPrivs:      noNewPrivs,
		UID:             uid,
		GID:             gid,
		HasUser:         hasUser,
		CapsMask:        capsMask,
		AmbientCapsMask: ambientMask,
	}, nil
}

// CheckEffectiveCapabilities 通过 capget(LINUX_CAPABILITY_VERSION_3) 实时校验当前线程的有效能力位，
// 任一必需位缺失或超出 uint64 范围时返回 ErrPermanent。
func CheckEffectiveCapabilities(requiredBits ...uint) error {
	if len(requiredBits) == 0 {
		return nil
	}
	hdr := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
	var data [2]unix.CapUserData
	if err := unix.Capget(&hdr, &data[0]); err != nil {
		return domain.MarkPermanent(fmt.Errorf("capget effective capabilities: %w", err))
	}
	return verifyEffectiveBits(data, requiredBits...)
}

func verifyEffectiveBits(data [2]unix.CapUserData, requiredBits ...uint) error {
	for _, bit := range requiredBits {
		if bit >= 64 {
			return domain.MarkPermanent(fmt.Errorf("capability bit %d out of range [0, 63]", bit))
		}
		word := bit / 32
		mask := uint32(1) << (bit % 32)
		if data[word].Effective&mask == 0 {
			return domain.MarkPermanent(fmt.Errorf("missing required effective capability bit %d", bit))
		}
	}
	return nil
}

// securitySyscalls 聚合降权链依赖的系统调用入口，便于单测在不修改宿主进程权限的情况下验证严格执行顺序。
type securitySyscalls struct {
	capget         func(hdr *unix.CapUserHeader, data *[2]unix.CapUserData) error
	capLastCap     func() int
	prctl          func(option int, arg2, arg3, arg4, arg5 uintptr) error
	capset         func(hdr *unix.CapUserHeader, data *[2]unix.CapUserData) error
	setgroups      func(gids []int) error
	setgid         func(gid int) error
	setuid         func(uid int) error
	installSeccomp func(prog *unix.SockFprog) error
}

func realSecuritySyscalls() securitySyscalls {
	return securitySyscalls{
		capget: func(hdr *unix.CapUserHeader, data *[2]unix.CapUserData) error {
			return unix.Capget(hdr, &data[0])
		},
		capLastCap: readCapLastCap,
		prctl: func(option int, arg2, arg3, arg4, arg5 uintptr) error {
			return unix.Prctl(option, arg2, arg3, arg4, arg5)
		},
		capset: func(hdr *unix.CapUserHeader, data *[2]unix.CapUserData) error {
			return unix.Capset(hdr, &data[0])
		},
		setgroups: syscall.Setgroups,
		setgid:    syscall.Setgid,
		setuid:    syscall.Setuid,
		installSeccomp: func(prog *unix.SockFprog) error {
			// 直接在 syscall.Syscall6 参数表达式内转换 uintptr(unsafe.Pointer(prog))，
			// 满足 Go unsafe.Pointer 规则 (4)，防止经间接闭包传递栈地址时发生栈移动导致内核读取悬空指针。
			_, _, errno := syscall.Syscall6(
				unix.SYS_PRCTL,
				unix.PR_SET_SECCOMP,
				unix.SECCOMP_MODE_FILTER,
				uintptr(unsafe.Pointer(prog)),
				0,
				0,
				0,
			)
			if errno != 0 {
				return errno
			}
			return nil
		},
	}
}

// ApplyProcessSecurity 按不可逆严格顺序落地容器最小权限降权链；调用方必须已锁定当前 OS 线程（runtime.LockOSThread）。
// 顺序说明：
//  1. 变更前用 capget 预检必需特权（CAP_SETPCAP / CAP_SETUID / CAP_SETGID），避免半途失败；
//  2. euid==0 时先执行 PR_CAPBSET_DROP 裁剪 bounding set；
//  3. 切向非 root 且需要 ambient capability 时，先 PR_SET_KEEPCAPS=1 并保留 SETUID/SETGID 供下一步切身份；
//  4. 执行 Setgroups(nil) -> Setgid -> Setuid；
//  5. 执行最终 capset（root 清空 Inheritable；non-root 仅保留 AmbientCapsMask 并逐位 PR_CAP_AMBIENT_RAISE）；
//  6. 开启 PR_SET_NO_NEW_PRIVS；
//  7. 安装 default seccomp-BPF 过滤器。
func ApplyProcessSecurity(cfg ProcessSecurityConfig) error {
	return applyProcessSecurity(cfg, realSecuritySyscalls())
}

func applyProcessSecurity(cfg ProcessSecurityConfig, ops securitySyscalls) error {
	// Fail-closed：零值空字符串或未知策略一律拒绝，防止误传零值结构体时静默跳过 seccomp。
	switch cfg.SeccompProfile {
	case domain.SeccompDefault:
		if !cfg.NoNewPrivs {
			return domain.MarkPermanent(fmt.Errorf("seccomp profile %q requires no_new_privs=true", domain.SeccompDefault))
		}
	case domain.SeccompUnconfined:
	default:
		return domain.MarkPermanent(fmt.Errorf("unsupported seccomp profile %q", cfg.SeccompProfile))
	}

	lastCap := ops.capLastCap()
	keepBnd := cfg.CapsMask
	if cfg.UID > 0 {
		// 非 root 进程最终仅通过 AmbientCapsMask 保留权限，bounding set 与其严格对齐。
		keepBnd = cfg.AmbientCapsMask
	}
	needDropBnd := false
	for bit := 0; bit <= lastCap; bit++ {
		if bit >= 64 || (keepBnd&(uint64(1)<<uint(bit))) == 0 {
			needDropBnd = true
			break
		}
	}
	needSwitchUser := cfg.HasUser || cfg.UID != 0 || cfg.GID != 0
	needKeepCaps := cfg.UID > 0 && cfg.AmbientCapsMask != 0

	var required []uint
	if needDropBnd || needKeepCaps {
		// PR_CAPBSET_DROP 以及向 Inheritable 添加能力位均要求 Effective 持有 CAP_SETPCAP。
		required = append(required, unix.CAP_SETPCAP)
	}
	if needSwitchUser {
		required = append(required, unix.CAP_SETGID, unix.CAP_SETUID)
	}
	if len(required) > 0 {
		hdr := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
		var current [2]unix.CapUserData
		if err := ops.capget(&hdr, &current); err != nil {
			return domain.MarkPermanent(fmt.Errorf("capget before privilege drop: %w", err))
		}
		if err := verifyEffectiveBits(current, required...); err != nil {
			return err
		}
	}

	// 第 1 步：在调用方 Effective 仍持 CAP_SETPCAP 时裁剪 bounding set（须在 Setuid/最终 capset 之前执行）；
	// 注意 PR_CAPBSET_DROP 检查的是 Effective 而非 bounding，因此循环内从 bounding 移除 CAP_SETPCAP 后仍可继续裁剪后续位。
	if needDropBnd {
		for bit := 0; bit <= lastCap; bit++ {
			if bit < 64 && (keepBnd&(uint64(1)<<uint(bit))) != 0 {
				continue
			}
			if err := ops.prctl(unix.PR_CAPBSET_DROP, uintptr(bit), 0, 0, 0); err != nil {
				return domain.MarkPermanent(fmt.Errorf("prctl PR_CAPBSET_DROP bit %d: %w", bit, err))
			}
		}
	}

	// 第 2 步：切至非 root 且需保留 ambient capability 时，必须在 Setuid 前开启 KEEPCAPS 并写入预备能力集。
	// Effective/Permitted 需暂留 CAP_SETUID/CAP_SETGID 以便第 3 步 Setgroups/Setgid/Setuid 成功，第 4 步再立即收回。
	if needKeepCaps {
		if err := ops.prctl(unix.PR_SET_KEEPCAPS, 1, 0, 0, 0); err != nil {
			return domain.MarkPermanent(fmt.Errorf("prctl PR_SET_KEEPCAPS=1: %w", err))
		}
		preMask := cfg.AmbientCapsMask | (uint64(1) << unix.CAP_SETUID) | (uint64(1) << unix.CAP_SETGID)
		hdr := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
		preData := capDataFromMasks(preMask, preMask, cfg.AmbientCapsMask)
		if err := ops.capset(&hdr, &preData); err != nil {
			return domain.MarkPermanent(fmt.Errorf("pre-setuid capset: %w", err))
		}
	}

	// 第 3 步：严格按 Setgroups(nil) -> Setgid -> Setuid 顺序切换身份，避免提前降权导致后续调用 EPERM。
	if needSwitchUser {
		if err := ops.setgroups(nil); err != nil {
			return domain.MarkPermanent(fmt.Errorf("setgroups(nil): %w", err))
		}
		if err := ops.setgid(cfg.GID); err != nil {
			return domain.MarkPermanent(fmt.Errorf("setgid(%d): %w", cfg.GID, err))
		}
		if err := ops.setuid(cfg.UID); err != nil {
			return domain.MarkPermanent(fmt.Errorf("setuid(%d): %w", cfg.UID, err))
		}
	}

	// 第 4 步：落地最终能力集。root 保持 Inheritable=0；非 root 仅保留 AmbientCapsMask 并逐位 raise ambient。
	hdr := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
	var finalData [2]unix.CapUserData
	if cfg.UID == 0 {
		finalData = capDataFromMasks(cfg.CapsMask, cfg.CapsMask, 0)
	} else {
		finalData = capDataFromMasks(cfg.AmbientCapsMask, cfg.AmbientCapsMask, cfg.AmbientCapsMask)
	}
	if err := ops.capset(&hdr, &finalData); err != nil {
		return domain.MarkPermanent(fmt.Errorf("final capset: %w", err))
	}
	if needKeepCaps {
		// 身份与最终能力已收敛，及时关闭 KEEPCAPS 减少残留标志位。
		if err := ops.prctl(unix.PR_SET_KEEPCAPS, 0, 0, 0, 0); err != nil {
			return domain.MarkPermanent(fmt.Errorf("prctl PR_SET_KEEPCAPS=0: %w", err))
		}
		for bit := uint(0); bit < 64; bit++ {
			if cfg.AmbientCapsMask&(uint64(1)<<bit) == 0 {
				continue
			}
			if err := ops.prctl(unix.PR_CAP_AMBIENT, unix.PR_CAP_AMBIENT_RAISE, uintptr(bit), 0, 0); err != nil {
				return domain.MarkPermanent(fmt.Errorf("prctl PR_CAP_AMBIENT_RAISE bit %d: %w", bit, err))
			}
		}
	}

	// 第 5 步：禁止子进程通过 setuid/file capability 获取更高权限，也是加载非特权 seccomp 的前提。
	if cfg.NoNewPrivs {
		if err := ops.prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
			return domain.MarkPermanent(fmt.Errorf("prctl PR_SET_NO_NEW_PRIVS: %w", err))
		}
	}

	// 第 6 步：所有特权初始化完成后再安装默认 seccomp 白名单过滤器。
	if cfg.SeccompProfile == domain.SeccompDefault {
		insns, err := BuildDefaultSeccompFilter()
		if err != nil {
			return domain.MarkPermanent(fmt.Errorf("build default seccomp filter: %w", err))
		}
		prog := unix.SockFprog{
			Len:    uint16(len(insns)),
			Filter: &insns[0],
		}
		err = ops.installSeccomp(&prog)
		// 显式保活 BPF 指令数组与 prog 头，确保 Syscall6 返回前底层数组不会被 GC 回收。
		runtime.KeepAlive(insns)
		runtime.KeepAlive(&prog)
		if err != nil {
			return domain.MarkPermanent(fmt.Errorf("prctl PR_SET_SECCOMP: %w", err))
		}
	}

	return nil
}

func capDataFromMasks(effective, permitted, inheritable uint64) [2]unix.CapUserData {
	return [2]unix.CapUserData{
		{
			Effective:   uint32(effective),
			Permitted:   uint32(permitted),
			Inheritable: uint32(inheritable),
		},
		{
			Effective:   uint32(effective >> 32),
			Permitted:   uint32(permitted >> 32),
			Inheritable: uint32(inheritable >> 32),
		},
	}
}

func readCapLastCap() int {
	raw, err := os.ReadFile("/proc/sys/kernel/cap_last_cap")
	if err != nil {
		return unix.CAP_LAST_CAP
	}
	v, err := strconv.Atoi(strings.TrimSpace(string(raw)))
	if err != nil || v < 0 {
		return unix.CAP_LAST_CAP
	}
	return v
}
