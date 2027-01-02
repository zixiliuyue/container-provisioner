//go:build linux

package linux

import (
	"errors"
	"strings"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

const (
	testAuditArchI386     uint32 = 0x40000003
	testX32SyscallBit     uint32 = 0x40000000
	testSeccompRetKill    uint32 = 0x80000000
	testSeccompRetErrno   uint32 = 0x00050000
	testSeccompRetAllow   uint32 = 0x7fff0000
	testSeccompInvalidRet uint32 = 0xdeadbeef
)

// EvalSeccompFilterForTest 在纯 Go 环境下解释执行 cBPF seccomp 程序，
// 用于在无 root 权限且不修改宿主进程状态的前提下验证生成字节码的真实判定行为。
func EvalSeccompFilterForTest(insns []unix.SockFilter, arch uint32, nr uint32) uint32 {
	if len(insns) == 0 {
		return testSeccompInvalidRet
	}
	var acc uint32
	for pc := 0; pc >= 0 && pc < len(insns); {
		ins := insns[pc]
		switch ins.Code {
		case unix.BPF_LD | unix.BPF_W | unix.BPF_ABS:
			switch ins.K {
			case 0:
				acc = nr
			case 4:
				acc = arch
			default:
				return testSeccompInvalidRet
			}
			pc++
		case unix.BPF_JMP | unix.BPF_JEQ | unix.BPF_K:
			if acc == ins.K {
				pc += 1 + int(ins.Jt)
			} else {
				pc += 1 + int(ins.Jf)
			}
		case unix.BPF_JMP | unix.BPF_JGE | unix.BPF_K:
			if acc >= ins.K {
				pc += 1 + int(ins.Jt)
			} else {
				pc += 1 + int(ins.Jf)
			}
		case unix.BPF_JMP | unix.BPF_JSET | unix.BPF_K:
			if acc&ins.K != 0 {
				pc += 1 + int(ins.Jt)
			} else {
				pc += 1 + int(ins.Jf)
			}
		case unix.BPF_JMP | unix.BPF_JA | unix.BPF_K:
			pc += 1 + int(ins.K)
		case unix.BPF_RET | unix.BPF_K:
			return ins.K
		default:
			return testSeccompInvalidRet
		}
	}
	return testSeccompInvalidRet
}

// validateSeccompProgramBounds 校验 BPF 跳转偏移不会越界且程序以 RET 结束，符合内核 BPF verifier 基本约束。
func validateSeccompProgramBounds(t *testing.T, insns []unix.SockFilter) {
	t.Helper()
	if len(insns) == 0 {
		t.Fatalf("expected non-empty seccomp BPF program")
	}
	if len(insns) > 4096 {
		t.Fatalf("seccomp BPF program exceeds Linux BPF_MAXINSNS (4096): got %d", len(insns))
	}
	last := insns[len(insns)-1]
	if last.Code != (unix.BPF_RET | unix.BPF_K) {
		t.Fatalf("expected last instruction to be BPF_RET|BPF_K, got code=0x%x", last.Code)
	}
	for i, ins := range insns {
		class := ins.Code & 0x07
		if class != unix.BPF_JMP {
			continue
		}
		if ins.Code == (unix.BPF_JMP | unix.BPF_JA | unix.BPF_K) {
			target := i + 1 + int(ins.K)
			if target >= len(insns) {
				t.Fatalf("ins[%d] JA target %d out of bounds (len=%d)", i, target, len(insns))
			}
			continue
		}
		jtTarget := i + 1 + int(ins.Jt)
		jfTarget := i + 1 + int(ins.Jf)
		if jtTarget >= len(insns) {
			t.Fatalf("ins[%d] Jt target %d out of bounds (len=%d)", i, jtTarget, len(insns))
		}
		if jfTarget >= len(insns) {
			t.Fatalf("ins[%d] Jf target %d out of bounds (len=%d)", i, jfTarget, len(insns))
		}
	}
}

func TestBuildDefaultSeccompFilterBytecode(t *testing.T) {
	insns, err := BuildDefaultSeccompFilter()
	if err != nil {
		t.Fatalf("BuildDefaultSeccompFilter failed: %v", err)
	}
	validateSeccompProgramBounds(t, insns)

	wantEPERM := testSeccompRetErrno | uint32(unix.EPERM)

	// 错误架构必须直接触发 SECCOMP_RET_KILL_PROCESS，避免跨 ABI 系统调用号混淆逃逸。
	wrongArches := []uint32{testAuditArchI386}
	if seccompAuditArch == unix.AUDIT_ARCH_X86_64 {
		wrongArches = append(wrongArches, unix.AUDIT_ARCH_AARCH64)
	} else {
		wrongArches = append(wrongArches, unix.AUDIT_ARCH_X86_64)
	}
	for _, badArch := range wrongArches {
		if got := EvalSeccompFilterForTest(insns, badArch, uint32(unix.SYS_READ)); got != testSeccompRetKill {
			t.Fatalf("wrong arch 0x%x: got 0x%x, want SECCOMP_RET_KILL_PROCESS (0x%x)", badArch, got, testSeccompRetKill)
		}
	}

	// x32 ABI 系统调用（>= 0x40000000）以及异常负值高位号码一律拒绝并返回 EPERM。
	for _, badNR := range []uint32{
		testX32SyscallBit,
		testX32SyscallBit | uint32(unix.SYS_READ),
		testX32SyscallBit | uint32(unix.SYS_EXIT_GROUP),
		0xffffffff,
	} {
		if got := EvalSeccompFilterForTest(insns, seccompAuditArch, badNR); got != wantEPERM {
			t.Fatalf("x32/high nr 0x%x: got 0x%x, want EPERM (0x%x)", badNR, got, wantEPERM)
		}
	}

	// 覆盖 Go 1.22 runtime、BusyBox、文件/网络/信号/时钟等核心系统调用（amd64 与 arm64 共用常量）。
	allowed := []uint32{
		uint32(unix.SYS_READ),
		uint32(unix.SYS_WRITE),
		uint32(unix.SYS_OPENAT),
		uint32(unix.SYS_CLOSE),
		uint32(unix.SYS_FSTAT),
		uint32(unix.SYS_MMAP),
		uint32(unix.SYS_MPROTECT),
		uint32(unix.SYS_MUNMAP),
		uint32(unix.SYS_MADVISE),
		uint32(unix.SYS_BRK),
		uint32(unix.SYS_CLONE),
		uint32(unix.SYS_CLONE3),
		uint32(unix.SYS_WAIT4),
		uint32(unix.SYS_WAITID),
		uint32(unix.SYS_FUTEX),
		uint32(unix.SYS_EPOLL_CREATE1),
		uint32(unix.SYS_EPOLL_CTL),
		uint32(unix.SYS_EPOLL_PWAIT),
		uint32(unix.SYS_SOCKET),
		uint32(unix.SYS_SOCKETPAIR),
		uint32(unix.SYS_BIND),
		uint32(unix.SYS_LISTEN),
		uint32(unix.SYS_ACCEPT4),
		uint32(unix.SYS_CONNECT),
		uint32(unix.SYS_GETSOCKOPT),
		uint32(unix.SYS_SETSOCKOPT),
		uint32(unix.SYS_GETPEERNAME),
		uint32(unix.SYS_GETSOCKNAME),
		uint32(unix.SYS_SHUTDOWN),
		uint32(unix.SYS_SENDTO),
		uint32(unix.SYS_RECVFROM),
		uint32(unix.SYS_SENDMSG),
		uint32(unix.SYS_RECVMSG),
		uint32(unix.SYS_EXECVE),
		uint32(unix.SYS_EXIT_GROUP),
		uint32(unix.SYS_GETRANDOM),
		uint32(unix.SYS_CLOCK_GETTIME),
		uint32(unix.SYS_CLOCK_NANOSLEEP),
		uint32(unix.SYS_NANOSLEEP),
		uint32(unix.SYS_PRCTL),
		uint32(unix.SYS_RSEQ),
		uint32(unix.SYS_GETDENTS64),
		uint32(unix.SYS_STATX),
		uint32(unix.SYS_FACCESSAT2),
		uint32(unix.SYS_PIPE2),
		uint32(unix.SYS_DUP3),
		uint32(unix.SYS_PREAD64),
		uint32(unix.SYS_PWRITE64),
		uint32(unix.SYS_FCNTL),
		uint32(unix.SYS_FLOCK),
		uint32(unix.SYS_FSYNC),
		uint32(unix.SYS_FDATASYNC),
		uint32(unix.SYS_FTRUNCATE),
		uint32(unix.SYS_CHDIR),
		uint32(unix.SYS_GETCWD),
		uint32(unix.SYS_UNAME),
		uint32(unix.SYS_GETUID),
		uint32(unix.SYS_GETEUID),
		uint32(unix.SYS_GETGID),
		uint32(unix.SYS_GETEGID),
		uint32(unix.SYS_GETPID),
		uint32(unix.SYS_GETPPID),
		uint32(unix.SYS_GETTID),
		uint32(unix.SYS_SETSID),
		uint32(unix.SYS_SETPGID),
		uint32(unix.SYS_SIGALTSTACK),
		uint32(unix.SYS_RT_SIGPROCMASK),
		uint32(unix.SYS_RT_SIGACTION),
		uint32(unix.SYS_RT_SIGRETURN),
		uint32(unix.SYS_TGKILL),
		uint32(unix.SYS_TKILL),
		uint32(unix.SYS_EVENTFD2),
		uint32(unix.SYS_MEMFD_CREATE),
		uint32(unix.SYS_READLINKAT),
		uint32(unix.SYS_MKDIRAT),
		uint32(unix.SYS_UNLINKAT),
		uint32(unix.SYS_RENAMEAT2),
		uint32(unix.SYS_SYMLINKAT),
		uint32(unix.SYS_LINKAT),
		uint32(unix.SYS_FCHMODAT),
		uint32(unix.SYS_FCHOWNAT),
		uint32(unix.SYS_UTIMENSAT),
		uint32(unix.SYS_LSEEK),
		uint32(unix.SYS_IOCTL),
		uint32(unix.SYS_PPOLL),
	}
	if seccompAuditArch == unix.AUDIT_ARCH_X86_64 {
		// 使用数值校验 amd64 独有旧式系统调用（SYS_POLL=7、SYS_ARCH_PRCTL=158、SYS_EPOLL_WAIT=232、SYS_NEWFSTATAT=262），
		// 以保证同一份测试源码在 GOARCH=arm64 下也能直接编译通过。
		allowed = append(allowed, 7, 158, 232, 262)
	}
	if seccompAuditArch == unix.AUDIT_ARCH_AARCH64 {
		// arm64 独有 SYS_FSTATAT=79（替代 amd64 的 SYS_NEWFSTATAT）。
		allowed = append(allowed, 79)
	}
	for _, nr := range allowed {
		if got := EvalSeccompFilterForTest(insns, seccompAuditArch, nr); got != testSeccompRetAllow {
			t.Fatalf("expected syscall nr=%d to be allowed, got 0x%x (want 0x%x)", nr, got, testSeccompRetAllow)
		}
	}

	// 高危逃逸/内核态系统调用必须在白名单之外并返回 EPERM。
	blocked := []uint32{
		uint32(unix.SYS_PTRACE),
		uint32(unix.SYS_MOUNT),
		uint32(unix.SYS_UMOUNT2),
		uint32(unix.SYS_PIVOT_ROOT),
		uint32(unix.SYS_UNSHARE),
		uint32(unix.SYS_SETNS),
		uint32(unix.SYS_BPF),
		uint32(unix.SYS_KEXEC_LOAD),
		uint32(unix.SYS_INIT_MODULE),
		uint32(unix.SYS_PERF_EVENT_OPEN),
		uint32(unix.SYS_REBOOT),
		uint32(unix.SYS_USERFAULTFD),
		uint32(unix.SYS_KEYCTL),
		uint32(unix.SYS_FINIT_MODULE),
		uint32(unix.SYS_DELETE_MODULE),
		uint32(unix.SYS_MKNODAT),
		uint32(unix.SYS_IO_URING_SETUP),
		uint32(unix.SYS_SWAPON),
		uint32(unix.SYS_SWAPOFF),
		uint32(unix.SYS_ADD_KEY),
		uint32(unix.SYS_REQUEST_KEY),
	}
	for _, nr := range blocked {
		if got := EvalSeccompFilterForTest(insns, seccompAuditArch, nr); got != wantEPERM {
			t.Fatalf("expected dangerous syscall nr=%d to be blocked with EPERM (0x%x), got 0x%x", nr, wantEPERM, got)
		}
	}
}

func TestCompileSeccompWhitelistChunksBeyond255(t *testing.T) {
	// 构造 300 个乱序且含重复项的系统调用号，验证分块逻辑不会发生 cBPF uint8 跳转偏移溢出。
	list := make([]uint32, 0, 305)
	for i := 299; i >= 0; i-- {
		list = append(list, uint32(i))
	}
	list = append(list, 0, 10, 255, 299)

	insns, err := compileSeccompWhitelist(seccompAuditArch, list)
	if err != nil {
		t.Fatalf("compileSeccompWhitelist failed: %v", err)
	}
	validateSeccompProgramBounds(t, insns)

	for nr := uint32(0); nr < 300; nr++ {
		if got := EvalSeccompFilterForTest(insns, seccompAuditArch, nr); got != testSeccompRetAllow {
			t.Fatalf("chunked whitelist nr=%d: got 0x%x, want ALLOW", nr, got)
		}
	}
	wantEPERM := testSeccompRetErrno | uint32(unix.EPERM)
	if got := EvalSeccompFilterForTest(insns, seccompAuditArch, 300); got != wantEPERM {
		t.Fatalf("chunked whitelist unlisted nr=300: got 0x%x, want EPERM", got)
	}
}

func TestResolveProcessSecuritySingleUIDDefaultsGIDAndAmbientCap(t *testing.T) {
	defaultSafeMask, err := domain.EffectiveCapabilities(nil)
	if err != nil {
		t.Fatalf("compute defaultSafeMask: %v", err)
	}
	netBindBit := uint64(1) << unix.CAP_NET_BIND_SERVICE

	t.Run("nil spec defaults to hardened root", func(t *testing.T) {
		cfg, err := ResolveProcessSecurity(nil, "")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.SeccompProfile != domain.SeccompDefault || !cfg.NoNewPrivs ||
			cfg.UID != 0 || cfg.GID != 0 || cfg.HasUser ||
			cfg.CapsMask != defaultSafeMask || cfg.AmbientCapsMask != 0 {
			t.Fatalf("unexpected config: %+v", cfg)
		}
	})

	t.Run("single numeric UID defaults GID to UID with zero caps", func(t *testing.T) {
		cfg, err := ResolveProcessSecurity(&domain.SecuritySpec{User: "1000"}, "")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.UID != 1000 || cfg.GID != 1000 || !cfg.HasUser ||
			cfg.CapsMask != 0 || cfg.AmbientCapsMask != 0 {
			t.Fatalf("unexpected config: %+v", cfg)
		}
	})

	t.Run("single numeric UID with NET_BIND_SERVICE sets matching ambient cap", func(t *testing.T) {
		cfg, err := ResolveProcessSecurity(&domain.SecuritySpec{
			User:   "1000",
			CapAdd: []string{"NET_BIND_SERVICE"},
		}, "")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.UID != 1000 || cfg.GID != 1000 || !cfg.HasUser ||
			cfg.CapsMask != netBindBit || cfg.AmbientCapsMask != netBindBit {
			t.Fatalf("unexpected config: %+v", cfg)
		}
	})

	t.Run("oci numeric user drives effective capabilities when spec.User is empty", func(t *testing.T) {
		cfg, err := ResolveProcessSecurity(&domain.SecuritySpec{
			CapAdd: []string{"NET_BIND_SERVICE"},
		}, "1000")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.UID != 1000 || cfg.GID != 1000 || !cfg.HasUser ||
			cfg.CapsMask != netBindBit || cfg.AmbientCapsMask != netBindBit {
			t.Fatalf("unexpected config: %+v", cfg)
		}
	})

	t.Run("non-numeric ociUser returns ErrPermanent", func(t *testing.T) {
		_, err := ResolveProcessSecurity(nil, "nobody")
		if !domain.IsPermanent(err) {
			t.Fatalf("expected ErrPermanent for non-numeric ociUser, got: %v", err)
		}
	})

	t.Run("default seccomp with no_new_privs false returns ErrPermanent", func(t *testing.T) {
		nnp := false
		_, err := ResolveProcessSecurity(&domain.SecuritySpec{
			SeccompProfile: domain.SeccompDefault,
			NoNewPrivs:     &nnp,
		}, "")
		if !domain.IsPermanent(err) {
			t.Fatalf("expected ErrPermanent for default seccomp without no_new_privs, got: %v", err)
		}
	})

	t.Run("explicit root uid 0:1000 keeps AmbientCapsMask zero", func(t *testing.T) {
		cfg, err := ResolveProcessSecurity(&domain.SecuritySpec{
			User:   "0:1000",
			CapAdd: []string{"NET_BIND_SERVICE"},
		}, "2000")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.UID != 0 || cfg.GID != 1000 || !cfg.HasUser ||
			cfg.CapsMask != defaultSafeMask || cfg.AmbientCapsMask != 0 {
			t.Fatalf("unexpected config: %+v", cfg)
		}
	})

	t.Run("read-only rootfs propagates to ProcessSecurityConfig", func(t *testing.T) {
		cfg, err := ResolveProcessSecurity(&domain.SecuritySpec{ReadOnlyRootfs: true}, "")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !cfg.ReadOnlyRootfs {
			t.Fatalf("expected ReadOnlyRootfs=true, got %+v", cfg)
		}
		cfgDefault, err := ResolveProcessSecurity(nil, "")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfgDefault.ReadOnlyRootfs {
			t.Fatalf("expected ReadOnlyRootfs=false for nil spec, got %+v", cfgDefault)
		}
	})
}

func TestApplyProcessSecuritySequenceNonRootWithAmbient(t *testing.T) {
	var events []string
	var preCapset, finalCapset [2]unix.CapUserData
	capsetCalls := 0
	netBindMask := uint64(1) << unix.CAP_NET_BIND_SERVICE
	fullCaps := [2]unix.CapUserData{
		{Effective: ^uint32(0), Permitted: ^uint32(0)},
		{Effective: ^uint32(0), Permitted: ^uint32(0)},
	}

	ops := securitySyscalls{
		capget: func(hdr *unix.CapUserHeader, data *[2]unix.CapUserData) error {
			events = append(events, "capget")
			*data = fullCaps
			return nil
		},
		capLastCap: func() int { return 3 },
		prctl: func(option int, arg2, arg3, arg4, arg5 uintptr) error {
			switch option {
			case unix.PR_CAPBSET_DROP:
				events = append(events, "drop_bnd")
			case unix.PR_SET_KEEPCAPS:
				if arg2 == 1 {
					events = append(events, "keepcaps_on")
				} else {
					events = append(events, "keepcaps_off")
				}
			case unix.PR_CAP_AMBIENT:
				if arg2 == unix.PR_CAP_AMBIENT_RAISE {
					events = append(events, "ambient_raise")
				}
			case unix.PR_SET_NO_NEW_PRIVS:
				events = append(events, "no_new_privs")
			case unix.PR_SET_SECCOMP:
				t.Fatalf("PR_SET_SECCOMP must go through installSeccomp, not prctl")
			}
			return nil
		},
		installSeccomp: func(prog *unix.SockFprog) error {
			if prog == nil || prog.Len == 0 || prog.Filter == nil {
				t.Fatalf("expected non-empty seccomp SockFprog, got %+v", prog)
			}
			events = append(events, "seccomp")
			return nil
		},
		capset: func(hdr *unix.CapUserHeader, data *[2]unix.CapUserData) error {
			capsetCalls++
			if capsetCalls == 1 {
				preCapset = *data
				events = append(events, "pre_capset")
			} else {
				finalCapset = *data
				events = append(events, "final_capset")
			}
			return nil
		},
		setgroups: func(gids []int) error {
			if len(gids) != 0 {
				t.Fatalf("expected empty supplementary groups, got %v", gids)
			}
			events = append(events, "setgroups")
			return nil
		},
		setgid: func(gid int) error {
			if gid != 1000 {
				t.Fatalf("expected gid=1000, got %d", gid)
			}
			events = append(events, "setgid")
			return nil
		},
		setuid: func(uid int) error {
			if uid != 1000 {
				t.Fatalf("expected uid=1000, got %d", uid)
			}
			events = append(events, "setuid")
			return nil
		},
	}

	cfg := ProcessSecurityConfig{
		SeccompProfile:  domain.SeccompDefault,
		NoNewPrivs:      true,
		UID:             1000,
		GID:             1000,
		HasUser:         true,
		CapsMask:        netBindMask,
		AmbientCapsMask: netBindMask,
	}
	if err := applyProcessSecurity(cfg, ops); err != nil {
		t.Fatalf("applyProcessSecurity failed: %v", err)
	}

	wantOrder := []string{
		"capget",
		"drop_bnd", "drop_bnd", "drop_bnd", "drop_bnd",
		"keepcaps_on",
		"pre_capset",
		"setgroups", "setgid", "setuid",
		"final_capset",
		"keepcaps_off",
		"ambient_raise",
		"no_new_privs",
		"seccomp",
	}
	if strings.Join(events, ",") != strings.Join(wantOrder, ",") {
		t.Fatalf("unexpected privilege drop sequence:\n got: %v\nwant: %v", events, wantOrder)
	}

	// Setuid 前必须保留 CAP_SETUID/CAP_SETGID 在 Effective/Permitted 中，否则 Setgroups/Setgid/Setuid 会失败。
	wantPreEffPerm := uint32(netBindMask | (1 << unix.CAP_SETUID) | (1 << unix.CAP_SETGID))
	if preCapset[0].Effective != wantPreEffPerm || preCapset[0].Permitted != wantPreEffPerm ||
		preCapset[0].Inheritable != uint32(netBindMask) {
		t.Fatalf("unexpected pre-setuid capset: %+v", preCapset[0])
	}
	// Setuid 后最终能力集必须仅保留 AmbientCapsMask，彻底收回 SETUID/SETGID。
	if finalCapset[0].Effective != uint32(netBindMask) ||
		finalCapset[0].Permitted != uint32(netBindMask) ||
		finalCapset[0].Inheritable != uint32(netBindMask) {
		t.Fatalf("unexpected final capset: %+v", finalCapset[0])
	}
}

func TestApplyProcessSecurityMissingPrivilegeIsPermanent(t *testing.T) {
	ops := securitySyscalls{
		capget: func(hdr *unix.CapUserHeader, data *[2]unix.CapUserData) error {
			// 模拟缺失 CAP_SETPCAP 与 CAP_SETUID/CAP_SETGID 的非特权宿主环境。
			*data = [2]unix.CapUserData{}
			return nil
		},
		capLastCap: func() int { return 3 },
		prctl: func(option int, arg2, arg3, arg4, arg5 uintptr) error {
			t.Fatalf("prctl should not be called when capability pre-check fails")
			return nil
		},
		capset: func(hdr *unix.CapUserHeader, data *[2]unix.CapUserData) error {
			t.Fatalf("capset should not be called when capability pre-check fails")
			return nil
		},
		setgroups: func(gids []int) error {
			t.Fatalf("setgroups should not be called when capability pre-check fails")
			return nil
		},
		setgid: func(gid int) error {
			t.Fatalf("setgid should not be called when capability pre-check fails")
			return nil
		},
		setuid: func(uid int) error {
			t.Fatalf("setuid should not be called when capability pre-check fails")
			return nil
		},
		installSeccomp: func(prog *unix.SockFprog) error {
			t.Fatalf("installSeccomp should not be called when capability pre-check fails")
			return nil
		},
	}

	err := applyProcessSecurity(ProcessSecurityConfig{
		SeccompProfile: domain.SeccompDefault,
		NoNewPrivs:     true,
		UID:            1000,
		GID:            1000,
		HasUser:        true,
	}, ops)
	if !domain.IsPermanent(err) {
		t.Fatalf("expected ErrPermanent when host lacks required caps, got: %v", err)
	}
}

func TestApplyProcessSecurityWrapsStepErrorAsPermanent(t *testing.T) {
	ops := securitySyscalls{
		capget: func(hdr *unix.CapUserHeader, data *[2]unix.CapUserData) error {
			*data = [2]unix.CapUserData{{Effective: ^uint32(0), Permitted: ^uint32(0)}}
			return nil
		},
		capLastCap: func() int { return 0 },
		prctl:      func(option int, arg2, arg3, arg4, arg5 uintptr) error { return nil },
		capset:     func(hdr *unix.CapUserHeader, data *[2]unix.CapUserData) error { return nil },
		setgroups:  func(gids []int) error { return nil },
		setgid:     func(gid int) error { return nil },
		setuid:     func(uid int) error { return nil },
		installSeccomp: func(prog *unix.SockFprog) error {
			return errors.New("seccomp rejected")
		},
	}
	err := applyProcessSecurity(ProcessSecurityConfig{
		SeccompProfile: domain.SeccompDefault,
		NoNewPrivs:     true,
		CapsMask:       1, // 仅保留 bit 0，不触发 PR_CAPBSET_DROP。
	}, ops)
	if !domain.IsPermanent(err) {
		t.Fatalf("expected ErrPermanent on seccomp install failure, got: %v", err)
	}
}

func TestApplyProcessSecurityDefaultRoot(t *testing.T) {
	var events []string
	var dropped []int
	var finalCapset [2]unix.CapUserData
	capsMask := uint64(1<<0 | 1<<2)

	ops := securitySyscalls{
		capget: func(hdr *unix.CapUserHeader, data *[2]unix.CapUserData) error {
			events = append(events, "capget")
			*data = [2]unix.CapUserData{{Effective: ^uint32(0), Permitted: ^uint32(0)}}
			return nil
		},
		capLastCap: func() int { return 3 },
		prctl: func(option int, arg2, arg3, arg4, arg5 uintptr) error {
			switch option {
			case unix.PR_CAPBSET_DROP:
				dropped = append(dropped, int(arg2))
				events = append(events, "drop_bnd")
			case unix.PR_SET_KEEPCAPS, unix.PR_CAP_AMBIENT:
				t.Fatalf("default root must not touch KEEPCAPS or AMBIENT caps")
			case unix.PR_SET_NO_NEW_PRIVS:
				events = append(events, "no_new_privs")
			case unix.PR_SET_SECCOMP:
				t.Fatalf("PR_SET_SECCOMP must go through installSeccomp")
			}
			return nil
		},
		capset: func(hdr *unix.CapUserHeader, data *[2]unix.CapUserData) error {
			finalCapset = *data
			events = append(events, "final_capset")
			return nil
		},
		setgroups: func(gids []int) error {
			t.Fatalf("default root with HasUser=false must skip setgroups")
			return nil
		},
		setgid: func(gid int) error {
			t.Fatalf("default root with HasUser=false must skip setgid")
			return nil
		},
		setuid: func(uid int) error {
			t.Fatalf("default root with HasUser=false must skip setuid")
			return nil
		},
		installSeccomp: func(prog *unix.SockFprog) error {
			if prog == nil || prog.Len == 0 || prog.Filter == nil {
				t.Fatalf("expected valid seccomp program")
			}
			events = append(events, "seccomp")
			return nil
		},
	}

	err := applyProcessSecurity(ProcessSecurityConfig{
		SeccompProfile: domain.SeccompDefault,
		NoNewPrivs:     true,
		UID:            0,
		GID:            0,
		HasUser:        false,
		CapsMask:       capsMask,
	}, ops)
	if err != nil {
		t.Fatalf("applyProcessSecurity failed: %v", err)
	}

	wantOrder := []string{"capget", "drop_bnd", "drop_bnd", "final_capset", "no_new_privs", "seccomp"}
	if strings.Join(events, ",") != strings.Join(wantOrder, ",") {
		t.Fatalf("unexpected sequence: got %v, want %v", events, wantOrder)
	}
	if len(dropped) != 2 || dropped[0] != 1 || dropped[1] != 3 {
		t.Fatalf("expected dropped bounding bits [1 3], got %v", dropped)
	}
	if finalCapset[0].Effective != uint32(capsMask) ||
		finalCapset[0].Permitted != uint32(capsMask) ||
		finalCapset[0].Inheritable != 0 ||
		finalCapset[1].Inheritable != 0 {
		t.Fatalf("unexpected final capset for default root: %+v", finalCapset)
	}
}

func TestApplyProcessSecurityExplicitRootWithCustomGID(t *testing.T) {
	var events []string
	var finalCapset [2]unix.CapUserData

	ops := securitySyscalls{
		capget: func(hdr *unix.CapUserHeader, data *[2]unix.CapUserData) error {
			events = append(events, "capget")
			*data = [2]unix.CapUserData{{Effective: ^uint32(0), Permitted: ^uint32(0)}}
			return nil
		},
		capLastCap: func() int { return 0 },
		prctl: func(option int, arg2, arg3, arg4, arg5 uintptr) error {
			switch option {
			case unix.PR_SET_KEEPCAPS, unix.PR_CAP_AMBIENT:
				t.Fatalf("uid=0 must not touch KEEPCAPS or AMBIENT caps")
			case unix.PR_SET_NO_NEW_PRIVS:
				events = append(events, "no_new_privs")
			case unix.PR_SET_SECCOMP:
				t.Fatalf("PR_SET_SECCOMP must go through installSeccomp")
			}
			return nil
		},
		capset: func(hdr *unix.CapUserHeader, data *[2]unix.CapUserData) error {
			finalCapset = *data
			events = append(events, "final_capset")
			return nil
		},
		setgroups: func(gids []int) error {
			if len(gids) != 0 {
				t.Fatalf("expected empty supplementary groups, got %v", gids)
			}
			events = append(events, "setgroups")
			return nil
		},
		setgid: func(gid int) error {
			if gid != 1000 {
				t.Fatalf("expected gid=1000, got %d", gid)
			}
			events = append(events, "setgid")
			return nil
		},
		setuid: func(uid int) error {
			if uid != 0 {
				t.Fatalf("expected uid=0, got %d", uid)
			}
			events = append(events, "setuid")
			return nil
		},
		installSeccomp: func(prog *unix.SockFprog) error {
			if prog == nil || prog.Len == 0 || prog.Filter == nil {
				t.Fatalf("expected valid seccomp program")
			}
			events = append(events, "seccomp")
			return nil
		},
	}

	err := applyProcessSecurity(ProcessSecurityConfig{
		SeccompProfile: domain.SeccompDefault,
		NoNewPrivs:     true,
		UID:            0,
		GID:            1000,
		HasUser:        true,
		CapsMask:       1,
	}, ops)
	if err != nil {
		t.Fatalf("applyProcessSecurity failed: %v", err)
	}

	wantOrder := []string{"capget", "setgroups", "setgid", "setuid", "final_capset", "no_new_privs", "seccomp"}
	if strings.Join(events, ",") != strings.Join(wantOrder, ",") {
		t.Fatalf("unexpected sequence: got %v, want %v", events, wantOrder)
	}
	if finalCapset[0].Effective != 1 || finalCapset[0].Permitted != 1 || finalCapset[0].Inheritable != 0 {
		t.Fatalf("unexpected final capset for explicit 0:1000: %+v", finalCapset[0])
	}
}

func TestApplyProcessSecurityNonRootWithoutAmbient(t *testing.T) {
	var events []string
	var dropped []int
	var finalCapset [2]unix.CapUserData
	capsetCalls := 0

	ops := securitySyscalls{
		capget: func(hdr *unix.CapUserHeader, data *[2]unix.CapUserData) error {
			events = append(events, "capget")
			*data = [2]unix.CapUserData{{Effective: ^uint32(0), Permitted: ^uint32(0)}}
			return nil
		},
		capLastCap: func() int { return 3 },
		prctl: func(option int, arg2, arg3, arg4, arg5 uintptr) error {
			switch option {
			case unix.PR_CAPBSET_DROP:
				dropped = append(dropped, int(arg2))
				events = append(events, "drop_bnd")
			case unix.PR_SET_KEEPCAPS, unix.PR_CAP_AMBIENT:
				t.Fatalf("non-root without ambient caps must skip KEEPCAPS and AMBIENT")
			case unix.PR_SET_NO_NEW_PRIVS:
				events = append(events, "no_new_privs")
			case unix.PR_SET_SECCOMP:
				t.Fatalf("PR_SET_SECCOMP must go through installSeccomp")
			}
			return nil
		},
		capset: func(hdr *unix.CapUserHeader, data *[2]unix.CapUserData) error {
			capsetCalls++
			finalCapset = *data
			events = append(events, "final_capset")
			return nil
		},
		setgroups: func(gids []int) error {
			if len(gids) != 0 {
				t.Fatalf("expected empty supplementary groups, got %v", gids)
			}
			events = append(events, "setgroups")
			return nil
		},
		setgid: func(gid int) error {
			if gid != 1000 {
				t.Fatalf("expected gid=1000, got %d", gid)
			}
			events = append(events, "setgid")
			return nil
		},
		setuid: func(uid int) error {
			if uid != 1000 {
				t.Fatalf("expected uid=1000, got %d", uid)
			}
			events = append(events, "setuid")
			return nil
		},
		installSeccomp: func(prog *unix.SockFprog) error {
			if prog == nil || prog.Len == 0 || prog.Filter == nil {
				t.Fatalf("expected valid seccomp program")
			}
			events = append(events, "seccomp")
			return nil
		},
	}

	// 故意传入非零 CapsMask 与 AmbientCapsMask=0，验证非 root 下 bounding set 与 finalData 仍严格清零。
	err := applyProcessSecurity(ProcessSecurityConfig{
		SeccompProfile:  domain.SeccompDefault,
		NoNewPrivs:      true,
		UID:             1000,
		GID:             1000,
		HasUser:         true,
		CapsMask:        1 << 2,
		AmbientCapsMask: 0,
	}, ops)
	if err != nil {
		t.Fatalf("applyProcessSecurity failed: %v", err)
	}

	wantOrder := []string{
		"capget",
		"drop_bnd", "drop_bnd", "drop_bnd", "drop_bnd",
		"setgroups", "setgid", "setuid",
		"final_capset",
		"no_new_privs",
		"seccomp",
	}
	if strings.Join(events, ",") != strings.Join(wantOrder, ",") {
		t.Fatalf("unexpected sequence: got %v, want %v", events, wantOrder)
	}
	if capsetCalls != 1 {
		t.Fatalf("expected only final capset (no pre_capset), got %d calls", capsetCalls)
	}
	if len(dropped) != 4 || dropped[0] != 0 || dropped[3] != 3 {
		t.Fatalf("expected all bounding bits [0 1 2 3] dropped, got %v", dropped)
	}
	if finalCapset != ([2]unix.CapUserData{}) {
		t.Fatalf("expected zero final capset for non-root without ambient caps, got %+v", finalCapset)
	}
}

func TestApplyProcessSecurityRejectsEmptySeccompProfile(t *testing.T) {
	ops := securitySyscalls{
		capget: func(hdr *unix.CapUserHeader, data *[2]unix.CapUserData) error {
			t.Fatalf("capget should not be called for empty SeccompProfile")
			return nil
		},
		capLastCap: func() int {
			t.Fatalf("capLastCap should not be called for empty SeccompProfile")
			return 0
		},
		prctl: func(option int, arg2, arg3, arg4, arg5 uintptr) error {
			t.Fatalf("prctl should not be called for empty SeccompProfile")
			return nil
		},
		capset: func(hdr *unix.CapUserHeader, data *[2]unix.CapUserData) error {
			t.Fatalf("capset should not be called for empty SeccompProfile")
			return nil
		},
		setgroups: func(gids []int) error {
			t.Fatalf("setgroups should not be called for empty SeccompProfile")
			return nil
		},
		setgid: func(gid int) error {
			t.Fatalf("setgid should not be called for empty SeccompProfile")
			return nil
		},
		setuid: func(uid int) error {
			t.Fatalf("setuid should not be called for empty SeccompProfile")
			return nil
		},
		installSeccomp: func(prog *unix.SockFprog) error {
			t.Fatalf("installSeccomp should not be called for empty SeccompProfile")
			return nil
		},
	}

	err := applyProcessSecurity(ProcessSecurityConfig{}, ops)
	if !domain.IsPermanent(err) {
		t.Fatalf("expected ErrPermanent for zero-valued SeccompProfile, got: %v", err)
	}
}

func TestCheckEffectiveCapabilitiesBitValidation(t *testing.T) {
	if err := CheckEffectiveCapabilities(); err != nil {
		t.Fatalf("empty required bits should succeed, got: %v", err)
	}
	if err := CheckEffectiveCapabilities(64); !domain.IsPermanent(err) {
		t.Fatalf("out-of-range capability bit should return ErrPermanent, got: %v", err)
	}

	var data [2]unix.CapUserData
	data[0].Effective = 1 << unix.CAP_SETPCAP
	data[1].Effective = 1 << (39 - 32) // bit 39 位于高位字。
	if err := verifyEffectiveBits(data, unix.CAP_SETPCAP, 39); err != nil {
		t.Fatalf("expected bits present in both words to pass, got: %v", err)
	}
	if err := verifyEffectiveBits(data, unix.CAP_MKNOD); !domain.IsPermanent(err) {
		t.Fatalf("expected missing CAP_MKNOD to return ErrPermanent, got: %v", err)
	}
}
