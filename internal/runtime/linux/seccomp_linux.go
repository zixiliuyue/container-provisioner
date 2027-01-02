//go:build linux

package linux

import (
	"fmt"
	"sort"

	"golang.org/x/sys/unix"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

const (
	// seccomp_data 结构体字段偏移（定义于 linux/seccomp.h）：
	// struct seccomp_data { int nr; __u32 arch; ... };
	seccompDataNrOffset   uint32 = 0
	seccompDataArchOffset uint32 = 4

	// golang.org/x/sys v0.10.0 未导出 SECCOMP_RET_* 常量，此处按 linux/seccomp.h 固定值声明。
	seccompRetKillProcess uint32 = 0x80000000
	seccompRetErrno       uint32 = 0x00050000
	seccompRetAllow       uint32 = 0x7fff0000

	// x86_64 x32 ABI 标志位；所有合法 amd64/arm64 原生系统调用号均远小于 0x40000000，
	// 统一拦截 >= 0x40000000 可同时防御 x32 混淆与负数高位绕过。
	x32SyscallBit uint32 = 0x40000000

	// Linux 内核 classic BPF 单程序最大指令数上限（BPF_MAXINSNS）。
	seccompMaxInsns = 4096

	// cBPF 条件跳转字段 jt/jf 为 uint8（最大 255）；每块最多放 255 条 JEQ，
	// 块内最大 jt = 255 - 1 = 254，可杜绝白名单扩容后发生静默截断溢出。
	seccompChunkSize = 255
)

// BuildDefaultSeccompFilter 生成当前 Linux 目标架构的纯 Go cBPF 默认安全白名单过滤器：
//  1. 校验 seccomp_data.arch，不匹配立即触发 SECCOMP_RET_KILL_PROCESS；
//  2. 拒绝 >= 0x40000000 的 x32/高位系统调用号（返回 EPERM）；
//  3. 仅放行精选运行时系统调用，其余默认返回 SECCOMP_RET_ERRNO | EPERM。
func BuildDefaultSeccompFilter() ([]unix.SockFilter, error) {
	return compileSeccompWhitelist(seccompAuditArch, defaultSeccompSyscalls)
}

func compileSeccompWhitelist(arch uint32, syscalls []uint32) ([]unix.SockFilter, error) {
	unique := make([]uint32, 0, len(syscalls))
	seen := make(map[uint32]struct{}, len(syscalls))
	for _, nr := range syscalls {
		if nr >= x32SyscallBit {
			return nil, domain.MarkPermanent(fmt.Errorf("seccomp whitelist syscall %d exceeds native range (< 0x%x)", nr, x32SyscallBit))
		}
		if _, dup := seen[nr]; dup {
			continue
		}
		seen[nr] = struct{}{}
		unique = append(unique, nr)
	}
	sort.Slice(unique, func(i, j int) bool { return unique[i] < unique[j] })

	retEPERM := seccompRetErrno | uint32(unix.EPERM)
	insns := make([]unix.SockFilter, 0, 7+len(unique)+len(unique)/seccompChunkSize+1)

	// 1) 加载并严格校验 ABI 架构，防止通过兼容层/跨架构号段绕过白名单。
	insns = append(insns,
		bpfStmt(unix.BPF_LD|unix.BPF_W|unix.BPF_ABS, seccompDataArchOffset),
		bpfJump(unix.BPF_JMP|unix.BPF_JEQ|unix.BPF_K, arch, 1, 0),
		bpfStmt(unix.BPF_RET|unix.BPF_K, seccompRetKillProcess),
	)

	// 2) 加载系统调用号并拦截 x32 ABI（>= 0x40000000）及高位异常值。
	insns = append(insns,
		bpfStmt(unix.BPF_LD|unix.BPF_W|unix.BPF_ABS, seccompDataNrOffset),
		bpfJump(unix.BPF_JMP|unix.BPF_JGE|unix.BPF_K, x32SyscallBit, 0, 1),
		bpfStmt(unix.BPF_RET|unix.BPF_K, retEPERM),
	)

	// 3) 分块生成 JEQ -> 块尾 RET ALLOW：
	//    最后一条 JEQ 命中时 jt=0 执行 RET ALLOW，未命中时 jf=1 跳过 RET ALLOW 进入下一块或最终 RET EPERM。
	for start := 0; start < len(unique); start += seccompChunkSize {
		end := start + seccompChunkSize
		if end > len(unique) {
			end = len(unique)
		}
		chunk := unique[start:end]
		m := len(chunk)
		for i, nr := range chunk {
			jt := uint8(m - 1 - i)
			jf := uint8(0)
			if i == m-1 {
				jf = 1
			}
			insns = append(insns, bpfJump(unix.BPF_JMP|unix.BPF_JEQ|unix.BPF_K, nr, jt, jf))
		}
		insns = append(insns, bpfStmt(unix.BPF_RET|unix.BPF_K, seccompRetAllow))
	}

	// 4) 默认兜底拒绝，所有未命中白名单的系统调用均返回 EPERM。
	insns = append(insns, bpfStmt(unix.BPF_RET|unix.BPF_K, retEPERM))

	if len(insns) > seccompMaxInsns {
		return nil, domain.MarkPermanent(fmt.Errorf("seccomp BPF program too large: %d > %d", len(insns), seccompMaxInsns))
	}
	return insns, nil
}

func bpfStmt(code uint16, k uint32) unix.SockFilter {
	return unix.SockFilter{Code: code, K: k}
}

func bpfJump(code uint16, k uint32, jt, jf uint8) unix.SockFilter {
	return unix.SockFilter{Code: code, Jt: jt, Jf: jf, K: k}
}
