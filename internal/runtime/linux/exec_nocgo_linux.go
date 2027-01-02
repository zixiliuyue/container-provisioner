//go:build linux && !cgo

package linux

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
)

// nocgoExecConfig 通过 configPipe（fd 4）传递给 !cgo 包装进程 RunContainerExec；
// 携带父进程提前解析的 NsenterPath 绝对路径，避免清空包装进程 cmd.Env 后无法按 PATH 查找 nsenter。
type nocgoExecConfig struct {
	NsenterPath string            `json:"nsenter_path"`
	TargetPID   int               `json:"target_pid"`
	WorkDir     string            `json:"work_dir"`
	Command     []string          `json:"command"`
	Env         map[string]string `json:"env"`
}

// buildExecPlanWithSecurity 在 !cgo 构建路径下保持与 CGO 路径统一的调用签名。
// nsenter 路径无法在 setns 后、目标命令 exec 前运行 Go ApplyProcessSecurity，
// 因此容器 Exec 的 UID/Capabilities/seccomp 降权约束必须依赖默认 CGO nsexec 构建路径。
func buildExecPlanWithSecurity(initExe string, pid int, workDir string, command []string, env map[string]string, _ *ProcessSecurityConfig) (*execPlan, error) {
	return buildExecPlan(initExe, pid, workDir, command, env)
}

// buildExecPlan 在 CGO_ENABLED=0 构建路径下经 initExe + ExecSentinel 包装器启动 nsenter：
// 包装进程先阻塞等待 syncPipe（fd 3）放行，使父进程能在 nsenter 执行与 fork 之前完成 cgroup.AttachPID，
// 从根源消除 !cgo 路径下 nsenter 提前 fork 导致的永久 cgroup 逃逸问题。
func buildExecPlan(initExe string, pid int, workDir string, command []string, env map[string]string) (*execPlan, error) {
	rawNsenterPath, err := exec.LookPath("nsenter")
	if err != nil {
		return nil, fmt.Errorf("nsenter binary not found (required when built with CGO_ENABLED=0): %w", err)
	}
	// 固定为绝对路径，避免返回路径包含相对段时受包装进程运行期工作目录变化影响。
	nsenterPath, err := filepath.Abs(rawNsenterPath)
	if err != nil {
		return nil, fmt.Errorf("resolve absolute nsenter path %q: %w", rawNsenterPath, err)
	}

	cfgBytes, err := json.Marshal(nocgoExecConfig{
		NsenterPath: nsenterPath,
		TargetPID:   pid,
		WorkDir:     workDir,
		Command:     command,
		Env:         env,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal nocgo exec config: %w", err)
	}

	pipes, err := openExecPipes()
	if err != nil {
		return nil, err
	}

	cmd := exec.Command(initExe, ExecSentinel)
	// 显式置为空切片（而非 nil），防止宿主机 os.Environ() 泄露至包装进程。
	cmd.Env = []string{}
	cmd.ExtraFiles = []*os.File{pipes.syncR, pipes.cfgR, pipes.readyW}
	return &execPlan{
		cmd:       cmd,
		pipes:     pipes,
		cfgBytes:  cfgBytes,
		needsSync: true,
	}, nil
}

// RunContainerExec 在 CGO_ENABLED=0 构建下接管 Exec 包装子进程，永不返回：
//  1. 恢复 fd 3/4/5 的 CLOEXEC，确保 syscall.Exec(nsenter) 成功时原子关闭 readyFD（fd 5）；
//  2. 阻塞等待 syncPipe（fd 3）放行字节 "1"，确保当前进程已进入容器 cgroup（后续 nsenter fork 自动继承）；
//  3. 读取 nocgoExecConfig，构造隔离环境变量与参数并 syscall.Exec 原地替换为 nsenter。
func RunContainerExec() {
	runtime.LockOSThread()

	syscall.CloseOnExec(execSyncFD)
	syscall.CloseOnExec(execConfigFD)
	syscall.CloseOnExec(execReadyFD)

	syncFile := os.NewFile(uintptr(execSyncFD), "exec-sync")
	cfgFile := os.NewFile(uintptr(execConfigFD), "exec-config")
	readyFile := os.NewFile(uintptr(execReadyFD), "exec-ready")

	// 父进程取消或 AttachPID 失败关闭 syncW 时静默退出，保留父进程掌握的根因错误且绝不执行 nsenter。
	if err := readSyncSignal(syncFile); err != nil {
		_ = syncFile.Close()
		_ = cfgFile.Close()
		_ = readyFile.Close()
		os.Exit(1)
	}
	_ = syncFile.Close()

	rawCfg, err := io.ReadAll(cfgFile)
	_ = cfgFile.Close()
	if err != nil {
		failInit(readyFile, fmt.Sprintf("read exec config: %v", err))
	}
	var cfg nocgoExecConfig
	if err := json.Unmarshal(rawCfg, &cfg); err != nil {
		failInit(readyFile, fmt.Sprintf("decode exec config: %v", err))
	}
	if strings.TrimSpace(cfg.NsenterPath) == "" {
		failInit(readyFile, "exec config missing nsenter_path")
	}
	if cfg.TargetPID <= 0 {
		failInit(readyFile, fmt.Sprintf("exec config invalid target_pid %d", cfg.TargetPID))
	}
	if len(cfg.Command) == 0 || strings.TrimSpace(cfg.Command[0]) == "" {
		failInit(readyFile, "exec config missing command")
	}

	envSlice, _ := buildInitEnv(filterNoCGOExecEnv(cfg.Env))
	nsenterArgs := buildNsenterArgs(cfg.TargetPID, cfg.WorkDir, cfg.Command)
	argv := make([]string, 0, 1+len(nsenterArgs))
	argv = append(argv, cfg.NsenterPath)
	argv = append(argv, nsenterArgs...)

	if err := syscall.Exec(cfg.NsenterPath, argv, envSlice); err != nil {
		failInit(readyFile, fmt.Sprintf("exec %s: %v", cfg.NsenterPath, err))
	}
}

// filterNoCGOExecEnv 移除所有 LD_ 前缀环境变量（如 LD_PRELOAD、LD_LIBRARY_PATH、LD_AUDIT）。
// !cgo 路径经 syscall.Exec 启动宿主机动态链接的 nsenter，宿主机 ld-linux.so 会在 setns 进入容器命名空间
// 之前解析这些变量，可能引发宿主机动态库劫持；若需完整隔离透传容器 LD_* 变量，必须使用默认 CGO 构建路径。
func filterNoCGOExecEnv(env map[string]string) map[string]string {
	if len(env) == 0 {
		return nil
	}
	filtered := make(map[string]string, len(env))
	for k, v := range env {
		if strings.HasPrefix(strings.ToUpper(k), "LD_") {
			continue
		}
		filtered[k] = v
	}
	return filtered
}

// buildNsenterArgs 构造 nsenter 命名空间进入参数；
// 在目标命令前强制插入 "--"，防止命令自身的短横线选项被 nsenter 误解析。
func buildNsenterArgs(pid int, workDir string, command []string) []string {
	args := []string{"-t", strconv.Itoa(pid), "-m", "-u", "-i", "-n", "-p"}
	if workDir != "" {
		args = append(args, "--wdns="+workDir)
	} else {
		args = append(args, "--wd=/")
	}
	args = append(args, "--")
	args = append(args, command...)
	return args
}
