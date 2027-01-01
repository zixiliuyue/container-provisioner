//go:build linux && !cgo

package linux

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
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

// buildExecPlan 在 CGO_ENABLED=0 构建路径下经 initExe + ExecSentinel 包装器启动 nsenter：
// 包装进程先阻塞等待 syncPipe（fd 3）放行，使父进程能在 nsenter 执行与 fork 之前完成 cgroup.AttachPID，
// 从根源消除 !cgo 路径下 nsenter 提前 fork 导致的永久 cgroup 逃逸问题。
func buildExecPlan(initExe string, pid int, workDir string, command []string, env map[string]string) (*execPlan, error) {
	nsenterPath, err := exec.LookPath("nsenter")
	if err != nil {
		return nil, fmt.Errorf("nsenter binary not found (required when built with CGO_ENABLED=0): %w", err)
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

	envSlice, _ := buildInitEnv(cfg.Env)
	nsenterArgs := buildNsenterArgs(cfg.TargetPID, cfg.WorkDir, cfg.Command)
	argv := make([]string, 0, 1+len(nsenterArgs))
	argv = append(argv, cfg.NsenterPath)
	argv = append(argv, nsenterArgs...)

	if err := syscall.Exec(cfg.NsenterPath, argv, envSlice); err != nil {
		failInit(readyFile, fmt.Sprintf("exec %s: %v", cfg.NsenterPath, err))
	}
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
