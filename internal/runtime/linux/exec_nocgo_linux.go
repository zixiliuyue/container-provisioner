//go:build linux && !cgo

package linux

import (
	"fmt"
	"os/exec"
	"strconv"
)

// buildExecPlan 在 CGO_ENABLED=0 构建路径下回退使用系统 nsenter 命令进入容器命名空间，
// 保证零 CGO 构建（如静态交叉编译 rail-agent）仍可正常编译和运行 Exec。
// 注意：由于 nsenter 不支持自定义 syncPipe 握手，父进程在 cmd.Start() 后立即尽力调用 AttachPID。
func buildExecPlan(_ string, pid int, workDir string, command []string, env map[string]string) (*execPlan, error) {
	nsenterPath, err := exec.LookPath("nsenter")
	if err != nil {
		return nil, fmt.Errorf("nsenter binary not found (required when built with CGO_ENABLED=0): %w", err)
	}

	args := buildNsenterArgs(pid, workDir, command)
	envSlice, _ := buildInitEnv(env)

	cmd := exec.Command(nsenterPath, args...)
	cmd.Env = envSlice
	return &execPlan{
		cmd:       cmd,
		needsSync: false,
	}, nil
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
