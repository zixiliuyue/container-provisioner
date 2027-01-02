//go:build linux && cgo

package linux

/*
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <sched.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/prctl.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

static void write_err_fd(int fd, const char *msg) {
	if (fd < 0 || msg == NULL) {
		return;
	}
	size_t len = strlen(msg);
	ssize_t off = 0;
	while ((size_t)off < len) {
		ssize_t n = write(fd, msg + off, len - (size_t)off);
		if (n < 0) {
			if (errno == EINTR) {
				continue;
			}
			break;
		}
		off += n;
	}
}

static void fail_nsexec(int ready_fd, const char *stage, const char *detail, int errnum) {
	char buf[512];
	int n = 0;
	if (detail != NULL && errnum != 0) {
		n = snprintf(buf, sizeof(buf), "nsexec %s (%s): %s\n", stage, detail, strerror(errnum));
	} else if (detail != NULL) {
		n = snprintf(buf, sizeof(buf), "nsexec %s: %s\n", stage, detail);
	} else if (errnum != 0) {
		n = snprintf(buf, sizeof(buf), "nsexec %s: %s\n", stage, strerror(errnum));
	} else {
		n = snprintf(buf, sizeof(buf), "nsexec %s failed\n", stage);
	}
	if (n > 0) {
		write_err_fd(ready_fd, buf);
	}
	if (ready_fd >= 0) {
		close(ready_fd);
	}
	_exit(1);
}

static int parse_positive_int(const char *s, int *out) {
	if (s == NULL || s[0] == '\0') {
		return -1;
	}
	char *end = NULL;
	errno = 0;
	long val = strtol(s, &end, 10);
	if (errno != 0 || end == s || *end != '\0' || val <= 0 || val > 2147483647L) {
		return -1;
	}
	*out = (int)val;
	return 0;
}

static int read_sync_byte(int sync_fd) {
	char ch = 0;
	for (;;) {
		ssize_t n = read(sync_fd, &ch, 1);
		if (n < 0) {
			if (errno == EINTR) {
				continue;
			}
			return -1;
		}
		if (n == 0 || ch != '1') {
			return -1;
		}
		return 0;
	}
}

static int copy_env_buf(const char *name, char *dst, size_t dst_size, int *is_set) {
	dst[0] = '\0';
	*is_set = 0;
	const char *val = getenv(name);
	if (val == NULL || val[0] == '\0') {
		return 0;
	}
	*is_set = 1;
	size_t n = strlen(val);
	if (n >= dst_size) {
		memcpy(dst, val, dst_size - 1);
		dst[dst_size - 1] = '\0';
		return -1;
	}
	memcpy(dst, val, n + 1);
	return 0;
}

__attribute__((constructor))
static void rail_nsexec(void) {
	// Go 运行时在 ELF 构造函数之后才启动调度器与多线程；
	// 此处进程严格单线程，满足 Linux setns(CLONE_NEWNS) 的内核约束。
	// 未注入 _RAIL_EXEC_PID 的常规进程立即返回，零额外开销。
	char pid_buf[64];
	char sync_buf[64];
	char cfg_buf[64];
	char ready_buf[64];
	int pid_set = 0;
	int sync_set = 0;
	int cfg_set = 0;
	int ready_set = 0;

	// POSIX 允许后续 getenv()/unsetenv() 使此前返回的指针失效或覆盖其缓冲区，
	// 因此每次 getenv() 后立即拷贝至独立栈缓冲区，后续校验与错误输出均不再接触 getenv() 指针。
	int pid_copy_ok = copy_env_buf("_RAIL_EXEC_PID", pid_buf, sizeof(pid_buf), &pid_set);
	if (!pid_set) {
		return;
	}
	int sync_copy_ok = copy_env_buf("_RAIL_EXEC_SYNC_FD", sync_buf, sizeof(sync_buf), &sync_set);
	int cfg_copy_ok = copy_env_buf("_RAIL_EXEC_CONFIG_FD", cfg_buf, sizeof(cfg_buf), &cfg_set);
	int ready_copy_ok = copy_env_buf("_RAIL_EXEC_READY_FD", ready_buf, sizeof(ready_buf), &ready_set);

	// 立即清除所有引导环境变量，避免污染容器内子进程或触发意外递归。
	unsetenv("_RAIL_EXEC_PID");
	unsetenv("_RAIL_EXEC_SYNC_FD");
	unsetenv("_RAIL_EXEC_CONFIG_FD");
	unsetenv("_RAIL_EXEC_READY_FD");

	int pid_val = 0;
	int sync_fd = -1;
	int cfg_fd = -1;
	int ready_fd = -1;
	int pid_ok = (pid_copy_ok == 0) ? parse_positive_int(pid_buf, &pid_val) : -1;
	int sync_ok = !sync_set ? 0 : ((sync_copy_ok == 0) ? parse_positive_int(sync_buf, &sync_fd) : -1);
	int cfg_ok = !cfg_set ? 0 : ((cfg_copy_ok == 0) ? parse_positive_int(cfg_buf, &cfg_fd) : -1);
	int ready_ok = !ready_set ? -1 : ((ready_copy_ok == 0) ? parse_positive_int(ready_buf, &ready_fd) : -1);

	if (ready_ok != 0 || ready_fd < 3) {
		ready_fd = -1;
	}
	if (pid_ok != 0) {
		fail_nsexec(ready_fd, "parse pid", pid_buf, 0);
	}
	if (sync_ok != 0 || (sync_set && sync_fd < 3)) {
		fail_nsexec(ready_fd, "parse sync fd", sync_buf, 0);
	}
	if (cfg_ok != 0 || (cfg_set && cfg_fd < 3)) {
		fail_nsexec(ready_fd, "parse config fd", cfg_buf, 0);
	}

	// 先等待父进程通过 syncPipe 放行：确保父进程已完成 cgroup.AttachPID，
	// 使随后 fork 出的孙进程自动继承容器 cgroup 资源限额。
	if (sync_fd >= 3) {
		if (read_sync_byte(sync_fd) != 0) {
			close(sync_fd);
			if (cfg_fd >= 3) {
				close(cfg_fd);
			}
			if (ready_fd >= 3) {
				close(ready_fd);
			}
			// 父进程取消或 AttachPID 失败关闭写端时静默退出，保留父进程掌握的根因错误。
			_exit(1);
		}
		close(sync_fd);
	}

	// 必须在调用任何 setns 前一次性打开全部 5 个命名空间 fd，
	// 防止切换 mnt/pid 命名空间后无法再解析宿主机视角的 /proc/<pid>/ns/*。
	const char *ns_names[5] = {"ipc", "uts", "net", "pid", "mnt"};
	const int ns_flags[5] = {CLONE_NEWIPC, CLONE_NEWUTS, CLONE_NEWNET, CLONE_NEWPID, CLONE_NEWNS};
	int ns_fds[5] = {-1, -1, -1, -1, -1};
	char path[128];

	for (int i = 0; i < 5; i++) {
		int n = snprintf(path, sizeof(path), "/proc/%d/ns/%s", pid_val, ns_names[i]);
		if (n <= 0 || (size_t)n >= sizeof(path)) {
			for (int j = 0; j < i; j++) {
				close(ns_fds[j]);
			}
			fail_nsexec(ready_fd, "format ns path", ns_names[i], 0);
		}
		ns_fds[i] = open(path, O_RDONLY | O_CLOEXEC);
		if (ns_fds[i] < 0) {
			int saved = errno;
			for (int j = 0; j < i; j++) {
				close(ns_fds[j]);
			}
			fail_nsexec(ready_fd, "open ns", ns_names[i], saved);
		}
	}

	// 将 mnt 放在最后执行，避免根挂载切换干扰前序命名空间加入。
	for (int i = 0; i < 5; i++) {
		if (setns(ns_fds[i], ns_flags[i]) != 0) {
			int saved = errno;
			for (int j = 0; j < 5; j++) {
				close(ns_fds[j]);
			}
			fail_nsexec(ready_fd, "setns", ns_names[i], saved);
		}
	}
	for (int i = 0; i < 5; i++) {
		close(ns_fds[i]);
	}

	// setns(CLONE_NEWPID) 仅对后续 fork 出的子进程生效，故 fork 一次使孙进程真正进入容器 PID 命名空间。
	pid_t child = fork();
	if (child < 0) {
		int saved = errno;
		fail_nsexec(ready_fd, "fork", NULL, saved);
	}

	if (child > 0) {
		// 辅助父进程立即关闭 cfg_fd、ready_fd 及 0/1/2，
		// 防止继续持有写端阻塞父进程观察 readyPipe EOF 或 PTY slave 关闭。
		if (cfg_fd >= 3) {
			close(cfg_fd);
		}
		if (ready_fd >= 3) {
			close(ready_fd);
		}
		close(STDIN_FILENO);
		close(STDOUT_FILENO);
		close(STDERR_FILENO);

		int status = 0;
		pid_t w;
		while ((w = waitpid(child, &status, 0)) < 0 && errno == EINTR) {
		}
		if (w < 0) {
			_exit(1);
		}
		if (WIFEXITED(status)) {
			_exit(WEXITSTATUS(status));
		}
		if (WIFSIGNALED(status)) {
			_exit(128 + WTERMSIG(status));
		}
		_exit(1);
	}

	// 孙进程绑定父死亡信号防止辅助进程被强杀时孤儿残留；
	// 跨 PID 命名空间后，父进程存活时 getppid() 通常为 0，若在 prctl 前已死亡则被重托管至容器 PID 1。
	if (prctl(PR_SET_PDEATHSIG, SIGKILL, 0, 0, 0) != 0) {
		int saved = errno;
		fail_nsexec(ready_fd, "prctl PR_SET_PDEATHSIG", NULL, saved);
	}
	if (getppid() == 1) {
		_exit(1);
	}
}
*/
import "C"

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

// RunContainerExec 在 CGO C 构造函数完成 setns(ipc/uts/net/pid/mnt) 与 fork 后接管孙进程，永不返回：
//  1. 恢复 configFD（fd 4）与 readyFD（fd 5）的 CLOEXEC（fd 3 已由 C 构造函数关闭），
//     确保 syscall.Exec 成功时内核原子关闭 readyFD 并向父进程传递 0 字节 EOF；
//  2. 读取 JSON execConfig，切换容器内 WorkDir（默认 "/"），构造隔离环境变量；
//  3. 在容器 rootfs 视角下解析目标命令并执行 syscall.Exec；任一步失败均经 readyFD 回传根因文本。
func RunContainerExec() {
	runtime.LockOSThread()

	syscall.CloseOnExec(execConfigFD)
	syscall.CloseOnExec(execReadyFD)

	cfgFile := os.NewFile(uintptr(execConfigFD), "exec-config")
	readyFile := os.NewFile(uintptr(execReadyFD), "exec-ready")

	rawCfg, err := io.ReadAll(cfgFile)
	_ = cfgFile.Close()
	if err != nil {
		failInit(readyFile, fmt.Sprintf("read exec config: %v", err))
	}
	var cfg execConfig
	if err := json.Unmarshal(rawCfg, &cfg); err != nil {
		failInit(readyFile, fmt.Sprintf("decode exec config: %v", err))
	}
	if len(cfg.Command) == 0 || strings.TrimSpace(cfg.Command[0]) == "" {
		failInit(readyFile, "exec config missing command")
	}

	targetDir := cfg.WorkDir
	if targetDir == "" {
		targetDir = "/"
	}
	if err := os.Chdir(targetDir); err != nil {
		failInit(readyFile, fmt.Sprintf("chdir %q: %v", targetDir, err))
	}

	envSlice, pathVal := buildInitEnv(cfg.Env)
	execPath, err := resolveExecutable(cfg.Command[0], pathVal)
	if err != nil {
		failInit(readyFile, err.Error())
	}

	// 与 RunContainerInit 保持一致：在 LockOSThread 绑定的 OS 线程上紧贴 syscall.Exec 前执行降权与 seccomp 安装，
	// 避免中间出现 goroutine 调度或 fork 导致线程状态分叉，并使失败诊断在 seccomp 生效前回传 readyPipe。
	if cfg.Security != nil {
		if err := ApplyProcessSecurity(*cfg.Security); err != nil {
			failInit(readyFile, fmt.Sprintf("apply process security: %v", err))
		}
	}

	if err := syscall.Exec(execPath, cfg.Command, envSlice); err != nil {
		failInit(readyFile, fmt.Sprintf("exec %s: %v", execPath, err))
	}
}

// buildExecPlan 构造不含额外安全覆盖参数的 CGO nsexec 启动计划（保持既有调用签名兼容）。
func buildExecPlan(initExe string, pid int, workDir string, command []string, env map[string]string) (*execPlan, error) {
	return buildExecPlanWithSecurity(initExe, pid, workDir, command, env, nil)
}

// buildExecPlanWithSecurity 构造 CGO nsexec 辅助启动计划，并将容器解析后的 ProcessSecurityConfig 序列化进 execConfig：
// 通过 /proc/self/exe __container-exec__ 配合引导环境变量触发单线程 C 构造函数 setns，
// 并以匿名管道（fd 3/4/5）完成 cgroup 附着放行、参数传递及就绪/错误握手。
func buildExecPlanWithSecurity(initExe string, pid int, workDir string, command []string, env map[string]string, sec *ProcessSecurityConfig) (*execPlan, error) {
	cfgBytes, err := json.Marshal(buildExecConfig(command, env, workDir, sec))
	if err != nil {
		return nil, fmt.Errorf("marshal exec config: %w", err)
	}
	pipes, err := openExecPipes()
	if err != nil {
		return nil, err
	}

	cmd := exec.Command(initExe, ExecSentinel)
	// 仅注入内部引导变量而不透传宿主机 os.Environ()，且 C 构造函数会立即 unsetenv。
	cmd.Env = []string{
		"_RAIL_EXEC_PID=" + strconv.Itoa(pid),
		"_RAIL_EXEC_SYNC_FD=" + strconv.Itoa(execSyncFD),
		"_RAIL_EXEC_CONFIG_FD=" + strconv.Itoa(execConfigFD),
		"_RAIL_EXEC_READY_FD=" + strconv.Itoa(execReadyFD),
	}
	cmd.ExtraFiles = []*os.File{pipes.syncR, pipes.cfgR, pipes.readyW}
	return &execPlan{
		cmd:       cmd,
		pipes:     pipes,
		cfgBytes:  cfgBytes,
		needsSync: true,
	}, nil
}
