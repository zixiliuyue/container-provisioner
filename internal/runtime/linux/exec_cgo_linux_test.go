//go:build linux && cgo

package linux

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/runtime"
)

func TestCGONsexecEnvValidationUsesCopiedBuffers(t *testing.T) {
	cases := []struct {
		name    string
		env     []string
		wantErr string
	}{
		{
			name: "invalid pid reports copied detail",
			env: []string{
				"_RAIL_EXEC_PID=bad-pid",
				"_RAIL_EXEC_SYNC_FD=3",
				"_RAIL_EXEC_CONFIG_FD=4",
				"_RAIL_EXEC_READY_FD=5",
			},
			wantErr: "nsexec parse pid: bad-pid",
		},
		{
			name: "invalid sync fd reports copied detail",
			env: []string{
				"_RAIL_EXEC_PID=12345",
				"_RAIL_EXEC_SYNC_FD=bad-sync",
				"_RAIL_EXEC_CONFIG_FD=4",
				"_RAIL_EXEC_READY_FD=5",
			},
			wantErr: "nsexec parse sync fd: bad-sync",
		},
		{
			name: "config fd below 3 rejected with copied detail",
			env: []string{
				"_RAIL_EXEC_PID=12345",
				"_RAIL_EXEC_SYNC_FD=3",
				"_RAIL_EXEC_CONFIG_FD=2",
				"_RAIL_EXEC_READY_FD=5",
			},
			wantErr: "nsexec parse config fd: 2",
		},
		{
			name: "overlong pid rejected instead of truncating to valid prefix",
			env: []string{
				"_RAIL_EXEC_PID=" + strings.Repeat("0", 65) + "1",
				"_RAIL_EXEC_SYNC_FD=3",
				"_RAIL_EXEC_CONFIG_FD=4",
				"_RAIL_EXEC_READY_FD=5",
			},
			wantErr: "nsexec parse pid",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pipes, err := openExecPipes()
			if err != nil {
				t.Fatalf("openExecPipes failed: %v", err)
			}
			// 立即关闭 syncW：即便异常情况下子进程误通过 parse_positive_int，也会因 syncPipe EOF 迅速退出而不挂死。
			_ = pipes.syncW.Close()
			_ = pipes.cfgW.Close()

			cmd := exec.Command(os.Args[0], ExecSentinel)
			cmd.Env = tc.env
			cmd.ExtraFiles = []*os.File{pipes.syncR, pipes.cfgR, pipes.readyW}
			if err := cmd.Start(); err != nil {
				pipes.closeAll()
				t.Fatalf("start child: %v", err)
			}
			pipes.closeChildEnds()

			rawErr, readErr := io.ReadAll(pipes.readyR)
			_ = pipes.readyR.Close()
			waitErr := cmd.Wait()
			if readErr != nil {
				t.Fatalf("read ready pipe: %v", readErr)
			}
			if waitErr == nil {
				t.Fatalf("expected non-zero exit for %s, ready=%q", tc.name, string(rawErr))
			}
			if !strings.Contains(string(rawErr), tc.wantErr) {
				t.Fatalf("ready error = %q, want substring %q", string(rawErr), tc.wantErr)
			}
		})
	}
}

func TestBuildExecPlanWithSecuritySerializesConfig(t *testing.T) {
	sec := &ProcessSecurityConfig{
		SeccompProfile:  domain.SeccompDefault,
		ReadOnlyRootfs:  true,
		NoNewPrivs:      true,
		UID:             1000,
		GID:             1000,
		HasUser:         true,
		CapsMask:        1 << 10,
		AmbientCapsMask: 1 << 10,
	}
	plan, err := buildExecPlanWithSecurity(defaultInitExe, 12345, "/app", []string{"/bin/id"}, map[string]string{"FOO": "bar"}, sec)
	if err != nil {
		t.Fatalf("buildExecPlanWithSecurity failed: %v", err)
	}
	defer plan.pipes.closeAll()

	var decoded execConfig
	if err := json.Unmarshal(plan.cfgBytes, &decoded); err != nil {
		t.Fatalf("unmarshal execConfig: %v", err)
	}
	if decoded.Security == nil || *decoded.Security != *sec {
		t.Fatalf("decoded Security = %+v, want %+v", decoded.Security, sec)
	}
	if decoded.WorkDir != "/app" || decoded.Env["FOO"] != "bar" {
		t.Fatalf("unexpected execConfig fields: %+v", decoded)
	}
}

// TestLinuxDriverPrivilegedCGOExecInheritsSecurity 验证默认 CGO nsexec 路径下的 Exec 子进程
// 严格继承容器主进程的 UID/GID 1000:1000、ReadOnlyRootfs（/ 写入 EROFS 且 /tmp tmpfs 可写）及默认 Seccomp EPERM 策略。
func TestLinuxDriverPrivilegedCGOExecInheritsSecurity(t *testing.T) {
	if !HasContainerPrivileges() {
		t.Skip("requires CAP_SYS_ADMIN and CAP_NET_ADMIN capabilities")
	}

	tmpDir := t.TempDir()
	workloadBin := buildTestWorkloadBinary(t)
	imgDir := filepath.Join(tmpDir, "image")
	if err := BuildMinimalRootfs(imgDir, workloadBin); err != nil {
		t.Fatalf("BuildMinimalRootfs failed: %v", err)
	}

	bridgeName := fmt.Sprintf("re%d", os.Getpid()%100000)
	cgroupPrefix := fmt.Sprintf("rail-exsec-%d", os.Getpid())
	// 利用 t.Cleanup 后进先出顺序，确保容器停止销毁后再移除临时网桥与 cgroup 前缀目录。
	t.Cleanup(func() {
		_ = deleteLinkIfExists(bridgeName)
		cleanupHostCgroupPrefix(cgroupPrefix)
	})

	drv, err := NewDriver(Config{
		StateDir:      filepath.Join(tmpDir, "state"),
		BridgeName:    bridgeName,
		BridgeCIDR:    "10.194.0.0/24",
		CgroupPrefix:  cgroupPrefix,
		PortAllocator: runtime.NewPortAllocator(38301, 38350, true),
		PidsMax:       128,
	})
	if err != nil {
		t.Fatalf("NewDriver failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	noNewPrivs := true
	const ctrID = "cgo-exec-sec"
	t.Cleanup(func() {
		_ = drv.Stop(context.Background(), ctrID, 2*time.Second)
		_ = drv.Remove(context.Background(), ctrID)
	})
	if _, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:        ctrID,
		Epoch:     1,
		Image:     imgDir,
		Command:   []string{"/bin/app", "-mode=serve", "-addr=:8080"},
		Resources: domain.ResourceSpec{CPUMillis: 500, MemoryMB: 128, DiskMB: 32},
		Security: &domain.SecuritySpec{
			User:           "1000:1000",
			NoNewPrivs:     &noNewPrivs,
			CapDrop:        []string{"ALL"},
			SeccompProfile: domain.SeccompDefault,
			ReadOnlyRootfs: true,
		},
	}); err != nil {
		t.Fatalf("CreateAndStart(%s) failed: %v", ctrID, err)
	}

	var stdout, stderr bytes.Buffer
	code, err := drv.Exec(ctx, ctrID, runtime.ExecOptions{
		Command: []string{
			"/bin/app",
			"-mode=probe",
			"-probe-ro-path=/probe-ro-exec",
			"-probe-tmp-path=/tmp/exec-tmp.txt",
			"-probe-seccomp=true",
		},
		Stdout: &stdout,
		Stderr: &stderr,
	})
	if err != nil {
		t.Fatalf("Exec failed: %v (stderr=%q)", err, stderr.String())
	}
	if code != 0 {
		t.Fatalf("Exec exitCode=%d, want 0 (stdout=%q stderr=%q)", code, stdout.String(), stderr.String())
	}

	var rep testProbeReport
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &rep); err != nil {
		t.Fatalf("unmarshal exec probe report failed: %v (raw=%q)", err, stdout.String())
	}
	if rep.UID != 1000 || rep.GID != 1000 || rep.EUID != 1000 || rep.EGID != 1000 {
		t.Fatalf("exec did not inherit UID/GID 1000:1000: %+v", rep)
	}
	if rep.ROWrite == nil || !rep.ROWrite.IsEROFS {
		t.Fatalf("exec did not inherit ReadOnlyRootfs (expected EROFS): %+v", rep.ROWrite)
	}
	if !rep.TmpWriteOK {
		t.Fatalf("expected writable /tmp tmpfs inside exec: data=%q err=%q", rep.TmpData, rep.TmpError)
	}
	// 非 root + CapDrop ALL 本身会使 unshare 返回 EPERM，必须联合校验 SeccompMode == 2 确认 Exec 真正加载了 BPF 过滤器。
	if rep.SeccompMode != 2 || rep.SeccompError != "" || !rep.UnshareEPERM {
		t.Fatalf("exec did not inherit default seccomp (expected SeccompMode=2 and unshare EPERM): mode=%d seccompErr=%q unshareEPERM=%v errno=%q err=%q",
			rep.SeccompMode, rep.SeccompError, rep.UnshareEPERM, rep.UnshareErrno, rep.UnshareError)
	}
}
