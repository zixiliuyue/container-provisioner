//go:build linux && !cgo

package linux

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/runtime"
)

func TestBuildExecPlanAndRunContainerExecNoCGO(t *testing.T) {
	ctx := context.Background()

	t.Run("missing nsenter returns error", func(t *testing.T) {
		t.Setenv("PATH", t.TempDir())
		if _, err := buildExecPlan(defaultInitExe, 12345, "", []string{"/bin/echo"}, nil); err == nil {
			t.Fatal("expected error when nsenter is missing from PATH")
		}
	})

	t.Run("buildExecPlan uses syncPipe wrapper and isolates host env", func(t *testing.T) {
		binDir := t.TempDir()
		fakeNsenter := filepath.Join(binDir, "nsenter")
		if err := os.WriteFile(fakeNsenter, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
			t.Fatalf("write fake nsenter: %v", err)
		}
		t.Setenv("PATH", binDir)
		t.Setenv("HOST_EXEC_SECRET", "must-not-leak")

		plan, err := buildExecPlan(defaultInitExe, 12345, "", []string{"/bin/echo", "-n", "hi"}, map[string]string{"FOO": "bar"})
		if err != nil {
			t.Fatalf("buildExecPlan failed: %v", err)
		}
		defer plan.pipes.closeAll()

		var cfg nocgoExecConfig
		if err := json.Unmarshal(plan.cfgBytes, &cfg); err != nil {
			t.Fatalf("unmarshal cfgBytes: %v", err)
		}
		if !filepath.IsAbs(cfg.NsenterPath) {
			t.Fatalf("expected absolute NsenterPath, got %q", cfg.NsenterPath)
		}

		if !plan.needsSync {
			t.Fatal("expected !cgo exec plan to require syncPipe before nsenter executes")
		}
		if len(plan.cmd.ExtraFiles) != 3 {
			t.Fatalf("expected 3 ExtraFiles (sync/config/ready), got %d", len(plan.cmd.ExtraFiles))
		}
		if plan.cmd.Env == nil || len(plan.cmd.Env) != 0 {
			t.Fatalf("expected empty non-nil cmd.Env to isolate host env, got %#v", plan.cmd.Env)
		}
		if len(plan.cmd.Args) < 2 || plan.cmd.Args[1] != ExecSentinel {
			t.Fatalf("expected ExecSentinel arg %q, got %v", ExecSentinel, plan.cmd.Args)
		}
		wantArgs := []string{"-t", "12345", "-m", "-u", "-i", "-n", "-p", "--wd=/", "--", "/bin/echo", "-n", "hi"}
		gotArgs := buildNsenterArgs(12345, "", []string{"/bin/echo", "-n", "hi"})
		if strings.Join(gotArgs, "\x00") != strings.Join(wantArgs, "\x00") {
			t.Fatalf("buildNsenterArgs() = %v, want %v", gotArgs, wantArgs)
		}
	})

	t.Run("AttachPID failure aborts wrapper before nsenter executes", func(t *testing.T) {
		binDir := t.TempDir()
		markerPath := filepath.Join(binDir, "nsenter-ran")
		fakeNsenter := filepath.Join(binDir, "nsenter")
		script := "#!/bin/sh\necho ran > " + markerPath + "\nexit 0\n"
		if err := os.WriteFile(fakeNsenter, []byte(script), 0o755); err != nil {
			t.Fatalf("write fake nsenter: %v", err)
		}
		t.Setenv("PATH", binDir)

		drv, stateDir := newTestDriverForLifecycle(t)
		stub := &stubCgroupManager{attachErr: errors.New("cgroup attach denied")}
		drv.cgroup = stub
		drv.hasPrivilegesFn = func() bool { return true }

		const runID = "nocgo-attach-fail"
		drv.mu.Lock()
		drv.containers[runID] = &linuxContainer{
			status: runtime.RuntimeStatus{
				ID:        runID,
				Epoch:     1,
				State:     runtime.StateRunning,
				Pid:       12345,
				UpdatedAt: time.Now(),
			},
			containerDir: filepath.Join(stateDir, runID),
			done:         make(chan struct{}),
			logs:         newLogBuffer(8),
		}
		drv.mu.Unlock()

		_, err := drv.Exec(ctx, runID, runtime.ExecOptions{
			Command: []string{"/bin/echo", "should-not-run"},
		})
		if err == nil || !strings.Contains(err.Error(), "cgroup attach denied") {
			t.Fatalf("Exec err = %v, want cgroup attach denied", err)
		}
		// 核心断言：包装进程因 syncPipe EOF 提前退出，假 nsenter 绝不能被 exec 或 fork。
		if _, statErr := os.Stat(markerPath); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("nsenter executed despite AttachPID failure (stat err=%v)", statErr)
		}
		stub.mu.Lock()
		attachCount := len(stub.attachCalls)
		stub.mu.Unlock()
		if attachCount != 1 {
			t.Fatalf("expected 1 AttachPID call, got %d", attachCount)
		}
	})

	t.Run("AttachPID success releases wrapper to exec nsenter with isolated env and args", func(t *testing.T) {
		binDir := t.TempDir()
		argsFile := filepath.Join(binDir, "args.txt")
		envFile := filepath.Join(binDir, "env.txt")
		fakeNsenter := filepath.Join(binDir, "nsenter")
		script := "#!/bin/sh\nprintf '%s\\n' \"$@\" > " + argsFile + "\n/usr/bin/env > " + envFile + "\nexit 7\n"
		if err := os.WriteFile(fakeNsenter, []byte(script), 0o755); err != nil {
			t.Fatalf("write fake nsenter: %v", err)
		}
		t.Setenv("PATH", binDir)
		t.Setenv("HOST_EXEC_SECRET", "must-not-leak")

		drv, stateDir := newTestDriverForLifecycle(t)
		stub := &stubCgroupManager{}
		drv.cgroup = stub
		drv.hasPrivilegesFn = func() bool { return true }

		const runID = "nocgo-exec-ok"
		drv.mu.Lock()
		drv.containers[runID] = &linuxContainer{
			status: runtime.RuntimeStatus{
				ID:        runID,
				Epoch:     1,
				State:     runtime.StateRunning,
				Pid:       12345,
				UpdatedAt: time.Now(),
			},
			containerDir: filepath.Join(stateDir, runID),
			workDir:      "/default-dir",
			env: map[string]string{
				"CTR_ENV":    "kept",
				"LD_PRELOAD": "/tmp/evil-ctr.so",
			},
			done: make(chan struct{}),
			logs: newLogBuffer(8),
		}
		drv.mu.Unlock()

		exitCode, err := drv.Exec(ctx, runID, runtime.ExecOptions{
			Command: []string{"/bin/echo", "-n", "hi"},
			WorkDir: "/app",
			Env: map[string]string{
				"EXTRA":           "yes",
				"LD_LIBRARY_PATH": "/tmp/evil-lib",
				"LD_AUDIT":        "/tmp/evil-audit.so",
				"ld_debug":        "all",
			},
		})
		if err != nil {
			t.Fatalf("Exec failed: %v", err)
		}
		if exitCode != 7 {
			t.Fatalf("Exec exitCode = %d, want 7", exitCode)
		}

		argsRaw, err := os.ReadFile(argsFile)
		if err != nil {
			t.Fatalf("read args file: %v", err)
		}
		gotArgs := strings.Split(strings.TrimSuffix(string(argsRaw), "\n"), "\n")
		wantArgs := []string{"-t", "12345", "-m", "-u", "-i", "-n", "-p", "--wdns=/app", "--", "/bin/echo", "-n", "hi"}
		if strings.Join(gotArgs, "\x00") != strings.Join(wantArgs, "\x00") {
			t.Fatalf("nsenter args = %v, want %v", gotArgs, wantArgs)
		}

		envRaw, err := os.ReadFile(envFile)
		if err != nil {
			t.Fatalf("read env file: %v", err)
		}
		envText := string(envRaw)
		if strings.Contains(envText, "HOST_EXEC_SECRET") {
			t.Fatalf("host env leaked into nsenter env:\n%s", envText)
		}
		for _, blocked := range []string{"LD_PRELOAD", "LD_LIBRARY_PATH", "LD_AUDIT", "ld_debug"} {
			if strings.Contains(envText, blocked) {
				t.Fatalf("dangerous dynamic linker env %s leaked into !cgo nsenter env:\n%s", blocked, envText)
			}
		}
		if !strings.Contains(envText, "CTR_ENV=kept") || !strings.Contains(envText, "EXTRA=yes") {
			t.Fatalf("expected merged container env in nsenter env:\n%s", envText)
		}
	})
}
