//go:build linux

package linux

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	goruntime "runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/runtime"

	"github.com/vishvananda/netlink"
)

// TestMain 在特权测试触发 re-exec 自举时优先接管 __container-init__，
// 避免子进程进入 go test 框架参数解析流程而破坏双管道握手。
func TestMain(m *testing.M) {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case InitSentinel:
			RunContainerInit()
			return
		case ExecSentinel:
			RunContainerExec()
			return
		}
	}
	os.Exit(m.Run())
}

func TestHasContainerPrivilegesDetection(t *testing.T) {
	statusRaw, err := os.ReadFile("/proc/self/status")
	if err != nil {
		t.Fatalf("read /proc/self/status: %v", err)
	}
	var want bool
	found := false
	for _, line := range strings.Split(string(statusRaw), "\n") {
		if !strings.HasPrefix(line, "CapEff:") {
			continue
		}
		hexVal := strings.TrimSpace(strings.TrimPrefix(line, "CapEff:"))
		caps, parseErr := strconv.ParseUint(hexVal, 16, 64)
		if parseErr != nil {
			t.Fatalf("parse CapEff %q: %v", hexVal, parseErr)
		}
		const (
			bitNetAdmin = uint64(1) << 12
			bitSysAdmin = uint64(1) << 21
		)
		want = (caps & (bitNetAdmin | bitSysAdmin)) == (bitNetAdmin | bitSysAdmin)
		found = true
		break
	}
	if !found {
		t.Fatalf("CapEff line not found in /proc/self/status")
	}

	got := HasContainerPrivileges()
	if got != want {
		t.Fatalf("HasContainerPrivileges() = %v, want %v (from /proc/self/status)", got, want)
	}

	cases := []struct {
		name   string
		status string
		want   bool
	}{
		{
			name:   "both CAP_NET_ADMIN and CAP_SYS_ADMIN",
			status: "Name:\tapp\nCapEff:\t0000000000201000\n",
			want:   true,
		},
		{
			name:   "only CAP_SYS_ADMIN",
			status: "CapEff:\t0000000000200000\n",
			want:   false,
		},
		{
			name:   "only CAP_NET_ADMIN",
			status: "CapEff:\t0000000000001000\n",
			want:   false,
		},
		{
			name:   "zero caps",
			status: "CapEff:\t0000000000000000\n",
			want:   false,
		},
		{
			name:   "missing CapEff",
			status: "Name:\tapp\nPid:\t1\n",
			want:   false,
		},
		{
			name:   "malformed hex",
			status: "CapEff:\tzzzz\n",
			want:   false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if actual := parseCapEffHasPrivileges(tc.status); actual != tc.want {
				t.Fatalf("parseCapEffHasPrivileges(%q) = %v, want %v", tc.status, actual, tc.want)
			}
		})
	}
}

func TestInitProtocolAndEnvHelpers(t *testing.T) {
	t.Run("readSyncSignal", func(t *testing.T) {
		if err := readSyncSignal(strings.NewReader("1")); err != nil {
			t.Fatalf("expected nil on go signal '1', got %v", err)
		}
		if err := readSyncSignal(strings.NewReader("")); err == nil {
			t.Fatalf("expected error on EOF")
		}
		if err := readSyncSignal(strings.NewReader("0")); err == nil {
			t.Fatalf("expected error on unexpected signal byte")
		}
	})

	t.Run("readReadyError", func(t *testing.T) {
		if err := readReadyError(strings.NewReader("")); err != nil {
			t.Fatalf("expected nil on empty EOF (CLOEXEC success), got %v", err)
		}
		err := readReadyError(strings.NewReader("pivot_root failed: EPERM\n"))
		if err == nil || !strings.Contains(err.Error(), "pivot_root failed: EPERM") {
			t.Fatalf("expected wrapped init error, got %v", err)
		}
	})

	t.Run("buildInitEnv isolates host env and defaults PATH", func(t *testing.T) {
		t.Setenv("HOST_SECRET_SHOULD_NOT_LEAK", "topsecret")
		env, pathVal := buildInitEnv(map[string]string{"FOO": "bar", "AAA": "1"})
		if pathVal != defaultContainerPath {
			t.Fatalf("pathVal = %q, want %q", pathVal, defaultContainerPath)
		}
		joined := strings.Join(env, "\n")
		if strings.Contains(joined, "HOST_SECRET_SHOULD_NOT_LEAK") {
			t.Fatalf("host env leaked into container env: %v", env)
		}
		if !strings.Contains(joined, "FOO=bar") || !strings.Contains(joined, "AAA=1") || !strings.Contains(joined, "PATH="+defaultContainerPath) {
			t.Fatalf("unexpected container env: %v", env)
		}

		customEnv, customPath := buildInitEnv(map[string]string{"PATH": "/custom/bin"})
		if customPath != "/custom/bin" {
			t.Fatalf("customPath = %q, want /custom/bin", customPath)
		}
		if len(customEnv) != 1 || customEnv[0] != "PATH=/custom/bin" {
			t.Fatalf("unexpected custom env: %v", customEnv)
		}
	})

	t.Run("resolveExecutable", func(t *testing.T) {
		dir := t.TempDir()
		execPath := filepath.Join(dir, "hello")
		if err := os.WriteFile(execPath, []byte("#!/bin/sh\n"), 0o755); err != nil {
			t.Fatalf("write executable: %v", err)
		}
		nonExecPath := filepath.Join(dir, "plain")
		if err := os.WriteFile(nonExecPath, []byte("data"), 0o644); err != nil {
			t.Fatalf("write non-executable: %v", err)
		}

		got, err := resolveExecutable("hello", dir)
		if err != nil || got != execPath {
			t.Fatalf("resolveExecutable(hello) = (%q, %v), want (%q, nil)", got, err, execPath)
		}
		got, err = resolveExecutable(execPath, "")
		if err != nil || got != execPath {
			t.Fatalf("resolveExecutable(abs) = (%q, %v), want (%q, nil)", got, err, execPath)
		}
		if _, err := resolveExecutable("plain", dir); err == nil {
			t.Fatalf("expected error for non-executable file")
		}
		if _, err := resolveExecutable(dir, ""); err == nil {
			t.Fatalf("expected error for directory path")
		}
		if _, err := resolveExecutable("missing", dir); err == nil {
			t.Fatalf("expected error for missing executable")
		}
	})
}

func TestLinuxDriverValidationAndLifecycleUnprivileged(t *testing.T) {
	if _, err := NewDriver(Config{}); err == nil {
		t.Fatalf("expected error when StateDir is empty")
	}

	stateDir := t.TempDir()
	imgDir := t.TempDir()
	drv, err := NewDriver(Config{
		StateDir:      stateDir,
		BridgeName:    "rlunit0",
		BridgeCIDR:    "10.198.0.0/24",
		CgroupRoot:    filepath.Join(stateDir, "cgroup"),
		CgroupPrefix:  "rail-unit",
		PortAllocator: runtime.NewPortAllocator(39000, 39050, false),
	})
	if err != nil {
		t.Fatalf("NewDriver failed: %v", err)
	}
	var _ runtime.RuntimeDriver = drv

	if drv.Name() != "linux" {
		t.Fatalf("Name() = %q, want linux", drv.Name())
	}

	ctx := context.Background()
	list, err := drv.List(ctx)
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(list) != 0 {
		t.Fatalf("expected empty list, got %d", len(list))
	}

	if _, err := drv.Inspect(ctx, "missing"); !errors.Is(err, runtime.ErrContainerNotFound) {
		t.Fatalf("Inspect(missing) err = %v, want ErrContainerNotFound", err)
	}
	if _, err := drv.StreamLogs(ctx, "missing", false); !errors.Is(err, runtime.ErrContainerNotFound) {
		t.Fatalf("StreamLogs(missing) err = %v, want ErrContainerNotFound", err)
	}
	if err := drv.Stop(ctx, "missing", time.Second); err != nil {
		t.Fatalf("Stop(missing) should be idempotent, got %v", err)
	}
	if err := drv.Remove(ctx, "missing"); err != nil {
		t.Fatalf("Remove(missing) should be idempotent, got %v", err)
	}

	invalidSpecs := []struct {
		name string
		spec runtime.ContainerSpec
	}{
		{
			name: "empty id",
			spec: runtime.ContainerSpec{ID: "", Image: imgDir, Command: []string{"/bin/app"}},
		},
		{
			name: "path traversal id",
			spec: runtime.ContainerSpec{ID: "../escape", Image: imgDir, Command: []string{"/bin/app"}},
		},
		{
			name: "missing image",
			spec: runtime.ContainerSpec{ID: "c-no-img", Image: "", Command: []string{"/bin/app"}},
		},
		{
			name: "missing command",
			spec: runtime.ContainerSpec{ID: "c-no-cmd", Image: imgDir},
		},
		{
			name: "negative pids max",
			spec: runtime.ContainerSpec{ID: "c-neg-pids", Image: imgDir, Command: []string{"/bin/app"}, PidsMax: -1},
		},
		{
			name: "negative cpu millis",
			spec: runtime.ContainerSpec{ID: "c-neg-cpu", Image: imgDir, Command: []string{"/bin/app"}, Resources: domain.ResourceSpec{CPUMillis: -1}},
		},
		{
			name: "negative memory mb",
			spec: runtime.ContainerSpec{ID: "c-neg-mem", Image: imgDir, Command: []string{"/bin/app"}, Resources: domain.ResourceSpec{MemoryMB: -1}},
		},
		{
			name: "negative disk mb",
			spec: runtime.ContainerSpec{ID: "c-neg-disk", Image: imgDir, Command: []string{"/bin/app"}, Resources: domain.ResourceSpec{DiskMB: -1}},
		},
		{
			name: "overflow cpu millis",
			spec: runtime.ContainerSpec{ID: "c-ovf-cpu", Image: imgDir, Command: []string{"/bin/app"}, Resources: domain.ResourceSpec{CPUMillis: math.MaxInt64/cpuQuotaMultiplier + 1}},
		},
		{
			name: "overflow memory mb",
			spec: runtime.ContainerSpec{ID: "c-ovf-mem", Image: imgDir, Command: []string{"/bin/app"}, Resources: domain.ResourceSpec{MemoryMB: math.MaxInt64/bytesPerMB + 1}},
		},
	}
	for _, tc := range invalidSpecs {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := drv.CreateAndStart(ctx, tc.spec); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
			}
			if tc.spec.ID != "" && !strings.Contains(tc.spec.ID, "..") {
				containerDir := filepath.Join(stateDir, tc.spec.ID)
				if _, err := os.Stat(containerDir); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("invalid spec %s must not create containerDir %s (err=%v)", tc.name, containerDir, err)
				}
			}
		})
	}

	cancelledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := drv.CreateAndStart(cancelledCtx, runtime.ContainerSpec{
		ID:      "c-cancelled",
		Image:   imgDir,
		Command: []string{"/bin/app"},
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}

	if !HasContainerPrivileges() {
		_, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{
			ID:      "c-unpriv",
			Image:   imgDir,
			Command: []string{"/bin/app"},
		})
		if err == nil {
			t.Fatalf("expected privilege error without CAP_SYS_ADMIN/CAP_NET_ADMIN")
		}
		if !strings.Contains(err.Error(), "CAP_SYS_ADMIN") || !strings.Contains(err.Error(), "CAP_NET_ADMIN") {
			t.Fatalf("expected error mentioning CAP_SYS_ADMIN and CAP_NET_ADMIN, got %v", err)
		}
		after, listErr := drv.List(ctx)
		if listErr != nil || len(after) != 0 {
			t.Fatalf("expected no leaked container entry after unprivileged failure, got (%v, %v)", after, listErr)
		}
	}
}

func TestLinuxDriverPrivilegedIsolation(t *testing.T) {
	if !HasContainerPrivileges() {
		t.Skip("requires CAP_SYS_ADMIN")
	}

	tmpDir := t.TempDir()
	workloadBin := filepath.Join(tmpDir, "testworkload")
	repoRoot, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	buildCmd := exec.Command("go", "build", "-o", workloadBin, "./cmd/testworkload")
	buildCmd.Dir = repoRoot
	buildCmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build testworkload failed: %v\n%s", err, string(out))
	}

	imgDir := filepath.Join(tmpDir, "image")
	if err := BuildMinimalRootfs(imgDir, workloadBin); err != nil {
		t.Fatalf("BuildMinimalRootfs failed: %v", err)
	}

	bridgeName := fmt.Sprintf("rl%d", os.Getpid()%100000)
	defer func() {
		_ = deleteLinkIfExists(bridgeName)
	}()

	cgroupPrefix := fmt.Sprintf("rail-test-%d", os.Getpid())
	stateDir := filepath.Join(tmpDir, "state")
	drv, err := NewDriver(Config{
		StateDir:      stateDir,
		BridgeName:    bridgeName,
		BridgeCIDR:    "10.199.0.0/24",
		CgroupPrefix:  cgroupPrefix,
		PortAllocator: runtime.NewPortAllocator(38000, 38100, true),
		PidsMax:       128,
	})
	if err != nil {
		t.Fatalf("NewDriver failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// 1. 验证 PID/UTS/Mount/Env 隔离：info 模式应输出 PID=1、HOSTNAME=info-c1 与隔离根路径。
	const infoID = "info-c1"
	_, err = drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:      infoID,
		Epoch:   1,
		Image:   imgDir,
		Command: []string{"/bin/app", "-mode=info"},
		Env:     map[string]string{"RAIL_TEST": "isolated"},
		Resources: domain.ResourceSpec{
			CPUMillis: 500,
			MemoryMB:  128,
			DiskMB:    32,
		},
	})
	if err != nil {
		t.Fatalf("CreateAndStart info container failed: %v", err)
	}

	logCh, err := drv.StreamLogs(ctx, infoID, true)
	if err != nil {
		t.Fatalf("StreamLogs failed: %v", err)
	}
	var lines []string
	for line := range logCh {
		lines = append(lines, line.Line)
	}
	output := strings.Join(lines, "\n")
	if !strings.Contains(output, "PID=1 ") {
		t.Fatalf("expected PID=1 in container info output, got %q", output)
	}
	if !strings.Contains(output, "HOSTNAME="+infoID+" ") {
		t.Fatalf("expected HOSTNAME=%s in container info output, got %q", infoID, output)
	}
	if !strings.Contains(output, "RAIL_TEST=isolated") {
		t.Fatalf("expected custom env in container info output, got %q", output)
	}
	// 校验 ROOT= 严格等于 BuildMinimalRootfs 的最小根条目集合，防止 pivot_root 未生效时漏过宿主机根目录项（usr/var/home 等）。
	gotRootEntries, foundRoot := parseInfoRootEntries(output)
	wantRootEntries := []string{"bin", "dev", "etc", "proc", "sys", "tmp"}
	if !foundRoot || !reflect.DeepEqual(gotRootEntries, wantRootEntries) {
		t.Fatalf("expected isolated ROOT entries %v, got found=%v entries=%v (raw=%q)", wantRootEntries, foundRoot, gotRootEntries, output)
	}

	infoExited := false
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		st, err := drv.Inspect(ctx, infoID)
		if err != nil {
			t.Fatalf("Inspect info container failed: %v", err)
		}
		if st.State == runtime.StateExited {
			if st.ExitCode != 0 {
				t.Fatalf("expected exit code 0, got %d (msg=%s)", st.ExitCode, st.Message)
			}
			infoExited = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !infoExited {
		t.Fatalf("timed out waiting for info container %s to exit", infoID)
	}
	if err := drv.Stop(ctx, infoID, 2*time.Second); err != nil {
		t.Fatalf("Stop info container failed: %v", err)
	}
	if err := drv.Remove(ctx, infoID); err != nil {
		t.Fatalf("Remove info container failed: %v", err)
	}

	// 2. 验证网络命名空间、动态端口代理与完整资源回收。
	const serveID = "serve-c1"
	st, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:      serveID,
		Epoch:   1,
		Image:   imgDir,
		Command: []string{"/bin/app", "-mode=serve", "-addr=:8080"},
		Resources: domain.ResourceSpec{
			CPUMillis: 500,
			MemoryMB:  128,
			DiskMB:    32,
		},
		Ports: []domain.PortMapping{
			{ContainerPort: 8080, HostPort: 0, Protocol: "tcp"},
		},
	})
	if err != nil {
		t.Fatalf("CreateAndStart serve container failed: %v", err)
	}
	if len(st.AssignedPorts) != 1 || st.AssignedPorts[0].HostPort <= 0 {
		t.Fatalf("expected dynamic assigned host port, got %+v", st.AssignedPorts)
	}
	if st.Pid <= 0 {
		t.Fatalf("expected positive serve container pid, got %d", st.Pid)
	}
	hostPort := st.AssignedPorts[0].HostPort
	hostVeth, _ := vethPairNames(bridgeName, serveID)

	url := fmt.Sprintf("http://127.0.0.1:%d/", hostPort)
	httpClient := &http.Client{Timeout: time.Second}
	var body string
	httpDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(httpDeadline) {
		resp, reqErr := httpClient.Get(url)
		if reqErr == nil {
			raw, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				body = string(raw)
				break
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !strings.Contains(body, "hostname="+serveID) || !strings.Contains(body, "pid=1") {
		t.Fatalf("expected 200 OK body with hostname=%s pid=1, got %q", serveID, body)
	}

	// 2b. 在容器运行态验证 cgroup Stats 采样与命名空间 Exec（stdin/stdout/env/退出码 5）。
	stats1, err := drv.Stats(ctx, serveID)
	if err != nil {
		t.Fatalf("Stats serve container failed: %v", err)
	}
	if stats1.ContainerID != serveID || stats1.CPUPercent < 0 || stats1.MemoryBytes <= 0 {
		t.Fatalf("unexpected serve container stats: %+v", stats1)
	}

	var execOut, execErr bytes.Buffer
	exitCode, err := drv.Exec(ctx, serveID, runtime.ExecOptions{
		Command: []string{"/bin/app", "-mode=echo", "-code=5", "-env=EXEC_VAR"},
		Env:     map[string]string{"EXEC_VAR": "inside-ns"},
		Stdin:   strings.NewReader("ping-exec\n"),
		Stdout:  &execOut,
		Stderr:  &execErr,
	})
	if err != nil {
		t.Fatalf("Exec in isolated namespace failed: %v (stderr=%q)", err, execErr.String())
	}
	if exitCode != 5 {
		t.Fatalf("Exec exitCode = %d, want 5 (stdout=%q stderr=%q)", exitCode, execOut.String(), execErr.String())
	}
	if !strings.Contains(execOut.String(), "ECHO:ping-exec") || !strings.Contains(execOut.String(), "ENV:EXEC_VAR=inside-ns") {
		t.Fatalf("unexpected Exec stdout: %q (stderr=%q)", execOut.String(), execErr.String())
	}

	if err := drv.Stop(ctx, serveID, 3*time.Second); err != nil {
		t.Fatalf("Stop serve container failed: %v", err)
	}
	if err := drv.Remove(ctx, serveID); err != nil {
		t.Fatalf("Remove serve container failed: %v", err)
	}

	if killErr := syscall.Kill(st.Pid, 0); !errors.Is(killErr, syscall.ESRCH) {
		t.Fatalf("expected serve container pid %d to disappear (ESRCH), got %v", st.Pid, killErr)
	}
	serveDir := filepath.Join(stateDir, serveID)
	if _, err := os.Stat(serveDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected serve container dir %s to be deleted, got err=%v", serveDir, err)
	}
	if _, err := netlink.LinkByName(hostVeth); err == nil {
		t.Fatalf("expected host veth %s to be deleted after Stop/Remove", hostVeth)
	}
	if _, err := drv.cgroup.ReadMemoryUsage(serveID); err == nil {
		t.Fatalf("expected cgroup directory for %s to be removed", serveID)
	}
	ln, err := net.Listen("tcp", fmt.Sprintf("0.0.0.0:%d", hostPort))
	if err != nil {
		t.Fatalf("expected host port %d to be released after Stop/Remove, got %v", hostPort, err)
	}
	_ = ln.Close()
}

func parseInfoRootEntries(output string) ([]string, bool) {
	for _, field := range strings.Fields(output) {
		if strings.HasPrefix(field, "ROOT=") {
			raw := strings.TrimPrefix(field, "ROOT=")
			if raw == "" {
				return nil, true
			}
			return strings.Split(raw, ","), true
		}
	}
	return nil, false
}

func newTestDriverForLifecycle(t *testing.T) (*Driver, string) {
	t.Helper()
	stateDir := t.TempDir()
	drv, err := NewDriver(Config{
		StateDir:      stateDir,
		BridgeName:    "rlhook0",
		BridgeCIDR:    "10.197.0.0/24",
		CgroupRoot:    filepath.Join(stateDir, "cgroup"),
		CgroupPrefix:  "rail-hook",
		PortAllocator: runtime.NewPortAllocator(39100, 39150, false),
	})
	if err != nil {
		t.Fatalf("NewDriver failed: %v", err)
	}
	return drv, stateDir
}

func seedExitedContainer(t *testing.T, drv *Driver, stateDir, id string) string {
	t.Helper()
	containerDir := filepath.Join(stateDir, id)
	markerPath := filepath.Join(containerDir, "rootfs", "marker.txt")
	if err := os.MkdirAll(filepath.Dir(markerPath), 0o755); err != nil {
		t.Fatalf("mkdir marker parent: %v", err)
	}
	if err := os.WriteFile(markerPath, []byte("ok"), 0o644); err != nil {
		t.Fatalf("write marker: %v", err)
	}

	done := make(chan struct{})
	close(done)
	drv.mu.Lock()
	drv.containers[id] = &linuxContainer{
		status: runtime.RuntimeStatus{
			ID:        id,
			State:     runtime.StateExited,
			UpdatedAt: time.Now(),
		},
		containerDir: containerDir,
		exited:       true,
		done:         done,
		logs:         newLogBuffer(8),
	}
	drv.mu.Unlock()
	return containerDir
}

func TestLinuxDriverRemoveConcurrencyAndRetry(t *testing.T) {
	ctx := context.Background()
	imgDir := t.TempDir()

	t.Run("in-flight remove blocks CreateAndStart, waits concurrent Remove, respects ctx, and retries after failure", func(t *testing.T) {
		drv, stateDir := newTestDriverForLifecycle(t)
		const id = "rm-concurrent"
		containerDir := seedExitedContainer(t, drv, stateDir, id)

		entered := make(chan struct{})
		release := make(chan struct{})
		var attempts atomic.Int32
		drv.hasPrivilegesFn = func() bool { return true }
		drv.teardownNetworkFn = func(gotID string) error {
			if gotID != id {
				return fmt.Errorf("unexpected id %s", gotID)
			}
			n := attempts.Add(1)
			if n == 1 {
				close(entered)
				<-release
				return errors.New("transient netlink busy")
			}
			return nil
		}

		rm1ErrCh := make(chan error, 1)
		go func() {
			rm1ErrCh <- drv.Remove(ctx, id)
		}()

		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for first Remove to enter teardown")
		}

		// 清理进行中时同名 CreateAndStart 必须被 ErrContainerExists 拒绝，防止覆盖条目或并发重建。
		if _, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{
			ID:      id,
			Image:   imgDir,
			Command: []string{"/bin/app"},
		}); !errors.Is(err, runtime.ErrContainerExists) {
			t.Fatalf("CreateAndStart during Remove err = %v, want ErrContainerExists", err)
		}

		// 并发 Remove 必须等待清理完成后再返回，不能提前返回 nil。
		rm2ErrCh := make(chan error, 1)
		go func() {
			rm2ErrCh <- drv.Remove(ctx, id)
		}()
		select {
		case err := <-rm2ErrCh:
			t.Fatalf("concurrent Remove returned early while teardown in progress: %v", err)
		case <-time.After(80 * time.Millisecond):
		}

		// 等待中的 Remove 若 ctx 取消，必须及时返回 ctx.Err()。
		cancelCtx, cancel := context.WithTimeout(ctx, 40*time.Millisecond)
		defer cancel()
		if err := drv.Remove(cancelCtx, id); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("cancelled concurrent Remove err = %v, want DeadlineExceeded", err)
		}

		close(release)

		rm1Err := <-rm1ErrCh
		if rm1Err == nil || !strings.Contains(rm1Err.Error(), "transient netlink busy") {
			t.Fatalf("first Remove err = %v, want transient netlink busy", rm1Err)
		}
		if err := <-rm2ErrCh; err != nil {
			t.Fatalf("second Remove after first failure should retry and succeed, got %v", err)
		}
		if got := attempts.Load(); got != 2 {
			t.Fatalf("teardown attempts = %d, want 2", got)
		}
		if _, err := drv.Inspect(ctx, id); !errors.Is(err, runtime.ErrContainerNotFound) {
			t.Fatalf("expected %s to be deleted after retry success, got %v", id, err)
		}
		if _, err := os.Stat(containerDir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected containerDir %s to be removed, got err=%v", containerDir, err)
		}
	})

	t.Run("failed remove preserves entry for subsequent retry", func(t *testing.T) {
		drv, stateDir := newTestDriverForLifecycle(t)
		const id = "rm-retry"
		containerDir := seedExitedContainer(t, drv, stateDir, id)

		var attempts atomic.Int32
		drv.teardownNetworkFn = func(string) error {
			if attempts.Add(1) == 1 {
				return errors.New("boom")
			}
			return nil
		}

		if err := drv.Remove(ctx, id); err == nil || !strings.Contains(err.Error(), "boom") {
			t.Fatalf("first Remove err = %v, want boom", err)
		}
		if _, err := drv.Inspect(ctx, id); err != nil {
			t.Fatalf("expected entry %s to remain after failed Remove, got %v", id, err)
		}
		drv.mu.Lock()
		entry := drv.containers[id]
		removing := entry != nil && entry.removing
		removeDoneSet := entry != nil && entry.removeDone != nil
		drv.mu.Unlock()
		if removing || removeDoneSet {
			t.Fatalf("expected removing=%v removeDoneSet=%v to be reset after failure", removing, removeDoneSet)
		}

		if err := drv.Remove(ctx, id); err != nil {
			t.Fatalf("retry Remove err = %v, want nil", err)
		}
		if got := attempts.Load(); got != 2 {
			t.Fatalf("teardown attempts = %d, want 2", got)
		}
		if _, err := drv.Inspect(ctx, id); !errors.Is(err, runtime.ErrContainerNotFound) {
			t.Fatalf("expected entry %s removed after retry, got %v", id, err)
		}
		if _, err := os.Stat(containerDir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected containerDir %s deleted after retry, got err=%v", containerDir, err)
		}
	})

	t.Run("concurrent remove returns nil once first remove succeeds without duplicate teardown", func(t *testing.T) {
		drv, stateDir := newTestDriverForLifecycle(t)
		const id = "rm-dedup"
		containerDir := seedExitedContainer(t, drv, stateDir, id)

		entered := make(chan struct{})
		release := make(chan struct{})
		var attempts atomic.Int32
		drv.teardownNetworkFn = func(string) error {
			attempts.Add(1)
			close(entered)
			<-release
			return nil
		}

		rm1ErrCh := make(chan error, 1)
		go func() {
			rm1ErrCh <- drv.Remove(ctx, id)
		}()
		select {
		case <-entered:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for first Remove to enter teardown")
		}

		rm2ErrCh := make(chan error, 1)
		go func() {
			rm2ErrCh <- drv.Remove(ctx, id)
		}()
		select {
		case err := <-rm2ErrCh:
			t.Fatalf("second Remove returned before first finished: %v", err)
		case <-time.After(80 * time.Millisecond):
		}

		close(release)
		if err := <-rm1ErrCh; err != nil {
			t.Fatalf("first Remove err = %v, want nil", err)
		}
		if err := <-rm2ErrCh; err != nil {
			t.Fatalf("second Remove err = %v, want nil", err)
		}
		if got := attempts.Load(); got != 1 {
			t.Fatalf("teardown attempts = %d, want 1", got)
		}
		if _, err := drv.Inspect(ctx, id); !errors.Is(err, runtime.ErrContainerNotFound) {
			t.Fatalf("expected entry %s removed, got %v", id, err)
		}
		if _, err := os.Stat(containerDir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected containerDir %s deleted, got err=%v", containerDir, err)
		}
	})
}

func TestReapProcessDrainsIOBeforeClosingDone(t *testing.T) {
	drv, stateDir := newTestDriverForLifecycle(t)
	drv.teardownNetworkFn = func(string) error { return nil }

	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	defer stdoutW.Close()

	stderrR, stderrW, err := os.Pipe()
	if err != nil {
		_ = stdoutR.Close()
		t.Fatalf("stderr pipe: %v", err)
	}
	_ = stderrW.Close()

	cmd := exec.Command("sh", "-c", "exit 0")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		_ = stdoutR.Close()
		_ = stderrR.Close()
		t.Fatalf("start child: %v", err)
	}

	const id = "reap-drain"
	entry := &linuxContainer{
		status: runtime.RuntimeStatus{
			ID:        id,
			State:     runtime.StateRunning,
			Pid:       cmd.Process.Pid,
			UpdatedAt: time.Now(),
		},
		containerDir: filepath.Join(stateDir, id),
		pgid:         cmd.Process.Pid,
		done:         make(chan struct{}),
		logs:         newLogBuffer(16),
	}
	drv.mu.Lock()
	drv.containers[id] = entry
	drv.mu.Unlock()

	var ioWG sync.WaitGroup
	ioWG.Add(2)
	go pumpStream(stdoutR, "stdout", entry.logs, &ioWG)
	go pumpStream(stderrR, "stderr", entry.logs, &ioWG)

	go drv.reapProcess(id, entry, cmd, cmd.Process.Pid, stdoutR, stderrR, &ioWG)

	// 保持 stdoutW 打开短暂时间（远小于 ioDrainTimeout），验证 reapProcess 不会在 drainIO 完成前提前关闭 entry.done。
	select {
	case <-entry.done:
		t.Fatalf("entry.done closed before stdout pipe was drained")
	case <-time.After(60 * time.Millisecond):
	}

	if _, err := stdoutW.Write([]byte("tail-output\n")); err != nil {
		t.Fatalf("write tail output: %v", err)
	}
	if err := stdoutW.Close(); err != nil {
		t.Fatalf("close stdoutW: %v", err)
	}

	select {
	case <-entry.done:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for entry.done after closing stdoutW")
	}

	// 模拟 Stop 返回后调用方立即 Remove 关闭 entry.logs：末尾输出必须已经落入缓冲。
	entry.logs.Close()
	ch, err := drv.StreamLogs(context.Background(), id, false)
	if err != nil {
		t.Fatalf("StreamLogs failed: %v", err)
	}
	var got []string
	for line := range ch {
		got = append(got, line.Line)
	}
	if len(got) != 1 || got[0] != "tail-output" {
		t.Fatalf("expected captured tail-output, got %v", got)
	}
}

func setupSimulatedV2CgroupRoot(t *testing.T) string {
	t.Helper()
	cgRoot := filepath.Join(t.TempDir(), "cgroup")
	if err := os.MkdirAll(cgRoot, 0o755); err != nil {
		t.Fatalf("mkdir simulated cgroup root: %v", err)
	}
	if err := os.WriteFile(filepath.Join(cgRoot, "cgroup.controllers"), []byte("cpu memory pids\n"), 0o644); err != nil {
		t.Fatalf("write cgroup.controllers: %v", err)
	}
	return cgRoot
}

// TestCreateAndStartRollbackDoesNotDoubleTeardown 验证各启动阶段失败时的回滚语义与单次 teardown。
// 注意：以下 3 个子测试均通过 buildSysProcAttrFn 去掉命名空间隔离标记以在无特权主机跑通启动流程，
// 且都在向 syncW 写入 "1" 之前触发 abortAndRollback（子测试 1/2 分别在 Apply/Setup 失败，
// 子测试 3 由 syncW.Write 前的命名空间隔离守卫拒绝放行；不在 provisionNetFn 中调用 cancel，
// 因为 NetworkManager.Setup 会在返回前检查 setupCtx.Err() 并以 netAttempted=false 提前回滚），
// 因此即便在特权/root 主机上运行，子进程也只会在 syncPipe EOF 处安全退出，绝不会执行 sethostname/pivot_root。
func TestCreateAndStartRollbackDoesNotDoubleTeardown(t *testing.T) {
	ctx := context.Background()
	imgDir := t.TempDir()

	t.Run("cgroup apply failure skips both cgroup destroy and network teardown", func(t *testing.T) {
		stateDir := t.TempDir()
		cgRoot := setupSimulatedV2CgroupRoot(t)
		const (
			id     = "rb-cg-fail"
			prefix = "rail-rb-cg"
		)
		// 预先建立 groupDir 并将 cpu.max 建为目录，使 WriteFile 在 root 下也确定性失败；
		// 校验 Apply 失败回滚时既不调用 teardownNetwork，也不误删预先存在的 groupDir。
		groupDir := filepath.Join(cgRoot, prefix, id)
		if err := os.MkdirAll(filepath.Join(groupDir, "cpu.max"), 0o755); err != nil {
			t.Fatalf("prepare failing cpu.max dir: %v", err)
		}

		drv, err := NewDriver(Config{
			StateDir:      stateDir,
			BridgeName:    "rlrbcg0",
			BridgeCIDR:    "10.196.1.0/24",
			CgroupRoot:    cgRoot,
			CgroupPrefix:  prefix,
			PortAllocator: runtime.NewPortAllocator(39200, 39210, false),
		})
		if err != nil {
			t.Fatalf("NewDriver failed: %v", err)
		}
		var teardownCalls atomic.Int32
		drv.hasPrivilegesFn = func() bool { return true }
		drv.buildSysProcAttrFn = func() *syscall.SysProcAttr { return &syscall.SysProcAttr{Setpgid: true} }
		drv.teardownNetworkFn = func(string) error {
			teardownCalls.Add(1)
			return nil
		}

		_, err = drv.CreateAndStart(ctx, runtime.ContainerSpec{
			ID:        id,
			Image:     imgDir,
			Command:   []string{"/nonexistent/app"},
			Resources: domain.ResourceSpec{CPUMillis: 100},
		})
		if err == nil || !strings.Contains(err.Error(), "apply cgroup") {
			t.Fatalf("expected apply cgroup error, got %v", err)
		}
		if got := teardownCalls.Load(); got != 0 {
			t.Fatalf("expected 0 teardownNetwork calls on cgroup failure, got %d", got)
		}
		if _, statErr := os.Stat(groupDir); statErr != nil {
			t.Fatalf("expected pre-existing groupDir %s to remain untouched (err=%v)", groupDir, statErr)
		}
		if _, statErr := os.Stat(filepath.Join(stateDir, id)); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected containerDir removed after rollback, got %v", statErr)
		}
	})

	t.Run("network setup failure skips secondary teardownNetwork and destroys cgroup", func(t *testing.T) {
		stateDir := t.TempDir()
		cgRoot := setupSimulatedV2CgroupRoot(t)
		const (
			id     = "rb-net-fail"
			prefix = "rail-rb-net"
		)
		drv, err := NewDriver(Config{
			StateDir:      stateDir,
			BridgeName:    "rlrbnt0",
			BridgeCIDR:    "10.196.2.0/24",
			CgroupRoot:    cgRoot,
			CgroupPrefix:  prefix,
			PortAllocator: runtime.NewPortAllocator(39220, 39230, false),
		})
		if err != nil {
			t.Fatalf("NewDriver failed: %v", err)
		}
		var teardownCalls atomic.Int32
		drv.hasPrivilegesFn = func() bool { return true }
		drv.buildSysProcAttrFn = func() *syscall.SysProcAttr { return &syscall.SysProcAttr{Setpgid: true} }
		drv.teardownNetworkFn = func(string) error {
			teardownCalls.Add(1)
			return nil
		}
		drv.network.provisionNetFn = func(ctx context.Context, containerID string, pid int, hostName, peerName string, containerIPNet *net.IPNet) (bool, error) {
			return false, errors.New("injected net setup failure")
		}

		_, err = drv.CreateAndStart(ctx, runtime.ContainerSpec{
			ID:        id,
			Image:     imgDir,
			Command:   []string{"/nonexistent/app"},
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64},
		})
		if err == nil || !strings.Contains(err.Error(), "injected net setup failure") {
			t.Fatalf("expected injected net setup failure, got %v", err)
		}
		if got := teardownCalls.Load(); got != 0 {
			t.Fatalf("expected 0 teardownNetwork calls when Setup fails, got %d", got)
		}
		groupDir := filepath.Join(cgRoot, prefix, id)
		if _, statErr := os.Stat(groupDir); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected cgroup dir %s destroyed on network setup failure, got %v", groupDir, statErr)
		}
		if _, statErr := os.Stat(filepath.Join(stateDir, id)); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected containerDir removed after rollback, got %v", statErr)
		}
	})

	t.Run("failure after network setup succeeds invokes teardownNetwork hook once", func(t *testing.T) {
		stateDir := t.TempDir()
		cgRoot := setupSimulatedV2CgroupRoot(t)
		const (
			id     = "rb-post-net-fail"
			prefix = "rail-rb-post"
		)
		drv, err := NewDriver(Config{
			StateDir:      stateDir,
			BridgeName:    "rlrbps0",
			BridgeCIDR:    "10.196.3.0/24",
			CgroupRoot:    cgRoot,
			CgroupPrefix:  prefix,
			PortAllocator: runtime.NewPortAllocator(39240, 39250, false),
		})
		if err != nil {
			t.Fatalf("NewDriver failed: %v", err)
		}
		var teardownCalls atomic.Int32
		drv.hasPrivilegesFn = func() bool { return true }
		drv.buildSysProcAttrFn = func() *syscall.SysProcAttr { return &syscall.SysProcAttr{Setpgid: true} }
		drv.teardownNetworkFn = func(gotID string) error {
			teardownCalls.Add(1)
			return drv.network.Teardown(gotID)
		}
		drv.network.provisionNetFn = func(ctx context.Context, containerID string, pid int, hostName, peerName string, containerIPNet *net.IPNet) (bool, error) {
			return false, nil
		}

		// Setup 成功后不向 syncPipe 写入 "1"：由 CreateAndStart 的命名空间隔离守卫在放行前拒绝，
		// 既确保特权/root 主机上子进程绝不在宿主机命名空间执行 sethostname/pivot_root，
		// 也确定性覆盖 Setup 成功后的 abortAndRollback(true, true, err) 回滚路径。
		_, err = drv.CreateAndStart(ctx, runtime.ContainerSpec{
			ID:        id,
			Image:     imgDir,
			Command:   []string{"/nonexistent/app"},
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64},
		})
		if err == nil || !strings.Contains(err.Error(), "without UTS/Mount namespace isolation") {
			t.Fatalf("expected namespace isolation refusal after network setup succeeded, got %v", err)
		}
		if got := teardownCalls.Load(); got != 1 {
			t.Fatalf("expected exactly 1 teardownNetwork hook call after Setup succeeded, got %d", got)
		}
		groupDir := filepath.Join(cgRoot, prefix, id)
		if _, statErr := os.Stat(groupDir); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected cgroup dir %s destroyed on post-setup failure, got %v", groupDir, statErr)
		}
		if _, statErr := os.Stat(filepath.Join(stateDir, id)); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected containerDir removed after rollback, got %v", statErr)
		}
	})
}

func TestSignalIfAliveAndStopEntryGuards(t *testing.T) {
	ctx := context.Background()

	t.Run("signalIfAlive skips underlying signal once entry is reaped", func(t *testing.T) {
		drv, _ := newTestDriverForLifecycle(t)
		var sigCalls atomic.Int32
		drv.signalPGIDFn = func(pgid int, sig syscall.Signal) error {
			sigCalls.Add(1)
			return nil
		}

		entry := &linuxContainer{
			pgid: 4242,
			done: make(chan struct{}),
			logs: newLogBuffer(4),
		}
		sent, err := drv.signalIfAlive(entry, entry.pgid, syscall.SIGTERM)
		if err != nil || !sent || sigCalls.Load() != 1 {
			t.Fatalf("alive entry should send signal: sent=%v err=%v calls=%d", sent, err, sigCalls.Load())
		}

		entry.sigMu.Lock()
		entry.reaped = true
		entry.sigMu.Unlock()

		sent, err = drv.signalIfAlive(entry, entry.pgid, syscall.SIGKILL)
		if err != nil || sent || sigCalls.Load() != 1 {
			t.Fatalf("reaped entry must not send signal: sent=%v err=%v calls=%d", sent, err, sigCalls.Load())
		}

		// Stop 发现已 reaped 时不应发信号也不必等待 gracePeriod，应直接等待 entry.done 收敛。
		drv.mu.Lock()
		drv.containers["reaped-stop"] = entry
		drv.mu.Unlock()
		stopDone := make(chan error, 1)
		go func() {
			stopDone <- drv.Stop(ctx, "reaped-stop", 5*time.Second)
		}()
		time.Sleep(40 * time.Millisecond)
		close(entry.done)
		select {
		case err := <-stopDone:
			if err != nil {
				t.Fatalf("Stop on reaped entry failed: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("Stop did not return promptly after done closed")
		}
		if got := sigCalls.Load(); got != 1 {
			t.Fatalf("Stop sent unexpected signal to reaped pgid: calls=%d", got)
		}
	})

	t.Run("stopEntry ignores replacement container when target mismatches", func(t *testing.T) {
		drv, _ := newTestDriverForLifecycle(t)
		var sigCalls atomic.Int32
		drv.signalPGIDFn = func(pgid int, sig syscall.Signal) error {
			sigCalls.Add(1)
			return nil
		}

		stale := &linuxContainer{pgid: 1111, done: make(chan struct{}), logs: newLogBuffer(4)}
		replacement := &linuxContainer{pgid: 2222, done: make(chan struct{}), logs: newLogBuffer(4)}
		drv.mu.Lock()
		drv.containers["shared-id"] = replacement
		drv.mu.Unlock()

		if err := drv.stopEntry(ctx, "shared-id", stale, time.Second); err != nil {
			t.Fatalf("stopEntry with stale target failed: %v", err)
		}
		if got := sigCalls.Load(); got != 0 {
			t.Fatalf("stopEntry signaled replacement container: calls=%d", got)
		}
	})

	t.Run("reapProcess marks reaped before slow teardown so concurrent Stop skips signal", func(t *testing.T) {
		drv, stateDir := newTestDriverForLifecycle(t)
		teardownEntered := make(chan struct{})
		releaseTeardown := make(chan struct{})
		drv.teardownNetworkFn = func(string) error {
			close(teardownEntered)
			<-releaseTeardown
			return nil
		}
		var sigCalls atomic.Int32
		drv.signalPGIDFn = func(pgid int, sig syscall.Signal) error {
			sigCalls.Add(1)
			return nil
		}

		stdoutR, stdoutW, err := os.Pipe()
		if err != nil {
			t.Fatalf("stdout pipe: %v", err)
		}
		_ = stdoutW.Close()
		stderrR, stderrW, err := os.Pipe()
		if err != nil {
			_ = stdoutR.Close()
			t.Fatalf("stderr pipe: %v", err)
		}
		_ = stderrW.Close()

		cmd := exec.Command("sh", "-c", "exit 0")
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := cmd.Start(); err != nil {
			_ = stdoutR.Close()
			_ = stderrR.Close()
			t.Fatalf("start child: %v", err)
		}

		const id = "reap-no-sig"
		entry := &linuxContainer{
			status: runtime.RuntimeStatus{
				ID:        id,
				State:     runtime.StateRunning,
				Pid:       cmd.Process.Pid,
				UpdatedAt: time.Now(),
			},
			containerDir: filepath.Join(stateDir, id),
			pgid:         cmd.Process.Pid,
			done:         make(chan struct{}),
			logs:         newLogBuffer(8),
		}
		drv.mu.Lock()
		drv.containers[id] = entry
		drv.mu.Unlock()

		var ioWG sync.WaitGroup
		ioWG.Add(2)
		go pumpStream(stdoutR, "stdout", entry.logs, &ioWG)
		go pumpStream(stderrR, "stderr", entry.logs, &ioWG)
		go drv.reapProcess(id, entry, cmd, cmd.Process.Pid, stdoutR, stderrR, &ioWG)

		select {
		case <-teardownEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for reapProcess to enter teardown")
		}
		beforeStopCalls := sigCalls.Load()

		stopDone := make(chan error, 1)
		go func() {
			stopDone <- drv.Stop(ctx, id, time.Second)
		}()
		select {
		case err := <-stopDone:
			t.Fatalf("Stop returned before teardown finished (err=%v)", err)
		case <-time.After(50 * time.Millisecond):
		}
		if after := sigCalls.Load(); after != beforeStopCalls {
			t.Fatalf("Stop sent signal after cmd.Wait reaped process: before=%d after=%d", beforeStopCalls, after)
		}

		close(releaseTeardown)
		if err := <-stopDone; err != nil {
			t.Fatalf("Stop failed: %v", err)
		}
	})

	t.Run("reapProcess does not hold sigMu when waitid fails so Stop can signal", func(t *testing.T) {
		drv, stateDir := newTestDriverForLifecycle(t)
		waitIDEntered := make(chan struct{})
		drv.waitMainProcessFn = func(pid int) error {
			close(waitIDEntered)
			return syscall.EPERM
		}
		var sigCalls atomic.Int32
		drv.signalPGIDFn = func(pgid int, sig syscall.Signal) error {
			sigCalls.Add(1)
			return signalProcessGroup(pgid, sig)
		}

		stdoutR, stdoutW, err := os.Pipe()
		if err != nil {
			t.Fatalf("stdout pipe: %v", err)
		}
		_ = stdoutW.Close()
		stderrR, stderrW, err := os.Pipe()
		if err != nil {
			_ = stdoutR.Close()
			t.Fatalf("stderr pipe: %v", err)
		}
		_ = stderrW.Close()

		// 启动仍在运行的进程组；若 reapProcess 在 waitid 返回 EPERM 后仍持 sigMu 阻塞于 cmd.Wait()，
		// 并发 Stop 将永远卡在 entry.sigMu.Lock() 而无法发出 SIGTERM 唤醒退出。
		cmd := exec.Command("sh", "-c", "sleep 30")
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := cmd.Start(); err != nil {
			_ = stdoutR.Close()
			_ = stderrR.Close()
			t.Fatalf("start child: %v", err)
		}
		defer func() {
			_ = signalProcessGroup(cmd.Process.Pid, syscall.SIGKILL)
		}()

		const id = "reap-waitid-eperm"
		entry := &linuxContainer{
			status: runtime.RuntimeStatus{
				ID:        id,
				State:     runtime.StateRunning,
				Pid:       cmd.Process.Pid,
				UpdatedAt: time.Now(),
			},
			containerDir: filepath.Join(stateDir, id),
			pgid:         cmd.Process.Pid,
			done:         make(chan struct{}),
			logs:         newLogBuffer(8),
		}
		drv.mu.Lock()
		drv.containers[id] = entry
		drv.mu.Unlock()

		var ioWG sync.WaitGroup
		ioWG.Add(2)
		go pumpStream(stdoutR, "stdout", entry.logs, &ioWG)
		go pumpStream(stderrR, "stderr", entry.logs, &ioWG)
		go drv.reapProcess(id, entry, cmd, cmd.Process.Pid, stdoutR, stderrR, &ioWG)

		select {
		case <-waitIDEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for reapProcess to invoke waitid")
		}
		// 留出短暂窗口确保 reapProcess 已进入无锁 cmd.Wait() 阻塞态。
		time.Sleep(50 * time.Millisecond)

		stopDone := make(chan error, 1)
		go func() {
			stopDone <- drv.Stop(ctx, id, time.Second)
		}()
		select {
		case err := <-stopDone:
			if err != nil {
				t.Fatalf("Stop failed: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Stop deadlocked waiting for sigMu while reapProcess blocked in cmd.Wait")
		}
		if got := sigCalls.Load(); got == 0 {
			t.Fatal("expected Stop to send termination signal while reapProcess waited without sigMu")
		}
		entry.sigMu.Lock()
		reaped := entry.reaped
		entry.sigMu.Unlock()
		if !reaped {
			t.Fatal("expected entry.reaped to be true after reapProcess completed")
		}
	})

	t.Run("reapProcess skips kill and reaps under sigMu on ECHILD", func(t *testing.T) {
		drv, stateDir := newTestDriverForLifecycle(t)
		drv.waitMainProcessFn = func(pid int) error {
			return syscall.ECHILD
		}
		var sigCalls atomic.Int32
		drv.signalPGIDFn = func(pgid int, sig syscall.Signal) error {
			sigCalls.Add(1)
			return nil
		}

		stdoutR, stdoutW, err := os.Pipe()
		if err != nil {
			t.Fatalf("stdout pipe: %v", err)
		}
		_ = stdoutW.Close()
		stderrR, stderrW, err := os.Pipe()
		if err != nil {
			_ = stdoutR.Close()
			t.Fatalf("stderr pipe: %v", err)
		}
		_ = stderrW.Close()

		cmd := exec.Command("sh", "-c", "exit 0")
		cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		if err := cmd.Start(); err != nil {
			_ = stdoutR.Close()
			_ = stderrR.Close()
			t.Fatalf("start child: %v", err)
		}

		const id = "reap-waitid-echild"
		entry := &linuxContainer{
			status: runtime.RuntimeStatus{
				ID:        id,
				State:     runtime.StateRunning,
				Pid:       cmd.Process.Pid,
				UpdatedAt: time.Now(),
			},
			containerDir: filepath.Join(stateDir, id),
			pgid:         cmd.Process.Pid,
			done:         make(chan struct{}),
			logs:         newLogBuffer(8),
		}
		drv.mu.Lock()
		drv.containers[id] = entry
		drv.mu.Unlock()

		var ioWG sync.WaitGroup
		ioWG.Add(2)
		go pumpStream(stdoutR, "stdout", entry.logs, &ioWG)
		go pumpStream(stderrR, "stderr", entry.logs, &ioWG)
		drv.reapProcess(id, entry, cmd, cmd.Process.Pid, stdoutR, stderrR, &ioWG)

		if got := sigCalls.Load(); got != 0 {
			t.Fatalf("expected 0 signals when waitid returned ECHILD, got %d", got)
		}
		entry.sigMu.Lock()
		reaped := entry.reaped
		entry.sigMu.Unlock()
		if !reaped {
			t.Fatal("expected entry.reaped to be true after ECHILD reap")
		}
	})
}

type stubCgroupManager struct {
	mu          sync.Mutex
	statsSeq    []CgroupStats
	statsIdx    int
	statsErr    error
	attachErr   error
	attachFn    func(id string, pid int) error
	attachCalls []int
	attachIDs   []string
}

func (s *stubCgroupManager) DetectVersion() CgroupVersion { return CgroupV2 }
func (s *stubCgroupManager) Apply(string, int, domain.ResourceSpec, int64) error {
	return nil
}
func (s *stubCgroupManager) Destroy(string) error { return nil }
func (s *stubCgroupManager) ReadMemoryUsage(string) (int64, error) {
	return 0, nil
}
func (s *stubCgroupManager) ReadStats(string) (CgroupStats, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.statsErr != nil {
		return CgroupStats{}, s.statsErr
	}
	if len(s.statsSeq) == 0 {
		return CgroupStats{}, nil
	}
	idx := s.statsIdx
	if idx >= len(s.statsSeq) {
		idx = len(s.statsSeq) - 1
	}
	s.statsIdx++
	return s.statsSeq[idx], nil
}
func (s *stubCgroupManager) AttachPID(id string, pid int) error {
	s.mu.Lock()
	s.attachIDs = append(s.attachIDs, id)
	s.attachCalls = append(s.attachCalls, pid)
	fn := s.attachFn
	err := s.attachErr
	s.mu.Unlock()
	if fn != nil {
		return fn(id, pid)
	}
	return err
}

func TestLinuxDriverStatsCalculationAndExitedZero(t *testing.T) {
	ctx := context.Background()
	drv, stateDir := newTestDriverForLifecycle(t)

	if _, err := drv.Stats(ctx, "missing"); !errors.Is(err, runtime.ErrContainerNotFound) {
		t.Fatalf("Stats(missing) err = %v, want ErrContainerNotFound", err)
	}

	stub := &stubCgroupManager{
		statsSeq: []CgroupStats{
			{CPUUsageNanos: 100_000_000, MemoryBytes: 1024, MemoryLimitBytes: 4096, PidsCurrent: 2, PidsLimit: 64},
			{CPUUsageNanos: 120_000_000, MemoryBytes: 2048, MemoryLimitBytes: 4096, PidsCurrent: 3, PidsLimit: 64},
		},
	}
	drv.cgroup = stub

	const runID = "stats-running"
	drv.mu.Lock()
	drv.containers[runID] = &linuxContainer{
		status: runtime.RuntimeStatus{
			ID:        runID,
			Epoch:     7,
			State:     runtime.StateRunning,
			Pid:       4242,
			UpdatedAt: time.Now(),
		},
		containerDir: filepath.Join(stateDir, runID),
		done:         make(chan struct{}),
		logs:         newLogBuffer(8),
	}
	drv.mu.Unlock()

	s1, err := drv.Stats(ctx, runID)
	if err != nil {
		t.Fatalf("first Stats failed: %v", err)
	}
	if s1.CPUPercent != 0 || s1.Epoch != 7 || s1.MemoryBytes != 1024 || s1.PidsCurrent != 2 {
		t.Fatalf("unexpected first stats: %+v", s1)
	}

	time.Sleep(15 * time.Millisecond)
	s2, err := drv.Stats(ctx, runID)
	if err != nil {
		t.Fatalf("second Stats failed: %v", err)
	}
	if s2.CPUPercent <= 0 || s2.MemoryBytes != 2048 || s2.PidsCurrent != 3 || s2.CPUUsageNanos != 120_000_000 {
		t.Fatalf("expected positive CPUPercent and updated metrics on second sample, got %+v", s2)
	}

	// 容器退出后必须返回零 CPUPercent，不因 cgroup 消失报错。
	const exitID = "stats-exited"
	seedExitedContainer(t, drv, stateDir, exitID)
	stub.mu.Lock()
	stub.statsErr = os.ErrNotExist
	stub.mu.Unlock()

	sExit, err := drv.Stats(ctx, exitID)
	if err != nil {
		t.Fatalf("Stats(exited) failed: %v", err)
	}
	if sExit.CPUPercent != 0 || sExit.CPUUsageNanos != 0 || sExit.MemoryBytes != 0 {
		t.Fatalf("expected zero stats for exited container, got %+v", sExit)
	}
}

func TestLinuxDriverExecValidationAndPrivileged(t *testing.T) {
	ctx := context.Background()
	drv, stateDir := newTestDriverForLifecycle(t)

	if _, err := drv.Exec(ctx, "missing", runtime.ExecOptions{Command: []string{"/bin/echo"}}); !errors.Is(err, runtime.ErrContainerNotFound) {
		t.Fatalf("Exec(missing) err = %v, want ErrContainerNotFound", err)
	}

	const exitedID = "exec-exited"
	seedExitedContainer(t, drv, stateDir, exitedID)
	if _, err := drv.Exec(ctx, exitedID, runtime.ExecOptions{Command: []string{"/bin/echo"}}); !errors.Is(err, runtime.ErrContainerNotRunning) {
		t.Fatalf("Exec(exited) err = %v, want ErrContainerNotRunning", err)
	}

	const runID = "exec-running"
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
		env:          map[string]string{"CTR_ENV": "kept"},
		done:         make(chan struct{}),
		logs:         newLogBuffer(8),
	}
	drv.mu.Unlock()

	if _, err := drv.Exec(ctx, runID, runtime.ExecOptions{Command: nil}); err == nil {
		t.Fatalf("expected error for empty exec command")
	}
	if _, err := drv.Exec(ctx, runID, runtime.ExecOptions{Command: []string{"   "}}); err == nil {
		t.Fatalf("expected error for blank exec command")
	}

	cancelledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := drv.Exec(cancelledCtx, runID, runtime.ExecOptions{Command: []string{"/bin/echo"}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Exec(cancelled) err = %v, want context.Canceled", err)
	}

	// 验证 cgroup AttachPID 失败时会中止辅助进程并绝不放行 syncPipe。
	stub := &stubCgroupManager{attachErr: errors.New("cgroup attach boom")}
	drv.cgroup = stub
	drv.hasPrivilegesFn = func() bool { return true }
	var capturedEnv map[string]string
	drv.execCmdFn = func(pid int, workDir string, command []string, env map[string]string) (*execPlan, error) {
		capturedEnv = env
		pipes, err := openExecPipes()
		if err != nil {
			return nil, err
		}
		cmd := exec.Command("sh", "-c", "sleep 30")
		cmd.ExtraFiles = []*os.File{pipes.syncR, pipes.cfgR, pipes.readyW}
		return &execPlan{
			cmd:       cmd,
			pipes:     pipes,
			cfgBytes:  []byte("{}"),
			needsSync: true,
		}, nil
	}
	t.Setenv("HOST_EXEC_SECRET", "must-not-leak")
	_, err := drv.Exec(ctx, runID, runtime.ExecOptions{
		Command: []string{"/bin/echo", "hi"},
		Env:     map[string]string{"EXTRA": "yes"},
	})
	if err == nil || !strings.Contains(err.Error(), "cgroup attach boom") {
		t.Fatalf("expected cgroup attach error, got %v", err)
	}
	if capturedEnv["CTR_ENV"] != "kept" || capturedEnv["EXTRA"] != "yes" {
		t.Fatalf("unexpected merged exec env: %+v", capturedEnv)
	}
	if _, leaked := capturedEnv["HOST_EXEC_SECRET"]; leaked {
		t.Fatalf("host env leaked into exec env: %+v", capturedEnv)
	}
	stub.mu.Lock()
	attachCount := len(stub.attachCalls)
	stub.mu.Unlock()
	if attachCount != 1 {
		t.Fatalf("expected 1 AttachPID call, got %d", attachCount)
	}

	if !HasContainerPrivileges() {
		t.Skip("requires CAP_SYS_ADMIN")
	}
}

// blockingExecWriter 在首次写入时通知测试并阻塞等待放行，
// 用于稳定把 Driver.Exec 停留在 cmd.Wait() 回收之后、close(stopCtx) 之前的 outDone 排空窗口。
type blockingExecWriter struct {
	once    sync.Once
	entered chan struct{}
	release <-chan struct{}
}

func (w *blockingExecWriter) Write(p []byte) (int, error) {
	w.once.Do(func() { close(w.entered) })
	<-w.release
	return len(p), nil
}

// waitPIDReaped 轮询 syscall.Kill(pid, 0) 直至内核返回 ESRCH，
// 确认 cmd.Wait() 已将僵尸进程从内核回收（此时 PGID 已可被内核复用）。
func waitPIDReaped(t *testing.T, pid int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(pid, 0); errors.Is(err, syscall.ESRCH) {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for pid %d to be reaped (ESRCH)", pid)
}

func TestExecCancelAfterReapSkipsSignalAndRespectsWaitIDError(t *testing.T) {
	const runID = "exec-reap-race"
	seedRunning := func(t *testing.T) (*Driver, *stubCgroupManager) {
		t.Helper()
		drv, stateDir := newTestDriverForLifecycle(t)
		stub := &stubCgroupManager{}
		drv.cgroup = stub
		drv.hasPrivilegesFn = func() bool { return true }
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
		return drv, stub
	}

	t.Run("normal exit skips SIGKILL when ctx cancels after cmd.Wait reaps process", func(t *testing.T) {
		drv, _ := seedRunning(t)
		stdoutEntered := make(chan struct{})
		releaseStdout := make(chan struct{})
		defer func() {
			select {
			case <-releaseStdout:
			default:
				close(releaseStdout)
			}
		}()

		pidCh := make(chan int, 1)
		drv.waitMainProcessFn = func(pid int) error {
			err := waitMainProcessWithoutReaping(pid)
			select {
			case pidCh <- pid:
			default:
			}
			return err
		}

		var (
			reapedReached    atomic.Bool
			postReapSigCalls atomic.Int32
		)
		drv.signalPGIDFn = func(pgid int, sig syscall.Signal) error {
			if reapedReached.Load() {
				postReapSigCalls.Add(1)
			}
			return signalProcessGroup(pgid, sig)
		}

		drv.execCmdFn = func(pid int, workDir string, command []string, env map[string]string) (*execPlan, error) {
			return &execPlan{
				cmd:       exec.Command("sh", "-c", "echo ready; sleep 0.05"),
				needsSync: false,
			}, nil
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		execErrCh := make(chan error, 1)
		go func() {
			_, err := drv.Exec(ctx, runID, runtime.ExecOptions{
				Command: []string{"sh"},
				TTY:     true,
				Stdout:  &blockingExecWriter{entered: stdoutEntered, release: releaseStdout},
			})
			execErrCh <- err
		}()

		select {
		case <-stdoutEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for PTY output writer to block")
		}
		var execPid int
		select {
		case execPid = <-pidCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for waitMainProcessFn")
		}

		// 等待内核完成 cmd.Wait() 回收后立刻取消 ctx，此时 outDone 仍阻塞，stopCtx 尚未关闭。
		waitPIDReaped(t, execPid, 2*time.Second)
		reapedReached.Store(true)
		cancel()
		time.Sleep(50 * time.Millisecond)

		if got := postReapSigCalls.Load(); got != 0 {
			t.Fatalf("expected 0 signalPGIDFn calls after process reaped, got %d", got)
		}
		close(releaseStdout)

		select {
		case err := <-execErrCh:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Exec err = %v, want context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for Exec to return")
		}
	})

	t.Run("abortHelper skips SIGKILL when ctx cancels after cmd.Wait reaps process", func(t *testing.T) {
		drv, stub := seedRunning(t)
		stdoutEntered := make(chan struct{})
		releaseStdout := make(chan struct{})
		defer func() {
			select {
			case <-releaseStdout:
			default:
				close(releaseStdout)
			}
		}()

		// 等 PTY 输出协程确实阻塞在 Write 后再让 AttachPID 失败，
		// 使 abortHelper 在 cmd.Wait() 回收之后仍停留在 outDone 等待窗口。
		stub.attachFn = func(id string, pid int) error {
			select {
			case <-stdoutEntered:
			case <-time.After(2 * time.Second):
				return errors.New("timed out waiting for stdout block before attach failure")
			}
			return errors.New("injected attach failure")
		}

		pidCh := make(chan int, 1)
		drv.waitMainProcessFn = func(pid int) error {
			err := waitMainProcessWithoutReaping(pid)
			select {
			case pidCh <- pid:
			default:
			}
			return err
		}

		var (
			reapedReached    atomic.Bool
			postReapSigCalls atomic.Int32
		)
		drv.signalPGIDFn = func(pgid int, sig syscall.Signal) error {
			if reapedReached.Load() {
				postReapSigCalls.Add(1)
			}
			return signalProcessGroup(pgid, sig)
		}

		drv.execCmdFn = func(pid int, workDir string, command []string, env map[string]string) (*execPlan, error) {
			return &execPlan{
				cmd:       exec.Command("sh", "-c", "echo abort-ready; sleep 30"),
				needsSync: false,
			}, nil
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		execErrCh := make(chan error, 1)
		go func() {
			_, err := drv.Exec(ctx, runID, runtime.ExecOptions{
				Command: []string{"sh"},
				TTY:     true,
				Stdout:  &blockingExecWriter{entered: stdoutEntered, release: releaseStdout},
			})
			execErrCh <- err
		}()

		var execPid int
		select {
		case execPid = <-pidCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for waitMainProcessFn in abortHelper")
		}

		waitPIDReaped(t, execPid, 2*time.Second)
		reapedReached.Store(true)
		cancel()
		time.Sleep(50 * time.Millisecond)

		if got := postReapSigCalls.Load(); got != 0 {
			t.Fatalf("expected 0 signalPGIDFn calls after abortHelper reaped process, got %d", got)
		}
		close(releaseStdout)

		select {
		case err := <-execErrCh:
			if err == nil || !strings.Contains(err.Error(), "injected attach failure") {
				t.Fatalf("Exec err = %v, want injected attach failure", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for abortHelper Exec to return")
		}
	})

	t.Run("ctx cancel while exec is running sends SIGKILL and waitid EPERM does not deadlock", func(t *testing.T) {
		drv, _ := seedRunning(t)
		waitIDEntered := make(chan struct{})
		drv.waitMainProcessFn = func(pid int) error {
			close(waitIDEntered)
			return syscall.EPERM
		}
		var sigKillCalls atomic.Int32
		drv.signalPGIDFn = func(pgid int, sig syscall.Signal) error {
			if sig == syscall.SIGKILL {
				sigKillCalls.Add(1)
			}
			return signalProcessGroup(pgid, sig)
		}
		drv.execCmdFn = func(pid int, workDir string, command []string, env map[string]string) (*execPlan, error) {
			return &execPlan{
				cmd:       exec.Command("sh", "-c", "sleep 30"),
				needsSync: false,
			}, nil
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		execErrCh := make(chan error, 1)
		go func() {
			_, err := drv.Exec(ctx, runID, runtime.ExecOptions{
				Command: []string{"sleep", "30"},
			})
			execErrCh <- err
		}()

		select {
		case <-waitIDEntered:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for waitMainProcessFn")
		}
		// 留出窗口确保 Exec 已进入无 sigMu 的 cmd.Wait() 阻塞态；若误持 sigMu，下面 cancel 将死锁。
		time.Sleep(50 * time.Millisecond)
		cancel()

		select {
		case err := <-execErrCh:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("Exec err = %v, want context.Canceled", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Exec deadlocked on sigMu when waitid returned EPERM")
		}
		if got := sigKillCalls.Load(); got == 0 {
			t.Fatal("expected SIGKILL to be delivered while exec was running")
		}
	})
}

type ociTarEntry struct {
	name  string
	isDir bool
	mode  int64
	body  []byte
}

type testProbeFileCheck struct {
	Path   string `json:"path"`
	Exists bool   `json:"exists"`
	Data   string `json:"data,omitempty"`
	Error  string `json:"error,omitempty"`
}

type testProbeWriteCheck struct {
	Path    string `json:"path"`
	OK      bool   `json:"ok"`
	Errno   string `json:"errno,omitempty"`
	IsEROFS bool   `json:"is_erofs,omitempty"`
	Error   string `json:"error,omitempty"`
}

type testProbeReport struct {
	PID          int                  `json:"pid"`
	UID          int                  `json:"uid"`
	GID          int                  `json:"gid"`
	EUID         int                  `json:"euid"`
	EGID         int                  `json:"egid"`
	ROWrite      *testProbeWriteCheck `json:"ro_write,omitempty"`
	TmpWriteOK   bool                 `json:"tmp_write_ok"`
	TmpData      string               `json:"tmp_data,omitempty"`
	TmpError     string               `json:"tmp_error,omitempty"`
	ROVolWrite   *testProbeWriteCheck `json:"ro_vol_write,omitempty"`
	RWVolWrite   *testProbeWriteCheck `json:"rw_vol_write,omitempty"`
	RWVolRead    *testProbeFileCheck  `json:"rw_vol_read,omitempty"`
	Absent       []testProbeFileCheck `json:"absent,omitempty"`
	Present      []testProbeFileCheck `json:"present,omitempty"`
	UnshareErrno string               `json:"unshare_errno,omitempty"`
	UnshareEPERM bool                 `json:"unshare_eperm"`
	UnshareError string               `json:"unshare_error,omitempty"`
	SeccompMode  int                  `json:"seccomp_mode"`
	SeccompError string               `json:"seccomp_error,omitempty"`
}

// buildTestWorkloadBinary 以 CGO_ENABLED=0 静态编译测试靶程序，确保可放入无动态库的最小 rootfs/OCI 层。
func buildTestWorkloadBinary(t *testing.T) string {
	t.Helper()
	workloadBin := filepath.Join(t.TempDir(), "testworkload")
	repoRoot, err := filepath.Abs(filepath.Join("..", "..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	cmd := exec.Command("go", "build", "-o", workloadBin, "./cmd/testworkload")
	cmd.Dir = repoRoot
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build testworkload failed: %v\n%s", err, string(out))
	}
	return workloadBin
}

func buildTestTarGzLayer(t *testing.T, entries []ociTarEntry) []byte {
	t.Helper()
	var buf bytes.Buffer
	gzw := gzip.NewWriter(&buf)
	tw := tar.NewWriter(gzw)
	for _, e := range entries {
		hdr := &tar.Header{
			Name: e.name,
			Mode: e.mode,
		}
		if e.isDir {
			hdr.Typeflag = tar.TypeDir
		} else {
			hdr.Typeflag = tar.TypeReg
			hdr.Size = int64(len(e.body))
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("write tar header %s: %v", e.name, err)
		}
		if !e.isDir && len(e.body) > 0 {
			if _, err := tw.Write(e.body); err != nil {
				t.Fatalf("write tar body %s: %v", e.name, err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("close tar writer: %v", err)
	}
	if err := gzw.Close(); err != nil {
		t.Fatalf("close gzip writer: %v", err)
	}
	return buf.Bytes()
}

func sha256Digest(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

// startTwoLayerOCIRegistry 启动内存 HTTP OCI Distribution v2 模拟仓库，
// 提供包含 /bin/app（0755）、普通 .wh.removed.txt 删除标记及 .wh..wh..opq 不透明目录的双层 gzip 镜像。
func startTwoLayerOCIRegistry(t *testing.T, workloadBin, repo, tag, user string) (host, ref string) {
	t.Helper()
	binBytes, err := os.ReadFile(workloadBin)
	if err != nil {
		t.Fatalf("read workload binary: %v", err)
	}
	// 所有父目录显式设为 0755、/bin/app 为 0755、/tmp 为 1777，避免 UID 1000 非 root 进程无法遍历或执行。
	layer0 := buildTestTarGzLayer(t, []ociTarEntry{
		{name: "bin/", isDir: true, mode: 0o755},
		{name: "bin/app", mode: 0o755, body: binBytes},
		{name: "etc/", isDir: true, mode: 0o755},
		{name: "etc/hosts", mode: 0o644, body: []byte("127.0.0.1 localhost\n")},
		{name: "etc/hostname", mode: 0o644, body: []byte("oci-container\n")},
		{name: "proc/", isDir: true, mode: 0o755},
		{name: "sys/", isDir: true, mode: 0o755},
		{name: "dev/", isDir: true, mode: 0o755},
		{name: "tmp/", isDir: true, mode: 0o1777},
		{name: "app/", isDir: true, mode: 0o755},
		{name: "app/keep.txt", mode: 0o644, body: []byte("from-base")},
		{name: "app/removed.txt", mode: 0o644, body: []byte("should-be-deleted")},
		{name: "app/opaque/", isDir: true, mode: 0o755},
		{name: "app/opaque/old.txt", mode: 0o644, body: []byte("old-opaque-file")},
		{name: "data/", isDir: true, mode: 0o755},
		{name: "ro-bind/", isDir: true, mode: 0o755},
	})
	layer1 := buildTestTarGzLayer(t, []ociTarEntry{
		{name: "app/", isDir: true, mode: 0o755},
		{name: "app/.wh.removed.txt", mode: 0o644},
		{name: "app/opaque/", isDir: true, mode: 0o755},
		{name: "app/opaque/.wh..wh..opq", mode: 0o644},
		{name: "app/opaque/new.txt", mode: 0o644, body: []byte("new-opaque-file")},
		{name: "app/upper.txt", mode: 0o644, body: []byte("from-upper")},
	})

	configBytes, err := json.Marshal(map[string]any{
		"architecture": goruntime.GOARCH,
		"os":           "linux",
		"config": map[string]any{
			"Entrypoint": []string{"/bin/app"},
			"Env":        []string{"OCI_BASE=yes"},
			"WorkingDir": "/app",
			"User":       user,
		},
	})
	if err != nil {
		t.Fatalf("marshal oci config: %v", err)
	}
	l0Digest := sha256Digest(layer0)
	l1Digest := sha256Digest(layer1)
	cfgDigest := sha256Digest(configBytes)

	manifestBytes, err := json.Marshal(map[string]any{
		"schemaVersion": 2,
		"mediaType":     "application/vnd.oci.image.manifest.v1+json",
		"config": map[string]any{
			"mediaType": "application/vnd.oci.image.config.v1+json",
			"digest":    cfgDigest,
			"size":      len(configBytes),
		},
		"layers": []map[string]any{
			{"mediaType": "application/vnd.oci.image.layer.v1.tar+gzip", "digest": l0Digest, "size": len(layer0)},
			{"mediaType": "application/vnd.oci.image.layer.v1.tar+gzip", "digest": l1Digest, "size": len(layer1)},
		},
	})
	if err != nil {
		t.Fatalf("marshal oci manifest: %v", err)
	}
	manifestDigest := sha256Digest(manifestBytes)

	blobs := map[string][]byte{
		cfgDigest: configBytes,
		l0Digest:  layer0,
		l1Digest:  layer1,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/v2/"+repo+"/manifests/"+tag, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
		w.Header().Set("Docker-Content-Digest", manifestDigest)
		_, _ = w.Write(manifestBytes)
	})
	mux.HandleFunc("/v2/"+repo+"/blobs/", func(w http.ResponseWriter, r *http.Request) {
		digest := strings.TrimPrefix(r.URL.Path, "/v2/"+repo+"/blobs/")
		blob, ok := blobs[digest]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Docker-Content-Digest", digest)
		_, _ = w.Write(blob)
	})

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	host = srv.Listener.Addr().String()
	ref = fmt.Sprintf("%s/%s:%s", host, repo, tag)
	return host, ref
}

func waitContainerExitZero(t *testing.T, ctx context.Context, drv *Driver, id string) testProbeReport {
	t.Helper()
	logCh, err := drv.StreamLogs(ctx, id, true)
	if err != nil {
		t.Fatalf("StreamLogs(%s) failed: %v", id, err)
	}
	var lines []string
	for line := range logCh {
		lines = append(lines, line.Line)
	}
	exited := false
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		st, err := drv.Inspect(ctx, id)
		if err != nil {
			t.Fatalf("Inspect(%s) failed: %v", id, err)
		}
		if st.State == runtime.StateExited {
			if st.ExitCode != 0 {
				t.Fatalf("container %s exitCode=%d msg=%s logs=%q", id, st.ExitCode, st.Message, strings.Join(lines, "\n"))
			}
			exited = true
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if !exited {
		t.Fatalf("timed out waiting for container %s to enter StateExited (logs=%q)", id, strings.Join(lines, "\n"))
	}
	for _, line := range lines {
		var rep testProbeReport
		if err := json.Unmarshal([]byte(line), &rep); err == nil && rep.PID > 0 {
			return rep
		}
	}
	t.Fatalf("ProbeReport JSON not found in logs for %s: %q", id, strings.Join(lines, "\n"))
	return testProbeReport{}
}

// cleanupHostCgroupPrefix 按 cgroup v2/v1 布局尽力移除特权测试创建的父前缀目录（忽略不存在或非空）。
func cleanupHostCgroupPrefix(prefix string) {
	const cgRoot = "/sys/fs/cgroup"
	if info, err := os.Stat(filepath.Join(cgRoot, "cgroup.controllers")); err == nil && info.Mode().IsRegular() {
		_ = os.Remove(filepath.Join(cgRoot, prefix))
		return
	}
	entries, err := os.ReadDir(cgRoot)
	if err != nil {
		return
	}
	for _, entry := range entries {
		name := entry.Name()
		matched := false
		for _, tok := range strings.Split(name, ",") {
			if tok == "cpu" || tok == "memory" || tok == "pids" {
				matched = true
				break
			}
		}
		if !matched {
			continue
		}
		_ = os.Remove(filepath.Join(cgRoot, name, prefix))
	}
}

// TestLinuxDriverPrivilegedOCIWhiteoutOverlayVolumesAndSeccomp 在特权 Linux 主机上端到端验证：
// 双层 OCI 镜像拉取、OverlayFS whiteout/opaque 目录物化、ReadOnlyRootfs + 可写 /tmp tmpfs、
// 只读 Bind 卷 EROFS、可写命名卷跨 Stop/Remove/CreateAndStart 持久化、UID/GID 1000:1000 与默认 Seccomp EPERM。
func TestLinuxDriverPrivilegedOCIWhiteoutOverlayVolumesAndSeccomp(t *testing.T) {
	if !HasContainerPrivileges() {
		t.Skip("requires CAP_SYS_ADMIN and CAP_NET_ADMIN capabilities")
	}

	tmpDir := t.TempDir()
	workloadBin := buildTestWorkloadBinary(t)
	regHost, imgRef := startTwoLayerOCIRegistry(t, workloadBin, "demo/phase5", "v1", "1000:1000")

	allowedDir := filepath.Join(tmpDir, "allowed")
	roSrcDir := filepath.Join(allowedDir, "ro-src")
	if err := os.MkdirAll(roSrcDir, 0o755); err != nil {
		t.Fatalf("mkdir roSrcDir: %v", err)
	}
	// 显式 chmod 保证非 root UID 1000 可读目录与文件，确保写失败由挂载只读属性触发 EROFS 而非 DAC EACCES。
	if err := os.Chmod(allowedDir, 0o755); err != nil {
		t.Fatalf("chmod allowedDir: %v", err)
	}
	if err := os.Chmod(roSrcDir, 0o755); err != nil {
		t.Fatalf("chmod roSrcDir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(roSrcDir, "hello.txt"), []byte("ro-bind-content"), 0o644); err != nil {
		t.Fatalf("write ro-bind hello.txt: %v", err)
	}

	bridgeName := fmt.Sprintf("rp%d", os.Getpid()%100000)
	cgroupPrefix := fmt.Sprintf("rail-p5-%d", os.Getpid())
	// 利用 t.Cleanup 后进先出顺序，先清理容器再移除临时网桥与 cgroup 前缀目录，防止断言失败时宿主机残留。
	t.Cleanup(func() {
		_ = deleteLinkIfExists(bridgeName)
		cleanupHostCgroupPrefix(cgroupPrefix)
	})

	drv, err := NewDriver(Config{
		StateDir:              filepath.Join(tmpDir, "state"),
		BridgeName:            bridgeName,
		BridgeCIDR:            "10.195.0.0/24",
		CgroupPrefix:          cgroupPrefix,
		PortAllocator:         runtime.NewPortAllocator(38200, 38300, true),
		PidsMax:               128,
		StorageDriver:         StorageDriverOverlay,
		VolumeAllowedPrefixes: []string{allowedDir},
		OCIInsecureRegistries: []string{regHost},
	})
	if err != nil {
		t.Fatalf("NewDriver failed: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := drv.EnsureImage(ctx, imgRef); err != nil {
		t.Fatalf("EnsureImage(%s) failed: %v", imgRef, err)
	}
	if !drv.IsImageReady(imgRef) {
		t.Fatalf("expected IsImageReady(%s) == true after EnsureImage", imgRef)
	}

	noNewPrivs := true
	sec := &domain.SecuritySpec{
		User:           "1000:1000",
		NoNewPrivs:     &noNewPrivs,
		CapDrop:        []string{"ALL"},
		SeccompProfile: domain.SeccompDefault,
		ReadOnlyRootfs: true,
	}
	vols := []domain.VolumeMount{
		{Type: domain.VolumeTypeVolume, Name: "persist-vol", Target: "/data"},
		{Type: domain.VolumeTypeBind, Source: roSrcDir, Target: "/ro-bind", ReadOnly: true},
	}

	// 第 1 个容器：以 PID 1 直接验证安全降权、whiteout、RO 根、RO bind、Seccomp 并写入命名卷。
	const c1ID = "p5-oci-c1"
	t.Cleanup(func() {
		_ = drv.Stop(context.Background(), c1ID, 2*time.Second)
		_ = drv.Remove(context.Background(), c1ID)
	})
	if _, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:    c1ID,
		Epoch: 1,
		Image: imgRef,
		Args: []string{
			"-mode=probe",
			"-probe-ro-path=/probe-ro-test",
			"-probe-tmp-path=/tmp/tmpfs-probe.txt",
			"-probe-check-absent=/app/removed.txt,/app/opaque/old.txt",
			"-probe-check-present=/app/keep.txt,/app/upper.txt,/app/opaque/new.txt,/ro-bind/hello.txt",
			"-probe-ro-vol=/ro-bind/write-deny.txt",
			"-probe-rw-vol=/data/persist.txt",
			"-probe-write-data=phase5-persisted-v1",
			"-probe-seccomp=true",
		},
		Resources: domain.ResourceSpec{CPUMillis: 500, MemoryMB: 128, DiskMB: 32},
		Volumes:   vols,
		Security:  sec,
	}); err != nil {
		t.Fatalf("CreateAndStart(%s) failed: %v", c1ID, err)
	}

	rep1 := waitContainerExitZero(t, ctx, drv, c1ID)
	assertPhase5ProbeReport(t, rep1, "phase5-persisted-v1", true)
	if err := drv.Stop(ctx, c1ID, 2*time.Second); err != nil {
		t.Fatalf("Stop(%s) failed: %v", c1ID, err)
	}
	if err := drv.Remove(ctx, c1ID); err != nil {
		t.Fatalf("Remove(%s) failed: %v", c1ID, err)
	}

	// 第 2 个容器：销毁重建后复用同一命名卷 persist-vol（不再写入），确认数据跨容器生命周期持久化。
	const c2ID = "p5-oci-c2"
	t.Cleanup(func() {
		_ = drv.Stop(context.Background(), c2ID, 2*time.Second)
		_ = drv.Remove(context.Background(), c2ID)
	})
	if _, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:    c2ID,
		Epoch: 2,
		Image: imgRef,
		Args: []string{
			"-mode=probe",
			"-probe-ro-path=/probe-ro-test",
			"-probe-tmp-path=/tmp/tmpfs-probe.txt",
			"-probe-check-absent=/app/removed.txt,/app/opaque/old.txt",
			"-probe-check-present=/app/keep.txt,/app/upper.txt,/app/opaque/new.txt,/ro-bind/hello.txt",
			"-probe-ro-vol=/ro-bind/write-deny.txt",
			"-probe-rw-vol=/data/persist.txt",
			"-probe-seccomp=true",
		},
		Resources: domain.ResourceSpec{CPUMillis: 500, MemoryMB: 128, DiskMB: 32},
		Volumes:   vols,
		Security:  sec,
	}); err != nil {
		t.Fatalf("CreateAndStart(%s) failed: %v", c2ID, err)
	}

	rep2 := waitContainerExitZero(t, ctx, drv, c2ID)
	assertPhase5ProbeReport(t, rep2, "phase5-persisted-v1", false)
	if err := drv.Stop(ctx, c2ID, 2*time.Second); err != nil {
		t.Fatalf("Stop(%s) failed: %v", c2ID, err)
	}
	if err := drv.Remove(ctx, c2ID); err != nil {
		t.Fatalf("Remove(%s) failed: %v", c2ID, err)
	}
}

func assertPhase5ProbeReport(t *testing.T, rep testProbeReport, wantPersist string, expectWrite bool) {
	t.Helper()
	if rep.PID != 1 || rep.UID != 1000 || rep.GID != 1000 || rep.EUID != 1000 || rep.EGID != 1000 {
		t.Fatalf("unexpected container PID/UID/GID: %+v", rep)
	}
	if rep.ROWrite == nil || !rep.ROWrite.IsEROFS {
		t.Fatalf("expected EROFS writing to RO rootfs, got %+v", rep.ROWrite)
	}
	if !rep.TmpWriteOK {
		t.Fatalf("expected writable /tmp tmpfs under ReadOnlyRootfs, got data=%q err=%q", rep.TmpData, rep.TmpError)
	}
	if rep.ROVolWrite == nil || !rep.ROVolWrite.IsEROFS {
		t.Fatalf("expected EROFS writing to RO bind mount, got %+v", rep.ROVolWrite)
	}
	if expectWrite && (rep.RWVolWrite == nil || !rep.RWVolWrite.OK) {
		t.Fatalf("expected writable named volume, got %+v", rep.RWVolWrite)
	}
	if rep.RWVolRead == nil || !rep.RWVolRead.Exists || rep.RWVolRead.Data != wantPersist {
		t.Fatalf("expected named volume content %q, got %+v", wantPersist, rep.RWVolRead)
	}
	wantAbsent := map[string]struct{}{
		"/app/removed.txt":    {},
		"/app/opaque/old.txt": {},
	}
	if len(rep.Absent) != len(wantAbsent) {
		t.Fatalf("absent check count mismatch: got %d (%+v), want %d", len(rep.Absent), rep.Absent, len(wantAbsent))
	}
	seenAbsent := make(map[string]bool, len(wantAbsent))
	for _, a := range rep.Absent {
		if _, ok := wantAbsent[a.Path]; !ok {
			t.Fatalf("unexpected absent check path %s: %+v", a.Path, a)
		}
		if seenAbsent[a.Path] {
			t.Fatalf("duplicate absent check path %s: %+v", a.Path, rep.Absent)
		}
		if a.Exists || a.Error != "" {
			t.Fatalf("expected whiteout path %s to be absent, got %+v", a.Path, a)
		}
		seenAbsent[a.Path] = true
	}
	for p := range wantAbsent {
		if !seenAbsent[p] {
			t.Fatalf("missing absent check result for %s: %+v", p, rep.Absent)
		}
	}

	wantPresent := map[string]string{
		"/app/keep.txt":       "from-base",
		"/app/upper.txt":      "from-upper",
		"/app/opaque/new.txt": "new-opaque-file",
		"/ro-bind/hello.txt":  "ro-bind-content",
	}
	if len(rep.Present) != len(wantPresent) {
		t.Fatalf("present check count mismatch: got %d (%+v), want %d", len(rep.Present), rep.Present, len(wantPresent))
	}
	seenPresent := make(map[string]bool, len(wantPresent))
	for _, p := range rep.Present {
		wantData, ok := wantPresent[p.Path]
		if !ok {
			t.Fatalf("unexpected present check path %s: %+v", p.Path, p)
		}
		if seenPresent[p.Path] {
			t.Fatalf("duplicate present check path %s: %+v", p.Path, rep.Present)
		}
		if !p.Exists || p.Data != wantData {
			t.Fatalf("present check %s mismatch: got %+v want %q", p.Path, p, wantData)
		}
		seenPresent[p.Path] = true
	}
	for p := range wantPresent {
		if !seenPresent[p] {
			t.Fatalf("missing present check result for %s: %+v", p, rep.Present)
		}
	}
	// 非 root + CapDrop ALL 本身会使 unshare 返回 EPERM，必须联合校验 SeccompMode == 2 确认 BPF 过滤器已生效。
	if rep.SeccompMode != 2 || rep.SeccompError != "" || !rep.UnshareEPERM {
		t.Fatalf("expected SeccompMode=2 and unshare EPERM, got mode=%d seccompErr=%q unshareEPERM=%v errno=%q err=%q",
			rep.SeccompMode, rep.SeccompError, rep.UnshareEPERM, rep.UnshareErrno, rep.UnshareError)
	}
}

func TestBuildContainerResolvConfAndGatewayIP(t *testing.T) {
	nm, err := NewNetworkManager("railtest0", "10.88.0.0/16", nil)
	if err != nil {
		t.Fatalf("NewNetworkManager failed: %v", err)
	}
	if got := nm.GatewayIP(); got != "10.88.0.1" {
		t.Fatalf("GatewayIP() = %q, want 10.88.0.1", got)
	}
	var nilNM *NetworkManager
	if got := nilNM.GatewayIP(); got != "" {
		t.Fatalf("nil NetworkManager GatewayIP() = %q, want empty", got)
	}

	gotDefault, err := buildContainerResolvConf("", "10.88.0.1", nil, "")
	if err != nil {
		t.Fatalf("default buildContainerResolvConf failed: %v", err)
	}
	wantDefault := "nameserver 10.88.0.1\nsearch default.svc.cluster.local svc.cluster.local cluster.local\noptions ndots:5\n"
	if gotDefault != wantDefault {
		t.Fatalf("default resolv.conf mismatch:\ngot:\n%s\nwant:\n%s", gotDefault, wantDefault)
	}

	gotNS, err := buildContainerResolvConf("team-a", "10.96.0.10", []string{"8.8.8.8", "1.1.1.1:53", "10.96.0.10", "bad\nentry", "8.8.8.8"}, "mesh.internal.")
	if err != nil {
		t.Fatalf("namespaced buildContainerResolvConf failed: %v", err)
	}
	wantNS := "nameserver 10.96.0.10\nnameserver 8.8.8.8\nnameserver 1.1.1.1\nsearch team-a.svc.mesh.internal svc.mesh.internal mesh.internal\noptions ndots:5\n"
	if gotNS != wantNS {
		t.Fatalf("namespaced resolv.conf mismatch:\ngot:\n%s\nwant:\n%s", gotNS, wantNS)
	}

	if got, err := buildContainerResolvConf("team-a", "", nil, ""); err != nil || got != "" {
		t.Fatalf("expected empty resolv.conf when dnsIP is empty, got %q err=%v", got, err)
	}

	// 验证命名空间与自定义 clusterDomain 的换行、空格、空标签、下划线或大写注入均被 Fail-Closed 永久拒绝。
	for _, badNS := range []string{"team-a\nnameserver 1.2.3.4", "team a", "team-a\n", "   ", "TEAM_A"} {
		if _, err := buildContainerResolvConf(badNS, "10.88.0.1", nil, ""); err == nil || !domain.IsPermanent(err) {
			t.Fatalf("expected permanent error for bad namespace %q, got %v", badNS, err)
		}
	}
	for _, badDomain := range []string{"bad..domain", "mesh.local\n", "mesh local", "mesh_local", "Mesh.Local", "   "} {
		if _, err := buildContainerResolvConf("team-a", "10.88.0.1", nil, badDomain); err == nil || !domain.IsPermanent(err) {
			t.Fatalf("expected permanent error for bad clusterDomain %q, got %v", badDomain, err)
		}
	}

	if _, err := NewDriver(Config{StateDir: t.TempDir(), DNSServerIP: "not-an-ip"}); err == nil {
		t.Fatal("expected NewDriver to reject invalid DNSServerIP")
	}
	if _, err := NewDriver(Config{StateDir: t.TempDir(), DNSClusterDomain: "bad..domain"}); err == nil || !domain.IsPermanent(err) {
		t.Fatalf("expected NewDriver to fail permanently for invalid DNSClusterDomain, got %v", err)
	}

	// 验证自定义 DNSClusterDomain 透传至 buildResolvConfForSpec。
	dCustom, err := NewDriver(Config{StateDir: t.TempDir(), BridgeCIDR: "10.89.0.0/16", DNSClusterDomain: "corp.local"})
	if err != nil {
		t.Fatalf("NewDriver custom domain failed: %v", err)
	}
	gotCustomDrv, err := dCustom.buildResolvConfForSpec(runtime.ContainerSpec{Namespace: "prod"})
	if err != nil {
		t.Fatalf("buildResolvConfForSpec custom domain failed: %v", err)
	}
	if !strings.Contains(gotCustomDrv, "search prod.svc.corp.local svc.corp.local corp.local\n") {
		t.Fatalf("expected custom cluster domain in resolv.conf, got:\n%s", gotCustomDrv)
	}

	// 验证默认回退网桥网关 IP，以及显式 DNSServerIP 覆盖行为。
	dDefault, err := NewDriver(Config{StateDir: t.TempDir(), BridgeCIDR: "10.89.0.0/16"})
	if err != nil {
		t.Fatalf("NewDriver default failed: %v", err)
	}
	gotDefaultDrv, err := dDefault.buildResolvConfForSpec(runtime.ContainerSpec{Namespace: "prod"})
	if err != nil {
		t.Fatalf("buildResolvConfForSpec default failed: %v", err)
	}
	if !strings.Contains(gotDefaultDrv, "nameserver 10.89.0.1\n") ||
		!strings.Contains(gotDefaultDrv, "search prod.svc.cluster.local svc.cluster.local cluster.local\n") {
		t.Fatalf("unexpected default driver resolv.conf: %q", gotDefaultDrv)
	}
	if _, err := dDefault.CreateAndStart(context.Background(), runtime.ContainerSpec{
		ID:        "ctr-bad-ns",
		Namespace: "team-a\nnameserver 1.2.3.4",
		Image:     "/bin/sh",
		Command:   []string{"/bin/sh"},
	}); err == nil || !domain.IsPermanent(err) {
		t.Fatalf("expected CreateAndStart to permanently reject injected namespace, got %v", err)
	}

	dOverride, err := NewDriver(Config{
		StateDir:    t.TempDir(),
		BridgeCIDR:  "10.89.0.0/16",
		DNSServerIP: "10.96.0.53",
		DNSUpstream: []string{"9.9.9.9"},
	})
	if err != nil {
		t.Fatalf("NewDriver override failed: %v", err)
	}
	gotOverride, err := dOverride.buildResolvConfForSpec(runtime.ContainerSpec{Namespace: "staging"})
	if err != nil {
		t.Fatalf("buildResolvConfForSpec override failed: %v", err)
	}
	if !strings.Contains(gotOverride, "nameserver 10.96.0.53\nnameserver 9.9.9.9\n") ||
		!strings.Contains(gotOverride, "search staging.svc.cluster.local svc.cluster.local cluster.local\n") {
		t.Fatalf("unexpected override driver resolv.conf: %q", gotOverride)
	}
}

func TestLinuxDriverPruneOverlayAndContainerDirsPreservesVolumes(t *testing.T) {
	stateDir := t.TempDir()
	// 在单个轻量 HTTP Registry 中提供 keep/unused 两个镜像（共享 base 层 + 各自独占层），避免编译靶程序耗时且同时验证共享层保护。
	sharedLayer := buildTestTarGzLayer(t, []ociTarEntry{
		{name: "shared/", isDir: true, mode: 0o755},
		{name: "shared/base.txt", mode: 0o644, body: []byte("shared-base")},
	})
	keepLayer := buildTestTarGzLayer(t, []ociTarEntry{
		{name: "app/", isDir: true, mode: 0o755},
		{name: "app/keep.txt", mode: 0o644, body: []byte("keep-only")},
	})
	unusedLayer := buildTestTarGzLayer(t, []ociTarEntry{
		{name: "app/", isDir: true, mode: 0o755},
		{name: "app/unused.txt", mode: 0o644, body: []byte("unused-only")},
	})

	manifests := make(map[string][]byte)
	manifestDigests := make(map[string]string)
	blobs := make(map[string][]byte)
	registerImg := func(host, repo, tag string, layers [][]byte) string {
		cfgBytes, err := json.Marshal(map[string]any{
			"architecture": goruntime.GOARCH,
			"os":           "linux",
			"config":       map[string]any{"Cmd": []string{"/bin/true"}},
		})
		if err != nil {
			t.Fatalf("marshal config: %v", err)
		}
		cfgDigest := sha256Digest(cfgBytes)
		blobs[cfgDigest] = cfgBytes
		layerDescs := make([]map[string]any, 0, len(layers))
		for _, data := range layers {
			d := sha256Digest(data)
			blobs[d] = data
			layerDescs = append(layerDescs, map[string]any{
				"mediaType": "application/vnd.oci.image.layer.v1.tar+gzip",
				"digest":    d,
				"size":      len(data),
			})
		}
		mb, err := json.Marshal(map[string]any{
			"schemaVersion": 2,
			"mediaType":     "application/vnd.oci.image.manifest.v1+json",
			"config": map[string]any{
				"mediaType": "application/vnd.oci.image.config.v1+json",
				"digest":    cfgDigest,
				"size":      len(cfgBytes),
			},
			"layers": layerDescs,
		})
		if err != nil {
			t.Fatalf("marshal manifest: %v", err)
		}
		md := sha256Digest(mb)
		manifests[repo+"@"+tag] = mb
		manifestDigests[repo+"@"+tag] = md
		return fmt.Sprintf("%s/%s:%s", host, repo, tag)
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p := strings.TrimPrefix(r.URL.Path, "/v2/")
		if idx := strings.Index(p, "/manifests/"); idx > 0 {
			key := p[:idx] + "@" + p[idx+len("/manifests/"):]
			mb, ok := manifests[key]
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
			w.Header().Set("Docker-Content-Digest", manifestDigests[key])
			_, _ = w.Write(mb)
			return
		}
		if idx := strings.Index(p, "/blobs/"); idx > 0 {
			digest := p[idx+len("/blobs/"):]
			blob, ok := blobs[digest]
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Docker-Content-Digest", digest)
			_, _ = w.Write(blob)
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)
	regHost := srv.Listener.Addr().String()
	refKeep := registerImg(regHost, "demo/gc-keep", "v1", [][]byte{sharedLayer, keepLayer})
	refUnused := registerImg(regHost, "demo/gc-unused", "v1", [][]byte{sharedLayer, unusedLayer})

	drv, err := NewDriver(Config{
		StateDir:              stateDir,
		BridgeName:            "rgc0",
		BridgeCIDR:            "10.196.0.0/24",
		StorageDriver:         StorageDriverOverlay,
		OCIInsecureRegistries: []string{regHost},
	})
	if err != nil {
		t.Fatalf("NewDriver failed: %v", err)
	}

	mustWrite := func(rel, content string) {
		t.Helper()
		full := filepath.Join(stateDir, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", full, err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatalf("write %s: %v", full, err)
		}
	}

	// 准备保留目录、持久化卷、活跃/保留/孤儿容器目录以及 overlay-layers 测试条目。
	mustWrite("images/sentinel.txt", "keep-images")
	mustWrite("volumes/vol-prod/db.dat", "keep-volume-data")
	mustWrite(".hidden-meta/info.txt", "keep-dot-dir")
	mustWrite("ctr-active/data.txt", "active-ctr")
	mustWrite("ctr-keep/data.txt", "keep-ctr")
	mustWrite("ctr-dead-1/rootfs/bin/old", strings.Repeat("d", 1024))
	mustWrite("ctr-dead-2/overlay/upper/tmp.dat", strings.Repeat("e", 512))
	mustWrite("regular-file.txt", "keep-non-dir")

	drv.mu.Lock()
	drv.containers["ctr-active"] = &linuxContainer{
		status:           runtime.RuntimeStatus{ID: "ctr-active", State: runtime.StateRunning},
		image:            refKeep,
		overlayLayerKeys: []string{"activekey"},
	}
	drv.mu.Unlock()

	// 1. 验证 PruneUnusedContainerDirs 严格保护 images/、volumes/、overlay-layers/、点文件目录及活跃/keep ID。
	mustWrite("overlay-layers/keepkey/f.txt", "keep-ovl")
	mustWrite("overlay-layers/keepkey.ready", "digest-keep")
	mustWrite("overlay-layers/activekey/f.txt", "active-ovl")
	mustWrite("overlay-layers/activekey.ready", "digest-active")
	mustWrite("overlay-layers/orphankey/f.txt", strings.Repeat("o", 2048))
	mustWrite("overlay-layers/orphankey.ready", "digest-orphan")
	mustWrite("overlay-layers/.ovl-tmp-inprogress/f.txt", "tmp-ovl")
	mustWrite("overlay-layers/.ovl-marker-inprogress", "tmp-marker")

	removedCtr, reclaimedCtr, err := drv.PruneUnusedContainerDirs(map[string]bool{"ctr-keep": true})
	if err != nil {
		t.Fatalf("PruneUnusedContainerDirs failed: %v", err)
	}
	if removedCtr != 2 || reclaimedCtr < 1536 {
		t.Fatalf("PruneUnusedContainerDirs = (%d, %d), want (2, >=1536)", removedCtr, reclaimedCtr)
	}
	for _, gone := range []string{"ctr-dead-1", "ctr-dead-2"} {
		if _, err := os.Lstat(filepath.Join(stateDir, gone)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected orphan container dir %s removed, err=%v", gone, err)
		}
	}
	for _, alive := range []string{
		"images/sentinel.txt",
		"volumes/vol-prod/db.dat",
		"overlay-layers/keepkey/f.txt",
		".hidden-meta/info.txt",
		"ctr-active/data.txt",
		"ctr-keep/data.txt",
		"regular-file.txt",
	} {
		if _, err := os.Lstat(filepath.Join(stateDir, alive)); err != nil {
			t.Fatalf("expected protected path %s preserved: %v", alive, err)
		}
	}

	// 2. 验证 PruneOverlayLayers 清理孤儿层及 .ready，保留 keepkey、activekey、在途临时项与 volumes/。
	removedOvl, reclaimedOvl, err := drv.PruneOverlayLayers(map[string]bool{"keepkey": true})
	if err != nil {
		t.Fatalf("PruneOverlayLayers failed: %v", err)
	}
	if removedOvl != 1 || reclaimedOvl < 2048 {
		t.Fatalf("PruneOverlayLayers = (%d, %d), want (1, >=2048)", removedOvl, reclaimedOvl)
	}
	for _, gone := range []string{"overlay-layers/orphankey", "overlay-layers/orphankey.ready"} {
		if _, err := os.Lstat(filepath.Join(stateDir, gone)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected orphan overlay entry %s removed, err=%v", gone, err)
		}
	}
	for _, alive := range []string{
		"overlay-layers/keepkey/f.txt",
		"overlay-layers/keepkey.ready",
		"overlay-layers/activekey/f.txt",
		"overlay-layers/activekey.ready",
		"overlay-layers/.ovl-tmp-inprogress/f.txt",
		"overlay-layers/.ovl-marker-inprogress",
		"volumes/vol-prod/db.dat",
	} {
		if _, err := os.Lstat(filepath.Join(stateDir, alive)); err != nil {
			t.Fatalf("expected protected overlay/volume path %s preserved: %v", alive, err)
		}
	}

	// 3. 验证 PinImage / ActiveImageRefs / CollectImageGarbage 联动回收未引用镜像与独占 overlay-layers，保留共享层与卷。
	unpinLocal, err := drv.PinImage("/tmp/local-rootfs")
	if err != nil {
		t.Fatalf("PinImage local rootfs failed: %v", err)
	}
	unpinLocal()

	ctx := context.Background()
	keepImg, err := drv.ociStore.EnsureImage(ctx, refKeep)
	if err != nil {
		t.Fatalf("EnsureImage refKeep: %v", err)
	}
	unusedImg, err := drv.ociStore.EnsureImage(ctx, refUnused)
	if err != nil {
		t.Fatalf("EnsureImage refUnused: %v", err)
	}
	sharedLayerKey := filepath.Base(keepImg.LayerDirs[0])
	keepLayerKey := filepath.Base(keepImg.LayerDirs[1])
	unusedLayerKey := filepath.Base(unusedImg.LayerDirs[1])
	mustWrite(filepath.Join("overlay-layers", sharedLayerKey, "marker"), "shared-img-ovl")
	mustWrite(filepath.Join("overlay-layers", sharedLayerKey+".ready"), "shared-ready")
	mustWrite(filepath.Join("overlay-layers", keepLayerKey, "marker"), "keep-img-ovl")
	mustWrite(filepath.Join("overlay-layers", keepLayerKey+".ready"), "keep-ready")
	mustWrite(filepath.Join("overlay-layers", unusedLayerKey, "marker"), "unused-img-ovl")
	mustWrite(filepath.Join("overlay-layers", unusedLayerKey+".ready"), "unused-ready")

	drv.mu.Lock()
	drv.containers["ctr-local"] = &linuxContainer{
		status: runtime.RuntimeStatus{ID: "ctr-local", State: runtime.StateRunning},
		image:  "/tmp/local-rootfs",
	}
	drv.containers["ctr-dup-keep"] = &linuxContainer{
		status: runtime.RuntimeStatus{ID: "ctr-dup-keep", State: runtime.StateRunning},
		image:  refKeep,
	}
	drv.mu.Unlock()

	activeRefs := drv.ActiveImageRefs()
	if !reflect.DeepEqual(activeRefs, []string{"/tmp/local-rootfs", refKeep}) {
		t.Fatalf("ActiveImageRefs = %v, want [/tmp/local-rootfs %s]", activeRefs, refKeep)
	}

	gcRes, err := drv.CollectImageGarbage(nil, 0)
	if err != nil {
		t.Fatalf("CollectImageGarbage failed: %v", err)
	}
	if !drv.IsImageReady(refKeep) {
		t.Fatalf("expected active refKeep to remain cached")
	}
	if drv.IsImageReady(refUnused) {
		t.Fatalf("expected unused refUnused to be evicted")
	}
	if len(gcRes.RemovedRefs) != 1 || gcRes.RemovedRefs[0] != refUnused {
		t.Fatalf("RemovedRefs = %v, want [%s]", gcRes.RemovedRefs, refUnused)
	}
	if _, err := os.Lstat(filepath.Join(stateDir, "overlay-layers", unusedLayerKey)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected unused overlay layer %s deleted, err=%v", unusedLayerKey, err)
	}
	if _, err := os.Lstat(filepath.Join(stateDir, "overlay-layers", unusedLayerKey+".ready")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected unused overlay marker %s.ready deleted, err=%v", unusedLayerKey, err)
	}
	for _, alive := range []string{
		filepath.Join("overlay-layers", sharedLayerKey),
		filepath.Join("overlay-layers", keepLayerKey),
		"volumes/vol-prod/db.dat",
	} {
		if _, err := os.Lstat(filepath.Join(stateDir, alive)); err != nil {
			t.Fatalf("expected %s preserved after CollectImageGarbage: %v", alive, err)
		}
	}
}

func TestResolveContainerHostname(t *testing.T) {
	cases := []struct {
		name string
		spec runtime.ContainerSpec
		want string
	}{
		{
			name: "explicit hostname overrides container ID",
			spec: runtime.ContainerSpec{ID: "ctr-1234", Hostname: "web-0"},
			want: "web-0",
		},
		{
			name: "whitespace around explicit hostname is trimmed",
			spec: runtime.ContainerSpec{ID: "ctr-1234", Hostname: "  db-1 \t"},
			want: "db-1",
		},
		{
			name: "empty hostname falls back to container ID",
			spec: runtime.ContainerSpec{ID: "ctr-1234", Hostname: ""},
			want: "ctr-1234",
		},
		{
			name: "whitespace-only hostname falls back to container ID",
			spec: runtime.ContainerSpec{ID: "ctr-1234", Hostname: "   \t  "},
			want: "ctr-1234",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := resolveContainerHostname(tc.spec); got != tc.want {
				t.Fatalf("resolveContainerHostname(%+v) = %q, want %q", tc.spec, got, tc.want)
			}
		})
	}
}
