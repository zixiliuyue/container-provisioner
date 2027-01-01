//go:build linux

package linux

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"container-provisioner/internal/domain"
	"container-provisioner/internal/runtime"

	"github.com/vishvananda/netlink"
)

// TestMain 在特权测试触发 re-exec 自举时优先接管 __container-init__，
// 避免子进程进入 go test 框架参数解析流程而破坏双管道握手。
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == InitSentinel {
		RunContainerInit()
		return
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
	}
	for _, tc := range invalidSpecs {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := drv.CreateAndStart(ctx, tc.spec); err == nil {
				t.Fatalf("expected validation error for %s", tc.name)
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
	drv, err := NewDriver(Config{
		StateDir:      filepath.Join(tmpDir, "state"),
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
	if !strings.Contains(output, "ROOT=") || !strings.Contains(output, "bin") || !strings.Contains(output, "proc") {
		t.Fatalf("expected isolated root entries in output, got %q", output)
	}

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
			break
		}
		time.Sleep(50 * time.Millisecond)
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
	hostPort := st.AssignedPorts[0].HostPort
	hostVeth, _ := vethPairNames(serveID)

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

	if err := drv.Stop(ctx, serveID, 3*time.Second); err != nil {
		t.Fatalf("Stop serve container failed: %v", err)
	}
	if err := drv.Remove(ctx, serveID); err != nil {
		t.Fatalf("Remove serve container failed: %v", err)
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
