//go:build linux

package linux_e2e_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/agent"
	"github.com/zixiliuyue/container-provisioner/internal/controlplane"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/runtime"
	"github.com/zixiliuyue/container-provisioner/internal/runtime/linux"

	"github.com/vishvananda/netlink"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const (
	e2eBridge1       = "raile2e1"
	e2eCIDR1         = "10.89.1.0/24"
	e2eIPPrefix1     = "10.89.1."
	e2eCgroupPrefix1 = "rail-e2e-1"
	e2ePortStart1    = int32(26000)
	e2ePortEnd1      = int32(26099)

	e2eBridge2       = "raile2e2"
	e2eCIDR2         = "10.89.2.0/24"
	e2eIPPrefix2     = "10.89.2."
	e2eCgroupPrefix2 = "rail-e2e-2"
	e2ePortStart2    = int32(26100)
	e2ePortEnd2      = int32(26199)

	hostCgroupRoot = "/sys/fs/cgroup"
	vethHostPrefix = "vh"
	vethHashBytes  = 5
)

// TestMain 在特权主机触发 /proc/self/exe __container-init__ 或 __container-exec__ 自举时优先接管初始化流程，
// 防止子进程进入 go test 参数解析阶段而破坏管道握手。
func TestMain(m *testing.M) {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case linux.InitSentinel:
			linux.RunContainerInit()
			return
		case linux.ExecSentinel:
			linux.RunContainerExec()
			return
		}
	}
	os.Exit(m.Run())
}

// TestLinuxE2EPrereqsAndWorkloadBuild 在无特权 Linux 环境中也能执行真实校验：
// 验证权限探测安全可用、testworkload 可静态编译并构建最小 rootfs，
// 且 ControlPlane + 2 个挂载 LinuxDriver 的 Agent 可通过真实 TCP gRPC 完成注册与优雅停机。
func TestLinuxE2EPrereqsAndWorkloadBuild(t *testing.T) {
	hasPriv := linux.HasContainerPrivileges()
	t.Logf("linux.HasContainerPrivileges() = %v", hasPriv)

	tmpDir, rootfsDir := buildTestWorkloadAndRootfs(t)
	appPath := filepath.Join(rootfsDir, "bin", "app")
	info, err := os.Stat(appPath)
	if err != nil {
		t.Fatalf("stat minimal rootfs /bin/app failed: %v", err)
	}
	if !info.Mode().IsRegular() || info.Mode()&0o111 == 0 {
		t.Fatalf("expected executable regular file at %s, got mode %v", appPath, info.Mode())
	}
	if _, err := os.Stat(filepath.Join(rootfsDir, "etc", "hosts")); err != nil {
		t.Fatalf("stat minimal rootfs /etc/hosts failed: %v", err)
	}

	master := startMaster(t, filepath.Join(tmpDir, "master-data"))
	client := dialControlPlane(t, master.addr)

	// 无特权预检用例将 CgroupRoot 隔离至临时目录且不启动容器，确保不会触碰宿主机 cgroup 或 netlink。
	node1Drv := newLinuxDriver(t, linux.Config{
		StateDir:      filepath.Join(tmpDir, "node-1-state"),
		BridgeName:    "raile2ep1",
		BridgeCIDR:    e2eCIDR1,
		CgroupRoot:    filepath.Join(tmpDir, "node-1-cgroup"),
		CgroupPrefix:  "rail-e2e-pre-1",
		PortAllocator: runtime.NewPortAllocator(e2ePortStart1, e2ePortEnd1, true),
	})
	node2Drv := newLinuxDriver(t, linux.Config{
		StateDir:      filepath.Join(tmpDir, "node-2-state"),
		BridgeName:    "raile2ep2",
		BridgeCIDR:    e2eCIDR2,
		CgroupRoot:    filepath.Join(tmpDir, "node-2-cgroup"),
		CgroupPrefix:  "rail-e2e-pre-2",
		PortAllocator: runtime.NewPortAllocator(e2ePortStart2, e2ePortEnd2, true),
	})

	startAgent(t, agent.Config{
		NodeID:         "node-1",
		MasterAddr:     master.addr,
		Capacity:       domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 1024, DiskMB: 512},
		PortRangeStart: e2ePortStart1,
		PortRangeEnd:   e2ePortEnd1,
		Labels:         map[string]string{"zone": "a", "driver": "linux"},
	}, node1Drv)
	startAgent(t, agent.Config{
		NodeID:         "node-2",
		MasterAddr:     master.addr,
		Capacity:       domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 1024, DiskMB: 512},
		PortRangeStart: e2ePortStart2,
		PortRangeEnd:   e2ePortEnd2,
		Labels:         map[string]string{"zone": "b", "driver": "linux"},
	}, node2Drv)

	waitNodesReady(t, client, "node-1", "node-2")
}

// TestLinuxE2EFullStackProvisionAndFailover 在具备 CAP_SYS_ADMIN/CAP_NET_ADMIN 的 Linux 特权主机上
// 验证 ControlPlane + 双 Agent(LinuxDriver) 全栈真实隔离、动态端口代理、日志流代理、
// DrainNode 迁移（PlacementEpoch 递增与脑裂围栏）及删除后零资源残留。
func TestLinuxE2EFullStackProvisionAndFailover(t *testing.T) {
	if !linux.HasContainerPrivileges() {
		t.Skip("requires CAP_SYS_ADMIN")
	}

	tmpDir, rootfsDir := buildTestWorkloadAndRootfs(t)

	// 先注册宿主机网桥与 cgroup 前缀清理钩子，利用 t.Cleanup 后进先出语义保证在 Agent/Master 停止后再兜底回收。
	t.Cleanup(func() {
		cleanupBridge(e2eBridge1)
		cleanupBridge(e2eBridge2)
		cleanupCgroupPrefix(e2eCgroupPrefix1)
		cleanupCgroupPrefix(e2eCgroupPrefix2)
	})

	master := startMaster(t, filepath.Join(tmpDir, "master-data"))
	client := dialControlPlane(t, master.addr)

	node1Drv := newLinuxDriver(t, linux.Config{
		StateDir:      filepath.Join(tmpDir, "node-1-state"),
		BridgeName:    e2eBridge1,
		BridgeCIDR:    e2eCIDR1,
		CgroupPrefix:  e2eCgroupPrefix1,
		PortAllocator: runtime.NewPortAllocator(e2ePortStart1, e2ePortEnd1, true),
		PidsMax:       128,
	})
	node2Drv := newLinuxDriver(t, linux.Config{
		StateDir:      filepath.Join(tmpDir, "node-2-state"),
		BridgeName:    e2eBridge2,
		BridgeCIDR:    e2eCIDR2,
		CgroupPrefix:  e2eCgroupPrefix2,
		PortAllocator: runtime.NewPortAllocator(e2ePortStart2, e2ePortEnd2, true),
		PidsMax:       128,
	})

	nodeCap := domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 1024, DiskMB: 512}
	startAgent(t, agent.Config{
		NodeID:         "node-1",
		MasterAddr:     master.addr,
		Capacity:       nodeCap,
		PortRangeStart: e2ePortStart1,
		PortRangeEnd:   e2ePortEnd1,
		Labels:         map[string]string{"zone": "a", "driver": "linux"},
		// BackoffBase 仅控制 CreateAndStart 失败后的重试退避间隔（首次拉起无退避）；
		// 单机双 Agent 使用不同网桥时 veth 命名已按 bridgeName 隔离，不再存在迁移窗口同名 veth 碰撞风险。
		BackoffBase: 400 * time.Millisecond,
		BackoffMax:  1 * time.Second,
	}, node1Drv)
	startAgent(t, agent.Config{
		NodeID:         "node-2",
		MasterAddr:     master.addr,
		Capacity:       nodeCap,
		PortRangeStart: e2ePortStart2,
		PortRangeEnd:   e2ePortEnd2,
		Labels:         map[string]string{"zone": "b", "driver": "linux"},
		BackoffBase:    400 * time.Millisecond,
		BackoffMax:     1 * time.Second,
	}, node2Drv)

	waitNodesReady(t, client, "node-1", "node-2")

	// 依次创建并等待就绪：结合 StrategySpread 可确保 2 个容器稳定分散到 node-1 与 node-2。
	c1 := createAndWaitRunning(t, client, "e2e-web-1", rootfsDir)
	c2 := createAndWaitRunning(t, client, "e2e-web-2", rootfsDir)

	if c1.NodeID == c2.NodeID {
		t.Fatalf("expected StrategySpread to place containers on distinct nodes, both landed on %s", c1.NodeID)
	}
	port1 := c1.AssignedPorts[0].HostPort
	port2 := c2.AssignedPorts[0].HostPort
	if port1 == port2 {
		t.Fatalf("expected distinct dynamic host ports, both got %d", port1)
	}

	recordedPIDs := map[int]struct{}{c1.Pid: {}, c2.Pid: {}}
	recordedPorts := map[int32]struct{}{port1: {}, port2: {}}
	allIDs := []string{c1.ID, c2.ID}

	for _, c := range []domain.ContainerRecord{c1, c2} {
		wantPrefix := expectedIPPrefix(t, c.NodeID)
		assertHTTPServeIsolated(t, c.AssignedPorts[0].HostPort, c.ID, wantPrefix)
		assertStartupLogViaGRPC(t, client, c.ID)
	}

	// 验证 Phase 3 原生容器命名空间 Exec（CGO nsexec / !cgo nsenter）与 cgroup 非零内存采样。
	assertExecEchoInContainer(t, client, c1.ID)
	assertNonZeroCgroupStats(t, client, c1.ID)
	assertNonZeroCgroupStats(t, client, c2.ID)

	migrating := c1
	if c1.NodeID != "node-1" {
		migrating = c2
	}
	oldPID := migrating.Pid
	oldPort := migrating.AssignedPorts[0].HostPort

	// 排空 node-1 并驱逐容器，验证跨节点重调度、PlacementEpoch 递增及新动态端口流量接管。
	drainCtx, drainCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer drainCancel()
	if _, err := client.DrainNode(drainCtx, &apiv1.DrainNodeReq{NodeID: "node-1", Evict: true}); err != nil {
		t.Fatalf("DrainNode(node-1) failed: %v", err)
	}

	var migrated domain.ContainerRecord
	waitUntil(t, 20*time.Second, "container migration from node-1 to node-2", func() (bool, string) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		resp, err := client.GetContainer(ctx, &apiv1.GetContainerReq{ID: migrating.ID})
		if err != nil {
			return false, fmt.Sprintf("GetContainer err=%v", err)
		}
		cur := resp.Container
		if cur.NodeID != "node-2" || cur.PlacementEpoch != 2 || cur.ActualState != domain.ActualRunning {
			return false, fmt.Sprintf("node=%s epoch=%d actual=%s msg=%s",
				cur.NodeID, cur.PlacementEpoch, cur.ActualState, cur.StatusMessage)
		}
		if cur.Pid <= 0 || len(cur.AssignedPorts) != 1 || cur.AssignedPorts[0].HostPort <= 0 {
			return false, fmt.Sprintf("pid=%d ports=%+v", cur.Pid, cur.AssignedPorts)
		}
		migrated = cur
		return true, ""
	})

	newPort := migrated.AssignedPorts[0].HostPort
	if newPort < e2ePortStart2 || newPort > e2ePortEnd2 {
		t.Fatalf("expected migrated host port in node-2 range [%d, %d], got %d", e2ePortStart2, e2ePortEnd2, newPort)
	}
	recordedPIDs[migrated.Pid] = struct{}{}
	recordedPorts[newPort] = struct{}{}

	assertHTTPServeIsolated(t, newPort, migrating.ID, e2eIPPrefix2)

	// 等待旧节点 node-1 收到围栏指令并彻底清理旧进程、端口与 raile2e1 上的挂载 veth。
	waitUntil(t, 10*time.Second, "fenced old instance cleanup on node-1", func() (bool, string) {
		if err := syscall.Kill(oldPID, 0); !errors.Is(err, syscall.ESRCH) {
			return false, fmt.Sprintf("old pid %d still exists (err=%v)", oldPID, err)
		}
		if !isTCPPortBindable(oldPort) {
			return false, fmt.Sprintf("old port %d still occupied", oldPort)
		}
		if slaves, err := listBridgeSlaves(e2eBridge1); err != nil {
			return false, fmt.Sprintf("list slaves on %s err=%v", e2eBridge1, err)
		} else if len(slaves) > 0 {
			return false, fmt.Sprintf("bridge %s still has slaves: %v", e2eBridge1, slaves)
		}
		return true, ""
	})

	// 删除全部容器并等待控制面与 Agent 确认终结（返回 codes.NotFound）。
	for _, id := range allIDs {
		delCtx, delCancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := client.DeleteContainer(delCtx, &apiv1.DeleteContainerReq{ID: id})
		delCancel()
		if err != nil {
			t.Fatalf("DeleteContainer(%s) failed: %v", id, err)
		}
	}
	for _, id := range allIDs {
		waitContainerNotFound(t, client, id)
	}

	// 在 t.Cleanup 删除网桥前校验零残留进程、端口、veth 与容器 cgroup 目录。
	assertZeroLeaks(t, allIDs, recordedPIDs, recordedPorts)
}

func buildTestWorkloadAndRootfs(t *testing.T) (tmpDir, rootfsDir string) {
	t.Helper()
	tmpDir = t.TempDir()
	workloadBin := filepath.Join(tmpDir, "testworkload")

	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	cmd := exec.Command("go", "build", "-o", workloadBin, "./cmd/testworkload")
	cmd.Dir = repoRoot
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build testworkload failed: %v\n%s", err, string(out))
	}

	rootfsDir = filepath.Join(tmpDir, "rootfs")
	if err := linux.BuildMinimalRootfs(rootfsDir, workloadBin); err != nil {
		t.Fatalf("BuildMinimalRootfs failed: %v", err)
	}
	return tmpDir, rootfsDir
}

func newLinuxDriver(t *testing.T, cfg linux.Config) *linux.Driver {
	t.Helper()
	drv, err := linux.NewDriver(cfg)
	if err != nil {
		t.Fatalf("linux.NewDriver(bridge=%s, prefix=%s) failed: %v", cfg.BridgeName, cfg.CgroupPrefix, err)
	}
	return drv
}

type masterHandle struct {
	srv      *controlplane.Server
	addr     string
	cancel   context.CancelFunc
	done     chan struct{}
	stopOnce sync.Once
}

func startMaster(t *testing.T, dataDir string) *masterHandle {
	t.Helper()
	srv, err := controlplane.New(controlplane.Config{
		ListenAddr:        "127.0.0.1:0",
		DataDir:           dataDir,
		Strategy:          domain.StrategySpread,
		HeartbeatInterval: 150 * time.Millisecond,
		LeaseTTL:          1200 * time.Millisecond,
		ReconcileInterval: 100 * time.Millisecond,
		CompactThreshold:  64,
	})
	if err != nil {
		t.Fatalf("controlplane.New failed: %v", err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		srv.Stop()
		t.Fatalf("listen controlplane: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	h := &masterHandle{
		srv:    srv,
		addr:   lis.Addr().String(),
		cancel: cancel,
		done:   done,
	}
	go func() {
		defer close(done)
		if serveErr := srv.ServeListener(ctx, lis); serveErr != nil {
			t.Errorf("controlplane ServeListener error: %v", serveErr)
		}
	}()
	t.Cleanup(func() {
		h.stopOnce.Do(func() {
			h.cancel()
			h.srv.Stop()
			<-h.done
		})
	})
	return h
}

func startAgent(t *testing.T, cfg agent.Config, drv runtime.RuntimeDriver) {
	t.Helper()
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = "127.0.0.1:0"
	}
	if cfg.BackoffBase == 0 {
		cfg.BackoffBase = 200 * time.Millisecond
	}
	if cfg.BackoffMax == 0 {
		cfg.BackoffMax = 1 * time.Second
	}
	ag, err := agent.New(cfg, drv)
	if err != nil {
		t.Fatalf("agent.New(%s) failed: %v", cfg.NodeID, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- ag.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("agent %s exited with error: %v", cfg.NodeID, err)
			}
		case <-time.After(10 * time.Second):
			t.Errorf("timed out waiting for agent %s shutdown", cfg.NodeID)
		}
	})
}

func dialControlPlane(t *testing.T, addr string) apiv1.ControlPlaneServiceClient {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	cc, err := apiv1.Dial(ctx, addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	if err != nil {
		t.Fatalf("dial controlplane %s failed: %v", addr, err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	return apiv1.NewControlPlaneServiceClient(cc)
}

func waitNodesReady(t *testing.T, client apiv1.ControlPlaneServiceClient, nodeIDs ...string) {
	t.Helper()
	waitUntil(t, 10*time.Second, fmt.Sprintf("nodes %v Ready", nodeIDs), func() (bool, string) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		resp, err := client.ListNodes(ctx, &apiv1.ListNodesReq{})
		if err != nil {
			return false, fmt.Sprintf("ListNodes err=%v", err)
		}
		states := make(map[string]domain.NodeConnectivity, len(resp.Nodes))
		for _, n := range resp.Nodes {
			states[n.ID] = n.Connectivity
		}
		for _, id := range nodeIDs {
			if states[id] != domain.NodeReady {
				return false, fmt.Sprintf("node %s state=%q (all=%v)", id, states[id], states)
			}
		}
		return true, ""
	})
}

func createAndWaitRunning(t *testing.T, client apiv1.ControlPlaneServiceClient, name, rootfsDir string) domain.ContainerRecord {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	createResp, err := client.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: name,
		Spec: domain.ContainerSpec{
			Image:   rootfsDir,
			Command: []string{"/bin/app", "-mode=serve", "-addr=:8080"},
			Resources: domain.ResourceSpec{
				CPUMillis: 500,
				MemoryMB:  128,
				DiskMB:    32,
			},
			Ports: []domain.PortMapping{
				{ContainerPort: 8080, HostPort: 0, Protocol: "tcp"},
			},
			RestartPolicy: domain.RestartOnFailure,
			MaxRestarts:   3,
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer(%s) failed: %v", name, err)
	}
	id := createResp.Container.ID

	var running domain.ContainerRecord
	waitUntil(t, 15*time.Second, fmt.Sprintf("container %s running", name), func() (bool, string) {
		getCtx, getCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer getCancel()
		resp, err := client.GetContainer(getCtx, &apiv1.GetContainerReq{ID: id})
		if err != nil {
			return false, fmt.Sprintf("GetContainer err=%v", err)
		}
		cur := resp.Container
		if cur.ActualState != domain.ActualRunning || cur.Pid <= 0 || len(cur.AssignedPorts) != 1 || cur.AssignedPorts[0].HostPort <= 0 {
			return false, fmt.Sprintf("node=%s actual=%s pid=%d ports=%+v msg=%s",
				cur.NodeID, cur.ActualState, cur.Pid, cur.AssignedPorts, cur.StatusMessage)
		}
		running = cur
		return true, ""
	})
	return running
}

func expectedIPPrefix(t *testing.T, nodeID string) string {
	t.Helper()
	switch nodeID {
	case "node-1":
		return e2eIPPrefix1
	case "node-2":
		return e2eIPPrefix2
	default:
		t.Fatalf("unexpected nodeID %q", nodeID)
		return ""
	}
}

func assertHTTPServeIsolated(t *testing.T, hostPort int32, containerID, wantIPPrefix string) {
	t.Helper()
	url := fmt.Sprintf("http://127.0.0.1:%d/", hostPort)
	httpClient := &http.Client{Timeout: time.Second}
	wantHostname := "hostname=" + containerID
	wantIP := "ip=" + wantIPPrefix

	var lastBody string
	var lastErr string
	waitUntil(t, 10*time.Second, fmt.Sprintf("HTTP 200 on %s for %s", url, containerID), func() (bool, string) {
		resp, err := httpClient.Get(url)
		if err != nil {
			lastErr = err.Error()
			return false, lastErr
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		lastBody = strings.TrimSpace(string(raw))
		if resp.StatusCode != http.StatusOK {
			return false, fmt.Sprintf("status=%d body=%q", resp.StatusCode, lastBody)
		}
		if !strings.Contains(lastBody, wantHostname) || !strings.Contains(lastBody, "pid=1") || !strings.Contains(lastBody, wantIP) {
			return false, fmt.Sprintf("body=%q missing (%s, pid=1, %s)", lastBody, wantHostname, wantIP)
		}
		return true, ""
	})
}

func assertStartupLogViaGRPC(t *testing.T, client apiv1.ControlPlaneServiceClient, containerID string) {
	t.Helper()
	wantHostname := "hostname=" + containerID

	// pumpStream 在独立协程中异步消费容器 stdout，短暂轮询可避免服务刚就绪瞬间尚未落入日志缓冲的时序抖动。
	waitUntil(t, 5*time.Second, fmt.Sprintf("startup log via gRPC for %s", containerID), func() (bool, string) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		stream, err := client.StreamContainerLogs(ctx, &apiv1.StreamLogsReq{
			ContainerID: containerID,
			Follow:      false,
			Tail:        20,
		})
		if err != nil {
			return false, fmt.Sprintf("StreamContainerLogs err=%v", err)
		}
		var lines []string
		for {
			entry, recvErr := stream.Recv()
			if errors.Is(recvErr, io.EOF) {
				break
			}
			if recvErr != nil {
				return false, fmt.Sprintf("stream Recv err=%v", recvErr)
			}
			lines = append(lines, entry.Line)
		}
		joined := strings.Join(lines, "\n")
		if strings.Contains(joined, "listening") && strings.Contains(joined, wantHostname) {
			return true, ""
		}
		return false, fmt.Sprintf("logs=%q", joined)
	})
}

// assertExecEchoInContainer 经控制面 gRPC 双向流在已隔离容器的命名空间内执行 /bin/app -mode=echo，
// 校验 stdin 注入、自定义环境变量透传、stdout 回显以及非零退出码 5 准确返回。
func assertExecEchoInContainer(t *testing.T, client apiv1.ControlPlaneServiceClient, containerID string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	stream, err := client.ExecContainer(ctx)
	if err != nil {
		t.Fatalf("ExecContainer(%s) open failed: %v", containerID, err)
	}
	if err := stream.Send(&apiv1.ExecFrame{
		Init: &apiv1.ExecInit{
			ContainerID: containerID,
			Command:     []string{"/bin/app", "-mode=echo", "-code=5", "-env=RAIL_E2E_ENV"},
			Env:         map[string]string{"RAIL_E2E_ENV": "isolated-ok"},
		},
	}); err != nil {
		t.Fatalf("ExecContainer(%s) send init failed: %v", containerID, err)
	}
	if err := stream.Send(&apiv1.ExecFrame{
		Stream:     "stdin",
		Data:       []byte("hello-linux-exec\n"),
		CloseStdin: true,
	}); err != nil {
		t.Fatalf("ExecContainer(%s) send stdin failed: %v", containerID, err)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatalf("ExecContainer(%s) CloseSend failed: %v", containerID, err)
	}

	var out strings.Builder
	var sawExited bool
	var exitCode int32
	for {
		fr, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		if recvErr != nil {
			t.Fatalf("ExecContainer(%s) recv failed: %v", containerID, recvErr)
		}
		if len(fr.Data) > 0 && fr.Stream != "stderr" {
			out.Write(fr.Data)
		}
		if fr.Exited {
			sawExited = true
			exitCode = fr.ExitCode
			if fr.Error != "" {
				t.Fatalf("ExecContainer(%s) returned error frame: %s", containerID, fr.Error)
			}
		}
	}
	if !sawExited || exitCode != 5 {
		t.Fatalf("ExecContainer(%s) exit mismatch: sawExited=%v code=%d out=%q", containerID, sawExited, exitCode, out.String())
	}
	got := out.String()
	if !strings.Contains(got, "ECHO:hello-linux-exec") || !strings.Contains(got, "ENV:RAIL_E2E_ENV=isolated-ok") {
		t.Fatalf("ExecContainer(%s) unexpected stdout: %q", containerID, got)
	}
}

// assertNonZeroCgroupStats 等待控制面心跳汇集到容器来自真实 cgroup v1/v2 的非零内存占用指标。
func assertNonZeroCgroupStats(t *testing.T, client apiv1.ControlPlaneServiceClient, containerID string) {
	t.Helper()
	waitUntil(t, 8*time.Second, fmt.Sprintf("non-zero cgroup stats for %s", containerID), func() (bool, string) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		resp, err := client.GetContainerStats(ctx, &apiv1.GetContainerStatsReq{ContainerID: containerID})
		if err != nil {
			return false, fmt.Sprintf("GetContainerStats err=%v", err)
		}
		if len(resp.Stats) != 1 || resp.Stats[0].MemoryBytes <= 0 {
			return false, fmt.Sprintf("stats=%+v", resp.Stats)
		}
		return true, ""
	})
}

func waitContainerNotFound(t *testing.T, client apiv1.ControlPlaneServiceClient, containerID string) {
	t.Helper()
	waitUntil(t, 15*time.Second, fmt.Sprintf("container %s deletion", containerID), func() (bool, string) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		resp, err := client.GetContainer(ctx, &apiv1.GetContainerReq{ID: containerID})
		if status.Code(err) == codes.NotFound {
			return true, ""
		}
		if err != nil {
			return false, fmt.Sprintf("GetContainer err=%v", err)
		}
		return false, fmt.Sprintf("desired=%s actual=%s node=%s",
			resp.Container.DesiredState, resp.Container.ActualState, resp.Container.NodeID)
	})
}

func assertZeroLeaks(t *testing.T, containerIDs []string, pids map[int]struct{}, ports map[int32]struct{}) {
	t.Helper()

	for pid := range pids {
		if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
			t.Errorf("leaked container process pid=%d (kill(0) err=%v)", pid, err)
		}
	}
	for port := range ports {
		if !isTCPPortBindable(port) {
			t.Errorf("leaked host port %d still occupied after delete", port)
		}
	}
	for _, id := range containerIDs {
		for _, brName := range []string{e2eBridge1, e2eBridge2} {
			hostVeth := expectedHostVeth(brName, id)
			if _, err := netlink.LinkByName(hostVeth); err == nil {
				t.Errorf("leaked host veth %s on bridge %s for container %s", hostVeth, brName, id)
			} else if !isLinkNotFound(err) {
				t.Errorf("check host veth %s on bridge %s for container %s failed: %v", hostVeth, brName, id, err)
			}
		}
		for _, prefix := range []string{e2eCgroupPrefix1, e2eCgroupPrefix2} {
			for _, dir := range findContainerCgroupDirs(prefix, id) {
				t.Errorf("leaked cgroup dir %s", dir)
			}
		}
	}
	for _, brName := range []string{e2eBridge1, e2eBridge2} {
		slaves, err := listBridgeSlaves(brName)
		if err != nil {
			t.Errorf("list slaves on bridge %s failed: %v", brName, err)
			continue
		}
		if len(slaves) > 0 {
			t.Errorf("bridge %s has leaked slave veths: %v", brName, slaves)
		}
	}
}

// expectedHostVeth 与 internal/runtime/linux/network_linux.go 中的 vethPairNames 保持一致，
// 使用 bridgeName + "\x00" + containerID 精确定位对应网桥上的宿主机端 veth。
func expectedHostVeth(bridgeName, containerID string) string {
	sum := sha256.Sum256([]byte(bridgeName + "\x00" + containerID))
	return vethHostPrefix + hex.EncodeToString(sum[:vethHashBytes])
}

func isTCPPortBindable(port int32) bool {
	ln, err := net.Listen("tcp", fmt.Sprintf("0.0.0.0:%d", port))
	if err != nil {
		return false
	}
	_ = ln.Close()
	return true
}

func listBridgeSlaves(bridgeName string) ([]string, error) {
	br, err := netlink.LinkByName(bridgeName)
	if err != nil {
		if isLinkNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	brIdx := br.Attrs().Index
	links, err := netlink.LinkList()
	if err != nil {
		return nil, err
	}
	var slaves []string
	for _, l := range links {
		if l.Attrs().MasterIndex == brIdx {
			slaves = append(slaves, l.Attrs().Name)
		}
	}
	sort.Strings(slaves)
	return slaves, nil
}

func cleanupBridge(name string) {
	link, err := netlink.LinkByName(name)
	if err != nil {
		return
	}
	if err := netlink.LinkDel(link); err != nil && !isLinkNotFound(err) {
		log.Printf("[WARN] cleanup bridge %s failed: %v", name, err)
	}
}

func isLinkNotFound(err error) bool {
	if err == nil {
		return false
	}
	var notFound netlink.LinkNotFoundError
	return errors.As(err, &notFound) || errors.Is(err, syscall.ENODEV)
}

func findContainerCgroupDirs(prefix, containerID string) []string {
	var leaked []string
	for _, parent := range candidateCgroupPrefixDirs(prefix) {
		dir := filepath.Join(parent, containerID)
		if _, err := os.Stat(dir); err == nil {
			leaked = append(leaked, dir)
		}
	}
	return leaked
}

// cleanupCgroupPrefix 按 cgroup v2/v1 布局尽力移除测试创建的父前缀目录，保持特权宿主机整洁。
func cleanupCgroupPrefix(prefix string) {
	for _, parent := range candidateCgroupPrefixDirs(prefix) {
		if err := os.Remove(parent); err != nil && !errors.Is(err, os.ErrNotExist) {
			log.Printf("[WARN] cleanup cgroup prefix dir %s failed: %v", parent, err)
		}
	}
}

// candidateCgroupPrefixDirs 返回宿主机 cgroup v2 统一层级或 v1 各控制器（含 cpu,cpuacct 等合并挂载）下的前缀目录候选。
func candidateCgroupPrefixDirs(prefix string) []string {
	if info, err := os.Stat(filepath.Join(hostCgroupRoot, "cgroup.controllers")); err == nil && info.Mode().IsRegular() {
		return []string{filepath.Join(hostCgroupRoot, prefix)}
	}
	entries, err := os.ReadDir(hostCgroupRoot)
	if err != nil {
		return nil
	}
	seen := make(map[string]struct{})
	var dirs []string
	for _, entry := range entries {
		name := entry.Name()
		if !matchesV1Controller(name) {
			continue
		}
		candidate := filepath.Join(hostCgroupRoot, name)
		info, statErr := os.Stat(candidate)
		if statErr != nil || !info.IsDir() {
			continue
		}
		parent := filepath.Join(candidate, prefix)
		if _, dup := seen[parent]; dup {
			continue
		}
		seen[parent] = struct{}{}
		dirs = append(dirs, parent)
	}
	sort.Strings(dirs)
	return dirs
}

func matchesV1Controller(name string) bool {
	for _, token := range strings.Split(name, ",") {
		switch token {
		case "cpu", "memory", "pids":
			return true
		}
	}
	return false
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() (bool, string)) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastMsg string
	for {
		ok, msg := cond()
		if ok {
			return
		}
		lastMsg = msg
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s: %s", desc, lastMsg)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
