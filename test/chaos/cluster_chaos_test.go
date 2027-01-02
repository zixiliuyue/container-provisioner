package chaos_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/agent"
	"github.com/zixiliuyue/container-provisioner/internal/controlplane"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"github.com/zixiliuyue/container-provisioner/internal/runtime"
	"github.com/zixiliuyue/container-provisioner/internal/runtime/proc"
	"github.com/zixiliuyue/container-provisioner/internal/runtime/sim"
	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
	"github.com/zixiliuyue/container-provisioner/internal/webui"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// partitionProxy 是可动态断开与恢复的本地 TCP 转发代理，用于在单机测试中真实模拟
// Agent 到 Master 的网络分区（而非 cancel ctx 触发优雅 DeregisterNode）。
type partitionProxy struct {
	targetAddr string
	lis        net.Listener

	mu     sync.Mutex
	broken bool
	closed bool
	conns  map[net.Conn]struct{}
	wg     sync.WaitGroup
}

func newPartitionProxy(t *testing.T, targetAddr string) *partitionProxy {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen partition proxy: %v", err)
	}
	p := &partitionProxy{
		targetAddr: targetAddr,
		lis:        lis,
		conns:      make(map[net.Conn]struct{}),
	}
	p.wg.Add(1)
	go p.acceptLoop()
	t.Cleanup(p.Close)
	return p
}

func (p *partitionProxy) Addr() string {
	return p.lis.Addr().String()
}

// Cut 模拟网络断开：拒绝新连接并立即强制关闭全部既有长连接，迫使 HTTP/2 心跳断流超时。
func (p *partitionProxy) Cut() {
	p.mu.Lock()
	p.broken = true
	toClose := make([]net.Conn, 0, len(p.conns))
	for c := range p.conns {
		toClose = append(toClose, c)
	}
	p.conns = make(map[net.Conn]struct{})
	p.mu.Unlock()

	for _, c := range toClose {
		_ = c.Close()
	}
}

// Heal 恢复网络连通性，允许 Agent 重新建立到 Master 的 TCP/HTTP2 连接。
func (p *partitionProxy) Heal() {
	p.mu.Lock()
	p.broken = false
	p.mu.Unlock()
}

func (p *partitionProxy) Close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	p.broken = true
	toClose := make([]net.Conn, 0, len(p.conns))
	for c := range p.conns {
		toClose = append(toClose, c)
	}
	p.conns = make(map[net.Conn]struct{})
	p.mu.Unlock()

	_ = p.lis.Close()
	for _, c := range toClose {
		_ = c.Close()
	}
	p.wg.Wait()
}

func (p *partitionProxy) acceptLoop() {
	defer p.wg.Done()
	for {
		src, err := p.lis.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		if p.broken || p.closed {
			p.mu.Unlock()
			_ = src.Close()
			continue
		}
		p.conns[src] = struct{}{}
		p.mu.Unlock()

		p.wg.Add(1)
		go func(clientConn net.Conn) {
			defer p.wg.Done()
			defer p.dropConn(clientConn)

			dst, dialErr := net.DialTimeout("tcp", p.targetAddr, time.Second)
			if dialErr != nil {
				return
			}
			p.mu.Lock()
			if p.broken || p.closed {
				p.mu.Unlock()
				_ = dst.Close()
				return
			}
			p.conns[dst] = struct{}{}
			p.mu.Unlock()
			defer p.dropConn(dst)

			done := make(chan struct{}, 2)
			go func() {
				_, _ = io.Copy(dst, clientConn)
				done <- struct{}{}
			}()
			go func() {
				_, _ = io.Copy(clientConn, dst)
				done <- struct{}{}
			}()
			<-done
		}(src)
	}
}

func (p *partitionProxy) dropConn(c net.Conn) {
	p.mu.Lock()
	delete(p.conns, c)
	p.mu.Unlock()
	_ = c.Close()
}

type masterHandle struct {
	srv      *controlplane.Server
	addr     string
	cancel   context.CancelFunc
	done     chan struct{}
	stopOnce sync.Once
	serveErr error
}

func (h *masterHandle) stop() error {
	h.stopOnce.Do(func() {
		h.cancel()
		h.srv.Stop()
		<-h.done
	})
	return h.serveErr
}

func startMaster(t *testing.T, addr, dataDir string, cfgMod func(*controlplane.Config)) *masterHandle {
	t.Helper()
	cfg := controlplane.Config{
		ListenAddr:        addr,
		DataDir:           dataDir,
		Strategy:          domain.StrategyBinPack,
		HeartbeatInterval: 100 * time.Millisecond,
		LeaseTTL:          600 * time.Millisecond,
		ReconcileInterval: 100 * time.Millisecond,
		CompactThreshold:  64,
	}
	if cfgMod != nil {
		cfgMod(&cfg)
	}
	srv, err := controlplane.New(cfg)
	if err != nil {
		t.Fatalf("create controlplane server: %v", err)
	}
	lis, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		srv.Stop()
		t.Fatalf("listen controlplane %s: %v", cfg.ListenAddr, err)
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
		h.serveErr = srv.ServeListener(ctx, lis)
	}()
	t.Cleanup(func() {
		_ = h.stop()
	})
	return h
}

func stopMaster(t *testing.T, h *masterHandle) {
	t.Helper()
	done := make(chan error, 1)
	go func() {
		done <- h.stop()
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("master exited with error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for master stop")
	}
}

type agentHandle struct {
	ag     *agent.Agent
	cancel context.CancelFunc
	done   chan error
}

func startAgent(t *testing.T, cfg agent.Config, drv runtime.RuntimeDriver) *agentHandle {
	t.Helper()
	if cfg.ListenAddr == "" {
		cfg.ListenAddr = "127.0.0.1:0"
	}
	if cfg.BackoffBase == 0 {
		cfg.BackoffBase = 100 * time.Millisecond
	}
	if cfg.BackoffMax == 0 {
		cfg.BackoffMax = 500 * time.Millisecond
	}
	ag, err := agent.New(cfg, drv)
	if err != nil {
		t.Fatalf("create agent %s: %v", cfg.NodeID, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- ag.Run(ctx)
	}()
	h := &agentHandle{ag: ag, cancel: cancel, done: done}
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Errorf("timed out waiting for agent %s exit", cfg.NodeID)
		}
	})
	return h
}

func dialControlPlane(t *testing.T, addr string) apiv1.ControlPlaneServiceClient {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	cc, err := apiv1.Dial(ctx, addr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	if err != nil {
		t.Fatalf("dial controlplane %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	return apiv1.NewControlPlaneServiceClient(cc)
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
		time.Sleep(40 * time.Millisecond)
	}
}

// pickFreeStaticPort 在非 Linux 临时端口区间 [25300, 25999] 内探测空闲端口，
// 避免与内核出站 ephemeral port 撞车或与其他测试的动态端口池重叠。
func pickFreeStaticPort(t *testing.T, avoid ...int32) int32 {
	t.Helper()
	skip := make(map[int32]bool, len(avoid))
	for _, p := range avoid {
		skip[p] = true
	}
	for port := int32(25300); port < 26000; port++ {
		if skip[port] {
			continue
		}
		lis, err := net.Listen("tcp", fmt.Sprintf(":%d", port))
		if err != nil {
			continue
		}
		_ = lis.Close()
		return port
	}
	t.Fatal("failed to allocate free static port in [25300, 25999]")
	return 0
}

func pickFreeTCPPort(t *testing.T) int32 {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("pick free tcp port: %v", err)
	}
	port := int32(lis.Addr().(*net.TCPAddr).Port)
	_ = lis.Close()
	return port
}

func nodeMap(nodes []domain.NodeRecord) map[string]domain.NodeRecord {
	m := make(map[string]domain.NodeRecord, len(nodes))
	for _, n := range nodes {
		m[n.ID] = n
	}
	return m
}

// TestChaosConcurrentOversubscription 验证高并发争抢超出集群容量 3 倍的容器与冲突静态端口时，
// 控制面与调度器在原子事务下保持零超卖、同节点无静态端口碰撞、溢出请求停留在 Pending 且 FailFast 返回 ResourceExhausted。
func TestChaosConcurrentOversubscription(t *testing.T) {
	master := startMaster(t, "127.0.0.1:0", t.TempDir(), func(cfg *controlplane.Config) {
		cfg.Strategy = domain.StrategyBinPack
		cfg.HeartbeatInterval = 150 * time.Millisecond
		cfg.LeaseTTL = 6 * time.Second
		cfg.ReconcileInterval = 150 * time.Millisecond
	})
	client := dialControlPlane(t, master.addr)

	// 3 节点总容量：CPU=3000, Mem=3072, Disk=6144；每容器占 500/512/512，全集群最多承载 6 个容器。
	capPerNode := domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 2048}
	for _, spec := range []struct {
		id     string
		labels map[string]string
	}{
		{"node-1", map[string]string{"role": "ingress"}},
		{"node-2", map[string]string{"role": "worker"}},
		{"node-3", map[string]string{"role": "worker"}},
	} {
		drv := sim.NewDriver(sim.SimConfig{
			PortAllocator: runtime.NewPortAllocator(21000, 21999, false),
		})
		startAgent(t, agent.Config{
			NodeID:         spec.id,
			MasterAddr:     master.addr,
			Capacity:       capPerNode,
			PortRangeStart: 21000,
			PortRangeEnd:   21999,
			Labels:         spec.labels,
		}, drv)
	}

	waitUntil(t, 5*time.Second, "all 3 nodes ready", func() (bool, string) {
		resp, err := client.ListNodes(context.Background(), &apiv1.ListNodesReq{})
		if err != nil {
			return false, err.Error()
		}
		if len(resp.Nodes) != 3 {
			return false, fmt.Sprintf("got %d nodes", len(resp.Nodes))
		}
		for _, n := range resp.Nodes {
			if n.Connectivity != domain.NodeReady {
				return false, fmt.Sprintf("node %s connectivity=%s", n.ID, n.Connectivity)
			}
		}
		return true, ""
	})

	const (
		totalReqs       = 20
		conflictReqs    = 5
		staticPort      = int32(25001)
		expectScheduled = 5 // node-1 因端口 25001 唯一最多 1 个；node-2/node-3 各 2 个共 4 个
	)
	startGate := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, totalReqs)

	for i := 0; i < totalReqs; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startGate

			reqSpec := domain.ContainerSpec{
				Image: "svc:v1",
				Resources: domain.ResourceSpec{
					CPUMillis: 500,
					MemoryMB:  512,
					DiskMB:    512,
				},
				RestartPolicy: domain.RestartOnFailure,
				MaxRestarts:   3,
			}
			// 前 5 个请求争抢唯一 ingress 节点的静态 HostPort=25001（必有且仅有 1 个成功）；
			// 后 15 个请求争抢 2 个 worker 节点的 4 个容量槽位，总需求达到全集群总容量的 3.33 倍。
			// 通过角色分区避免 worker 请求在并发乱序下提前占满 ingress 节点，确保静态端口竞态必被命中。
			if idx < conflictReqs {
				reqSpec.NodeSelector = map[string]string{"role": "ingress"}
				reqSpec.Ports = []domain.PortMapping{{ContainerPort: 8080, HostPort: staticPort, Protocol: "tcp"}}
			} else {
				reqSpec.NodeSelector = map[string]string{"role": "worker"}
			}
			// 在 -race 与全仓并发测试引发的慢盘 fsync 抖动下，20 路并发写 WAL 串行排队可能超过 5s。
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			_, err := client.CreateContainer(ctx, &apiv1.CreateContainerReq{
				IdempotencyKey: fmt.Sprintf("chaos-over-%d", idx),
				Name:           fmt.Sprintf("svc-%d", idx),
				Spec:           reqSpec,
			})
			if err != nil {
				errs <- fmt.Errorf("req %d: %w", idx, err)
			}
		}(i)
	}

	close(startGate)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("unexpected CreateContainer error: %v", err)
	}

	// 验证全部已调度容器收敛到 Running 后，集群资源账本与静态端口占用仍然零超卖、零冲突。
	waitUntil(t, 8*time.Second, "scheduled containers running", func() (bool, string) {
		resp, err := client.ListContainers(context.Background(), &apiv1.ListContainersReq{})
		if err != nil {
			return false, err.Error()
		}
		var scheduled, running int
		for _, c := range resp.Containers {
			if c.NodeID != "" {
				scheduled++
				if c.ActualState == domain.ActualRunning {
					running++
				}
			}
		}
		if scheduled != expectScheduled {
			return false, fmt.Sprintf("expected %d scheduled containers, got %d", expectScheduled, scheduled)
		}
		if running != scheduled {
			return false, fmt.Sprintf("running=%d scheduled=%d", running, scheduled)
		}
		return true, ""
	})

	nodesResp, err := client.ListNodes(context.Background(), &apiv1.ListNodesReq{})
	if err != nil {
		t.Fatalf("ListNodes: %v", err)
	}
	ctrsResp, err := client.ListContainers(context.Background(), &apiv1.ListContainersReq{})
	if err != nil {
		t.Fatalf("ListContainers: %v", err)
	}
	if len(ctrsResp.Containers) != totalReqs {
		t.Fatalf("expected %d containers, got %d", totalReqs, len(ctrsResp.Containers))
	}

	ledgerByNode := make(map[string]domain.ResourceSpec, 3)
	portOwners := make(map[string]map[int32]string)
	var scheduledCount, pendingCount, staticPortHolders int
	for _, c := range ctrsResp.Containers {
		if c.NodeID == "" {
			pendingCount++
			if c.ActualState != domain.ActualPending {
				t.Fatalf("unassigned container %s has state %s, want Pending", c.ID, c.ActualState)
			}
			continue
		}
		scheduledCount++
		ledgerByNode[c.NodeID] = ledgerByNode[c.NodeID].Add(c.Spec.Resources)
		if portOwners[c.NodeID] == nil {
			portOwners[c.NodeID] = make(map[int32]string)
		}
		for _, p := range c.AssignedPorts {
			if prev, dup := portOwners[c.NodeID][p.HostPort]; dup {
				t.Fatalf("port collision on node %s port %d between %s and %s", c.NodeID, p.HostPort, prev, c.ID)
			}
			portOwners[c.NodeID][p.HostPort] = c.ID
			if p.HostPort == staticPort {
				staticPortHolders++
				if c.NodeID != "node-1" {
					t.Fatalf("static port holder %s landed on %s, want node-1", c.ID, c.NodeID)
				}
			}
		}
	}
	if scheduledCount != expectScheduled || pendingCount != totalReqs-expectScheduled {
		t.Fatalf("unexpected distribution: scheduled=%d pending=%d", scheduledCount, pendingCount)
	}
	if staticPortHolders != 1 {
		t.Fatalf("expected exactly 1 container holding static port %d, got %d", staticPort, staticPortHolders)
	}

	for _, n := range nodesResp.Nodes {
		if n.Allocated.CPUMillis > n.Capacity.CPUMillis ||
			n.Allocated.MemoryMB > n.Capacity.MemoryMB ||
			n.Allocated.DiskMB > n.Capacity.DiskMB {
			t.Fatalf("node %s overcommitted: allocated=%+v capacity=%+v", n.ID, n.Allocated, n.Capacity)
		}
		expected := ledgerByNode[n.ID]
		if n.Allocated != expected {
			t.Fatalf("node %s ledger mismatch: node.Allocated=%+v expected=%+v", n.ID, n.Allocated, expected)
		}
		for port, owner := range portOwners[n.ID] {
			if got := n.AllocatedPorts[port]; got != owner {
				t.Fatalf("node %s AllocatedPorts[%d]=%q, want %q", n.ID, port, got, owner)
			}
		}
	}

	// 容量打满或静态端口冲突时再发起 FailFast 请求，必须直接拒绝并返回 ResourceExhausted。
	_, ffCapErr := client.CreateContainer(context.Background(), &apiv1.CreateContainerReq{
		IdempotencyKey: "chaos-over-failfast-cap",
		Name:           "overflow-ff-cap",
		FailFast:       true,
		Spec: domain.ContainerSpec{
			Image:         "svc:v1",
			Resources:     domain.ResourceSpec{CPUMillis: 500, MemoryMB: 512, DiskMB: 512},
			NodeSelector:  map[string]string{"role": "worker"},
			RestartPolicy: domain.RestartOnFailure,
			MaxRestarts:   3,
		},
	})
	if status.Code(ffCapErr) != codes.ResourceExhausted {
		t.Fatalf("expected ResourceExhausted for worker FailFast overflow, got %v", ffCapErr)
	}
	_, ffPortErr := client.CreateContainer(context.Background(), &apiv1.CreateContainerReq{
		IdempotencyKey: "chaos-over-failfast-port",
		Name:           "overflow-ff-port",
		FailFast:       true,
		Spec: domain.ContainerSpec{
			Image:         "svc:v1",
			Resources:     domain.ResourceSpec{CPUMillis: 500, MemoryMB: 512, DiskMB: 512},
			Ports:         []domain.PortMapping{{ContainerPort: 8080, HostPort: staticPort, Protocol: "tcp"}},
			NodeSelector:  map[string]string{"role": "ingress"},
			RestartPolicy: domain.RestartOnFailure,
			MaxRestarts:   3,
		},
	})
	if status.Code(ffPortErr) != codes.ResourceExhausted {
		t.Fatalf("expected ResourceExhausted for ingress static-port FailFast conflict, got %v", ffPortErr)
	}
}

// TestChaosNodePartitionFailoverAndSplitBrainFence 通过真实 TCP 分区代理切断运行着真实子进程的 node-1：
// 验证租约超时后控制面自动将其迁移至备节点（Epoch=2），且 node-1 重连后旧 Epoch=1 僵尸进程被 Fence 强制清理。
func TestChaosNodePartitionFailoverAndSplitBrainFence(t *testing.T) {
	// 放宽 LeaseTTL 至 1200ms 并配合 100ms 心跳与对账间隔，避免全包并行 -race 下慢盘 fsync 导致健康节点 node-2/node-3 误判抖动，
	// 同时仍能在 node-1 网络分区后快速触发故障转移。
	master := startMaster(t, "127.0.0.1:0", t.TempDir(), func(cfg *controlplane.Config) {
		cfg.HeartbeatInterval = 100 * time.Millisecond
		cfg.LeaseTTL = 1200 * time.Millisecond
		cfg.ReconcileInterval = 100 * time.Millisecond
	})
	client := dialControlPlane(t, master.addr)

	proxy := newPartitionProxy(t, master.addr)

	procDrv1, err := proc.NewDriver(t.TempDir(), runtime.NewPortAllocator(22000, 22499, true))
	if err != nil {
		t.Fatalf("init procDrv1: %v", err)
	}
	startAgent(t, agent.Config{
		NodeID:         "node-1",
		MasterAddr:     proxy.Addr(),
		Capacity:       domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 4096},
		PortRangeStart: 22000,
		PortRangeEnd:   22499,
	}, procDrv1)

	waitUntil(t, 6*time.Second, "node-1 ready", func() (bool, string) {
		resp, listErr := client.ListNodes(context.Background(), &apiv1.ListNodesReq{})
		if listErr != nil {
			return false, listErr.Error()
		}
		nm := nodeMap(resp.Nodes)
		n, ok := nm["node-1"]
		return ok && n.Connectivity == domain.NodeReady, fmt.Sprintf("nodes=%+v", resp.Nodes)
	})

	createResp, err := client.CreateContainer(context.Background(), &apiv1.CreateContainerReq{
		IdempotencyKey: "partition-app-1",
		Name:           "partition-app",
		Spec: domain.ContainerSpec{
			Image:         "busybox",
			Command:       []string{"/bin/sh", "-c", "echo alive; sleep 30"},
			Resources:     domain.ResourceSpec{CPUMillis: 500, MemoryMB: 256, DiskMB: 512},
			RestartPolicy: domain.RestartAlways,
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer: %v", err)
	}
	cid := createResp.Container.ID

	var oldPID int
	waitUntil(t, 6*time.Second, "container running on node-1 at epoch 1", func() (bool, string) {
		resp, getErr := client.GetContainer(context.Background(), &apiv1.GetContainerReq{ID: cid})
		if getErr != nil {
			return false, getErr.Error()
		}
		c := resp.Container
		if c.NodeID == "node-1" && c.PlacementEpoch == 1 && c.ActualState == domain.ActualRunning && c.Pid > 0 {
			oldPID = c.Pid
			return true, ""
		}
		return false, fmt.Sprintf("node=%s epoch=%d actual=%s pid=%d", c.NodeID, c.PlacementEpoch, c.ActualState, c.Pid)
	})

	// 确认日志流代理也能真实读取到 ProcDriver 输出。
	logStream, err := client.StreamContainerLogs(context.Background(), &apiv1.StreamLogsReq{
		ContainerID: cid,
		Follow:      false,
		Tail:        10,
	})
	if err != nil {
		t.Fatalf("StreamContainerLogs: %v", err)
	}
	var gotAlive bool
	for {
		entry, recvErr := logStream.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		if recvErr != nil {
			t.Fatalf("StreamContainerLogs recv: %v", recvErr)
		}
		if strings.Contains(entry.Line, "alive") {
			gotAlive = true
		}
	}
	if !gotAlive {
		t.Fatal("expected container logs to contain 'alive'")
	}

	// 启动备节点：node-2 用真实 ProcDriver，node-3 用 SimDriver（混测）。
	procDrv2, err := proc.NewDriver(t.TempDir(), runtime.NewPortAllocator(22500, 22999, true))
	if err != nil {
		t.Fatalf("init procDrv2: %v", err)
	}
	simDrv3 := sim.NewDriver(sim.SimConfig{
		PortAllocator: runtime.NewPortAllocator(23000, 23499, false),
	})
	startAgent(t, agent.Config{
		NodeID:         "node-2",
		MasterAddr:     master.addr,
		Capacity:       domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 4096},
		PortRangeStart: 22500,
		PortRangeEnd:   22999,
	}, procDrv2)
	startAgent(t, agent.Config{
		NodeID:         "node-3",
		MasterAddr:     master.addr,
		Capacity:       domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 4096},
		PortRangeStart: 23000,
		PortRangeEnd:   23499,
	}, simDrv3)

	waitUntil(t, 6*time.Second, "node-2 and node-3 ready", func() (bool, string) {
		resp, listErr := client.ListNodes(context.Background(), &apiv1.ListNodesReq{})
		if listErr != nil {
			return false, listErr.Error()
		}
		nm := nodeMap(resp.Nodes)
		return nm["node-2"].Connectivity == domain.NodeReady && nm["node-3"].Connectivity == domain.NodeReady,
			fmt.Sprintf("nodes=%+v", resp.Nodes)
	})

	// 制造真实网络分区：node-1 进程仍存活且不会发送 DeregisterNode，其 Epoch=1 子进程持续运行。
	proxy.Cut()

	// 等待租约过期触发控制面故障转移至备节点（Epoch=2）。
	var newNodeID string
	waitUntil(t, 8*time.Second, "failover to backup node at epoch 2", func() (bool, string) {
		nResp, nErr := client.ListNodes(context.Background(), &apiv1.ListNodesReq{})
		if nErr != nil {
			return false, nErr.Error()
		}
		nm := nodeMap(nResp.Nodes)
		if nm["node-1"].Connectivity != domain.NodeUnreachable {
			return false, fmt.Sprintf("node-1 connectivity=%s", nm["node-1"].Connectivity)
		}
		cResp, cErr := client.GetContainer(context.Background(), &apiv1.GetContainerReq{ID: cid})
		if cErr != nil {
			return false, cErr.Error()
		}
		c := cResp.Container
		if c.NodeID != "" && c.NodeID != "node-1" && c.PlacementEpoch == 2 && c.ActualState == domain.ActualRunning {
			newNodeID = c.NodeID
			return true, ""
		}
		return false, fmt.Sprintf("node=%s epoch=%d actual=%s", c.NodeID, c.PlacementEpoch, c.ActualState)
	})

	// 断言分区愈合前旧 Epoch=1 子进程确实仍存活（模拟真实脑裂窗口）。
	staleStatus, inspectErr := procDrv1.Inspect(context.Background(), cid)
	if inspectErr != nil || staleStatus.State != runtime.StateRunning {
		t.Fatalf("expected stale epoch=1 container to remain running during partition, status=%+v err=%v", staleStatus, inspectErr)
	}

	// 恢复网络：node-1 心跳携带旧 Epoch=1 上报，控制面返回 FenceStops 强制清理僵尸实例。
	proxy.Heal()

	waitUntil(t, 8*time.Second, "node-1 reconnected and fenced stale container", func() (bool, string) {
		nResp, nErr := client.ListNodes(context.Background(), &apiv1.ListNodesReq{})
		if nErr != nil {
			return false, nErr.Error()
		}
		nm := nodeMap(nResp.Nodes)
		if nm["node-1"].Connectivity != domain.NodeReady {
			return false, fmt.Sprintf("node-1 connectivity=%s", nm["node-1"].Connectivity)
		}
		_, stErr := procDrv1.Inspect(context.Background(), cid)
		if !errors.Is(stErr, runtime.ErrContainerNotFound) {
			return false, fmt.Sprintf("stale container still present on node-1: err=%v", stErr)
		}
		return true, ""
	})

	// 确认旧 PID 在操作系统侧已退出，且三节点运行时汇总恰有 1 个运行实例。
	waitUntil(t, 3*time.Second, "stale pid exited", func() (bool, string) {
		err := syscall.Kill(oldPID, 0)
		if errors.Is(err, syscall.ESRCH) {
			return true, ""
		}
		return false, fmt.Sprintf("old pid %d still alive (err=%v)", oldPID, err)
	})

	var totalRunning int
	for _, entry := range []struct {
		name string
		drv  runtime.RuntimeDriver
	}{
		{"node-1", procDrv1},
		{"node-2", procDrv2},
		{"node-3", simDrv3},
	} {
		list, listErr := entry.drv.List(context.Background())
		if listErr != nil {
			t.Fatalf("list driver %s: %v", entry.name, listErr)
		}
		for _, st := range list {
			if st.State == runtime.StateRunning {
				totalRunning++
			}
		}
	}
	if totalRunning != 1 {
		t.Fatalf("expected exactly 1 running container across cluster after fence, got %d (newNode=%s)", totalRunning, newNodeID)
	}
}

// TestChaosMasterCrashRestartWALRecovery 验证控制面在运行与已删除容器并存时停机重启，
// 从同一 DataDir 的 WAL/Snapshot 中无损恢复节点资源账本、端口占用、容器 Epoch 与幂等键墓碑。
func TestChaosMasterCrashRestartWALRecovery(t *testing.T) {
	dataDir := t.TempDir()
	master1 := startMaster(t, "127.0.0.1:0", dataDir, func(cfg *controlplane.Config) {
		cfg.HeartbeatInterval = 120 * time.Millisecond
		cfg.LeaseTTL = 3 * time.Second
		cfg.ReconcileInterval = 120 * time.Millisecond
		cfg.CompactThreshold = 8
	})
	masterAddr := master1.addr
	client1 := dialControlPlane(t, masterAddr)

	port1 := pickFreeStaticPort(t)
	port2 := pickFreeStaticPort(t, port1)

	procDrv, err := proc.NewDriver(t.TempDir(), runtime.NewPortAllocator(24000, 24499, true))
	if err != nil {
		t.Fatalf("init procDrv: %v", err)
	}
	simDrv := sim.NewDriver(sim.SimConfig{
		PortAllocator: runtime.NewPortAllocator(24500, 24999, false),
	})
	startAgent(t, agent.Config{
		NodeID:         "node-a",
		MasterAddr:     masterAddr,
		Capacity:       domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 4096},
		PortRangeStart: 24000,
		PortRangeEnd:   24499,
		Labels:         map[string]string{"kind": "proc"},
	}, procDrv)
	startAgent(t, agent.Config{
		NodeID:         "node-b",
		MasterAddr:     masterAddr,
		Capacity:       domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 4096},
		PortRangeStart: 24500,
		PortRangeEnd:   24999,
		Labels:         map[string]string{"kind": "sim"},
	}, simDrv)

	waitUntil(t, 5*time.Second, "agents ready on master1", func() (bool, string) {
		resp, listErr := client1.ListNodes(context.Background(), &apiv1.ListNodesReq{})
		if listErr != nil {
			return false, listErr.Error()
		}
		nm := nodeMap(resp.Nodes)
		return nm["node-a"].Connectivity == domain.NodeReady && nm["node-b"].Connectivity == domain.NodeReady,
			fmt.Sprintf("nodes=%+v", resp.Nodes)
	})

	specActive := domain.ContainerSpec{
		Image:         "busybox",
		Command:       []string{"/bin/sh", "-c", "echo wal-ok; sleep 30"},
		Resources:     domain.ResourceSpec{CPUMillis: 500, MemoryMB: 256, DiskMB: 512},
		Ports:         []domain.PortMapping{{ContainerPort: 8080, HostPort: port1, Protocol: "tcp"}},
		NodeSelector:  map[string]string{"kind": "proc"},
		RestartPolicy: domain.RestartAlways,
	}
	c1Resp, err := client1.CreateContainer(context.Background(), &apiv1.CreateContainerReq{
		IdempotencyKey: "key-active-1",
		Name:           "active-wal",
		Spec:           specActive,
	})
	if err != nil {
		t.Fatalf("create c1: %v", err)
	}
	c1ID := c1Resp.Container.ID

	specDeleted := domain.ContainerSpec{
		Image:         "svc:del",
		Resources:     domain.ResourceSpec{CPUMillis: 500, MemoryMB: 256, DiskMB: 512},
		Ports:         []domain.PortMapping{{ContainerPort: 9090, HostPort: port2, Protocol: "tcp"}},
		NodeSelector:  map[string]string{"kind": "sim"},
		RestartPolicy: domain.RestartOnFailure,
		MaxRestarts:   3,
	}
	c2Resp, err := client1.CreateContainer(context.Background(), &apiv1.CreateContainerReq{
		IdempotencyKey: "key-deleted-1",
		Name:           "deleted-wal",
		Spec:           specDeleted,
	})
	if err != nil {
		t.Fatalf("create c2: %v", err)
	}
	c2ID := c2Resp.Container.ID

	waitUntil(t, 5*time.Second, "c1 and c2 running", func() (bool, string) {
		r1, e1 := client1.GetContainer(context.Background(), &apiv1.GetContainerReq{ID: c1ID})
		r2, e2 := client1.GetContainer(context.Background(), &apiv1.GetContainerReq{ID: c2ID})
		if e1 != nil || e2 != nil {
			return false, fmt.Sprintf("e1=%v e2=%v", e1, e2)
		}
		return r1.Container.ActualState == domain.ActualRunning && r2.Container.ActualState == domain.ActualRunning,
			fmt.Sprintf("c1=%s c2=%s", r1.Container.ActualState, r2.Container.ActualState)
	})

	if _, err := client1.DeleteContainer(context.Background(), &apiv1.DeleteContainerReq{ID: c2ID}); err != nil {
		t.Fatalf("delete c2: %v", err)
	}
	waitUntil(t, 5*time.Second, "c2 finalized deleted", func() (bool, string) {
		_, getErr := client1.GetContainer(context.Background(), &apiv1.GetContainerReq{ID: c2ID})
		if status.Code(getErr) == codes.NotFound {
			return true, ""
		}
		return false, fmt.Sprintf("c2 err=%v", getErr)
	})

	beforeNodesResp, err := client1.ListNodes(context.Background(), &apiv1.ListNodesReq{})
	if err != nil {
		t.Fatalf("ListNodes before restart: %v", err)
	}
	beforeC1Resp, err := client1.GetContainer(context.Background(), &apiv1.GetContainerReq{ID: c1ID})
	if err != nil {
		t.Fatalf("GetContainer c1 before restart: %v", err)
	}

	// 停止 master1 并在完全相同的 DataDir 与监听地址上拉起全新 master2。
	stopMaster(t, master1)
	master2 := startMaster(t, masterAddr, dataDir, func(cfg *controlplane.Config) {
		cfg.HeartbeatInterval = 120 * time.Millisecond
		cfg.LeaseTTL = 3 * time.Second
		cfg.ReconcileInterval = 120 * time.Millisecond
		cfg.CompactThreshold = 8
	})
	client2 := dialControlPlane(t, master2.addr)

	afterNodesResp, err := client2.ListNodes(context.Background(), &apiv1.ListNodesReq{})
	if err != nil {
		t.Fatalf("ListNodes after restart: %v", err)
	}
	beforeNodes := nodeMap(beforeNodesResp.Nodes)
	afterNodes := nodeMap(afterNodesResp.Nodes)
	for _, nid := range []string{"node-a", "node-b"} {
		bn, okB := beforeNodes[nid]
		an, okA := afterNodes[nid]
		if !okB || !okA {
			t.Fatalf("node %s missing across restart: before=%v after=%v", nid, okB, okA)
		}
		if an.Allocated != bn.Allocated {
			t.Fatalf("node %s Allocated mismatch after restart: got=%+v want=%+v", nid, an.Allocated, bn.Allocated)
		}
	}
	if afterNodes["node-a"].AllocatedPorts[port1] != c1ID {
		t.Fatalf("node-a lost reserved port %d after restart: %+v", port1, afterNodes["node-a"].AllocatedPorts)
	}
	if _, leaked := afterNodes["node-b"].AllocatedPorts[port2]; leaked {
		t.Fatalf("node-b leaked deleted container port %d after restart: %+v", port2, afterNodes["node-b"].AllocatedPorts)
	}

	afterC1Resp, err := client2.GetContainer(context.Background(), &apiv1.GetContainerReq{ID: c1ID})
	if err != nil {
		t.Fatalf("GetContainer c1 after restart: %v", err)
	}
	if afterC1Resp.Container.NodeID != beforeC1Resp.Container.NodeID ||
		afterC1Resp.Container.PlacementEpoch != beforeC1Resp.Container.PlacementEpoch {
		t.Fatalf("c1 placement changed across restart: before=(%s,%d) after=(%s,%d)",
			beforeC1Resp.Container.NodeID, beforeC1Resp.Container.PlacementEpoch,
			afterC1Resp.Container.NodeID, afterC1Resp.Container.PlacementEpoch)
	}

	// 验证活跃容器幂等键重放命中同一 ID。
	replayResp, err := client2.CreateContainer(context.Background(), &apiv1.CreateContainerReq{
		IdempotencyKey: "key-active-1",
		Name:           "active-wal",
		Spec:           specActive,
	})
	if err != nil {
		t.Fatalf("replay active key after restart: %v", err)
	}
	if !replayResp.Replayed || replayResp.Container.ID != c1ID {
		t.Fatalf("unexpected replay resp: replayed=%v id=%s want=%s", replayResp.Replayed, replayResp.Container.ID, c1ID)
	}

	// 验证已删除容器幂等墓碑在重启后仍阻止误复活。
	_, tombstoneErr := client2.CreateContainer(context.Background(), &apiv1.CreateContainerReq{
		IdempotencyKey: "key-deleted-1",
		Name:           "deleted-wal",
		Spec:           specDeleted,
	})
	if status.Code(tombstoneErr) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for deleted idempotency tombstone, got %v", tombstoneErr)
	}

	// 验证重启后可继续复用已释放端口 port2 创建新容器，并可彻底删除旧容器 c1。
	c3Resp, err := client2.CreateContainer(context.Background(), &apiv1.CreateContainerReq{
		IdempotencyKey: "key-after-restart",
		Name:           "post-restart",
		Spec: domain.ContainerSpec{
			Image:         "svc:v2",
			Resources:     domain.ResourceSpec{CPUMillis: 500, MemoryMB: 256, DiskMB: 512},
			Ports:         []domain.PortMapping{{ContainerPort: 9090, HostPort: port2, Protocol: "tcp"}},
			NodeSelector:  map[string]string{"kind": "sim"},
			RestartPolicy: domain.RestartOnFailure,
			MaxRestarts:   3,
		},
	})
	if err != nil {
		t.Fatalf("create c3 after restart: %v", err)
	}
	waitUntil(t, 5*time.Second, "c3 running after restart", func() (bool, string) {
		resp, getErr := client2.GetContainer(context.Background(), &apiv1.GetContainerReq{ID: c3Resp.Container.ID})
		if getErr != nil {
			return false, getErr.Error()
		}
		return resp.Container.ActualState == domain.ActualRunning, string(resp.Container.ActualState)
	})

	if _, err := client2.DeleteContainer(context.Background(), &apiv1.DeleteContainerReq{ID: c1ID}); err != nil {
		t.Fatalf("delete c1 after restart: %v", err)
	}
	waitUntil(t, 5*time.Second, "c1 finalized deleted after restart", func() (bool, string) {
		_, getErr := client2.GetContainer(context.Background(), &apiv1.GetContainerReq{ID: c1ID})
		if status.Code(getErr) == codes.NotFound {
			return true, ""
		}
		return false, fmt.Sprintf("c1 err=%v", getErr)
	})
}

// TestChaosCLIBinariesSmoke 编译并启动真实的 rail-master、rail-agent 与 railctl 三个可执行二进制，
// 端到端覆盖 create/get/list/logs/stop/start/nodes/drain/uncordon/delete 全链路命令。
func TestChaosCLIBinariesSmoke(t *testing.T) {
	binDir := t.TempDir()
	masterBin := filepath.Join(binDir, "rail-master")
	agentBin := filepath.Join(binDir, "rail-agent")
	ctlBin := filepath.Join(binDir, "railctl")

	repoRoot := filepath.Join("..", "..")
	for _, target := range []struct {
		out string
		pkg string
	}{
		{masterBin, "./cmd/rail-master"},
		{agentBin, "./cmd/rail-agent"},
		{ctlBin, "./cmd/railctl"},
	} {
		cmd := exec.Command("go", "build", "-o", target.out, target.pkg)
		cmd.Dir = repoRoot
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build %s failed: %v\n%s", target.pkg, err, string(out))
		}
	}

	stopCmdGracefully := func(cmd *exec.Cmd, name string) {
		if cmd.Process == nil {
			return
		}
		_ = cmd.Process.Signal(syscall.SIGTERM)
		waitDone := make(chan error, 1)
		go func() {
			waitDone <- cmd.Wait()
		}()
		select {
		case <-waitDone:
		case <-time.After(5 * time.Second):
			_ = cmd.Process.Kill()
			<-waitDone
			t.Errorf("%s did not exit within 5s after SIGTERM", name)
		}
	}

	masterPort := pickFreeTCPPort(t)
	masterAddr := fmt.Sprintf("127.0.0.1:%d", masterPort)
	masterCmd := exec.Command(masterBin,
		"-listen", masterAddr,
		"-data-dir", t.TempDir(),
		"-strategy", "Spread",
		"-heartbeat-interval", "150ms",
		"-lease-ttl", "1500ms",
		"-reconcile-interval", "150ms",
	)
	var masterBuf bytes.Buffer
	masterCmd.Stdout = &masterBuf
	masterCmd.Stderr = &masterBuf
	if err := masterCmd.Start(); err != nil {
		t.Fatalf("start rail-master: %v", err)
	}
	t.Cleanup(func() {
		stopCmdGracefully(masterCmd, "rail-master")
	})

	startAgentBin := func(nodeID, driver string) {
		cmd := exec.Command(agentBin,
			"-node-id", nodeID,
			"-master", masterAddr,
			"-listen", "127.0.0.1:0",
			"-driver", driver,
			"-state-dir", t.TempDir(),
			"-cpu", "2000",
			"-mem", "2048",
			"-disk", "4096",
			"-port-start", "25200",
			"-port-end", "25299",
			"-labels", "driver="+driver,
		)
		var buf bytes.Buffer
		cmd.Stdout = &buf
		cmd.Stderr = &buf
		if err := cmd.Start(); err != nil {
			t.Fatalf("start rail-agent %s: %v", nodeID, err)
		}
		t.Cleanup(func() {
			stopCmdGracefully(cmd, "rail-agent "+nodeID)
		})
	}
	startAgentBin("cli-node-1", "proc")
	startAgentBin("cli-node-2", "sim")

	runCTL := func(args ...string) (string, error) {
		full := append([]string{"-master", masterAddr}, args...)
		cmd := exec.Command(ctlBin, full...)
		out, err := cmd.CombinedOutput()
		return string(out), err
	}

	waitUntil(t, 8*time.Second, "railctl sees 2 ready nodes", func() (bool, string) {
		out, err := runCTL("nodes")
		if err != nil {
			return false, fmt.Sprintf("err=%v out=%s", err, out)
		}
		return strings.Contains(out, "cli-node-1") && strings.Contains(out, "cli-node-2") && strings.Count(out, "Ready") >= 2, out
	})

	createOut, err := runCTL(
		"create",
		"-image", "busybox",
		"-cmd", "/bin/sh -c 'echo cli-smoke; sleep 30'",
		"-cpu", "500",
		"-mem", "256",
		"-disk", "512",
		"-port", "8080",
		"-restart", "Always",
		"-selector", "driver=proc",
		"-idempotency-key", "cli-smoke-1",
		"-name", "smoke-app",
	)
	if err != nil {
		t.Fatalf("railctl create failed: %v\n%s", err, createOut)
	}
	var created domain.ContainerRecord
	if err := json.Unmarshal([]byte(createOut), &created); err != nil {
		t.Fatalf("parse create output as JSON failed: %v\nraw=%s", err, createOut)
	}

	waitUntil(t, 6*time.Second, "smoke container running", func() (bool, string) {
		out, getErr := runCTL("get", created.ID)
		if getErr != nil {
			return false, fmt.Sprintf("err=%v out=%s", getErr, out)
		}
		var rec domain.ContainerRecord
		if err := json.Unmarshal([]byte(out), &rec); err != nil {
			return false, out
		}
		return rec.ActualState == domain.ActualRunning, string(rec.ActualState)
	})

	if out, err := runCTL("list", "-node", "cli-node-1", "-desired", "Running", "-actual", "Running"); err != nil || !strings.Contains(out, created.ID) {
		t.Fatalf("railctl list mismatch: err=%v out=%s", err, out)
	}
	if out, err := runCTL("logs", created.ID, "-tail", "10"); err != nil || !strings.Contains(out, "cli-smoke") {
		t.Fatalf("railctl logs mismatch: err=%v out=%s", err, out)
	}
	if out, err := runCTL("stop", created.ID, "-grace", "2"); err != nil {
		t.Fatalf("railctl stop failed: %v\n%s", err, out)
	}
	waitUntil(t, 6*time.Second, "smoke container stopped", func() (bool, string) {
		out, getErr := runCTL("get", created.ID)
		if getErr != nil {
			return false, out
		}
		var rec domain.ContainerRecord
		if err := json.Unmarshal([]byte(out), &rec); err != nil {
			return false, out
		}
		return rec.ActualState == domain.ActualStopped, string(rec.ActualState)
	})
	if out, err := runCTL("start", created.ID); err != nil {
		t.Fatalf("railctl start failed: %v\n%s", err, out)
	}
	if out, err := runCTL("drain", "cli-node-1", "-evict=true"); err != nil {
		t.Fatalf("railctl drain failed: %v\n%s", err, out)
	}
	if out, err := runCTL("uncordon", "cli-node-1"); err != nil {
		t.Fatalf("railctl uncordon failed: %v\n%s", err, out)
	}
	if out, err := runCTL("delete", created.ID); err != nil {
		t.Fatalf("railctl delete failed: %v\n%s", err, out)
	}
	waitUntil(t, 6*time.Second, "smoke container deleted", func() (bool, string) {
		_, getErr := runCTL("get", created.ID)
		return getErr != nil, fmt.Sprintf("still exists (err=%v)", getErr)
	})
}

// TestChaosPhase3ProbesEventsExecStatsAndWebUI 端到端验收 Phase 3 全链路：
// 真实 rail-master（含内置 Web HTTP 服务）、ProcDriver 与 SimDriver 节点协同工作，
// 覆盖 HTTP 就绪/TCP 存活探针、非零内存 Stats 采样、经真实 TCP gRPC 代理的交互式 ExecContainer、
// 持久化事件账本（Created/Scheduled/Started/ReadinessPassed）及 Web UI /metrics 与 /api/v1/overview。
func TestChaosPhase3ProbesEventsExecStatsAndWebUI(t *testing.T) {
	// 编译纯 Go testworkload 以提供稳定的本地 HTTP/TCP 探测端点，避免测试依赖宿主机 python3 等外部工具。
	workloadBin := filepath.Join(t.TempDir(), "testworkload")
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatalf("resolve repo root: %v", err)
	}
	buildCmd := exec.Command("go", "build", "-o", workloadBin, "./cmd/testworkload")
	buildCmd.Dir = repoRoot
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("build testworkload failed: %v\n%s", err, string(out))
	}

	master := startMaster(t, "127.0.0.1:0", t.TempDir(), func(cfg *controlplane.Config) {
		cfg.Strategy = domain.StrategySpread
		cfg.HeartbeatInterval = 120 * time.Millisecond
		cfg.LeaseTTL = 3 * time.Second
		cfg.ReconcileInterval = 120 * time.Millisecond
	})
	httpLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen webui http: %v", err)
	}
	httpSrv := &http.Server{
		Handler:           webui.NewHandler(webui.NewControlPlaneAdapter(master.srv)),
		ReadHeaderTimeout: 5 * time.Second,
	}
	httpDone := make(chan struct{})
	go func() {
		defer close(httpDone)
		_ = httpSrv.Serve(httpLis)
	}()
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = httpSrv.Shutdown(shutdownCtx)
		<-httpDone
	})
	webBaseURL := "http://" + httpLis.Addr().String()

	client := dialControlPlane(t, master.addr)

	procDrv, err := proc.NewDriver(t.TempDir(), runtime.NewPortAllocator(24600, 24699, true))
	if err != nil {
		t.Fatalf("init procDrv: %v", err)
	}
	simDrv := sim.NewDriver(sim.SimConfig{
		PortAllocator: runtime.NewPortAllocator(24700, 24799, false),
	})
	startAgent(t, agent.Config{
		NodeID:         "p3-node-proc",
		MasterAddr:     master.addr,
		Capacity:       domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 4096},
		PortRangeStart: 24600,
		PortRangeEnd:   24699,
		Labels:         map[string]string{"driver": "proc"},
	}, procDrv)
	startAgent(t, agent.Config{
		NodeID:         "p3-node-sim",
		MasterAddr:     master.addr,
		Capacity:       domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 4096},
		PortRangeStart: 24700,
		PortRangeEnd:   24799,
		Labels:         map[string]string{"driver": "sim"},
	}, simDrv)

	waitUntil(t, 6*time.Second, "phase3 nodes ready", func() (bool, string) {
		resp, listErr := client.ListNodes(context.Background(), &apiv1.ListNodesReq{})
		if listErr != nil {
			return false, listErr.Error()
		}
		nm := nodeMap(resp.Nodes)
		return nm["p3-node-proc"].Connectivity == domain.NodeReady && nm["p3-node-sim"].Connectivity == domain.NodeReady,
			fmt.Sprintf("nodes=%+v", resp.Nodes)
	})

	probePort := pickFreeTCPPort(t)
	createResp, err := client.CreateContainer(context.Background(), &apiv1.CreateContainerReq{
		IdempotencyKey: "phase3-proc-1",
		Name:           "phase3-probe-app",
		Spec: domain.ContainerSpec{
			Image:         "testworkload",
			Command:       []string{workloadBin, "-mode=serve", fmt.Sprintf("-addr=127.0.0.1:%d", probePort)},
			Resources:     domain.ResourceSpec{CPUMillis: 500, MemoryMB: 256, DiskMB: 512},
			NodeSelector:  map[string]string{"driver": "proc"},
			RestartPolicy: domain.RestartOnFailure,
			MaxRestarts:   3,
			LivenessProbe: &domain.ProbeSpec{
				Type:             domain.ProbeTCP,
				Port:             probePort,
				InitialDelay:     50 * time.Millisecond,
				Period:           100 * time.Millisecond,
				Timeout:          500 * time.Millisecond,
				FailureThreshold: 3,
				SuccessThreshold: 1,
			},
			ReadinessProbe: &domain.ProbeSpec{
				Type:             domain.ProbeHTTP,
				Path:             "/",
				Port:             probePort,
				InitialDelay:     50 * time.Millisecond,
				Period:           100 * time.Millisecond,
				Timeout:          500 * time.Millisecond,
				FailureThreshold: 3,
				SuccessThreshold: 1,
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer phase3-probe-app: %v", err)
	}
	cid := createResp.Container.ID

	// 另在 SimDriver 节点创建第二个运行容器，以验证总览接口与 /metrics 统计跨双驱动节点准确汇总。
	simCreateResp, err := client.CreateContainer(context.Background(), &apiv1.CreateContainerReq{
		IdempotencyKey: "phase3-sim-1",
		Name:           "phase3-sim-app",
		Spec: domain.ContainerSpec{
			Image:         "sim:v1",
			Resources:     domain.ResourceSpec{CPUMillis: 500, MemoryMB: 256, DiskMB: 512},
			NodeSelector:  map[string]string{"driver": "sim"},
			RestartPolicy: domain.RestartAlways,
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer phase3-sim-app: %v", err)
	}
	simCID := simCreateResp.Container.ID

	waitUntil(t, 8*time.Second, "proc container running and ready via HTTP/TCP probes", func() (bool, string) {
		r1, e1 := client.GetContainer(context.Background(), &apiv1.GetContainerReq{ID: cid})
		r2, e2 := client.GetContainer(context.Background(), &apiv1.GetContainerReq{ID: simCID})
		if e1 != nil || e2 != nil {
			return false, fmt.Sprintf("e1=%v e2=%v", e1, e2)
		}
		if r1.Container.ActualState != domain.ActualRunning || !r1.Container.Ready {
			return false, fmt.Sprintf("proc actual=%s ready=%v probe=%q", r1.Container.ActualState, r1.Container.Ready, r1.Container.ProbeMessage)
		}
		if r2.Container.ActualState != domain.ActualRunning || !r2.Container.Ready {
			return false, fmt.Sprintf("sim actual=%s ready=%v", r2.Container.ActualState, r2.Container.Ready)
		}
		return true, ""
	})

	// 等待心跳上报采集到真实 /proc/<pid>/statm 非零内存指标。
	waitUntil(t, 6*time.Second, "non-zero memory stats for proc container", func() (bool, string) {
		resp, sErr := client.GetContainerStats(context.Background(), &apiv1.GetContainerStatsReq{ContainerID: cid})
		if sErr != nil {
			return false, sErr.Error()
		}
		if len(resp.Stats) != 1 || resp.Stats[0].MemoryBytes <= 0 {
			return false, fmt.Sprintf("stats=%+v", resp.Stats)
		}
		return true, ""
	})

	// 通过真实 TCP gRPC 执行双向流 ExecContainer，验证 stdin 写入、stdout 回传与退出码 3 透传。
	execCtx, execCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer execCancel()
	execStream, err := client.ExecContainer(execCtx)
	if err != nil {
		t.Fatalf("ExecContainer open stream: %v", err)
	}
	if err := execStream.Send(&apiv1.ExecFrame{
		Init: &apiv1.ExecInit{
			ContainerID: cid,
			Command:     []string{"/bin/sh", "-c", "read line; echo exec:$line; exit 3"},
		},
	}); err != nil {
		t.Fatalf("ExecContainer send init: %v", err)
	}
	if err := execStream.Send(&apiv1.ExecFrame{
		Stream:     "stdin",
		Data:       []byte("hello-phase3\n"),
		CloseStdin: true,
	}); err != nil {
		t.Fatalf("ExecContainer send stdin: %v", err)
	}
	if err := execStream.CloseSend(); err != nil {
		t.Fatalf("ExecContainer CloseSend: %v", err)
	}

	var execOut bytes.Buffer
	var sawExited bool
	var exitCode int32
	for {
		fr, recvErr := execStream.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		if recvErr != nil {
			t.Fatalf("ExecContainer recv: %v", recvErr)
		}
		if len(fr.Data) > 0 && fr.Stream != "stderr" {
			execOut.Write(fr.Data)
		}
		if fr.Exited {
			sawExited = true
			exitCode = fr.ExitCode
			if fr.Error != "" {
				t.Fatalf("ExecContainer returned frame error: %s", fr.Error)
			}
		}
	}
	if !sawExited || exitCode != 3 {
		t.Fatalf("ExecContainer exit mismatch: sawExited=%v exitCode=%d out=%q", sawExited, exitCode, execOut.String())
	}
	if !strings.Contains(execOut.String(), "exec:hello-phase3") {
		t.Fatalf("ExecContainer stdout missing expected marker, got %q", execOut.String())
	}

	// 验证事件账本包含 Created / Scheduled / Started / ReadinessPassed 四类关键生命周期与探针事件。
	waitUntil(t, 5*time.Second, "lifecycle and readiness events recorded", func() (bool, string) {
		evResp, evErr := client.ListEvents(context.Background(), &apiv1.ListEventsReq{
			ResourceID: cid,
			Limit:      100,
		})
		if evErr != nil {
			return false, evErr.Error()
		}
		seen := make(map[string]bool, len(evResp.Events))
		for _, ev := range evResp.Events {
			seen[ev.Reason] = true
		}
		for _, want := range []string{"Created", "Scheduled", "Started", "ReadinessPassed"} {
			if !seen[want] {
				return false, fmt.Sprintf("missing event %q (have=%v)", want, seen)
			}
		}
		return true, ""
	})

	// 核验内置 Web UI 首页、Prometheus /metrics 与 /api/v1/overview 输出准确反映当前集群状态。
	httpClient := &http.Client{Timeout: 3 * time.Second}
	indexResp, err := httpClient.Get(webBaseURL + "/")
	if err != nil {
		t.Fatalf("GET /: %v", err)
	}
	_ = indexResp.Body.Close()
	if indexResp.StatusCode != http.StatusOK || !strings.Contains(indexResp.Header.Get("Content-Type"), "text/html") {
		t.Fatalf("unexpected GET / status=%d content-type=%q", indexResp.StatusCode, indexResp.Header.Get("Content-Type"))
	}

	metricsResp, err := httpClient.Get(webBaseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	metricsBody, _ := io.ReadAll(metricsResp.Body)
	_ = metricsResp.Body.Close()
	if metricsResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics status=%d body=%s", metricsResp.StatusCode, string(metricsBody))
	}
	metricsText := string(metricsBody)
	for _, want := range []string{
		`rail_nodes_total{connectivity="Ready",draining="false"} 2`,
		`rail_containers_total{actual_state="Running",desired_state="Running",ready="true"} 2`,
		fmt.Sprintf(`rail_container_memory_bytes{container_id="%s"`, cid),
		`rail_events_total{reason="ReadinessPassed",type="Normal"}`,
	} {
		if !strings.Contains(metricsText, want) {
			t.Fatalf("/metrics missing %q:\n%s", want, metricsText)
		}
	}

	ovResp, err := httpClient.Get(webBaseURL + "/api/v1/overview")
	if err != nil {
		t.Fatalf("GET /api/v1/overview: %v", err)
	}
	ovBody, _ := io.ReadAll(ovResp.Body)
	_ = ovResp.Body.Close()
	if ovResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /api/v1/overview status=%d body=%s", ovResp.StatusCode, string(ovBody))
	}
	var overview webui.OverviewResponse
	if err := json.Unmarshal(ovBody, &overview); err != nil {
		t.Fatalf("unmarshal overview: %v\nraw=%s", err, string(ovBody))
	}
	if overview.Summary.NodesTotal != 2 || overview.Summary.NodesReady != 2 {
		t.Fatalf("unexpected overview node counts: %+v", overview.Summary)
	}
	if overview.Summary.ContainersTotal != 2 || overview.Summary.ContainersRunning != 2 || overview.Summary.ContainersReady != 2 {
		t.Fatalf("unexpected overview container counts: %+v", overview.Summary)
	}
	if overview.Stats[cid].MemoryBytes <= 0 {
		t.Fatalf("expected non-zero stats memory for %s in overview, got %+v", cid, overview.Stats[cid])
	}
}

// startRaftClusterNode 启动绑定指定监听器的 Raft 控制面节点（支持重启复用同一地址与 DataDir）。
func startRaftClusterNode(t *testing.T, lis net.Listener, cfg controlplane.Config) *masterHandle {
	t.Helper()
	srv, err := controlplane.New(cfg)
	if err != nil {
		_ = lis.Close()
		t.Fatalf("create raft controlplane %s: %v", cfg.NodeID, err)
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
		h.serveErr = srv.ServeListener(ctx, lis)
	}()
	t.Cleanup(func() {
		_ = h.stop()
	})
	return h
}

func waitForRaftLeader(t *testing.T, timeout time.Duration, nodes []*masterHandle, excludeID string) (idx int, st raft.Status) {
	t.Helper()
	waitUntil(t, timeout, "raft leader election", func() (bool, string) {
		var leaders []int
		var statuses []string
		for i, n := range nodes {
			if n == nil {
				statuses = append(statuses, fmt.Sprintf("idx%d=stopped", i))
				continue
			}
			cur := n.srv.RaftStatus()
			statuses = append(statuses, fmt.Sprintf("%s(role=%s,term=%d,leader=%s,applied=%d,snap=%d)",
				cur.NodeID, cur.Role, cur.Term, cur.LeaderID, cur.AppliedIndex, cur.SnapshotIndex))
			if cur.Role == raft.RoleLeader && cur.Term > 0 && cur.NodeID != excludeID {
				leaders = append(leaders, i)
			}
		}
		if len(leaders) == 1 {
			idx = leaders[0]
			st = nodes[idx].srv.RaftStatus()
			return true, ""
		}
		return false, strings.Join(statuses, "; ")
	})
	return idx, st
}

// TestChaosPhase4MultiMasterMTLSAndLeaderFailover 全栈验收 Phase 4 多主 Raft HA 与全链路 mTLS：
// 1) 签发自建 CA 与 master/agent/cli 三角色证书，启动 3 节点 mTLS Raft 控制面与 2 个 mTLS ProcDriver Agent；
// 2) 创建运行中容器后停掉当前 Raft Leader，验证剩余 2 节点选出新 Leader；
// 3) 验证原容器在宽限窗口内持续运行（原节点、Epoch 不变、RestartCount == 0、原 OS PID 未重启）；
// 4) 验证多主 mTLS LeaderPool 透明重定向至新 Leader 完成 Create / Stop / Delete 并触发快照压缩；
// 5) 重启旧 Leader 复用同一 DataDir 与地址，验证其以 Follower 身份通过快照/日志追平并拒绝直写（附带新 Leader 提示）。
func TestChaosPhase4MultiMasterMTLSAndLeaderFailover(t *testing.T) {
	masterIDs := []string{"master-1", "master-2", "master-3"}
	agentIDs := []string{"agent-1", "agent-2"}
	pki := tlsx.GenerateTestPKI(t, masterIDs, agentIDs, []string{"127.0.0.1"})

	// 先绑定全部 3 个监听器再构建 Peers，彻底消除随机端口探测到监听之间的 TOCTOU 竞争。
	listeners := make([]net.Listener, 3)
	peers := make([]raft.Peer, 3)
	masterAddrs := make([]string, 3)
	dataDirs := make([]string, 3)
	for i, id := range masterIDs {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen %s: %v", id, err)
		}
		listeners[i] = lis
		masterAddrs[i] = lis.Addr().String()
		peers[i] = raft.Peer{ID: id, Address: masterAddrs[i]}
		dataDirs[i] = t.TempDir()
	}

	buildMasterCfg := func(idx int) controlplane.Config {
		id := masterIDs[idx]
		pair := pki.MasterCerts[id]
		return controlplane.Config{
			ListenAddr:            masterAddrs[idx],
			DataDir:               dataDirs[idx],
			Strategy:              domain.StrategyBinPack,
			HeartbeatInterval:     150 * time.Millisecond,
			LeaseTTL:              1500 * time.Millisecond,
			ReconcileInterval:     150 * time.Millisecond,
			NodeID:                id,
			Peers:                 peers,
			SnapshotThreshold:     16,
			RaftElectionTimeout:   400 * time.Millisecond,
			RaftHeartbeatInterval: 60 * time.Millisecond,
			TLS: &tlsx.Config{
				CAFile:            pki.CACertPath,
				CertFile:          pair.CertPath,
				KeyFile:           pair.KeyPath,
				RequireClientCert: true,
			},
		}
	}

	masters := make([]*masterHandle, 3)
	for i := range masterIDs {
		masters[i] = startRaftClusterNode(t, listeners[i], buildMasterCfg(i))
	}

	oldLeaderIdx, oldLeaderSt := waitForRaftLeader(t, 15*time.Second, masters, "")
	oldLeaderID := oldLeaderSt.NodeID
	oldLeaderAddr := masterAddrs[oldLeaderIdx]

	// 启动 2 个启用双向 mTLS（含 AllowedClientOUs=[master]）的 ProcDriver Agent。
	for i, aid := range agentIDs {
		portStart := int32(26000 + i*300)
		portEnd := portStart + 299
		drv, err := proc.NewDriver(t.TempDir(), runtime.NewPortAllocator(portStart, portEnd, true))
		if err != nil {
			t.Fatalf("init proc driver for %s: %v", aid, err)
		}
		pair := pki.AgentCerts[aid]
		startAgent(t, agent.Config{
			NodeID:         aid,
			MasterAddrs:    masterAddrs,
			ListenAddr:     "127.0.0.1:0",
			Capacity:       domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 4096},
			PortRangeStart: portStart,
			PortRangeEnd:   portEnd,
			ServerTLS: &tlsx.Config{
				CAFile:            pki.CACertPath,
				CertFile:          pair.CertPath,
				KeyFile:           pair.KeyPath,
				RequireClientCert: true,
				AllowedClientOUs:  []string{tlsx.RoleMaster},
			},
			ClientTLS: &tlsx.Config{
				CAFile:   pki.CACertPath,
				CertFile: pair.CertPath,
				KeyFile:  pair.KeyPath,
			},
		}, drv)
	}

	cliTLS := &tlsx.Config{
		CAFile:   pki.CACertPath,
		CertFile: pki.CLICert.CertPath,
		KeyFile:  pki.CLICert.KeyPath,
	}
	pool, err := apiv1.NewLeaderPool(masterAddrs, cliTLS, nil, nil)
	if err != nil {
		t.Fatalf("NewLeaderPool: %v", err)
	}
	t.Cleanup(func() { _ = pool.Close() })

	waitUntil(t, 15*time.Second, "both mTLS agents ready", func() (bool, string) {
		var resp *apiv1.ListNodesResp
		callErr := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = c.ListNodes(ctx, &apiv1.ListNodesReq{}, opts...)
			return e
		})
		if callErr != nil {
			return false, callErr.Error()
		}
		if len(resp.Nodes) != 2 {
			return false, fmt.Sprintf("got %d nodes", len(resp.Nodes))
		}
		for _, n := range resp.Nodes {
			if n.Connectivity != domain.NodeReady {
				return false, fmt.Sprintf("node %s connectivity=%s", n.ID, n.Connectivity)
			}
		}
		return true, ""
	})

	// 创建持续运行的业务容器（必须跨 Leader 故障转移保持零重启）。
	var created1 *apiv1.CreateContainerResp
	if err := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var e error
		created1, e = c.CreateContainer(ctx, &apiv1.CreateContainerReq{
			IdempotencyKey: "chaos-ha-stable-1",
			Name:           "ha-stable",
			Spec: domain.ContainerSpec{
				Image:         "busybox",
				Command:       []string{"/bin/sh", "-c", "echo ha-alive; sleep 60"},
				Resources:     domain.ResourceSpec{CPUMillis: 500, MemoryMB: 256, DiskMB: 512},
				RestartPolicy: domain.RestartAlways,
			},
		}, opts...)
		return e
	}); err != nil {
		t.Fatalf("CreateContainer ha-stable: %v", err)
	}
	cid1 := created1.Container.ID

	var (
		origNodeID string
		origEpoch  uint64
		origPID    int
	)
	waitUntil(t, 12*time.Second, "ha-stable running", func() (bool, string) {
		var resp *apiv1.ContainerResp
		callErr := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = c.GetContainer(ctx, &apiv1.GetContainerReq{ID: cid1}, opts...)
			return e
		})
		if callErr != nil {
			return false, callErr.Error()
		}
		rec := resp.Container
		if rec.ActualState == domain.ActualRunning && rec.Pid > 0 && rec.NodeID != "" {
			origNodeID = rec.NodeID
			origEpoch = rec.PlacementEpoch
			origPID = rec.Pid
			if rec.RestartCount != 0 {
				return false, fmt.Sprintf("unexpected initial restart_count=%d", rec.RestartCount)
			}
			return true, ""
		}
		return false, fmt.Sprintf("node=%s state=%s pid=%d", rec.NodeID, rec.ActualState, rec.Pid)
	})

	// 停止当前 Raft Leader。
	stopMaster(t, masters[oldLeaderIdx])
	masters[oldLeaderIdx] = nil

	// (1) 验证剩余 2 节点选出新 Leader。
	newLeaderIdx, newLeaderSt := waitForRaftLeader(t, 15*time.Second, masters, oldLeaderID)
	newLeaderAddr := masterAddrs[newLeaderIdx]
	if newLeaderSt.Term <= oldLeaderSt.Term {
		t.Fatalf("expected new leader term > %d, got %d", oldLeaderSt.Term, newLeaderSt.Term)
	}

	// (2) 通过同一多主 mTLS pool（PreferredLeader 仍指向旧死节点）透明切换并验证原容器未迁移、未重启。
	var created2 *apiv1.CreateContainerResp
	if err := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		var e error
		created2, e = c.CreateContainer(ctx, &apiv1.CreateContainerReq{
			IdempotencyKey: "chaos-ha-new-2",
			Name:           "ha-new",
			Spec: domain.ContainerSpec{
				Image:         "busybox",
				Command:       []string{"/bin/sh", "-c", "echo ha-new; sleep 60"},
				Resources:     domain.ResourceSpec{CPUMillis: 500, MemoryMB: 256, DiskMB: 512},
				RestartPolicy: domain.RestartOnFailure,
			},
		}, opts...)
		return e
	}); err != nil {
		t.Fatalf("CreateContainer ha-new via failover pool: %v", err)
	}
	cid2 := created2.Container.ID

	waitUntil(t, 12*time.Second, "ha-new running", func() (bool, string) {
		var resp *apiv1.ContainerResp
		callErr := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = c.GetContainer(ctx, &apiv1.GetContainerReq{ID: cid2}, opts...)
			return e
		})
		if callErr != nil {
			return false, callErr.Error()
		}
		return resp.Container.ActualState == domain.ActualRunning, string(resp.Container.ActualState)
	})

	// 等待超过一个 LeaseTTL，确认新 Leader 租约宽限窗口保护运行中容器不被误迁移或重启。
	time.Sleep(1800 * time.Millisecond)
	var stableCheck *apiv1.ContainerResp
	if err := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var e error
		stableCheck, e = c.GetContainer(ctx, &apiv1.GetContainerReq{ID: cid1}, opts...)
		return e
	}); err != nil {
		t.Fatalf("GetContainer ha-stable after failover: %v", err)
	}
	if stableCheck.Container.NodeID != origNodeID ||
		stableCheck.Container.PlacementEpoch != origEpoch ||
		stableCheck.Container.RestartCount != 0 ||
		stableCheck.Container.Pid != origPID ||
		stableCheck.Container.ActualState != domain.ActualRunning {
		t.Fatalf("ha-stable disturbed by leader failover: got=%+v want(node=%s,epoch=%d,pid=%d,restarts=0)",
			stableCheck.Container, origNodeID, origEpoch, origPID)
	}
	if err := syscall.Kill(origPID, 0); err != nil {
		t.Fatalf("original OS pid %d died during leader failover: %v", origPID, err)
	}

	// (3) 经新 Leader 完成 StopContainer 与 DeleteContainer，并产生足够日志以触发快照压缩。
	if err := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		_, e := c.StopContainer(ctx, &apiv1.StopContainerReq{ID: cid2, GracePeriodSec: 1}, opts...)
		return e
	}); err != nil {
		t.Fatalf("StopContainer ha-new: %v", err)
	}
	waitUntil(t, 10*time.Second, "ha-new stopped", func() (bool, string) {
		var resp *apiv1.ContainerResp
		callErr := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = c.GetContainer(ctx, &apiv1.GetContainerReq{ID: cid2}, opts...)
			return e
		})
		if callErr != nil {
			return false, callErr.Error()
		}
		return resp.Container.ActualState == domain.ActualStopped, string(resp.Container.ActualState)
	})
	if err := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		_, e := c.DeleteContainer(ctx, &apiv1.DeleteContainerReq{ID: cid2}, opts...)
		return e
	}); err != nil {
		t.Fatalf("DeleteContainer ha-new: %v", err)
	}
	waitUntil(t, 10*time.Second, "ha-new deleted", func() (bool, string) {
		callErr := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			_, e := c.GetContainer(ctx, &apiv1.GetContainerReq{ID: cid2}, opts...)
			return e
		})
		return status.Code(callErr) == codes.NotFound, fmt.Sprintf("err=%v", callErr)
	})

	// 若日志条数尚未跨过 SnapshotThreshold=16，补充少量幂等创建/删除确保旧 Leader 重连能真正演练快照追平。
	for round := 0; round < 6 && masters[newLeaderIdx].srv.RaftStatus().SnapshotIndex == 0; round++ {
		var tmp *apiv1.CreateContainerResp
		key := fmt.Sprintf("chaos-ha-snap-%d", round)
		if err := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			tmp, e = c.CreateContainer(ctx, &apiv1.CreateContainerReq{
				IdempotencyKey: key,
				Name:           key,
				Spec: domain.ContainerSpec{
					Image:         "busybox",
					Command:       []string{"/bin/sh", "-c", "sleep 30"},
					Resources:     domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
					RestartPolicy: domain.RestartNever,
				},
			}, opts...)
			return e
		}); err != nil {
			t.Fatalf("create snapshot filler %s: %v", key, err)
		}
		tmpID := tmp.Container.ID
		_ = pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			_, e := c.DeleteContainer(ctx, &apiv1.DeleteContainerReq{ID: tmpID}, opts...)
			return e
		})
	}
	waitUntil(t, 10*time.Second, "new leader snapshot compacted", func() (bool, string) {
		st := masters[newLeaderIdx].srv.RaftStatus()
		return st.SnapshotIndex > 0, fmt.Sprintf("lastLog=%d applied=%d snapshot=%d", st.LastLogIndex, st.AppliedIndex, st.SnapshotIndex)
	})
	targetApplied := masters[newLeaderIdx].srv.RaftStatus().AppliedIndex
	targetTerm := masters[newLeaderIdx].srv.RaftStatus().Term

	// (4) 重启旧 Leader 复用同一 DataDir 与监听地址，验证其以 Follower 身份追平快照与日志。
	reboundLis, err := net.Listen("tcp", oldLeaderAddr)
	if err != nil {
		t.Fatalf("re-listen old leader %s: %v", oldLeaderAddr, err)
	}
	masters[oldLeaderIdx] = startRaftClusterNode(t, reboundLis, buildMasterCfg(oldLeaderIdx))

	waitUntil(t, 15*time.Second, "restarted old leader caught up via snapshot/logs", func() (bool, string) {
		oldSt := masters[oldLeaderIdx].srv.RaftStatus()
		if oldSt.Role != raft.RoleFollower {
			return false, fmt.Sprintf("old role=%s term=%d", oldSt.Role, oldSt.Term)
		}
		if oldSt.Term != targetTerm || oldSt.AppliedIndex < targetApplied || oldSt.SnapshotIndex == 0 {
			return false, fmt.Sprintf("old(term=%d,applied=%d,snap=%d) want(term=%d,applied>=%d,snap>0)",
				oldSt.Term, oldSt.AppliedIndex, oldSt.SnapshotIndex, targetTerm, targetApplied)
		}
		leaderSt := masters[newLeaderIdx].srv.RaftStatus()
		for _, p := range leaderSt.Peers {
			if p.ID == oldLeaderID {
				return p.Healthy && p.MatchIndex >= targetApplied,
					fmt.Sprintf("peer healthy=%v match=%d want>=%d", p.Healthy, p.MatchIndex, targetApplied)
			}
		}
		return false, "old leader not found in peer status"
	})

	// 直连旧 Leader 发起写请求必须返回 FailedPrecondition 并携带新 Leader 地址提示。
	oldTLSOpt, err := tlsx.NewGRPCDialOption(*cliTLS, oldLeaderAddr)
	if err != nil {
		t.Fatalf("build old leader tls dial opt: %v", err)
	}
	oldConn, err := apiv1.Dial(context.Background(), oldLeaderAddr, oldTLSOpt)
	if err != nil {
		t.Fatalf("dial old leader: %v", err)
	}
	defer oldConn.Close()
	var hdr, trl metadata.MD
	_, directErr := apiv1.NewControlPlaneServiceClient(oldConn).CreateContainer(
		context.Background(),
		&apiv1.CreateContainerReq{
			IdempotencyKey: "chaos-ha-direct-old",
			Spec: domain.ContainerSpec{
				Image:     "busybox",
				Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
			},
		},
		grpc.Header(&hdr),
		grpc.Trailer(&trl),
	)
	hintAddr, _, ok := apiv1.ExtractLeaderHint(hdr, trl)
	if status.Code(directErr) != codes.FailedPrecondition || !ok || hintAddr != newLeaderAddr {
		t.Fatalf("expected FailedPrecondition with leader hint %s from rejoined follower, got err=%v hint=%q ok=%v",
			newLeaderAddr, directErr, hintAddr, ok)
	}

	// 最终清理稳定容器。
	if err := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		_, e := c.DeleteContainer(ctx, &apiv1.DeleteContainerReq{ID: cid1}, opts...)
		return e
	}); err != nil {
		t.Fatalf("cleanup DeleteContainer ha-stable: %v", err)
	}
}

// TestChaosPhase4PreVotePartition 通过每节点独立的本地 TCP 分区代理隔离 1 个 Follower 的入站流量，
// 使该 Follower 反复触发选举超时并向健康多数派发送出站 PreVote 请求；
// 验证健康多数派拒绝提升任期（Term 与 Leader 稳定）、运行容器零干扰、多数派持续可写，且分区愈合后自动追平。
func TestChaosPhase4PreVotePartition(t *testing.T) {
	masterIDs := []string{"pv-1", "pv-2", "pv-3"}
	listeners := make([]net.Listener, 3)
	proxies := make([]*partitionProxy, 3)
	proxyAddrs := make([]string, 3)
	peers := make([]raft.Peer, 3)
	for i, id := range masterIDs {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen %s: %v", id, err)
		}
		listeners[i] = lis
		proxies[i] = newPartitionProxy(t, lis.Addr().String())
		proxyAddrs[i] = proxies[i].Addr()
		peers[i] = raft.Peer{ID: id, Address: proxyAddrs[i]}
	}

	masters := make([]*masterHandle, 3)
	for i, id := range masterIDs {
		masters[i] = startRaftClusterNode(t, listeners[i], controlplane.Config{
			ListenAddr:            proxyAddrs[i],
			DataDir:               t.TempDir(),
			Strategy:              domain.StrategyBinPack,
			HeartbeatInterval:     150 * time.Millisecond,
			LeaseTTL:              1500 * time.Millisecond,
			ReconcileInterval:     150 * time.Millisecond,
			NodeID:                id,
			Peers:                 peers,
			SnapshotThreshold:     64,
			RaftElectionTimeout:   400 * time.Millisecond,
			RaftHeartbeatInterval: 60 * time.Millisecond,
		})
	}

	leaderIdx, leaderSt := waitForRaftLeader(t, 15*time.Second, masters, "")
	stableLeaderID := leaderSt.NodeID
	stableTerm := leaderSt.Term
	isolatedIdx := (leaderIdx + 1) % 3
	otherHealthyIdx := (leaderIdx + 2) % 3
	isolatedID := masterIDs[isolatedIdx]

	// 接入 1 个 ProcDriver 节点并运行受保护容器。
	drv, err := proc.NewDriver(t.TempDir(), runtime.NewPortAllocator(26700, 26899, true))
	if err != nil {
		t.Fatalf("init proc driver: %v", err)
	}
	startAgent(t, agent.Config{
		NodeID:         "pv-agent-1",
		MasterAddrs:    proxyAddrs,
		ListenAddr:     "127.0.0.1:0",
		Capacity:       domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 4096},
		PortRangeStart: 26700,
		PortRangeEnd:   26899,
	}, drv)

	pool, err := apiv1.NewLeaderPool(proxyAddrs, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewLeaderPool: %v", err)
	}
	t.Cleanup(func() { _ = pool.Close() })

	waitUntil(t, 12*time.Second, "pv-agent-1 ready", func() (bool, string) {
		var resp *apiv1.ListNodesResp
		callErr := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = c.ListNodes(ctx, &apiv1.ListNodesReq{}, opts...)
			return e
		})
		if callErr != nil {
			return false, callErr.Error()
		}
		return len(resp.Nodes) == 1 && resp.Nodes[0].Connectivity == domain.NodeReady, fmt.Sprintf("nodes=%+v", resp.Nodes)
	})

	var created *apiv1.CreateContainerResp
	if err := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var e error
		created, e = c.CreateContainer(ctx, &apiv1.CreateContainerReq{
			IdempotencyKey: "pv-workload-1",
			Name:           "pv-workload",
			Spec: domain.ContainerSpec{
				Image:         "busybox",
				Command:       []string{"/bin/sh", "-c", "echo pv-alive; sleep 60"},
				Resources:     domain.ResourceSpec{CPUMillis: 500, MemoryMB: 256, DiskMB: 512},
				RestartPolicy: domain.RestartAlways,
			},
		}, opts...)
		return e
	}); err != nil {
		t.Fatalf("CreateContainer pv-workload: %v", err)
	}
	cid := created.Container.ID

	var origPID int
	var origEpoch uint64
	waitUntil(t, 10*time.Second, "pv-workload running", func() (bool, string) {
		var resp *apiv1.ContainerResp
		callErr := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = c.GetContainer(ctx, &apiv1.GetContainerReq{ID: cid}, opts...)
			return e
		})
		if callErr != nil {
			return false, callErr.Error()
		}
		if resp.Container.ActualState == domain.ActualRunning && resp.Container.Pid > 0 {
			origPID = resp.Container.Pid
			origEpoch = resp.Container.PlacementEpoch
			return true, ""
		}
		return false, string(resp.Container.ActualState)
	})

	// 切断孤立 Follower 的入站代理（模拟非对称分区：其出站 PreVote 可真实抵达多数派）。
	proxies[isolatedIdx].Cut()

	// 持续观察 2s（>= 5x RaftElectionTimeout=400ms），验证 PreVote 有效阻止任期抖动与切主。
	time.Sleep(2 * time.Second)
	for _, idx := range []int{leaderIdx, otherHealthyIdx} {
		st := masters[idx].srv.RaftStatus()
		if st.Term != stableTerm || st.LeaderID != stableLeaderID {
			t.Fatalf("healthy node %s term/leader drifted during PreVote partition: got(term=%d,leader=%s) want(term=%d,leader=%s)",
				st.NodeID, st.Term, st.LeaderID, stableTerm, stableLeaderID)
		}
	}
	if isoSt := masters[isolatedIdx].srv.RaftStatus(); isoSt.Term != stableTerm {
		t.Fatalf("isolated follower %s bumped term despite PreVote: got=%d want=%d", isolatedID, isoSt.Term, stableTerm)
	}

	// 验证运行中容器完全不受影响且多数派仍可接受写请求。
	var probeResp *apiv1.CreateContainerResp
	if err := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var e error
		probeResp, e = c.CreateContainer(ctx, &apiv1.CreateContainerReq{
			IdempotencyKey: "pv-write-during-partition",
			Name:           "pv-probe",
			Spec: domain.ContainerSpec{
				Image:         "busybox",
				Command:       []string{"/bin/sh", "-c", "sleep 30"},
				Resources:     domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
				RestartPolicy: domain.RestartNever,
			},
		}, opts...)
		return e
	}); err != nil {
		t.Fatalf("majority write during partition failed: %v", err)
	}
	probeID := probeResp.Container.ID
	if err := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		_, e := c.DeleteContainer(ctx, &apiv1.DeleteContainerReq{ID: probeID}, opts...)
		return e
	}); err != nil {
		t.Fatalf("delete pv-probe during partition failed: %v", err)
	}

	var checkResp *apiv1.ContainerResp
	if err := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var e error
		checkResp, e = c.GetContainer(ctx, &apiv1.GetContainerReq{ID: cid}, opts...)
		return e
	}); err != nil {
		t.Fatalf("GetContainer pv-workload: %v", err)
	}
	if checkResp.Container.ActualState != domain.ActualRunning ||
		checkResp.Container.PlacementEpoch != origEpoch ||
		checkResp.Container.RestartCount != 0 ||
		checkResp.Container.Pid != origPID {
		t.Fatalf("pv-workload disturbed during PreVote partition: %+v", checkResp.Container)
	}
	if err := syscall.Kill(origPID, 0); err != nil {
		t.Fatalf("pv-workload OS pid %d died during PreVote partition: %v", origPID, err)
	}

	// 恢复分区并验证孤立 Follower 以原稳定任期无损追平。
	targetApplied := masters[leaderIdx].srv.RaftStatus().AppliedIndex
	proxies[isolatedIdx].Heal()
	waitUntil(t, 12*time.Second, "isolated follower healed and caught up", func() (bool, string) {
		isoSt := masters[isolatedIdx].srv.RaftStatus()
		if isoSt.Term != stableTerm || isoSt.Role != raft.RoleFollower || isoSt.AppliedIndex < targetApplied {
			return false, fmt.Sprintf("iso(role=%s,term=%d,applied=%d) want(Follower,term=%d,applied>=%d)",
				isoSt.Role, isoSt.Term, isoSt.AppliedIndex, stableTerm, targetApplied)
		}
		for _, p := range masters[leaderIdx].srv.RaftStatus().Peers {
			if p.ID == isolatedID {
				return p.Healthy && p.MatchIndex >= targetApplied,
					fmt.Sprintf("peer healthy=%v match=%d want>=%d", p.Healthy, p.MatchIndex, targetApplied)
			}
		}
		return false, "isolated peer missing"
	})

	_ = pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		_, e := c.DeleteContainer(ctx, &apiv1.DeleteContainerReq{ID: cid}, opts...)
		return e
	})
}
