package controlplane_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/agent"
	"github.com/zixiliuyue/container-provisioner/internal/controlplane"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"github.com/zixiliuyue/container-provisioner/internal/runtime"
	"github.com/zixiliuyue/container-provisioner/internal/runtime/proc"
	"github.com/zixiliuyue/container-provisioner/internal/store"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

const testBufSize = 1024 * 1024

type testEnv struct {
	srv         *controlplane.Server
	cpClient    apiv1.ControlPlaneServiceClient
	agentClient apiv1.AgentControlServiceClient
	cleanup     func()
}

func newTestEnv(t *testing.T, cfg controlplane.Config) *testEnv {
	t.Helper()
	if cfg.DataDir == "" {
		cfg.DataDir = t.TempDir()
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 50 * time.Millisecond
	}
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = 5 * time.Second
	}
	if cfg.ReconcileInterval <= 0 {
		cfg.ReconcileInterval = 50 * time.Millisecond
	}

	srv, err := controlplane.New(cfg)
	if err != nil {
		t.Fatalf("controlplane.New failed: %v", err)
	}

	lis := bufconn.Listen(testBufSize)
	gs := apiv1.NewServer()
	srv.RegisterOnGRPC(gs)

	ctx, cancel := context.WithCancel(context.Background())
	srv.StartReconciler(ctx)

	serveErr := make(chan error, 1)
	go func() {
		serveErr <- gs.Serve(lis)
	}()

	conn, err := apiv1.Dial(ctx, "passthrough:///bufconn",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return lis.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		cancel()
		gs.Stop()
		srv.Stop()
		t.Fatalf("apiv1.Dial bufconn failed: %v", err)
	}

	cleanup := func() {
		_ = conn.Close()
		cancel()
		gs.Stop()
		_ = lis.Close()
		srv.Stop()
		select {
		case <-serveErr:
		case <-time.After(2 * time.Second):
			t.Errorf("grpc server did not stop in time")
		}
	}
	t.Cleanup(cleanup)

	return &testEnv{
		srv:         srv,
		cpClient:    apiv1.NewControlPlaneServiceClient(conn),
		agentClient: apiv1.NewAgentControlServiceClient(conn),
		cleanup:     cleanup,
	}
}

func registerNode(t *testing.T, env *testEnv, nodeID, addr string, cpu, mem, disk int64, labels map[string]string) *apiv1.RegisterNodeResp {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	resp, err := env.agentClient.RegisterNode(ctx, &apiv1.RegisterNodeReq{
		NodeID:         nodeID,
		Address:        addr,
		Capacity:       domain.ResourceSpec{CPUMillis: cpu, MemoryMB: mem, DiskMB: disk},
		PortRangeStart: 20000,
		PortRangeEnd:   20100,
		Labels:         labels,
	})
	if err != nil {
		t.Fatalf("RegisterNode(%s) failed: %v", nodeID, err)
	}
	return resp
}

func heartbeat(t *testing.T, env *testEnv, nodeID string, reports ...apiv1.ContainerStatusReport) *apiv1.HeartbeatResp {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	resp, err := env.agentClient.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID:     nodeID,
		Containers: reports,
	})
	if err != nil {
		t.Fatalf("Heartbeat(%s) failed: %v", nodeID, err)
	}
	return resp
}

func findNode(t *testing.T, env *testEnv, nodeID string) domain.NodeRecord {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	resp, err := env.cpClient.ListNodes(ctx, &apiv1.ListNodesReq{})
	if err != nil {
		t.Fatalf("ListNodes failed: %v", err)
	}
	for _, n := range resp.Nodes {
		if n.ID == nodeID {
			return n
		}
	}
	t.Fatalf("node %s not found", nodeID)
	return domain.NodeRecord{}
}

func waitFor(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for: %s", timeout, desc)
}

func hasFenceStop(stops []apiv1.FenceStop, containerID string, epoch uint64) bool {
	for _, fs := range stops {
		if fs.ContainerID == containerID && fs.Epoch == epoch {
			return true
		}
	}
	return false
}

func TestControlPlaneIdempotencyAndDeleteTombstone(t *testing.T) {
	env := newTestEnv(t, controlplane.Config{Strategy: domain.StrategyBinPack})
	registerNode(t, env, "node-a", "127.0.0.1:19991", 1000, 1024, 1000, nil)

	ctx := context.Background()
	spec := domain.ContainerSpec{
		Image:     "busybox:latest",
		Resources: domain.ResourceSpec{CPUMillis: 400, MemoryMB: 256, DiskMB: 100},
		Ports:     []domain.PortMapping{{ContainerPort: 80, HostPort: 20001}},
		Env:       map[string]string{"B": "2", "A": "1"},
	}

	// 首次创建：空 RestartPolicy 应补全为 OnFailure 且 MaxRestarts=3。
	create1, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		IdempotencyKey: "k-1",
		Name:           "web",
		Spec:           spec,
	})
	if err != nil {
		t.Fatalf("CreateContainer first call failed: %v", err)
	}
	if create1.Replayed {
		t.Fatalf("expected Replayed=false on first create")
	}
	if create1.Container.NodeID != "node-a" || create1.Container.PlacementEpoch != 1 {
		t.Fatalf("expected scheduled on node-a epoch=1, got node=%s epoch=%d",
			create1.Container.NodeID, create1.Container.PlacementEpoch)
	}
	if create1.Container.Spec.RestartPolicy != domain.RestartOnFailure || create1.Container.Spec.MaxRestarts != 3 {
		t.Fatalf("expected default RestartOnFailure/3, got %s/%d",
			create1.Container.Spec.RestartPolicy, create1.Container.Spec.MaxRestarts)
	}

	// 相同幂等键与等价规格（显式 tcp 与不同 map 构造顺序）应重放原记录。
	specEquiv := domain.ContainerSpec{
		Image:         "busybox:latest",
		Resources:     domain.ResourceSpec{CPUMillis: 400, MemoryMB: 256, DiskMB: 100},
		Ports:         []domain.PortMapping{{ContainerPort: 80, HostPort: 20001, Protocol: "TCP"}},
		Env:           map[string]string{"A": "1", "B": "2"},
		RestartPolicy: domain.RestartOnFailure,
		MaxRestarts:   3,
	}
	create2, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		IdempotencyKey: "k-1",
		Name:           "web",
		Spec:           specEquiv,
	})
	if err != nil {
		t.Fatalf("CreateContainer replay failed: %v", err)
	}
	if !create2.Replayed || create2.Container.ID != create1.Container.ID {
		t.Fatalf("expected replay of %s, got replayed=%v id=%s",
			create1.Container.ID, create2.Replayed, create2.Container.ID)
	}

	// 相同幂等键但规格不同必须返回 AlreadyExists。
	specDiff := specEquiv
	specDiff.Resources.CPUMillis = 500
	_, err = env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		IdempotencyKey: "k-1",
		Spec:           specDiff,
	})
	if status.Code(err) != codes.AlreadyExists {
		t.Fatalf("expected AlreadyExists on spec conflict, got %v", err)
	}

	// 显式指定 OnFailure + MaxRestarts=0 应保留 0，不得被强行改为 3。
	noRetryResp, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Spec: domain.ContainerSpec{
			Image:         "busybox:latest",
			Resources:     domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 10},
			RestartPolicy: domain.RestartOnFailure,
			MaxRestarts:   0,
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer explicit MaxRestarts=0 failed: %v", err)
	}
	if noRetryResp.Container.Spec.MaxRestarts != 0 {
		t.Fatalf("expected MaxRestarts=0 preserved, got %d", noRetryResp.Container.Spec.MaxRestarts)
	}

	// FailFast 在容量不足时必须返回 ResourceExhausted 且不遗留 Pending 记录。
	_, err = env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		FailFast: true,
		Spec: domain.ContainerSpec{
			Image:     "busybox:latest",
			Resources: domain.ResourceSpec{CPUMillis: 900, MemoryMB: 128, DiskMB: 10},
		},
	})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("expected ResourceExhausted on FailFast, got %v", err)
	}
	listAfterFF, err := env.cpClient.ListContainers(ctx, &apiv1.ListContainersReq{ActualState: domain.ActualPending})
	if err != nil {
		t.Fatalf("ListContainers failed: %v", err)
	}
	if len(listAfterFF.Containers) != 0 {
		t.Fatalf("expected no leftover Pending container after FailFast, got %d", len(listAfterFF.Containers))
	}

	// 删除容器：节点仍上报该容器时返回 FenceStop(deleted) 且记录尚未被清理。
	delResp, err := env.cpClient.DeleteContainer(ctx, &apiv1.DeleteContainerReq{ID: create1.Container.ID})
	if err != nil {
		t.Fatalf("DeleteContainer failed: %v", err)
	}
	if delResp.Container.DesiredState != domain.DesiredDeleted {
		t.Fatalf("expected DesiredDeleted, got %s", delResp.Container.DesiredState)
	}
	hbStillThere := heartbeat(t, env, "node-a", apiv1.ContainerStatusReport{
		ContainerID: create1.Container.ID,
		Epoch:       create1.Container.PlacementEpoch,
		ActualState: domain.ActualRunning,
	})
	if !hasFenceStop(hbStillThere.FenceStops, create1.Container.ID, create1.Container.PlacementEpoch) {
		t.Fatalf("expected FenceStop for deleted container while still reported, got %+v", hbStillThere.FenceStops)
	}
	if _, err := env.cpClient.GetContainer(ctx, &apiv1.GetContainerReq{ID: create1.Container.ID}); err != nil {
		t.Fatalf("expected deleted container still present before agent drops it, got %v", err)
	}

	// 下一轮心跳不再上报后，控制面必须彻底删除记录并保留幂等墓碑。
	heartbeat(t, env, "node-a")
	_, err = env.cpClient.GetContainer(ctx, &apiv1.GetContainerReq{ID: create1.Container.ID})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound after finalized delete, got %v", err)
	}

	// 重用已删除容器的幂等键必须返回 FailedPrecondition。
	_, err = env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		IdempotencyKey: "k-1",
		Spec:           specEquiv,
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition on deleted idempotency key, got %v", err)
	}
}

func TestControlPlaneStopAndStartMigration(t *testing.T) {
	env := newTestEnv(t, controlplane.Config{Strategy: domain.StrategyBinPack})
	registerNode(t, env, "node-a", "127.0.0.1:19991", 1000, 1024, 1000, nil)
	registerNode(t, env, "node-b", "127.0.0.1:19992", 1000, 1024, 1000, nil)

	ctx := context.Background()
	c1Resp, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "svc-1",
		Spec: domain.ContainerSpec{
			Image:     "app:v1",
			Resources: domain.ResourceSpec{CPUMillis: 600, MemoryMB: 256, DiskMB: 200},
			Ports: []domain.PortMapping{
				{ContainerPort: 80, HostPort: 20001},
				{ContainerPort: 81, HostPort: 0},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer c1 failed: %v", err)
	}
	c1 := c1Resp.Container
	if c1.NodeID != "node-a" || c1.PlacementEpoch != 1 {
		t.Fatalf("expected c1 on node-a epoch=1, got node=%s epoch=%d", c1.NodeID, c1.PlacementEpoch)
	}

	// Agent A 上报运行态及动态端口 20002。
	heartbeat(t, env, "node-a", apiv1.ContainerStatusReport{
		ContainerID:   c1.ID,
		Epoch:         c1.PlacementEpoch,
		ActualState:   domain.ActualRunning,
		Pid:           1234,
		AssignedPorts: []domain.PortMapping{{ContainerPort: 81, HostPort: 20002, Protocol: "tcp"}},
	})
	nodeA := findNode(t, env, "node-a")
	if nodeA.Allocated.CPUMillis != 600 || nodeA.Allocated.MemoryMB != 256 || nodeA.Allocated.DiskMB != 200 {
		t.Fatalf("unexpected node-a allocated while running: %+v", nodeA.Allocated)
	}
	if nodeA.AllocatedPorts[20001] != c1.ID || nodeA.AllocatedPorts[20002] != c1.ID {
		t.Fatalf("expected ports 20001 & 20002 allocated to c1, got %+v", nodeA.AllocatedPorts)
	}

	// 停止 c1：控制面转为 DesiredStopped/ActualStopping，心跳不再下发该容器。
	stopResp, err := env.cpClient.StopContainer(ctx, &apiv1.StopContainerReq{ID: c1.ID})
	if err != nil {
		t.Fatalf("StopContainer failed: %v", err)
	}
	if stopResp.Container.DesiredState != domain.DesiredStopped || stopResp.Container.ActualState != domain.ActualStopping {
		t.Fatalf("unexpected state after stop: desired=%s actual=%s",
			stopResp.Container.DesiredState, stopResp.Container.ActualState)
	}

	hbStop := heartbeat(t, env, "node-a", apiv1.ContainerStatusReport{
		ContainerID: c1.ID,
		Epoch:       c1.PlacementEpoch,
		ActualState: domain.ActualStopped,
		ExitCode:    0,
	})
	if len(hbStop.DesiredAssignments) != 0 {
		t.Fatalf("expected stopped container absent from DesiredAssignments, got %+v", hbStop.DesiredAssignments)
	}

	nodeA = findNode(t, env, "node-a")
	if nodeA.Allocated.CPUMillis != 0 || nodeA.Allocated.MemoryMB != 0 || nodeA.Allocated.DiskMB != 200 {
		t.Fatalf("expected CPU/Mem released and DiskMB=200 retained on node-a, got %+v", nodeA.Allocated)
	}
	if len(nodeA.AllocatedPorts) != 0 {
		t.Fatalf("expected all ports released after stop, got %+v", nodeA.AllocatedPorts)
	}

	// 创建大容器 c2 占满 node-a 剩余 CPU（BinPack 优先选择已有磁盘占用的 node-a）。
	c2Resp, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "svc-2",
		Spec: domain.ContainerSpec{
			Image:     "app:v2",
			Resources: domain.ResourceSpec{CPUMillis: 600, MemoryMB: 256, DiskMB: 200},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer c2 failed: %v", err)
	}
	if c2Resp.Container.NodeID != "node-a" {
		t.Fatalf("expected c2 placed on node-a under BinPack, got %s", c2Resp.Container.NodeID)
	}

	// 唤醒 c1：node-a CPU 不足，必须迁移至 node-b 且 Epoch 递增为 2，同时释放 node-a 上 c1 保留的磁盘。
	startResp, err := env.cpClient.StartContainer(ctx, &apiv1.StartContainerReq{ID: c1.ID})
	if err != nil {
		t.Fatalf("StartContainer failed: %v", err)
	}
	if startResp.Container.NodeID != "node-b" || startResp.Container.PlacementEpoch != 2 {
		t.Fatalf("expected c1 migrated to node-b epoch=2, got node=%s epoch=%d",
			startResp.Container.NodeID, startResp.Container.PlacementEpoch)
	}
	if startResp.Container.DesiredState != domain.DesiredRunning || startResp.Container.ActualState != domain.ActualScheduled {
		t.Fatalf("unexpected c1 state after start: desired=%s actual=%s",
			startResp.Container.DesiredState, startResp.Container.ActualState)
	}

	nodeA = findNode(t, env, "node-a")
	nodeB := findNode(t, env, "node-b")
	if nodeA.Allocated.DiskMB != 200 {
		t.Fatalf("expected c1 retained disk released from node-a (only c2=200 left), got %+v", nodeA.Allocated)
	}
	if nodeB.Allocated.CPUMillis != 600 || nodeB.Allocated.MemoryMB != 256 || nodeB.Allocated.DiskMB != 200 {
		t.Fatalf("expected c1 resources reserved on node-b, got %+v", nodeB.Allocated)
	}
}

// startKeepAlive 启动后台协程按指定周期为目标节点续约心跳，返回幂等停止函数并在返回前等待协程退出。
// 注册在 t.Cleanup 中的停止函数会先于 newTestEnv 关闭连接执行，避免测试在并行 fsync 抖动下非预期过期或关闭竞态。
func startKeepAlive(t *testing.T, env *testEnv, nodeID string, interval time.Duration) func() {
	t.Helper()
	stopCh := make(chan struct{})
	doneCh := make(chan struct{})
	go func() {
		defer close(doneCh)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-stopCh:
				return
			case <-ticker.C:
				_, _ = env.agentClient.Heartbeat(context.Background(), &apiv1.HeartbeatReq{NodeID: nodeID})
			}
		}
	}()
	var once sync.Once
	stopFn := func() {
		once.Do(func() {
			close(stopCh)
			<-doneCh
		})
	}
	t.Cleanup(stopFn)
	return stopFn
}

func TestReconcilerLeaseExpiryRescheduleAndFencing(t *testing.T) {
	env := newTestEnv(t, controlplane.Config{
		Strategy:          domain.StrategyBinPack,
		HeartbeatInterval: 50 * time.Millisecond,
		LeaseTTL:          1500 * time.Millisecond,
		ReconcileInterval: 50 * time.Millisecond,
	})
	registerNode(t, env, "node-a", "127.0.0.1:19991", 1000, 1024, 1000, nil)
	registerNode(t, env, "node-b", "127.0.0.1:19992", 1000, 1024, 1000, nil)

	// 初始同时为 node-a 与 node-b 续约，避免高并发 fsync 阻塞下 node-a 在上报 ActualRunning 前提前过期，
	// 随后在 node-a 上报后被意外复活并引发二次重调度（Epoch > 2）。
	stopKeepAliveA := startKeepAlive(t, env, "node-a", 50*time.Millisecond)
	_ = startKeepAlive(t, env, "node-b", 50*time.Millisecond)

	ctx := context.Background()
	cResp, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "ha-svc",
		Spec: domain.ContainerSpec{
			Image:     "app:ha",
			Resources: domain.ResourceSpec{CPUMillis: 400, MemoryMB: 256, DiskMB: 100},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer failed: %v", err)
	}
	c := cResp.Container
	if c.NodeID != "node-a" || c.PlacementEpoch != 1 {
		t.Fatalf("expected initial placement on node-a epoch=1, got node=%s epoch=%d", c.NodeID, c.PlacementEpoch)
	}
	heartbeat(t, env, "node-a", apiv1.ContainerStatusReport{
		ContainerID: c.ID,
		Epoch:       1,
		ActualState: domain.ActualRunning,
		Pid:         111,
	})

	// 仅在 node-a 完成 Epoch=1 运行态上报后才精确切断其续约，使租约过期计时从此刻稳定起算。
	stopKeepAliveA()

	// 等待 Reconciler 判定 node-a 失联并将容器重调度至 node-b（Epoch=2）。
	waitFor(t, 6*time.Second, "node-a unreachable and container rescheduled to node-b", func() bool {
		na := findNode(t, env, "node-a")
		got, err := env.cpClient.GetContainer(ctx, &apiv1.GetContainerReq{ID: c.ID})
		if err != nil {
			return false
		}
		return na.Connectivity == domain.NodeUnreachable &&
			got.Container.NodeID == "node-b" &&
			got.Container.PlacementEpoch == 2
	})

	// node-b 上报 Epoch=2 运行态。
	heartbeat(t, env, "node-b", apiv1.ContainerStatusReport{
		ContainerID: c.ID,
		Epoch:       2,
		ActualState: domain.ActualRunning,
		Pid:         222,
	})

	// node-a 恢复重连并携带旧 (c.ID, Epoch=1, ActualFailed) 僵尸心跳。
	staleHB := heartbeat(t, env, "node-a", apiv1.ContainerStatusReport{
		ContainerID: c.ID,
		Epoch:       1,
		ActualState: domain.ActualFailed,
		Pid:         999,
		Message:     "zombie report",
	})
	if !hasFenceStop(staleHB.FenceStops, c.ID, 1) {
		t.Fatalf("expected FenceStops to contain stale container %s epoch=1, got %+v", c.ID, staleHB.FenceStops)
	}

	got, err := env.cpClient.GetContainer(ctx, &apiv1.GetContainerReq{ID: c.ID})
	if err != nil {
		t.Fatalf("GetContainer failed: %v", err)
	}
	if got.Container.NodeID != "node-b" || got.Container.PlacementEpoch != 2 ||
		got.Container.ActualState != domain.ActualRunning || got.Container.Pid != 222 {
		t.Fatalf("stale heartbeat corrupted new epoch state: %+v", got.Container)
	}
	if na := findNode(t, env, "node-a"); na.Connectivity != domain.NodeReady {
		t.Fatalf("expected node-a connectivity recovered to Ready, got %s", na.Connectivity)
	}
}

func TestControlPlaneDrainAndUncordon(t *testing.T) {
	env := newTestEnv(t, controlplane.Config{
		Strategy:          domain.StrategyBinPack,
		HeartbeatInterval: 50 * time.Millisecond,
		LeaseTTL:          1500 * time.Millisecond,
		ReconcileInterval: 50 * time.Millisecond,
	})
	registerNode(t, env, "node-a", "127.0.0.1:19991", 1000, 1024, 1000, nil)
	registerNode(t, env, "node-b", "127.0.0.1:19992", 1000, 1024, 1000, nil)

	// 前置阶段同时保持 node-a 与 node-b 续约，避免慢盘 fsync 导致 node-a 在 DrainNode 完成前提前失联。
	stopKeepAliveA := startKeepAlive(t, env, "node-a", 50*time.Millisecond)
	_ = startKeepAlive(t, env, "node-b", 50*time.Millisecond)

	ctx := context.Background()
	c1Resp, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "svc-drain",
		Spec: domain.ContainerSpec{
			Image:     "app:v1",
			Resources: domain.ResourceSpec{CPUMillis: 600, MemoryMB: 256, DiskMB: 100},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer c1 failed: %v", err)
	}
	c1 := c1Resp.Container
	if c1.NodeID != "node-a" || c1.PlacementEpoch != 1 {
		t.Fatalf("expected c1 on node-a epoch=1, got node=%s epoch=%d", c1.NodeID, c1.PlacementEpoch)
	}
	heartbeat(t, env, "node-a", apiv1.ContainerStatusReport{
		ContainerID: c1.ID,
		Epoch:       1,
		ActualState: domain.ActualRunning,
	})

	// DrainNode(A, Evict=true) 应立即置 Draining=true 并迁移 c1 到 node-b。
	drainResp, err := env.cpClient.DrainNode(ctx, &apiv1.DrainNodeReq{NodeID: "node-a", Evict: true})
	if err != nil {
		t.Fatalf("DrainNode failed: %v", err)
	}
	if !drainResp.Node.Draining {
		t.Fatalf("expected node-a Draining=true")
	}

	gotC1, err := env.cpClient.GetContainer(ctx, &apiv1.GetContainerReq{ID: c1.ID})
	if err != nil {
		t.Fatalf("GetContainer c1 failed: %v", err)
	}
	if gotC1.Container.NodeID != "node-b" || gotC1.Container.PlacementEpoch != 2 {
		t.Fatalf("expected c1 evicted to node-b epoch=2, got node=%s epoch=%d",
			gotC1.Container.NodeID, gotC1.Container.PlacementEpoch)
	}

	// DrainNode 完成后切断 node-a 续约，验证失联 -> 心跳恢复 -> 重新注册期间 Draining 标记始终保持 true。
	stopKeepAliveA()
	waitFor(t, 6*time.Second, "node-a lease expiry while drained", func() bool {
		return findNode(t, env, "node-a").Connectivity == domain.NodeUnreachable
	})
	heartbeat(t, env, "node-a")
	na := findNode(t, env, "node-a")
	if na.Connectivity != domain.NodeReady || !na.Draining {
		t.Fatalf("expected node-a Ready and still Draining=true after heartbeat, got %+v", na)
	}
	regResp := registerNode(t, env, "node-a", "127.0.0.1:19991", 1000, 1024, 1000, nil)
	if !regResp.Node.Draining {
		t.Fatalf("expected node-a Draining=true preserved across RegisterNode")
	}

	// 恢复 node-a 周期续约，确保测试后续阶段中 node-a 处于 Ready（仅受 Draining 限制）。
	_ = startKeepAlive(t, env, "node-a", 40*time.Millisecond)

	// node-b 已占用 600 CPU，创建另一个 600 CPU 容器 c2：因 node-a 排空中，c2 必须停在 Pending。
	c2Resp, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "svc-wait",
		Spec: domain.ContainerSpec{
			Image:     "app:v2",
			Resources: domain.ResourceSpec{CPUMillis: 600, MemoryMB: 256, DiskMB: 100},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer c2 failed: %v", err)
	}
	if c2Resp.Container.ActualState != domain.ActualPending {
		t.Fatalf("expected c2 Pending while node-a draining, got state=%s node=%s",
			c2Resp.Container.ActualState, c2Resp.Container.NodeID)
	}

	// UncordonNode(A) 后应解除排空并自动接单 c2。
	uncordonResp, err := env.cpClient.UncordonNode(ctx, &apiv1.UncordonNodeReq{NodeID: "node-a"})
	if err != nil {
		t.Fatalf("UncordonNode failed: %v", err)
	}
	if uncordonResp.Node.Draining {
		t.Fatalf("expected node-a Draining=false after uncordon")
	}
	waitFor(t, 6*time.Second, "c2 scheduled onto uncordoned node-a", func() bool {
		got, err := env.cpClient.GetContainer(ctx, &apiv1.GetContainerReq{ID: c2Resp.Container.ID})
		return err == nil && got.Container.NodeID == "node-a" && got.Container.ActualState == domain.ActualScheduled
	})
}

type stubAgentService struct {
	logs []apiv1.LogEntry
}

func (s *stubAgentService) DispatchContainer(context.Context, *apiv1.DispatchReq) (*apiv1.AckResp, error) {
	return &apiv1.AckResp{Accepted: true}, nil
}

func (s *stubAgentService) StopContainer(context.Context, *apiv1.StopReq) (*apiv1.AckResp, error) {
	return &apiv1.AckResp{Accepted: true}, nil
}

func (s *stubAgentService) StreamLogs(_ *apiv1.StreamLogsReq, stream apiv1.NodeAgentService_StreamLogsServer) error {
	for i := range s.logs {
		entry := s.logs[i]
		if err := stream.Send(&entry); err != nil {
			return err
		}
	}
	return nil
}

func (s *stubAgentService) Exec(apiv1.NodeAgentService_ExecServer) error {
	return status.Error(codes.Unimplemented, "stub exec not configured")
}

func (s *stubAgentService) GetStats(context.Context, *apiv1.GetStatsReq) (*apiv1.GetStatsResp, error) {
	return &apiv1.GetStatsResp{}, nil
}

func TestControlPlaneDeregisterAndStreamLogs(t *testing.T) {
	// 启动真实 TCP NodeAgentService 用于验证日志代理转发。
	agentLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen stub agent failed: %v", err)
	}
	agentGS := apiv1.NewServer()
	apiv1.RegisterNodeAgentServiceServer(agentGS, &stubAgentService{
		logs: []apiv1.LogEntry{
			{Timestamp: time.Now().UTC(), Stream: "stdout", Line: "hello-1"},
			{Timestamp: time.Now().UTC(), Stream: "stderr", Line: "warn-2"},
		},
	})
	go func() { _ = agentGS.Serve(agentLis) }()
	defer agentGS.Stop()

	env := newTestEnv(t, controlplane.Config{Strategy: domain.StrategyBinPack})
	registerNode(t, env, "node-a", agentLis.Addr().String(), 1000, 1024, 1000, nil)
	registerNode(t, env, "node-b", "127.0.0.1:19992", 1000, 1024, 1000, nil)

	ctx := context.Background()
	// 不存在的容器查询日志应返回 NotFound。
	badStream, err := env.cpClient.StreamContainerLogs(ctx, &apiv1.StreamLogsReq{ContainerID: "missing"})
	if err == nil {
		_, err = badStream.Recv()
	}
	if status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound for missing container logs, got %v", err)
	}

	// Pending 容器日志应返回 FailedPrecondition。
	pendingResp, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Spec: domain.ContainerSpec{
			Image:     "app:big",
			Resources: domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 128, DiskMB: 10},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer pending failed: %v", err)
	}
	pendStream, err := env.cpClient.StreamContainerLogs(ctx, &apiv1.StreamLogsReq{ContainerID: pendingResp.Container.ID})
	if err == nil {
		_, err = pendStream.Recv()
	}
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for pending container logs, got %v", err)
	}

	c1Resp, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "log-svc",
		Spec: domain.ContainerSpec{
			Image:     "app:log",
			Resources: domain.ResourceSpec{CPUMillis: 300, MemoryMB: 128, DiskMB: 10},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer c1 failed: %v", err)
	}
	c1 := c1Resp.Container

	logStream, err := env.cpClient.StreamContainerLogs(ctx, &apiv1.StreamLogsReq{ContainerID: c1.ID, Tail: 10})
	if err != nil {
		t.Fatalf("StreamContainerLogs failed: %v", err)
	}
	var gotLines []string
	for {
		entry, recvErr := logStream.Recv()
		if recvErr == io.EOF {
			break
		}
		if recvErr != nil {
			t.Fatalf("StreamContainerLogs Recv failed: %v", recvErr)
		}
		gotLines = append(gotLines, entry.Stream+":"+entry.Line)
	}
	if len(gotLines) != 2 || gotLines[0] != "stdout:hello-1" || gotLines[1] != "stderr:warn-2" {
		t.Fatalf("unexpected streamed logs: %+v", gotLines)
	}

	// 创建一个已标记删除的容器 cDel 挂在 node-a 上，验证 DeregisterNode 会同时迁走 c1 并终结 cDel。
	cDelResp, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "del-svc",
		Spec: domain.ContainerSpec{
			Image:     "app:del",
			Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 64, DiskMB: 10},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer cDel failed: %v", err)
	}
	if _, err := env.cpClient.DeleteContainer(ctx, &apiv1.DeleteContainerReq{ID: cDelResp.Container.ID}); err != nil {
		t.Fatalf("DeleteContainer cDel failed: %v", err)
	}

	deregResp, err := env.agentClient.DeregisterNode(ctx, &apiv1.DeregisterNodeReq{NodeID: "node-a"})
	if err != nil || !deregResp.Accepted {
		t.Fatalf("DeregisterNode failed: resp=%+v err=%v", deregResp, err)
	}
	if na := findNode(t, env, "node-a"); na.Connectivity != domain.NodeOffline {
		t.Fatalf("expected node-a Offline, got %s", na.Connectivity)
	}
	gotC1, err := env.cpClient.GetContainer(ctx, &apiv1.GetContainerReq{ID: c1.ID})
	if err != nil {
		t.Fatalf("GetContainer c1 after deregister failed: %v", err)
	}
	if gotC1.Container.NodeID != "node-b" || gotC1.Container.PlacementEpoch != 2 {
		t.Fatalf("expected c1 migrated to node-b epoch=2 after deregister, got node=%s epoch=%d",
			gotC1.Container.NodeID, gotC1.Container.PlacementEpoch)
	}
	_, err = env.cpClient.GetContainer(ctx, &apiv1.GetContainerReq{ID: cDelResp.Container.ID})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("expected cDel finalized on offline node, got %v", err)
	}
}

func TestControlPlaneHeartbeatPortConflict(t *testing.T) {
	env := newTestEnv(t, controlplane.Config{Strategy: domain.StrategyBinPack})
	registerNode(t, env, "node-a", "127.0.0.1:19991", 1000, 1024, 1000, nil)

	ctx := context.Background()
	c1Resp, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Spec: domain.ContainerSpec{
			Image:     "app:1",
			Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 10},
			Ports:     []domain.PortMapping{{ContainerPort: 80, HostPort: 20005}},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer c1 failed: %v", err)
	}
	c2Resp, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Spec: domain.ContainerSpec{
			Image:     "app:2",
			Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 10},
			Ports:     []domain.PortMapping{{ContainerPort: 80, HostPort: 0}},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer c2 failed: %v", err)
	}

	hb := heartbeat(t, env, "node-a",
		apiv1.ContainerStatusReport{
			ContainerID: c1Resp.Container.ID,
			Epoch:       c1Resp.Container.PlacementEpoch,
			ActualState: domain.ActualRunning,
		},
		apiv1.ContainerStatusReport{
			ContainerID: c2Resp.Container.ID,
			Epoch:       c2Resp.Container.PlacementEpoch,
			ActualState: domain.ActualRunning,
			Pid:         7777,
		},
	)
	if len(hb.FenceStops) != 0 {
		t.Fatalf("expected no FenceStop before conflict, got %+v", hb.FenceStops)
	}

	hb = heartbeat(t, env, "node-a",
		apiv1.ContainerStatusReport{
			ContainerID: c1Resp.Container.ID,
			Epoch:       c1Resp.Container.PlacementEpoch,
			ActualState: domain.ActualRunning,
		},
		apiv1.ContainerStatusReport{
			ContainerID:   c2Resp.Container.ID,
			Epoch:         c2Resp.Container.PlacementEpoch,
			ActualState:   domain.ActualRunning,
			Pid:           7777,
			AssignedPorts: []domain.PortMapping{{ContainerPort: 80, HostPort: 20005, Protocol: "tcp"}},
		},
	)
	if !hasFenceStop(hb.FenceStops, c2Resp.Container.ID, c2Resp.Container.PlacementEpoch) {
		t.Fatalf("expected FenceStop for conflicting container c2, got %+v", hb.FenceStops)
	}
	gotC2, err := env.cpClient.GetContainer(ctx, &apiv1.GetContainerReq{ID: c2Resp.Container.ID})
	if err != nil {
		t.Fatalf("GetContainer c2 failed: %v", err)
	}
	if gotC2.Container.ActualState != domain.ActualFailed || gotC2.Container.StatusMessage == "" {
		t.Fatalf("expected c2 ActualFailed with conflict message, got %+v", gotC2.Container)
	}
	if gotC2.Container.Pid != 0 {
		t.Fatalf("expected conflicting container c2 Pid reset to 0, got %d", gotC2.Container.Pid)
	}
	nodeA := findNode(t, env, "node-a")
	if nodeA.AllocatedPorts[20005] != c1Resp.Container.ID {
		t.Fatalf("expected port 20005 still owned by c1, got %+v", nodeA.AllocatedPorts)
	}
}

func TestControlPlaneServeListenerLifecycle(t *testing.T) {
	srv, err := controlplane.New(controlplane.Config{
		DataDir:           t.TempDir(),
		HeartbeatInterval: 50 * time.Millisecond,
		LeaseTTL:          2 * time.Second,
		ReconcileInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("controlplane.New failed: %v", err)
	}
	defer srv.Stop()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.ServeListener(ctx, lis)
	}()

	conn, err := apiv1.Dial(ctx, lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		cancel()
		t.Fatalf("dial controlplane failed: %v", err)
	}
	defer conn.Close()

	cpClient := apiv1.NewControlPlaneServiceClient(conn)
	if _, err := cpClient.ListNodes(ctx, &apiv1.ListNodesReq{}); err != nil {
		cancel()
		t.Fatalf("ListNodes over TCP ServeListener failed: %v", err)
	}

	cancel()
	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatalf("ServeListener returned unexpected error on cancel: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("ServeListener did not stop after ctx cancel")
	}
	// 幂等 Stop 验证：重复调用不应 panic 或阻塞。
	srv.Stop()
	srv.Stop()
}

func TestControlPlaneFailFastIdempotencyRetryAfterCapacityRestored(t *testing.T) {
	env := newTestEnv(t, controlplane.Config{Strategy: domain.StrategyBinPack})
	registerNode(t, env, "node-a", "127.0.0.1:19991", 500, 512, 500, nil)

	ctx := context.Background()
	spec := domain.ContainerSpec{
		Image:     "app:big",
		Resources: domain.ResourceSpec{CPUMillis: 800, MemoryMB: 256, DiskMB: 100},
	}

	// 容量不足时 FailFast 返回 ResourceExhausted，且不得墓碑化幂等键。
	_, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		IdempotencyKey: "k-ff-retry",
		Name:           "big-svc",
		Spec:           spec,
		FailFast:       true,
	})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("expected ResourceExhausted on FailFast create, got %v", err)
	}
	listResp, err := env.cpClient.ListContainers(ctx, &apiv1.ListContainersReq{})
	if err != nil {
		t.Fatalf("ListContainers failed: %v", err)
	}
	if len(listResp.Containers) != 0 {
		t.Fatalf("expected no lingering containers after FailFast rollback, got %+v", listResp.Containers)
	}

	// 容量恢复后，携带相同 IdempotencyKey 重试必须创建成功而非返回 FailedPrecondition。
	registerNode(t, env, "node-b", "127.0.0.1:19992", 1000, 1024, 1000, nil)
	retryResp, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		IdempotencyKey: "k-ff-retry",
		Name:           "big-svc",
		Spec:           spec,
		FailFast:       true,
	})
	if err != nil {
		t.Fatalf("expected retry with same IdempotencyKey to succeed after capacity restored, got %v", err)
	}
	if retryResp.Replayed {
		t.Fatalf("expected Replayed=false after rollback created fresh container")
	}
	if retryResp.Container.NodeID != "node-b" || retryResp.Container.ActualState != domain.ActualScheduled {
		t.Fatalf("unexpected container after retry: %+v", retryResp.Container)
	}
}

// TestControlPlaneCreateContainerRejectsNegativeProbeFields 回归验证：
// CreateContainer 必须在 Normalized() 填充默认值之前校验原始探针参数，
// 防止负数 Period/Timeout/FailureThreshold/SuccessThreshold/InitialDelay 被静默覆写而逃逸 InvalidArgument 拦截。
func TestControlPlaneCreateContainerRejectsNegativeProbeFields(t *testing.T) {
	env := newTestEnv(t, controlplane.Config{Strategy: domain.StrategyBinPack})
	registerNode(t, env, "node-a", "127.0.0.1:19991", 1000, 1024, 1000, nil)
	ctx := context.Background()

	cases := []struct {
		name  string
		probe *domain.ProbeSpec
	}{
		{name: "negative initial delay", probe: &domain.ProbeSpec{Type: domain.ProbeTCP, Port: 8080, InitialDelay: -time.Second}},
		{name: "negative period", probe: &domain.ProbeSpec{Type: domain.ProbeTCP, Port: 8080, Period: -time.Second}},
		{name: "negative timeout", probe: &domain.ProbeSpec{Type: domain.ProbeTCP, Port: 8080, Timeout: -100 * time.Millisecond}},
		{name: "negative failure threshold", probe: &domain.ProbeSpec{Type: domain.ProbeTCP, Port: 8080, FailureThreshold: -1}},
		{name: "negative success threshold", probe: &domain.ProbeSpec{Type: domain.ProbeTCP, Port: 8080, SuccessThreshold: -2}},
	}

	for _, slot := range []string{"liveness", "readiness"} {
		for _, tc := range cases {
			t.Run(slot+"/"+tc.name, func(t *testing.T) {
				spec := domain.ContainerSpec{
					Image:     "app:probe-neg",
					Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 10},
				}
				if slot == "liveness" {
					spec.LivenessProbe = tc.probe
				} else {
					spec.ReadinessProbe = tc.probe
				}
				_, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
					Spec: spec,
				})
				if status.Code(err) != codes.InvalidArgument {
					t.Fatalf("expected InvalidArgument for %s %s, got %v", slot, tc.name, err)
				}
			})
		}
	}

	listResp, err := env.cpClient.ListContainers(ctx, &apiv1.ListContainersReq{})
	if err != nil {
		t.Fatalf("ListContainers failed: %v", err)
	}
	if len(listResp.Containers) != 0 {
		t.Fatalf("expected zero containers created for invalid specs, got %d", len(listResp.Containers))
	}
}

// TestControlPlaneCreateContainerFailFastConflictWithReconciler 在高频后台对账与容量不足条件下
// 并发触发 CreateContainer(FailFast: true)，验证竞态冲突下不会误返回成功、不会残留未调度容器，
// 且所有失败请求的幂等键在容量恢复后均可正常重试。
func TestControlPlaneCreateContainerFailFastConflictWithReconciler(t *testing.T) {
	// 本用例并发触发 24 次 FailFast 创建及 24 次串行重试（涉及上百次 WAL Sync），
	// 不验证租约超时，因此放宽 LeaseTTL 至 30s 避免并行 -race 重磁盘 I/O 下节点在中途误判失联。
	env := newTestEnv(t, controlplane.Config{
		Strategy:          domain.StrategyBinPack,
		HeartbeatInterval: 50 * time.Millisecond,
		LeaseTTL:          30 * time.Second,
		ReconcileInterval: time.Millisecond,
	})
	registerNode(t, env, "node-a", "127.0.0.1:19991", 500, 512, 500, nil)

	ctx := context.Background()
	spec := domain.ContainerSpec{
		Image:     "app:ff-race",
		Resources: domain.ResourceSpec{CPUMillis: 800, MemoryMB: 256, DiskMB: 100},
	}

	const total = 24
	var wg sync.WaitGroup
	var succeeded atomic.Int32
	errs := make([]error, total)
	for i := 0; i < total; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			key := "k-ff-race-" + string(rune('a'+idx))
			resp, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
				IdempotencyKey: key,
				Name:           key,
				Spec:           spec,
				FailFast:       true,
			})
			if err == nil {
				succeeded.Add(1)
				t.Errorf("call %d unexpectedly succeeded while capacity insufficient: %+v", idx, resp.Container)
				return
			}
			errs[idx] = err
		}(i)
	}
	wg.Wait()

	if got := succeeded.Load(); got != 0 {
		t.Fatalf("expected 0 FailFast creates to succeed under insufficient capacity, got %d", got)
	}
	for idx, err := range errs {
		if status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("call %d expected ResourceExhausted, got %v", idx, err)
		}
	}

	listResp, err := env.cpClient.ListContainers(ctx, &apiv1.ListContainersReq{})
	if err != nil {
		t.Fatalf("ListContainers failed: %v", err)
	}
	if len(listResp.Containers) != 0 {
		t.Fatalf("expected no lingering containers after FailFast race, got %+v", listResp.Containers)
	}

	// 容量恢复后，验证此前失败的所有幂等键均未遗留墓碑或旧记录。
	registerNode(t, env, "node-b", "127.0.0.1:19992", int64(total*800+1000), int64(total*256+1024), int64(total*100+1000), nil)
	for idx := 0; idx < total; idx++ {
		key := "k-ff-race-" + string(rune('a'+idx))
		resp, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
			IdempotencyKey: key,
			Name:           key,
			Spec:           spec,
			FailFast:       true,
		})
		if err != nil {
			t.Fatalf("retry with idempotency key %s failed after capacity restored: %v", key, err)
		}
		if resp.Replayed || resp.Container.NodeID != "node-b" {
			t.Fatalf("unexpected retry result for %s: replayed=%v node=%s", key, resp.Replayed, resp.Container.NodeID)
		}
	}
}

func TestControlPlaneStartRejectsStopping(t *testing.T) {
	env := newTestEnv(t, controlplane.Config{Strategy: domain.StrategyBinPack})
	registerNode(t, env, "node-a", "127.0.0.1:19991", 1000, 1024, 1000, nil)

	ctx := context.Background()
	created, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "stop-race",
		Spec: domain.ContainerSpec{
			Image:     "app:v1",
			Resources: domain.ResourceSpec{CPUMillis: 300, MemoryMB: 128, DiskMB: 50},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer failed: %v", err)
	}
	c1 := created.Container
	heartbeat(t, env, "node-a", apiv1.ContainerStatusReport{
		ContainerID: c1.ID,
		Epoch:       c1.PlacementEpoch,
		ActualState: domain.ActualRunning,
	})

	if _, err := env.cpClient.StopContainer(ctx, &apiv1.StopContainerReq{ID: c1.ID}); err != nil {
		t.Fatalf("StopContainer failed: %v", err)
	}
	_, err = env.cpClient.StartContainer(ctx, &apiv1.StartContainerReq{ID: c1.ID})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition when starting stopping container, got %v", err)
	}
	got, err := env.cpClient.GetContainer(ctx, &apiv1.GetContainerReq{ID: c1.ID})
	if err != nil {
		t.Fatalf("GetContainer failed: %v", err)
	}
	if got.Container.DesiredState != domain.DesiredStopped || got.Container.ActualState != domain.ActualStopping {
		t.Fatalf("container state must remain DesiredStopped/ActualStopping, got %+v", got.Container)
	}

	// Agent 收敛上报 ActualStopped 后再调用 StartContainer 必须正常唤醒并递增 Epoch。
	heartbeat(t, env, "node-a", apiv1.ContainerStatusReport{
		ContainerID: c1.ID,
		Epoch:       c1.PlacementEpoch,
		ActualState: domain.ActualStopped,
	})
	started, err := env.cpClient.StartContainer(ctx, &apiv1.StartContainerReq{ID: c1.ID})
	if err != nil {
		t.Fatalf("StartContainer after stopped failed: %v", err)
	}
	if started.Container.DesiredState != domain.DesiredRunning ||
		started.Container.ActualState != domain.ActualScheduled ||
		started.Container.PlacementEpoch != 2 {
		t.Fatalf("unexpected container state after restart: %+v", started.Container)
	}
}

func TestControlPlaneConcurrentFirstRegisterNode(t *testing.T) {
	env := newTestEnv(t, controlplane.Config{Strategy: domain.StrategyBinPack})

	// 场景 1：16 个并发首次 RegisterNode 竞争同一 nodeID。
	const workers = 16
	start := make(chan struct{})
	errCh := make(chan error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_, err := env.agentClient.RegisterNode(ctx, &apiv1.RegisterNodeReq{
				NodeID:         "node-race",
				Address:        "127.0.0.1:19995",
				Capacity:       domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2000},
				PortRangeStart: 20000,
				PortRangeEnd:   20100,
				Labels:         map[string]string{"slot": string(rune('a' + (idx % 4)))},
			})
			errCh <- err
		}(i)
	}
	close(start)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("concurrent RegisterNode failed: %v", err)
		}
	}
	nr := findNode(t, env, "node-race")
	if nr.Version < workers {
		t.Fatalf("expected serialized RegisterNode version >= %d, got %d", workers, nr.Version)
	}

	// 场景 2：在 node-race 上调度容器（含静态端口）并置 Draining 后，并发重复 RegisterNode 不得覆盖账本或 Draining。
	ctx := context.Background()
	cResp, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "pin-svc",
		Spec: domain.ContainerSpec{
			Image:     "app:v1",
			Resources: domain.ResourceSpec{CPUMillis: 400, MemoryMB: 256, DiskMB: 100},
			Ports:     []domain.PortMapping{{ContainerPort: 80, HostPort: 20010}},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer failed: %v", err)
	}
	if _, err := env.cpClient.DrainNode(ctx, &apiv1.DrainNodeReq{NodeID: "node-race"}); err != nil {
		t.Fatalf("DrainNode failed: %v", err)
	}

	start2 := make(chan struct{})
	errCh2 := make(chan error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start2
			rctx, rcancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer rcancel()
			_, err := env.agentClient.RegisterNode(rctx, &apiv1.RegisterNodeReq{
				NodeID:         "node-race",
				Address:        "127.0.0.1:19995",
				Capacity:       domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2000},
				PortRangeStart: 20000,
				PortRangeEnd:   20100,
			})
			errCh2 <- err
		}()
	}
	close(start2)
	wg.Wait()
	close(errCh2)
	for err := range errCh2 {
		if err != nil {
			t.Fatalf("concurrent re-RegisterNode failed: %v", err)
		}
	}

	after := findNode(t, env, "node-race")
	if !after.Draining {
		t.Fatalf("expected Draining=true preserved across concurrent RegisterNode")
	}
	if after.Allocated.CPUMillis != 400 || after.Allocated.MemoryMB != 256 || after.Allocated.DiskMB != 100 {
		t.Fatalf("expected Allocated preserved across concurrent RegisterNode, got %+v", after.Allocated)
	}
	if after.AllocatedPorts[20010] != cResp.Container.ID {
		t.Fatalf("expected AllocatedPorts[20010]=%s preserved, got %+v", cResp.Container.ID, after.AllocatedPorts)
	}
}

func TestControlPlaneHeartbeatIgnoresPendingReport(t *testing.T) {
	env := newTestEnv(t, controlplane.Config{Strategy: domain.StrategyBinPack})
	registerNode(t, env, "node-a", "127.0.0.1:19991", 1000, 1024, 1000, nil)

	ctx := context.Background()
	cResp, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "keep-bound",
		Spec: domain.ContainerSpec{
			Image:     "app:v1",
			Resources: domain.ResourceSpec{CPUMillis: 500, MemoryMB: 256, DiskMB: 200},
			Ports: []domain.PortMapping{
				{ContainerPort: 80, HostPort: 20007},
				{ContainerPort: 81, HostPort: 0},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer failed: %v", err)
	}
	c1 := cResp.Container
	heartbeat(t, env, "node-a", apiv1.ContainerStatusReport{
		ContainerID:   c1.ID,
		Epoch:         c1.PlacementEpoch,
		ActualState:   domain.ActualRunning,
		Pid:           4321,
		AssignedPorts: []domain.PortMapping{{ContainerPort: 81, HostPort: 20008, Protocol: "tcp"}},
	})

	// 异常/滞后 Agent 上报 ActualPending 或空 ActualState 时，控制面必须忽略，不得清空绑定与释放 DiskMB。
	for _, badState := range []domain.ActualState{domain.ActualPending, ""} {
		heartbeat(t, env, "node-a", apiv1.ContainerStatusReport{
			ContainerID: c1.ID,
			Epoch:       c1.PlacementEpoch,
			ActualState: badState,
		})
	}

	got, err := env.cpClient.GetContainer(ctx, &apiv1.GetContainerReq{ID: c1.ID})
	if err != nil {
		t.Fatalf("GetContainer failed: %v", err)
	}
	if got.Container.NodeID != "node-a" ||
		got.Container.ActualState != domain.ActualRunning ||
		got.Container.PlacementEpoch != 1 ||
		len(got.Container.AssignedPorts) != 1 ||
		got.Container.AssignedPorts[0].HostPort != 20008 {
		t.Fatalf("invalid heartbeat report corrupted container state: %+v", got.Container)
	}
	nodeA := findNode(t, env, "node-a")
	if nodeA.Allocated.CPUMillis != 500 || nodeA.Allocated.MemoryMB != 256 || nodeA.Allocated.DiskMB != 200 {
		t.Fatalf("invalid heartbeat report corrupted node allocated: %+v", nodeA.Allocated)
	}
	if nodeA.AllocatedPorts[20007] != c1.ID || nodeA.AllocatedPorts[20008] != c1.ID {
		t.Fatalf("invalid heartbeat report corrupted node ports: %+v", nodeA.AllocatedPorts)
	}
}

type blockingLogAgentService struct {
	started chan struct{}
	exited  chan struct{}
	once    sync.Once
}

func (s *blockingLogAgentService) DispatchContainer(context.Context, *apiv1.DispatchReq) (*apiv1.AckResp, error) {
	return &apiv1.AckResp{Accepted: true}, nil
}

func (s *blockingLogAgentService) StopContainer(context.Context, *apiv1.StopReq) (*apiv1.AckResp, error) {
	return &apiv1.AckResp{Accepted: true}, nil
}

func (s *blockingLogAgentService) StreamLogs(_ *apiv1.StreamLogsReq, stream apiv1.NodeAgentService_StreamLogsServer) error {
	defer close(s.exited)
	if err := stream.Send(&apiv1.LogEntry{Timestamp: time.Now().UTC(), Stream: "stdout", Line: "line-1"}); err != nil {
		return err
	}
	s.once.Do(func() { close(s.started) })
	select {
	case <-stream.Context().Done():
		return stream.Context().Err()
	case <-time.After(5 * time.Second):
		return nil
	}
}

func (s *blockingLogAgentService) Exec(apiv1.NodeAgentService_ExecServer) error {
	return status.Error(codes.Unimplemented, "stub exec not configured")
}

func (s *blockingLogAgentService) GetStats(context.Context, *apiv1.GetStatsReq) (*apiv1.GetStatsResp, error) {
	return &apiv1.GetStatsResp{}, nil
}

type trackingCPServer struct {
	apiv1.ControlPlaneServiceServer
	handlerExited chan struct{}
}

func (s *trackingCPServer) StreamContainerLogs(req *apiv1.StreamLogsReq, stream apiv1.ControlPlaneService_StreamContainerLogsServer) error {
	defer close(s.handlerExited)
	return s.ControlPlaneServiceServer.StreamContainerLogs(req, stream)
}

func TestControlPlaneStreamLogsCancelNoLeak(t *testing.T) {
	// 启动阻塞式 Agent 日志流桩。
	agentStub := &blockingLogAgentService{
		started: make(chan struct{}),
		exited:  make(chan struct{}),
	}
	agentLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen stub agent failed: %v", err)
	}
	agentGS := apiv1.NewServer()
	apiv1.RegisterNodeAgentServiceServer(agentGS, agentStub)
	go func() { _ = agentGS.Serve(agentLis) }()
	defer agentGS.Stop()

	srv, err := controlplane.New(controlplane.Config{
		DataDir:           t.TempDir(),
		HeartbeatInterval: 50 * time.Millisecond,
		LeaseTTL:          5 * time.Second,
		ReconcileInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("controlplane.New failed: %v", err)
	}
	defer srv.Stop()

	cpExited := make(chan struct{})
	gs := apiv1.NewServer()
	apiv1.RegisterControlPlaneServiceServer(gs, &trackingCPServer{
		ControlPlaneServiceServer: srv,
		handlerExited:             cpExited,
	})
	apiv1.RegisterAgentControlServiceServer(gs, srv)

	lis := bufconn.Listen(testBufSize)
	go func() { _ = gs.Serve(lis) }()
	defer func() {
		gs.Stop()
		_ = lis.Close()
	}()

	conn, err := apiv1.Dial(context.Background(), "passthrough:///bufconn",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return lis.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial controlplane failed: %v", err)
	}
	defer conn.Close()

	cpClient := apiv1.NewControlPlaneServiceClient(conn)
	agentClient := apiv1.NewAgentControlServiceClient(conn)
	if _, err := agentClient.RegisterNode(context.Background(), &apiv1.RegisterNodeReq{
		NodeID:         "node-a",
		Address:        agentLis.Addr().String(),
		Capacity:       domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 1000},
		PortRangeStart: 20000,
		PortRangeEnd:   20100,
	}); err != nil {
		t.Fatalf("RegisterNode failed: %v", err)
	}
	created, err := cpClient.CreateContainer(context.Background(), &apiv1.CreateContainerReq{
		Name: "stream-cancel",
		Spec: domain.ContainerSpec{
			Image:     "app:log",
			Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 10},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer failed: %v", err)
	}

	streamCtx, cancelStream := context.WithCancel(context.Background())
	logStream, err := cpClient.StreamContainerLogs(streamCtx, &apiv1.StreamLogsReq{
		ContainerID: created.Container.ID,
		Follow:      true,
	})
	if err != nil {
		cancelStream()
		t.Fatalf("StreamContainerLogs failed: %v", err)
	}

	first, err := logStream.Recv()
	if err != nil || first.Line != "line-1" {
		cancelStream()
		t.Fatalf("expected first line-1, got entry=%+v err=%v", first, err)
	}
	<-agentStub.started

	// 取消客户端上下文后，客户端 Recv、控制面服务端 handler 与 Agent 桩必须全部迅速退出。
	cancelStream()
	clientDone := make(chan error, 1)
	go func() {
		_, recvErr := logStream.Recv()
		clientDone <- recvErr
	}()

	select {
	case recvErr := <-clientDone:
		if recvErr == nil {
			t.Fatalf("expected error from Recv after ctx cancel")
		}
	case <-time.After(1 * time.Second):
		t.Fatalf("client StreamContainerLogs Recv did not exit after cancel")
	}

	select {
	case <-cpExited:
	case <-time.After(1 * time.Second):
		t.Fatalf("controlplane StreamContainerLogs handler did not exit after cancel")
	}

	select {
	case <-agentStub.exited:
	case <-time.After(1 * time.Second):
		t.Fatalf("agent StreamLogs stub did not exit after cancel")
	}
}

// TestControlPlaneStartContainerRaceWithStoppedHeartbeat 回归验证 StartContainer 并发遭遇连续
// ActualStopped(Message="stopped") 心跳时，不会因版本冲突吞错或遗留未调度终态，每次唤醒必定递增 PlacementEpoch。
func TestControlPlaneStartContainerRaceWithStoppedHeartbeat(t *testing.T) {
	env := newTestEnv(t, controlplane.Config{Strategy: domain.StrategyBinPack})
	registerNode(t, env, "node-a", "127.0.0.1:19991", 1000, 1024, 1000, nil)

	ctx := context.Background()
	created, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "start-race",
		Spec: domain.ContainerSpec{
			Image:     "app:v1",
			Resources: domain.ResourceSpec{CPUMillis: 300, MemoryMB: 128, DiskMB: 50},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer failed: %v", err)
	}
	ctrID := created.Container.ID
	expectedEpoch := created.Container.PlacementEpoch

	const rounds = 25
	for i := 0; i < rounds; i++ {
		heartbeat(t, env, "node-a", apiv1.ContainerStatusReport{
			ContainerID: ctrID,
			Epoch:       expectedEpoch,
			ActualState: domain.ActualRunning,
		})
		if _, err := env.cpClient.StopContainer(ctx, &apiv1.StopContainerReq{ID: ctrID}); err != nil {
			t.Fatalf("round %d StopContainer failed: %v", i, err)
		}
		heartbeat(t, env, "node-a", apiv1.ContainerStatusReport{
			ContainerID: ctrID,
			Epoch:       expectedEpoch,
			ActualState: domain.ActualStopped,
			Message:     "stopped",
		})

		stopHB := make(chan struct{})
		var hbWG sync.WaitGroup
		hbWG.Add(1)
		go func(ep uint64) {
			defer hbWG.Done()
			for {
				select {
				case <-stopHB:
					return
				default:
					// 模拟 Agent 在 StartContainer 两次 WAL 事务间隙持续发送滞后 Stopped 心跳。
					_, _ = env.agentClient.Heartbeat(context.Background(), &apiv1.HeartbeatReq{
						NodeID: "node-a",
						Containers: []apiv1.ContainerStatusReport{{
							ContainerID: ctrID,
							Epoch:       ep,
							ActualState: domain.ActualStopped,
							Message:     "stopped",
						}},
					})
				}
			}
		}(expectedEpoch)

		// 略微让出调度使并发心跳协程先进入抢占窗口。
		time.Sleep(2 * time.Millisecond)
		started, startErr := env.cpClient.StartContainer(ctx, &apiv1.StartContainerReq{ID: ctrID})
		close(stopHB)
		hbWG.Wait()

		if startErr != nil {
			t.Fatalf("round %d StartContainer failed: %v", i, startErr)
		}
		if started.Container.PlacementEpoch != expectedEpoch+1 {
			t.Fatalf("round %d expected PlacementEpoch=%d, got %d (state=%s/%s msg=%q)",
				i, expectedEpoch+1, started.Container.PlacementEpoch,
				started.Container.DesiredState, started.Container.ActualState, started.Container.StatusMessage)
		}
		if started.Container.DesiredState != domain.DesiredRunning || started.Container.ActualState != domain.ActualScheduled {
			t.Fatalf("round %d expected DesiredRunning/ActualScheduled, got %+v", i, started.Container)
		}
		expectedEpoch = started.Container.PlacementEpoch
	}
}

// TestControlPlaneStartContainerInsufficientCapacityParksPending 回归验证集群满载时
// StartContainer 将容器推进为 ActualPending 并释放原节点残留 DiskMB，容量恢复后由 Reconciler 自动唤醒调度。
func TestControlPlaneStartContainerInsufficientCapacityParksPending(t *testing.T) {
	env := newTestEnv(t, controlplane.Config{
		Strategy:          domain.StrategyBinPack,
		HeartbeatInterval: 40 * time.Millisecond,
		LeaseTTL:          3 * time.Second,
		ReconcileInterval: 40 * time.Millisecond,
	})
	registerNode(t, env, "node-a", "127.0.0.1:19991", 1000, 1024, 1000, nil)

	ctx := context.Background()
	c1Resp, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "target",
		Spec: domain.ContainerSpec{
			Image:     "app:target",
			Resources: domain.ResourceSpec{CPUMillis: 600, MemoryMB: 256, DiskMB: 200},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer c1 failed: %v", err)
	}
	c1 := c1Resp.Container
	heartbeat(t, env, "node-a", apiv1.ContainerStatusReport{
		ContainerID: c1.ID,
		Epoch:       c1.PlacementEpoch,
		ActualState: domain.ActualRunning,
		Pid:         1234,
	})
	if _, err := env.cpClient.StopContainer(ctx, &apiv1.StopContainerReq{ID: c1.ID}); err != nil {
		t.Fatalf("StopContainer c1 failed: %v", err)
	}
	heartbeat(t, env, "node-a", apiv1.ContainerStatusReport{
		ContainerID: c1.ID,
		Epoch:       c1.PlacementEpoch,
		ActualState: domain.ActualStopped,
		ExitCode:    143,
		Message:     "stopped",
	})

	// 占满 node-a 剩余 CPU。
	fillerResp, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "filler",
		Spec: domain.ContainerSpec{
			Image:     "app:filler",
			Resources: domain.ResourceSpec{CPUMillis: 600, MemoryMB: 256, DiskMB: 200},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer filler failed: %v", err)
	}

	// 满载下唤醒 c1：不得滞留在 {DesiredRunning, ActualStopped}，应推进为 Pending 并释放原节点 DiskMB。
	startResp, err := env.cpClient.StartContainer(ctx, &apiv1.StartContainerReq{ID: c1.ID})
	if err != nil {
		t.Fatalf("StartContainer under full capacity failed: %v", err)
	}
	got := startResp.Container
	if got.DesiredState != domain.DesiredRunning ||
		got.ActualState != domain.ActualPending ||
		got.NodeID != "" ||
		len(got.AssignedPorts) != 0 ||
		got.Pid != 0 ||
		got.ExitCode != 0 ||
		got.StatusMessage != "insufficient capacity" {
		t.Fatalf("expected c1 parked as Pending with cleared fields, got %+v", got)
	}
	nodeA := findNode(t, env, "node-a")
	if nodeA.Allocated.DiskMB != 200 {
		t.Fatalf("expected c1 retained DiskMB released when parked Pending (only filler=200), got %+v", nodeA.Allocated)
	}

	// 删除 filler 释放容量后，Reconciler.SchedulePending 应自动重新调度 c1 并递增 Epoch。
	if _, err := env.cpClient.DeleteContainer(ctx, &apiv1.DeleteContainerReq{ID: fillerResp.Container.ID}); err != nil {
		t.Fatalf("DeleteContainer filler failed: %v", err)
	}
	// Agent 心跳不再上报 filler，确认清理完成并释放资源。
	heartbeat(t, env, "node-a")

	waitFor(t, 2*time.Second, "c1 auto-rescheduled by reconciler after capacity freed", func() bool {
		resp, getErr := env.cpClient.GetContainer(ctx, &apiv1.GetContainerReq{ID: c1.ID})
		return getErr == nil &&
			resp.Container.ActualState == domain.ActualScheduled &&
			resp.Container.NodeID == "node-a" &&
			resp.Container.PlacementEpoch == c1.PlacementEpoch+1
	})
}

// TestControlPlaneHeartbeatRejectsOfflineNode 回归验证已优雅下线（NodeOffline）的节点
// 拒绝被在途延迟心跳复活为 NodeReady，而是返回 codes.NotFound 促使存活节点重走 RegisterNode。
func TestControlPlaneHeartbeatRejectsOfflineNode(t *testing.T) {
	env := newTestEnv(t, controlplane.Config{Strategy: domain.StrategyBinPack})
	registerNode(t, env, "node-a", "127.0.0.1:19991", 1000, 1024, 1000, nil)

	ctx := context.Background()
	if _, err := env.agentClient.DeregisterNode(ctx, &apiv1.DeregisterNodeReq{NodeID: "node-a"}); err != nil {
		t.Fatalf("DeregisterNode failed: %v", err)
	}

	_, err := env.agentClient.Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: "node-a"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("expected codes.NotFound for heartbeat from NodeOffline node, got %v", err)
	}
	if na := findNode(t, env, "node-a"); na.Connectivity != domain.NodeOffline {
		t.Fatalf("expected node-a to remain NodeOffline, got %s", na.Connectivity)
	}

	// 若节点进程实际重启恢复，可通过 RegisterNode 显式重新上线。
	registerNode(t, env, "node-a", "127.0.0.1:19991", 1000, 1024, 1000, nil)
	if na := findNode(t, env, "node-a"); na.Connectivity != domain.NodeReady {
		t.Fatalf("expected node-a Ready after RegisterNode, got %s", na.Connectivity)
	}
}

type slowStopAgentService struct {
	delay     time.Duration
	started   chan struct{}
	done      chan struct{}
	ctxErrAt  error
	mu        sync.Mutex
	onceStart sync.Once
	onceDone  sync.Once
}

func (s *slowStopAgentService) DispatchContainer(context.Context, *apiv1.DispatchReq) (*apiv1.AckResp, error) {
	return &apiv1.AckResp{Accepted: true}, nil
}

func (s *slowStopAgentService) StopContainer(ctx context.Context, _ *apiv1.StopReq) (*apiv1.AckResp, error) {
	s.onceStart.Do(func() { close(s.started) })
	timer := time.NewTimer(s.delay)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
	}
	s.mu.Lock()
	s.ctxErrAt = ctx.Err()
	s.mu.Unlock()
	s.onceDone.Do(func() { close(s.done) })
	return &apiv1.AckResp{Accepted: true}, nil
}

func (s *slowStopAgentService) StreamLogs(*apiv1.StreamLogsReq, apiv1.NodeAgentService_StreamLogsServer) error {
	return nil
}

func (s *slowStopAgentService) Exec(apiv1.NodeAgentService_ExecServer) error {
	return status.Error(codes.Unimplemented, "stub exec not configured")
}

func (s *slowStopAgentService) GetStats(context.Context, *apiv1.GetStatsReq) (*apiv1.GetStatsResp, error) {
	return &apiv1.GetStatsResp{}, nil
}

// TestControlPlaneStopAsyncTimeoutExceedsDefaultGrace 验证默认 GracePeriodSec=0 下 stopAsync 不会在 2s
// 宽限期满之前取消 RPC 上下文，给 Agent 留出 SIGTERM->SIGKILL 升级与收尾时间。
func TestControlPlaneStopAsyncTimeoutExceedsDefaultGrace(t *testing.T) {
	stub := &slowStopAgentService{
		delay:   2300 * time.Millisecond,
		started: make(chan struct{}),
		done:    make(chan struct{}),
	}
	agentLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen stub agent failed: %v", err)
	}
	agentGS := apiv1.NewServer()
	apiv1.RegisterNodeAgentServiceServer(agentGS, stub)
	go func() { _ = agentGS.Serve(agentLis) }()
	defer agentGS.Stop()

	env := newTestEnv(t, controlplane.Config{Strategy: domain.StrategyBinPack})
	registerNode(t, env, "node-a", agentLis.Addr().String(), 1000, 1024, 1000, nil)

	ctx := context.Background()
	created, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "slow-stop",
		Spec: domain.ContainerSpec{
			Image:     "app:slow",
			Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 10},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer failed: %v", err)
	}

	if _, err := env.cpClient.StopContainer(ctx, &apiv1.StopContainerReq{ID: created.Container.ID}); err != nil {
		t.Fatalf("StopContainer failed: %v", err)
	}
	select {
	case <-stub.started:
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for stopAsync RPC to arrive")
	}
	select {
	case <-stub.done:
	case <-time.After(4 * time.Second):
		t.Fatal("timed out waiting for slow StopContainer stub to complete")
	}
	stub.mu.Lock()
	ctxErr := stub.ctxErrAt
	stub.mu.Unlock()
	if ctxErr != nil {
		t.Fatalf("expected stopAsync ctx alive after 2.3s (default grace 2s + 2s margin), got %v", ctxErr)
	}
}

func countEventReason(events []domain.EventRecord, resourceID, reason string) int {
	n := 0
	for _, ev := range events {
		if resourceID != "" && ev.ResourceID != resourceID {
			continue
		}
		if ev.Reason == reason {
			n++
		}
	}
	return n
}

func assertStrictIncreasingSeq(t *testing.T, events []domain.EventRecord) {
	t.Helper()
	for i := 1; i < len(events); i++ {
		if events[i].Seq <= events[i-1].Seq {
			t.Fatalf("expected strictly increasing seqs, got [%d]=%d >= [%d]=%d",
				i-1, events[i-1].Seq, i, events[i].Seq)
		}
	}
}

// TestControlPlaneHeartbeatSyncsRestartCountAndDedupsEvents 验证心跳完整同步
// RestartCount/Ready/ProbeMessage（含无状态跃迁时的持久化更新）、对重试 AgentEvent 按 ID 去重，
// 以及严格丢弃来自被围栏旧 (NodeID, Epoch) 的 AgentEvent 与 Stats。
func TestControlPlaneHeartbeatSyncsRestartCountAndDedupsEvents(t *testing.T) {
	env := newTestEnv(t, controlplane.Config{Strategy: domain.StrategyBinPack})
	registerNode(t, env, "node-a", "127.0.0.1:19991", 1000, 1024, 1000, nil)
	registerNode(t, env, "node-b", "127.0.0.1:19992", 1000, 1024, 1000, nil)

	ctx := context.Background()
	cResp, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "obs-ctr",
		Spec: domain.ContainerSpec{
			Image:     "app:obs",
			Resources: domain.ResourceSpec{CPUMillis: 400, MemoryMB: 256, DiskMB: 100},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer failed: %v", err)
	}
	c := cResp.Container

	// 先上报运行态且尚未就绪。
	heartbeat(t, env, "node-a", apiv1.ContainerStatusReport{
		ContainerID:  c.ID,
		Epoch:        1,
		ActualState:  domain.ActualRunning,
		Pid:          101,
		Ready:        false,
		ProbeMessage: "readiness warming",
		RestartCount: 1,
	})
	got, err := env.cpClient.GetContainer(ctx, &apiv1.GetContainerReq{ID: c.ID})
	if err != nil {
		t.Fatalf("GetContainer failed: %v", err)
	}
	if got.Container.Ready || got.Container.ProbeMessage != "readiness warming" || got.Container.RestartCount != 1 {
		t.Fatalf("expected Ready=false ProbeMessage=warming RestartCount=1, got %+v", got.Container)
	}

	// 保持 ActualState/Pid 不变，仅更新 Ready/ProbeMessage/RestartCount，确认不会被 errNoOp 短路吞掉。
	heartbeat(t, env, "node-a", apiv1.ContainerStatusReport{
		ContainerID:  c.ID,
		Epoch:        1,
		ActualState:  domain.ActualRunning,
		Pid:          101,
		Ready:        true,
		ProbeMessage: "ok",
		RestartCount: 2,
	})
	got, err = env.cpClient.GetContainer(ctx, &apiv1.GetContainerReq{ID: c.ID})
	if err != nil {
		t.Fatalf("GetContainer failed: %v", err)
	}
	if !got.Container.Ready || got.Container.ProbeMessage != "ok" || got.Container.RestartCount != 2 {
		t.Fatalf("expected Ready=true ProbeMessage=ok RestartCount=2, got %+v", got.Container)
	}

	// 离开运行态（进入 ActualStarting 退避重启）时即使上报 Ready=true 也必须强制清零 Ready。
	heartbeat(t, env, "node-a", apiv1.ContainerStatusReport{
		ContainerID:  c.ID,
		Epoch:        1,
		ActualState:  domain.ActualStarting,
		Pid:          0,
		Ready:        true,
		ProbeMessage: "liveness failed",
		RestartCount: 3,
	})
	got, err = env.cpClient.GetContainer(ctx, &apiv1.GetContainerReq{ID: c.ID})
	if err != nil {
		t.Fatalf("GetContainer failed: %v", err)
	}
	if got.Container.Ready || got.Container.RestartCount != 3 || got.Container.ProbeMessage != "liveness failed" {
		t.Fatalf("expected Ready forced false on leaving Running, got %+v", got.Container)
	}

	// 发送两次相同 ID 的 AgentEvent（模拟心跳超时重试），必须仅落盘一条。
	dupEvent := apiv1.AgentEvent{
		ID:          "node-a-ev-dup-1",
		Timestamp:   time.Now().UTC(),
		Type:        domain.EventWarning,
		Reason:      "LivenessFailed",
		ContainerID: c.ID,
		Epoch:       1,
		Message:     "http probe 503",
	}
	// 同一心跳中携带重复 ID 与跨心跳重试都必须被去重。
	_, err = env.agentClient.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "node-a",
		Events: []apiv1.AgentEvent{dupEvent, dupEvent},
	})
	if err != nil {
		t.Fatalf("first event Heartbeat failed: %v", err)
	}
	_, err = env.agentClient.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "node-a",
		Events: []apiv1.AgentEvent{dupEvent},
	})
	if err != nil {
		t.Fatalf("retried event Heartbeat failed: %v", err)
	}
	// 同节点错误 Epoch 的 AgentEvent 必须被围栏丢弃。
	_, err = env.agentClient.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "node-a",
		Events: []apiv1.AgentEvent{{
			ID:          "node-a-ev-wrong-epoch",
			Timestamp:   time.Now().UTC(),
			Type:        domain.EventWarning,
			Reason:      "ReadinessFailed",
			ContainerID: c.ID,
			Epoch:       99,
			Message:     "stale epoch event",
		}},
	})
	if err != nil {
		t.Fatalf("wrong epoch event Heartbeat failed: %v", err)
	}
	// 另一节点携带错误 NodeID 的 AgentEvent 与 Stats 也必须被围栏丢弃。
	_, err = env.agentClient.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "node-b",
		Containers: []apiv1.ContainerStatusReport{{
			ContainerID: c.ID,
			Epoch:       1,
			ActualState: domain.ActualRunning,
			Stats: &domain.ContainerStats{
				CPUUsageNanos: 123456,
				CPUPercent:    88.0,
				MemoryBytes:   4096,
			},
		}},
		Events: []apiv1.AgentEvent{{
			ID:          "node-b-ev-fenced",
			Timestamp:   time.Now().UTC(),
			Type:        domain.EventWarning,
			Reason:      "Restarting",
			ContainerID: c.ID,
			Epoch:       1,
			Message:     "fenced node event",
		}},
	})
	if err != nil {
		t.Fatalf("fenced node Heartbeat failed: %v", err)
	}

	evResp, err := env.cpClient.ListEvents(ctx, &apiv1.ListEventsReq{ResourceID: c.ID, Limit: 100})
	if err != nil {
		t.Fatalf("ListEvents failed: %v", err)
	}
	if gotCount := countEventReason(evResp.Events, c.ID, "LivenessFailed"); gotCount != 1 {
		t.Fatalf("expected exactly 1 LivenessFailed event after retries, got %d (%+v)", gotCount, evResp.Events)
	}
	if gotCount := countEventReason(evResp.Events, c.ID, "ReadinessFailed"); gotCount != 0 {
		t.Fatalf("expected wrong-epoch ReadinessFailed dropped, got %d", gotCount)
	}
	if gotCount := countEventReason(evResp.Events, c.ID, "Restarting"); gotCount != 0 {
		t.Fatalf("expected fenced-node Restarting dropped, got %d", gotCount)
	}
	if gotCount := countEventReason(evResp.Events, c.ID, "Fenced"); gotCount < 1 {
		t.Fatalf("expected Fenced warning event recorded for node-b stale report, got %+v", evResp.Events)
	}
	if stats := env.srv.SnapshotStats(); len(stats) != 0 {
		t.Fatalf("expected fenced stats ignored and cache empty, got %+v", stats)
	}
}

// TestControlPlaneListAndStreamEvents 覆盖容器与节点全生命周期标准事件、ScheduleFailed 节流、
// 内存态 Stats 汇总与驱逐（且不落 WAL/快照）、以及 StreamEvents 的多种回放+实时无缝衔接模式。
func TestControlPlaneListAndStreamEvents(t *testing.T) {
	dataDir := t.TempDir()
	env := newTestEnv(t, controlplane.Config{
		DataDir:           dataDir,
		Strategy:          domain.StrategyBinPack,
		HeartbeatInterval: 60 * time.Millisecond,
		LeaseTTL:          1200 * time.Millisecond,
		ReconcileInterval: 60 * time.Millisecond,
	})
	ctx := context.Background()

	// 先注册 node-a 并启动续约，确保已有历史事件 NodeRegistered，既能验证 live-only 不回放旧历史，
	// 也能通过切换排空状态同步确认服务端 SubscribeEvents 已就绪，消除固定 sleep 竞态。
	registerNode(t, env, "node-a", "127.0.0.1:19991", 1000, 1024, 1000, nil)
	stopKA := startKeepAlive(t, env, "node-a", 60*time.Millisecond)
	defer func() { stopKA() }()
	beforeLiveResp, err := env.cpClient.ListEvents(ctx, &apiv1.ListEventsReq{Limit: 10})
	if err != nil {
		t.Fatalf("ListEvents before live-only failed: %v", err)
	}
	if len(beforeLiveResp.Events) == 0 {
		t.Fatal("expected NodeRegistered(node-a) event before starting live-only stream")
	}
	seqBeforeLive := beforeLiveResp.Events[len(beforeLiveResp.Events)-1].Seq

	// 启动 live-only 事件流（SinceSeq=0 && Limit=0）：不回放已有历史，仅推送订阅建立后的实时事件。
	liveCtx, liveCancel := context.WithCancel(ctx)
	defer liveCancel()
	liveStream, err := env.cpClient.StreamEvents(liveCtx, &apiv1.ListEventsReq{})
	if err != nil {
		t.Fatalf("StreamEvents live-only failed: %v", err)
	}
	liveCh := make(chan domain.EventRecord, 128)
	go func() {
		for {
			ev, recvErr := liveStream.Recv()
			if recvErr != nil {
				return
			}
			liveCh <- *ev
		}
	}()

	// 轮询切换 node-a 排空状态直至 live-only 收到首个实时事件，避免依赖固定 80ms sleep。
	var firstLive domain.EventRecord
	drained := false
	waitFor(t, 2*time.Second, "live-only stream subscribes and receives event", func() bool {
		select {
		case firstLive = <-liveCh:
			return true
		default:
		}
		if !drained {
			if _, opErr := env.cpClient.DrainNode(ctx, &apiv1.DrainNodeReq{NodeID: "node-a"}); opErr != nil {
				t.Fatalf("DrainNode(node-a) live probe failed: %v", opErr)
			}
			drained = true
		} else {
			if _, opErr := env.cpClient.UncordonNode(ctx, &apiv1.UncordonNodeReq{NodeID: "node-a"}); opErr != nil {
				t.Fatalf("UncordonNode(node-a) live probe failed: %v", opErr)
			}
			drained = false
		}
		select {
		case firstLive = <-liveCh:
			return true
		default:
			return false
		}
	})
	liveCancel()
	if firstLive.Seq <= seqBeforeLive {
		t.Fatalf("expected live-only stream not to replay history (seqBeforeLive=%d), got %+v", seqBeforeLive, firstLive)
	}
	if drained {
		if _, err := env.cpClient.UncordonNode(ctx, &apiv1.UncordonNodeReq{NodeID: "node-a"}); err != nil {
			t.Fatalf("UncordonNode(node-a) restore failed: %v", err)
		}
	}

	registerNode(t, env, "node-b", "127.0.0.1:19992", 1000, 1024, 1000, nil)
	stopKB := startKeepAlive(t, env, "node-b", 60*time.Millisecond)
	defer func() { stopKB() }()

	// 创建一个无法调度的超大容器，验证多次对账 tick 后 ScheduleFailed 被节流为 1 条。
	unschedResp, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "huge-pending",
		Spec: domain.ContainerSpec{
			Image:     "app:huge",
			Resources: domain.ResourceSpec{CPUMillis: 5000, MemoryMB: 128, DiskMB: 10},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer huge failed: %v", err)
	}
	time.Sleep(180 * time.Millisecond)
	unschedEvents := env.srv.SnapshotEvents(store.EventFilter{ResourceID: unschedResp.Container.ID, Limit: 50})
	if sf := countEventReason(unschedEvents, unschedResp.Container.ID, "ScheduleFailed"); sf != 1 {
		t.Fatalf("expected ScheduleFailed throttled to 1 event across reconciler ticks, got %d (%+v)", sf, unschedEvents)
	}

	// 创建可调度容器并上报含特征值的 Stats，验证缓存可读且 WAL/快照零污染。
	cResp, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "stats-ctr",
		Spec: domain.ContainerSpec{
			Image:     "app:stats",
			Resources: domain.ResourceSpec{CPUMillis: 400, MemoryMB: 256, DiskMB: 100},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer stats-ctr failed: %v", err)
	}
	c := cResp.Container
	const sentinelNanos uint64 = 987654321
	heartbeat(t, env, c.NodeID, apiv1.ContainerStatusReport{
		ContainerID: c.ID,
		Epoch:       c.PlacementEpoch,
		ActualState: domain.ActualRunning,
		Pid:         555,
		Ready:       true,
		Stats: &domain.ContainerStats{
			CPUUsageNanos:    sentinelNanos,
			CPUPercent:       42.5,
			MemoryBytes:      64 * 1024 * 1024,
			MemoryLimitBytes: 256 * 1024 * 1024,
			PidsCurrent:      7,
		},
	})
	statsResp, err := env.cpClient.GetContainerStats(ctx, &apiv1.GetContainerStatsReq{ContainerID: c.ID})
	if err != nil {
		t.Fatalf("GetContainerStats failed: %v", err)
	}
	if len(statsResp.Stats) != 1 ||
		statsResp.Stats[0].ContainerID != c.ID ||
		statsResp.Stats[0].NodeID != c.NodeID ||
		statsResp.Stats[0].Epoch != c.PlacementEpoch ||
		statsResp.Stats[0].CPUUsageNanos != sentinelNanos {
		t.Fatalf("unexpected GetContainerStats response: %+v", statsResp.Stats)
	}
	if snap := env.srv.SnapshotStats(); snap[c.ID].CPUPercent != 42.5 {
		t.Fatalf("unexpected SnapshotStats: %+v", snap)
	}

	// 启动 SinceSeq > 0 的回放+实时流：先精确回放 firstLive 之后的全部事件，再接收后续停机/删改/迁移事件。
	sinceCtx, sinceCancel := context.WithCancel(ctx)
	defer sinceCancel()
	sinceStream, err := env.cpClient.StreamEvents(sinceCtx, &apiv1.ListEventsReq{SinceSeq: firstLive.Seq})
	if err != nil {
		t.Fatalf("StreamEvents SinceSeq failed: %v", err)
	}
	sinceCh := make(chan domain.EventRecord, 128)
	go func() {
		for {
			ev, recvErr := sinceStream.Recv()
			if recvErr != nil {
				return
			}
			sinceCh <- *ev
		}
	}()

	// 启动 SinceSeq==0 && Limit=2 的尾部回放+实时流：先回放最新 2 条，再无缝衔接实时事件。
	tailCtx, tailCancel := context.WithCancel(ctx)
	defer tailCancel()
	tailStream, err := env.cpClient.StreamEvents(tailCtx, &apiv1.ListEventsReq{Limit: 2})
	if err != nil {
		t.Fatalf("StreamEvents Limit=2 failed: %v", err)
	}
	tailCh := make(chan domain.EventRecord, 128)
	go func() {
		for {
			ev, recvErr := tailStream.Recv()
			if recvErr != nil {
				return
			}
			tailCh <- *ev
		}
	}()
	// 确认尾部流已完成至少 2 条历史事件读取后再触发后续变更。
	var tailReceived []domain.EventRecord
	for len(tailReceived) < 2 {
		select {
		case ev := <-tailCh:
			tailReceived = append(tailReceived, ev)
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for tail replay events, got %d", len(tailReceived))
		}
	}

	// 停止并验证 Stats 立即被驱逐；再重新 Start + 上报运行态供后续 Drain 迁移与 Unreachable 驱逐测试。
	if _, err := env.cpClient.StopContainer(ctx, &apiv1.StopContainerReq{ID: c.ID}); err != nil {
		t.Fatalf("StopContainer failed: %v", err)
	}
	if snap := env.srv.SnapshotStats(); len(snap) != 0 {
		t.Fatalf("expected stats evicted on stop, got %+v", snap)
	}
	heartbeat(t, env, c.NodeID, apiv1.ContainerStatusReport{
		ContainerID: c.ID,
		Epoch:       c.PlacementEpoch,
		ActualState: domain.ActualStopped,
	})
	startedResp, err := env.cpClient.StartContainer(ctx, &apiv1.StartContainerReq{ID: c.ID})
	if err != nil {
		t.Fatalf("StartContainer failed: %v", err)
	}
	c = startedResp.Container
	heartbeat(t, env, c.NodeID, apiv1.ContainerStatusReport{
		ContainerID: c.ID,
		Epoch:       c.PlacementEpoch,
		ActualState: domain.ActualRunning,
		Stats:       &domain.ContainerStats{CPUUsageNanos: sentinelNanos + 1, CPUPercent: 15.0},
	})

	// Drain 当前节点触发 MigrationTriggered，随后 Uncordon。
	oldNode := c.NodeID
	if _, err := env.cpClient.DrainNode(ctx, &apiv1.DrainNodeReq{NodeID: oldNode, Evict: true}); err != nil {
		t.Fatalf("DrainNode failed: %v", err)
	}
	if _, err := env.cpClient.UncordonNode(ctx, &apiv1.UncordonNodeReq{NodeID: oldNode}); err != nil {
		t.Fatalf("UncordonNode failed: %v", err)
	}
	moved, err := env.cpClient.GetContainer(ctx, &apiv1.GetContainerReq{ID: c.ID})
	if err != nil {
		t.Fatalf("GetContainer moved failed: %v", err)
	}
	c = moved.Container
	heartbeat(t, env, c.NodeID, apiv1.ContainerStatusReport{
		ContainerID: c.ID,
		Epoch:       c.PlacementEpoch,
		ActualState: domain.ActualRunning,
		Stats:       &domain.ContainerStats{CPUUsageNanos: sentinelNanos + 2, CPUPercent: 20.0},
	})

	// 暂停 c 所在节点心跳等待 NodeUnreachable（验证 stats 驱逐），再发心跳验证 NodeRecovered 并立即恢复续约，
	// 防止后续断言期间因 LeaseTTL(1200ms) 在 -race 抖动下到期而误插入额外的 NodeUnreachable 事件。
	if c.NodeID == "node-a" {
		stopKA()
	} else {
		stopKB()
	}
	deadNode := c.NodeID
	waitFor(t, 4*time.Second, "node unreachable event and stats eviction", func() bool {
		return findNode(t, env, deadNode).Connectivity == domain.NodeUnreachable
	})
	if snap := env.srv.SnapshotStats(); len(snap) != 0 {
		t.Fatalf("expected stats evicted on node unreachable, got %+v", snap)
	}
	heartbeat(t, env, deadNode)
	if findNode(t, env, deadNode).Connectivity != domain.NodeReady {
		t.Fatalf("expected %s recovered to Ready", deadNode)
	}
	if deadNode == "node-a" {
		stopKA = startKeepAlive(t, env, "node-a", 60*time.Millisecond)
	} else {
		stopKB = startKeepAlive(t, env, "node-b", 60*time.Millisecond)
	}

	// 删除超大 Pending 容器并注销 node-a（保留 node-b 续约直至全部事件流与订阅断言结束，避免租约误过期）。
	if _, err := env.cpClient.DeleteContainer(ctx, &apiv1.DeleteContainerReq{ID: unschedResp.Container.ID}); err != nil {
		t.Fatalf("DeleteContainer unsched failed: %v", err)
	}
	stopKA()
	if _, err := env.agentClient.DeregisterNode(ctx, &apiv1.DeregisterNodeReq{NodeID: "node-a"}); err != nil {
		t.Fatalf("DeregisterNode(node-a) failed: %v", err)
	}

	// 核验全部标准事件均已落盘且 Seq 严格递增。
	allResp, err := env.cpClient.ListEvents(ctx, &apiv1.ListEventsReq{Limit: 200})
	if err != nil {
		t.Fatalf("ListEvents all failed: %v", err)
	}
	assertStrictIncreasingSeq(t, allResp.Events)
	wantReasons := []string{
		"NodeRegistered",
		"Created",
		"Scheduled",
		"ScheduleFailed",
		"Started",
		"Stopped",
		"NodeDrained",
		"MigrationTriggered",
		"NodeUncordoned",
		"NodeUnreachable",
		"NodeRecovered",
		"Deleted",
		"NodeDeregistered",
	}
	for _, r := range wantReasons {
		if countEventReason(allResp.Events, "", r) == 0 {
			t.Fatalf("expected event reason %q in history, got %+v", r, allResp.Events)
		}
	}

	// 核验 SinceSeq > 0 流完整无重无漏地覆盖 firstLive 之后的所有事件。
	var sinceReceived []domain.EventRecord
	expectedAfterFirst := 0
	for _, ev := range allResp.Events {
		if ev.Seq > firstLive.Seq {
			expectedAfterFirst++
		}
	}
	waitFor(t, 2*time.Second, "since stream receives all events after firstLive", func() bool {
		for {
			select {
			case ev := <-sinceCh:
				sinceReceived = append(sinceReceived, ev)
			default:
				return len(sinceReceived) >= expectedAfterFirst
			}
		}
	})
	assertStrictIncreasingSeq(t, sinceReceived)
	if len(sinceReceived) != expectedAfterFirst || sinceReceived[0].Seq != firstLive.Seq+1 {
		t.Fatalf("since stream mismatch: got len=%d first=%d want len=%d first=%d",
			len(sinceReceived), sinceReceived[0].Seq, expectedAfterFirst, firstLive.Seq+1)
	}

	// 核验 Limit=2 尾部流在实时衔接期间同样无重复 Seq。
	waitFor(t, 2*time.Second, "tail stream catches up to latest event", func() bool {
		for {
			select {
			case ev := <-tailCh:
				tailReceived = append(tailReceived, ev)
			default:
				return len(tailReceived) > 0 && tailReceived[len(tailReceived)-1].Seq == allResp.Events[len(allResp.Events)-1].Seq
			}
		}
	})
	assertStrictIncreasingSeq(t, tailReceived)

	// 核验 WebUI 订阅辅助方法 SubscribeEvents 同样可用。
	subCh, unsub := env.srv.SubscribeEvents(8)
	defer unsub()
	if _, err := env.cpClient.UncordonNode(ctx, &apiv1.UncordonNodeReq{NodeID: "node-b"}); err != nil {
		t.Fatalf("UncordonNode(node-b) failed: %v", err)
	}
	if _, err := env.cpClient.DrainNode(ctx, &apiv1.DrainNodeReq{NodeID: "node-b"}); err != nil {
		t.Fatalf("DrainNode(node-b) failed: %v", err)
	}
	select {
	case ev := <-subCh:
		if ev.Reason != "NodeDrained" || ev.ResourceID != "node-b" {
			t.Fatalf("unexpected SubscribeEvents record: %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SubscribeEvents notification")
	}

	// 核验 state.wal 与 state.snap 中绝不包含任何 Stats 指标字段或特征值。
	for _, name := range []string{"state.wal", "state.snap"} {
		raw, readErr := os.ReadFile(filepath.Join(dataDir, name))
		if readErr != nil {
			if os.IsNotExist(readErr) {
				continue
			}
			t.Fatalf("read %s failed: %v", name, readErr)
		}
		if bytes.Contains(raw, []byte("cpu_usage_nanos")) || bytes.Contains(raw, []byte("987654321")) {
			t.Fatalf("expected %s to stay clean of stats records", name)
		}
	}
}

// TestControlPlaneStreamEventsSinceSeqWithLimitGapless 回归验证：
// 当 StreamEvents 同时传入 SinceSeq > 0 与较小的 Limit 时，服务端仍必须前向完整回放
// SinceSeq 之后的全部历史事件再无缝切入实时增量，禁止在回放截断点与实时事件之间产生静默 Seq 缺口。
func TestControlPlaneStreamEventsSinceSeqWithLimitGapless(t *testing.T) {
	env := newTestEnv(t, controlplane.Config{
		DataDir:           t.TempDir(),
		Strategy:          domain.StrategyBinPack,
		HeartbeatInterval: 500 * time.Millisecond,
		LeaseTTL:          5 * time.Second,
		ReconcileInterval: 5 * time.Second,
	})
	ctx := context.Background()

	// 生成 9 条确定性历史事件：1 条 NodeRegistered + 4 轮 Drain/Uncordon。
	registerNode(t, env, "node-a", "127.0.0.1:19991", 1000, 1024, 1000, nil)
	for i := 0; i < 4; i++ {
		if _, err := env.cpClient.DrainNode(ctx, &apiv1.DrainNodeReq{NodeID: "node-a"}); err != nil {
			t.Fatalf("DrainNode round %d failed: %v", i, err)
		}
		if _, err := env.cpClient.UncordonNode(ctx, &apiv1.UncordonNodeReq{NodeID: "node-a"}); err != nil {
			t.Fatalf("UncordonNode round %d failed: %v", i, err)
		}
	}

	beforeResp, err := env.cpClient.ListEvents(ctx, &apiv1.ListEventsReq{Limit: 200})
	if err != nil {
		t.Fatalf("ListEvents before stream failed: %v", err)
	}
	if len(beforeResp.Events) != 9 {
		t.Fatalf("expected 9 historical events, got %d (%+v)", len(beforeResp.Events), beforeResp.Events)
	}

	sinceSeq := beforeResp.Events[1].Seq
	streamCtx, streamCancel := context.WithCancel(ctx)
	defer streamCancel()
	stream, err := env.cpClient.StreamEvents(streamCtx, &apiv1.ListEventsReq{
		SinceSeq: sinceSeq,
		Limit:    2,
	})
	if err != nil {
		t.Fatalf("StreamEvents(SinceSeq=%d, Limit=2) failed: %v", sinceSeq, err)
	}
	ch := make(chan domain.EventRecord, 64)
	go func() {
		for {
			ev, recvErr := stream.Recv()
			if recvErr != nil {
				return
			}
			ch <- *ev
		}
	}()

	// 先等待收到至少 2 条回放帧，确保服务端已完成 SubscribeEvents 注册，再产生后续实时事件。
	var got []domain.EventRecord
	waitFor(t, 2*time.Second, "initial replay frames before live writes", func() bool {
		for {
			select {
			case ev := <-ch:
				got = append(got, ev)
			default:
				return len(got) >= 2
			}
		}
	})

	if _, err := env.cpClient.DrainNode(ctx, &apiv1.DrainNodeReq{NodeID: "node-a"}); err != nil {
		t.Fatalf("live DrainNode failed: %v", err)
	}
	if _, err := env.cpClient.UncordonNode(ctx, &apiv1.UncordonNodeReq{NodeID: "node-a"}); err != nil {
		t.Fatalf("live UncordonNode failed: %v", err)
	}

	afterResp, err := env.cpClient.ListEvents(ctx, &apiv1.ListEventsReq{Limit: 200})
	if err != nil {
		t.Fatalf("ListEvents after live writes failed: %v", err)
	}
	var wantSeqs []uint64
	for _, ev := range afterResp.Events {
		if ev.Seq > sinceSeq {
			wantSeqs = append(wantSeqs, ev.Seq)
		}
	}
	lastWantSeq := wantSeqs[len(wantSeqs)-1]

	waitFor(t, 2*time.Second, "stream reaches latest live event", func() bool {
		for {
			select {
			case ev := <-ch:
				got = append(got, ev)
			default:
				return len(got) > 0 && got[len(got)-1].Seq >= lastWantSeq
			}
		}
	})

	assertStrictIncreasingSeq(t, got)
	gotSeqs := make([]uint64, len(got))
	for i, ev := range got {
		gotSeqs[i] = ev.Seq
	}
	if len(gotSeqs) != len(wantSeqs) {
		t.Fatalf("StreamEvents(SinceSeq=%d, Limit=2) created sequence gap/mismatch: got %v want %v",
			sinceSeq, gotSeqs, wantSeqs)
	}
	for i := range wantSeqs {
		if gotSeqs[i] != wantSeqs[i] {
			t.Fatalf("StreamEvents(SinceSeq=%d, Limit=2) seq mismatch at %d: got %v want %v",
				sinceSeq, i, gotSeqs, wantSeqs)
		}
	}
}

type trackingExecProxy struct {
	targetAddr  string
	execStarted chan struct{}
	execExited  chan struct{}
	mu          sync.Mutex
	calls       int
}

func (p *trackingExecProxy) dial(ctx context.Context) (*grpc.ClientConn, apiv1.NodeAgentServiceClient, error) {
	conn, err := apiv1.Dial(ctx, p.targetAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, nil, err
	}
	return conn, apiv1.NewNodeAgentServiceClient(conn), nil
}

func (p *trackingExecProxy) DispatchContainer(ctx context.Context, req *apiv1.DispatchReq) (*apiv1.AckResp, error) {
	conn, c, err := p.dial(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return c.DispatchContainer(ctx, req)
}

func (p *trackingExecProxy) StopContainer(ctx context.Context, req *apiv1.StopReq) (*apiv1.AckResp, error) {
	conn, c, err := p.dial(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return c.StopContainer(ctx, req)
}

func (p *trackingExecProxy) StreamLogs(req *apiv1.StreamLogsReq, stream apiv1.NodeAgentService_StreamLogsServer) error {
	conn, c, err := p.dial(stream.Context())
	if err != nil {
		return err
	}
	defer conn.Close()
	up, err := c.StreamLogs(stream.Context(), req)
	if err != nil {
		return err
	}
	for {
		entry, recvErr := up.Recv()
		if recvErr == io.EOF {
			return nil
		}
		if recvErr != nil {
			return recvErr
		}
		if sendErr := stream.Send(entry); sendErr != nil {
			return sendErr
		}
	}
}

func (p *trackingExecProxy) GetStats(ctx context.Context, req *apiv1.GetStatsReq) (*apiv1.GetStatsResp, error) {
	conn, c, err := p.dial(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	return c.GetStats(ctx, req)
}

func (p *trackingExecProxy) Exec(stream apiv1.NodeAgentService_ExecServer) error {
	p.mu.Lock()
	p.calls++
	idx := p.calls
	p.mu.Unlock()
	if idx == 3 {
		// 第 3 次 Exec 为客户端提前断连用例，用于确定性观测 Agent 侧流是否迅速回收退出。
		close(p.execStarted)
		defer close(p.execExited)
	}
	proxyCtx, cancel := context.WithCancel(stream.Context())
	defer cancel()
	conn, c, err := p.dial(proxyCtx)
	if err != nil {
		return err
	}
	defer conn.Close()
	up, err := c.Exec(proxyCtx)
	if err != nil {
		return err
	}
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	if err := up.Send(first); err != nil {
		return err
	}
	if first.CloseStdin {
		_ = up.CloseSend()
	} else {
		go func() {
			for {
				fr, rerr := stream.Recv()
				if rerr == io.EOF {
					_ = up.CloseSend()
					return
				}
				if rerr != nil {
					cancel()
					return
				}
				if serr := up.Send(fr); serr != nil {
					return
				}
			}
		}()
	}
	for {
		fr, rerr := up.Recv()
		if rerr == io.EOF {
			return nil
		}
		if rerr != nil {
			return rerr
		}
		if serr := stream.Send(fr); serr != nil {
			cancel()
			return serr
		}
	}
}

// TestControlPlaneExecProxyAndDisconnect 端到端串联 ControlPlane -> NodeAgent(ProcDriver)，
// 验证双向 ExecContainer 的 stdin/stdout 往返、stderr 与退出码透传、未调度/非运行前置校验，
// 以及客户端提前断开时控制面与节点侧 Exec 均能立即干净退出。
func TestControlPlaneExecProxyAndDisconnect(t *testing.T) {
	cpLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen cp tcp failed: %v", err)
	}
	srv, err := controlplane.New(controlplane.Config{
		DataDir:           t.TempDir(),
		Strategy:          domain.StrategyBinPack,
		HeartbeatInterval: 50 * time.Millisecond,
		LeaseTTL:          5 * time.Second,
		ReconcileInterval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("controlplane.New failed: %v", err)
	}
	defer srv.Stop()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cpDone := make(chan error, 1)
	go func() {
		cpDone <- srv.ServeListener(ctx, cpLis)
	}()
	defer func() {
		cancel()
		select {
		case <-cpDone:
		case <-time.After(3 * time.Second):
			t.Errorf("controlplane ServeListener did not exit in time")
		}
	}()

	drv, err := proc.NewDriver(t.TempDir(), runtime.NewPortAllocator(21000, 21050, true))
	if err != nil {
		t.Fatalf("proc.NewDriver failed: %v", err)
	}
	// 通过前置代理监听 agentLis 转发至真实 Agent 的 internalAgentLis，
	// 在不侵入 internal/agent 的前提下精确观测提前断连时上游 Exec 回收时机。
	agentLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen agent proxy tcp failed: %v", err)
	}
	internalAgentLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen internal agent tcp failed: %v", err)
	}
	agWithAddr, err := agent.New(agent.Config{
		NodeID:         "node-proc",
		MasterAddr:     cpLis.Addr().String(),
		AdvertiseAddr:  agentLis.Addr().String(),
		Capacity:       domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 1000},
		PortRangeStart: 21000,
		PortRangeEnd:   21050,
	}, drv)
	if err != nil {
		t.Fatalf("agent.New with advertise failed: %v", err)
	}
	internalAgentGS := apiv1.NewServer()
	agWithAddr.RegisterOnGRPC(internalAgentGS)
	go func() { _ = internalAgentGS.Serve(internalAgentLis) }()
	defer internalAgentGS.Stop()

	tracker := &trackingExecProxy{
		targetAddr:  internalAgentLis.Addr().String(),
		execStarted: make(chan struct{}),
		execExited:  make(chan struct{}),
	}
	agentGS := apiv1.NewServer()
	apiv1.RegisterNodeAgentServiceServer(agentGS, tracker)
	go func() { _ = agentGS.Serve(agentLis) }()
	defer agentGS.Stop()

	agCtx, agCancel := context.WithCancel(ctx)
	agDone := make(chan error, 1)
	go func() {
		agDone <- agWithAddr.Run(agCtx)
	}()
	defer func() {
		agCancel()
		select {
		case <-agDone:
		case <-time.After(3 * time.Second):
			t.Errorf("agent.Run did not exit in time")
		}
	}()

	cpConn, err := apiv1.Dial(ctx, cpLis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial controlplane failed: %v", err)
	}
	defer cpConn.Close()
	cpClient := apiv1.NewControlPlaneServiceClient(cpConn)

	waitFor(t, 3*time.Second, "node-proc registered", func() bool {
		resp, listErr := cpClient.ListNodes(ctx, &apiv1.ListNodesReq{})
		if listErr != nil {
			return false
		}
		for _, n := range resp.Nodes {
			if n.ID == "node-proc" && n.Connectivity == domain.NodeReady {
				return true
			}
		}
		return false
	})

	// 1. 首帧缺失 Init 必须返回 InvalidArgument。
	badStream, err := cpClient.ExecContainer(ctx)
	if err != nil {
		t.Fatalf("ExecContainer open failed: %v", err)
	}
	if sendErr := badStream.Send(&apiv1.ExecFrame{Stream: "stdin", Data: []byte("no init")}); sendErr != nil {
		t.Fatalf("send bad frame failed: %v", sendErr)
	}
	_, err = badStream.Recv()
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument on missing Init, got %v", err)
	}

	// 2. 不存在容器 -> NotFound；未调度 Pending 容器 -> FailedPrecondition。
	missingStream, err := cpClient.ExecContainer(ctx)
	if err != nil {
		t.Fatalf("ExecContainer missing open failed: %v", err)
	}
	_ = missingStream.Send(&apiv1.ExecFrame{Init: &apiv1.ExecInit{ContainerID: "ctr-missing", Command: []string{"/bin/sh"}}})
	_, err = missingStream.Recv()
	if status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound on missing container, got %v", err)
	}

	pendingResp, err := cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "exec-pending",
		Spec: domain.ContainerSpec{
			Image:     "proc:sh",
			Command:   []string{"/bin/sh", "-c", "sleep 30"},
			Resources: domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 128, DiskMB: 10},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer pending failed: %v", err)
	}
	pendExec, err := cpClient.ExecContainer(ctx)
	if err != nil {
		t.Fatalf("ExecContainer pending open failed: %v", err)
	}
	_ = pendExec.Send(&apiv1.ExecFrame{Init: &apiv1.ExecInit{ContainerID: pendingResp.Container.ID, Command: []string{"/bin/sh"}}})
	_, err = pendExec.Recv()
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition on pending container, got %v", err)
	}

	// 3. 启动真实 ProcDriver 容器，先验证非 Running（Stopped）不可 Exec，再验证运行态 Exec 往返。
	cResp, err := cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "exec-live",
		Spec: domain.ContainerSpec{
			Image:     "proc:sh",
			Command:   []string{"/bin/sh", "-c", "sleep 30"},
			Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 10},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer live failed: %v", err)
	}
	ctrID := cResp.Container.ID
	waitFor(t, 4*time.Second, "exec-live running on controlplane", func() bool {
		resp, getErr := cpClient.GetContainer(ctx, &apiv1.GetContainerReq{ID: ctrID})
		return getErr == nil && resp.Container.ActualState == domain.ActualRunning
	})

	// Exec #1: cat 双向 stdin/stdout 往返 + 退出码 0。
	ex1, err := cpClient.ExecContainer(ctx)
	if err != nil {
		t.Fatalf("ExecContainer #1 failed: %v", err)
	}
	if err := ex1.Send(&apiv1.ExecFrame{Init: &apiv1.ExecInit{
		ContainerID: ctrID,
		Command:     []string{"/bin/sh", "-c", "cat"},
	}}); err != nil {
		t.Fatalf("send init #1 failed: %v", err)
	}
	if err := ex1.Send(&apiv1.ExecFrame{Stream: "stdin", Data: []byte("hello-proxy\n")}); err != nil {
		t.Fatalf("send stdin #1 failed: %v", err)
	}
	if err := ex1.CloseSend(); err != nil {
		t.Fatalf("CloseSend #1 failed: %v", err)
	}
	var stdoutBuf bytes.Buffer
	var gotExit bool
	var exitCode int32 = -1
	for {
		fr, recvErr := ex1.Recv()
		if recvErr == io.EOF {
			break
		}
		if recvErr != nil {
			t.Fatalf("ExecContainer #1 Recv failed: %v", recvErr)
		}
		if fr.Stream == "stdout" {
			stdoutBuf.Write(fr.Data)
		}
		if fr.Exited {
			gotExit = true
			exitCode = fr.ExitCode
		}
	}
	if !gotExit || exitCode != 0 || stdoutBuf.String() != "hello-proxy\n" {
		t.Fatalf("unexpected Exec #1 result: exited=%v code=%d stdout=%q", gotExit, exitCode, stdoutBuf.String())
	}

	// Exec #2: 验证 stderr 与非零退出码 42 透传。
	ex2, err := cpClient.ExecContainer(ctx)
	if err != nil {
		t.Fatalf("ExecContainer #2 failed: %v", err)
	}
	if err := ex2.Send(&apiv1.ExecFrame{
		Init: &apiv1.ExecInit{
			ContainerID: ctrID,
			Command:     []string{"/bin/sh", "-c", "echo boom >&2; exit 42"},
		},
		CloseStdin: true,
	}); err != nil {
		t.Fatalf("send init #2 failed: %v", err)
	}
	var stderrBuf bytes.Buffer
	gotExit = false
	exitCode = -1
	for {
		fr, recvErr := ex2.Recv()
		if recvErr == io.EOF {
			break
		}
		if recvErr != nil {
			t.Fatalf("ExecContainer #2 Recv failed: %v", recvErr)
		}
		if fr.Stream == "stderr" {
			stderrBuf.Write(fr.Data)
		}
		if fr.Exited {
			gotExit = true
			exitCode = fr.ExitCode
		}
	}
	if !gotExit || exitCode != 42 || !strings.Contains(stderrBuf.String(), "boom") {
		t.Fatalf("unexpected Exec #2 result: exited=%v code=%d stderr=%q", gotExit, exitCode, stderrBuf.String())
	}

	// Exec #3: 客户端提前断连取消，验证节点侧 Exec 立即被取消退出不悬挂。
	discCtx, discCancel := context.WithCancel(ctx)
	ex3, err := cpClient.ExecContainer(discCtx)
	if err != nil {
		discCancel()
		t.Fatalf("ExecContainer #3 failed: %v", err)
	}
	if err := ex3.Send(&apiv1.ExecFrame{Init: &apiv1.ExecInit{
		ContainerID: ctrID,
		Command:     []string{"/bin/sh", "-c", "echo ready; sleep 30"},
	}}); err != nil {
		discCancel()
		t.Fatalf("send init #3 failed: %v", err)
	}
	select {
	case <-tracker.execStarted:
	case <-time.After(2 * time.Second):
		discCancel()
		t.Fatal("timed out waiting for Exec #3 to reach agent")
	}
	firstFrame, err := ex3.Recv()
	if err != nil || !strings.Contains(string(firstFrame.Data), "ready") {
		discCancel()
		t.Fatalf("expected ready stdout frame from Exec #3, got frame=%+v err=%v", firstFrame, err)
	}
	discCancel()
	select {
	case <-tracker.execExited:
	case <-time.After(2 * time.Second):
		t.Fatal("agent Exec #3 did not terminate promptly after client disconnect")
	}
}

// TestControlPlaneStandaloneClusterStatus 验证未启用 Raft 时 GetClusterStatus 与 RaftStatus 返回单机 leader 摘要。
func TestControlPlaneStandaloneClusterStatus(t *testing.T) {
	env := newTestEnv(t, controlplane.Config{Strategy: domain.StrategyBinPack})
	st, err := env.cpClient.GetClusterStatus(context.Background(), &apiv1.ClusterStatusReq{})
	if err != nil {
		t.Fatalf("GetClusterStatus failed: %v", err)
	}
	if st.NodeID != "standalone" || st.Role != string(raft.RoleLeader) || st.LeaderID != "standalone" || st.Term != 0 {
		t.Fatalf("unexpected standalone cluster status: %+v", st)
	}
}

// TestVolumeContainerNodePinningAcrossFailoverDrainAndStart 验证带卷容器在 Drain 驱逐、节点租约超时失联、
// 及 Stopped 状态调用 StartContainer 停泊回 Pending 时始终保留 PinnedNodeID，绝不漂移到健康备节点 node-b，
// 并在原节点 node-a 恢复后以递增的 PlacementEpoch 回到 node-a。
func TestVolumeContainerNodePinningAcrossFailoverDrainAndStart(t *testing.T) {
	env := newTestEnv(t, controlplane.Config{
		Strategy: domain.StrategyBinPack,
		// 放宽 LeaseTTL 至 600ms，防止高并发 -race 与 WAL fsync 负载下场景 1 尚未完成就误触发 node-a 失联。
		HeartbeatInterval: 80 * time.Millisecond,
		LeaseTTL:          600 * time.Millisecond,
		ReconcileInterval: 40 * time.Millisecond,
	})
	ctx := context.Background()

	// node-a 与 node-b 资源相同，BinPack 同分按字典序优先落点 node-a。
	registerNode(t, env, "node-a", "127.0.0.1:29991", 4000, 4096, 4096, nil)
	registerNode(t, env, "node-b", "127.0.0.1:29992", 4000, 4096, 4096, nil)

	created, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		IdempotencyKey: "k-pin-vol",
		Name:           "stateful",
		Spec: domain.ContainerSpec{
			Image:     "busybox:latest",
			Resources: domain.ResourceSpec{CPUMillis: 500, MemoryMB: 256, DiskMB: 256},
			Volumes: []domain.VolumeMount{
				{Type: domain.VolumeTypeVolume, Name: "app-data", Target: "/var/lib/app"},
			},
			RestartPolicy: domain.RestartOnFailure,
			MaxRestarts:   3,
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer failed: %v", err)
	}
	ctr := created.Container
	if ctr.NodeID != "node-a" || ctr.PinnedNodeID != "node-a" {
		t.Fatalf("expected initial placement and pin on node-a, got node=%q pinned=%q", ctr.NodeID, ctr.PinnedNodeID)
	}
	epoch1 := ctr.PlacementEpoch
	// 上报 Running 并保持双节点心跳存活。
	heartbeat(t, env, "node-a", apiv1.ContainerStatusReport{
		ContainerID: ctr.ID, Epoch: epoch1, ActualState: domain.ActualRunning, Pid: 101,
	})

	// 场景 1：DrainNode(evict=true) 释放回 Pending，不得迁移至健康 node-b。
	if _, err := env.cpClient.DrainNode(ctx, &apiv1.DrainNodeReq{NodeID: "node-a", Evict: true}); err != nil {
		t.Fatalf("DrainNode(node-a) failed: %v", err)
	}
	getCtr := func() domain.ContainerRecord {
		t.Helper()
		resp, err := env.cpClient.GetContainer(ctx, &apiv1.GetContainerReq{ID: ctr.ID})
		if err != nil {
			t.Fatalf("GetContainer failed: %v", err)
		}
		return resp.Container
	}
	afterDrain := getCtr()
	if afterDrain.ActualState != domain.ActualPending || afterDrain.NodeID != "" || afterDrain.PinnedNodeID != "node-a" {
		t.Fatalf("expected Pending with empty NodeID and PinnedNodeID=node-a after drain, got %+v", afterDrain)
	}
	if afterDrain.StatusMessage != "pinned node node-a unavailable" {
		t.Fatalf("expected pinned unavailable message after drain, got %q", afterDrain.StatusMessage)
	}
	// 等待多轮对账周期，同时维持双节点心跳，确认 node-a 处于 Ready+Draining 时容器绝不漂移至 node-b。
	for i := 0; i < 4; i++ {
		heartbeat(t, env, "node-a")
		heartbeat(t, env, "node-b")
		time.Sleep(50 * time.Millisecond)
	}
	stillPending := getCtr()
	if stillPending.ActualState != domain.ActualPending || stillPending.NodeID != "" || stillPending.PinnedNodeID != "node-a" {
		t.Fatalf("container migrated while node-a draining: %+v", stillPending)
	}

	// UncordonNode(node-a) 应重新调度回 node-a 并递增 PlacementEpoch。
	heartbeat(t, env, "node-a")
	if _, err := env.cpClient.UncordonNode(ctx, &apiv1.UncordonNodeReq{NodeID: "node-a"}); err != nil {
		t.Fatalf("UncordonNode(node-a) failed: %v", err)
	}
	afterUncordon := getCtr()
	if afterUncordon.NodeID != "node-a" || afterUncordon.PinnedNodeID != "node-a" || afterUncordon.PlacementEpoch <= epoch1 {
		t.Fatalf("expected reschedule back to node-a with epoch > %d, got %+v", epoch1, afterUncordon)
	}
	epoch2 := afterUncordon.PlacementEpoch
	heartbeat(t, env, "node-a", apiv1.ContainerStatusReport{
		ContainerID: ctr.ID, Epoch: epoch2, ActualState: domain.ActualRunning, Pid: 102,
	})

	// 场景 2：node-a 租约过期进入 NodeUnreachable，容器释放回 Pending 且不得漂移到健康 node-b。
	// 进入场景 2 前先刷新一次 node-a 心跳，确保租约从干净起点开始计时。
	heartbeat(t, env, "node-a")
	keepB := make(chan struct{})
	bDone := make(chan struct{})
	go func() {
		defer close(bDone)
		ticker := time.NewTicker(40 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-keepB:
				return
			case <-ticker.C:
				_, _ = env.agentClient.Heartbeat(context.Background(), &apiv1.HeartbeatReq{NodeID: "node-b"})
			}
		}
	}()
	defer func() {
		close(keepB)
		<-bDone
	}()

	// 显式等待对账器完成 node-a 失联释放并写入 pinned unavailable 原因，消除固定 Sleep 与对账周期的竞态。
	waitFor(t, 3*time.Second, "node-a marked unreachable and container parked Pending with pinned unavailable reason", func() bool {
		n := findNode(t, env, "node-a")
		c := getCtr()
		return n.Connectivity == domain.NodeUnreachable &&
			c.ActualState == domain.ActualPending &&
			c.NodeID == "" &&
			c.PinnedNodeID == "node-a" &&
			c.StatusMessage == "pinned node node-a unavailable"
	})
	// 再观察 120ms（覆盖多轮对账周期），确认仍停泊 Pending 未飘移到健康 node-b。
	time.Sleep(120 * time.Millisecond)
	afterExpiry := getCtr()
	if afterExpiry.ActualState != domain.ActualPending || afterExpiry.NodeID != "" || afterExpiry.PinnedNodeID != "node-a" {
		t.Fatalf("container migrated to %q while node-a unreachable: %+v", afterExpiry.NodeID, afterExpiry)
	}
	if afterExpiry.StatusMessage != "pinned node node-a unavailable" {
		t.Fatalf("expected pinned unavailable message after lease expiry, got %q", afterExpiry.StatusMessage)
	}

	// node-a 恢复心跳后，对账器应将其重新调度回 node-a 并递增 PlacementEpoch。
	heartbeat(t, env, "node-a")
	waitFor(t, 3*time.Second, "container rescheduled back to node-a after heartbeat recovery", func() bool {
		c := getCtr()
		return c.ActualState == domain.ActualScheduled && c.NodeID == "node-a" && c.PlacementEpoch > epoch2
	})
	epoch3 := getCtr().PlacementEpoch

	// 场景 3：容器处于 Stopped 时排空 node-a，再调用 StartContainer 停泊回 Pending 仍须保留 PinnedNodeID 与 unavailable 原因。
	if _, err := env.cpClient.StopContainer(ctx, &apiv1.StopContainerReq{ID: ctr.ID}); err != nil {
		t.Fatalf("StopContainer failed: %v", err)
	}
	heartbeat(t, env, "node-a", apiv1.ContainerStatusReport{
		ContainerID: ctr.ID, Epoch: epoch3, ActualState: domain.ActualStopped, ExitCode: 0,
	})
	if _, err := env.cpClient.DrainNode(ctx, &apiv1.DrainNodeReq{NodeID: "node-a", Evict: false}); err != nil {
		t.Fatalf("DrainNode(node-a, evict=false) failed: %v", err)
	}
	startResp, err := env.cpClient.StartContainer(ctx, &apiv1.StartContainerReq{ID: ctr.ID})
	if err != nil {
		t.Fatalf("StartContainer failed: %v", err)
	}
	if startResp.Container.ActualState != domain.ActualPending ||
		startResp.Container.NodeID != "" ||
		startResp.Container.PinnedNodeID != "node-a" ||
		startResp.Container.StatusMessage != "pinned node node-a unavailable" {
		t.Fatalf("unexpected parked container on StartContainer with unavailable pinned node: %+v", startResp.Container)
	}
	heartbeat(t, env, "node-a")
	if _, err := env.cpClient.UncordonNode(ctx, &apiv1.UncordonNodeReq{NodeID: "node-a"}); err != nil {
		t.Fatalf("UncordonNode(node-a) final failed: %v", err)
	}
	afterFinal := getCtr()
	if afterFinal.NodeID != "node-a" || afterFinal.PinnedNodeID != "node-a" || afterFinal.PlacementEpoch <= epoch3 {
		t.Fatalf("expected final reschedule back to node-a with epoch > %d, got %+v", epoch3, afterFinal)
	}
}

// TestSetNodeTaintsPreservedAcrossHeartbeatAndRegisterNode 验证 SetNodeTaints 原子增删污点，
// 且后续节点 Heartbeat 与断线重连 RegisterNode 均完整保留持久化污点（含离线重注册）。
func TestSetNodeTaintsPreservedAcrossHeartbeatAndRegisterNode(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, controlplane.Config{ReconcileInterval: time.Hour, LeaseTTL: 30 * time.Second})
	registerNode(t, env, "node-t", "127.0.0.1:0", 2000, 2048, 2048, map[string]string{"zone": "a"})

	// 添加两个污点并验证幂等更新。
	resp, err := env.cpClient.SetNodeTaints(ctx, &apiv1.SetNodeTaintsReq{
		NodeID: "node-t",
		Upsert: []domain.Taint{
			{Key: "gpu", Value: "true", Effect: domain.TaintEffectNoSchedule},
			{Key: "maint", Value: "1", Effect: domain.TaintEffectNoExecute},
		},
	})
	if err != nil {
		t.Fatalf("SetNodeTaints add failed: %v", err)
	}
	if len(resp.Node.Taints) != 2 {
		t.Fatalf("expected 2 taints, got %+v", resp.Node.Taints)
	}

	// 校验 ExpectedVersion 不匹配时拒绝覆盖。
	if _, err := env.cpClient.SetNodeTaints(ctx, &apiv1.SetNodeTaintsReq{
		NodeID:          "node-t",
		Remove:          []domain.Taint{{Key: "gpu"}},
		ExpectedVersion: resp.Node.Version - 1,
	}); status.Code(err) != codes.Aborted {
		t.Fatalf("expected Aborted for stale ExpectedVersion, got %v", err)
	}

	// 精确删除 (maint, NoExecute) 并覆盖 gpu=nvidia。
	resp2, err := env.cpClient.SetNodeTaints(ctx, &apiv1.SetNodeTaintsReq{
		NodeID: "node-t",
		Remove: []domain.Taint{{Key: "maint", Effect: domain.TaintEffectNoExecute}},
		Upsert: []domain.Taint{{Key: "gpu", Value: "nvidia", Effect: domain.TaintEffectNoSchedule}},
	})
	if err != nil {
		t.Fatalf("SetNodeTaints update failed: %v", err)
	}
	if len(resp2.Node.Taints) != 1 || resp2.Node.Taints[0].Key != "gpu" || resp2.Node.Taints[0].Value != "nvidia" {
		t.Fatalf("unexpected taints after remove+upsert: %+v", resp2.Node.Taints)
	}

	// 心跳与重连 RegisterNode（含 DeregisterNode 后重注册）均须保留污点。
	heartbeat(t, env, "node-t")
	if got := findNode(t, env, "node-t"); len(got.Taints) != 1 || got.Taints[0].Value != "nvidia" {
		t.Fatalf("heartbeat wiped node taints: %+v", got.Taints)
	}
	registerNode(t, env, "node-t", "127.0.0.1:1234", 2000, 2048, 2048, map[string]string{"zone": "b"})
	if got := findNode(t, env, "node-t"); len(got.Taints) != 1 || got.Taints[0].Value != "nvidia" || got.Labels["zone"] != "b" {
		t.Fatalf("RegisterNode reconnect wiped node taints: %+v", got)
	}
	if _, err := env.agentClient.DeregisterNode(ctx, &apiv1.DeregisterNodeReq{NodeID: "node-t"}); err != nil {
		t.Fatalf("DeregisterNode failed: %v", err)
	}
	registerNode(t, env, "node-t", "127.0.0.1:1234", 2000, 2048, 2048, map[string]string{"zone": "c"})
	if got := findNode(t, env, "node-t"); len(got.Taints) != 1 || got.Taints[0].Value != "nvidia" {
		t.Fatalf("RegisterNode from offline wiped node taints: %+v", got)
	}
}

// TestDeploymentPauseResumeScaleAndCascadeDelete 验证 Scale 不递增 Revision、Pause 冻结变更、
// CreateContainer 拒绝保留前缀 "dep:"、DeleteDeployment 级联清理完毕后允许同名重建及 WebUI 只读快照。
func TestDeploymentPauseResumeScaleAndCascadeDelete(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, controlplane.Config{ReconcileInterval: 30 * time.Millisecond, LeaseTTL: 30 * time.Second})

	// 单容器 CreateContainer 禁止使用保留幂等前缀 "dep:"。
	if _, err := env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		IdempotencyKey: "dep:forbidden",
		Name:           "bad-prefix",
		Spec: domain.ContainerSpec{
			Image:     "busybox:1",
			Command:   []string{"sleep", "5"},
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
		},
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for reserved dep: IdempotencyKey, got %v", err)
	}

	registerNode(t, env, "n-1", "127.0.0.1:0", 4000, 4096, 4096, nil)
	registerNode(t, env, "n-2", "127.0.0.1:0", 4000, 4096, 4096, nil)

	createResp, err := env.cpClient.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		IdempotencyKey: "svc-key",
		Name:           "svc",
		Replicas:       2,
		Strategy:       domain.DeploymentStrategy{Type: domain.StrategyRollingUpdate},
		Template: domain.ContainerSpec{
			Image:     "svc:v1",
			Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 128},
		},
	})
	if err != nil {
		t.Fatalf("CreateDeployment failed: %v", err)
	}
	dep := createResp.Deployment

	waitFor(t, 3*time.Second, "2 initial replicas scheduled", func() bool {
		if len(env.srv.SnapshotDeployments()) != 1 {
			return false
		}
		cs := listDeploymentContainers(t, env, dep.ID)
		if len(cs) != 2 {
			return false
		}
		// 必须同时等待 NodeID 绑定完成，避免落在 CreateContainer 与 ScheduleOne 之间的瞬态窗口。
		for _, c := range cs {
			if c.NodeID == "" {
				return false
			}
		}
		return true
	})
	initial := listDeploymentContainers(t, env, dep.ID)
	for _, c := range initial {
		heartbeat(t, env, c.NodeID, apiv1.ContainerStatusReport{
			ContainerID: c.ID, Epoch: c.PlacementEpoch, ActualState: domain.ActualRunning, Ready: true,
		})
	}

	// Scale 到 3 不应递增 CurrentRevision，且不替换已有健康副本。
	scaled, err := env.cpClient.ScaleDeployment(ctx, &apiv1.ScaleDeploymentReq{ID: dep.Name, Replicas: 3})
	if err != nil {
		t.Fatalf("ScaleDeployment up failed: %v", err)
	}
	if scaled.Deployment.CurrentRevision != 1 || scaled.Deployment.Replicas != 3 {
		t.Fatalf("expected Scale not to bump CurrentRevision, got %+v", scaled.Deployment)
	}
	waitFor(t, 3*time.Second, "scaled to 3 replicas", func() bool {
		return len(listDeploymentContainers(t, env, dep.ID)) == 3
	})
	for _, c := range initial {
		if _, err := env.cpClient.GetContainer(ctx, &apiv1.GetContainerReq{ID: c.ID}); err != nil {
			t.Fatalf("expected healthy replica %s preserved after scale, got %v", c.ID, err)
		}
	}

	// Pause 后更新模板不得触发新副本创建或旧副本淘汰。
	if _, err := env.cpClient.PauseDeployment(ctx, &apiv1.PauseDeploymentReq{ID: dep.ID}); err != nil {
		t.Fatalf("PauseDeployment failed: %v", err)
	}
	if _, err := env.cpClient.UpdateDeployment(ctx, &apiv1.UpdateDeploymentReq{
		ID: dep.ID,
		Template: domain.ContainerSpec{
			Image:     "svc:v2",
			Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 128},
		},
	}); err != nil {
		t.Fatalf("UpdateDeployment while paused failed: %v", err)
	}
	time.Sleep(150 * time.Millisecond)
	for _, c := range listDeploymentContainers(t, env, dep.ID) {
		if c.Spec.Image != "svc:v1" {
			t.Fatalf("expected paused deployment to freeze rollout, found %+v", c)
		}
	}

	// Resume 后开始滚动更新。
	if _, err := env.cpClient.ResumeDeployment(ctx, &apiv1.ResumeDeploymentReq{ID: dep.ID}); err != nil {
		t.Fatalf("ResumeDeployment failed: %v", err)
	}
	waitFor(t, 3*time.Second, "rollout creates v2 replica after resume", func() bool {
		for _, c := range listDeploymentContainers(t, env, dep.ID) {
			if c.Spec.Image == "svc:v2" {
				return true
			}
		}
		return false
	})

	// DeleteDeployment 设置 Deleting=true，未收到节点清理确认前不得提前移除主记录。
	delResp, err := env.cpClient.DeleteDeployment(ctx, &apiv1.DeleteDeploymentReq{ID: dep.ID})
	if err != nil {
		t.Fatalf("DeleteDeployment failed: %v", err)
	}
	if !delResp.Deployment.Deleting {
		t.Fatalf("expected Deleting=true, got %+v", delResp.Deployment)
	}
	waitFor(t, 3*time.Second, "managed containers marked DesiredDeleted", func() bool {
		cs := listDeploymentContainers(t, env, dep.ID)
		if len(cs) == 0 {
			return false
		}
		for _, c := range cs {
			if c.DesiredState != domain.DesiredDeleted {
				return false
			}
		}
		return true
	})
	if _, err := env.cpClient.GetDeployment(ctx, &apiv1.GetDeploymentReq{ID: dep.ID}); err != nil {
		t.Fatalf("expected Deployment record kept until containers finalized, got %v", err)
	}

	// 心跳上报空容器清单确认节点全部清理完成，Deployment 记录随后应被自动清除。
	heartbeat(t, env, "n-1")
	heartbeat(t, env, "n-2")
	waitFor(t, 3*time.Second, "deployment removed after cascade delete", func() bool {
		_, err := env.cpClient.GetDeployment(ctx, &apiv1.GetDeploymentReq{ID: dep.ID})
		return status.Code(err) == codes.NotFound
	})

	// 级联删除完成后允许复用相同 Name（换新 IdempotencyKey）重建。
	recreate, err := env.cpClient.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		IdempotencyKey: "svc-key-2",
		Name:           "svc",
		Replicas:       1,
		Strategy:       domain.DeploymentStrategy{Type: domain.StrategyRollingUpdate},
		Template: domain.ContainerSpec{
			Image:     "svc:v3",
			Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 128},
		},
	})
	if err != nil {
		t.Fatalf("expected recreate with same Name to succeed after delete, got %v", err)
	}
	if recreate.Deployment.ID == dep.ID {
		t.Fatalf("expected new Deployment ID on recreate, got %s", recreate.Deployment.ID)
	}
}

// TestConcurrentCreateContainerAndDeploymentAntiAffinitySerialized 验证并发单容器 CreateContainer
// 与 Deployment 对账在 schedMu + StateEngine 双保险下绝不违反同节点反亲和（Review Focus #3）。
func TestConcurrentCreateContainerAndDeploymentAntiAffinitySerialized(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, controlplane.Config{ReconcileInterval: 20 * time.Millisecond, LeaseTTL: 30 * time.Second})

	const numNodes = 6
	for i := 0; i < numNodes; i++ {
		registerNode(t, env, "aa-"+string(rune('a'+i)), "127.0.0.1:0", 4000, 4096, 4096, nil)
	}

	aaSpec := func(img string) domain.ContainerSpec {
		return domain.ContainerSpec{
			Image:     img,
			Command:   []string{"sleep", "60"},
			Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 128},
			Labels:    map[string]string{"app": "exclusive"},
			Affinity: &domain.AffinitySpec{
				ContainerAntiAffinity: &domain.ContainerAffinityRule{
					RequiredDuringScheduling: []domain.ContainerAffinityTerm{{
						TopologyKey: "node",
						LabelSelector: domain.LabelSelector{
							MatchLabels: map[string]string{"app": "exclusive"},
						},
					}},
				},
			},
		}
	}

	var wg sync.WaitGroup
	wg.Add(1)
	var depErr error
	go func() {
		defer wg.Done()
		_, depErr = env.cpClient.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
			Name:     "exclusive-dep",
			Replicas: 4,
			Strategy: domain.DeploymentStrategy{Type: domain.StrategyRollingUpdate},
			Template: aaSpec("app:dep"),
		})
	}()

	for i := 0; i < 4; i++ {
		wg.Add(1)
		idx := i
		go func() {
			defer wg.Done()
			_, _ = env.cpClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
				Name: "solo-" + string(rune('0'+idx)),
				Spec: aaSpec("app:solo"),
			})
		}()
	}
	wg.Wait()
	if depErr != nil {
		t.Fatalf("CreateDeployment failed: %v", depErr)
	}

	waitFor(t, 3*time.Second, "all 6 nodes occupied with unique exclusive containers", func() bool {
		resp, err := env.cpClient.ListContainers(ctx, &apiv1.ListContainersReq{})
		if err != nil {
			return false
		}
		assigned := 0
		for _, c := range resp.Containers {
			if c.NodeID != "" {
				assigned++
			}
		}
		return assigned == numNodes
	})

	resp, err := env.cpClient.ListContainers(ctx, &apiv1.ListContainersReq{})
	if err != nil {
		t.Fatalf("ListContainers failed: %v", err)
	}
	nodeOwners := make(map[string]string)
	for _, c := range resp.Containers {
		if c.NodeID == "" {
			continue
		}
		if prev, dup := nodeOwners[c.NodeID]; dup {
			t.Fatalf("anti-affinity double-placement on node %s: %s and %s", c.NodeID, prev, c.ID)
		}
		nodeOwners[c.NodeID] = c.ID
	}
	if len(nodeOwners) != numNodes {
		t.Fatalf("expected %d distinct occupied nodes, got %d", numNodes, len(nodeOwners))
	}
}

func listDeploymentContainers(t *testing.T, env *testEnv, depID string) []domain.ContainerRecord {
	t.Helper()
	var out []domain.ContainerRecord
	for _, c := range env.srv.SnapshotContainers() {
		if c.DeploymentID == depID {
			out = append(out, c)
		}
	}
	return out
}
