package controlplane_test

import (
	"context"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/controlplane"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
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
