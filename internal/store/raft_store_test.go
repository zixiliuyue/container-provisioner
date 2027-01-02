package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type raftStoreClusterNode struct {
	id      string
	addr    string
	dataDir string
	lis     net.Listener
	gs      *grpc.Server
	store   *RaftStore
	cancel  context.CancelFunc
}

func (n *raftStoreClusterNode) stop() {
	if n.cancel != nil {
		n.cancel()
	}
	if n.gs != nil {
		n.gs.Stop()
	}
	if n.store != nil {
		_ = n.store.Close()
	}
	if n.lis != nil {
		_ = n.lis.Close()
	}
}

func openRaftStoreTestNode(t *testing.T, id string, peers []raft.Peer, dataDir string, lis net.Listener, snapshotThreshold int) *raftStoreClusterNode {
	t.Helper()
	rs, err := OpenRaft(RaftStoreConfig{
		NodeID:            id,
		Peers:             peers,
		DataDir:           dataDir,
		MaxEvents:         100,
		ElectionTimeout:   300 * time.Millisecond,
		HeartbeatInterval: 75 * time.Millisecond,
		SnapshotThreshold: snapshotThreshold,
		PeerDialOpts:      []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())},
	})
	if err != nil {
		t.Fatalf("OpenRaft(%s) failed: %v", id, err)
	}
	gs := apiv1.NewServer()
	rs.RegisterOnGRPC(gs)
	go func() { _ = gs.Serve(lis) }()

	ctx, cancel := context.WithCancel(context.Background())
	if err := rs.Start(ctx); err != nil {
		cancel()
		gs.Stop()
		_ = rs.Close()
		t.Fatalf("RaftStore.Start(%s) failed: %v", id, err)
	}
	return &raftStoreClusterNode{
		id:      id,
		addr:    lis.Addr().String(),
		dataDir: dataDir,
		lis:     lis,
		gs:      gs,
		store:   rs,
		cancel:  cancel,
	}
}

func waitRaftStoreLeader(t *testing.T, nodes []*raftStoreClusterNode, timeout time.Duration) *raftStoreClusterNode {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, n := range nodes {
			if n != nil && n.store != nil && n.store.IsLeader() {
				return n
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for RaftStore leader election")
	return nil
}

func waitUntilStore(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

// TestOpenRaftRefusesLegacyStandaloneDataDir 验证存量单机数据目录（存在 state.wal/state.snap 且 raft 未初始化）
// 在启用 Raft 模式时必须 Fail-Closed 拒绝启动，防止静默丢失单机历史状态。
func TestOpenRaftRefusesLegacyStandaloneDataDir(t *testing.T) {
	t.Run("refuses state.wal without initialized raft dir", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, walFileName), []byte("legacy-wal"), 0o644); err != nil {
			t.Fatalf("seed state.wal: %v", err)
		}
		_, err := OpenRaft(RaftStoreConfig{
			NodeID:  "m1",
			Peers:   []raft.Peer{{ID: "m1", Address: "127.0.0.1:0"}},
			DataDir: dir,
		})
		if err == nil {
			t.Fatal("expected OpenRaft to refuse legacy state.wal directory")
		}
	})

	t.Run("refuses state.snap without initialized raft dir", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, snapFileName), []byte("{}"), 0o644); err != nil {
			t.Fatalf("seed state.snap: %v", err)
		}
		_, err := OpenRaft(RaftStoreConfig{
			NodeID:  "m1",
			Peers:   []raft.Peer{{ID: "m1", Address: "127.0.0.1:0"}},
			DataDir: dir,
		})
		if err == nil {
			t.Fatal("expected OpenRaft to refuse legacy state.snap directory")
		}
	})

	t.Run("refuses legacy state.wal when raft subdir exists but empty", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, walFileName), []byte("legacy-wal"), 0o644); err != nil {
			t.Fatalf("seed state.wal: %v", err)
		}
		if err := os.MkdirAll(filepath.Join(dir, "raft"), 0o755); err != nil {
			t.Fatalf("mkdir empty raft dir: %v", err)
		}
		_, err := OpenRaft(RaftStoreConfig{
			NodeID:  "m1",
			Peers:   []raft.Peer{{ID: "m1", Address: "127.0.0.1:0"}},
			DataDir: dir,
		})
		if err == nil {
			t.Fatal("expected OpenRaft to refuse legacy state.wal with empty raft dir")
		}
	})

	t.Run("allows clean dir and reopening initialized raft dir", func(t *testing.T) {
		dir := t.TempDir()
		rs, err := OpenRaft(RaftStoreConfig{
			NodeID:  "m1",
			Peers:   []raft.Peer{{ID: "m1", Address: "127.0.0.1:0"}},
			DataDir: dir,
		})
		if err != nil {
			t.Fatalf("OpenRaft on clean dir failed: %v", err)
		}
		if err := rs.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}

		// 即使目录中同时出现历史文件，只要 raft.wal/raft.snap 已初始化则允许继续重开。
		if err := os.WriteFile(filepath.Join(dir, walFileName), []byte("old-backup"), 0o644); err != nil {
			t.Fatalf("seed old state.wal: %v", err)
		}
		rs2, err := OpenRaft(RaftStoreConfig{
			NodeID:  "m1",
			Peers:   []raft.Peer{{ID: "m1", Address: "127.0.0.1:0"}},
			DataDir: dir,
		})
		if err != nil {
			t.Fatalf("expected OpenRaft to reopen initialized raft dir, got: %v", err)
		}
		_ = rs2.Close()
	})
}

// TestRaftStore3NodeCRUDAndSnapshotReplay 验证 3 节点 RaftStore 集群的完整 Backend CRUD、
// 幂等与冲突错误语义、appliedIndex 与 engine.LastSeq 解耦、事件确定性 ID、自动快照压缩及重启回放一致性。
func TestRaftStore3NodeCRUDAndSnapshotReplay(t *testing.T) {
	ids := []string{"m1", "m2", "m3"}
	listeners := make([]net.Listener, len(ids))
	peers := make([]raft.Peer, len(ids))
	dataDirs := make([]string, len(ids))
	for i, id := range ids {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen %s: %v", id, err)
		}
		listeners[i] = lis
		peers[i] = raft.Peer{ID: id, Address: lis.Addr().String()}
		dataDirs[i] = t.TempDir()
	}

	nodes := make([]*raftStoreClusterNode, len(ids))
	for i, id := range ids {
		nodes[i] = openRaftStoreTestNode(t, id, peers, dataDirs[i], listeners[i], 8)
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			if n != nil {
				n.stop()
			}
		}
	})

	leader := waitRaftStoreLeader(t, nodes, 10*time.Second)

	// 验证订阅通道可接收经 Raft 提交后的事件，且 Follower 会拒绝未就绪领导权写入。
	subCh, unsub := leader.store.SubscribeEvents(32)
	defer unsub()

	for _, n := range nodes {
		if n.id == leader.id {
			continue
		}
		_, err := n.store.UpsertNode(domain.NodeRecord{ID: "should-fail"})
		if !errors.Is(err, raft.ErrNotLeader) {
			t.Fatalf("expected follower %s UpsertNode to return ErrNotLeader, got %v", n.id, err)
		}
		err = n.store.ReadBarrier(context.Background())
		if !errors.Is(err, raft.ErrNotLeader) {
			t.Fatalf("expected follower %s ReadBarrier to return ErrNotLeader, got %v", n.id, err)
		}
	}

	// 1. 注册节点与 UpdateNode。
	n1, err := leader.store.UpsertNode(domain.NodeRecord{
		ID:           "node-1",
		Address:      "127.0.0.1:18001",
		Connectivity: domain.NodeReady,
		Capacity:     domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 4096},
	})
	if err != nil {
		t.Fatalf("UpsertNode node-1: %v", err)
	}
	n1, err = leader.store.UpdateNode("node-1", n1.Version, func(rec *domain.NodeRecord) error {
		rec.Labels = map[string]string{"zone": "a"}
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateNode node-1: %v", err)
	}

	// 2. 创建容器 + 幂等重放 + 冲突哈希报错。
	specA := domain.ContainerSpec{
		Image:     "app:v1",
		Resources: domain.ResourceSpec{CPUMillis: 500, MemoryMB: 512, DiskMB: 1024},
		Ports:     []domain.PortMapping{{ContainerPort: 8080, HostPort: 28080, Protocol: "tcp"}},
	}
	c1, replayed, err := leader.store.CreateContainer(domain.ContainerRecord{
		ID:   "ctr-1",
		Name: "c1",
		Spec: specA,
	}, "idem-1", "hash-a")
	if err != nil || replayed {
		t.Fatalf("CreateContainer ctr-1: replayed=%v err=%v", replayed, err)
	}
	c1Replay, replayed, err := leader.store.CreateContainer(domain.ContainerRecord{
		ID:   "ctr-1-dup",
		Name: "c1",
		Spec: specA,
	}, "idem-1", "hash-a")
	if err != nil || !replayed || c1Replay.ID != c1.ID {
		t.Fatalf("expected idempotent replay of ctr-1, got rec=%+v replayed=%v err=%v", c1Replay, replayed, err)
	}
	if _, _, err := leader.store.CreateContainer(domain.ContainerRecord{
		ID:   "ctr-1-bad",
		Spec: specA,
	}, "idem-1", "hash-different"); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict, got %v", err)
	}

	// 3. 分配 ctr-1，再验证 ErrVersionConflict 与 ErrPortConflict（这些被拒命令仍必须推进 Raft appliedIndex）。
	c1, err = leader.store.AssignContainer("ctr-1", "node-1", c1.Version)
	if err != nil {
		t.Fatalf("AssignContainer ctr-1: %v", err)
	}
	if _, err := leader.store.AssignContainer("ctr-1", "node-1", c1.Version-1); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("expected ErrVersionConflict on stale AssignContainer, got %v", err)
	}

	c2, _, err := leader.store.CreateContainer(domain.ContainerRecord{
		ID:   "ctr-2",
		Name: "c2",
		Spec: specA,
	}, "idem-2", "hash-a")
	if err != nil {
		t.Fatalf("CreateContainer ctr-2: %v", err)
	}
	if _, err := leader.store.AssignContainer("ctr-2", "node-1", c2.Version); !errors.Is(err, ErrPortConflict) {
		t.Fatalf("expected ErrPortConflict for static port 28080, got %v", err)
	}

	// 4. 更新状态并验证回滚与墓碑删除。
	c1, err = leader.store.UpdateContainerState("ctr-1", c1.Version, func(rec *domain.ContainerRecord) error {
		rec.ActualState = domain.ActualStarting
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateContainerState ctr-1 Starting: %v", err)
	}
	c1, err = leader.store.UpdateContainerState("ctr-1", c1.Version, func(rec *domain.ContainerRecord) error {
		rec.ActualState = domain.ActualRunning
		rec.Pid = 4321
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateContainerState ctr-1 Running: %v", err)
	}

	// 追加带自定义 ID 的事件，验证 RaftStore 强制置空后所有副本确定性生成 ev-<Seq>。
	for i := 1; i <= 6; i++ {
		ev, err := leader.store.AppendEvent(domain.EventRecord{
			ID:           fmt.Sprintf("caller-random-%d", i),
			Reason:       "Tick",
			ResourceKind: "Container",
			ResourceID:   "ctr-1",
			NodeID:       "node-1",
			Message:      fmt.Sprintf("m-%d", i),
		})
		if err != nil {
			t.Fatalf("AppendEvent #%d: %v", i, err)
		}
		wantID := fmt.Sprintf("ev-%d", i)
		if ev.ID != wantID || ev.Seq != uint64(i) {
			t.Fatalf("expected deterministic event (%s, seq=%d), got (%s, seq=%d)", wantID, i, ev.ID, ev.Seq)
		}
	}
	select {
	case ev := <-subCh:
		if ev.ID != "ev-1" {
			t.Fatalf("unexpected subscribed event: %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for subscribed event on RaftStore")
	}

	// 撤销未调度的 ctr-2（无墓碑）后删除 ctr-1（写入墓碑）。
	reclaimed, err := leader.store.RollbackUnscheduledContainer("ctr-2", c2.Version)
	if err != nil || !reclaimed {
		t.Fatalf("RollbackUnscheduledContainer ctr-2: reclaimed=%v err=%v", reclaimed, err)
	}
	if err := leader.store.FinalizeDeleteContainer("ctr-1", c1.Version); err != nil {
		t.Fatalf("FinalizeDeleteContainer ctr-1: %v", err)
	}
	if _, _, err := leader.store.CreateContainer(domain.ContainerRecord{
		ID:   "ctr-1-resurrect",
		Spec: specA,
	}, "idem-1", "hash-a"); !errors.Is(err, ErrIdempotencyDeleted) {
		t.Fatalf("expected ErrIdempotencyDeleted after FinalizeDeleteContainer, got %v", err)
	}

	// 再保留一个活跃容器验证跨快照与重启回放。
	c3, _, err := leader.store.CreateContainer(domain.ContainerRecord{
		ID:   "ctr-3",
		Name: "survive",
		Spec: domain.ContainerSpec{
			Image:     "app:v3",
			Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 256, DiskMB: 128},
		},
	}, "idem-3", "hash-3")
	if err != nil {
		t.Fatalf("CreateContainer ctr-3: %v", err)
	}
	c3, err = leader.store.AssignContainer("ctr-3", "node-1", c3.Version)
	if err != nil {
		t.Fatalf("AssignContainer ctr-3: %v", err)
	}

	if err := leader.store.ReadBarrier(context.Background()); err != nil {
		t.Fatalf("Leader ReadBarrier failed: %v", err)
	}

	// 确认至少触发过一次快照压缩且所有 3 个副本一致收敛。
	waitUntilStore(t, 10*time.Second, "all nodes snapshot & state convergence", func() bool {
		snapReady := false
		for _, n := range nodes {
			st := n.store.RaftStatus()
			if st.SnapshotIndex > 0 {
				snapReady = true
			}
			gotC3, err := n.store.GetContainer("ctr-3")
			if err != nil || gotC3.NodeID != "node-1" || gotC3.PlacementEpoch != c3.PlacementEpoch {
				return false
			}
			if _, err := n.store.GetContainer("ctr-1"); !errors.Is(err, ErrNotFound) {
				return false
			}
			evs := n.store.ListEvents(EventFilter{})
			if len(evs) != 6 || evs[0].ID != "ev-1" || evs[5].ID != "ev-6" {
				return false
			}
		}
		return snapReady
	})

	// 挑选一个 Follower 停机并在同一数据目录重启，验证快照 + WAL 回放后的状态与事件完全一致。
	followerIdx := -1
	for i, n := range nodes {
		if n.id != leader.id {
			followerIdx = i
			break
		}
	}
	followerID := nodes[followerIdx].id
	followerAddr := nodes[followerIdx].addr
	followerDir := nodes[followerIdx].dataDir
	nodes[followerIdx].stop()
	nodes[followerIdx] = nil

	reLis, err := net.Listen("tcp", followerAddr)
	if err != nil {
		t.Fatalf("re-listen follower %s at %s: %v", followerID, followerAddr, err)
	}
	nodes[followerIdx] = openRaftStoreTestNode(t, followerID, peers, followerDir, reLis, 8)

	waitUntilStore(t, 10*time.Second, "restarted follower replay consistency", func() bool {
		n := nodes[followerIdx]
		gotNode, err := n.store.GetNode("node-1")
		if err != nil || gotNode.Labels["zone"] != "a" {
			return false
		}
		gotC3, err := n.store.GetContainer("ctr-3")
		if err != nil || gotC3.NodeID != "node-1" || gotC3.ActualState != domain.ActualScheduled {
			return false
		}
		evs := n.store.ListEvents(EventFilter{})
		return len(evs) == 6 && evs[5].ID == "ev-6"
	})

	// 确认重启节点 appliedIndex 与 leader 追平，且 rejected 命令未引起 engine.LastSeq 与 appliedIndex 脱节卡死。
	leaderStatus := leader.store.RaftStatus()
	waitUntilStore(t, 10*time.Second, "restarted follower appliedIndex catchup", func() bool {
		return nodes[followerIdx].store.RaftStatus().AppliedIndex >= leaderStatus.AppliedIndex
	})

	// 校验 Follower 调用 UpdateContainerState/UpdateNode 时在读取本地状态或执行 mutate 前即返回 NotLeaderError。
	t.Run("follower rejects UpdateContainerState and UpdateNode before mutate", func(t *testing.T) {
		follower := nodes[followerIdx]
		if follower.store.IsLeader() {
			for _, cand := range nodes {
				if !cand.store.IsLeader() {
					follower = cand
					break
				}
			}
		}
		waitUntilStore(t, 5*time.Second, "follower learns leader hint", func() bool {
			id, addr := follower.store.LeaderHint()
			return id == leader.id && addr == leader.addr
		})

		errSentinelNoOp := errors.New("simulated no-op")
		errDomain := errors.New("simulated domain reject")

		assertNotLeader := func(name string, err error) {
			t.Helper()
			if !errors.Is(err, raft.ErrNotLeader) {
				t.Fatalf("%s: expected ErrNotLeader, got %v", name, err)
			}
			var nlErr *raft.NotLeaderError
			if !errors.As(err, &nlErr) || nlErr.LeaderID != leader.id || nlErr.LeaderAddr != leader.addr {
				t.Fatalf("%s: expected NotLeaderError(%s, %s), got %#v", name, leader.id, leader.addr, err)
			}
		}

		localC, err := follower.store.GetContainer("ctr-3")
		if err != nil {
			t.Fatalf("follower GetContainer(ctr-3): %v", err)
		}
		localN, err := follower.store.GetNode("node-1")
		if err != nil {
			t.Fatalf("follower GetNode(node-1): %v", err)
		}

		for _, tc := range []struct {
			name   string
			target string
			ver    uint64
			retErr error
		}{
			{"container no-op", localC.ID, localC.Version, errSentinelNoOp},
			{"container domain err", localC.ID, localC.Version, errDomain},
			{"container missing", "nonexistent-ctr", 1, errSentinelNoOp},
		} {
			called := false
			_, callErr := follower.store.UpdateContainerState(tc.target, tc.ver, func(*domain.ContainerRecord) error {
				called = true
				return tc.retErr
			})
			assertNotLeader("UpdateContainerState/"+tc.name, callErr)
			if called {
				t.Fatalf("UpdateContainerState/%s: mutate must not run on follower", tc.name)
			}
		}

		for _, tc := range []struct {
			name   string
			target string
			ver    uint64
			retErr error
		}{
			{"node no-op", localN.ID, localN.Version, errSentinelNoOp},
			{"node domain err", localN.ID, localN.Version, errDomain},
			{"node missing", "nonexistent-node", 1, errSentinelNoOp},
		} {
			called := false
			_, callErr := follower.store.UpdateNode(tc.target, tc.ver, func(*domain.NodeRecord) error {
				called = true
				return tc.retErr
			})
			assertNotLeader("UpdateNode/"+tc.name, callErr)
			if called {
				t.Fatalf("UpdateNode/%s: mutate must not run on follower", tc.name)
			}
		}
	})
}

// TestRaftStoreReplicatesDeploymentsAndNodeTaints 验证 3 节点 RaftStore 集群对 Deployment CRUD、
// Node.Taints 更新、Follower 停机重启恢复及 ReadBarrier 后跨副本字节级一致复制。
func TestRaftStoreReplicatesDeploymentsAndNodeTaints(t *testing.T) {
	ids := []string{"m1", "m2", "m3"}
	listeners := make([]net.Listener, len(ids))
	peers := make([]raft.Peer, len(ids))
	dataDirs := make([]string, len(ids))
	for i, id := range ids {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen %s: %v", id, err)
		}
		listeners[i] = lis
		peers[i] = raft.Peer{ID: id, Address: lis.Addr().String()}
		dataDirs[i] = t.TempDir()
	}

	nodes := make([]*raftStoreClusterNode, len(ids))
	for i, id := range ids {
		nodes[i] = openRaftStoreTestNode(t, id, peers, dataDirs[i], listeners[i], 4)
	}
	t.Cleanup(func() {
		for _, n := range nodes {
			if n != nil {
				n.stop()
			}
		}
	})

	leader := waitRaftStoreLeader(t, nodes, 10*time.Second)

	// Follower 在本地读或 mutate 前必须拒绝 UpdateDeployment。
	for _, n := range nodes {
		if n.id == leader.id {
			continue
		}
		called := false
		_, err := n.store.UpdateDeployment("dep-1", 1, func(*domain.DeploymentRecord) error {
			called = true
			return nil
		})
		if !errors.Is(err, raft.ErrNotLeader) || called {
			t.Fatalf("expected follower %s UpdateDeployment rejected before mutate, called=%v err=%v", n.id, called, err)
		}
	}

	// 1. UpsertNode + UpdateNode 写入并修改 Taints。
	nodeRec, err := leader.store.UpsertNode(domain.NodeRecord{
		ID:           "w-1",
		Address:      "127.0.0.1:19001",
		Connectivity: domain.NodeReady,
		Capacity:     domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 8192},
		Labels:       map[string]string{"zone": "a"},
		Taints:       []domain.Taint{{Key: "gpu", Value: "true", Effect: domain.TaintEffectNoSchedule}},
	})
	if err != nil {
		t.Fatalf("UpsertNode w-1: %v", err)
	}
	nodeRec, err = leader.store.UpdateNode("w-1", nodeRec.Version, func(rec *domain.NodeRecord) error {
		nextTaints, applyErr := domain.ApplyNodeTaints(
			rec.Taints,
			[]domain.Taint{{Key: "maint", Effect: domain.TaintEffectNoExecute}},
			nil,
		)
		if applyErr != nil {
			return applyErr
		}
		rec.Taints = nextTaints
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateNode w-1 taints: %v", err)
	}

	// 2. CreateDeployment + 幂等重放 + UpdateDeployment。
	tolSec := int64(30)
	maxU := int32(0)
	maxS := int32(1)
	depIn := domain.DeploymentRecord{
		ID:       "dep-1",
		Name:     "web",
		Replicas: 2,
		Strategy: domain.DeploymentStrategy{
			Type:          domain.StrategyRollingUpdate,
			RollingUpdate: &domain.RollingUpdateStrategy{MaxUnavailable: &maxU, MaxSurge: &maxS},
		},
		Template: domain.ContainerSpec{
			Image:     "nginx:1.25",
			Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 256, DiskMB: 128},
			Tolerations: []domain.Toleration{
				{Key: "gpu", Operator: domain.TolerationOpEqual, Value: "true", Effect: domain.TaintEffectNoSchedule},
				{Key: "maint", Operator: domain.TolerationOpExists, Effect: domain.TaintEffectNoExecute, TolerationSeconds: &tolSec},
			},
		},
		CurrentRevision: 1,
		SpecHash:        "hash-v1",
		Revisions: []domain.DeploymentRevision{{
			Revision:     1,
			SpecHash:     "hash-v1",
			Template:     domain.ContainerSpec{Image: "nginx:1.25", Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 256, DiskMB: 128}},
			ChangeReason: "init",
			CreatedAt:    time.Date(2027, 1, 2, 16, 0, 0, 0, time.UTC),
		}},
	}
	createdDep, replayed, err := leader.store.CreateDeployment(depIn, "dk-raft-1", "dh-raft-1")
	if err != nil || replayed {
		t.Fatalf("CreateDeployment dep-1: replayed=%v err=%v", replayed, err)
	}
	replayDep, replayed, err := leader.store.CreateDeployment(depIn, "dk-raft-1", "dh-raft-1")
	if err != nil || !replayed || replayDep.ID != createdDep.ID {
		t.Fatalf("expected deployment replay, got dep=%+v replayed=%v err=%v", replayDep, replayed, err)
	}
	updatedDep, err := leader.store.UpdateDeployment("dep-1", createdDep.Version, func(d *domain.DeploymentRecord) error {
		d.Replicas = 4
		d.Paused = true
		d.Template.Image = "nginx:1.26"
		d.CurrentRevision = 2
		d.SpecHash = "hash-v2"
		d.Revisions = append(d.Revisions, domain.DeploymentRevision{
			Revision:     2,
			SpecHash:     "hash-v2",
			Template:     d.Template,
			ChangeReason: "upgrade",
			CreatedAt:    time.Date(2027, 1, 2, 16, 1, 0, 0, time.UTC),
		})
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateDeployment dep-1: %v", err)
	}

	// 验证 UpdateDeployment 拒绝以部署 Name 冒充 ID，避免误改同名 ID 的其他记录。
	if _, err := leader.store.UpdateDeployment("web", updatedDep.Version, func(d *domain.DeploymentRecord) error {
		d.Paused = false
		return nil
	}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected UpdateDeployment(name) to return ErrNotFound, got %v", err)
	}

	// 停机并重启一个 Follower，验证快照 + Raft 回放一致。
	followerIdx := -1
	for i, n := range nodes {
		if n.id != leader.id {
			followerIdx = i
			break
		}
	}
	fID, fAddr, fDir := nodes[followerIdx].id, nodes[followerIdx].addr, nodes[followerIdx].dataDir
	nodes[followerIdx].stop()
	nodes[followerIdx] = nil

	reLis, err := net.Listen("tcp", fAddr)
	if err != nil {
		t.Fatalf("re-listen follower %s: %v", fID, err)
	}
	nodes[followerIdx] = openRaftStoreTestNode(t, fID, peers, fDir, reLis, 4)

	if err := leader.store.ReadBarrier(context.Background()); err != nil {
		t.Fatalf("ReadBarrier failed: %v", err)
	}

	wantDepsJSON, err := json.Marshal(leader.store.ListDeployments())
	if err != nil {
		t.Fatalf("marshal leader deployments: %v", err)
	}
	wantNode, err := leader.store.GetNode("w-1")
	if err != nil {
		t.Fatalf("leader GetNode w-1: %v", err)
	}
	wantTaintsJSON, err := json.Marshal(wantNode.Taints)
	if err != nil {
		t.Fatalf("marshal leader node taints: %v", err)
	}

	waitUntilStore(t, 10*time.Second, "all nodes byte-consistent deployments & node taints", func() bool {
		for _, n := range nodes {
			depsJSON, err := json.Marshal(n.store.ListDeployments())
			if err != nil || string(depsJSON) != string(wantDepsJSON) {
				return false
			}
			gotD, err := n.store.GetDeployment("web")
			if err != nil || gotD.ID != "dep-1" || gotD.Replicas != 4 || !gotD.Paused {
				return false
			}
			gotN, err := n.store.GetNode("w-1")
			if err != nil {
				return false
			}
			taintsJSON, err := json.Marshal(gotN.Taints)
			if err != nil || string(taintsJSON) != string(wantTaintsJSON) {
				return false
			}
		}
		return true
	})

	// FinalizeDeleteDeployment 后同样跨副本同步移除且墓碑拦截重放。
	if err := leader.store.FinalizeDeleteDeployment("dep-1", updatedDep.Version); err != nil {
		t.Fatalf("FinalizeDeleteDeployment dep-1: %v", err)
	}
	if _, _, err := leader.store.CreateDeployment(depIn, "dk-raft-1", "dh-raft-1"); !errors.Is(err, ErrIdempotencyDeleted) {
		t.Fatalf("expected ErrIdempotencyDeleted on replay after delete, got %v", err)
	}
	waitUntilStore(t, 10*time.Second, "all nodes delete deployment dep-1", func() bool {
		for _, n := range nodes {
			if _, err := n.store.GetDeployment("dep-1"); !errors.Is(err, ErrNotFound) {
				return false
			}
			if len(n.store.ListDeployments()) != 0 {
				return false
			}
		}
		return true
	})
}
