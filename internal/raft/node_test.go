package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// kvStateMachine 是仅用于单测的内存键值状态机，支持 Apply/Snapshot/Restore 与统计。
type kvStateMachine struct {
	mu               sync.Mutex
	data             map[string]string
	restoreCount     int
	lastRestoreIndex uint64
	lastRestoreTerm  uint64
}

func newKVStateMachine() *kvStateMachine {
	return &kvStateMachine{data: make(map[string]string)}
}

func (m *kvStateMachine) Apply(_ uint64, cmd []byte) ([]byte, error) {
	text := string(cmd)
	if !strings.HasPrefix(text, "put:") {
		return nil, fmt.Errorf("unknown cmd: %s", text)
	}
	kv := strings.TrimPrefix(text, "put:")
	parts := strings.SplitN(kv, "=", 2)
	if len(parts) != 2 {
		return nil, fmt.Errorf("invalid put cmd: %s", text)
	}
	m.mu.Lock()
	m.data[parts[0]] = parts[1]
	m.mu.Unlock()
	return []byte("ok:" + parts[1]), nil
}

func (m *kvStateMachine) Snapshot() ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return json.Marshal(m.data)
}

func (m *kvStateMachine) Restore(index, term uint64, data []byte) error {
	next := make(map[string]string)
	if len(data) > 0 {
		if err := json.Unmarshal(data, &next); err != nil {
			return err
		}
	}
	m.mu.Lock()
	m.data = next
	m.restoreCount++
	m.lastRestoreIndex = index
	m.lastRestoreTerm = term
	m.mu.Unlock()
	return nil
}

func (m *kvStateMachine) get(key string) (string, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.data[key]
	return v, ok
}

func (m *kvStateMachine) stats() (restores int, idx, term uint64, count int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.restoreCount, m.lastRestoreIndex, m.lastRestoreTerm, len(m.data)
}

// filterTransport 包装真实 GRPCTransport，支持按节点对动态注入网络分区丢包故障。
type filterTransport struct {
	inner             *GRPCTransport
	ownerID           string
	installSnapChunks atomic.Int64
	mu                sync.RWMutex
	blocked           func(from, to string) bool
}

func newFilterTransport(ownerID string, dialOpts []grpc.DialOption, blocked func(from, to string) bool) *filterTransport {
	return &filterTransport{
		inner:   NewGRPCTransport(dialOpts),
		ownerID: ownerID,
		blocked: blocked,
	}
}

func (t *filterTransport) isBlocked(peerID string) bool {
	t.mu.RLock()
	fn := t.blocked
	t.mu.RUnlock()
	return fn != nil && fn(t.ownerID, peerID)
}

func (t *filterTransport) RequestVote(ctx context.Context, peer Peer, req *apiv1.RequestVoteReq) (*apiv1.RequestVoteResp, error) {
	if t.isBlocked(peer.ID) {
		return nil, errors.New("partitioned")
	}
	return t.inner.RequestVote(ctx, peer, req)
}

func (t *filterTransport) AppendEntries(ctx context.Context, peer Peer, req *apiv1.AppendEntriesReq) (*apiv1.AppendEntriesResp, error) {
	if t.isBlocked(peer.ID) {
		return nil, errors.New("partitioned")
	}
	return t.inner.AppendEntries(ctx, peer, req)
}

func (t *filterTransport) InstallSnapshot(ctx context.Context, peer Peer, req *apiv1.InstallSnapshotReq) (*apiv1.InstallSnapshotResp, error) {
	if t.isBlocked(peer.ID) {
		return nil, errors.New("partitioned")
	}
	t.installSnapChunks.Add(1)
	return t.inner.InstallSnapshot(ctx, peer, req)
}

func (t *filterTransport) EvictPeer(peerID string) {
	t.inner.EvictPeer(peerID)
}

func (t *filterTransport) ResetConns() error {
	return t.inner.ResetConns()
}

func (t *filterTransport) Close() error {
	return t.inner.Close()
}

type testNode struct {
	id       string
	addr     string
	dir      string
	node     *Node
	sm       *kvStateMachine
	tr       *filterTransport
	srv      *grpc.Server
	lis      net.Listener
	mu       sync.Mutex
	changes  []leaderEvent
	changeCh chan leaderEvent
}

type leaderEvent struct {
	isLeader bool
	term     uint64
}

type testCluster struct {
	t         *testing.T
	peers     []Peer
	nodes     map[string]*testNode
	blockMu   sync.RWMutex
	blockedFn func(from, to string) bool
	baseOpts  clusterOpts
}

type clusterOpts struct {
	electionTimeout    time.Duration
	heartbeatInterval  time.Duration
	snapshotThreshold  int
	snapshotChunkBytes int
}

func newTestCluster(t *testing.T, ids []string, opts clusterOpts) *testCluster {
	t.Helper()
	if opts.electionTimeout == 0 {
		opts.electionTimeout = 120 * time.Millisecond
	}
	if opts.heartbeatInterval == 0 {
		opts.heartbeatInterval = 25 * time.Millisecond
	}
	c := &testCluster{
		t:        t,
		nodes:    make(map[string]*testNode, len(ids)),
		baseOpts: opts,
	}
	for _, id := range ids {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen %s: %v", id, err)
		}
		addr := lis.Addr().String()
		_ = lis.Close()
		c.peers = append(c.peers, Peer{ID: id, Address: addr})
		c.nodes[id] = &testNode{
			id:       id,
			addr:     addr,
			dir:      t.TempDir(),
			changeCh: make(chan leaderEvent, 32),
		}
	}
	t.Cleanup(c.stopAll)
	return c
}

func (c *testCluster) setBlocked(fn func(from, to string) bool) {
	c.blockMu.Lock()
	c.blockedFn = fn
	c.blockMu.Unlock()
}

func (c *testCluster) isBlocked(from, to string) bool {
	c.blockMu.RLock()
	fn := c.blockedFn
	c.blockMu.RUnlock()
	return fn != nil && fn(from, to)
}

func (c *testCluster) startNode(id string) {
	c.t.Helper()
	tn := c.nodes[id]
	lis, err := net.Listen("tcp", tn.addr)
	if err != nil {
		c.t.Fatalf("listen %s (%s): %v", id, tn.addr, err)
	}
	sm := newKVStateMachine()
	dialOpts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	tr := newFilterTransport(id, dialOpts, c.isBlocked)
	cfg := Config{
		NodeID:             id,
		Peers:              c.peers,
		DataDir:            tn.dir,
		ElectionTimeout:    c.baseOpts.electionTimeout,
		HeartbeatInterval:  c.baseOpts.heartbeatInterval,
		SnapshotThreshold:  c.baseOpts.snapshotThreshold,
		SnapshotChunkBytes: c.baseOpts.snapshotChunkBytes,
		DialOpts:           dialOpts,
		Transport:          tr,
		OnLeaderChange: func(isLeader bool, term uint64) {
			ev := leaderEvent{isLeader: isLeader, term: term}
			tn.mu.Lock()
			tn.changes = append(tn.changes, ev)
			tn.mu.Unlock()
			select {
			case tn.changeCh <- ev:
			default:
			}
		},
	}
	n, err := NewNode(cfg, sm)
	if err != nil {
		_ = lis.Close()
		c.t.Fatalf("NewNode %s: %v", id, err)
	}
	srv := apiv1.NewServer()
	n.RegisterOnGRPC(srv)
	go func() {
		_ = srv.Serve(lis)
	}()
	if err := n.Start(context.Background()); err != nil {
		srv.Stop()
		_ = lis.Close()
		c.t.Fatalf("Start %s: %v", id, err)
	}
	tn.node = n
	tn.sm = sm
	tn.tr = tr
	tn.srv = srv
	tn.lis = lis
}

func (c *testCluster) stopNode(id string) {
	tn := c.nodes[id]
	if tn == nil || tn.node == nil {
		return
	}
	tn.node.Stop()
	tn.srv.Stop()
	_ = tn.lis.Close()
	tn.node = nil
	tn.srv = nil
	tn.lis = nil
}

func (c *testCluster) stopAll() {
	for id := range c.nodes {
		c.stopNode(id)
	}
}

func (c *testCluster) waitLeader(timeout time.Duration, excludeID string) *testNode {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var leaders []*testNode
		for id, tn := range c.nodes {
			if id == excludeID || tn.node == nil {
				continue
			}
			if tn.node.IsLeader() {
				leaders = append(leaders, tn)
			}
		}
		if len(leaders) == 1 {
			return leaders[0]
		}
		time.Sleep(15 * time.Millisecond)
	}
	c.t.Fatalf("timed out waiting for leader (exclude=%s)", excludeID)
	return nil
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", desc)
}

func TestRaft3NodeElectionFailoverAndLogReplication(t *testing.T) {
	// 宿主机单次 fsync 在 19 包并发 -race 争用下可能明显抬高，使用 350ms/50ms 与宽松等待窗口保障稳定。
	c := newTestCluster(t, []string{"n1", "n2", "n3"}, clusterOpts{
		electionTimeout:   350 * time.Millisecond,
		heartbeatInterval: 50 * time.Millisecond,
	})
	for _, id := range []string{"n1", "n2", "n3"} {
		c.startNode(id)
	}

	leader := c.waitLeader(8*time.Second, "")
	oldLeaderID := leader.id
	oldTerm := leader.node.Status().Term

	// 非 Leader 写入应返回 ErrNotLeader 且携带 LeaderHint。
	for id, tn := range c.nodes {
		if id == oldLeaderID {
			continue
		}
		_, err := tn.node.Propose(context.Background(), []byte("put:x=0"))
		if !errors.Is(err, ErrNotLeader) {
			t.Fatalf("expected ErrNotLeader on follower %s, got %v", id, err)
		}
	}

	// 向 Leader 提交两条日志并确认全部 3 节点应用一致。
	res, err := leader.node.Propose(context.Background(), []byte("put:a=1"))
	if err != nil || string(res) != "ok:1" {
		t.Fatalf("Propose a=1 failed: res=%q err=%v status=%+v", res, err, leader.node.Status())
	}
	if _, err := leader.node.Propose(context.Background(), []byte("put:b=2")); err != nil {
		t.Fatalf("Propose b=2 failed: %v", err)
	}
	for id, tn := range c.nodes {
		waitUntil(t, 5*time.Second, fmt.Sprintf("node %s apply a,b", id), func() bool {
			va, oka := tn.sm.get("a")
			vb, okb := tn.sm.get("b")
			return oka && okb && va == "1" && vb == "2"
		})
	}

	// 停止旧 Leader，验证剩余 2 节点完成故障转移并继续提交新日志。
	c.stopNode(oldLeaderID)
	newLeader := c.waitLeader(8*time.Second, oldLeaderID)
	if newLeader.node.Status().Term <= oldTerm {
		t.Fatalf("expected new leader term > %d, got %d", oldTerm, newLeader.node.Status().Term)
	}
	if _, err := newLeader.node.Propose(context.Background(), []byte("put:c=3")); err != nil {
		t.Fatalf("Propose c=3 on new leader failed: %v", err)
	}

	// 重启旧 Leader，验证其以 Follower 身份追平 c=3。
	c.startNode(oldLeaderID)
	oldNode := c.nodes[oldLeaderID]
	waitUntil(t, 8*time.Second, "old leader catches up c=3", func() bool {
		va, _ := oldNode.sm.get("a")
		vb, _ := oldNode.sm.get("b")
		vc, _ := oldNode.sm.get("c")
		return !oldNode.node.IsLeader() && va == "1" && vb == "2" && vc == "3"
	})
}

func TestRaftPreVotePreventsTermDisruption(t *testing.T) {
	c := newTestCluster(t, []string{"n1", "n2", "n3"}, clusterOpts{
		electionTimeout:   400 * time.Millisecond,
		heartbeatInterval: 60 * time.Millisecond,
	})
	for _, id := range []string{"n1", "n2", "n3"} {
		c.startNode(id)
	}
	leader := c.waitLeader(8*time.Second, "")
	if _, err := leader.node.Propose(context.Background(), []byte("put:k=v1")); err != nil {
		t.Fatalf("Propose k=v1: %v", err)
	}
	stableTerm := leader.node.Status().Term

	var isolatedID string
	for _, p := range c.peers {
		if p.ID != leader.id {
			isolatedID = p.ID
			break
		}
	}
	leader.mu.Lock()
	changesBefore := len(leader.changes)
	leader.mu.Unlock()

	// 双向隔离单个 Follower，让其触发多次选举超时。
	var partitioned atomic.Bool
	partitioned.Store(true)
	c.setBlocked(func(from, to string) bool {
		return partitioned.Load() && (from == isolatedID || to == isolatedID)
	})

	// 等待超过 4 个 ElectionTimeout，确保隔离节点已触发多次 PreVote 选举超时。
	time.Sleep(1700 * time.Millisecond)

	// 隔离节点因 PreVote 未过半，Term 不得膨胀；原 Leader 仍持续服务。
	if got := c.nodes[isolatedID].node.Status().Term; got != stableTerm {
		t.Fatalf("isolated follower term inflated: got %d want %d", got, stableTerm)
	}
	if _, err := leader.node.Propose(context.Background(), []byte("put:k=v2")); err != nil {
		t.Fatalf("leader propose during single-follower partition failed: %v", err)
	}

	// 恢复分区后，集群 Term 仍保持稳定，原 Leader 未发生切换。
	partitioned.Store(false)
	waitUntil(t, 5*time.Second, "isolated follower catches up k=v2", func() bool {
		v, ok := c.nodes[isolatedID].sm.get("k")
		return ok && v == "v2"
	})
	for id, tn := range c.nodes {
		if got := tn.node.Status().Term; got != stableTerm {
			t.Fatalf("node %s term inflated after heal: got %d want %d", id, got, stableTerm)
		}
	}
	if !leader.node.IsLeader() {
		t.Fatalf("original leader %s unexpectedly lost leadership", leader.id)
	}
	leader.mu.Lock()
	changesAfter := len(leader.changes)
	leader.mu.Unlock()
	if changesAfter != changesBefore {
		t.Fatalf("unexpected leader change callbacks: before=%d after=%d", changesBefore, changesAfter)
	}
}

func TestRaftCheckQuorumAndReadIndexMinorityRejection(t *testing.T) {
	c := newTestCluster(t, []string{"n1", "n2", "n3"}, clusterOpts{
		electionTimeout:   350 * time.Millisecond,
		heartbeatInterval: 50 * time.Millisecond,
	})
	for _, id := range []string{"n1", "n2", "n3"} {
		c.startNode(id)
	}
	leader := c.waitLeader(8*time.Second, "")
	leaderID := leader.id

	// 多数派健康时 ReadIndex 应成功。
	if err := leader.node.ReadIndex(context.Background()); err != nil {
		t.Fatalf("healthy ReadIndex failed: %v status=%+v", err, leader.node.Status())
	}

	// 清空已有回调事件以精确断言 step-down 回调。
	for len(leader.changeCh) > 0 {
		<-leader.changeCh
	}

	// 双向隔离 Leader 与两个 Follower。
	c.setBlocked(func(from, to string) bool {
		return from == leaderID || to == leaderID
	})

	// 少数派 Leader 的 ReadIndex 必须被拒绝。
	ctx, cancel := context.WithTimeout(context.Background(), 1200*time.Millisecond)
	defer cancel()
	if err := leader.node.ReadIndex(ctx); err == nil {
		t.Fatal("expected isolated leader ReadIndex to fail")
	}

	// 少数派 Leader 的 Propose 必须被拒绝。
	pctx, pcancel := context.WithTimeout(context.Background(), 1200*time.Millisecond)
	defer pcancel()
	if _, err := leader.node.Propose(pctx, []byte("put:split=brain")); err == nil {
		t.Fatal("expected isolated leader Propose to fail")
	}

	// CheckQuorum 应在 ElectionTimeout 后使旧 Leader 退位并触发 OnLeaderChange(false, term)。
	waitUntil(t, 5*time.Second, "isolated leader steps down", func() bool {
		return !leader.node.IsLeader()
	})
	select {
	case ev := <-leader.changeCh:
		if ev.isLeader {
			t.Fatalf("expected OnLeaderChange(false, ...), got %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for OnLeaderChange(false, ...) callback")
	}
}

func TestRaftInstallSnapshotChunkedAndRecovery(t *testing.T) {
	c := newTestCluster(t, []string{"n1", "n2", "n3"}, clusterOpts{
		// 当前宿主机在 19 包并发 -race 下 Compact 连续 fsync 耗时更长；预留充足选举超时避免压测期间误判失联。
		electionTimeout:    400 * time.Millisecond,
		heartbeatInterval:  60 * time.Millisecond,
		snapshotThreshold:  5,
		snapshotChunkBytes: 64,
	})
	// 先启动 n1、n2 形成多数派并产生多次快照压缩。
	c.startNode("n1")
	c.startNode("n2")
	leader := c.waitLeader(8*time.Second, "")

	const totalEntries = 12
	for i := 1; i <= totalEntries; i++ {
		val := fmt.Sprintf("value-%02d-%s", i, strings.Repeat("x", 32))
		cmd := fmt.Sprintf("put:k%02d=%s", i, val)
		if _, err := leader.node.Propose(context.Background(), []byte(cmd)); err != nil {
			t.Fatalf("Propose %d failed: %v", i, err)
		}
	}

	waitUntil(t, 8*time.Second, "leader compacts past snapshot threshold", func() bool {
		return leader.node.Status().SnapshotIndex >= 5
	})

	// 启动落后的 n3（全新空目录），触发分块 InstallSnapshot（ChunkBytes=64，确保多片传输）。
	c.startNode("n3")
	f3 := c.nodes["n3"]
	waitUntil(t, 8*time.Second, "n3 installs snapshot and catches up all entries", func() bool {
		restores, rIdx, _, count := f3.sm.stats()
		return restores >= 1 && rIdx >= 5 && count == totalEntries
	})
	if chunks := leader.tr.installSnapChunks.Load(); chunks < 2 {
		t.Fatalf("expected multi-chunk InstallSnapshot (>=2 chunks), got %d", chunks)
	}

	for i := 1; i <= totalEntries; i++ {
		want := fmt.Sprintf("value-%02d-%s", i, strings.Repeat("x", 32))
		got, ok := f3.sm.get(fmt.Sprintf("k%02d", i))
		if !ok || got != want {
			t.Fatalf("n3 key k%02d mismatch: ok=%v got=%q want=%q", i, ok, got, want)
		}
	}

	// 重启 n3，验证 raft.snap + 剩余 raft.wal 能在空内存状态机上完整恢复。
	c.stopNode("n3")
	c.startNode("n3")
	f3 = c.nodes["n3"]
	waitUntil(t, 5*time.Second, "n3 restores state across restart", func() bool {
		_, _, _, count := f3.sm.stats()
		return count == totalEntries
	})
	for i := 1; i <= totalEntries; i++ {
		want := fmt.Sprintf("value-%02d-%s", i, strings.Repeat("x", 32))
		got, ok := f3.sm.get(fmt.Sprintf("k%02d", i))
		if !ok || got != want {
			t.Fatalf("n3 restarted key k%02d mismatch: ok=%v got=%q want=%q", i, ok, got, want)
		}
	}
}

func TestRaftHeartbeatBeforeBaseIndexDoesNotCommitConflictingSuffix(t *testing.T) {
	dir := t.TempDir()
	// 预置快照基线 (5, term=2) 以及未提交的 Term 2 分叉后缀 6, 7。
	st, err := openRaftStorage(dir)
	if err != nil {
		t.Fatalf("openRaftStorage: %v", err)
	}
	snapBytes, err := json.Marshal(map[string]string{"base": "ok"})
	if err != nil {
		t.Fatalf("marshal snap: %v", err)
	}
	if err := st.SaveHardState(HardState{CurrentTerm: 2, VotedFor: "A"}); err != nil {
		t.Fatalf("SaveHardState: %v", err)
	}
	if err := st.Compact(5, 2, snapBytes); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if err := st.AppendEntries([]apiv1.RaftLogEntry{
		{Index: 6, Term: 2, Type: EntryCommand, Data: []byte("put:fork=bad6")},
		{Index: 7, Term: 2, Type: EntryCommand, Data: []byte("put:fork=bad7")},
	}); err != nil {
		t.Fatalf("AppendEntries fork suffix: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close seed storage: %v", err)
	}

	sm := newKVStateMachine()
	n, err := NewNode(Config{
		NodeID:  "F",
		Peers:   []Peer{{ID: "A", Address: "127.0.0.1:1"}, {ID: "B", Address: "127.0.0.1:2"}, {ID: "F", Address: "127.0.0.1:3"}},
		DataDir: dir,
	}, sm)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer n.Stop()

	// 场景 1：常规路径（Term 2 -> Term 3），新 Leader 以 PrevLogIndex=0, LeaderCommit=7 发空心跳。
	resp, err := n.AppendEntries(context.Background(), &apiv1.AppendEntriesReq{
		Term:         3,
		LeaderID:     "B",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		LeaderCommit: 7,
	})
	if err != nil || !resp.Success || resp.Term != 3 {
		t.Fatalf("unexpected regular heartbeat resp: resp=%+v err=%v", resp, err)
	}
	if got := n.Status().CommitIndex; got != 5 {
		t.Fatalf("regular heartbeat advanced commitIndex past baseIndex: got %d want 5", got)
	}

	// 场景 2：同任期快路径（Term 3），再次发 PrevLogIndex=0, LeaderCommit=7 空心跳，CommitIndex 仍须钳位在 5。
	resp, err = n.AppendEntries(context.Background(), &apiv1.AppendEntriesReq{
		Term:         3,
		LeaderID:     "B",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		LeaderCommit: 7,
	})
	if err != nil || !resp.Success || resp.Term != 3 {
		t.Fatalf("unexpected fast-path heartbeat resp: resp=%+v err=%v", resp, err)
	}
	if got := n.Status().CommitIndex; got != 5 {
		t.Fatalf("fast-path heartbeat advanced commitIndex past baseIndex: got %d want 5", got)
	}

	// 场景 3：PrevLogIndex < baseIndex 且携带条目时必须拒绝并提示 ConflictIndex=baseIndex+1。
	resp, err = n.AppendEntries(context.Background(), &apiv1.AppendEntriesReq{
		Term:         3,
		LeaderID:     "B",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries:      []apiv1.RaftLogEntry{{Index: 6, Term: 3, Type: EntryCommand, Data: []byte("put:fork=good6")}},
		LeaderCommit: 7,
	})
	if err != nil || resp.Success || resp.ConflictIndex != 6 {
		t.Fatalf("expected reject with ConflictIndex=6, got resp=%+v err=%v", resp, err)
	}
}

func TestRaftBecomeFollowerPersistFailureStillStepsDownLeader(t *testing.T) {
	changeCh := make(chan leaderEvent, 8)
	sm := newKVStateMachine()
	n, err := NewNode(Config{
		NodeID:            "solo",
		DataDir:           t.TempDir(),
		ElectionTimeout:   120 * time.Millisecond,
		HeartbeatInterval: 25 * time.Millisecond,
		OnLeaderChange: func(isLeader bool, term uint64) {
			changeCh <- leaderEvent{isLeader: isLeader, term: term}
		},
	}, sm)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer n.Stop()

	if err := n.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitUntil(t, 5*time.Second, "solo node becomes active leader", n.IsLeader)
	// 消费激活回调。
	select {
	case ev := <-changeCh:
		if !ev.isLeader {
			t.Fatalf("expected initial leader activation callback, got %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for leader activation callback")
	}

	curTerm := n.Status().Term

	// 注入持久 Sync 失败，模拟磁盘损坏导致 SaveHardState 失败。
	n.persistMu.Lock()
	n.storage.file = &faultWALFile{
		walFile:           n.storage.file,
		failSyncRemaining: 10,
		syncErr:           errors.New("disk read-only"),
	}
	n.persistMu.Unlock()

	_, err = n.AppendEntries(context.Background(), &apiv1.AppendEntriesReq{
		Term:         curTerm + 1,
		LeaderID:     "other",
		PrevLogIndex: 0,
		PrevLogTerm:  0,
	})
	if err == nil {
		t.Fatal("expected AppendEntries error when SaveHardState fails")
	}
	if n.IsLeader() {
		t.Fatal("leader remained active despite observing higher term and persist failure")
	}
	if st := n.Status(); st.Role != RoleFollower || st.Term != curTerm {
		t.Fatalf("unexpected state after persist failure: role=%s term=%d (want follower, term=%d)",
			st.Role, st.Term, curTerm)
	}
	if _, err := n.Propose(context.Background(), []byte("put:a=1")); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("expected ErrNotLeader after forced step-down, got %v", err)
	}
	select {
	case ev := <-changeCh:
		if ev.isLeader {
			t.Fatalf("expected step-down callback false, got %+v", ev)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for forced step-down callback")
	}
}

type failingSnapshotSM struct {
	*kvStateMachine
	mu            sync.Mutex
	fail          bool
	snapshotCalls int
}

func (f *failingSnapshotSM) Snapshot() ([]byte, error) {
	f.mu.Lock()
	f.snapshotCalls++
	shouldFail := f.fail
	f.mu.Unlock()
	if shouldFail {
		return nil, errors.New("injected snapshot error")
	}
	return f.kvStateMachine.Snapshot()
}

func (f *failingSnapshotSM) calls() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.snapshotCalls
}

func (f *failingSnapshotSM) setFail(v bool) {
	f.mu.Lock()
	f.fail = v
	f.mu.Unlock()
}

func TestRaftDrainCommittedSnapshotFailureBacksOff(t *testing.T) {
	sm := &failingSnapshotSM{kvStateMachine: newKVStateMachine(), fail: true}
	n, err := NewNode(Config{
		NodeID:            "solo",
		DataDir:           t.TempDir(),
		ElectionTimeout:   200 * time.Millisecond,
		HeartbeatInterval: 40 * time.Millisecond,
		SnapshotThreshold: 3,
	}, sm)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer n.Stop()

	if err := n.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitUntil(t, 2*time.Second, "solo node becomes active leader", n.IsLeader)

	// 初始 noop 为索引 1，再提议 4 条（总计 appliedIndex=5）：
	// 索引 3 触发第 1 次压缩失败后退避至 6，因此索引 4、5 不应反复重试 Snapshot。
	for i := 1; i <= 4; i++ {
		if _, err := n.Propose(context.Background(), []byte(fmt.Sprintf("put:k%d=v%d", i, i))); err != nil {
			t.Fatalf("Propose %d failed: %v", i, err)
		}
	}
	if got := sm.calls(); got != 1 {
		t.Fatalf("expected exactly 1 snapshot attempt before backoff index 6, got %d", got)
	}

	// 第 5 条使 appliedIndex=6，到达退避水位后触发第 2 次重试（compactAt 在 waiter 发送后执行，使用 waitUntil 等待）。
	if _, err := n.Propose(context.Background(), []byte("put:k5=v5")); err != nil {
		t.Fatalf("Propose 5 failed: %v", err)
	}
	waitUntil(t, 2*time.Second, "2nd snapshot attempt at index 6", func() bool {
		return sm.calls() == 2
	})

	// 恢复快照成功后再提议 3 条到达索引 9，应成功推进 SnapshotIndex 并清空退避水位。
	sm.setFail(false)
	for i := 6; i <= 8; i++ {
		if _, err := n.Propose(context.Background(), []byte(fmt.Sprintf("put:k%d=v%d", i, i))); err != nil {
			t.Fatalf("Propose %d failed: %v", i, err)
		}
	}
	waitUntil(t, 5*time.Second, "snapshot succeeds after recovery", func() bool {
		return n.Status().SnapshotIndex >= 9
	})
}

// TestRaftInstallSnapshotLaggingBelowAppliedIndexIgnored 回归验证：
// 当本地 snapshotIndex == 0 但 appliedIndex 已推进时，收到 LastIncludedIndex <= appliedIndex 的落后快照
// 必须幂等返回 Accepted=true 且绝不调用 sm.Restore 回滚已应用状态。
func TestRaftInstallSnapshotLaggingBelowAppliedIndexIgnored(t *testing.T) {
	sm := newKVStateMachine()
	n, err := NewNode(Config{
		NodeID:            "solo",
		DataDir:           t.TempDir(),
		ElectionTimeout:   200 * time.Millisecond,
		HeartbeatInterval: 40 * time.Millisecond,
		SnapshotThreshold: 1000,
	}, sm)
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	defer n.Stop()

	if err := n.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitUntil(t, 5*time.Second, "solo leader ready", n.IsLeader)

	for i := 1; i <= 5; i++ {
		if _, err := n.Propose(context.Background(), []byte(fmt.Sprintf("put:k%d=v%d", i, i))); err != nil {
			t.Fatalf("Propose %d failed: %v", i, err)
		}
	}
	st := n.Status()
	if st.SnapshotIndex != 0 || st.AppliedIndex < 6 {
		t.Fatalf("unexpected pre-condition status: %+v", st)
	}

	staleSnap, err := json.Marshal(map[string]string{"k1": "stale"})
	if err != nil {
		t.Fatal(err)
	}
	for _, lagIdx := range []uint64{3, st.AppliedIndex} {
		resp, err := n.InstallSnapshot(context.Background(), &apiv1.InstallSnapshotReq{
			Term:              st.Term,
			LeaderID:          "other",
			LastIncludedIndex: lagIdx,
			LastIncludedTerm:  st.Term,
			Offset:            0,
			Data:              staleSnap,
			Done:              true,
		})
		if err != nil || !resp.Accepted {
			t.Fatalf("lagging InstallSnapshot idx=%d expected accepted=true err=nil, got resp=%+v err=%v", lagIdx, resp, err)
		}
	}

	if restores, _, _, count := sm.stats(); restores != 0 || count != 5 {
		t.Fatalf("lagging snapshot must not restore or alter state: restores=%d count=%d", restores, count)
	}
	if v, ok := sm.get("k1"); !ok || v != "v1" {
		t.Fatalf("expected k1=v1 preserved, got ok=%v v=%q", ok, v)
	}
}

// TestRaftNodeStopEmitsStepDownCallbackWhenActive 验证激活态 Leader 执行 Stop() 时，
// 会在返回前成对排空投递 OnLeaderChange(false, term)，避免上层控制面遗漏退位清理。
func TestRaftNodeStopEmitsStepDownCallbackWhenActive(t *testing.T) {
	changeCh := make(chan leaderEvent, 4)
	n, err := NewNode(Config{
		NodeID:            "solo",
		DataDir:           t.TempDir(),
		ElectionTimeout:   200 * time.Millisecond,
		HeartbeatInterval: 40 * time.Millisecond,
		OnLeaderChange: func(isLeader bool, term uint64) {
			changeCh <- leaderEvent{isLeader: isLeader, term: term}
		},
	}, newKVStateMachine())
	if err != nil {
		t.Fatalf("NewNode: %v", err)
	}
	if err := n.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitUntil(t, 5*time.Second, "solo leader ready", n.IsLeader)

	var activeTerm uint64
	select {
	case ev := <-changeCh:
		if !ev.isLeader {
			t.Fatalf("expected OnLeaderChange(true), got %+v", ev)
		}
		activeTerm = ev.term
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for OnLeaderChange(true)")
	}

	n.Stop()

	select {
	case ev := <-changeCh:
		if ev.isLeader || ev.term != activeTerm {
			t.Fatalf("expected paired OnLeaderChange(false, %d), got %+v", activeTerm, ev)
		}
	default:
		t.Fatal("expected OnLeaderChange(false, term) drained before Stop() returned")
	}
}
