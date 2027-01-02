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
	c := newTestCluster(t, []string{"n1", "n2", "n3"}, clusterOpts{
		electionTimeout:   120 * time.Millisecond,
		heartbeatInterval: 25 * time.Millisecond,
	})
	for _, id := range []string{"n1", "n2", "n3"} {
		c.startNode(id)
	}

	leader := c.waitLeader(3*time.Second, "")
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
		waitUntil(t, 2*time.Second, fmt.Sprintf("node %s apply a,b", id), func() bool {
			va, oka := tn.sm.get("a")
			vb, okb := tn.sm.get("b")
			return oka && okb && va == "1" && vb == "2"
		})
	}

	// 停止旧 Leader，验证剩余 2 节点完成故障转移并继续提交新日志。
	c.stopNode(oldLeaderID)
	newLeader := c.waitLeader(3*time.Second, oldLeaderID)
	if newLeader.node.Status().Term <= oldTerm {
		t.Fatalf("expected new leader term > %d, got %d", oldTerm, newLeader.node.Status().Term)
	}
	if _, err := newLeader.node.Propose(context.Background(), []byte("put:c=3")); err != nil {
		t.Fatalf("Propose c=3 on new leader failed: %v", err)
	}

	// 重启旧 Leader，验证其以 Follower 身份追平 c=3。
	c.startNode(oldLeaderID)
	oldNode := c.nodes[oldLeaderID]
	waitUntil(t, 3*time.Second, "old leader catches up c=3", func() bool {
		va, _ := oldNode.sm.get("a")
		vb, _ := oldNode.sm.get("b")
		vc, _ := oldNode.sm.get("c")
		return !oldNode.node.IsLeader() && va == "1" && vb == "2" && vc == "3"
	})
}

func TestRaftPreVotePreventsTermDisruption(t *testing.T) {
	c := newTestCluster(t, []string{"n1", "n2", "n3"}, clusterOpts{
		electionTimeout:   120 * time.Millisecond,
		heartbeatInterval: 25 * time.Millisecond,
	})
	for _, id := range []string{"n1", "n2", "n3"} {
		c.startNode(id)
	}
	leader := c.waitLeader(3*time.Second, "")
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

	time.Sleep(700 * time.Millisecond)

	// 隔离节点因 PreVote 未过半，Term 不得膨胀；原 Leader 仍持续服务。
	if got := c.nodes[isolatedID].node.Status().Term; got != stableTerm {
		t.Fatalf("isolated follower term inflated: got %d want %d", got, stableTerm)
	}
	if _, err := leader.node.Propose(context.Background(), []byte("put:k=v2")); err != nil {
		t.Fatalf("leader propose during single-follower partition failed: %v", err)
	}

	// 恢复分区后，集群 Term 仍保持稳定，原 Leader 未发生切换。
	partitioned.Store(false)
	waitUntil(t, 2*time.Second, "isolated follower catches up k=v2", func() bool {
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
		electionTimeout:   120 * time.Millisecond,
		heartbeatInterval: 25 * time.Millisecond,
	})
	for _, id := range []string{"n1", "n2", "n3"} {
		c.startNode(id)
	}
	leader := c.waitLeader(3*time.Second, "")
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
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if err := leader.node.ReadIndex(ctx); err == nil {
		t.Fatal("expected isolated leader ReadIndex to fail")
	}

	// 少数派 Leader 的 Propose 必须被拒绝。
	pctx, pcancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer pcancel()
	if _, err := leader.node.Propose(pctx, []byte("put:split=brain")); err == nil {
		t.Fatal("expected isolated leader Propose to fail")
	}

	// CheckQuorum 应在 ElectionTimeout 后使旧 Leader 退位并触发 OnLeaderChange(false, term)。
	waitUntil(t, 2*time.Second, "isolated leader steps down", func() bool {
		return !leader.node.IsLeader()
	})
	select {
	case ev := <-leader.changeCh:
		if ev.isLeader {
			t.Fatalf("expected OnLeaderChange(false, ...), got %+v", ev)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("timed out waiting for OnLeaderChange(false, ...) callback")
	}
}

func TestRaftInstallSnapshotChunkedAndRecovery(t *testing.T) {
	c := newTestCluster(t, []string{"n1", "n2", "n3"}, clusterOpts{
		// 当前宿主机单次 fsync 约 25ms，Compact 需连续刷盘；预留充足选举超时避免压测期间误判失联。
		electionTimeout:    300 * time.Millisecond,
		heartbeatInterval:  50 * time.Millisecond,
		snapshotThreshold:  5,
		snapshotChunkBytes: 64,
	})
	// 先启动 n1、n2 形成多数派并产生多次快照压缩。
	c.startNode("n1")
	c.startNode("n2")
	leader := c.waitLeader(3*time.Second, "")

	const totalEntries = 12
	for i := 1; i <= totalEntries; i++ {
		val := fmt.Sprintf("value-%02d-%s", i, strings.Repeat("x", 32))
		cmd := fmt.Sprintf("put:k%02d=%s", i, val)
		if _, err := leader.node.Propose(context.Background(), []byte(cmd)); err != nil {
			t.Fatalf("Propose %d failed: %v", i, err)
		}
	}

	waitUntil(t, 2*time.Second, "leader compacts past snapshot threshold", func() bool {
		return leader.node.Status().SnapshotIndex >= 5
	})

	// 启动落后的 n3（全新空目录），触发分块 InstallSnapshot（ChunkBytes=64，确保多片传输）。
	c.startNode("n3")
	f3 := c.nodes["n3"]
	waitUntil(t, 3*time.Second, "n3 installs snapshot and catches up all entries", func() bool {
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
	waitUntil(t, 2*time.Second, "n3 restores state across restart", func() bool {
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
