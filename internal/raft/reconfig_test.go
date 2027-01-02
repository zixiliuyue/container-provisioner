package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// startDynamicNode 在 testCluster 中按指定静态 Peers 列表启动或重启节点，便于模拟动态扩容与陈旧配置重启。
func (c *testCluster) startDynamicNode(id string, addr string, dir string, staticPeers []Peer) *testNode {
	c.t.Helper()
	if dir == "" {
		dir = c.t.TempDir()
	}
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		c.t.Fatalf("listen %s (%s): %v", id, addr, err)
	}
	actualAddr := lis.Addr().String()
	sm := newKVStateMachine()
	dialOpts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	tr := newFilterTransport(id, dialOpts, c.isBlocked)
	tn := &testNode{
		id:       id,
		addr:     actualAddr,
		dir:      dir,
		changeCh: make(chan leaderEvent, 32),
	}
	cfg := Config{
		NodeID:             id,
		Peers:              staticPeers,
		DataDir:            dir,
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
	c.nodes[id] = tn
	return tn
}

func allocFreeAddr(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("alloc free addr: %v", err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()
	return addr
}

func peerIDSet(st Status) map[string]bool {
	set := make(map[string]bool, len(st.Peers)+1)
	set[st.NodeID] = true
	for _, p := range st.Peers {
		set[p.ID] = true
	}
	return set
}

func waitActiveLeader(t *testing.T, nodes []*testNode, timeout time.Duration) *testNode {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var leaders []*testNode
		for _, tn := range nodes {
			if tn == nil || tn.node == nil {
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
	t.Fatalf("timed out waiting for single active leader")
	return nil
}

func TestRaftDynamicAddRemovePeerNoSplitBrain(t *testing.T) {
	c := newTestCluster(t, []string{"n1", "n2", "n3"}, clusterOpts{
		electionTimeout:    350 * time.Millisecond,
		heartbeatInterval:  50 * time.Millisecond,
		snapshotThreshold:  5,
		snapshotChunkBytes: 64,
	})
	for _, id := range []string{"n1", "n2", "n3"} {
		c.startNode(id)
	}
	leader := c.waitLeader(8*time.Second, "")

	// 先写入足够日志触发 v2 快照压缩，使后续加入的 n4 必须经由 InstallSnapshot v2 追平。
	for i := 1; i <= 8; i++ {
		if _, err := leader.node.Propose(context.Background(), []byte(fmt.Sprintf("put:init%d=v%d", i, i))); err != nil {
			t.Fatalf("Propose init%d: %v", i, err)
		}
	}
	waitUntil(t, 8*time.Second, "leader compacts v2 snapshot before adding n4", func() bool {
		return leader.node.Status().SnapshotIndex >= 5
	})

	// 参数校验边界：非法类型、空节点 ID、空地址添加、重复添加、删除不存在节点均应返回显式哨兵错误。
	if err := leader.node.ProposeConfChange(context.Background(), ConfChange{Type: "bogus", NodeID: "n9", Address: "127.0.0.1:9"}); !errors.Is(err, ErrInvalidConfChange) {
		t.Fatalf("expected ErrInvalidConfChange for bad type, got %v", err)
	}
	if err := leader.node.ProposeConfChange(context.Background(), ConfChange{Type: ConfChangeAddNode, NodeID: "", Address: "127.0.0.1:9"}); !errors.Is(err, ErrInvalidConfChange) {
		t.Fatalf("expected ErrInvalidConfChange for empty nodeID, got %v", err)
	}
	if err := leader.node.ProposeConfChange(context.Background(), ConfChange{Type: ConfChangeAddNode, NodeID: "n9", Address: ""}); !errors.Is(err, ErrInvalidConfChange) {
		t.Fatalf("expected ErrInvalidConfChange for empty address, got %v", err)
	}
	if err := leader.node.ProposeConfChange(context.Background(), ConfChange{Type: ConfChangeAddNode, NodeID: "n2", Address: "127.0.0.1:9"}); !errors.Is(err, ErrPeerAlreadyExists) {
		t.Fatalf("expected ErrPeerAlreadyExists for duplicate n2, got %v", err)
	}
	if err := leader.node.ProposeConfChange(context.Background(), ConfChange{Type: ConfChangeRemoveNode, NodeID: "n99"}); !errors.Is(err, ErrPeerNotFound) {
		t.Fatalf("expected ErrPeerNotFound for missing n99, got %v", err)
	}

	// 3 -> 4：使用陈旧静态 Peers（不含 n4）启动 n4，验证通过 InstallSnapshot v2 携带成员配置追平。
	addr4 := allocFreeAddr(t)
	dir4 := t.TempDir()
	stalePeers3 := append([]Peer(nil), c.peers...)
	n4 := c.startDynamicNode("n4", addr4, dir4, stalePeers3)

	if err := leader.node.ProposeConfChange(context.Background(), ConfChange{
		Type:    ConfChangeAddNode,
		NodeID:  "n4",
		Address: n4.addr,
	}); err != nil {
		t.Fatalf("ProposeConfChange add n4: %v", err)
	}
	waitUntil(t, 8*time.Second, "n4 catches up via InstallSnapshot v2 and adopts 4-node config", func() bool {
		restores, rIdx, _, count := n4.sm.stats()
		st := n4.node.Status()
		return restores >= 1 && rIdx >= 5 && count == 8 && len(st.Peers) == 3
	})
	if chunks := leader.tr.installSnapChunks.Load(); chunks < 1 {
		t.Fatalf("expected leader to send InstallSnapshot v2 chunks to n4, got %d", chunks)
	}

	// 4 -> 5：加入 n5 并继续写入触发 n4 再次压缩 v2 快照。
	addr5 := allocFreeAddr(t)
	dir5 := t.TempDir()
	n5 := c.startDynamicNode("n5", addr5, dir5, append([]Peer(nil), c.peers...))
	if err := leader.node.ProposeConfChange(context.Background(), ConfChange{
		Type:    ConfChangeAddNode,
		NodeID:  "n5",
		Address: n5.addr,
	}); err != nil {
		t.Fatalf("ProposeConfChange add n5: %v", err)
	}
	for i := 1; i <= 10; i++ {
		if _, err := leader.node.Propose(context.Background(), []byte(fmt.Sprintf("put:grow%d=g%d", i, i))); err != nil {
			t.Fatalf("Propose grow%d: %v", i, err)
		}
	}
	waitUntil(t, 8*time.Second, "n4 compacts 5-node v2 snapshot", func() bool {
		st := n4.node.Status()
		return st.SnapshotIndex >= 12 && len(st.Peers) == 4
	})

	// 使用严重过期的静态 cfg.Peers（仅含 n1, n4）重启 n4，验证启动时优先采用 raft.snap v2 成员配置。
	c.stopNode("n4")
	staleRestartPeers := []Peer{{ID: "n1", Address: c.nodes["n1"].addr}, {ID: "n4", Address: addr4}}
	n4 = c.startDynamicNode("n4", addr4, dir4, staleRestartPeers)
	waitUntil(t, 5*time.Second, "restarted n4 preserves 5-node membership ignoring stale cfg.Peers", func() bool {
		st := n4.node.Status()
		got := peerIDSet(st)
		return len(got) == 5 && got["n1"] && got["n2"] && got["n3"] && got["n4"] && got["n5"]
	})

	// 选出非 n2/n3 的 Leader（若当前 Leader 恰为 n2 或 n3，先停止/触发换主以便依次移除 n2、n3）。
	leader = waitActiveLeader(t, []*testNode{c.nodes["n1"], c.nodes["n2"], c.nodes["n3"], n4, n5}, 8*time.Second)
	for leader.id == "n2" || leader.id == "n3" {
		if err := leader.node.ProposeConfChange(context.Background(), ConfChange{
			Type:   ConfChangeRemoveNode,
			NodeID: leader.id,
		}); err != nil {
			t.Fatalf("self-remove old leader %s: %v", leader.id, err)
		}
		break
	}
	// 5 -> 4 -> 3：保证最终存活集群为 {n1, n4, n5}（或若 n2/n3 曾自移除则补移除另一个）。
	activeSet := map[string]bool{"n1": true, "n2": true, "n3": true, "n4": true, "n5": true}
	if !leader.node.IsLeader() {
		activeSet[leader.id] = false
	}
	for _, rmID := range []string{"n2", "n3"} {
		if !activeSet[rmID] {
			continue
		}
		var candidates []*testNode
		for id, alive := range activeSet {
			if alive {
				candidates = append(candidates, c.nodes[id])
			}
		}
		leader = waitActiveLeader(t, candidates, 8*time.Second)
		if err := leader.node.ProposeConfChange(context.Background(), ConfChange{
			Type:   ConfChangeRemoveNode,
			NodeID: rmID,
		}); err != nil {
			t.Fatalf("ProposeConfChange remove %s: %v", rmID, err)
		}
		activeSet[rmID] = false
	}

	survivors := []*testNode{c.nodes["n1"], n4, n5}
	leader = waitActiveLeader(t, survivors, 8*time.Second)
	stableTerm := leader.node.Status().Term

	// 验证已移除节点 n2、n3 的 PreVote / 高任期 RequestVote 全部被拒绝且不会抬高集群任期。
	for _, rmID := range []string{"n2", "n3"} {
		for _, target := range survivors {
			preResp, err := target.node.RequestVote(context.Background(), &apiv1.RequestVoteReq{
				Term:         stableTerm + 10,
				CandidateID:  rmID,
				LastLogIndex: 9999,
				LastLogTerm:  stableTerm + 10,
				PreVote:      true,
			})
			if err != nil || preResp.VoteGranted {
				t.Fatalf("target %s must reject PreVote from removed %s: resp=%+v err=%v", target.id, rmID, preResp, err)
			}
			rvResp, err := target.node.RequestVote(context.Background(), &apiv1.RequestVoteReq{
				Term:         stableTerm + 10,
				CandidateID:  rmID,
				LastLogIndex: 9999,
				LastLogTerm:  stableTerm + 10,
				PreVote:      false,
			})
			if err != nil || rvResp.VoteGranted {
				t.Fatalf("target %s must reject RequestVote from removed %s: resp=%+v err=%v", target.id, rmID, rvResp, err)
			}
			if gotTerm := target.node.Status().Term; gotTerm != stableTerm {
				t.Fatalf("removed node %s bumped target %s term: got %d want %d", rmID, target.id, gotTerm, stableTerm)
			}
		}
	}
	if !leader.node.IsLeader() {
		t.Fatalf("leader %s lost leadership due to removed nodes", leader.id)
	}

	// 同 ID 不同地址重新加入 n2（使用全新数据目录与新端口，验证 GRPCTransport 驱逐旧地址并重连新地址）。
	c.stopNode("n2")
	newAddr2 := allocFreeAddr(t)
	newDir2 := t.TempDir()
	n2Rejoin := c.startDynamicNode("n2", newAddr2, newDir2, []Peer{
		{ID: "n1", Address: c.nodes["n1"].addr},
		{ID: "n4", Address: n4.addr},
		{ID: "n5", Address: n5.addr},
	})
	if err := leader.node.ProposeConfChange(context.Background(), ConfChange{
		Type:    ConfChangeAddNode,
		NodeID:  "n2",
		Address: n2Rejoin.addr,
	}); err != nil {
		t.Fatalf("ProposeConfChange rejoin n2 at new addr %s: %v", n2Rejoin.addr, err)
	}
	if _, err := leader.node.Propose(context.Background(), []byte("put:rejoin=yes")); err != nil {
		t.Fatalf("Propose rejoin=yes: %v", err)
	}
	waitUntil(t, 8*time.Second, "rejoined n2 at new address catches up rejoin=yes", func() bool {
		v, ok := n2Rejoin.sm.get("rejoin")
		return ok && v == "yes"
	})

	// 让当前 Leader 自移除（4 -> 3），验证其立即退位且剩余 3 节点（含重启过陈旧配置的 n4）选出新 Leader 并持续服务。
	oldLeader := leader
	if err := oldLeader.node.ProposeConfChange(context.Background(), ConfChange{
		Type:   ConfChangeRemoveNode,
		NodeID: oldLeader.id,
	}); err != nil {
		t.Fatalf("ProposeConfChange self-remove leader %s: %v", oldLeader.id, err)
	}
	if oldLeader.node.IsLeader() {
		t.Fatalf("self-removed leader %s must step down immediately upon commit", oldLeader.id)
	}
	var remaining []*testNode
	for _, cand := range []*testNode{c.nodes["n1"], n4, n5, n2Rejoin} {
		if cand.id != oldLeader.id {
			remaining = append(remaining, cand)
		}
	}
	newLeader := waitActiveLeader(t, remaining, 8*time.Second)
	if _, err := newLeader.node.Propose(context.Background(), []byte("put:after=selfremove")); err != nil {
		t.Fatalf("Propose after self-remove failed: %v", err)
	}
	for _, tn := range remaining {
		waitUntil(t, 5*time.Second, fmt.Sprintf("remaining node %s applies after=selfremove", tn.id), func() bool {
			v, ok := tn.sm.get("after")
			return ok && v == "selfremove"
		})
	}
}

func TestRaftConfChangeSingleStepGateAndRollback(t *testing.T) {
	c := newTestCluster(t, []string{"n1", "n2", "n3"}, clusterOpts{
		electionTimeout:   350 * time.Millisecond,
		heartbeatInterval: 50 * time.Millisecond,
	})
	for _, id := range []string{"n1", "n2", "n3"} {
		c.startNode(id)
	}
	oldLeader := c.waitLeader(8*time.Second, "")
	oldLeaderID := oldLeader.id
	if _, err := oldLeader.node.Propose(context.Background(), []byte("put:base=1")); err != nil {
		t.Fatalf("Propose base=1: %v", err)
	}

	var others []*testNode
	for id, tn := range c.nodes {
		if id != oldLeaderID {
			others = append(others, tn)
		}
	}
	for _, tn := range others {
		waitUntil(t, 5*time.Second, fmt.Sprintf("follower %s applies base=1", tn.id), func() bool {
			v, ok := tn.sm.get("base")
			return ok && v == "1"
		})
	}

	// 隔离旧 Leader，使其提议的成员变更无法复制到多数派而停留在未提交状态。
	var partitioned atomic.Bool
	partitioned.Store(true)
	c.setBlocked(func(from, to string) bool {
		return partitioned.Load() && (from == oldLeaderID || to == oldLeaderID)
	})

	deadAddr4 := allocFreeAddr(t)
	deadAddr5 := allocFreeAddr(t)
	firstErrCh := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		firstErrCh <- oldLeader.node.ProposeConfChange(ctx, ConfChange{
			Type:    ConfChangeAddNode,
			NodeID:  "n4",
			Address: deadAddr4,
		})
	}()

	// 等待首个未提交 ConfChange 已写入旧 Leader 日志并被临时采纳为 active config。
	waitUntil(t, 2*time.Second, "old leader adopts uncommitted n4 conf change", func() bool {
		st := oldLeader.node.Status()
		return len(st.Peers) == 3
	})

	// 在首个成员变更尚未提交时发起第二个变更，必须被单步门控拒绝并返回 ErrConfChangePending。
	if err := oldLeader.node.ProposeConfChange(context.Background(), ConfChange{
		Type:    ConfChangeAddNode,
		NodeID:  "n5",
		Address: deadAddr5,
	}); !errors.Is(err, ErrConfChangePending) {
		t.Fatalf("expected ErrConfChangePending for overlapping conf change, got %v", err)
	}

	// 其余两个节点以 C_old 选出更高任期 Leader 并提交新日志。
	newLeader := waitActiveLeader(t, others, 8*time.Second)
	if _, err := newLeader.node.Propose(context.Background(), []byte("put:after=2")); err != nil {
		t.Fatalf("Propose after=2 on new leader: %v", err)
	}

	// 恢复分区：旧 Leader 必须退位、截断未提交的 EntryConfChange(Add n4) 并回滚成员配置回 C_old（仅 2 个远端 peer）。
	partitioned.Store(false)
	select {
	case err := <-firstErrCh:
		if err == nil {
			t.Fatal("expected uncommitted first ProposeConfChange on partitioned old leader to fail")
		}
	case <-time.After(6 * time.Second):
		t.Fatal("timed out waiting for first ProposeConfChange failure")
	}

	waitUntil(t, 5*time.Second, "old leader rolls back uncommitted conf change to C_old and applies after=2", func() bool {
		st := oldLeader.node.Status()
		v, ok := oldLeader.sm.get("after")
		peers := peerIDSet(st)
		return !oldLeader.node.IsLeader() && len(peers) == 3 && !peers["n4"] && ok && v == "2"
	})

	// 确认回滚后新 Leader 可正常提交后续成员变更，未遗留卡死的 lastConfIndex。
	n4Live := c.startDynamicNode("n4", deadAddr4, t.TempDir(), []Peer{
		{ID: "n1", Address: c.nodes["n1"].addr},
		{ID: "n2", Address: c.nodes["n2"].addr},
		{ID: "n3", Address: c.nodes["n3"].addr},
	})
	if err := newLeader.node.ProposeConfChange(context.Background(), ConfChange{
		Type:    ConfChangeAddNode,
		NodeID:  "n4",
		Address: n4Live.addr,
	}); err != nil {
		t.Fatalf("expected subsequent ProposeConfChange on new leader to succeed, got %v", err)
	}
	waitUntil(t, 5*time.Second, "n4 catches up after rollback recovery", func() bool {
		v, ok := n4Live.sm.get("after")
		return ok && v == "2"
	})
}

func TestRaftFullClusterReplacementRestartWithoutCompaction(t *testing.T) {
	c := newTestCluster(t, []string{"n1", "n2", "n3"}, clusterOpts{
		electionTimeout:    350 * time.Millisecond,
		heartbeatInterval:  50 * time.Millisecond,
		snapshotThreshold:  512,
		snapshotChunkBytes: 64,
	})
	for _, id := range []string{"n1", "n2", "n3"} {
		c.startNode(id)
	}
	leader := c.waitLeader(8*time.Second, "")

	for i := 1; i <= 5; i++ {
		if _, err := leader.node.Propose(context.Background(), []byte(fmt.Sprintf("put:seed%d=v%d", i, i))); err != nil {
			t.Fatalf("Propose seed%d: %v", i, err)
		}
	}

	// 在高阈值（不触发自动二次压缩）前提下手动于 Leader 落盘一份成员仍为 {n1,n2,n3} 的 v2 快照。
	leader.node.applyMu.Lock()
	leader.node.mu.Lock()
	snapIdx := leader.node.appliedIndex
	snapTerm, err := leader.node.storage.Term(snapIdx)
	snapPeers := clonePeers(leader.node.committedPeers)
	leader.node.mu.Unlock()
	if err != nil {
		leader.node.applyMu.Unlock()
		t.Fatalf("storage.Term(%d): %v", snapIdx, err)
	}
	if err := leader.node.compactAt(snapIdx, snapTerm, snapPeers); err != nil {
		leader.node.applyMu.Unlock()
		t.Fatalf("compactAt(%d): %v", snapIdx, err)
	}
	leader.node.mu.Lock()
	leader.node.snapshotIndex = snapIdx
	leader.node.snapshotTerm = snapTerm
	leader.node.mu.Unlock()
	leader.node.applyMu.Unlock()

	// 启动 n4/n5/n6 并先加入集群，确保三者经 InstallSnapshot v2（内含旧成员 {n1,n2,n3}）追平。
	stalePeers := append([]Peer(nil), c.peers...)
	addrs := make(map[string]string, 3)
	dirs := make(map[string]string, 3)
	for _, id := range []string{"n4", "n5", "n6"} {
		addr := allocFreeAddr(t)
		dir := t.TempDir()
		addrs[id] = addr
		dirs[id] = dir
		tn := c.startDynamicNode(id, addr, dir, stalePeers)
		if err := leader.node.ProposeConfChange(context.Background(), ConfChange{
			Type:    ConfChangeAddNode,
			NodeID:  id,
			Address: tn.addr,
		}); err != nil {
			t.Fatalf("ProposeConfChange add %s: %v", id, err)
		}
	}
	for _, id := range []string{"n4", "n5", "n6"} {
		tn := c.nodes[id]
		waitUntil(t, 8*time.Second, fmt.Sprintf("%s installs v2 snapshot and catches up", id), func() bool {
			restores, rIdx, _, count := tn.sm.stats()
			return restores >= 1 && rIdx == snapIdx && count == 5
		})
	}

	// 依次移除全部旧节点 n1/n2/n3（若当前 Leader 位于旧集合则自移除并等待新集合接任）。
	activeSet := map[string]bool{"n1": true, "n2": true, "n3": true, "n4": true, "n5": true, "n6": true}
	for _, rmID := range []string{"n1", "n2", "n3"} {
		var candidates []*testNode
		for id, alive := range activeSet {
			if alive {
				candidates = append(candidates, c.nodes[id])
			}
		}
		leader = waitActiveLeader(t, candidates, 8*time.Second)
		if err := leader.node.ProposeConfChange(context.Background(), ConfChange{
			Type:   ConfChangeRemoveNode,
			NodeID: rmID,
		}); err != nil {
			t.Fatalf("ProposeConfChange remove %s: %v", rmID, err)
		}
		activeSet[rmID] = false
	}

	newIDs := []string{"n4", "n5", "n6"}
	for _, id := range newIDs {
		tn := c.nodes[id]
		waitUntil(t, 8*time.Second, fmt.Sprintf("%s observes full replacement in WAL", id), func() bool {
			got := peerIDSet(tn.node.Status())
			return len(got) == 3 && got["n4"] && got["n5"] && got["n6"]
		})
	}
	// 先停掉旧节点防止后续重启验证受旧进程干扰。
	for _, oldID := range []string{"n1", "n2", "n3"} {
		c.stopNode(oldID)
	}

	// 断言前置条件：n4/n5/n6 磁盘上的 raft.snap 仍停留在旧成员 {n1,n2,n3}，替换仅记录在 raft.wal 中。
	for _, id := range newIDs {
		_, _, diskPeers, _, err := c.nodes[id].node.storage.LoadSnapshotWithPeers()
		if err != nil {
			t.Fatalf("%s LoadSnapshotWithPeers: %v", id, err)
		}
		if len(diskPeers) != 3 || containsPeer(diskPeers, id) {
			t.Fatalf("pre-condition violated for %s: expected old snapPeers {n1,n2,n3}, got %+v", id, diskPeers)
		}
	}

	// 全员停机并以陈旧 cfg.Peers 重启 n4/n5/n6，验证不会陷入 removed=true 永久选主死锁。
	for _, id := range newIDs {
		c.stopNode(id)
	}
	newNodes := make([]*testNode, 0, 3)
	for _, id := range newIDs {
		tn := c.startDynamicNode(id, addrs[id], dirs[id], stalePeers)
		newNodes = append(newNodes, tn)
	}

	restartedLeader := waitActiveLeader(t, newNodes, 6*time.Second)
	if _, err := restartedLeader.node.Propose(context.Background(), []byte("put:afterRestart=ok")); err != nil {
		t.Fatalf("Propose afterRestart=ok failed: %v", err)
	}
	for _, tn := range newNodes {
		waitUntil(t, 5*time.Second, fmt.Sprintf("%s applies afterRestart=ok", tn.id), func() bool {
			v, ok := tn.sm.get("afterRestart")
			return ok && v == "ok"
		})
	}

	// 验证重启后的 n4/n5/n6 仍严格拦截已移除旧节点 n1/n2/n3 的 PreVote / 高任期 RequestVote，且 Term 不膨胀。
	stableTerm := restartedLeader.node.Status().Term
	for _, rmID := range []string{"n1", "n2", "n3"} {
		for _, target := range newNodes {
			preResp, err := target.node.RequestVote(context.Background(), &apiv1.RequestVoteReq{
				Term:         stableTerm + 10,
				CandidateID:  rmID,
				LastLogIndex: 9999,
				LastLogTerm:  stableTerm + 10,
				PreVote:      true,
			})
			if err != nil || preResp.VoteGranted {
				t.Fatalf("restarted %s must reject PreVote from removed %s: resp=%+v err=%v", target.id, rmID, preResp, err)
			}
			rvResp, err := target.node.RequestVote(context.Background(), &apiv1.RequestVoteReq{
				Term:         stableTerm + 10,
				CandidateID:  rmID,
				LastLogIndex: 9999,
				LastLogTerm:  stableTerm + 10,
				PreVote:      false,
			})
			if err != nil || rvResp.VoteGranted {
				t.Fatalf("restarted %s must reject RequestVote from removed %s: resp=%+v err=%v", target.id, rmID, rvResp, err)
			}
			if gotTerm := target.node.Status().Term; gotTerm != stableTerm {
				t.Fatalf("removed %s bumped restarted %s term: got %d want %d", rmID, target.id, gotTerm, stableTerm)
			}
		}
	}
}

func TestRaftUncommittedRemoveSelfKeepsRemovedFalseAndRejectsNonMemberVotes(t *testing.T) {
	c := newTestCluster(t, []string{"n1", "n2", "n3"}, clusterOpts{
		electionTimeout:   350 * time.Millisecond,
		heartbeatInterval: 50 * time.Millisecond,
	})
	for _, id := range []string{"n1", "n2", "n3"} {
		c.startNode(id)
	}
	leader := c.waitLeader(8*time.Second, "")
	if _, err := leader.node.Propose(context.Background(), []byte("put:seed=1")); err != nil {
		t.Fatalf("Propose seed=1: %v", err)
	}

	var target *testNode
	for id, tn := range c.nodes {
		if id != leader.id {
			target = tn
			break
		}
	}
	waitUntil(t, 5*time.Second, "target follower applies seed=1", func() bool {
		v, ok := target.sm.get("seed")
		return ok && v == "1"
	})

	// 暂停 target 与其余节点的网络通信，防止真实 Leader 心跳竞态干扰本用例对未提交 Remove(self) 的精准断言。
	targetID := target.id
	c.setBlocked(func(from, to string) bool {
		return from == targetID || to == targetID
	})

	st := target.node.Status()
	prevIdx, prevTerm := target.node.storage.LastLogIndexTerm()
	rmPayload, err := json.Marshal(ConfChange{
		Type:   ConfChangeRemoveNode,
		NodeID: targetID,
	})
	if err != nil {
		t.Fatalf("marshal Remove(self): %v", err)
	}

	// 向 Follower 复制未提交的 Remove(self)（LeaderCommit 保持在 prevIdx，绝不提交）。
	aeResp, err := target.node.AppendEntries(context.Background(), &apiv1.AppendEntriesReq{
		Term:         st.Term,
		LeaderID:     leader.id,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  prevTerm,
		Entries: []apiv1.RaftLogEntry{
			{Index: prevIdx + 1, Term: st.Term, Type: EntryConfChange, Data: rmPayload},
		},
		LeaderCommit: prevIdx,
	})
	if err != nil || !aeResp.Success {
		t.Fatalf("AppendEntries uncommitted Remove(self) failed: resp=%+v err=%v", aeResp, err)
	}

	target.node.mu.Lock()
	prematureRemoved := target.node.removed
	selfInActive := containsPeer(target.node.activePeers, targetID)
	target.node.mu.Unlock()
	if selfInActive {
		t.Fatalf("expected activePeers to adopt uncommitted Remove(%s)", targetID)
	}
	if prematureRemoved {
		t.Fatalf("follower %s must not mark removed=true before Remove(self) commits", targetID)
	}

	// 在 Remove(self) 尚未提交前，非成员发起更高任期 PreVote / RequestVote 必须被拒绝且 Term 不得被抬高。
	preResp, err := target.node.RequestVote(context.Background(), &apiv1.RequestVoteReq{
		Term:         st.Term + 10,
		CandidateID:  "outsider",
		LastLogIndex: 9999,
		LastLogTerm:  st.Term + 10,
		PreVote:      true,
	})
	if err != nil || preResp.VoteGranted {
		t.Fatalf("target %s must reject PreVote from outsider: resp=%+v err=%v", targetID, preResp, err)
	}
	rvResp, err := target.node.RequestVote(context.Background(), &apiv1.RequestVoteReq{
		Term:         st.Term + 10,
		CandidateID:  "outsider",
		LastLogIndex: 9999,
		LastLogTerm:  st.Term + 10,
		PreVote:      false,
	})
	if err != nil || rvResp.VoteGranted {
		t.Fatalf("target %s must reject RequestVote from outsider: resp=%+v err=%v", targetID, rvResp, err)
	}
	if gotTerm := target.node.Status().Term; gotTerm != st.Term {
		t.Fatalf("outsider bumped follower %s term: got %d want %d", targetID, gotTerm, st.Term)
	}
}

func TestRaftProposeConfChangeRejectsCommittedUnappliedRemoveSelf(t *testing.T) {
	c := newTestCluster(t, []string{"n1", "n2", "n3"}, clusterOpts{
		electionTimeout:   500 * time.Millisecond,
		heartbeatInterval: 50 * time.Millisecond,
	})
	for _, id := range []string{"n1", "n2", "n3"} {
		c.startNode(id)
	}
	leader := c.waitLeader(8*time.Second, "")
	leaderID := leader.id
	leaderAddr := leader.addr
	if _, err := leader.node.Propose(context.Background(), []byte("put:seed=1")); err != nil {
		t.Fatalf("Propose seed=1: %v", err)
	}

	leader.node.mu.Lock()
	initialLastConf := leader.node.lastConfIndex
	leader.node.mu.Unlock()

	// 持锁阻塞 drainCommitted，精准复现 Remove(self) 已提交（commitIndex >= lastConfIndex）
	// 但尚未执行 apply 置 removed=true 与退位的微秒级竞态窗口。
	var applyUnlocked atomic.Bool
	leader.node.applyMu.Lock()
	unlockApply := func() {
		if applyUnlocked.CompareAndSwap(false, true) {
			leader.node.applyMu.Unlock()
		}
	}
	defer unlockApply()

	rmCtx, rmCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer rmCancel()
	rmErrCh := make(chan error, 1)
	go func() {
		rmErrCh <- leader.node.ProposeConfChange(rmCtx, ConfChange{
			Type:   ConfChangeRemoveNode,
			NodeID: leaderID,
		})
	}()

	waitUntil(t, 5*time.Second, "Remove(self) commits while drainCommitted is blocked", func() bool {
		leader.node.mu.Lock()
		defer leader.node.mu.Unlock()
		return leader.node.lastConfIndex > initialLastConf && leader.node.commitIndex >= leader.node.lastConfIndex
	})

	leader.node.mu.Lock()
	role := leader.node.role
	active := leader.node.leaderActive
	removed := leader.node.removed
	selfMember := leader.node.isSelfMemberLocked()
	leader.node.mu.Unlock()
	if role != RoleLeader || !active || removed || selfMember {
		t.Fatalf("unexpected window state: role=%s active=%v removed=%v selfMember=%v", role, active, removed, selfMember)
	}

	// 窗口期内再次提议 Add(self) 必须立即返回 ErrNotLeader，绝不能绕过后续自移除退位。
	addCtx, addCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer addCancel()
	err := leader.node.ProposeConfChange(addCtx, ConfChange{
		Type:    ConfChangeAddNode,
		NodeID:  leaderID,
		Address: leaderAddr,
	})
	if !errors.Is(err, ErrNotLeader) {
		t.Fatalf("expected ErrNotLeader during committed-but-unapplied Remove(self) window, got %v", err)
	}

	unlockApply()
	select {
	case rmErr := <-rmErrCh:
		if rmErr != nil {
			t.Fatalf("expected original Remove(self) to succeed, got %v", rmErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Remove(self) completion")
	}
	if leader.node.IsLeader() {
		t.Fatalf("expected leader %s to step down after Remove(self) applied", leaderID)
	}
}

func TestGRPCTransportEvictResetAndAddressChange(t *testing.T) {
	// 启动两个独立 RaftService 测试桩以区分同 ID 重加入前后的实际目标地址。
	var hits1, hits2 atomic.Int64
	startStub := func(counter *atomic.Int64) (string, func()) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen stub: %v", err)
		}
		srv := apiv1.NewServer()
		apiv1.RegisterRaftServiceServer(srv, &stubRaftServer{hits: counter})
		go func() {
			_ = srv.Serve(lis)
		}()
		return lis.Addr().String(), func() {
			srv.Stop()
			_ = lis.Close()
		}
	}

	addr1, stop1 := startStub(&hits1)
	defer stop1()
	addr2, stop2 := startStub(&hits2)
	defer stop2()

	tr := NewGRPCTransport([]grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())})
	defer tr.Close()

	if _, err := tr.AppendEntries(context.Background(), Peer{ID: "p1", Address: addr1}, &apiv1.AppendEntriesReq{Term: 1}); err != nil {
		t.Fatalf("AppendEntries addr1: %v", err)
	}
	if hits1.Load() != 1 || hits2.Load() != 0 {
		t.Fatalf("unexpected hits after addr1 call: h1=%d h2=%d", hits1.Load(), hits2.Load())
	}

	// 同 peer.ID 切换为新地址时必须自动驱逐旧连接并拨号新地址。
	if _, err := tr.AppendEntries(context.Background(), Peer{ID: "p1", Address: addr2}, &apiv1.AppendEntriesReq{Term: 1}); err != nil {
		t.Fatalf("AppendEntries addr2: %v", err)
	}
	if hits1.Load() != 1 || hits2.Load() != 1 {
		t.Fatalf("expected address change to hit addr2, got h1=%d h2=%d", hits1.Load(), hits2.Load())
	}

	// EvictPeer 应释放旧连接但不关闭传输层。
	tr.EvictPeer("p1")
	tr.mu.Lock()
	_, stillCached := tr.conns["p1"]
	tr.mu.Unlock()
	if stillCached {
		t.Fatal("expected EvictPeer to remove cached conn for p1")
	}

	// ResetConns 应清空连接池但保持传输层可继续按需重拨。
	if _, err := tr.AppendEntries(context.Background(), Peer{ID: "p1", Address: addr2}, &apiv1.AppendEntriesReq{Term: 2}); err != nil {
		t.Fatalf("AppendEntries after EvictPeer: %v", err)
	}
	if err := tr.ResetConns(); err != nil {
		t.Fatalf("ResetConns: %v", err)
	}
	if _, err := tr.AppendEntries(context.Background(), Peer{ID: "p1", Address: addr2}, &apiv1.AppendEntriesReq{Term: 3}); err != nil {
		t.Fatalf("AppendEntries after ResetConns: %v", err)
	}
	if hits2.Load() != 3 {
		t.Fatalf("expected 3 hits on addr2 after EvictPeer+ResetConns, got %d", hits2.Load())
	}

	// 已取消的 ctx 应在 getClient 建连前立即返回 ctx.Err()，避免无谓拨号并污染连接池。
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := tr.RequestVote(canceledCtx, Peer{ID: "p-canceled", Address: addr1}, &apiv1.RequestVoteReq{Term: 1}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from RequestVote, got %v", err)
	}
	if _, err := tr.AppendEntries(canceledCtx, Peer{ID: "p-canceled", Address: addr1}, &apiv1.AppendEntriesReq{Term: 1}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from AppendEntries, got %v", err)
	}
	if _, err := tr.InstallSnapshot(canceledCtx, Peer{ID: "p-canceled", Address: addr1}, &apiv1.InstallSnapshotReq{Term: 1}); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from InstallSnapshot, got %v", err)
	}
	tr.mu.Lock()
	_, cachedCanceled := tr.conns["p-canceled"]
	tr.mu.Unlock()
	if cachedCanceled {
		t.Fatal("canceled RPC must not dial or cache connection")
	}

	// 若缓存条目中 addrs 为空，不得复用旧连接，应按当前地址重新拨号。
	tr.mu.Lock()
	tr.addrs["p1"] = ""
	tr.mu.Unlock()
	if _, err := tr.AppendEntries(context.Background(), Peer{ID: "p1", Address: addr1}, &apiv1.AppendEntriesReq{Term: 4}); err != nil {
		t.Fatalf("AppendEntries after empty cached addr: %v", err)
	}
	if hits1.Load() != 2 {
		t.Fatalf("expected empty cached addr to redial addr1, got hits1=%d", hits1.Load())
	}
}

type stubRaftServer struct {
	hits *atomic.Int64
}

func (s *stubRaftServer) RequestVote(_ context.Context, req *apiv1.RequestVoteReq) (*apiv1.RequestVoteResp, error) {
	s.hits.Add(1)
	return &apiv1.RequestVoteResp{Term: req.Term, VoteGranted: true}, nil
}

func (s *stubRaftServer) AppendEntries(_ context.Context, req *apiv1.AppendEntriesReq) (*apiv1.AppendEntriesResp, error) {
	s.hits.Add(1)
	return &apiv1.AppendEntriesResp{Term: req.Term, Success: true}, nil
}

func (s *stubRaftServer) InstallSnapshot(_ context.Context, req *apiv1.InstallSnapshotReq) (*apiv1.InstallSnapshotResp, error) {
	s.hits.Add(1)
	return &apiv1.InstallSnapshotResp{Term: req.Term, Accepted: true}, nil
}
