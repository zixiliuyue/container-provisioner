package raft

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log"
	"math/rand"
	"sort"
	"sync"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type peerState struct {
	peer           Peer
	matchIndex     uint64
	nextIndex      uint64
	lastAckAt      time.Time
	triggerCh      chan struct{}
	hbCh           chan struct{}
	stopCh         chan struct{}
	ctx            context.Context
	cancel         context.CancelFunc
	workersStarted bool
	closed         bool
}

func newPeerState(p Peer, nextIndex uint64) *peerState {
	return &peerState{
		peer:      p,
		nextIndex: nextIndex,
		triggerCh: make(chan struct{}, 1),
		hbCh:      make(chan struct{}, 1),
		stopCh:    make(chan struct{}),
	}
}

type proposalResult struct {
	resp []byte
	err  error
}

type proposalWaiter struct {
	term uint64
	ch   chan proposalResult
}

type readRequest struct {
	term  uint64
	index uint64
	done  chan error
}

type leaderChangeEvent struct {
	isLeader bool
	term     uint64
}

type snapshotStaging struct {
	leaderID          string
	lastIncludedIndex uint64
	lastIncludedTerm  uint64
	data              []byte
}

// Node 是纯 Go 实现的单组 Raft 共识节点，支持 PreVote、当前任期 NoOp 激活屏障、
// CheckQuorum 失联退位、ReadIndex 批量心跳线性一致读、单步动态成员变更、CRC32 WAL 与分块快照同步。
//
// 严格锁序（严禁逆序获取，防止死锁）：
//  1. applyMu：串行化 StateMachine.Apply / Snapshot / Restore 及自动压缩触发；
//  2. persistMu：串行化 WAL/快照落盘与对应的任期/投票/日志状态变更，确保低任期写不会覆盖高任期；
//  3. mu：纯内存叶子锁，保护角色、任期、成员配置、commitIndex、appliedIndex、等待队列等元数据。
//
// 约束：mu 与 storage.metaMu 均不得在磁盘 fsync、网络 RPC、连接关闭、StateMachine 回调或 OnLeaderChange 期间持有。
type Node struct {
	cfg       Config
	sm        StateMachine
	storage   *raftStorage
	transport Transport
	// initialPeers 保存启动静态配置（仅在旧版 v1 快照无成员元数据时作只读回退，不可原地修改）。
	initialPeers []Peer

	applyMu   sync.Mutex
	persistMu sync.Mutex

	// snapRecvMu 仅保护入站分块快照的临时拼装缓冲，绝不与 applyMu/persistMu/mu 嵌套持有。
	snapRecvMu sync.Mutex
	snapRecv   snapshotStaging

	mu          sync.Mutex
	started     bool
	stopped     bool
	selfAddr    string
	peerMap     map[string]Peer
	peerList    []Peer
	clusterSize int
	quorum      int
	// committedPeers 严格对应 appliedIndex 的已提交全量成员集合（含本节点若在配置内）。
	committedPeers []Peer
	// committedConfIndex 记录最近一条已提交并应用的 EntryConfChange 索引，用于日志截断回滚计算。
	committedConfIndex uint64
	// activePeers 严格对应当前日志最新可见的单步成员配置（已包含尚未提交但已即时采纳的 C_new）。
	activePeers   []Peer
	lastConfIndex uint64
	removed       bool
	role          Role
	term          uint64
	votedFor      string
	leaderID      string
	leaderAddr    string
	leaderActive  bool
	noopIndex     uint64
	commitIndex   uint64
	appliedIndex  uint64
	snapshotIndex uint64
	snapshotTerm  uint64
	// nextCompactAt 记录自动压缩失败后的退避水位，避免 WAL 故障时每应用一条日志都同步刷盘重试。
	nextCompactAt     uint64
	lastLeaderContact time.Time
	lastVoteGrantedAt time.Time
	lastElectionReset time.Time
	peers             map[string]*peerState
	pendingProposals  map[uint64]*proposalWaiter
	pendingReads      []*readRequest
	// applyWaitCh 采用“关闭并替换”广播模式，使 ReadIndex 等待者在 appliedIndex 推进时立即唤醒。
	applyWaitCh chan struct{}

	// callbackMu 保护有序回调队列，保证 OnLeaderChange 按严格因果顺序投递且入队永不阻塞。
	callbackMu     sync.Mutex
	callbackQueue  []leaderChangeEvent
	callbackSigCh  chan struct{}
	callbackStopCh chan struct{}
	callbackWg     sync.WaitGroup

	applyCh       chan struct{}
	readTriggerCh chan struct{}
	stopCh        chan struct{}
	ctx           context.Context
	cancel        context.CancelFunc
	wg            sync.WaitGroup
}

// NewNode 校验配置、打开持久化存储并完成启动期 v1/v2 快照恢复与 WAL 成员配置回放。
func NewNode(cfg Config, sm StateMachine) (*Node, error) {
	if sm == nil {
		return nil, errors.New("raft: state machine is required")
	}
	normCfg, err := cfg.normalize()
	if err != nil {
		return nil, err
	}

	storage, err := openRaftStorage(normCfg.DataDir)
	if err != nil {
		return nil, err
	}

	snapIdx, snapTerm, snapPeers, snapData, err := storage.LoadSnapshotWithPeers()
	if err != nil {
		_ = storage.Close()
		return nil, err
	}
	if snapIdx > 0 {
		// 启动阶段尚未开启 goroutine，直接恢复快照确保节点重启后立即可观测一致状态机。
		if err := sm.Restore(snapIdx, snapTerm, snapData); err != nil {
			_ = storage.Close()
			return nil, err
		}
	}

	initialPeers := normalizePeersIncludeSelf(normCfg.NodeID, normCfg.Peers)
	var committedPeers []Peer
	if len(snapPeers) > 0 {
		// v2 快照持久化了已提交权威成员配置，重启时必须优先采用并忽略可能已过期的静态 cfg.Peers。
		committedPeers = normalizePeersExact(snapPeers)
	} else {
		committedPeers = clonePeers(initialPeers)
	}

	var selfAddr string
	for _, p := range initialPeers {
		if p.ID == normCfg.NodeID {
			selfAddr = p.Address
			break
		}
	}

	tr := normCfg.Transport
	if tr == nil {
		tr = NewGRPCTransport(normCfg.DialOpts)
	}

	hs := storage.HardState()
	now := time.Now()
	n := &Node{
		cfg:               normCfg,
		sm:                sm,
		storage:           storage,
		transport:         tr,
		initialPeers:      initialPeers,
		selfAddr:          selfAddr,
		peerMap:           make(map[string]Peer),
		committedPeers:    committedPeers,
		activePeers:       clonePeers(committedPeers),
		role:              RoleFollower,
		term:              hs.CurrentTerm,
		votedFor:          hs.VotedFor,
		commitIndex:       snapIdx,
		appliedIndex:      snapIdx,
		snapshotIndex:     snapIdx,
		snapshotTerm:      snapTerm,
		lastElectionReset: now,
		peers:             make(map[string]*peerState),
		pendingProposals:  make(map[uint64]*proposalWaiter),
		applyWaitCh:       make(chan struct{}),
		callbackSigCh:     make(chan struct{}, 1),
		callbackStopCh:    make(chan struct{}),
		applyCh:           make(chan struct{}, 1),
		readTriggerCh:     make(chan struct{}, 1),
		stopCh:            make(chan struct{}),
	}
	if _, err := n.recomputeActiveMembershipLocked(true); err != nil {
		_ = storage.Close()
		return nil, err
	}
	return n, nil
}

// ResetTransportConns 清空并关闭底层 Raft 传输连接池但不停止节点，供 TLS 证书轮换等场景触发按需重拨。
func (n *Node) ResetTransportConns() error {
	return n.transport.ResetConns()
}

// RegisterOnGRPC 将 RaftService 服务端路由注册到共享的 gRPC Server。
func (n *Node) RegisterOnGRPC(s *grpc.Server) {
	apiv1.RegisterRaftServiceServer(s, n)
}

// Start 启动选举、心跳/CheckQuorum、日志应用、ReadIndex 确认、回调投递及各成员复制协程。
func (n *Node) Start(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return ErrStopped
	}
	if n.started {
		n.mu.Unlock()
		return nil
	}
	n.started = true
	n.ctx, n.cancel = context.WithCancel(ctx)
	n.lastElectionReset = time.Now()

	n.callbackWg.Add(1)
	go n.callbackLoop()

	// 在持有 n.mu 期间统一注册 wg 并拉起成员协程，确保与 addPeerLocked/Stop 互斥，杜绝 WaitGroup 竞态。
	n.wg.Add(4)
	go n.electionLoop()
	go n.heartbeatLoop()
	go n.applyLoop()
	go n.readIndexLoop()

	for _, ps := range n.peers {
		n.startPeerWorkersLocked(ps)
	}
	n.mu.Unlock()
	return nil
}

// Stop 幂等停止全部后台协程、唤醒等待者、排空领导权回调并安全关闭传输层与 WAL。
func (n *Node) Stop() {
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return
	}
	n.stopped = true
	started := n.started
	cancel := n.cancel
	wasActive := n.leaderActive
	curTerm := n.term
	// 停止时立即取消激活态并拒绝后续读写；等待者一律收到 ErrStopped 而非 ErrNotLeader，
	// 同时若此前处于激活态且 callbackLoop 已启动，补发成对的 OnLeaderChange(false, term) 退位通知。
	n.leaderActive = false
	n.noopIndex = 0
	n.role = RoleFollower
	close(n.stopCh)
	n.failWaitersLocked(ErrStopped)
	n.broadcastApplyLocked()
	if wasActive && started {
		n.enqueueLeaderChange(false, curTerm)
	}
	n.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if started {
		n.wg.Wait()
		close(n.callbackStopCh)
		n.callbackWg.Wait()
	}

	_ = n.transport.Close()

	// 等待全部内部协程退出后，按 applyMu -> persistMu 锁序关闭存储，防止在途入站 RPC 访问已关闭 WAL。
	n.applyMu.Lock()
	n.persistMu.Lock()
	_ = n.storage.Close()
	n.persistMu.Unlock()
	n.applyMu.Unlock()
}

// IsLeader 仅当节点处于 Leader 角色且当前任期 NoOp 屏障已应用时返回 true。
func (n *Node) IsLeader() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return !n.stopped && n.role == RoleLeader && n.leaderActive
}

// LeaderHint 返回当前已知 Leader 的 ID 与地址；未知时返回空串。
func (n *Node) LeaderHint() (id, addr string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderID, n.leaderAddr
}

// Status 返回节点当前只读运行态快照，不阻塞于磁盘 fsync 或网络 RPC。
func (n *Node) Status() Status {
	now := time.Now()
	n.mu.Lock()
	st := Status{
		NodeID:        n.cfg.NodeID,
		Role:          n.role,
		Term:          n.term,
		LeaderID:      n.leaderID,
		LeaderAddr:    n.leaderAddr,
		CommitIndex:   n.commitIndex,
		AppliedIndex:  n.appliedIndex,
		LastLogIndex:  n.storage.LastIndex(),
		SnapshotIndex: n.snapshotIndex,
		Peers:         make([]PeerHealth, 0, len(n.peerList)),
	}
	for _, p := range n.peerList {
		ps := n.peers[p.ID]
		if ps == nil {
			continue
		}
		healthy := false
		if n.role == RoleLeader && !ps.lastAckAt.IsZero() && now.Sub(ps.lastAckAt) <= n.cfg.ElectionTimeout {
			healthy = true
		} else if n.role != RoleLeader && p.ID == n.leaderID && !n.lastLeaderContact.IsZero() && now.Sub(n.lastLeaderContact) <= n.cfg.ElectionTimeout {
			healthy = true
		}
		st.Peers = append(st.Peers, PeerHealth{
			ID:         p.ID,
			Address:    p.Address,
			MatchIndex: ps.matchIndex,
			NextIndex:  ps.nextIndex,
			LastAckAt:  ps.lastAckAt,
			Healthy:    healthy,
		})
	}
	n.mu.Unlock()
	return st
}

// Propose 将业务命令提交至 Raft 日志并等待多数派提交且本地状态机应用完成。
// 若节点不是已激活的 Leader（含 NoOp 未完成阶段），立即返回携带 LeaderHint 的 NotLeaderError。
func (n *Node) Propose(ctx context.Context, data []byte) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	payload := make([]byte, len(data))
	copy(payload, data)

	n.persistMu.Lock()
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		n.persistMu.Unlock()
		return nil, ErrStopped
	}
	if n.role != RoleLeader || !n.leaderActive || n.removed {
		err := &NotLeaderError{LeaderID: n.leaderID, LeaderAddr: n.leaderAddr}
		n.mu.Unlock()
		n.persistMu.Unlock()
		return nil, err
	}
	term := n.term
	nextIdx := n.storage.LastIndex() + 1
	waiter := &proposalWaiter{term: term, ch: make(chan proposalResult, 1)}
	// 先注册 waiter 再落盘并触发复制，确保应用协程在提交完成后一定能找到对应通知通道。
	n.pendingProposals[nextIdx] = waiter
	n.mu.Unlock()

	entry := apiv1.RaftLogEntry{
		Index: nextIdx,
		Term:  term,
		Type:  EntryCommand,
		Data:  payload,
	}
	if err := n.storage.AppendEntries([]apiv1.RaftLogEntry{entry}); err != nil {
		n.mu.Lock()
		delete(n.pendingProposals, nextIdx)
		n.mu.Unlock()
		n.persistMu.Unlock()
		return nil, err
	}

	n.mu.Lock()
	if n.clusterSize == 1 && n.isSelfMemberLocked() && n.role == RoleLeader && n.term == term {
		if nextIdx > n.commitIndex {
			n.commitIndex = nextIdx
			n.signalApply()
		}
	}
	n.mu.Unlock()
	n.persistMu.Unlock()

	n.triggerAllPeers()

	select {
	case res := <-waiter.ch:
		return res.resp, res.err
	case <-ctx.Done():
		n.mu.Lock()
		if cur, ok := n.pendingProposals[nextIdx]; ok && cur == waiter {
			delete(n.pendingProposals, nextIdx)
		}
		n.mu.Unlock()
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return nil, ErrTimeout
		}
		return nil, ctx.Err()
	case <-n.stopCh:
		return nil, ErrStopped
	}
}

// ProposeConfChange 执行单步动态成员变更（Raft thesis §4.1）：
// 要求当前节点为已激活 Leader 且上一笔成员变更已提交（commitIndex >= lastConfIndex），
// 追加 EntryConfChange 后立即切换至 C_new 并等待多数派提交；超时不清除 lastConfIndex，防止重叠变更引发脑裂。
func (n *Node) ProposeConfChange(ctx context.Context, cc ConfChange) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if cc.NodeID == "" {
		return fmt.Errorf("%w: node id is required", ErrInvalidConfChange)
	}
	switch cc.Type {
	case ConfChangeAddNode:
		if cc.Address == "" {
			return fmt.Errorf("%w: address is required for add_node", ErrInvalidConfChange)
		}
	case ConfChangeRemoveNode:
	default:
		return fmt.Errorf("%w: unknown conf change type %q", ErrInvalidConfChange, cc.Type)
	}

	payload, err := json.Marshal(cc)
	if err != nil {
		return fmt.Errorf("%w: marshal conf change: %v", ErrInvalidConfChange, err)
	}

	n.persistMu.Lock()
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		n.persistMu.Unlock()
		return ErrStopped
	}
	// 自移除移出 activePeers 后（含 Remove(self) 已提交但 drainCommitted 尚未置 removed=true 的竞态窗口），
	// 必须立即拒绝新的拓扑变更提议（普通 Propose/ReadIndex 仍按 Raft §4.2.2 语义收口），
	// 防止后续追加 Add(self) 绕过 drainCommitted 中的自移除退位检查。
	if n.role != RoleLeader || !n.leaderActive || n.removed || !n.isSelfMemberLocked() {
		err := &NotLeaderError{LeaderID: n.leaderID, LeaderAddr: n.leaderAddr}
		n.mu.Unlock()
		n.persistMu.Unlock()
		return err
	}
	// 单步门控：存在未提交成员变更时拒绝并发重叠变更，确保新旧配置始终保持多数派交集。
	if n.commitIndex < n.lastConfIndex {
		n.mu.Unlock()
		n.persistMu.Unlock()
		return ErrConfChangePending
	}
	switch cc.Type {
	case ConfChangeAddNode:
		if n.isMemberLocked(cc.NodeID) {
			n.mu.Unlock()
			n.persistMu.Unlock()
			return fmt.Errorf("%w: %s", ErrPeerAlreadyExists, cc.NodeID)
		}
	case ConfChangeRemoveNode:
		if !n.isMemberLocked(cc.NodeID) {
			n.mu.Unlock()
			n.persistMu.Unlock()
			return fmt.Errorf("%w: %s", ErrPeerNotFound, cc.NodeID)
		}
		if len(n.activePeers) <= 1 {
			n.mu.Unlock()
			n.persistMu.Unlock()
			return fmt.Errorf("%w: cannot remove last remaining voting member", ErrInvalidConfChange)
		}
	}

	term := n.term
	nextIdx := n.storage.LastIndex() + 1
	waiter := &proposalWaiter{term: term, ch: make(chan proposalResult, 1)}
	n.pendingProposals[nextIdx] = waiter
	n.mu.Unlock()

	entry := apiv1.RaftLogEntry{
		Index: nextIdx,
		Term:  term,
		Type:  EntryConfChange,
		Data:  payload,
	}
	if err := n.storage.AppendEntries([]apiv1.RaftLogEntry{entry}); err != nil {
		n.mu.Lock()
		delete(n.pendingProposals, nextIdx)
		n.mu.Unlock()
		n.persistMu.Unlock()
		return err
	}

	n.mu.Lock()
	// 追加成功后立即采纳 C_new（新成员 nextIndex 从 1 开始，若本地已有快照则自动转入 InstallSnapshot v2）。
	nextActive := applyConfChange(n.activePeers, cc)
	n.lastConfIndex = nextIdx
	evictIDs := n.applyActiveMembershipLocked(nextActive, 1)
	if n.clusterSize == 1 && n.isSelfMemberLocked() && n.role == RoleLeader && n.term == term && nextIdx > n.commitIndex {
		n.commitIndex = nextIdx
		n.signalApply()
	}
	n.mu.Unlock()
	n.persistMu.Unlock()

	for _, id := range evictIDs {
		n.transport.EvictPeer(id)
	}
	n.triggerAllPeers()
	n.triggerAllHeartbeats()

	select {
	case res := <-waiter.ch:
		return res.err
	case <-ctx.Done():
		n.mu.Lock()
		if cur, ok := n.pendingProposals[nextIdx]; ok && cur == waiter {
			delete(n.pendingProposals, nextIdx)
		}
		n.mu.Unlock()
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return ErrTimeout
		}
		return ctx.Err()
	case <-n.stopCh:
		return ErrStopped
	}
}

// ReadIndex 执行线性一致读屏障：通过一轮可批量的多数派心跳确认当前节点仍为合法 Leader，
// 并阻塞等待本地状态机至少应用至请求时刻的 commitIndex。
func (n *Node) ReadIndex(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return ErrStopped
	}
	if n.role != RoleLeader || !n.leaderActive || n.removed {
		err := &NotLeaderError{LeaderID: n.leaderID, LeaderAddr: n.leaderAddr}
		n.mu.Unlock()
		return err
	}
	req := &readRequest{
		term:  n.term,
		index: n.commitIndex,
		done:  make(chan error, 1),
	}
	n.pendingReads = append(n.pendingReads, req)
	n.mu.Unlock()

	n.signalRead()

	select {
	case err := <-req.done:
		if err != nil {
			return err
		}
	case <-ctx.Done():
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return ErrTimeout
		}
		return ctx.Err()
	case <-n.stopCh:
		return ErrStopped
	}

	// 心跳确认多数派后，仍需等待本地 appliedIndex 追上请求时刻的 commitIndex。
	for {
		n.mu.Lock()
		if n.stopped {
			n.mu.Unlock()
			return ErrStopped
		}
		if n.role != RoleLeader || n.term != req.term || !n.leaderActive || n.removed {
			err := &NotLeaderError{LeaderID: n.leaderID, LeaderAddr: n.leaderAddr}
			n.mu.Unlock()
			return err
		}
		if n.appliedIndex >= req.index {
			n.mu.Unlock()
			return nil
		}
		waitCh := n.applyWaitCh
		n.mu.Unlock()

		select {
		case <-waitCh:
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return ErrTimeout
			}
			return ctx.Err()
		case <-n.stopCh:
			return ErrStopped
		}
	}
}

// RequestVote 处理入站 PreVote 与正式投票 RPC。
// PreVote 分支严格保证不修改 CurrentTerm/VotedFor，且若租约窗口内收到过合法 Leader 联系则直接拒绝，
// 防止孤立节点扰动正常运行的集群任期。
func (n *Node) RequestVote(_ context.Context, req *apiv1.RequestVoteReq) (*apiv1.RequestVoteResp, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is nil")
	}

	// PreVote 快路径：不改写 CurrentTerm/VotedFor、不落盘，避免阻塞在 WAL 压缩或批量追加 fsync 上。
	if req.PreVote {
		now := time.Now()
		n.mu.Lock()
		if n.stopped {
			n.mu.Unlock()
			return nil, status.Error(codes.Unavailable, ErrStopped.Error())
		}
		curTerm := n.term
		curRole := n.role
		curLeader := n.leaderID
		lastContact := n.lastLeaderContact
		lastVoteGranted := n.lastVoteGrantedAt
		// 只要当前活跃配置非空，一律拒绝非成员候选人（不受 n.removed 影响），阻止被摘除节点扰动活跃集群。
		if len(n.activePeers) > 0 && !n.isMemberLocked(req.CandidateID) {
			n.mu.Unlock()
			return &apiv1.RequestVoteResp{Term: curTerm, VoteGranted: false}, nil
		}
		n.mu.Unlock()

		hasLeaderLease := curRole == RoleLeader ||
			(curLeader != "" && !lastContact.IsZero() && now.Sub(lastContact) < n.cfg.ElectionTimeout)
		// 刚投出正式选票后的 ElectionTimeout 宽限期内同样拒绝 PreVote，
		// 避免新当选 Leader 正在 fsync NoOp 时被另一节点提前抢占抬高 Term。
		inVoteGrace := !lastVoteGranted.IsZero() && now.Sub(lastVoteGranted) < n.cfg.ElectionTimeout
		if req.Term < curTerm || hasLeaderLease || inVoteGrace {
			return &apiv1.RequestVoteResp{Term: curTerm, VoteGranted: false}, nil
		}
		upToDate := n.isCandidateLogUpToDate(req.LastLogIndex, req.LastLogTerm)
		return &apiv1.RequestVoteResp{Term: curTerm, VoteGranted: upToDate}, nil
	}

	n.persistMu.Lock()
	defer n.persistMu.Unlock()

	now := time.Now()
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return nil, status.Error(codes.Unavailable, ErrStopped.Error())
	}
	curTerm := n.term
	curRole := n.role
	curLeader := n.leaderID
	lastContact := n.lastLeaderContact
	// 必须在检查 req.Term > curTerm 并触发退位之前拦截非成员候选人（不受 n.removed 影响），避免已移除节点凭高任期抬高集群 Term。
	if len(n.activePeers) > 0 && !n.isMemberLocked(req.CandidateID) {
		n.mu.Unlock()
		return &apiv1.RequestVoteResp{Term: curTerm, VoteGranted: false}, nil
	}
	n.mu.Unlock()

	hasLeaderLease := curRole == RoleLeader ||
		(curLeader != "" && !lastContact.IsZero() && now.Sub(lastContact) < n.cfg.ElectionTimeout)

	// 正式投票：若请求任期更小直接拒绝；若租约期内存在活跃 Leader 也忽略干扰投票。
	if req.Term < curTerm {
		return &apiv1.RequestVoteResp{Term: curTerm, VoteGranted: false}, nil
	}
	if hasLeaderLease {
		return &apiv1.RequestVoteResp{Term: curTerm, VoteGranted: false}, nil
	}

	if req.Term > curTerm {
		if err := n.becomeFollowerLocked(req.Term, "", ""); err != nil {
			return nil, err
		}
		curTerm = req.Term
	}

	n.mu.Lock()
	votedFor := n.votedFor
	n.mu.Unlock()

	upToDate := n.isCandidateLogUpToDate(req.LastLogIndex, req.LastLogTerm)
	if (votedFor == "" || votedFor == req.CandidateID) && upToDate {
		// 必须在回复 VoteGranted=true 之前同步持久化投票记录，防止重启双投。
		if err := n.storage.SaveHardState(HardState{
			CurrentTerm: curTerm,
			VotedFor:    req.CandidateID,
		}); err != nil {
			return nil, err
		}
		n.mu.Lock()
		n.votedFor = req.CandidateID
		// 本任期已向他人投出正式选票，必须退回 Follower，防止进行中的 PreVote 随后升任期覆盖本次投票承诺。
		n.role = RoleFollower
		now := time.Now()
		n.lastVoteGrantedAt = now
		n.lastElectionReset = now
		n.mu.Unlock()
		return &apiv1.RequestVoteResp{Term: curTerm, VoteGranted: true}, nil
	}
	return &apiv1.RequestVoteResp{Term: curTerm, VoteGranted: false}, nil
}

// AppendEntries 处理入站心跳与日志复制 RPC，支持 ConflictTerm/ConflictIndex 快速回退。
func (n *Node) AppendEntries(_ context.Context, req *apiv1.AppendEntriesReq) (*apiv1.AppendEntriesResp, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is nil")
	}

	// 空心跳快路径：同任期 Follower 不需落盘，避免压缩或批量写入 fsync 期间阻塞心跳而误触发 Leader 退位。
	if len(req.Entries) == 0 {
		n.mu.Lock()
		if !n.stopped && n.role == RoleFollower && n.term == req.Term {
			now := time.Now()
			n.leaderID = req.LeaderID
			n.leaderAddr = n.peerAddrLocked(req.LeaderID)
			n.lastLeaderContact = now
			n.lastElectionReset = now
			n.mu.Unlock()
			failResp, _, commitLimit, ok := n.matchAppendEntriesPrevLog(req, req.Term)
			if !ok {
				return failResp, nil
			}
			n.advanceFollowerCommit(req.LeaderCommit, commitLimit, true, req.Term)
			return &apiv1.AppendEntriesResp{Term: req.Term, Success: true}, nil
		}
		n.mu.Unlock()
	}

	n.persistMu.Lock()
	var evictIDs []string
	defer func() {
		n.persistMu.Unlock()
		for _, id := range evictIDs {
			n.transport.EvictPeer(id)
		}
	}()

	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return nil, status.Error(codes.Unavailable, ErrStopped.Error())
	}
	curTerm := n.term
	curRole := n.role
	n.mu.Unlock()

	if req.Term < curTerm {
		return &apiv1.AppendEntriesResp{Term: curTerm, Success: false}, nil
	}

	leaderAddr := n.peerAddr(req.LeaderID)
	now := time.Now()
	if req.Term > curTerm || curRole != RoleFollower {
		if err := n.becomeFollowerLocked(req.Term, req.LeaderID, leaderAddr); err != nil {
			return nil, err
		}
		curTerm = req.Term
	}
	n.mu.Lock()
	n.leaderID = req.LeaderID
	n.leaderAddr = leaderAddr
	n.lastLeaderContact = now
	n.lastElectionReset = now
	n.mu.Unlock()

	failResp, baseIndex, commitLimit, ok := n.matchAppendEntriesPrevLog(req, curTerm)
	if !ok {
		return failResp, nil
	}

	// 逐条比对：仅在发现首个任期冲突时才截断后缀并追加剩余条目，
	// 防止乱序到达的旧 AppendEntries 误删已匹配的新后缀。
	// 一旦发生后缀截断或追加了 EntryConfChange，必须按 committedPeers + WAL 剩余条目重算活跃成员集合。
	membershipDirty := false
	if len(req.Entries) > 0 {
		for i, incoming := range req.Entries {
			if incoming.Index <= baseIndex {
				continue
			}
			curLast := n.storage.LastIndex()
			if incoming.Index > curLast {
				if err := n.storage.AppendEntries(req.Entries[i:]); err != nil {
					return nil, err
				}
				if hasConfChangeEntry(req.Entries[i:]) {
					membershipDirty = true
				}
				break
			}
			existingTerm, err := n.storage.Term(incoming.Index)
			if err != nil {
				return nil, err
			}
			if existingTerm != incoming.Term {
				if err := n.storage.TruncateSuffix(incoming.Index - 1); err != nil {
					return nil, err
				}
				membershipDirty = true
				if err := n.storage.AppendEntries(req.Entries[i:]); err != nil {
					// 截断已落盘而后续追加失败时仍须立即回滚活跃成员，防止内存态残留已删除的 C_new。
					var rbErr error
					n.mu.Lock()
					evictIDs, rbErr = n.recomputeActiveMembershipLocked(false)
					n.mu.Unlock()
					if rbErr != nil {
						log.Printf("raft node=%s: rollback active membership after append failure failed: %v", n.cfg.NodeID, rbErr)
					}
					return nil, err
				}
				break
			}
		}
	}
	if membershipDirty {
		var rcErr error
		n.mu.Lock()
		evictIDs, rcErr = n.recomputeActiveMembershipLocked(false)
		n.mu.Unlock()
		if rcErr != nil {
			log.Printf("raft node=%s: recompute active membership after AppendEntries failed: %v", n.cfg.NodeID, rcErr)
			return nil, rcErr
		}
	}

	matchIdx := commitLimit
	if len(req.Entries) > 0 {
		matchIdx = req.Entries[len(req.Entries)-1].Index
	}
	n.advanceFollowerCommit(req.LeaderCommit, matchIdx, false, 0)
	return &apiv1.AppendEntriesResp{Term: curTerm, Success: true}, nil
}

// InstallSnapshot 接收 Leader 分块发送的快照，校验 Offset 单调递增；
// 收齐末片后依次执行“原子落盘 raft.snap + 重写 raft.wal -> sm.Restore -> 推进 snapshot/commit/appliedIndex”。
func (n *Node) InstallSnapshot(_ context.Context, req *apiv1.InstallSnapshotReq) (*apiv1.InstallSnapshotResp, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request is nil")
	}

	n.persistMu.Lock()
	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		n.persistMu.Unlock()
		return nil, status.Error(codes.Unavailable, ErrStopped.Error())
	}
	curTerm := n.term
	curRole := n.role
	n.mu.Unlock()

	if req.Term < curTerm {
		n.persistMu.Unlock()
		return &apiv1.InstallSnapshotResp{Term: curTerm, Accepted: false}, nil
	}

	leaderAddr := n.peerAddr(req.LeaderID)
	now := time.Now()
	if req.Term > curTerm || curRole != RoleFollower {
		if err := n.becomeFollowerLocked(req.Term, req.LeaderID, leaderAddr); err != nil {
			n.persistMu.Unlock()
			return nil, err
		}
		curTerm = req.Term
	}
	n.mu.Lock()
	n.leaderID = req.LeaderID
	n.leaderAddr = leaderAddr
	n.lastLeaderContact = now
	n.lastElectionReset = now
	curSnapIdx := n.snapshotIndex
	curAppliedIdx := n.appliedIndex
	n.mu.Unlock()
	n.persistMu.Unlock()

	// 幂等忽略已不新于本地快照基线或已应用水位的旧快照，防止落后快照将状态机回滚到历史状态。
	if req.LastIncludedIndex <= curSnapIdx || req.LastIncludedIndex <= curAppliedIdx {
		n.snapRecvMu.Lock()
		n.snapRecv = snapshotStaging{}
		n.snapRecvMu.Unlock()
		return &apiv1.InstallSnapshotResp{Term: curTerm, Accepted: true}, nil
	}

	// 校验并缓存分片偏移，防止丢片/乱序拼出损坏快照或超大快照在拼装阶段耗尽内存。
	var (
		fullData []byte
		tooLarge bool
	)
	n.snapRecvMu.Lock()
	if req.Offset == 0 {
		if uint64(len(req.Data)) > maxSnapshotLen {
			n.snapRecv = snapshotStaging{}
			tooLarge = true
		} else {
			n.snapRecv = snapshotStaging{
				leaderID:          req.LeaderID,
				lastIncludedIndex: req.LastIncludedIndex,
				lastIncludedTerm:  req.LastIncludedTerm,
				data:              append([]byte(nil), req.Data...),
			}
		}
	} else {
		valid := n.snapRecv.leaderID == req.LeaderID &&
			n.snapRecv.lastIncludedIndex == req.LastIncludedIndex &&
			n.snapRecv.lastIncludedTerm == req.LastIncludedTerm &&
			uint64(len(n.snapRecv.data)) == req.Offset
		if !valid {
			n.snapRecvMu.Unlock()
			return &apiv1.InstallSnapshotResp{Term: curTerm, Accepted: false}, nil
		}
		if uint64(len(req.Data)) > maxSnapshotLen || uint64(len(n.snapRecv.data))+uint64(len(req.Data)) > maxSnapshotLen {
			n.snapRecv = snapshotStaging{}
			tooLarge = true
		} else {
			n.snapRecv.data = append(n.snapRecv.data, req.Data...)
		}
	}
	if !tooLarge && req.Done {
		fullData = n.snapRecv.data
		n.snapRecv = snapshotStaging{}
	}
	n.snapRecvMu.Unlock()
	if tooLarge {
		return nil, status.Errorf(codes.ResourceExhausted, "raft snapshot size exceeds max %d", maxSnapshotLen)
	}

	if !req.Done {
		return &apiv1.InstallSnapshotResp{Term: curTerm, Accepted: true}, nil
	}

	// 严格遵守 applyMu -> persistMu -> mu 锁序，与 applyLoop 互斥执行 Compact 与 sm.Restore。
	n.applyMu.Lock()
	defer n.applyMu.Unlock()

	n.mu.Lock()
	if n.stopped {
		n.mu.Unlock()
		return nil, status.Error(codes.Unavailable, ErrStopped.Error())
	}
	if req.LastIncludedIndex <= n.snapshotIndex || req.LastIncludedIndex <= n.appliedIndex {
		n.mu.Unlock()
		return &apiv1.InstallSnapshotResp{Term: curTerm, Accepted: true}, nil
	}
	incomingPeers := peerStatusesToPeers(req.Peers)
	// 必须在过滤空 ID 后再判断是否存在有效入站成员，防止全空 ID 切片误覆盖 committedConfIndex。
	hasIncomingPeers := len(incomingPeers) > 0
	peersToSave := incomingPeers
	if !hasIncomingPeers {
		// 对端未携带有效 Peers（如兼容路径）时保留本地已提交成员配置，防止将 raft.snap v2 元数据清空。
		peersToSave = clonePeers(n.committedPeers)
	}
	n.mu.Unlock()

	// 先原子持久化 raft.snap v2（不占 persistMu，缩短复制阻塞窗口），再持 persistMu 裁剪旧 WAL，
	// 最后回调状态机恢复；即使恢复期间崩溃，重启后仍可由完整 raft.snap v2 重试恢复。
	if err := n.storage.saveSnapshotWithPeersAtomic(req.LastIncludedIndex, req.LastIncludedTerm, peersToSave, fullData); err != nil {
		return nil, err
	}
	n.persistMu.Lock()
	err := n.storage.commitCompactWAL(req.LastIncludedIndex, req.LastIncludedTerm)
	n.persistMu.Unlock()
	if err != nil {
		return nil, err
	}

	if err := n.sm.Restore(req.LastIncludedIndex, req.LastIncludedTerm, fullData); err != nil {
		return nil, err
	}

	n.mu.Lock()
	if req.LastIncludedIndex > n.snapshotIndex {
		n.snapshotIndex = req.LastIncludedIndex
		n.snapshotTerm = req.LastIncludedTerm
		n.nextCompactAt = 0
	}
	if req.LastIncludedIndex > n.commitIndex {
		n.commitIndex = req.LastIncludedIndex
	}
	if req.LastIncludedIndex > n.appliedIndex {
		n.appliedIndex = req.LastIncludedIndex
	}
	if hasIncomingPeers {
		n.committedPeers = clonePeers(peersToSave)
		n.committedConfIndex = req.LastIncludedIndex
	}
	// 快照裁剪可能丢弃了冲突后缀中的未提交 EntryConfChange，也可能保留了后续合法配置条目，统一重算活跃视图与 removed。
	evictIDs, rcErr := n.recomputeActiveMembershipLocked(true)
	n.broadcastApplyLocked()
	n.mu.Unlock()
	for _, id := range evictIDs {
		n.transport.EvictPeer(id)
	}
	if rcErr != nil {
		log.Printf("raft node=%s: recompute active membership after InstallSnapshot failed: %v", n.cfg.NodeID, rcErr)
		return nil, rcErr
	}
	n.signalApply()

	return &apiv1.InstallSnapshotResp{Term: curTerm, Accepted: true}, nil
}

func (n *Node) isCandidateLogUpToDate(candIdx, candTerm uint64) bool {
	lastIdx, lastTerm := n.storage.LastLogIndexTerm()
	if candTerm != lastTerm {
		return candTerm > lastTerm
	}
	return candIdx >= lastIdx
}

// matchAppendEntriesPrevLog 统一校验 AppendEntries 的 PrevLogIndex/PrevLogTerm，
// 供常规复制路径与空心跳快路径共用，避免两处语义漂移。
// 当 PrevLogIndex < baseIndex 且为纯心跳时，仅允许提交水位钳位至 baseIndex（已由快照保证提交），
// 绝不可按未校验的 lastIndex 推进，防止分叉旧后缀被误应用。
func (n *Node) matchAppendEntriesPrevLog(req *apiv1.AppendEntriesReq, term uint64) (failResp *apiv1.AppendEntriesResp, baseIndex, commitLimit uint64, ok bool) {
	baseIndex = n.storage.BaseIndex()
	lastIndex := n.storage.LastIndex()
	if req.PrevLogIndex < baseIndex {
		if len(req.Entries) == 0 {
			return nil, baseIndex, baseIndex, true
		}
		return &apiv1.AppendEntriesResp{
			Term:          term,
			Success:       false,
			ConflictIndex: baseIndex + 1,
		}, baseIndex, 0, false
	}
	if req.PrevLogIndex > lastIndex {
		return &apiv1.AppendEntriesResp{
			Term:          term,
			Success:       false,
			ConflictIndex: lastIndex + 1,
		}, baseIndex, 0, false
	}
	prevTerm, err := n.storage.Term(req.PrevLogIndex)
	if err != nil {
		return &apiv1.AppendEntriesResp{
			Term:          term,
			Success:       false,
			ConflictIndex: baseIndex + 1,
		}, baseIndex, 0, false
	}
	if prevTerm != req.PrevLogTerm {
		conflictIdx := n.storage.FirstIndexOfTerm(req.PrevLogIndex, prevTerm)
		return &apiv1.AppendEntriesResp{
			Term:          term,
			Success:       false,
			ConflictTerm:  prevTerm,
			ConflictIndex: conflictIdx,
		}, baseIndex, 0, false
	}
	return nil, baseIndex, req.PrevLogIndex, true
}

// advanceFollowerCommit 统一钳位并推进 Follower commitIndex。
// checkTerm 为 true 时在 mu 内复核当前节点仍为该任期 Follower，供无 persistMu 的空心跳快路径防越界推进。
func (n *Node) advanceFollowerCommit(leaderCommit, matchIdx uint64, checkTerm bool, expectedTerm uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if checkTerm && (n.stopped || n.role != RoleFollower || n.term != expectedTerm) {
		return
	}
	if leaderCommit <= n.commitIndex {
		return
	}
	last := n.storage.LastIndex()
	limit := matchIdx
	if limit > last {
		limit = last
	}
	if limit > n.commitIndex {
		n.commitIndex = limit
		n.signalApply()
	}
}

// becomeFollowerLocked 必须在持有 n.persistMu 时调用。
// 仅当 term 或 votedFor 发生变化时同步写 WAL；若落盘失败，不抬高内存 n.term（避免重启回退双投），
// 但仍强制非 Follower（尤其激活态 Leader）立即退位停写，防止已知更高任期继续受理读写。
func (n *Node) becomeFollowerLocked(newTerm uint64, leaderID, leaderAddr string) error {
	n.mu.Lock()
	curTerm := n.term
	curVoted := n.votedFor
	n.mu.Unlock()

	targetVoted := curVoted
	needPersist := false
	if newTerm > curTerm {
		targetVoted = ""
		needPersist = true
	}
	if needPersist {
		if err := n.storage.SaveHardState(HardState{
			CurrentTerm: newTerm,
			VotedFor:    targetVoted,
		}); err != nil {
			n.mu.Lock()
			if !n.stopped && (n.role != RoleFollower || n.leaderActive) {
				n.stepDownLocked(n.term, "", "")
			}
			n.mu.Unlock()
			log.Printf("raft node=%s: persist hardState term=%d failed (forced step-down): %v", n.cfg.NodeID, newTerm, err)
			return err
		}
	}

	n.mu.Lock()
	if newTerm > n.term {
		n.term = newTerm
		n.votedFor = targetVoted
	}
	n.stepDownLocked(n.term, leaderID, leaderAddr)
	n.mu.Unlock()
	return nil
}

// stepDownOnHigherTerm 在后台协程收到更高任期响应时串行执行退位并记录持久化失败。
// becomeFollowerLocked 内部已保证落盘失败时仍强制退位停写且不抬高内存任期。
func (n *Node) stepDownOnHigherTerm(newTerm uint64) error {
	n.persistMu.Lock()
	err := n.becomeFollowerLocked(newTerm, "", "")
	n.persistMu.Unlock()
	return err
}

// stepDownLocked 必须在持有 n.mu 时调用。
// 仅当曾进入激活态（leaderActive == true）时才发出 OnLeaderChange(false, term)，确保回调成对平衡。
func (n *Node) stepDownLocked(term uint64, leaderID, leaderAddr string) {
	wasActive := n.leaderActive
	n.leaderActive = false
	n.noopIndex = 0
	n.role = RoleFollower
	n.leaderID = leaderID
	n.leaderAddr = leaderAddr
	n.failWaitersLocked(&NotLeaderError{LeaderID: leaderID, LeaderAddr: leaderAddr})
	n.broadcastApplyLocked()
	if wasActive {
		n.enqueueLeaderChange(false, term)
	}
}

func (n *Node) failWaitersLocked(err error) {
	for idx, w := range n.pendingProposals {
		select {
		case w.ch <- proposalResult{err: err}:
		default:
		}
		delete(n.pendingProposals, idx)
	}
	for _, r := range n.pendingReads {
		select {
		case r.done <- err:
		default:
		}
	}
	n.pendingReads = nil
}

func (n *Node) broadcastApplyLocked() {
	close(n.applyWaitCh)
	n.applyWaitCh = make(chan struct{})
}

func (n *Node) signalApply() {
	select {
	case n.applyCh <- struct{}{}:
	default:
	}
}

func (n *Node) signalRead() {
	select {
	case n.readTriggerCh <- struct{}{}:
	default:
	}
}

func (n *Node) triggerAllPeers() {
	n.mu.Lock()
	for _, ps := range n.peers {
		select {
		case ps.triggerCh <- struct{}{}:
		default:
		}
	}
	n.mu.Unlock()
}

func (n *Node) triggerAllHeartbeats() {
	n.mu.Lock()
	for _, ps := range n.peers {
		select {
		case ps.hbCh <- struct{}{}:
		default:
		}
	}
	n.mu.Unlock()
}

func (n *Node) peerAddr(id string) string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.peerAddrLocked(id)
}

func (n *Node) peerAddrLocked(id string) string {
	if id == n.cfg.NodeID {
		return n.selfAddr
	}
	if p, ok := n.peerMap[id]; ok {
		return p.Address
	}
	return ""
}

func (n *Node) isMemberLocked(id string) bool {
	return containsPeer(n.activePeers, id)
}

func (n *Node) isSelfMemberLocked() bool {
	return !n.removed && containsPeer(n.activePeers, n.cfg.NodeID)
}

func (n *Node) startPeerWorkersLocked(ps *peerState) {
	if ps.workersStarted || ps.closed || !n.started || n.stopped {
		return
	}
	ps.workersStarted = true
	ps.ctx, ps.cancel = context.WithCancel(n.ctx)
	n.wg.Add(2)
	go n.peerWorker(ps)
	go n.heartbeatWorker(ps)
}

func (n *Node) removePeerLocked(id string) {
	ps, ok := n.peers[id]
	if !ok {
		return
	}
	delete(n.peers, id)
	if !ps.closed {
		ps.closed = true
		close(ps.stopCh)
		if ps.cancel != nil {
			ps.cancel()
		}
	}
}

func (n *Node) addPeerLocked(p Peer, nextIndex uint64) {
	ps := newPeerState(p, nextIndex)
	n.peers[p.ID] = ps
	if n.started && !n.stopped {
		n.startPeerWorkersLocked(ps)
	}
}

// applyActiveMembershipLocked 必须在持有 n.mu 时调用；按新活跃集合原子刷新 peerMap/peerList/peers/quorum，
// 停掉已移除或变更地址的旧成员协程，并返回需在释放 n.mu 后通过 transport.EvictPeer 关闭连接的节点 ID 列表。
func (n *Node) applyActiveMembershipLocked(nextActive []Peer, newPeerNextIdx uint64) []string {
	normalized := normalizePeersExact(nextActive)
	nextRemote := make([]Peer, 0, len(normalized))
	nextMap := make(map[string]Peer, len(normalized))
	newSelfAddr := n.selfAddr
	for _, p := range normalized {
		if p.ID == n.cfg.NodeID {
			newSelfAddr = p.Address
			continue
		}
		nextRemote = append(nextRemote, p)
		nextMap[p.ID] = p
	}

	var evictIDs []string
	for id, ps := range n.peers {
		np, ok := nextMap[id]
		if !ok || ps.peer.Address != np.Address {
			n.removePeerLocked(id)
			evictIDs = append(evictIDs, id)
		}
	}
	for _, p := range nextRemote {
		if _, exists := n.peers[p.ID]; !exists {
			n.addPeerLocked(p, newPeerNextIdx)
		}
	}

	n.activePeers = normalized
	n.peerMap = nextMap
	n.peerList = nextRemote
	n.selfAddr = newSelfAddr
	n.clusterSize = len(normalized)
	n.quorum = n.clusterSize/2 + 1
	return evictIDs
}

// recomputeActiveMembershipLocked 必须在持有 n.mu 时调用（storage.EntriesFrom 仅持只读叶子锁 metaMu）。
// 以 committedPeers（对应 appliedIndex）与 committedConfIndex 为基线，顺序重放其后 WAL 中的全部 EntryConfChange，
// 统一服务于启动恢复、AppendEntries 冲突截断回滚与 InstallSnapshot 安装后的成员视图重建。
// syncRemovedFromActive 为 true（仅用于 NewNode 权威重启重放与 InstallSnapshot 安装）时同步更新 n.removed；
// 为 false（用于在线 AppendEntries 未提交变更或截断回滚）时绝不提前将 n.removed 置为 true，
// 但若重放后的 activePeers 已重新包含本节点（如收到 Add(self) 或回滚了未提交 Remove(self)），则恢复 n.removed = false。
func (n *Node) recomputeActiveMembershipLocked(syncRemovedFromActive bool) ([]string, error) {
	startIdx := n.appliedIndex + 1
	if base := n.storage.BaseIndex(); startIdx <= base {
		startIdx = base + 1
	}
	entries, err := n.storage.EntriesFrom(startIdx)
	if err != nil {
		return nil, err
	}
	nextActive := clonePeers(n.committedPeers)
	nextLastConf := n.committedConfIndex
	for _, e := range entries {
		if e.Type != EntryConfChange {
			continue
		}
		var cc ConfChange
		if err := json.Unmarshal(e.Data, &cc); err != nil {
			return nil, fmt.Errorf("%w: decode conf change at index %d: %v", ErrInvalidConfChange, e.Index, err)
		}
		nextActive = applyConfChange(nextActive, cc)
		nextLastConf = e.Index
	}
	n.lastConfIndex = nextLastConf
	evictIDs := n.applyActiveMembershipLocked(nextActive, 1)
	selfInActive := containsPeer(n.activePeers, n.cfg.NodeID)
	if syncRemovedFromActive {
		// 启动重放或快照安装属于权威基线重建：避免旧快照与 WAL 替换全量成员后重启误判 removed=true 死锁。
		n.removed = !selfInActive
	} else if selfInActive {
		n.removed = false
	}
	return evictIDs, nil
}

func hasConfChangeEntry(entries []apiv1.RaftLogEntry) bool {
	for _, e := range entries {
		if e.Type == EntryConfChange {
			return true
		}
	}
	return false
}

func peersToStatuses(peers []Peer) []apiv1.RaftPeerStatus {
	if len(peers) == 0 {
		return nil
	}
	out := make([]apiv1.RaftPeerStatus, len(peers))
	for i, p := range peers {
		out[i] = apiv1.RaftPeerStatus{
			ID:      p.ID,
			Address: p.Address,
		}
	}
	return out
}

func peerStatusesToPeers(statuses []apiv1.RaftPeerStatus) []Peer {
	if len(statuses) == 0 {
		return nil
	}
	raw := make([]Peer, 0, len(statuses))
	for _, s := range statuses {
		if s.ID == "" {
			continue
		}
		raw = append(raw, Peer{ID: s.ID, Address: s.Address})
	}
	return normalizePeersExact(raw)
}

func (n *Node) enqueueLeaderChange(isLeader bool, term uint64) {
	if n.cfg.OnLeaderChange == nil {
		return
	}
	n.callbackMu.Lock()
	n.callbackQueue = append(n.callbackQueue, leaderChangeEvent{isLeader: isLeader, term: term})
	n.callbackMu.Unlock()
	select {
	case n.callbackSigCh <- struct{}{}:
	default:
	}
}

func (n *Node) callbackLoop() {
	defer n.callbackWg.Done()
	for {
		n.callbackMu.Lock()
		if len(n.callbackQueue) > 0 {
			ev := n.callbackQueue[0]
			n.callbackQueue = n.callbackQueue[1:]
			n.callbackMu.Unlock()
			n.cfg.OnLeaderChange(ev.isLeader, ev.term)
			continue
		}
		n.callbackMu.Unlock()

		select {
		case <-n.callbackSigCh:
		case <-n.callbackStopCh:
			// Stop 退出前排空已入队的回调，确保退位通知不丢失。
			for {
				n.callbackMu.Lock()
				if len(n.callbackQueue) == 0 {
					n.callbackMu.Unlock()
					return
				}
				ev := n.callbackQueue[0]
				n.callbackQueue = n.callbackQueue[1:]
				n.callbackMu.Unlock()
				n.cfg.OnLeaderChange(ev.isLeader, ev.term)
			}
		}
	}
}

func (n *Node) electionLoop() {
	defer n.wg.Done()
	h := fnv.New64a()
	_, _ = h.Write([]byte(n.cfg.NodeID))
	// 为每个节点引入独立种子偏移，避免多节点同时启动时随机超时高度撞车。
	rng := rand.New(rand.NewSource(time.Now().UnixNano() ^ int64(h.Sum64())))

	nextTimeout := func() time.Duration {
		base := n.cfg.ElectionTimeout
		return base + time.Duration(rng.Int63n(int64(base)))
	}

	timeout := nextTimeout()
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		select {
		case <-n.stopCh:
			return
		case <-timer.C:
			n.mu.Lock()
			role := n.role
			elapsed := time.Since(n.lastElectionReset)
			stopped := n.stopped
			n.mu.Unlock()
			if stopped {
				return
			}
			if role == RoleLeader {
				timeout = nextTimeout()
				timer.Reset(timeout)
				continue
			}
			// 若超时期间收到过合法心跳或投票重置，按剩余窗口重新等待，避免过早发起选举。
			if elapsed < timeout {
				timer.Reset(timeout - elapsed)
				continue
			}

			n.runElectionRound()
			timeout = nextTimeout()
			timer.Reset(timeout)
		}
	}
}

// runElectionRound 先执行 PreVote 探测多数派可达性，仅在 PreVote 过半后才递增 Term 发起正式选举。
func (n *Node) runElectionRound() {
	n.mu.Lock()
	// 已被移出集群或当前不在活跃配置内的节点绝不发起选举，防止扰动现有集群任期。
	if n.stopped || n.role == RoleLeader || !n.isSelfMemberLocked() {
		n.mu.Unlock()
		return
	}
	baseTerm := n.term
	preTerm := baseTerm + 1
	quorum := n.quorum
	n.role = RolePreCandidate
	n.lastElectionReset = time.Now()
	n.mu.Unlock()

	lastIdx, lastTerm := n.storage.LastLogIndexTerm()

	// 第一阶段：PreVote（不改写 CurrentTerm / VotedFor）。
	if quorum > 1 {
		granted, maxTerm, _ := n.collectVotes(preTerm, lastIdx, lastTerm, true)
		if maxTerm > preTerm {
			_ = n.stepDownOnHigherTerm(maxTerm)
			return
		}
		if granted < quorum {
			n.mu.Lock()
			if n.role == RolePreCandidate && n.term == baseTerm {
				n.role = RoleFollower
			}
			n.mu.Unlock()
			return
		}
	}

	// 第二阶段：晋升 Candidate，先落盘新 Term 与自投记录再发出正式 RequestVote。
	n.persistMu.Lock()
	n.mu.Lock()
	if n.stopped || n.role != RolePreCandidate || n.term != baseTerm || !n.isSelfMemberLocked() {
		n.mu.Unlock()
		n.persistMu.Unlock()
		return
	}
	candTerm := baseTerm + 1
	quorum = n.quorum
	n.mu.Unlock()

	if err := n.storage.SaveHardState(HardState{
		CurrentTerm: candTerm,
		VotedFor:    n.cfg.NodeID,
	}); err != nil {
		n.persistMu.Unlock()
		return
	}

	n.mu.Lock()
	n.term = candTerm
	n.votedFor = n.cfg.NodeID
	n.role = RoleCandidate
	n.leaderID = ""
	n.leaderAddr = ""
	now := time.Now()
	// 自投同样开启 ElectionTimeout 的 PreVote 宽限期，防止本节点刚当选正在 fsync NoOp 时
	// 被并发节点提前抢到 PreVote 抬高 Term（宽限期会自动过期，不会阻塞分裂投票后的下轮选举）。
	n.lastVoteGrantedAt = now
	n.lastElectionReset = now
	n.mu.Unlock()
	n.persistMu.Unlock()

	lastIdx, lastTerm = n.storage.LastLogIndexTerm()
	var voters map[string]bool
	if quorum > 1 {
		var (
			granted int
			maxTerm uint64
		)
		granted, maxTerm, voters = n.collectVotes(candTerm, lastIdx, lastTerm, false)
		if maxTerm > candTerm {
			_ = n.stepDownOnHigherTerm(maxTerm)
			return
		}
		if granted < quorum {
			return
		}
	}

	// 第三阶段：当选 Leader，立即追加当前任期 EntryNoOp 屏障；
	// 仅在 applyLoop 应用该屏障后才置位 leaderActive 并触发 OnLeaderChange(true, term)。
	n.persistMu.Lock()
	n.mu.Lock()
	if n.stopped || n.role != RoleCandidate || n.term != candTerm || !n.isSelfMemberLocked() {
		n.mu.Unlock()
		n.persistMu.Unlock()
		return
	}
	noopIdx := n.storage.LastIndex() + 1
	n.mu.Unlock()

	noopEntry := apiv1.RaftLogEntry{
		Index: noopIdx,
		Term:  candTerm,
		Type:  EntryNoOp,
	}
	if err := n.storage.AppendEntries([]apiv1.RaftLogEntry{noopEntry}); err != nil {
		n.persistMu.Unlock()
		return
	}

	now = time.Now()
	n.mu.Lock()
	n.role = RoleLeader
	n.leaderActive = false
	n.noopIndex = noopIdx
	n.leaderID = n.cfg.NodeID
	n.leaderAddr = n.selfAddr
	for id, ps := range n.peers {
		ps.nextIndex = noopIdx + 1
		ps.matchIndex = 0
		if voters[id] {
			// 刚投出赞成票的成员视作当前活性租约起点，避免首轮心跳发出前 CheckQuorum 误退位。
			ps.lastAckAt = now
		} else {
			ps.lastAckAt = time.Time{}
		}
	}
	if n.clusterSize == 1 && n.isSelfMemberLocked() && noopIdx > n.commitIndex {
		n.commitIndex = noopIdx
		n.signalApply()
	}
	n.mu.Unlock()
	n.persistMu.Unlock()

	n.triggerAllPeers()
	n.triggerAllHeartbeats()
}

type voteResult struct {
	peerID  string
	term    uint64
	granted bool
	err     error
}

// collectVotes 并发向当前活跃远端成员拉票，达成多数派或注定失败时立即取消剩余 RPC。
func (n *Node) collectVotes(reqTerm, lastIdx, lastTerm uint64, preVote bool) (granted int, maxTerm uint64, voters map[string]bool) {
	n.mu.Lock()
	if n.stopped || !n.isSelfMemberLocked() {
		n.mu.Unlock()
		return 0, 0, nil
	}
	peerList := clonePeers(n.peerList)
	clusterSize := n.clusterSize
	quorum := n.quorum
	n.mu.Unlock()

	granted = 1 // 自投算作 1 票
	voters = make(map[string]bool)

	roundCtx, cancel := context.WithTimeout(n.ctx, n.cfg.ElectionTimeout)
	defer cancel()

	resCh := make(chan voteResult, len(peerList))
	req := &apiv1.RequestVoteReq{
		Term:         reqTerm,
		CandidateID:  n.cfg.NodeID,
		LastLogIndex: lastIdx,
		LastLogTerm:  lastTerm,
		PreVote:      preVote,
	}

	var rpcWG sync.WaitGroup
	for _, p := range peerList {
		peer := p
		rpcWG.Add(1)
		go func() {
			defer rpcWG.Done()
			resp, err := n.transport.RequestVote(roundCtx, peer, req)
			if err != nil {
				resCh <- voteResult{peerID: peer.ID, err: err}
				return
			}
			resCh <- voteResult{peerID: peer.ID, term: resp.Term, granted: resp.VoteGranted}
		}()
	}

	rejected := 0
	maxReject := clusterSize - quorum
	for i := 0; i < len(peerList); i++ {
		res := <-resCh
		if res.err != nil {
			rejected++
			if rejected > maxReject {
				cancel()
				break
			}
			continue
		}
		if res.term > maxTerm {
			maxTerm = res.term
		}
		if res.granted {
			granted++
			voters[res.peerID] = true
			if granted >= quorum {
				cancel()
				break
			}
		} else {
			rejected++
			if res.term > reqTerm || rejected > maxReject {
				cancel()
				break
			}
		}
	}
	rpcWG.Wait()
	return granted, maxTerm, voters
}

func (n *Node) heartbeatLoop() {
	defer n.wg.Done()
	ticker := time.NewTicker(n.cfg.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
			n.mu.Lock()
			if n.stopped || n.role != RoleLeader {
				n.mu.Unlock()
				continue
			}
			now := time.Now()
			// CheckQuorum：仅当本节点仍在活跃配置内才自算 1 票，若 ElectionTimeout 内活跃成员不足多数派则立即退位。
			active := 0
			if n.isSelfMemberLocked() {
				active = 1
			}
			for _, ps := range n.peers {
				if !ps.lastAckAt.IsZero() && now.Sub(ps.lastAckAt) <= n.cfg.ElectionTimeout {
					active++
				}
			}
			if active < n.quorum {
				term := n.term
				n.stepDownLocked(term, "", "")
				n.lastLeaderContact = time.Time{}
				n.mu.Unlock()
				continue
			}
			n.mu.Unlock()
			n.triggerAllPeers()
			n.triggerAllHeartbeats()
		}
	}
}

// heartbeatWorker 独立发送空心跳以复用 Follower 无锁快路径，避免复制大日志或压缩 fsync 期间误触发 CheckQuorum 退位。
// 该协程只刷新 lastAckAt 或感知更高任期退位，绝不修改 matchIndex/nextIndex。
func (n *Node) heartbeatWorker(ps *peerState) {
	defer n.wg.Done()
	for {
		select {
		case <-n.stopCh:
			return
		case <-ps.stopCh:
			return
		case <-ps.hbCh:
			n.mu.Lock()
			if n.stopped || ps.closed || n.role != RoleLeader || n.peers[ps.peer.ID] != ps {
				n.mu.Unlock()
				continue
			}
			term := n.term
			matchIdx := ps.matchIndex
			leaderCommit := n.commitIndex
			n.mu.Unlock()

			baseIdx := n.storage.BaseIndex()
			if matchIdx < baseIdx {
				matchIdx = baseIdx
			}
			matchTerm, err := n.storage.Term(matchIdx)
			if err != nil {
				matchIdx = baseIdx
				matchTerm = n.storage.BaseTerm()
			}

			rpcCtx, cancel := context.WithTimeout(ps.ctx, n.cfg.ElectionTimeout)
			resp, err := n.transport.AppendEntries(rpcCtx, ps.peer, &apiv1.AppendEntriesReq{
				Term:         term,
				LeaderID:     n.cfg.NodeID,
				PrevLogIndex: matchIdx,
				PrevLogTerm:  matchTerm,
				LeaderCommit: leaderCommit,
			})
			cancel()
			if err != nil || resp == nil {
				continue
			}
			if resp.Term > term {
				_ = n.stepDownOnHigherTerm(resp.Term)
				continue
			}
			if resp.Term == term {
				n.mu.Lock()
				if !n.stopped && !ps.closed && n.role == RoleLeader && n.term == term && n.peers[ps.peer.ID] == ps {
					ps.lastAckAt = time.Now()
				}
				n.mu.Unlock()
			}
		}
	}
}

func (n *Node) peerWorker(ps *peerState) {
	defer n.wg.Done()
	for {
		select {
		case <-n.stopCh:
			return
		case <-ps.stopCh:
			return
		case <-ps.triggerCh:
			n.replicateToPeer(ps)
		}
	}
}

func (n *Node) replicateToPeer(ps *peerState) {
	for {
		n.mu.Lock()
		if n.stopped || ps.closed || n.role != RoleLeader || n.peers[ps.peer.ID] != ps {
			n.mu.Unlock()
			return
		}
		term := n.term
		nextIdx := ps.nextIndex
		leaderCommit := n.commitIndex
		n.mu.Unlock()

		baseIndex := n.storage.BaseIndex()
		if nextIdx == 0 {
			nextIdx = baseIndex + 1
		}
		if nextIdx <= baseIndex {
			n.sendSnapshotToPeer(ps, term)
			return
		}

		prevIdx := nextIdx - 1
		prevTerm, err := n.storage.Term(prevIdx)
		if err != nil {
			n.sendSnapshotToPeer(ps, term)
			return
		}
		entries, err := n.storage.EntriesFrom(nextIdx)
		if err != nil {
			n.sendSnapshotToPeer(ps, term)
			return
		}

		rpcCtx, cancel := context.WithTimeout(ps.ctx, n.cfg.ElectionTimeout)
		resp, err := n.transport.AppendEntries(rpcCtx, ps.peer, &apiv1.AppendEntriesReq{
			Term:         term,
			LeaderID:     n.cfg.NodeID,
			PrevLogIndex: prevIdx,
			PrevLogTerm:  prevTerm,
			Entries:      entries,
			LeaderCommit: leaderCommit,
		})
		cancel()
		if err != nil || resp == nil {
			return
		}

		if resp.Term > term {
			_ = n.stepDownOnHigherTerm(resp.Term)
			return
		}

		now := time.Now()
		n.mu.Lock()
		if n.stopped || ps.closed || n.role != RoleLeader || n.term != term || n.peers[ps.peer.ID] != ps {
			n.mu.Unlock()
			return
		}
		ps.lastAckAt = now

		if resp.Success {
			newMatch := prevIdx + uint64(len(entries))
			if newMatch > ps.matchIndex {
				ps.matchIndex = newMatch
			}
			if newNext := newMatch + 1; newNext > ps.nextIndex {
				ps.nextIndex = newNext
			}
			n.advanceLeaderCommitLocked()
			hasMore := ps.nextIndex <= n.storage.LastIndex()
			n.mu.Unlock()
			if !hasMore {
				return
			}
			// 尚有待复制后缀时立即流水线推进，不等待下一次心跳周期。
			continue
		}

		// 使用 ConflictTerm/ConflictIndex 按任期整段快速回退，而非逐条减一。
		var backNext uint64
		if resp.ConflictTerm > 0 {
			if found := n.storage.LastIndexOfTerm(resp.ConflictTerm); found > 0 {
				backNext = found + 1
			} else {
				backNext = resp.ConflictIndex
			}
		} else {
			backNext = resp.ConflictIndex
		}
		if backNext == 0 {
			backNext = 1
		}
		if backNext >= ps.nextIndex && ps.nextIndex > 1 {
			backNext = ps.nextIndex - 1
		}
		last := n.storage.LastIndex()
		if backNext > last+1 {
			backNext = last + 1
		}
		unchanged := backNext == ps.nextIndex
		ps.nextIndex = backNext
		n.mu.Unlock()
		// 本轮回退完成后立即重试一次对齐前序或切入 InstallSnapshot；若位置未前进则退回下轮心跳避免空转。
		if backNext <= n.storage.BaseIndex() {
			n.sendSnapshotToPeer(ps, term)
			return
		}
		if unchanged {
			return
		}
	}
}

func (n *Node) sendSnapshotToPeer(ps *peerState, term uint64) {
	snapIdx, snapTerm, snapPeers, data, err := n.storage.LoadSnapshotWithPeers()
	if err != nil || snapIdx == 0 {
		return
	}
	if len(snapPeers) == 0 {
		// 旧版 v1 快照无成员元数据，回退到节点启动静态配置，避免混入晚于 snapIdx 的配置变更。
		snapPeers = clonePeers(n.initialPeers)
	}
	peerStatuses := peersToStatuses(snapPeers)

	chunkSize := n.cfg.SnapshotChunkBytes
	if chunkSize <= 0 {
		chunkSize = defaultSnapshotChunkBytes
	}

	total := len(data)
	var offset int
	for {
		n.mu.Lock()
		if n.stopped || ps.closed || n.role != RoleLeader || n.term != term || n.peers[ps.peer.ID] != ps {
			n.mu.Unlock()
			return
		}
		n.mu.Unlock()

		end := offset + chunkSize
		if end > total {
			end = total
		}
		var chunk []byte
		if end > offset {
			chunk = data[offset:end]
		}
		done := end == total

		rpcCtx, cancel := context.WithTimeout(ps.ctx, n.cfg.ElectionTimeout*2)
		resp, err := n.transport.InstallSnapshot(rpcCtx, ps.peer, &apiv1.InstallSnapshotReq{
			Term:              term,
			LeaderID:          n.cfg.NodeID,
			LastIncludedIndex: snapIdx,
			LastIncludedTerm:  snapTerm,
			Offset:            uint64(offset),
			Data:              chunk,
			Done:              done,
			Peers:             peerStatuses,
		})
		cancel()
		if err != nil || resp == nil {
			return
		}
		if resp.Term > term {
			_ = n.stepDownOnHigherTerm(resp.Term)
			return
		}
		if !resp.Accepted {
			return
		}

		n.mu.Lock()
		if n.stopped || ps.closed || n.role != RoleLeader || n.term != term || n.peers[ps.peer.ID] != ps {
			n.mu.Unlock()
			return
		}
		ps.lastAckAt = time.Now()
		n.mu.Unlock()

		if done {
			n.mu.Lock()
			if !n.stopped && !ps.closed && n.role == RoleLeader && n.term == term && n.peers[ps.peer.ID] == ps {
				if snapIdx > ps.matchIndex {
					ps.matchIndex = snapIdx
				}
				if snapIdx+1 > ps.nextIndex {
					ps.nextIndex = snapIdx + 1
				}
				n.advanceLeaderCommitLocked()
			}
			n.mu.Unlock()
			// 快照追平后立刻触发增量日志复制。
			select {
			case ps.triggerCh <- struct{}{}:
			default:
			}
			return
		}
		offset = end
	}
}

// advanceLeaderCommitLocked 必须在持有 n.mu 时调用；严格遵守 Raft §5.4.2 仅提交当前任期日志，
// 且仅在本节点仍属于活跃配置时计入自身复制进度（确保 Leader 自移除须经新多数派全部确认）。
func (n *Node) advanceLeaderCommitLocked() {
	matches := make([]uint64, 0, n.clusterSize)
	if n.isSelfMemberLocked() {
		matches = append(matches, n.storage.LastIndex())
	}
	for _, ps := range n.peers {
		matches = append(matches, ps.matchIndex)
	}
	if len(matches) < n.quorum {
		return
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i] > matches[j] })
	candCommit := matches[n.quorum-1]
	if candCommit <= n.commitIndex {
		return
	}
	candTerm, err := n.storage.Term(candCommit)
	if err != nil || candTerm != n.term {
		return
	}
	n.commitIndex = candCommit
	n.signalApply()
}

func (n *Node) readIndexLoop() {
	defer n.wg.Done()
	for {
		select {
		case <-n.stopCh:
			return
		case <-n.readTriggerCh:
			n.processReadBatch()
		}
	}
}

// processReadBatch 将当前队列中全部 ReadIndex 请求合并为单轮多数派心跳确认，摊薄网络开销。
func (n *Node) processReadBatch() {
	for {
		n.mu.Lock()
		if len(n.pendingReads) == 0 {
			n.mu.Unlock()
			return
		}
		batch := n.pendingReads
		n.pendingReads = nil
		if n.stopped {
			n.mu.Unlock()
			for _, r := range batch {
				r.done <- ErrStopped
			}
			return
		}
		if n.role != RoleLeader || !n.leaderActive || n.removed {
			err := &NotLeaderError{LeaderID: n.leaderID, LeaderAddr: n.leaderAddr}
			n.mu.Unlock()
			for _, r := range batch {
				r.done <- err
			}
			return
		}
		roundTerm := n.term
		leaderCommit := n.commitIndex
		peerList := clonePeers(n.peerList)
		clusterSize := n.clusterSize
		quorum := n.quorum
		selfMember := n.isSelfMemberLocked()
		n.mu.Unlock()

		if quorum == 1 && selfMember {
			for _, r := range batch {
				if r.term == roundTerm {
					r.done <- nil
				} else {
					r.done <- ErrNotLeader
				}
			}
			continue
		}

		// 以空心跳探测多数派仍承认本节点为当前任期 Leader。
		prevIdx, prevTerm := n.storage.LastLogIndexTerm()
		roundCtx, cancel := context.WithTimeout(n.ctx, n.cfg.ElectionTimeout)
		type ackResult struct {
			peerID string
			term   uint64
			err    error
		}
		resCh := make(chan ackResult, len(peerList))
		var rpcWG sync.WaitGroup
		for _, p := range peerList {
			peer := p
			rpcWG.Add(1)
			go func() {
				defer rpcWG.Done()
				resp, err := n.transport.AppendEntries(roundCtx, peer, &apiv1.AppendEntriesReq{
					Term:         roundTerm,
					LeaderID:     n.cfg.NodeID,
					PrevLogIndex: prevIdx,
					PrevLogTerm:  prevTerm,
					LeaderCommit: leaderCommit,
				})
				if err != nil {
					resCh <- ackResult{peerID: peer.ID, err: err}
					return
				}
				if resp == nil {
					resCh <- ackResult{peerID: peer.ID, err: errors.New("raft: empty AppendEntries response")}
					return
				}
				resCh <- ackResult{peerID: peer.ID, term: resp.Term}
			}()
		}

		acks := 0
		if selfMember {
			acks = 1
		}
		failures := 0
		maxFail := clusterSize - quorum
		var higherTerm uint64
		for i := 0; i < len(peerList); i++ {
			res := <-resCh
			if res.err != nil {
				failures++
				if failures > maxFail {
					cancel()
					break
				}
				continue
			}
			if res.term > roundTerm {
				if res.term > higherTerm {
					higherTerm = res.term
				}
				cancel()
				break
			}
			if res.term == roundTerm {
				acks++
				n.mu.Lock()
				if n.role == RoleLeader && n.term == roundTerm {
					if ps, ok := n.peers[res.peerID]; ok {
						ps.lastAckAt = time.Now()
					}
				}
				n.mu.Unlock()
				if acks >= quorum {
					cancel()
					break
				}
			}
		}
		cancel()
		rpcWG.Wait()

		if higherTerm > roundTerm {
			stepErr := n.stepDownOnHigherTerm(higherTerm)
			err := &NotLeaderError{}
			if stepErr != nil {
				log.Printf("raft node=%s: readIndex step-down to term=%d persist failed: %v", n.cfg.NodeID, higherTerm, stepErr)
			}
			for _, r := range batch {
				r.done <- err
			}
			continue
		}

		n.mu.Lock()
		stillLeader := !n.stopped && n.role == RoleLeader && n.term == roundTerm && n.leaderActive && !n.removed
		notLeaderErr := &NotLeaderError{LeaderID: n.leaderID, LeaderAddr: n.leaderAddr}
		n.mu.Unlock()
		if acks < quorum || !stillLeader {
			for _, r := range batch {
				r.done <- notLeaderErr
			}
			continue
		}

		for _, r := range batch {
			if r.term == roundTerm {
				r.done <- nil
			} else {
				r.done <- ErrNotLeader
			}
		}
	}
}

func (n *Node) applyLoop() {
	defer n.wg.Done()
	for {
		select {
		case <-n.stopCh:
			return
		case <-n.applyCh:
			n.drainCommitted()
		}
	}
}

func (n *Node) drainCommitted() {
	for {
		n.applyMu.Lock()
		n.mu.Lock()
		if n.stopped {
			n.mu.Unlock()
			n.applyMu.Unlock()
			return
		}
		if n.appliedIndex >= n.commitIndex {
			n.mu.Unlock()
			n.applyMu.Unlock()
			return
		}
		nextIdx := n.appliedIndex + 1
		n.mu.Unlock()

		entry, err := n.storage.Entry(nextIdx)
		if err != nil {
			// 若 nextIdx 已被并发 InstallSnapshot 覆盖，直接跳过并在下轮按最新 appliedIndex 继续。
			n.applyMu.Unlock()
			return
		}

		var (
			applyResp  []byte
			applyErr   error
			confChange *ConfChange
		)
		switch entry.Type {
		case EntryCommand:
			applyResp, applyErr = n.sm.Apply(entry.Index, entry.Data)
		case EntryConfChange:
			// 成员变更由 Raft 内核内部提交维护，绝不透传至业务 StateMachine.Apply。
			var cc ConfChange
			if err := json.Unmarshal(entry.Data, &cc); err != nil {
				applyErr = fmt.Errorf("%w: decode conf change at index %d: %v", ErrInvalidConfChange, entry.Index, err)
				log.Printf("raft node=%s: %v", n.cfg.NodeID, applyErr)
			} else {
				confChange = &cc
			}
		}

		var (
			waiter        *proposalWaiter
			shouldCompact bool
			snapIdx       uint64
			snapTerm      uint64
			snapPeers     []Peer
			evictIDs      []string
		)
		n.mu.Lock()
		if entry.Index > n.appliedIndex {
			n.appliedIndex = entry.Index
		}
		if w, ok := n.pendingProposals[entry.Index]; ok {
			waiter = w
			delete(n.pendingProposals, entry.Index)
		}
		if confChange != nil {
			n.committedPeers = applyConfChange(n.committedPeers, *confChange)
			n.committedConfIndex = entry.Index
			if confChange.Type == ConfChangeAddNode && confChange.NodeID == n.cfg.NodeID {
				n.removed = false
				n.selfAddr = confChange.Address
			}
			if entry.Index > n.lastConfIndex {
				var rcErr error
				evictIDs, rcErr = n.recomputeActiveMembershipLocked(false)
				if rcErr != nil {
					log.Printf("raft node=%s: recompute active membership at apply index=%d failed: %v", n.cfg.NodeID, entry.Index, rcErr)
				}
			}
			// 自移除提交生效：必须先摘除本条目 waiter（上方已删除），再退位并禁止后续参选，
			// 使 ProposeConfChange(Remove self) 调用方仍可正常收到 nil 成功返回。
			// 若后续已有未提交配置（lastConfIndex > entry.Index）且 activePeers 重新包含本节点，则不误退位。
			if confChange.Type == ConfChangeRemoveNode && confChange.NodeID == n.cfg.NodeID {
				if !(n.lastConfIndex > entry.Index && containsPeer(n.activePeers, n.cfg.NodeID)) {
					n.removed = true
					n.stepDownLocked(n.term, "", "")
				}
			}
		}
		// NoOp 屏障完成应用后，才正式激活 Leader 身份并通知上层开始接收业务读写。
		if n.role == RoleLeader && !n.leaderActive && !n.removed && n.noopIndex > 0 && n.appliedIndex >= n.noopIndex && entry.Term == n.term {
			n.leaderActive = true
			n.enqueueLeaderChange(true, n.term)
		}
		n.broadcastApplyLocked()

		threshold := uint64(n.cfg.SnapshotThreshold)
		targetMin := n.snapshotIndex + threshold
		if n.nextCompactAt > targetMin {
			targetMin = n.nextCompactAt
		}
		if n.appliedIndex >= targetMin {
			snapIdx = n.appliedIndex
			if t, tErr := n.storage.Term(snapIdx); tErr == nil {
				snapTerm = t
				// 快照持久化 committedPeers（严格对齐 appliedIndex），绝不把未提交 C_new 固化到快照基线。
				snapPeers = clonePeers(n.committedPeers)
				shouldCompact = true
			}
		}
		n.mu.Unlock()

		for _, id := range evictIDs {
			n.transport.EvictPeer(id)
		}

		if waiter != nil {
			select {
			case waiter.ch <- proposalResult{resp: applyResp, err: applyErr}:
			default:
			}
		}

		// 在持有 applyMu 且不持有 mu/persistMu 的前提下生成快照并写入 raft.snap v2，
		// 仅在裁剪旧 WAL 前缀阶段短暂持有 persistMu，最大限度降低对复制 RPC 的阻塞；
		// 任意阶段失败时记录日志并按 SnapshotThreshold 退避，防止每条日志都同步刷盘重试拖垮应用链路。
		if shouldCompact {
			if err := n.compactAt(snapIdx, snapTerm, snapPeers); err != nil {
				log.Printf("raft node=%s: compact snapshot at index=%d term=%d failed: %v", n.cfg.NodeID, snapIdx, snapTerm, err)
				n.mu.Lock()
				n.nextCompactAt = snapIdx + threshold
				n.mu.Unlock()
			} else {
				n.mu.Lock()
				if snapIdx > n.snapshotIndex {
					n.snapshotIndex = snapIdx
					n.snapshotTerm = snapTerm
				}
				n.nextCompactAt = 0
				n.mu.Unlock()
			}
		}
		n.applyMu.Unlock()
	}
}

func (n *Node) compactAt(snapIdx, snapTerm uint64, peers []Peer) error {
	snapData, err := n.sm.Snapshot()
	if err != nil {
		return err
	}
	if err := n.storage.saveSnapshotWithPeersAtomic(snapIdx, snapTerm, peers, snapData); err != nil {
		return err
	}
	n.persistMu.Lock()
	err = n.storage.commitCompactWAL(snapIdx, snapTerm)
	n.persistMu.Unlock()
	return err
}
