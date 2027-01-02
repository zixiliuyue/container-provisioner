package raft

import (
	"errors"
	"fmt"
	"time"

	"google.golang.org/grpc"
)

// Role 表示当前节点在 Raft 状态机中的角色。
type Role string

const (
	// RoleFollower 跟随者：被动响应 Leader 日志复制与候选人投票请求。
	RoleFollower Role = "follower"
	// RolePreCandidate 预候选人：发起 PreVote 探测多数派可达性，不递增 Term、不改写 VotedFor。
	RolePreCandidate Role = "pre_candidate"
	// RoleCandidate 候选人：已递增 Term 并为自己投票，正在收集正式选票。
	RoleCandidate Role = "candidate"
	// RoleLeader 领导者：负责日志复制、心跳保活与 CheckQuorum 活性校验。
	RoleLeader Role = "leader"
)

// 日志条目类型常量，与 api/v1.RaftLogEntry.Type 线上契约对齐。
const (
	// EntryCommand 表示业务状态机命令载荷，提交后会交由 StateMachine.Apply 执行。
	EntryCommand = "command"
	// EntryNoOp 表示 Leader 当选后立即追加的当前任期空日志屏障，
	// 只有该屏障被应用（appliedIndex >= noopIndex）后 Leader 才对外激活读写服务。
	EntryNoOp = "noop"
)

const (
	defaultElectionTimeout    = 300 * time.Millisecond
	defaultSnapshotThreshold  = 512
	defaultSnapshotChunkBytes = 256 * 1024
)

var (
	// ErrNotLeader 表示当前节点不是已激活的 Leader（可能为 Follower 或尚未完成 NoOp 屏障）。
	ErrNotLeader = errors.New("raft: not leader")
	// ErrTimeout 表示共识提议或 ReadIndex 在等待超时前未完成。
	ErrTimeout = errors.New("raft: timeout")
	// ErrStopped 表示节点已停止，拒绝继续受理共识请求或 RPC。
	ErrStopped = errors.New("raft: stopped")
	// ErrCorruptedWAL 表示 raft.wal 或 raft.snap 存在不可安全尾截断的中间损坏或校验失败。
	ErrCorruptedWAL = errors.New("raft: corrupted wal")
)

// NotLeaderError 包装 ErrNotLeader 并附带当前已知的 Leader 提示信息，便于上层自动转发或重定向。
type NotLeaderError struct {
	LeaderID   string
	LeaderAddr string
}

// Error 返回带 Leader 提示信息的错误文本。
func (e *NotLeaderError) Error() string {
	if e.LeaderID != "" {
		return fmt.Sprintf("%s (leader=%s addr=%s)", ErrNotLeader.Error(), e.LeaderID, e.LeaderAddr)
	}
	return ErrNotLeader.Error()
}

// Unwrap 使 errors.Is(err, ErrNotLeader) 可以正确匹配。
func (e *NotLeaderError) Unwrap() error {
	return ErrNotLeader
}

// Peer 描述单个 Raft 集群成员的逻辑 ID 与 gRPC 监听地址。
type Peer struct {
	ID      string
	Address string
}

// HardState 记录 Raft 论文要求必须在回复投票/复制前同步落盘的持久化状态。
type HardState struct {
	CurrentTerm uint64 `json:"current_term"`
	VotedFor    string `json:"voted_for"`
}

// StateMachine 定义上层控制面状态机与 Raft 引擎之间的解耦契约。
// Node 保证 Apply、Snapshot、Restore 三者通过 applyMu 严格串行调用，且调用期间不持有内部协调锁。
type StateMachine interface {
	Apply(index uint64, data []byte) ([]byte, error)
	Snapshot() ([]byte, error)
	Restore(index, term uint64, data []byte) error
}

// PeerHealth 描述 Leader 视角下单个远端成员的复制进度与 CheckQuorum 活性状态。
type PeerHealth struct {
	ID         string
	Address    string
	MatchIndex uint64
	NextIndex  uint64
	LastAckAt  time.Time
	Healthy    bool
}

// Status 对外暴露节点当前 Raft 运行态只读快照。
type Status struct {
	NodeID        string
	Role          Role
	Term          uint64
	LeaderID      string
	LeaderAddr    string
	CommitIndex   uint64
	AppliedIndex  uint64
	LastLogIndex  uint64
	SnapshotIndex uint64
	Peers         []PeerHealth
}

// Config 定义 Raft 节点初始化参数；零值可选字段将在 NewNode 中补齐安全默认值。
type Config struct {
	NodeID             string
	Peers              []Peer
	DataDir            string
	ElectionTimeout    time.Duration
	HeartbeatInterval  time.Duration
	SnapshotThreshold  int
	SnapshotChunkBytes int
	// DialOpts 传递给默认 GRPCTransport（如 mTLS 凭据、bufconn dialer 等）。
	DialOpts []grpc.DialOption
	// Transport 允许单测注入故障过滤传输层；为 nil 时自动构建 GRPCTransport。
	Transport Transport
	// OnLeaderChange 在当前节点真正激活为 Leader（NoOp 应用完成）或从激活态退位时按严格因果顺序回调。
	OnLeaderChange func(isLeader bool, term uint64)
}

func (c Config) normalize() (Config, error) {
	if c.NodeID == "" {
		return c, errors.New("raft: node id is required")
	}
	if c.DataDir == "" {
		return c, errors.New("raft: data dir is required")
	}
	if c.ElectionTimeout <= 0 {
		c.ElectionTimeout = defaultElectionTimeout
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = c.ElectionTimeout / 4
		if c.HeartbeatInterval <= 0 {
			c.HeartbeatInterval = 10 * time.Millisecond
		}
	}
	if c.HeartbeatInterval >= c.ElectionTimeout {
		return c, fmt.Errorf("raft: heartbeat interval (%s) must be less than election timeout (%s)",
			c.HeartbeatInterval, c.ElectionTimeout)
	}
	if c.SnapshotThreshold <= 0 {
		c.SnapshotThreshold = defaultSnapshotThreshold
	}
	if c.SnapshotChunkBytes <= 0 {
		c.SnapshotChunkBytes = defaultSnapshotChunkBytes
	}
	return c, nil
}
