package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"google.golang.org/grpc"
)

const (
	raftSubDirName    = "raft"
	raftWALFileName   = "raft.wal"
	raftSnapFileName  = "raft.snap"
	minProposeTimeout = 5 * time.Second
)

// RaftStoreConfig 定义多副本 Raft 状态机存储的成员拓扑、落盘目录、选举/心跳周期与快照阈值。
type RaftStoreConfig struct {
	NodeID    string
	Peers     []raft.Peer
	DataDir   string
	MaxEvents int
	// ServiceCIDR 定义 Service ClusterIP 分配网段；为空时回落至 domain.DefaultServiceCIDR("10.96.0.0/16")。
	ServiceCIDR        string
	ElectionTimeout    time.Duration
	HeartbeatInterval  time.Duration
	SnapshotThreshold  int
	SnapshotChunkBytes int
	PeerDialOpts       []grpc.DialOption
	OnLeaderChange     func(isLeader bool, term uint64)
}

type raftApplyOutcome struct {
	Result ApplyResult `json:"result"`
	NoOp   bool        `json:"no_op,omitempty"`
}

// RaftStore 实现 store.Backend 与 raft.StateMachine，将全部写操作经 Raft 共识日志复制后再应用至内存 StateEngine。
// 关键不变量：
//  1. appliedIndex 独立于 engine.LastSeq 维护，因为被拒或 noOp 命令不会推进 engine.LastSeq，但仍消耗 Raft 日志序号；
//  2. 调用 node.Propose / node.Stop 时绝不持有 r.mu，避免与 applyLoop 回调 Apply/Snapshot/Restore 形成死锁；
//  3. 所有时间敏感字段与 Event.ID 均在 Leader 提议前确定化，保证跨副本回放状态完全一致。
type RaftStore struct {
	node           *raft.Node
	proposeTimeout time.Duration

	mu           sync.RWMutex
	engine       *StateEngine
	appliedIndex uint64
	closed       bool
	proposeCtx   context.Context
	proposeStop  context.CancelFunc
}

// 编译期断言 *RaftStore 同时满足统一存储接口 Backend 与 Raft 状态机契约 StateMachine。
var (
	_ Backend           = (*RaftStore)(nil)
	_ raft.StateMachine = (*RaftStore)(nil)
)

// OpenRaft 校验升级安全边界、创建独立 StateEngine 与 Raft 共识节点，并完成启动期快照与 WAL 恢复。
// Fail-Closed 保护：若 <DataDir>/raft 尚未初始化（缺少 raft.wal 与 raft.snap），而目录中已存在单机
// state.wal 或 state.snap，则显式拒绝启动，避免静默忽略历史单机状态导致数据丢失。
func OpenRaft(cfg RaftStoreConfig) (*RaftStore, error) {
	if cfg.NodeID == "" {
		return nil, errors.New("store: raft node id must not be empty")
	}
	if cfg.DataDir == "" {
		return nil, errors.New("store: raft data dir must not be empty")
	}
	if err := checkLegacyStandaloneUpgrade(cfg.DataDir); err != nil {
		return nil, err
	}
	// 在创建目录或初始化 Raft 节点之前校验 ServiceCIDR，确保非法配置立即 fail-closed 退出。
	engine, err := NewStateEngineWithConfig(cfg.MaxEvents, cfg.ServiceCIDR)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return nil, fmt.Errorf("store: create raft data dir %s: %w", cfg.DataDir, err)
	}

	proposeTimeout := cfg.ElectionTimeout * 10
	if proposeTimeout < minProposeTimeout {
		proposeTimeout = minProposeTimeout
	}
	proposeCtx, proposeStop := context.WithCancel(context.Background())

	rs := &RaftStore{
		engine:         engine,
		proposeTimeout: proposeTimeout,
		proposeCtx:     proposeCtx,
		proposeStop:    proposeStop,
	}

	node, err := raft.NewNode(raft.Config{
		NodeID:             cfg.NodeID,
		Peers:              cfg.Peers,
		DataDir:            cfg.DataDir,
		ElectionTimeout:    cfg.ElectionTimeout,
		HeartbeatInterval:  cfg.HeartbeatInterval,
		SnapshotThreshold:  cfg.SnapshotThreshold,
		SnapshotChunkBytes: cfg.SnapshotChunkBytes,
		DialOpts:           cfg.PeerDialOpts,
		OnLeaderChange:     cfg.OnLeaderChange,
	}, rs)
	if err != nil {
		proposeStop()
		return nil, err
	}
	rs.node = node
	return rs, nil
}

// RegisterOnGRPC 将底层 RaftService RPC 路由注册到共享 gRPC Server。
func (r *RaftStore) RegisterOnGRPC(s *grpc.Server) {
	r.node.RegisterOnGRPC(s)
}

// Start 启动底层 Raft 共识节点的选举、心跳与日志应用循环。
func (r *RaftStore) Start(ctx context.Context) error {
	r.mu.RLock()
	closed := r.closed
	r.mu.RUnlock()
	if closed {
		return errStoreClosed
	}
	return r.node.Start(ctx)
}

// IsLeader 返回当前节点是否处于已激活（NoOp 屏障已应用）的 Leader 状态。
func (r *RaftStore) IsLeader() bool {
	return r.node.IsLeader()
}

// LeaderHint 返回当前已知 Leader 的逻辑 ID 与客户端可达地址。
func (r *RaftStore) LeaderHint() (id, addr string) {
	return r.node.LeaderHint()
}

// RaftStatus 返回底层 Raft 节点的只读运行态快照。
func (r *RaftStore) RaftStatus() raft.Status {
	return r.node.Status()
}

// ReadBarrier 通过多数派心跳 ReadIndex 确认领导权并等待本地应用水位追齐当前提交水位，保证线性一致读。
func (r *RaftStore) ReadBarrier(ctx context.Context) error {
	r.mu.RLock()
	closed := r.closed
	r.mu.RUnlock()
	if closed {
		return errStoreClosed
	}
	return r.node.ReadIndex(ctx)
}

// ProposeConfChange 将单步 Raft 成员变更提交至底层共识节点。
// 约束：调用前拒绝 nil/已取消 ctx 与已关闭存储，绑定 proposeCtx 以便 Stop/CancelProposals 快速打断挂起提议，
// 且严禁在持有 r.mu 时调用底层 node.ProposeConfChange，避免与 Apply/Snapshot/Restore 回调死锁。
func (r *RaftStore) ProposeConfChange(ctx context.Context, cc raft.ConfChange) error {
	if ctx == nil {
		return errors.New("store: context must not be nil")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	r.mu.RLock()
	if r.closed {
		r.mu.RUnlock()
		return errStoreClosed
	}
	node := r.node
	baseCtx := r.proposeCtx
	timeout := r.proposeTimeout
	r.mu.RUnlock()
	if node == nil {
		return errors.New("store: raft node is not initialized")
	}

	// 若调用方未设置更短截止时间，则受 proposeTimeout 兜底；同时联动 baseCtx 以响应优雅停机取消。
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if baseCtx != nil {
		stopCancel := context.AfterFunc(baseCtx, cancel)
		defer stopCancel()
	}
	return node.ProposeConfChange(callCtx, cc)
}

// ResetTransportConns 关闭并清空底层 Raft 传输连接池，供 mTLS 证书轮换后触发对端按需重拨。
func (r *RaftStore) ResetTransportConns() error {
	r.mu.RLock()
	if r.closed {
		r.mu.RUnlock()
		return errStoreClosed
	}
	node := r.node
	r.mu.RUnlock()
	if node == nil {
		return errors.New("store: raft node is not initialized")
	}
	return node.ResetTransportConns()
}

// Apply 实现 raft.StateMachine：将已提交的确定性 Command 按日志序号应用至 StateEngine。
// 无论命令成功、noOp 还是被领域校验拒绝，都必须同步推进 appliedIndex 以与 Raft 日志水位保持一致。
func (r *RaftStore) Apply(index uint64, data []byte) ([]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if index <= r.appliedIndex {
		return nil, nil
	}

	var cmd Command
	if err := json.Unmarshal(data, &cmd); err != nil {
		// 即使日志载荷损坏也推进 appliedIndex 防止状态机滞留，同时返回显式错误供上层感知。
		r.appliedIndex = index
		return nil, fmt.Errorf("store: decode raft command at index=%d: %w", index, err)
	}

	res, _, noOp, err := r.engine.ApplyCommand(index, cmd)
	r.appliedIndex = index
	if err != nil {
		return nil, err
	}

	out, marshalErr := json.Marshal(raftApplyOutcome{
		Result: res,
		NoOp:   noOp,
	})
	if marshalErr != nil {
		return nil, fmt.Errorf("store: marshal raft apply outcome at index=%d: %w", index, marshalErr)
	}
	return out, nil
}

// Snapshot 实现 raft.StateMachine：导出当前全量内存状态机的确定性 JSON 快照字节流。
func (r *RaftStore) Snapshot() ([]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return json.Marshal(r.engine.ExportSnapshot())
}

// Restore 实现 raft.StateMachine：用快照全量替换内存状态机并同步更新 appliedIndex。
func (r *RaftStore) Restore(index, _ uint64, data []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if index > 0 && len(data) == 0 {
		return fmt.Errorf("store: empty raft snapshot payload for index=%d", index)
	}
	snap := newEmptySnapshot()
	if len(data) > 0 {
		if err := json.Unmarshal(data, &snap); err != nil {
			return fmt.Errorf("store: decode raft snapshot at index=%d: %w", index, err)
		}
		if snap.Nodes == nil {
			snap.Nodes = make(map[string]domain.NodeRecord)
		}
		if snap.Containers == nil {
			snap.Containers = make(map[string]domain.ContainerRecord)
		}
		if snap.Deployments == nil {
			snap.Deployments = make(map[string]domain.DeploymentRecord)
		}
		if snap.Namespaces == nil {
			snap.Namespaces = make(map[string]domain.NamespaceRecord)
		}
		if snap.Roles == nil {
			snap.Roles = make(map[string]domain.RoleRecord)
		}
		if snap.RoleBindings == nil {
			snap.RoleBindings = make(map[string]domain.RoleBindingRecord)
		}
		// 兼容旧版 Raft 快照载荷（不含 services/endpoints 及 Phase 11 五张工作负载表），恢复前显式补齐非 nil 空 map。
		if snap.Services == nil {
			snap.Services = make(map[string]domain.ServiceRecord)
		}
		if snap.Endpoints == nil {
			snap.Endpoints = make(map[string]domain.EndpointsRecord)
		}
		if snap.HPAs == nil {
			snap.HPAs = make(map[string]domain.HPARecord)
		}
		if snap.DaemonSets == nil {
			snap.DaemonSets = make(map[string]domain.DaemonSetRecord)
		}
		if snap.Jobs == nil {
			snap.Jobs = make(map[string]domain.JobRecord)
		}
		if snap.CronJobs == nil {
			snap.CronJobs = make(map[string]domain.CronJobRecord)
		}
		if snap.StatefulSets == nil {
			snap.StatefulSets = make(map[string]domain.StatefulSetRecord)
		}
		if snap.Idempotency == nil {
			snap.Idempotency = make(map[string]domain.IdempotencyRecord)
		}
	}
	r.engine.RestoreSnapshot(snap)
	r.appliedIndex = index
	return nil
}

// CreateContainer 将创建容器命令提交至 Raft 共识层，并在 Leader 上固定时间与归一化规格后复制。
func (r *RaftStore) CreateContainer(rec domain.ContainerRecord, idempotencyKey, specHash string) (domain.ContainerRecord, bool, error) {
	recCopy := cloneContainer(rec)
	res, _, err := r.propose(Command{
		Op:             OpCreateContainer,
		Now:            time.Now().UTC(),
		Container:      &recCopy,
		IdempotencyKey: idempotencyKey,
		SpecHash:       specHash,
	})
	if err != nil {
		return domain.ContainerRecord{}, false, err
	}
	return res.Container, res.Replayed, nil
}

// AssignContainer 通过 Raft 原子提交容器调度绑定及关联节点容量/端口预扣。
func (r *RaftStore) AssignContainer(containerID, nodeID string, expectedContainerVersion uint64) (domain.ContainerRecord, error) {
	res, _, err := r.propose(Command{
		Op:              OpAssignContainer,
		Now:             time.Now().UTC(),
		ContainerID:     containerID,
		NodeID:          nodeID,
		ExpectedVersion: expectedContainerVersion,
	})
	if err != nil {
		return domain.ContainerRecord{}, err
	}
	return res.Container, nil
}

// UpdateContainerState 先在本地无锁执行 mutate 生成确定性目标记录，再通过 Raft 复制 OpUpdateContainer。
// 若期间发生并发写入，StateEngine 在共识回放时会返回 ErrVersionConflict 交由上层 CAS 循环重试。
// 调用读取本地 state 前必须先校验 r.node.IsLeader()，避免 Follower 或刚退位节点基于陈旧状态短路返回
// errNoOp/领域错误而绕过共识；若业务需严格线性一致的 errNoOp 读语义，应先配合 ReadBarrier。
func (r *RaftStore) UpdateContainerState(containerID string, expectedVersion uint64, mutate func(*domain.ContainerRecord) error) (domain.ContainerRecord, error) {
	r.mu.RLock()
	closed := r.closed
	r.mu.RUnlock()
	if closed {
		return domain.ContainerRecord{}, errStoreClosed
	}
	// 必须在读取 r.engine 与执行 mutate 之前检查领导权，且在 r.mu 锁外调用 r.node 方法以遵守锁序。
	if err := r.checkLeader(); err != nil {
		return domain.ContainerRecord{}, err
	}

	r.mu.RLock()
	if r.closed {
		r.mu.RUnlock()
		return domain.ContainerRecord{}, errStoreClosed
	}
	oldC, err := r.engine.GetContainer(containerID)
	r.mu.RUnlock()
	if err != nil {
		return domain.ContainerRecord{}, err
	}
	if oldC.Version != expectedVersion {
		return domain.ContainerRecord{}, ErrVersionConflict
	}

	nextC := oldC
	if err := mutate(&nextC); err != nil {
		return domain.ContainerRecord{}, err
	}

	res, _, err := r.propose(Command{
		Op:              OpUpdateContainer,
		Now:             time.Now().UTC(),
		ContainerID:     containerID,
		ExpectedVersion: expectedVersion,
		NextContainer:   &nextC,
	})
	if err != nil {
		return domain.ContainerRecord{}, err
	}
	return res.Container, nil
}

// FinalizeDeleteContainer 通过 Raft 原子提交容器终结删除、资源释放与幂等墓碑写入。
func (r *RaftStore) FinalizeDeleteContainer(containerID string, expectedVersion uint64) error {
	_, _, err := r.propose(Command{
		Op:              OpFinalizeDeleteContainer,
		Now:             time.Now().UTC(),
		ContainerID:     containerID,
		ExpectedVersion: expectedVersion,
	})
	return err
}

// RollbackUnscheduledContainer 通过 Raft 无墓碑撤销未绑定的 Pending 容器及其幂等键。
func (r *RaftStore) RollbackUnscheduledContainer(containerID string, expectedVersion uint64) (bool, error) {
	res, _, err := r.propose(Command{
		Op:              OpRollbackUnscheduledContainer,
		Now:             time.Now().UTC(),
		ContainerID:     containerID,
		ExpectedVersion: expectedVersion,
	})
	if err != nil {
		return false, err
	}
	return res.Reclaimed, nil
}

// UpsertNode 通过 Raft 提交节点新增或替换命令。
func (r *RaftStore) UpsertNode(node domain.NodeRecord) (domain.NodeRecord, error) {
	nodeCopy := cloneNode(node)
	res, _, err := r.propose(Command{
		Op:   OpUpsertNode,
		Now:  time.Now().UTC(),
		Node: &nodeCopy,
	})
	if err != nil {
		return domain.NodeRecord{}, err
	}
	return res.Node, nil
}

// UpdateNode 先在本地无锁执行 mutate 生成确定性目标节点记录，再通过 Raft 复制 OpUpdateNode。
// 与 UpdateContainerState 相同，读取本地状态前必须先校验 r.node.IsLeader() 以防止非 Leader 短路返回
// errNoOp/领域错误；若需严格线性一致的 errNoOp 读语义，应先配合 ReadBarrier。
func (r *RaftStore) UpdateNode(nodeID string, expectedVersion uint64, mutate func(*domain.NodeRecord) error) (domain.NodeRecord, error) {
	r.mu.RLock()
	closed := r.closed
	r.mu.RUnlock()
	if closed {
		return domain.NodeRecord{}, errStoreClosed
	}
	if err := r.checkLeader(); err != nil {
		return domain.NodeRecord{}, err
	}

	r.mu.RLock()
	if r.closed {
		r.mu.RUnlock()
		return domain.NodeRecord{}, errStoreClosed
	}
	oldN, err := r.engine.GetNode(nodeID)
	r.mu.RUnlock()
	if err != nil {
		return domain.NodeRecord{}, err
	}
	if oldN.Version != expectedVersion {
		return domain.NodeRecord{}, ErrVersionConflict
	}

	nextN := oldN
	if err := mutate(&nextN); err != nil {
		return domain.NodeRecord{}, err
	}

	res, _, err := r.propose(Command{
		Op:              OpUpdateNode,
		Now:             time.Now().UTC(),
		NodeID:          nodeID,
		ExpectedVersion: expectedVersion,
		Node:            &nextN,
	})
	if err != nil {
		return domain.NodeRecord{}, err
	}
	return res.Node, nil
}

// HeartbeatNode 通过 Raft 提交独立租约续期命令，仅递增 LeaseVersion 而保持管理版本 Version 不变。
func (r *RaftStore) HeartbeatNode(nodeID string, now, leaseExpiresAt time.Time) (domain.NodeRecord, bool, error) {
	res, _, err := r.propose(Command{
		Op:             OpHeartbeatNode,
		Now:            now.UTC(),
		NodeID:         nodeID,
		LeaseExpiresAt: leaseExpiresAt.UTC(),
	})
	if err != nil {
		return domain.NodeRecord{}, false, err
	}
	return res.Node, res.Reclaimed, nil
}

// MarkNodeUnreachable 通过 Raft 按预期 LeaseVersion 原子判定节点失联，仅递增 LeaseVersion。
func (r *RaftStore) MarkNodeUnreachable(nodeID string, expectedLeaseVersion uint64, now time.Time) (domain.NodeRecord, bool, error) {
	expVer := expectedLeaseVersion
	res, noOp, err := r.propose(Command{
		Op:                   OpMarkNodeUnreachable,
		Now:                  now.UTC(),
		NodeID:               nodeID,
		ExpectedLeaseVersion: &expVer,
	})
	if err != nil {
		return domain.NodeRecord{}, false, err
	}
	return res.Node, !noOp, nil
}

func (r *RaftStore) checkLeader() error {
	if r.node.IsLeader() {
		return nil
	}
	id, addr := r.node.LeaderHint()
	return &raft.NotLeaderError{LeaderID: id, LeaderAddr: addr}
}

// GetContainer 返回当前本地状态机中指定容器的深拷贝副本；线性一致读需由上层先调用 ReadBarrier。
func (r *RaftStore) GetContainer(id string) (domain.ContainerRecord, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.GetContainer(id)
}

// ListContainers 按过滤条件返回本地状态机中的容器深拷贝切片。
func (r *RaftStore) ListContainers(filter ContainerFilter) []domain.ContainerRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.ListContainers(filter)
}

// GetNode 返回当前本地状态机中指定节点的深拷贝副本。
func (r *RaftStore) GetNode(id string) (domain.NodeRecord, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.GetNode(id)
}

// ListNodes 返回当前本地状态机中的全部节点深拷贝切片。
func (r *RaftStore) ListNodes() []domain.NodeRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.ListNodes()
}

// CreateDeployment 将创建 Deployment 命令提交至 Raft 共识层，并在 Leader 上固定时间后复制。
func (r *RaftStore) CreateDeployment(rec domain.DeploymentRecord, idempotencyKey, specHash string) (domain.DeploymentRecord, bool, error) {
	depCopy := cloneDeployment(rec)
	res, _, err := r.propose(Command{
		Op:             OpCreateDeployment,
		Now:            time.Now().UTC(),
		Deployment:     &depCopy,
		IdempotencyKey: idempotencyKey,
		SpecHash:       specHash,
	})
	if err != nil {
		return domain.DeploymentRecord{}, false, err
	}
	return res.Deployment, res.Replayed, nil
}

// UpdateDeployment 先检查领导权并按严格 ID 读取本地状态执行 mutate，再经 Raft 复制 OpUpdateDeployment。
// 与 UpdateContainerState/UpdateNode 一致：读取本地状态前在锁外调用 checkLeader()，避免 Follower 短路返回错误。
func (r *RaftStore) UpdateDeployment(id string, expectedVersion uint64, mutate func(*domain.DeploymentRecord) error) (domain.DeploymentRecord, error) {
	r.mu.RLock()
	closed := r.closed
	r.mu.RUnlock()
	if closed {
		return domain.DeploymentRecord{}, errStoreClosed
	}
	if err := r.checkLeader(); err != nil {
		return domain.DeploymentRecord{}, err
	}

	r.mu.RLock()
	if r.closed {
		r.mu.RUnlock()
		return domain.DeploymentRecord{}, errStoreClosed
	}
	// 直接查 deployments map 而非 GetDeployment，防止传 Name 时误匹配并修改其他同名 ID 的记录。
	rawOld, ok := r.engine.deployments[id]
	if !ok {
		r.mu.RUnlock()
		return domain.DeploymentRecord{}, ErrNotFound
	}
	oldD := cloneDeployment(rawOld)
	r.mu.RUnlock()
	if oldD.Version != expectedVersion {
		return domain.DeploymentRecord{}, ErrVersionConflict
	}

	nextD := oldD
	if err := mutate(&nextD); err != nil {
		return domain.DeploymentRecord{}, err
	}

	res, _, err := r.propose(Command{
		Op:              OpUpdateDeployment,
		Now:             time.Now().UTC(),
		DeploymentID:    id,
		ExpectedVersion: expectedVersion,
		Deployment:      &nextD,
	})
	if err != nil {
		return domain.DeploymentRecord{}, err
	}
	return res.Deployment, nil
}

// FinalizeDeleteDeployment 通过 Raft 原子核验无残留关联容器后删除 Deployment 并写入 "dep:" 墓碑。
func (r *RaftStore) FinalizeDeleteDeployment(id string, expectedVersion uint64) error {
	_, _, err := r.propose(Command{
		Op:              OpFinalizeDeleteDeployment,
		Now:             time.Now().UTC(),
		DeploymentID:    id,
		ExpectedVersion: expectedVersion,
	})
	return err
}

// GetDeployment 返回本地状态机中的指定 Deployment 深拷贝（ID 精确匹配优先，回退 default 活跃名称索引）。
func (r *RaftStore) GetDeployment(idOrName string) (domain.DeploymentRecord, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.GetDeployment(idOrName)
}

// GetDeploymentInNamespace 在指定命名空间内按 ID 或名称查询本地状态机 Deployment，拦截跨命名空间访问。
func (r *RaftStore) GetDeploymentInNamespace(namespace, idOrName string) (domain.DeploymentRecord, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.GetDeploymentInNamespace(namespace, idOrName)
}

// ListDeployments 返回本地状态机中的全部 Deployment 深拷贝切片（按 ID 字典序排列）。
func (r *RaftStore) ListDeployments() []domain.DeploymentRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.ListDeployments()
}

// ListDeploymentsFiltered 按过滤条件返回本地状态机中的 Deployment 深拷贝切片（按 ID 字典序排列）。
func (r *RaftStore) ListDeploymentsFiltered(filter DeploymentFilter) []domain.DeploymentRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.ListDeploymentsFiltered(filter)
}

// CreateNamespace 通过 Raft 提交创建新的多租户命名空间记录并持久化可选幂等键；名称已存在时返回 ErrDuplicateName。
func (r *RaftStore) CreateNamespace(ns domain.NamespaceRecord, idempotencyKey string) (domain.NamespaceRecord, bool, error) {
	nsCopy := domain.CloneNamespaceRecord(ns)
	var specHash string
	if idempotencyKey != "" {
		var err error
		specHash, err = computeNamespaceCreateHash(nsCopy)
		if err != nil {
			return domain.NamespaceRecord{}, false, err
		}
	}
	res, _, err := r.propose(Command{
		Op:             OpUpsertNamespace,
		Now:            time.Now().UTC(),
		Namespace:      &nsCopy,
		IdempotencyKey: idempotencyKey,
		SpecHash:       specHash,
	})
	if err != nil {
		return domain.NamespaceRecord{}, false, err
	}
	return res.Namespace, res.Replayed, nil
}

// UpdateNamespace 先在锁外检查领导权再读取本地状态执行 mutate，随后经 Raft 复制 OpUpdateNamespace。
func (r *RaftStore) UpdateNamespace(name string, expectedVersion uint64, mutate func(*domain.NamespaceRecord) error) (domain.NamespaceRecord, error) {
	r.mu.RLock()
	closed := r.closed
	r.mu.RUnlock()
	if closed {
		return domain.NamespaceRecord{}, errStoreClosed
	}
	if err := r.checkLeader(); err != nil {
		return domain.NamespaceRecord{}, err
	}

	r.mu.RLock()
	if r.closed {
		r.mu.RUnlock()
		return domain.NamespaceRecord{}, errStoreClosed
	}
	rawOld, ok := r.engine.namespaces[name]
	if !ok {
		r.mu.RUnlock()
		return domain.NamespaceRecord{}, ErrNotFound
	}
	oldNS := domain.CloneNamespaceRecord(rawOld)
	r.mu.RUnlock()
	if oldNS.Version != expectedVersion {
		return domain.NamespaceRecord{}, ErrVersionConflict
	}

	nextNS := domain.CloneNamespaceRecord(oldNS)
	if err := mutate(&nextNS); err != nil {
		return domain.NamespaceRecord{}, err
	}
	if nextNS.Name != oldNS.Name {
		return domain.NamespaceRecord{}, errors.New("namespace name is immutable")
	}

	res, _, err := r.propose(Command{
		Op:              OpUpdateNamespace,
		Now:             time.Now().UTC(),
		ExpectedVersion: expectedVersion,
		Namespace:       &nextNS,
	})
	if err != nil {
		return domain.NamespaceRecord{}, err
	}
	return res.Namespace, nil
}

// FinalizeDeleteNamespace 通过 Raft 原子核验无残留容器与 Deployment 后移除非 default 命名空间及局部 RBAC。
func (r *RaftStore) FinalizeDeleteNamespace(name string, expectedVersion uint64) error {
	_, _, err := r.propose(Command{
		Op:                  OpFinalizeDeleteNamespace,
		Now:                 time.Now().UTC(),
		DeleteNamespaceName: name,
		ExpectedVersion:     expectedVersion,
	})
	return err
}

// GetNamespace 返回本地状态机中指定命名空间的深拷贝副本；不存在时返回 ErrNotFound。
func (r *RaftStore) GetNamespace(name string) (domain.NamespaceRecord, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.GetNamespace(name)
}

// ListNamespaces 返回本地状态机中全部命名空间的深拷贝切片（按 Name 字典序排列）。
func (r *RaftStore) ListNamespaces() []domain.NamespaceRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.ListNamespaces()
}

// ApplyRole 通过 Raft 幂等提交 Role/ClusterRole 创建或更新；expectedVersion > 0 时在 StateEngine 内原子校验版本。
func (r *RaftStore) ApplyRole(role domain.RoleRecord, expectedVersion uint64) (domain.RoleRecord, error) {
	roleCopy := domain.CloneRoleRecord(role)
	res, _, err := r.propose(Command{
		Op:              OpApplyRole,
		Now:             time.Now().UTC(),
		Role:            &roleCopy,
		ExpectedVersion: expectedVersion,
	})
	if err != nil {
		return domain.RoleRecord{}, err
	}
	return res.Role, nil
}

// DeleteRole 通过 Raft 按 ID 删除指定 Role/ClusterRole。
func (r *RaftStore) DeleteRole(id string) error {
	_, _, err := r.propose(Command{
		Op:           OpDeleteRole,
		Now:          time.Now().UTC(),
		DeleteRoleID: id,
	})
	return err
}

// GetRole 返回本地状态机中指定 Role/ClusterRole 的深拷贝副本；不存在时返回 ErrNotFound。
func (r *RaftStore) GetRole(id string) (domain.RoleRecord, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.GetRole(id)
}

// ListRoles 返回本地状态机中全部 Role/ClusterRole 的深拷贝切片（按 ID 字典序排列）。
func (r *RaftStore) ListRoles() []domain.RoleRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.ListRoles()
}

// ApplyRoleBinding 通过 Raft 幂等提交 RoleBinding/ClusterRoleBinding 创建或更新；expectedVersion > 0 时在 StateEngine 内原子校验版本。
func (r *RaftStore) ApplyRoleBinding(binding domain.RoleBindingRecord, expectedVersion uint64) (domain.RoleBindingRecord, error) {
	rbCopy := domain.CloneRoleBindingRecord(binding)
	res, _, err := r.propose(Command{
		Op:              OpApplyRoleBinding,
		Now:             time.Now().UTC(),
		RoleBinding:     &rbCopy,
		ExpectedVersion: expectedVersion,
	})
	if err != nil {
		return domain.RoleBindingRecord{}, err
	}
	return res.RoleBinding, nil
}

// DeleteRoleBinding 通过 Raft 按 ID 删除指定 RoleBinding/ClusterRoleBinding。
func (r *RaftStore) DeleteRoleBinding(id string) error {
	_, _, err := r.propose(Command{
		Op:                  OpDeleteRoleBinding,
		Now:                 time.Now().UTC(),
		DeleteRoleBindingID: id,
	})
	return err
}

// GetRoleBinding 返回本地状态机中指定 RoleBinding/ClusterRoleBinding 的深拷贝副本；不存在时返回 ErrNotFound。
func (r *RaftStore) GetRoleBinding(id string) (domain.RoleBindingRecord, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.GetRoleBinding(id)
}

// ListRoleBindings 返回本地状态机中全部 RoleBinding/ClusterRoleBinding 的深拷贝切片（按 ID 字典序排列）。
func (r *RaftStore) ListRoleBindings() []domain.RoleBindingRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.ListRoleBindings()
}

// CreateService 通过 Raft 提交创建 Service 命令，由状态机按确定性 IPAM 分配/校验 ClusterIP。
func (r *RaftStore) CreateService(rec domain.ServiceRecord, idempotencyKey, specHash string) (domain.ServiceRecord, bool, error) {
	svcCopy := domain.CloneServiceRecord(rec)
	res, _, err := r.propose(Command{
		Op:             OpCreateService,
		Now:            time.Now().UTC(),
		Service:        &svcCopy,
		IdempotencyKey: idempotencyKey,
		SpecHash:       specHash,
	})
	if err != nil {
		return domain.ServiceRecord{}, false, err
	}
	return res.Service, res.Replayed, nil
}

// UpdateService 遵循 RaftStore 锁序：先在 r.mu 锁外调用 checkLeader() 防止 Follower 基于陈旧状态短路返回 errNoOp，
// 再直接查 services map（避免传入 Service 名称误命中其他 ID）并克隆后无锁执行 mutate，最后经 Raft 复制提交。
func (r *RaftStore) UpdateService(id string, expectedVersion uint64, mutate func(*domain.ServiceRecord) error) (domain.ServiceRecord, error) {
	r.mu.RLock()
	closed := r.closed
	r.mu.RUnlock()
	if closed {
		return domain.ServiceRecord{}, errStoreClosed
	}
	if err := r.checkLeader(); err != nil {
		return domain.ServiceRecord{}, err
	}

	r.mu.RLock()
	if r.closed {
		r.mu.RUnlock()
		return domain.ServiceRecord{}, errStoreClosed
	}
	rawOld, ok := r.engine.services[id]
	if !ok {
		r.mu.RUnlock()
		return domain.ServiceRecord{}, ErrNotFound
	}
	oldS := domain.CloneServiceRecord(rawOld)
	r.mu.RUnlock()
	if oldS.Version != expectedVersion {
		return domain.ServiceRecord{}, ErrVersionConflict
	}

	nextS := domain.CloneServiceRecord(oldS)
	if err := mutate(&nextS); err != nil {
		return domain.ServiceRecord{}, err
	}

	res, _, err := r.propose(Command{
		Op:              OpUpdateService,
		Now:             time.Now().UTC(),
		ServiceID:       id,
		ExpectedVersion: expectedVersion,
		Service:         &nextS,
	})
	if err != nil {
		return domain.ServiceRecord{}, err
	}
	return res.Service, nil
}

// FinalizeDeleteService 通过 Raft 原子移除 Service、释放 ClusterIP、清除 Endpoints 并写入 "svc:" 幂等墓碑。
func (r *RaftStore) FinalizeDeleteService(id string, expectedVersion uint64) error {
	_, _, err := r.propose(Command{
		Op:              OpFinalizeDeleteService,
		Now:             time.Now().UTC(),
		ServiceID:       id,
		ExpectedVersion: expectedVersion,
	})
	return err
}

// GetService 返回本地状态机中的指定 Service 深拷贝（ID 精确匹配优先，回退 default 活跃名称索引）。
func (r *RaftStore) GetService(idOrName string) (domain.ServiceRecord, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.GetService(idOrName)
}

// GetServiceInNamespace 在指定命名空间内按 ID 或名称查询本地状态机 Service，拦截跨命名空间访问。
func (r *RaftStore) GetServiceInNamespace(namespace, idOrName string) (domain.ServiceRecord, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.GetServiceInNamespace(namespace, idOrName)
}

// ListServices 按过滤条件返回本地状态机中的 Service 深拷贝切片（按 ID 字典序排列）。
func (r *RaftStore) ListServices(filter ServiceFilter) []domain.ServiceRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.ListServices(filter)
}

// UpsertEndpoints 通过 Raft 原子覆盖更新指定 Service 的 Endpoints 记录（expectedVersion > 0 时校验版本）。
func (r *RaftStore) UpsertEndpoints(ep domain.EndpointsRecord, expectedVersion uint64) (domain.EndpointsRecord, error) {
	epCopy := domain.CloneEndpointsRecord(ep)
	res, _, err := r.propose(Command{
		Op:              OpUpsertEndpoints,
		Now:             time.Now().UTC(),
		ExpectedVersion: expectedVersion,
		Endpoints:       &epCopy,
	})
	if err != nil {
		return domain.EndpointsRecord{}, err
	}
	return res.Endpoints, nil
}

// GetEndpoints 返回本地状态机中指定 Service 的 Endpoints 深拷贝（ID 优先，回退 default 名称解析）。
func (r *RaftStore) GetEndpoints(serviceIDOrName string) (domain.EndpointsRecord, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.GetEndpoints(serviceIDOrName)
}

// GetEndpointsInNamespace 在指定命名空间内按 ServiceID 或名称查询本地状态机 Endpoints。
func (r *RaftStore) GetEndpointsInNamespace(namespace, serviceIDOrName string) (domain.EndpointsRecord, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.GetEndpointsInNamespace(namespace, serviceIDOrName)
}

// ListEndpoints 按过滤条件返回本地状态机中的 Endpoints 深拷贝切片（按 ServiceID 字典序排列）。
func (r *RaftStore) ListEndpoints(filter ServiceFilter) []domain.EndpointsRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.ListEndpoints(filter)
}

// CreateHPA 通过 Raft 提交创建 HPA 命令。
func (r *RaftStore) CreateHPA(rec domain.HPARecord, idempotencyKey, specHash string) (domain.HPARecord, bool, error) {
	cp := domain.CloneHPARecord(rec)
	res, _, err := r.propose(Command{Op: OpCreateHPA, Now: time.Now().UTC(), HPA: &cp, IdempotencyKey: idempotencyKey, SpecHash: specHash})
	if err != nil {
		return domain.HPARecord{}, false, err
	}
	return res.HPA, res.Replayed, nil
}

// UpdateHPA 遵循 RaftStore 锁序：锁外 checkLeader -> 严格按 ID 读取克隆 -> 锁外 mutate -> propose。
func (r *RaftStore) UpdateHPA(id string, expectedVersion uint64, mutate func(*domain.HPARecord) error) (domain.HPARecord, error) {
	r.mu.RLock()
	closed := r.closed
	r.mu.RUnlock()
	if closed {
		return domain.HPARecord{}, errStoreClosed
	}
	if err := r.checkLeader(); err != nil {
		return domain.HPARecord{}, err
	}
	r.mu.RLock()
	if r.closed {
		r.mu.RUnlock()
		return domain.HPARecord{}, errStoreClosed
	}
	rawOld, ok := r.engine.hpas[id]
	if !ok {
		r.mu.RUnlock()
		return domain.HPARecord{}, ErrNotFound
	}
	oldH := domain.CloneHPARecord(rawOld)
	r.mu.RUnlock()
	if oldH.Version != expectedVersion {
		return domain.HPARecord{}, ErrVersionConflict
	}
	nextH := domain.CloneHPARecord(oldH)
	if err := mutate(&nextH); err != nil {
		return domain.HPARecord{}, err
	}
	res, _, err := r.propose(Command{Op: OpUpdateHPA, Now: time.Now().UTC(), HPAID: id, ExpectedVersion: expectedVersion, HPA: &nextH})
	if err != nil {
		return domain.HPARecord{}, err
	}
	return res.HPA, nil
}

func (r *RaftStore) FinalizeDeleteHPA(id string, expectedVersion uint64) error {
	_, _, err := r.propose(Command{Op: OpFinalizeDeleteHPA, Now: time.Now().UTC(), HPAID: id, ExpectedVersion: expectedVersion})
	return err
}

func (r *RaftStore) GetHPA(idOrName string) (domain.HPARecord, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.GetHPA(idOrName)
}

func (r *RaftStore) GetHPAInNamespace(namespace, idOrName string) (domain.HPARecord, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.GetHPAInNamespace(namespace, idOrName)
}

func (r *RaftStore) ListHPAs(filter WorkloadFilter) []domain.HPARecord {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.ListHPAs(filter)
}

// CreateDaemonSet 通过 Raft 提交创建 DaemonSet 命令。
func (r *RaftStore) CreateDaemonSet(rec domain.DaemonSetRecord, idempotencyKey, specHash string) (domain.DaemonSetRecord, bool, error) {
	cp := domain.CloneDaemonSetRecord(rec)
	res, _, err := r.propose(Command{Op: OpCreateDaemonSet, Now: time.Now().UTC(), DaemonSet: &cp, IdempotencyKey: idempotencyKey, SpecHash: specHash})
	if err != nil {
		return domain.DaemonSetRecord{}, false, err
	}
	return res.DaemonSet, res.Replayed, nil
}

// UpdateDaemonSet 遵循 RaftStore 锁序执行 CAS 更新并通过 Raft 复制。
func (r *RaftStore) UpdateDaemonSet(id string, expectedVersion uint64, mutate func(*domain.DaemonSetRecord) error) (domain.DaemonSetRecord, error) {
	r.mu.RLock()
	closed := r.closed
	r.mu.RUnlock()
	if closed {
		return domain.DaemonSetRecord{}, errStoreClosed
	}
	if err := r.checkLeader(); err != nil {
		return domain.DaemonSetRecord{}, err
	}
	r.mu.RLock()
	if r.closed {
		r.mu.RUnlock()
		return domain.DaemonSetRecord{}, errStoreClosed
	}
	rawOld, ok := r.engine.daemonSets[id]
	if !ok {
		r.mu.RUnlock()
		return domain.DaemonSetRecord{}, ErrNotFound
	}
	oldDS := domain.CloneDaemonSetRecord(rawOld)
	r.mu.RUnlock()
	if oldDS.Version != expectedVersion {
		return domain.DaemonSetRecord{}, ErrVersionConflict
	}
	nextDS := domain.CloneDaemonSetRecord(oldDS)
	if err := mutate(&nextDS); err != nil {
		return domain.DaemonSetRecord{}, err
	}
	res, _, err := r.propose(Command{Op: OpUpdateDaemonSet, Now: time.Now().UTC(), DaemonSetID: id, ExpectedVersion: expectedVersion, DaemonSet: &nextDS})
	if err != nil {
		return domain.DaemonSetRecord{}, err
	}
	return res.DaemonSet, nil
}

func (r *RaftStore) FinalizeDeleteDaemonSet(id string, expectedVersion uint64) error {
	_, _, err := r.propose(Command{Op: OpFinalizeDeleteDaemonSet, Now: time.Now().UTC(), DaemonSetID: id, ExpectedVersion: expectedVersion})
	return err
}

func (r *RaftStore) GetDaemonSet(idOrName string) (domain.DaemonSetRecord, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.GetDaemonSet(idOrName)
}

func (r *RaftStore) GetDaemonSetInNamespace(namespace, idOrName string) (domain.DaemonSetRecord, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.GetDaemonSetInNamespace(namespace, idOrName)
}

func (r *RaftStore) ListDaemonSets(filter WorkloadFilter) []domain.DaemonSetRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.ListDaemonSets(filter)
}

// CreateJob 通过 Raft 提交创建 Job 命令。
func (r *RaftStore) CreateJob(rec domain.JobRecord, idempotencyKey, specHash string) (domain.JobRecord, bool, error) {
	cp := domain.CloneJobRecord(rec)
	res, _, err := r.propose(Command{Op: OpCreateJob, Now: time.Now().UTC(), Job: &cp, IdempotencyKey: idempotencyKey, SpecHash: specHash})
	if err != nil {
		return domain.JobRecord{}, false, err
	}
	return res.Job, res.Replayed, nil
}

// UpdateJob 遵循 RaftStore 锁序执行 CAS 更新并通过 Raft 复制。
func (r *RaftStore) UpdateJob(id string, expectedVersion uint64, mutate func(*domain.JobRecord) error) (domain.JobRecord, error) {
	r.mu.RLock()
	closed := r.closed
	r.mu.RUnlock()
	if closed {
		return domain.JobRecord{}, errStoreClosed
	}
	if err := r.checkLeader(); err != nil {
		return domain.JobRecord{}, err
	}
	r.mu.RLock()
	if r.closed {
		r.mu.RUnlock()
		return domain.JobRecord{}, errStoreClosed
	}
	rawOld, ok := r.engine.jobs[id]
	if !ok {
		r.mu.RUnlock()
		return domain.JobRecord{}, ErrNotFound
	}
	oldJ := domain.CloneJobRecord(rawOld)
	r.mu.RUnlock()
	if oldJ.Version != expectedVersion {
		return domain.JobRecord{}, ErrVersionConflict
	}
	nextJ := domain.CloneJobRecord(oldJ)
	if err := mutate(&nextJ); err != nil {
		return domain.JobRecord{}, err
	}
	res, _, err := r.propose(Command{Op: OpUpdateJob, Now: time.Now().UTC(), JobID: id, ExpectedVersion: expectedVersion, Job: &nextJ})
	if err != nil {
		return domain.JobRecord{}, err
	}
	return res.Job, nil
}

func (r *RaftStore) FinalizeDeleteJob(id string, expectedVersion uint64) error {
	_, _, err := r.propose(Command{Op: OpFinalizeDeleteJob, Now: time.Now().UTC(), JobID: id, ExpectedVersion: expectedVersion})
	return err
}

func (r *RaftStore) GetJob(idOrName string) (domain.JobRecord, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.GetJob(idOrName)
}

func (r *RaftStore) GetJobInNamespace(namespace, idOrName string) (domain.JobRecord, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.GetJobInNamespace(namespace, idOrName)
}

func (r *RaftStore) ListJobs(filter JobFilter) []domain.JobRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.ListJobs(filter)
}

// CreateCronJob 通过 Raft 提交创建 CronJob 命令。
func (r *RaftStore) CreateCronJob(rec domain.CronJobRecord, idempotencyKey, specHash string) (domain.CronJobRecord, bool, error) {
	cp := domain.CloneCronJobRecord(rec)
	res, _, err := r.propose(Command{Op: OpCreateCronJob, Now: time.Now().UTC(), CronJob: &cp, IdempotencyKey: idempotencyKey, SpecHash: specHash})
	if err != nil {
		return domain.CronJobRecord{}, false, err
	}
	return res.CronJob, res.Replayed, nil
}

// UpdateCronJob 遵循 RaftStore 锁序执行 CAS 更新并通过 Raft 复制。
func (r *RaftStore) UpdateCronJob(id string, expectedVersion uint64, mutate func(*domain.CronJobRecord) error) (domain.CronJobRecord, error) {
	r.mu.RLock()
	closed := r.closed
	r.mu.RUnlock()
	if closed {
		return domain.CronJobRecord{}, errStoreClosed
	}
	if err := r.checkLeader(); err != nil {
		return domain.CronJobRecord{}, err
	}
	r.mu.RLock()
	if r.closed {
		r.mu.RUnlock()
		return domain.CronJobRecord{}, errStoreClosed
	}
	rawOld, ok := r.engine.cronJobs[id]
	if !ok {
		r.mu.RUnlock()
		return domain.CronJobRecord{}, ErrNotFound
	}
	oldCJ := domain.CloneCronJobRecord(rawOld)
	r.mu.RUnlock()
	if oldCJ.Version != expectedVersion {
		return domain.CronJobRecord{}, ErrVersionConflict
	}
	nextCJ := domain.CloneCronJobRecord(oldCJ)
	if err := mutate(&nextCJ); err != nil {
		return domain.CronJobRecord{}, err
	}
	res, _, err := r.propose(Command{Op: OpUpdateCronJob, Now: time.Now().UTC(), CronJobID: id, ExpectedVersion: expectedVersion, CronJob: &nextCJ})
	if err != nil {
		return domain.CronJobRecord{}, err
	}
	return res.CronJob, nil
}

func (r *RaftStore) FinalizeDeleteCronJob(id string, expectedVersion uint64) error {
	_, _, err := r.propose(Command{Op: OpFinalizeDeleteCronJob, Now: time.Now().UTC(), CronJobID: id, ExpectedVersion: expectedVersion})
	return err
}

// ScheduleCronJobRun 通过单条 Raft 日志原子执行 CronJob 调度槽位推进、并发策略处置与子 Job 派生。
func (r *RaftStore) ScheduleCronJobRun(cronJobID string, expectedVersion uint64, scheduledAt time.Time, jobID, jobName string) (ScheduleCronJobResult, error) {
	res, noOp, err := r.propose(Command{
		Op:              OpScheduleCronJobRun,
		Now:             time.Now().UTC(),
		CronJobID:       cronJobID,
		ExpectedVersion: expectedVersion,
		ScheduledAt:     scheduledAt.UTC().Truncate(time.Minute),
		JobID:           jobID,
		JobName:         jobName,
	})
	if err != nil {
		return ScheduleCronJobResult{}, err
	}
	if noOp {
		return ScheduleCronJobResult{CronJob: res.CronJob, Replayed: res.Replayed}, nil
	}
	return ScheduleCronJobResult{
		Job:            res.Job,
		CronJob:        res.CronJob,
		SupersededJobs: res.SupersededJobs,
		Created:        !res.Replayed,
		Replayed:       res.Replayed,
	}, nil
}

func (r *RaftStore) GetCronJob(idOrName string) (domain.CronJobRecord, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.GetCronJob(idOrName)
}

func (r *RaftStore) GetCronJobInNamespace(namespace, idOrName string) (domain.CronJobRecord, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.GetCronJobInNamespace(namespace, idOrName)
}

func (r *RaftStore) ListCronJobs(filter WorkloadFilter) []domain.CronJobRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.ListCronJobs(filter)
}

// CreateStatefulSet 通过 Raft 提交创建 StatefulSet 命令。
func (r *RaftStore) CreateStatefulSet(rec domain.StatefulSetRecord, idempotencyKey, specHash string) (domain.StatefulSetRecord, bool, error) {
	cp := domain.CloneStatefulSetRecord(rec)
	res, _, err := r.propose(Command{Op: OpCreateStatefulSet, Now: time.Now().UTC(), StatefulSet: &cp, IdempotencyKey: idempotencyKey, SpecHash: specHash})
	if err != nil {
		return domain.StatefulSetRecord{}, false, err
	}
	return res.StatefulSet, res.Replayed, nil
}

// UpdateStatefulSet 遵循 RaftStore 锁序执行 CAS 更新并通过 Raft 复制。
func (r *RaftStore) UpdateStatefulSet(id string, expectedVersion uint64, mutate func(*domain.StatefulSetRecord) error) (domain.StatefulSetRecord, error) {
	r.mu.RLock()
	closed := r.closed
	r.mu.RUnlock()
	if closed {
		return domain.StatefulSetRecord{}, errStoreClosed
	}
	if err := r.checkLeader(); err != nil {
		return domain.StatefulSetRecord{}, err
	}
	r.mu.RLock()
	if r.closed {
		r.mu.RUnlock()
		return domain.StatefulSetRecord{}, errStoreClosed
	}
	rawOld, ok := r.engine.statefulSets[id]
	if !ok {
		r.mu.RUnlock()
		return domain.StatefulSetRecord{}, ErrNotFound
	}
	oldSTS := domain.CloneStatefulSetRecord(rawOld)
	r.mu.RUnlock()
	if oldSTS.Version != expectedVersion {
		return domain.StatefulSetRecord{}, ErrVersionConflict
	}
	nextSTS := domain.CloneStatefulSetRecord(oldSTS)
	if err := mutate(&nextSTS); err != nil {
		return domain.StatefulSetRecord{}, err
	}
	res, _, err := r.propose(Command{Op: OpUpdateStatefulSet, Now: time.Now().UTC(), StatefulSetID: id, ExpectedVersion: expectedVersion, StatefulSet: &nextSTS})
	if err != nil {
		return domain.StatefulSetRecord{}, err
	}
	return res.StatefulSet, nil
}

func (r *RaftStore) FinalizeDeleteStatefulSet(id string, expectedVersion uint64) error {
	_, _, err := r.propose(Command{Op: OpFinalizeDeleteStatefulSet, Now: time.Now().UTC(), StatefulSetID: id, ExpectedVersion: expectedVersion})
	return err
}

func (r *RaftStore) GetStatefulSet(idOrName string) (domain.StatefulSetRecord, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.GetStatefulSet(idOrName)
}

func (r *RaftStore) GetStatefulSetInNamespace(namespace, idOrName string) (domain.StatefulSetRecord, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.GetStatefulSetInNamespace(namespace, idOrName)
}

func (r *RaftStore) ListStatefulSets(filter WorkloadFilter) []domain.StatefulSetRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.ListStatefulSets(filter)
}

// AppendEvent 清空调用方传入的 Event.ID 并固定时间戳后经 Raft 复制，
// 使全部副本在 StateEngine.ApplyCommand 中确定性派生相同的 ev-<Seq>。
func (r *RaftStore) AppendEvent(ev domain.EventRecord) (domain.EventRecord, error) {
	now := time.Now().UTC()
	evCopy := cloneEvent(ev)
	evCopy.ID = ""
	if evCopy.Timestamp.IsZero() {
		evCopy.Timestamp = now
	}
	res, _, err := r.propose(Command{
		Op:    OpAppendEvent,
		Now:   now,
		Event: &evCopy,
	})
	if err != nil {
		return domain.EventRecord{}, err
	}
	return res.Event, nil
}

// ListEvents 按过滤条件与游标窗口返回本地状态机中的事件副本切片。
func (r *RaftStore) ListEvents(filter EventFilter) []domain.EventRecord {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.engine.ListEvents(filter)
}

// SubscribeEvents 注册实时事件订阅通道并返回幂等的 unsubscribe 回调。
func (r *RaftStore) SubscribeEvents(bufSize int) (<-chan domain.EventRecord, func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		closedCh := make(chan domain.EventRecord)
		close(closedCh)
		return closedCh, func() {}
	}
	id, ch := r.engine.AddSubscriber(bufSize)
	var once sync.Once
	unsubscribe := func() {
		once.Do(func() {
			r.mu.Lock()
			defer r.mu.Unlock()
			r.engine.RemoveSubscriber(id)
		})
	}
	return ch, unsubscribe
}

// Compact 在 Raft 模式下由底层 Node 按 SnapshotThreshold 自动协调触发以对齐日志截断，此处仅校验关闭状态。
func (r *RaftStore) Compact() error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.closed {
		return errStoreClosed
	}
	return nil
}

// CancelProposals 幂等取消所有在途 Raft Propose 等待（不关闭底层状态机或 WAL），
// 供控制面 Stop() 在等待 reconciler 与 gRPC handler 收敛前快速打断失联多数派上的挂起提议。
func (r *RaftStore) CancelProposals() {
	r.mu.RLock()
	stopPropose := r.proposeStop
	r.mu.RUnlock()
	if stopPropose != nil {
		stopPropose()
	}
}

// Close 幂等取消在途提议、关闭所有事件订阅者，并在释放 r.mu 后停止底层 Raft 节点避免与 Apply 回调死锁。
func (r *RaftStore) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	stopPropose := r.proposeStop
	r.engine.CloseSubscribers()
	r.mu.Unlock()

	if stopPropose != nil {
		stopPropose()
	}
	r.node.Stop()
	return nil
}

func (r *RaftStore) propose(cmd Command) (ApplyResult, bool, error) {
	r.mu.RLock()
	if r.closed {
		r.mu.RUnlock()
		return ApplyResult{}, false, errStoreClosed
	}
	baseCtx := r.proposeCtx
	timeout := r.proposeTimeout
	r.mu.RUnlock()

	payload, err := json.Marshal(cmd)
	if err != nil {
		return ApplyResult{}, false, fmt.Errorf("store: marshal command %s: %w", cmd.Op, err)
	}

	ctx, cancel := context.WithTimeout(baseCtx, timeout)
	defer cancel()

	resp, err := r.node.Propose(ctx, payload)
	if err != nil {
		return ApplyResult{}, false, err
	}
	if len(resp) == 0 {
		return ApplyResult{}, false, nil
	}
	var outcome raftApplyOutcome
	if err := json.Unmarshal(resp, &outcome); err != nil {
		return ApplyResult{}, false, fmt.Errorf("store: decode apply outcome for %s: %w", cmd.Op, err)
	}
	return outcome.Result, outcome.NoOp, nil
}

// checkLegacyStandaloneUpgrade 防止将未迁移的存量单机 WAL/快照目录直接以 Raft 模式打开。
func checkLegacyStandaloneUpgrade(dataDir string) error {
	raftDir := filepath.Join(dataDir, raftSubDirName)
	raftReady, err := anyPathExists(
		filepath.Join(raftDir, raftWALFileName),
		filepath.Join(raftDir, raftSnapFileName),
	)
	if err != nil {
		return fmt.Errorf("store: inspect raft directory %s: %w", raftDir, err)
	}
	if raftReady {
		return nil
	}
	hasLegacy, err := anyPathExists(
		filepath.Join(dataDir, walFileName),
		filepath.Join(dataDir, snapFileName),
	)
	if err != nil {
		return fmt.Errorf("store: inspect legacy standalone files in %s: %w", dataDir, err)
	}
	if hasLegacy {
		return fmt.Errorf("store: refusing to start raft mode on legacy standalone data dir %s: found %s or %s without initialized %s",
			dataDir, walFileName, snapFileName, raftDir)
	}
	return nil
}

func anyPathExists(paths ...string) (bool, error) {
	for _, p := range paths {
		_, err := os.Stat(p)
		if err == nil {
			return true, nil
		}
		if !os.IsNotExist(err) {
			return false, err
		}
	}
	return false, nil
}
