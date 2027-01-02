package controlplane

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"sort"
	"strings"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"github.com/zixiliuyue/container-provisioner/internal/store"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// errInvalidArg 用于在 CAS 回调内将领域参数校验错误显式映射为 gRPC InvalidArgument。
var errInvalidArg = errors.New("invalid argument")

// deploymentCreateHashPayload 覆盖 CreateDeployment 全部不可变创建参数，
// 与仅覆盖归一化 Template 的 DeploymentRecord.SpecHash 严格分离：
// 这样幂等重试时若修改了 Replicas/Strategy/RevisionHistoryLimit 会被识别为冲突拒绝，
// 同时日常 Scale/Pause/Strategy 调整也不会误触发模板版本递增或副本滚动重启。
type deploymentCreateHashPayload struct {
	// default 命名空间下保持空串以 omitempty 省略，确保与 Phase 6 历史幂等哈希字节级一致。
	Namespace            string                    `json:"namespace,omitempty"`
	Name                 string                    `json:"name"`
	Replicas             int32                     `json:"replicas"`
	Strategy             domain.DeploymentStrategy `json:"strategy"`
	RevisionHistoryLimit int32                     `json:"revision_history_limit"`
	TemplateSpecHash     string                    `json:"template_spec_hash"`
}

// SetNodeTaints 原子按“先 Remove 后 Upsert”规则更新节点污点集合。
// ExpectedVersion > 0 时启用单次 CAS 版本锁，冲突返回 Aborted 而非自动重试覆盖并发修改。
func (s *Server) SetNodeTaints(ctx context.Context, req *apiv1.SetNodeTaintsReq) (*apiv1.NodeResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || req.NodeID == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id must not be empty")
	}
	if _, err := s.authorizeRequest(ctx, domain.VerbTaint, domain.ResourceNodes, "*", req.NodeID); err != nil {
		return nil, err
	}
	// 提前校验全部增删污点语法，确保非法输入在节点不存在或重试前即返回 InvalidArgument。
	if _, err := domain.ApplyNodeTaints(nil, req.Upsert, req.Remove); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	mutate := func(n *domain.NodeRecord) error {
		nextTaints, err := domain.ApplyNodeTaints(n.Taints, req.Upsert, req.Remove)
		if err != nil {
			return fmt.Errorf("%w: %v", errInvalidArg, err)
		}
		if taintsEqual(n.Taints, nextTaints) {
			return errNoOp
		}
		n.Taints = nextTaints
		return nil
	}

	var (
		node    domain.NodeRecord
		changed bool
		err     error
	)
	if req.ExpectedVersion > 0 {
		node, changed, err = s.updateNodeWithExpectedVersion(req.NodeID, req.ExpectedVersion, mutate)
	} else {
		node, changed, err = s.updateNodeCAS(ctx, req.NodeID, mutate)
	}
	if err != nil {
		return nil, s.mapDeploymentErr(ctx, err, "set node taints", req.NodeID)
	}
	if changed {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "NodeTaintsUpdated",
			ResourceKind: "Node",
			ResourceID:   req.NodeID,
			NodeID:       req.NodeID,
			Message:      fmt.Sprintf("node %s taints updated (count=%d)", req.NodeID, len(node.Taints)),
		})
		// 提交成功后仅做非阻塞尽力唤醒，避免 Raft 切主时误向调用方返回 LeaderHint。
		s.triggerReconcileAsync()
	}
	return &apiv1.NodeResp{Node: node}, nil
}

// CreateDeployment 校验并创建多副本 Deployment 记录及其初始 Revision=1 快照。
// 存储层幂等哈希覆盖全建参（createIdemHash），记录自身 SpecHash 仅覆盖归一化 Template（tmplSpecHash）。
func (s *Server) CreateDeployment(ctx context.Context, req *apiv1.CreateDeploymentReq) (*apiv1.DeploymentResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request must not be nil")
	}
	ns, err := validateExplicitNamespace(req.Namespace)
	if err != nil {
		return nil, err
	}
	if _, err := s.authorizeRequest(ctx, domain.VerbCreate, domain.ResourceDeployments, ns, req.Name); err != nil {
		return nil, err
	}
	if isReservedIdempotencyPrefix(req.IdempotencyKey) {
		return nil, status.Error(codes.InvalidArgument, reservedIdempotencyPrefixErrMsg)
	}

	normStrategy, normLimit, normTemplate, err := domain.ValidateDeploymentCreate(
		req.Name, req.Replicas, req.Strategy, req.RevisionHistoryLimit, req.Template,
	)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	tmplSpecHash, err := computeSpecHash(normTemplate)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "hash deployment template: %v", err)
	}
	createIdemHash, err := computeDeploymentCreateHash(ns, req.Name, req.Replicas, normStrategy, normLimit, tmplSpecHash)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "hash deployment create args: %v", err)
	}

	id, err := generateDeploymentID()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "generate deployment id: %v", err)
	}
	now := s.now()
	rec := domain.DeploymentRecord{
		ID:                   id,
		Namespace:            ns,
		Name:                 req.Name,
		Replicas:             req.Replicas,
		Strategy:             normStrategy,
		Template:             normTemplate,
		RevisionHistoryLimit: normLimit,
		CurrentRevision:      1,
		SpecHash:             tmplSpecHash,
		Revisions: []domain.DeploymentRevision{{
			Revision:     1,
			SpecHash:     tmplSpecHash,
			Template:     normTemplate,
			ChangeReason: "initial create",
			CreatedAt:    now,
		}},
		CreatedAt: now,
		UpdatedAt: now,
	}

	created, replayed, err := s.store.CreateDeployment(rec, req.IdempotencyKey, createIdemHash)
	if err != nil {
		switch {
		case errors.Is(err, store.ErrCompactFailed):
			// CreateDeployment 已完成落盘与内存提交，仅自动压缩失败，不得失败返回以免客户端重复创建。
			log.Printf("controlplane: auto compact failed after create deployment %s: %v", created.ID, err)
		case errors.Is(err, raft.ErrNotLeader):
			return nil, s.notLeaderErrFrom(ctx, err)
		case errors.Is(err, store.ErrNotFound):
			return nil, status.Errorf(codes.NotFound, "create deployment %s: %v", req.Name, err)
		case errors.Is(err, store.ErrQuotaExceeded):
			return nil, status.Error(codes.ResourceExhausted, err.Error())
		case errors.Is(err, store.ErrIdempotencyConflict), errors.Is(err, store.ErrDuplicateName):
			return nil, status.Error(codes.AlreadyExists, err.Error())
		case errors.Is(err, store.ErrIdempotencyDeleted):
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		case strings.Contains(err.Error(), "is deleting"):
			return nil, status.Error(codes.FailedPrecondition, err.Error())
		default:
			return nil, status.Errorf(codes.Internal, "create deployment %s: %v", req.Name, err)
		}
	}
	if replayed {
		return &apiv1.DeploymentResp{Deployment: created, Replayed: true}, nil
	}

	s.emitEvent(domain.EventRecord{
		Type:         domain.EventNormal,
		Reason:       "DeploymentCreated",
		ResourceKind: "Deployment",
		ResourceID:   created.ID,
		Namespace:    created.Namespace,
		Message:      fmt.Sprintf("deployment %s (%s) created (replicas=%d, revision=1)", created.Name, created.ID, created.Replicas),
	})
	s.triggerReconcileAsync()
	return &apiv1.DeploymentResp{Deployment: created, Replayed: false}, nil
}

// GetDeployment 优先在指定命名空间内按 ID 或名称匹配；未指定命名空间时回退全局 ID 或 default 名称。
func (s *Server) GetDeployment(ctx context.Context, req *apiv1.GetDeploymentReq) (*apiv1.DeploymentResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	if req == nil || req.ID == "" {
		return nil, status.Error(codes.InvalidArgument, "deployment id must not be empty")
	}
	dep, err := s.resolveAuthorizedDeployment(ctx, domain.VerbGet, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}
	return &apiv1.DeploymentResp{Deployment: dep}, nil
}

// ListDeployments 返回授权命名空间内的 Deployment 快照（按 ID 字典序排列）。
func (s *Server) ListDeployments(ctx context.Context, req *apiv1.ListDeploymentsReq) (*apiv1.ListDeploymentsResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	if req != nil && req.Namespace != "" {
		ns, err := validateExplicitNamespace(req.Namespace)
		if err != nil {
			return nil, err
		}
		if _, err := s.authorizeRequest(ctx, domain.VerbList, domain.ResourceDeployments, ns, ""); err != nil {
			return nil, err
		}
		return &apiv1.ListDeploymentsResp{
			Deployments: s.store.ListDeploymentsFiltered(store.DeploymentFilter{Namespace: ns}),
		}, nil
	}
	p, bypass, err := s.resolvePrincipalForList(ctx)
	if err != nil {
		return nil, err
	}
	if bypass {
		return &apiv1.ListDeploymentsResp{Deployments: s.store.ListDeployments()}, nil
	}
	allNS, allowedNS := s.allowedNamespacesFor(p, domain.VerbList, domain.ResourceDeployments)
	if !allNS && len(allowedNS) == 0 {
		s.emitRBACDenied(p, domain.VerbList, domain.ResourceDeployments, "*", "", "no accessible namespaces")
		return nil, status.Error(codes.PermissionDenied, "permission denied: no accessible namespaces")
	}
	all := s.store.ListDeployments()
	if allNS {
		return &apiv1.ListDeploymentsResp{Deployments: all}, nil
	}
	filtered := make([]domain.DeploymentRecord, 0, len(all))
	for _, dep := range all {
		if _, ok := allowedNS[domain.NormalizeNamespace(dep.Namespace)]; ok {
			filtered = append(filtered, dep)
		}
	}
	return &apiv1.ListDeploymentsResp{Deployments: filtered}, nil
}

// SnapshotDeployments 返回本地状态机视图下的全部 Deployment 副本（按 ID 升序），不触发 Raft 读屏障。
// 供只读 Web UI 与 Prometheus 指标在 Leader/Follower 上无阻塞展示已复制状态。
func (s *Server) SnapshotDeployments() []domain.DeploymentRecord {
	return s.store.ListDeployments()
}

// UpdateDeployment 更新 Deployment 模板、发布策略或历史保留上限。
// 若归一化模板哈希与当前 SpecHash 相同，仅原地更新策略/历史上限而不递增 CurrentRevision 或追加重复快照；
// ExpectedVersion > 0 时启用单次 CAS 版本锁以防止并发覆盖或超时重试导致重复递增版本。
func (s *Server) UpdateDeployment(ctx context.Context, req *apiv1.UpdateDeploymentReq) (*apiv1.DeploymentResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || req.ID == "" {
		return nil, status.Error(codes.InvalidArgument, "deployment id must not be empty")
	}
	cur, err := s.resolveAuthorizedDeployment(ctx, domain.VerbUpdate, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}

	now := s.now()
	mutate := func(d *domain.DeploymentRecord) error {
		if d.Deleting {
			return fmt.Errorf("%w: deployment %s is deleting", errPrecondition, d.ID)
		}
		nextStrategy := d.Strategy
		if req.Strategy != nil {
			nextStrategy = *req.Strategy
		}
		nextLimit := d.RevisionHistoryLimit
		if req.RevisionHistoryLimit != 0 {
			nextLimit = req.RevisionHistoryLimit
		}
		normStrategy, normLimit, normTemplate, vErr := domain.ValidateDeploymentUpdate(d.Name, nextStrategy, nextLimit, req.Template)
		if vErr != nil {
			return fmt.Errorf("%w: %v", errInvalidArg, vErr)
		}
		newSpecHash, hErr := computeSpecHash(normTemplate)
		if hErr != nil {
			return fmt.Errorf("hash deployment template: %w", hErr)
		}

		if newSpecHash == d.SpecHash {
			trimmed := trimDeploymentRevisions(d.Revisions, normLimit)
			if deploymentStrategiesEqual(d.Strategy, normStrategy) &&
				d.RevisionHistoryLimit == normLimit &&
				len(trimmed) == len(d.Revisions) {
				return errNoOp
			}
			d.Strategy = normStrategy
			d.RevisionHistoryLimit = normLimit
			d.Revisions = trimmed
			return nil
		}

		d.Strategy = normStrategy
		d.RevisionHistoryLimit = normLimit
		d.CurrentRevision++
		d.SpecHash = newSpecHash
		d.Template = normTemplate
		d.Revisions = append(d.Revisions, domain.DeploymentRevision{
			Revision:     d.CurrentRevision,
			SpecHash:     newSpecHash,
			Template:     normTemplate,
			ChangeReason: req.ChangeReason,
			CreatedAt:    now,
		})
		d.Revisions = trimDeploymentRevisions(d.Revisions, normLimit)
		return nil
	}

	var (
		updated domain.DeploymentRecord
		changed bool
	)
	if req.ExpectedVersion > 0 {
		updated, changed, err = s.updateDeploymentWithExpectedVersion(cur.ID, req.ExpectedVersion, mutate)
	} else {
		updated, changed, err = s.updateDeploymentCAS(cur.ID, mutate)
	}
	if err != nil {
		return nil, s.mapDeploymentErr(ctx, err, "update deployment", req.ID)
	}
	if changed {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "DeploymentUpdated",
			ResourceKind: "Deployment",
			ResourceID:   updated.ID,
			Namespace:    updated.Namespace,
			Message:      fmt.Sprintf("deployment %s updated (revision=%d, spec_hash=%s)", updated.Name, updated.CurrentRevision, shortHash(updated.SpecHash)),
		})
		// 提交完成后仅异步唤醒对账，严禁将后续领导权抖动映射为 FailedPrecondition+LeaderHint。
		s.triggerReconcileAsync()
	}
	return &apiv1.DeploymentResp{Deployment: updated}, nil
}

// ScaleDeployment 仅调整期望副本数，不改变 SpecHash、不递增 CurrentRevision，也不替换已有健康副本。
func (s *Server) ScaleDeployment(ctx context.Context, req *apiv1.ScaleDeploymentReq) (*apiv1.DeploymentResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || req.ID == "" {
		return nil, status.Error(codes.InvalidArgument, "deployment id must not be empty")
	}
	if req.Replicas < 0 {
		return nil, status.Errorf(codes.InvalidArgument, "deployment replicas must be >= 0, got %d", req.Replicas)
	}
	cur, err := s.resolveAuthorizedDeployment(ctx, domain.VerbScale, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}

	var prevReplicas int32
	updated, changed, err := s.updateDeploymentCAS(cur.ID, func(d *domain.DeploymentRecord) error {
		if d.Deleting {
			return fmt.Errorf("%w: deployment %s is deleting", errPrecondition, d.ID)
		}
		if d.Replicas == req.Replicas {
			return errNoOp
		}
		prevReplicas = d.Replicas
		d.Replicas = req.Replicas
		return nil
	})
	if err != nil {
		return nil, s.mapDeploymentErr(ctx, err, "scale deployment", req.ID)
	}
	if changed {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "DeploymentScaled",
			ResourceKind: "Deployment",
			ResourceID:   updated.ID,
			Namespace:    updated.Namespace,
			Message:      fmt.Sprintf("deployment %s scaled %d -> %d", updated.Name, prevReplicas, updated.Replicas),
		})
		s.triggerReconcileAsync()
	}
	return &apiv1.DeploymentResp{Deployment: updated}, nil
}

// RollbackDeployment 将模板回退至指定历史 Revision（Revision==0 时选取上一条历史修订）并递增生成新代次。
// 回滚后对账器会直接复用仍存活且 DeploymentSpecHash 与目标一致的健康副本。
func (s *Server) RollbackDeployment(ctx context.Context, req *apiv1.RollbackDeploymentReq) (*apiv1.DeploymentResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || req.ID == "" {
		return nil, status.Error(codes.InvalidArgument, "deployment id must not be empty")
	}
	cur, err := s.resolveAuthorizedDeployment(ctx, domain.VerbRollback, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}

	now := s.now()
	var targetRev uint64
	mutate := func(d *domain.DeploymentRecord) error {
		if d.Deleting {
			return fmt.Errorf("%w: deployment %s is deleting", errPrecondition, d.ID)
		}
		target, found := findRollbackTarget(d, req.Revision)
		if !found {
			if req.Revision == 0 {
				return fmt.Errorf("%w: deployment %s has no previous revision to rollback", errPrecondition, d.ID)
			}
			return fmt.Errorf("%w: revision %d in deployment %s", store.ErrNotFound, req.Revision, d.ID)
		}
		if target.Revision == d.CurrentRevision {
			return errNoOp
		}
		targetRev = target.Revision
		normTemplate := domain.NormalizeDeploymentTemplate(d.Name, target.Template)
		d.CurrentRevision++
		d.SpecHash = target.SpecHash
		d.Template = normTemplate
		d.Revisions = append(d.Revisions, domain.DeploymentRevision{
			Revision:     d.CurrentRevision,
			SpecHash:     target.SpecHash,
			Template:     normTemplate,
			ChangeReason: fmt.Sprintf("rollback to revision %d", target.Revision),
			CreatedAt:    now,
		})
		d.Revisions = trimDeploymentRevisions(d.Revisions, d.RevisionHistoryLimit)
		return nil
	}

	var (
		updated domain.DeploymentRecord
		changed bool
	)
	if req.ExpectedVersion > 0 {
		updated, changed, err = s.updateDeploymentWithExpectedVersion(cur.ID, req.ExpectedVersion, mutate)
	} else {
		updated, changed, err = s.updateDeploymentCAS(cur.ID, mutate)
	}
	if err != nil {
		return nil, s.mapDeploymentErr(ctx, err, "rollback deployment", req.ID)
	}
	if changed {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "DeploymentRolledBack",
			ResourceKind: "Deployment",
			ResourceID:   updated.ID,
			Namespace:    updated.Namespace,
			Message:      fmt.Sprintf("deployment %s rolled back to revision %d (new revision=%d)", updated.Name, targetRev, updated.CurrentRevision),
		})
		s.triggerReconcileAsync()
	}
	return &apiv1.DeploymentResp{Deployment: updated}, nil
}

// PauseDeployment 冻结 Deployment 的滚动替换与扩缩容对账，但仍维持 Status 实时观测更新。
func (s *Server) PauseDeployment(ctx context.Context, req *apiv1.PauseDeploymentReq) (*apiv1.DeploymentResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || req.ID == "" {
		return nil, status.Error(codes.InvalidArgument, "deployment id must not be empty")
	}
	cur, err := s.resolveAuthorizedDeployment(ctx, domain.VerbUpdate, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}
	updated, changed, err := s.updateDeploymentCAS(cur.ID, func(d *domain.DeploymentRecord) error {
		if d.Deleting {
			return fmt.Errorf("%w: deployment %s is deleting", errPrecondition, d.ID)
		}
		if d.Paused {
			return errNoOp
		}
		d.Paused = true
		return nil
	})
	if err != nil {
		return nil, s.mapDeploymentErr(ctx, err, "pause deployment", req.ID)
	}
	if changed {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "DeploymentPaused",
			ResourceKind: "Deployment",
			ResourceID:   updated.ID,
			Namespace:    updated.Namespace,
			Message:      fmt.Sprintf("deployment %s paused", updated.Name),
		})
	}
	return &apiv1.DeploymentResp{Deployment: updated}, nil
}

// ResumeDeployment 恢复已暂停的 Deployment 继续执行宣言式对账收敛。
func (s *Server) ResumeDeployment(ctx context.Context, req *apiv1.ResumeDeploymentReq) (*apiv1.DeploymentResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || req.ID == "" {
		return nil, status.Error(codes.InvalidArgument, "deployment id must not be empty")
	}
	cur, err := s.resolveAuthorizedDeployment(ctx, domain.VerbUpdate, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}
	updated, changed, err := s.updateDeploymentCAS(cur.ID, func(d *domain.DeploymentRecord) error {
		if d.Deleting {
			return fmt.Errorf("%w: deployment %s is deleting", errPrecondition, d.ID)
		}
		if !d.Paused {
			return errNoOp
		}
		d.Paused = false
		return nil
	})
	if err != nil {
		return nil, s.mapDeploymentErr(ctx, err, "resume deployment", req.ID)
	}
	if changed {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "DeploymentResumed",
			ResourceKind: "Deployment",
			ResourceID:   updated.ID,
			Namespace:    updated.Namespace,
			Message:      fmt.Sprintf("deployment %s resumed", updated.Name),
		})
		s.triggerReconcileAsync()
	}
	return &apiv1.DeploymentResp{Deployment: updated}, nil
}

// DeleteDeployment 幂等标记 Deployment 进入级联删除流程；
// 主记录必须等待对账器确认全部归属容器均已摘除后才会调用 FinalizeDeleteDeployment 移除。
func (s *Server) DeleteDeployment(ctx context.Context, req *apiv1.DeleteDeploymentReq) (*apiv1.DeploymentResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || req.ID == "" {
		return nil, status.Error(codes.InvalidArgument, "deployment id must not be empty")
	}
	cur, err := s.resolveAuthorizedDeployment(ctx, domain.VerbDelete, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}
	updated, changed, err := s.updateDeploymentCAS(cur.ID, func(d *domain.DeploymentRecord) error {
		if d.Deleting {
			return errNoOp
		}
		d.Deleting = true
		return nil
	})
	if err != nil {
		return nil, s.mapDeploymentErr(ctx, err, "delete deployment", req.ID)
	}
	if changed {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "DeploymentDeleting",
			ResourceKind: "Deployment",
			ResourceID:   updated.ID,
			Namespace:    updated.Namespace,
			Message:      fmt.Sprintf("deployment %s marked deleting", updated.Name),
		})
	}
	s.triggerReconcileAsync()
	return &apiv1.DeploymentResp{Deployment: updated}, nil
}

// reconcileNoExecuteTaintsLocked 在持有 reconcileMu 的前提下对账所有容器的 NoExecute 污点状态：
// - 不再满足运行中且已绑定可释放条件的容器：若遗留 TaintEvictAfter 则 CAS 清零一次；
// - 不被容忍或有效宽限为 0s：立即释放回 Pending（保留 PinnedNodeID 与 PlacementEpoch），记录冷却源与 TaintEvicted；
// - 被限时容忍：仅首次设定或被更短宽限收紧时 CAS 写入 TaintEvictAfter；到期后驱逐并清零；
// - 污点移除或无限容忍：仅在 TaintEvictAfter 非空时 CAS 清零一次，避免空转写放大。
func (s *Server) reconcileNoExecuteTaintsLocked(ctx context.Context, now time.Time) {
	nodes := s.store.ListNodes()
	nodesByID := make(map[string]domain.NodeRecord, len(nodes))
	for _, n := range nodes {
		nodesByID[n.ID] = n
	}

	for _, c := range s.store.ListContainers(store.ContainerFilter{}) {
		if ctx != nil && ctx.Err() != nil {
			return
		}
		if c.NodeID == "" || c.DesiredState != domain.DesiredRunning || !isReleasableActualState(c.ActualState) {
			// 对已停机、已脱离或期望非 Running 但仍遗留旧驱逐截止时间的记录执行一次性清理。
			if c.TaintEvictAfter != nil {
				_, _, err := s.updateContainerCAS(c.ID, func(cur *domain.ContainerRecord) error {
					if cur.TaintEvictAfter == nil {
						return errNoOp
					}
					// CAS 重读后若容器已并发重新调度并处于运行态，放弃清零以防误删新定时器。
					if cur.NodeID != "" && cur.DesiredState == domain.DesiredRunning && isReleasableActualState(cur.ActualState) {
						return errNoOp
					}
					cur.TaintEvictAfter = nil
					return nil
				})
				if errors.Is(err, raft.ErrNotLeader) {
					return
				}
				if err != nil && !errors.Is(err, store.ErrNotFound) {
					log.Printf("controlplane: clear stale taint eviction deadline for container %s failed: %v", c.ID, err)
				}
			}
			continue
		}
		node, ok := nodesByID[c.NodeID]
		if !ok {
			continue
		}
		// 处于失联/离线围栏中的 StatefulSet 副本严禁被 NoExecute 污点自动驱逐或重调度，
		// 必须等待原节点恢复或运维显式调用 ForceDeleteStatefulSetPod 解锁，防止双活脑裂挂载。
		if s.isStatefulSetFenced(c) {
			continue
		}

		allTolerated, minTolSec := domain.EvaluateNoExecuteTaints(node.Taints, c.Spec.Tolerations)
		switch {
		case !allTolerated || (minTolSec != nil && *minTolSec == 0):
			reason := "evicted by NoExecute taint"
			if allTolerated && minTolSec != nil && *minTolSec == 0 {
				reason = "NoExecute taint toleration is 0s"
			}
			if err := s.evictContainerForTaintLocked(c.ID, node.ID, reason, now); errors.Is(err, raft.ErrNotLeader) {
				return
			}

		case minTolSec != nil && *minTolSec > 0:
			desiredDeadline := now.Add(clampSecondsToDuration(*minTolSec))
			switch {
			case c.TaintEvictAfter == nil:
				msg := fmt.Sprintf("container %s scheduled for taint eviction at %s (grace=%ds)", c.ID, desiredDeadline.Format(time.RFC3339), *minTolSec)
				if err := s.setOrTightenTaintEvictDeadlineLocked(c, node.ID, desiredDeadline, msg); errors.Is(err, raft.ErrNotLeader) {
					return
				}

			case desiredDeadline.Before(*c.TaintEvictAfter):
				// 节点叠加了更短宽限的 NoExecute 污点，仅向前收紧截止时间，不向后推迟既有驱逐窗口。
				msg := fmt.Sprintf("container %s taint eviction tightened to %s (grace=%ds)", c.ID, desiredDeadline.Format(time.RFC3339), *minTolSec)
				if err := s.setOrTightenTaintEvictDeadlineLocked(c, node.ID, desiredDeadline, msg); errors.Is(err, raft.ErrNotLeader) {
					return
				}

			case !now.Before(*c.TaintEvictAfter):
				if err := s.evictContainerForTaintLocked(c.ID, node.ID, "NoExecute taint toleration expired", now); errors.Is(err, raft.ErrNotLeader) {
					return
				}
			}

		default:
			// 节点已无 NoExecute 污点或全部被无限容忍：若曾设置截止时间则一次性清零。
			if c.TaintEvictAfter != nil {
				_, _, err := s.updateContainerCAS(c.ID, func(cur *domain.ContainerRecord) error {
					if cur.NodeID != node.ID || cur.TaintEvictAfter == nil {
						return errNoOp
					}
					cur.TaintEvictAfter = nil
					return nil
				})
				if errors.Is(err, raft.ErrNotLeader) {
					return
				}
				if err != nil && !errors.Is(err, store.ErrNotFound) {
					log.Printf("controlplane: clear taint eviction deadline for container %s failed: %v", c.ID, err)
				}
			}
		}
	}
}

// setOrTightenTaintEvictDeadlineLocked 统一处理 NoExecute 截止时间的首次写入与向前收紧，
// 并发路径若已写入更早或相同的截止时间则短路为 errNoOp，避免向后推迟驱逐窗口或重复告警。
func (s *Server) setOrTightenTaintEvictDeadlineLocked(c domain.ContainerRecord, nodeID string, desiredDeadline time.Time, msg string) error {
	// 与 evictContainerForTaintLocked 一致，在 CAS 回调内捕获最新 PlacementEpoch 供告警事件使用。
	updatedEpoch := c.PlacementEpoch
	_, updated, err := s.updateContainerCAS(c.ID, func(cur *domain.ContainerRecord) error {
		if cur.NodeID != nodeID || cur.DesiredState != domain.DesiredRunning || !isReleasableActualState(cur.ActualState) {
			return errNoOp
		}
		if cur.TaintEvictAfter != nil && !desiredDeadline.Before(*cur.TaintEvictAfter) {
			return errNoOp
		}
		updatedEpoch = cur.PlacementEpoch
		dl := desiredDeadline
		cur.TaintEvictAfter = &dl
		return nil
	})
	if err != nil {
		if errors.Is(err, raft.ErrNotLeader) {
			return err
		}
		if !errors.Is(err, store.ErrNotFound) {
			log.Printf("controlplane: set taint eviction deadline for container %s failed: %v", c.ID, err)
		}
		return err
	}
	if updated {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventWarning,
			Reason:       "TaintEvictScheduled",
			ResourceKind: "Container",
			ResourceID:   c.ID,
			Namespace:    c.Namespace,
			NodeID:       nodeID,
			Epoch:        updatedEpoch,
			Message:      msg,
		})
	}
	return nil
}

func (s *Server) evictContainerForTaintLocked(containerID, nodeID, reason string, now time.Time) error {
	var (
		evictedEpoch uint64
		evictedNS    string
	)
	_, evicted, err := s.updateContainerCAS(containerID, func(cur *domain.ContainerRecord) error {
		if cur.NodeID != nodeID || cur.DesiredState != domain.DesiredRunning || !isReleasableActualState(cur.ActualState) {
			return errNoOp
		}
		// 保留有卷容器及所有 StatefulSet 副本（含无卷）的固定节点与既有 PlacementEpoch，
		// 确保驱逐后不跨节点漂移且旧节点下次心跳触发 FenceStop。
		if (len(cur.Spec.Volumes) > 0 || cur.OwnerKind == domain.OwnerKindStatefulSet) && cur.PinnedNodeID == "" {
			cur.PinnedNodeID = nodeID
		}
		evictedEpoch = cur.PlacementEpoch
		evictedNS = cur.Namespace
		evictAt := now.UTC()
		cur.ActualState = domain.ActualPending
		cur.NodeID = ""
		cur.AssignedPorts = nil
		cur.IPAddress = ""
		cur.Pid = 0
		cur.Ready = false
		cur.ProbeMessage = ""
		cur.TaintEvictAfter = nil
		// 记录最近一次被驱逐节点与时刻，供本轮及后续冷却窗口内调度器避让该节点防乒乓。
		cur.LastEvictedNodeID = nodeID
		cur.LastEvictedAt = &evictAt
		cur.StatusMessage = reason
		return nil
	})
	if err != nil {
		if errors.Is(err, raft.ErrNotLeader) {
			return err
		}
		if !errors.Is(err, store.ErrNotFound) {
			log.Printf("controlplane: evict container %s from node %s for taint failed: %v", containerID, nodeID, err)
		}
		return err
	}
	if evicted {
		s.evictContainerStats(containerID)
		s.clearScheduleFailed(containerID)
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventWarning,
			Reason:       "TaintEvicted",
			ResourceKind: "Container",
			ResourceID:   containerID,
			Namespace:    evictedNS,
			NodeID:       nodeID,
			Epoch:        evictedEpoch,
			Message:      fmt.Sprintf("evicted container %s from node %s (%s)", containerID, nodeID, reason),
		})
	}
	return nil
}

// reconcileDeploymentsLocked 在持有 reconcileMu 的前提下按 Deployment ID 升序执行声明式对账：
// 覆盖级联删除、暂停观测、Recreate 等待旧副本彻底摘除、RollingUpdate 零中断先起后杀与 Status CAS 刷写。
func (s *Server) reconcileDeploymentsLocked(ctx context.Context) {
	for _, dep := range s.store.ListDeployments() {
		if ctx != nil && ctx.Err() != nil {
			return
		}
		all := s.store.ListContainers(store.ContainerFilter{DeploymentID: dep.ID})
		active, _, newActive, oldActive, oldTerminating := partitionDeploymentContainers(dep.SpecHash, all)

		dep, err := s.syncDeploymentStatusLocked(dep, computeDeploymentStatus(dep, active, newActive))
		if errors.Is(err, raft.ErrNotLeader) {
			return
		}
		if errors.Is(err, store.ErrNotFound) {
			continue
		}

		if dep.Deleting {
			if err := s.reconcileDeploymentDeleteLocked(dep, all); errors.Is(err, raft.ErrNotLeader) {
				return
			}
			continue
		}
		if dep.Paused {
			continue
		}

		var mutated bool
		if dep.Strategy.Normalized().Type == domain.StrategyRecreate {
			mutated, err = s.reconcileDeploymentRecreateLocked(ctx, dep, newActive, oldActive, oldTerminating)
		} else {
			mutated, err = s.reconcileDeploymentRollingUpdateLocked(ctx, dep, all, newActive, oldActive)
		}
		if errors.Is(err, raft.ErrNotLeader) {
			return
		}
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			log.Printf("controlplane: reconcile deployment %s failed: %v", dep.ID, err)
		}
		if mutated {
			after := s.store.ListContainers(store.ContainerFilter{DeploymentID: dep.ID})
			afterActive, _, afterNew, _, _ := partitionDeploymentContainers(dep.SpecHash, after)
			if _, syncErr := s.syncDeploymentStatusLocked(dep, computeDeploymentStatus(dep, afterActive, afterNew)); errors.Is(syncErr, raft.ErrNotLeader) {
				return
			}
		}
	}
}

func (s *Server) reconcileDeploymentDeleteLocked(dep domain.DeploymentRecord, all []domain.ContainerRecord) error {
	for _, c := range all {
		if c.DesiredState == domain.DesiredDeleted {
			// 对尚未被步骤 3 清理完毕且所在节点已不可达/未绑定的在途副本补齐一次终结尝试。
			if s.canFinalizeImmediately(c.NodeID) {
				if err := s.finalizeDeleteCAS(c.ID); errors.Is(err, raft.ErrNotLeader) {
					return err
				}
			}
			continue
		}
		if err := s.deleteContainerInternalLocked(c.ID); errors.Is(err, raft.ErrNotLeader) {
			return err
		}
	}
	if len(s.store.ListContainers(store.ContainerFilter{DeploymentID: dep.ID})) > 0 {
		return nil
	}
	if err := s.finalizeDeleteDeploymentCAS(dep.ID); err != nil {
		return err
	}
	s.emitEvent(domain.EventRecord{
		Type:         domain.EventNormal,
		Reason:       "DeploymentDeleted",
		ResourceKind: "Deployment",
		ResourceID:   dep.ID,
		Namespace:    dep.Namespace,
		Message:      fmt.Sprintf("deployment %s (%s) deleted", dep.Name, dep.ID),
	})
	return nil
}

func (s *Server) reconcileDeploymentRecreateLocked(
	ctx context.Context,
	dep domain.DeploymentRecord,
	newActive, oldActive, oldTerminating []domain.ContainerRecord,
) (bool, error) {
	// Recreate 必须等待所有旧版本容器（含仍处 DesiredDeleted/ActualStopping 的在途副本）彻底摘除后才建新版。
	if len(oldActive) > 0 || len(oldTerminating) > 0 {
		mutated := false
		for _, c := range oldActive {
			if err := s.deleteContainerInternalLocked(c.ID); err != nil {
				if errors.Is(err, raft.ErrNotLeader) {
					return mutated, err
				}
				log.Printf("controlplane: recreate delete old replica %s failed: %v", c.ID, err)
				continue
			}
			mutated = true
		}
		return mutated, nil
	}

	desired := int(dep.Replicas)
	if len(newActive) < desired {
		mutated := false
		for i := len(newActive); i < desired; i++ {
			if ctx != nil && ctx.Err() != nil {
				return mutated, nil
			}
			if _, err := s.createAndScheduleReplicaLocked(ctx, dep); err != nil {
				if errors.Is(err, raft.ErrNotLeader) {
					return mutated, err
				}
				if errors.Is(err, store.ErrDeploymentDeleting) || errors.Is(err, store.ErrNotFound) {
					return mutated, nil
				}
				log.Printf("controlplane: recreate create replica for %s failed: %v", dep.ID, err)
				return mutated, err
			}
			mutated = true
		}
		return mutated, nil
	}

	if len(newActive) > desired {
		candidates := append([]domain.ContainerRecord(nil), newActive...)
		sortScaleDownCandidates(candidates)
		excess := len(candidates) - desired
		mutated := false
		for i := 0; i < excess; i++ {
			if err := s.deleteContainerInternalLocked(candidates[i].ID); err != nil {
				if errors.Is(err, raft.ErrNotLeader) {
					return mutated, err
				}
				log.Printf("controlplane: recreate scale-down replica %s failed: %v", candidates[i].ID, err)
				continue
			}
			mutated = true
		}
		return mutated, nil
	}
	return false, nil
}

func (s *Server) reconcileDeploymentRollingUpdateLocked(
	ctx context.Context,
	dep domain.DeploymentRecord,
	all, newActive, _ []domain.ContainerRecord,
) (bool, error) {
	normStrategy := dep.Strategy.Normalized()
	maxSurge := int(*normStrategy.RollingUpdate.MaxSurge)
	maxUnavailable := int(*normStrategy.RollingUpdate.MaxUnavailable)
	desired := int(dep.Replicas)
	maxTotal := desired + maxSurge
	minAvailable := desired - maxUnavailable
	if minAvailable < 0 {
		minAvailable = 0
	}

	mutated := false
	// 阶段 1：严格计入所有在途 DesiredDeleted 容器于 totalExisting，防止旧副本未清理完即超配激增。
	newCount := len(newActive)
	totalExisting := len(all)
	for newCount < desired && totalExisting < maxTotal {
		if ctx != nil && ctx.Err() != nil {
			return mutated, nil
		}
		if _, err := s.createAndScheduleReplicaLocked(ctx, dep); err != nil {
			if errors.Is(err, raft.ErrNotLeader) {
				return mutated, err
			}
			if errors.Is(err, store.ErrDeploymentDeleting) || errors.Is(err, store.ErrNotFound) {
				return mutated, nil
			}
			log.Printf("controlplane: rolling create replica for %s failed: %v", dep.ID, err)
			break
		}
		mutated = true
		newCount++
		totalExisting++
	}

	// 阶段 2：重读最新快照后再淘汰旧版本或缩容多余新版，保证可用预算口径实时准确。
	freshAll := s.store.ListContainers(store.ContainerFilter{DeploymentID: dep.ID})
	freshActive, _, freshNew, freshOld, _ := partitionDeploymentContainers(dep.SpecHash, freshAll)
	totalReady := 0
	for _, c := range freshActive {
		if isContainerReady(c) {
			totalReady++
		}
	}

	if len(freshOld) > 0 {
		candidates := append([]domain.ContainerRecord(nil), freshOld...)
		sortOldEvictionCandidates(candidates)
		for _, cand := range candidates {
			ready := isContainerReady(cand)
			if !ready || totalReady-1 >= minAvailable {
				if err := s.deleteContainerInternalLocked(cand.ID); err != nil {
					if errors.Is(err, raft.ErrNotLeader) {
						return mutated, err
					}
					log.Printf("controlplane: rolling delete old replica %s failed: %v", cand.ID, err)
					continue
				}
				mutated = true
				if ready {
					totalReady--
				}
				continue
			}
			// 已按“非就绪优先、就绪殿后”排序，首个触及 minAvailable 下限的就绪副本出现即可提前终止。
			break
		}
		return mutated, nil
	}

	if len(freshNew) > desired {
		candidates := append([]domain.ContainerRecord(nil), freshNew...)
		sortScaleDownCandidates(candidates)
		excess := len(candidates) - desired
		for i := 0; i < excess; i++ {
			if err := s.deleteContainerInternalLocked(candidates[i].ID); err != nil {
				if errors.Is(err, raft.ErrNotLeader) {
					return mutated, err
				}
				log.Printf("controlplane: rolling scale-down replica %s failed: %v", candidates[i].ID, err)
				continue
			}
			mutated = true
		}
	}
	return mutated, nil
}

// createAndScheduleReplicaLocked 逐个串行执行“入库 Pending -> schedMu 下同步调度 -> 锁外异步 Dispatch”，
// 确保同一对账拍内后续创建的新副本立刻可见前一副本的拓扑反亲和与资源预占。
func (s *Server) createAndScheduleReplicaLocked(ctx context.Context, dep domain.DeploymentRecord) (domain.ContainerRecord, error) {
	if ctx != nil && ctx.Err() != nil {
		return domain.ContainerRecord{}, ctx.Err()
	}
	id, err := generateContainerID()
	if err != nil {
		return domain.ContainerRecord{}, err
	}
	rec := domain.ContainerRecord{
		ID:                 id,
		Namespace:          dep.Namespace,
		Name:               fmt.Sprintf("%s-r%d-%s", dep.Name, dep.CurrentRevision, strings.TrimPrefix(id, "ctr-")),
		Spec:               dep.Template,
		DesiredState:       domain.DesiredRunning,
		ActualState:        domain.ActualPending,
		DeploymentID:       dep.ID,
		DeploymentRevision: dep.CurrentRevision,
		DeploymentSpecHash: dep.SpecHash,
	}
	created, _, err := s.store.CreateContainer(rec, "", dep.SpecHash)
	if err != nil {
		if errors.Is(err, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after creating replica %s for deployment %s: %v", created.ID, dep.ID, err)
		} else {
			return domain.ContainerRecord{}, err
		}
	}
	s.emitEvent(domain.EventRecord{
		Type:         domain.EventNormal,
		Reason:       "Created",
		ResourceKind: "Container",
		ResourceID:   created.ID,
		Namespace:    created.Namespace,
		Message:      fmt.Sprintf("container %s created for deployment %s (rev=%d)", created.ID, dep.ID, dep.CurrentRevision),
	})

	var (
		scheduledRec domain.ContainerRecord
		scheduled    bool
	)
	for attempt := 0; attempt < maxCASRetries; attempt++ {
		var schedErr error
		scheduledRec, scheduled, schedErr = s.scheduleOneSerialized(created.ID)
		if schedErr == nil {
			break
		}
		if errors.Is(schedErr, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after scheduling replica %s: %v", created.ID, schedErr)
			break
		}
		if errors.Is(schedErr, raft.ErrNotLeader) {
			return created, schedErr
		}
		if errors.Is(schedErr, store.ErrVersionConflict) {
			latest, getErr := s.store.GetContainer(created.ID)
			if getErr != nil {
				return created, getErr
			}
			if latest.NodeID != "" || latest.ActualState != domain.ActualPending || latest.DesiredState != domain.DesiredRunning {
				if latest.NodeID != "" && isDesiredActiveState(latest.ActualState) {
					s.dispatchAsync(latest)
				}
				return latest, nil
			}
			scheduledRec = latest
			continue
		}
		return created, schedErr
	}

	if scheduled {
		s.clearScheduleFailed(scheduledRec.ID)
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "Scheduled",
			ResourceKind: "Container",
			ResourceID:   scheduledRec.ID,
			Namespace:    scheduledRec.Namespace,
			NodeID:       scheduledRec.NodeID,
			Epoch:        scheduledRec.PlacementEpoch,
			Message:      fmt.Sprintf("scheduled onto node %s (epoch=%d)", scheduledRec.NodeID, scheduledRec.PlacementEpoch),
		})
		s.dispatchAsync(scheduledRec)
		return scheduledRec, nil
	}
	if scheduledRec.ID != "" {
		s.emitScheduleFailedThrottled(created.Namespace, created.ID, scheduledRec.StatusMessage)
		return scheduledRec, nil
	}
	s.emitScheduleFailedThrottled(created.Namespace, created.ID, "")
	return created, nil
}

// deleteContainerInternalLocked 将目标容器标记 DesiredDeleted；
// 若未绑定节点或所属节点已不可达/离线则立即终结摘除，否则在锁外异步推送 stopAsync 等待心跳确认。
func (s *Server) deleteContainerInternalLocked(containerID string) error {
	updated, _, err := s.updateContainerCAS(containerID, func(c *domain.ContainerRecord) error {
		nextActual := c.ActualState
		if c.NodeID != "" && isDesiredActiveState(c.ActualState) &&
			domain.CanTransitionActual(c.ActualState, domain.ActualStopping) {
			nextActual = domain.ActualStopping
		}
		if c.DesiredState == domain.DesiredDeleted && c.ActualState == nextActual {
			return errNoOp
		}
		c.DesiredState = domain.DesiredDeleted
		c.ActualState = nextActual
		c.Ready = false
		return nil
	})
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil
		}
		return err
	}
	s.evictContainerStats(updated.ID)
	s.clearScheduleFailed(updated.ID)
	if s.canFinalizeImmediately(updated.NodeID) {
		return s.finalizeDeleteCAS(updated.ID)
	}
	s.stopAsync(updated, 0, true)
	return nil
}

func (s *Server) syncDeploymentStatusLocked(dep domain.DeploymentRecord, desiredStatus domain.DeploymentStatus) (domain.DeploymentRecord, error) {
	if dep.Status == desiredStatus {
		return dep, nil
	}
	updated, _, err := s.updateDeploymentCAS(dep.ID, func(d *domain.DeploymentRecord) error {
		if d.Status == desiredStatus {
			return errNoOp
		}
		d.Status = desiredStatus
		return nil
	})
	if err != nil {
		if !errors.Is(err, raft.ErrNotLeader) && !errors.Is(err, store.ErrNotFound) {
			log.Printf("controlplane: update status for deployment %s failed: %v", dep.ID, err)
		}
		return dep, err
	}
	return updated, nil
}

func (s *Server) finalizeDeleteDeploymentCAS(depID string) error {
	for i := 0; i < maxCASRetries; i++ {
		cur, err := s.store.GetDeployment(depID)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return nil
			}
			return err
		}
		err = s.store.FinalizeDeleteDeployment(depID, cur.Version)
		if err == nil || errors.Is(err, store.ErrCompactFailed) {
			if errors.Is(err, store.ErrCompactFailed) {
				log.Printf("controlplane: auto compact failed after finalizing deployment %s: %v", depID, err)
			}
			return nil
		}
		if errors.Is(err, store.ErrNotFound) {
			return nil
		}
		if errors.Is(err, store.ErrVersionConflict) {
			continue
		}
		return err
	}
	return fmt.Errorf("%w: finalize deployment %s", store.ErrVersionConflict, depID)
}

func (s *Server) updateDeploymentCAS(id string, mutate func(*domain.DeploymentRecord) error) (domain.DeploymentRecord, bool, error) {
	for i := 0; i < maxCASRetries; i++ {
		cur, err := s.store.GetDeployment(id)
		if err != nil {
			return domain.DeploymentRecord{}, false, err
		}
		updated, err := s.store.UpdateDeployment(id, cur.Version, mutate)
		if err == nil {
			return updated, true, nil
		}
		if errors.Is(err, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after updating deployment %s: %v", id, err)
			return updated, true, nil
		}
		if errors.Is(err, errNoOp) {
			return cur, false, nil
		}
		if errors.Is(err, store.ErrVersionConflict) {
			continue
		}
		return cur, false, err
	}
	return domain.DeploymentRecord{}, false, fmt.Errorf("%w: update deployment %s", store.ErrVersionConflict, id)
}

func (s *Server) updateDeploymentWithExpectedVersion(id string, expectedVersion uint64, mutate func(*domain.DeploymentRecord) error) (domain.DeploymentRecord, bool, error) {
	updated, err := s.store.UpdateDeployment(id, expectedVersion, mutate)
	if err == nil {
		return updated, true, nil
	}
	if errors.Is(err, store.ErrCompactFailed) {
		log.Printf("controlplane: auto compact failed after updating deployment %s: %v", id, err)
		return updated, true, nil
	}
	if errors.Is(err, errNoOp) {
		cur, getErr := s.store.GetDeployment(id)
		if getErr != nil {
			return domain.DeploymentRecord{}, false, getErr
		}
		return cur, false, nil
	}
	return domain.DeploymentRecord{}, false, err
}

func (s *Server) updateNodeWithExpectedVersion(id string, expectedVersion uint64, mutate func(*domain.NodeRecord) error) (domain.NodeRecord, bool, error) {
	updated, err := s.store.UpdateNode(id, expectedVersion, mutate)
	if err == nil {
		return updated, true, nil
	}
	if errors.Is(err, store.ErrCompactFailed) {
		log.Printf("controlplane: auto compact failed after updating node %s: %v", id, err)
		return updated, true, nil
	}
	if errors.Is(err, errNoOp) {
		cur, getErr := s.store.GetNode(id)
		if getErr != nil {
			return domain.NodeRecord{}, false, getErr
		}
		return cur, false, nil
	}
	return domain.NodeRecord{}, false, err
}

func (s *Server) mapDeploymentErr(ctx context.Context, err error, action, target string) error {
	if errors.Is(err, errInvalidArg) {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	return s.mapMutationErr(ctx, err, action, target)
}

func partitionDeploymentContainers(specHash string, all []domain.ContainerRecord) (active, terminating, newActive, oldActive, oldTerminating []domain.ContainerRecord) {
	for _, c := range all {
		if c.DesiredState == domain.DesiredDeleted {
			terminating = append(terminating, c)
			if c.DeploymentSpecHash != specHash {
				oldTerminating = append(oldTerminating, c)
			}
			continue
		}
		active = append(active, c)
		if c.DeploymentSpecHash == specHash {
			newActive = append(newActive, c)
		} else {
			oldActive = append(oldActive, c)
		}
	}
	return active, terminating, newActive, oldActive, oldTerminating
}

// computeDeploymentStatus 统计活跃托管副本实时状态：
// AvailableReplicas 统计全部活跃且 Ready 的副本（含滚动期间的健康旧版本与新版本），
// 以准确反映零中断滚动升级的对外可用副本数（对齐 Kubernetes AvailableReplicas 语义）。
// UnavailableReplicas 基于 max(dep.Replicas, replicas)-ready 计算（下限 0），
// 避免 Recreate 停旧建新空窗期或初始/扩缩容创建缺额时错误汇报为 0，同时保留激增超额副本的未就绪计数。
func computeDeploymentStatus(dep domain.DeploymentRecord, active, newActive []domain.ContainerRecord) domain.DeploymentStatus {
	ready := int32(0)
	for _, c := range active {
		if isContainerReady(c) {
			ready++
		}
	}
	replicas := int32(len(active))
	unavailable := max(dep.Replicas, replicas) - ready
	if unavailable < 0 {
		unavailable = 0
	}
	return domain.DeploymentStatus{
		ObservedRevision:    dep.CurrentRevision,
		Replicas:            replicas,
		UpdatedReplicas:     int32(len(newActive)),
		ReadyReplicas:       ready,
		AvailableReplicas:   ready,
		UnavailableReplicas: unavailable,
	}
}

func isContainerReady(c domain.ContainerRecord) bool {
	return c.DesiredState == domain.DesiredRunning && c.ActualState == domain.ActualRunning && c.Ready
}

func evictionTier(c domain.ContainerRecord) int {
	if c.ActualState == domain.ActualFailed || c.ActualState == domain.ActualStopped {
		return 0
	}
	if !isContainerReady(c) {
		return 1
	}
	return 2
}

// sortOldEvictionCandidates 将旧版本淘汰顺序排为：失败/已停优先 -> 其他未就绪 -> 就绪（同层按创建时间升序稳定淘汰）。
func sortOldEvictionCandidates(items []domain.ContainerRecord) {
	sort.Slice(items, func(i, j int) bool {
		ti, tj := evictionTier(items[i]), evictionTier(items[j])
		if ti != tj {
			return ti < tj
		}
		if !items[i].CreatedAt.Equal(items[j].CreatedAt) {
			return items[i].CreatedAt.Before(items[j].CreatedAt)
		}
		return items[i].ID < items[j].ID
	})
}

// sortScaleDownCandidates 将缩容淘汰顺序排为：失败/已停优先 -> 其他未就绪 -> 就绪（同层优先淘汰最新创建副本）。
func sortScaleDownCandidates(items []domain.ContainerRecord) {
	sort.Slice(items, func(i, j int) bool {
		ti, tj := evictionTier(items[i]), evictionTier(items[j])
		if ti != tj {
			return ti < tj
		}
		if !items[i].CreatedAt.Equal(items[j].CreatedAt) {
			return items[i].CreatedAt.After(items[j].CreatedAt)
		}
		return items[i].ID > items[j].ID
	})
}

func findRollbackTarget(dep *domain.DeploymentRecord, wanted uint64) (domain.DeploymentRevision, bool) {
	if wanted == 0 {
		var best domain.DeploymentRevision
		found := false
		for _, rev := range dep.Revisions {
			if rev.Revision < dep.CurrentRevision && (!found || rev.Revision > best.Revision) {
				best = rev
				found = true
			}
		}
		return best, found
	}
	for _, rev := range dep.Revisions {
		if rev.Revision == wanted {
			return rev, true
		}
	}
	return domain.DeploymentRevision{}, false
}

func trimDeploymentRevisions(revs []domain.DeploymentRevision, limit int32) []domain.DeploymentRevision {
	if limit <= 0 {
		limit = domain.DefaultDeploymentRevisionHistoryLimit
	}
	if len(revs) <= int(limit) {
		return revs
	}
	start := len(revs) - int(limit)
	out := make([]domain.DeploymentRevision, int(limit))
	copy(out, revs[start:])
	return out
}

func deploymentStrategiesEqual(a, b domain.DeploymentStrategy) bool {
	na := a.Normalized()
	nb := b.Normalized()
	if na.Type != nb.Type {
		return false
	}
	if (na.RollingUpdate == nil) != (nb.RollingUpdate == nil) {
		return false
	}
	if na.RollingUpdate == nil {
		return true
	}
	return int32PtrEqual(na.RollingUpdate.MaxUnavailable, nb.RollingUpdate.MaxUnavailable) &&
		int32PtrEqual(na.RollingUpdate.MaxSurge, nb.RollingUpdate.MaxSurge)
}

func int32PtrEqual(a, b *int32) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func taintsEqual(a, b []domain.Taint) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func computeDeploymentCreateHash(namespace, name string, replicas int32, strategy domain.DeploymentStrategy, limit int32, tmplSpecHash string) (string, error) {
	normNS := domain.NormalizeNamespace(namespace)
	payload := deploymentCreateHashPayload{
		Name:                 name,
		Replicas:             replicas,
		Strategy:             strategy,
		RevisionHistoryLimit: limit,
		TemplateSpecHash:     tmplSpecHash,
	}
	if normNS != domain.DefaultNamespace {
		payload.Namespace = normNS
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

func generateDeploymentID() (string, error) {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return "dep-" + hex.EncodeToString(raw[:]), nil
}

func clampSecondsToDuration(sec int64) time.Duration {
	const maxSec = int64(math.MaxInt64 / int64(time.Second))
	if sec >= maxSec {
		return time.Duration(math.MaxInt64)
	}
	return time.Duration(sec) * time.Second
}

func shortHash(h string) string {
	if len(h) <= 12 {
		return h
	}
	return h[:12]
}
