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
	"strconv"
	"strings"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"github.com/zixiliuyue/container-provisioner/internal/store"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// SnapshotHPAs 返回本地状态机视图下的全部 HPA 副本（不触发 Raft 读屏障），供只读 WebUI 使用。
func (s *Server) SnapshotHPAs() []domain.HPARecord {
	return s.store.ListHPAs(store.WorkloadFilter{})
}

// SnapshotDaemonSets 返回本地状态机视图下的全部 DaemonSet 副本（不触发 Raft 读屏障）。
func (s *Server) SnapshotDaemonSets() []domain.DaemonSetRecord {
	return s.store.ListDaemonSets(store.WorkloadFilter{})
}

// SnapshotJobs 返回本地状态机视图下的全部 Job 副本（不触发 Raft 读屏障）。
func (s *Server) SnapshotJobs() []domain.JobRecord {
	return s.store.ListJobs(store.JobFilter{})
}

// SnapshotCronJobs 返回本地状态机视图下的全部 CronJob 副本（不触发 Raft 读屏障）。
func (s *Server) SnapshotCronJobs() []domain.CronJobRecord {
	return s.store.ListCronJobs(store.WorkloadFilter{})
}

// SnapshotStatefulSets 返回本地状态机视图下的全部 StatefulSet 副本（不触发 Raft 读屏障）。
func (s *Server) SnapshotStatefulSets() []domain.StatefulSetRecord {
	return s.store.ListStatefulSets(store.WorkloadFilter{})
}

// ==================== HPA RPCs ====================

func (s *Server) CreateHPA(ctx context.Context, req *apiv1.CreateHPAReq) (*apiv1.HPAResp, error) {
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
	if _, err := s.authorizeRequest(ctx, domain.VerbCreate, domain.ResourceHPAs, ns, req.Name); err != nil {
		return nil, err
	}
	if isReservedIdempotencyPrefix(req.IdempotencyKey) {
		return nil, status.Error(codes.InvalidArgument, reservedIdempotencyPrefixErrMsg)
	}
	raw := domain.HPARecord{
		Namespace:            ns,
		Name:                 req.Name,
		TargetDeployment:     req.TargetDeployment,
		MinReplicas:          req.MinReplicas,
		MaxReplicas:          req.MaxReplicas,
		TargetCPUPercent:     req.TargetCPUPercent,
		TargetMemPercent:     req.TargetMemPercent,
		ScaleUpCooldownSec:   req.ScaleUpCooldownSec,
		ScaleDownCooldownSec: req.ScaleDownCooldownSec,
	}
	if err := domain.ValidateHPARecord(raw); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	norm := domain.NormalizeHPARecord(raw)
	specHash, err := hashJSONPayload(struct {
		Namespace            string `json:"namespace"`
		Name                 string `json:"name"`
		TargetDeployment     string `json:"target_deployment"`
		MinReplicas          int32  `json:"min_replicas"`
		MaxReplicas          int32  `json:"max_replicas"`
		TargetCPUPercent     int32  `json:"target_cpu_percent"`
		TargetMemPercent     int32  `json:"target_mem_percent"`
		ScaleUpCooldownSec   int32  `json:"scale_up_cooldown_sec"`
		ScaleDownCooldownSec int32  `json:"scale_down_cooldown_sec"`
	}{
		Namespace:            norm.Namespace,
		Name:                 norm.Name,
		TargetDeployment:     norm.TargetDeployment,
		MinReplicas:          norm.MinReplicas,
		MaxReplicas:          norm.MaxReplicas,
		TargetCPUPercent:     norm.TargetCPUPercent,
		TargetMemPercent:     norm.TargetMemPercent,
		ScaleUpCooldownSec:   norm.ScaleUpCooldownSec,
		ScaleDownCooldownSec: norm.ScaleDownCooldownSec,
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "hash hpa spec: %v", err)
	}
	id, err := generateWorkloadID("hpa")
	if err != nil {
		return nil, status.Errorf(codes.Internal, "generate hpa id: %v", err)
	}
	now := s.now()
	norm.ID = id
	norm.CreatedAt = now
	norm.UpdatedAt = now

	created, replayed, err := s.store.CreateHPA(norm, req.IdempotencyKey, specHash)
	if err != nil {
		if errors.Is(err, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after create hpa %s: %v", created.ID, err)
		} else {
			return nil, s.mapWorkloadErr(ctx, err, "create hpa", req.Name)
		}
	}
	if replayed {
		return &apiv1.HPAResp{HPA: created, Replayed: true}, nil
	}
	s.emitEvent(domain.EventRecord{
		Type:         domain.EventNormal,
		Reason:       "HPACreated",
		ResourceKind: "HPA",
		ResourceID:   created.ID,
		Namespace:    created.Namespace,
		Message:      fmt.Sprintf("hpa %s (%s) created for deployment %s", created.Name, created.ID, created.TargetDeployment),
	})
	s.triggerReconcileAsync()
	return &apiv1.HPAResp{HPA: created, Replayed: false}, nil
}

func (s *Server) GetHPA(ctx context.Context, req *apiv1.GetHPAReq) (*apiv1.HPAResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ID) == "" {
		return nil, status.Error(codes.InvalidArgument, "hpa id must not be empty")
	}
	rec, err := s.resolveAuthorizedHPA(ctx, domain.VerbGet, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}
	return &apiv1.HPAResp{HPA: rec}, nil
}

func (s *Server) ListHPAs(ctx context.Context, req *apiv1.ListHPAsReq) (*apiv1.ListHPAsResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	if req != nil && req.Namespace != "" {
		ns, err := validateExplicitNamespace(req.Namespace)
		if err != nil {
			return nil, err
		}
		if _, err := s.authorizeRequest(ctx, domain.VerbList, domain.ResourceHPAs, ns, ""); err != nil {
			return nil, err
		}
		return &apiv1.ListHPAsResp{HPAs: s.store.ListHPAs(store.WorkloadFilter{Namespace: ns})}, nil
	}
	p, bypass, err := s.resolvePrincipalForList(ctx)
	if err != nil {
		return nil, err
	}
	all := s.store.ListHPAs(store.WorkloadFilter{})
	if bypass {
		return &apiv1.ListHPAsResp{HPAs: all}, nil
	}
	allNS, allowedNS := s.allowedNamespacesFor(p, domain.VerbList, domain.ResourceHPAs)
	if !allNS && len(allowedNS) == 0 {
		s.emitRBACDenied(p, domain.VerbList, domain.ResourceHPAs, "*", "", "no accessible namespaces")
		return nil, status.Error(codes.PermissionDenied, "permission denied: no accessible namespaces")
	}
	if allNS {
		return &apiv1.ListHPAsResp{HPAs: all}, nil
	}
	out := make([]domain.HPARecord, 0, len(all))
	for _, item := range all {
		if _, ok := allowedNS[domain.NormalizeNamespace(item.Namespace)]; ok {
			out = append(out, item)
		}
	}
	return &apiv1.ListHPAsResp{HPAs: out}, nil
}

func (s *Server) UpdateHPA(ctx context.Context, req *apiv1.UpdateHPAReq) (*apiv1.HPAResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ID) == "" {
		return nil, status.Error(codes.InvalidArgument, "hpa id must not be empty")
	}
	cur, err := s.resolveAuthorizedHPA(ctx, domain.VerbUpdate, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}
	mutate := func(h *domain.HPARecord) error {
		if h.Deleting {
			return fmt.Errorf("%w: hpa %s is deleting", errPrecondition, h.ID)
		}
		cand := domain.CloneHPARecord(*h)
		cand.MinReplicas = req.MinReplicas
		cand.MaxReplicas = req.MaxReplicas
		cand.TargetCPUPercent = req.TargetCPUPercent
		cand.TargetMemPercent = req.TargetMemPercent
		cand.ScaleUpCooldownSec = req.ScaleUpCooldownSec
		cand.ScaleDownCooldownSec = req.ScaleDownCooldownSec
		if err := domain.ValidateHPARecord(cand); err != nil {
			return fmt.Errorf("%w: %v", errInvalidArg, err)
		}
		norm := domain.NormalizeHPARecord(cand)
		if h.MinReplicas == norm.MinReplicas && h.MaxReplicas == norm.MaxReplicas &&
			h.TargetCPUPercent == norm.TargetCPUPercent && h.TargetMemPercent == norm.TargetMemPercent &&
			h.ScaleUpCooldownSec == norm.ScaleUpCooldownSec && h.ScaleDownCooldownSec == norm.ScaleDownCooldownSec {
			return errNoOp
		}
		h.MinReplicas = norm.MinReplicas
		h.MaxReplicas = norm.MaxReplicas
		h.TargetCPUPercent = norm.TargetCPUPercent
		h.TargetMemPercent = norm.TargetMemPercent
		h.ScaleUpCooldownSec = norm.ScaleUpCooldownSec
		h.ScaleDownCooldownSec = norm.ScaleDownCooldownSec
		return nil
	}
	var (
		updated domain.HPARecord
		changed bool
	)
	if req.ExpectedVersion > 0 {
		updated, changed, err = s.updateHPAWithExpectedVersion(cur.ID, req.ExpectedVersion, mutate)
	} else {
		updated, changed, err = s.updateHPACAS(cur.ID, mutate)
	}
	if err != nil {
		return nil, s.mapWorkloadErr(ctx, err, "update hpa", req.ID)
	}
	if changed {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "HPAUpdated",
			ResourceKind: "HPA",
			ResourceID:   updated.ID,
			Namespace:    updated.Namespace,
			Message:      fmt.Sprintf("hpa %s updated (version=%d)", updated.Name, updated.Version),
		})
		s.triggerReconcileAsync()
	}
	return &apiv1.HPAResp{HPA: updated}, nil
}

func (s *Server) DeleteHPA(ctx context.Context, req *apiv1.DeleteHPAReq) (*apiv1.HPAResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ID) == "" {
		return nil, status.Error(codes.InvalidArgument, "hpa id must not be empty")
	}
	cur, err := s.resolveAuthorizedHPA(ctx, domain.VerbDelete, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}
	updated, changed, err := s.updateHPACAS(cur.ID, func(h *domain.HPARecord) error {
		if h.Deleting {
			return errNoOp
		}
		h.Deleting = true
		return nil
	})
	if err != nil {
		return nil, s.mapWorkloadErr(ctx, err, "delete hpa", req.ID)
	}
	if changed {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "HPADeleting",
			ResourceKind: "HPA",
			ResourceID:   updated.ID,
			Namespace:    updated.Namespace,
			Message:      fmt.Sprintf("hpa %s (%s) marked deleting", updated.Name, updated.ID),
		})
	}
	s.triggerReconcileAsync()
	return &apiv1.HPAResp{HPA: updated}, nil
}

// ==================== DaemonSet RPCs ====================

func (s *Server) CreateDaemonSet(ctx context.Context, req *apiv1.CreateDaemonSetReq) (*apiv1.DaemonSetResp, error) {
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
	if _, err := s.authorizeRequest(ctx, domain.VerbCreate, domain.ResourceDaemonSets, ns, req.Name); err != nil {
		return nil, err
	}
	if isReservedIdempotencyPrefix(req.IdempotencyKey) {
		return nil, status.Error(codes.InvalidArgument, reservedIdempotencyPrefixErrMsg)
	}
	raw := domain.DaemonSetRecord{
		Namespace: ns,
		Name:      req.Name,
		Template:  req.Template,
	}
	if err := domain.ValidateDaemonSetRecord(raw); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	norm := domain.NormalizeDaemonSetRecord(raw)
	tmplHash, err := computeSpecHash(norm.Template)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "hash daemonset template: %v", err)
	}
	createHash, err := hashJSONPayload(struct {
		Namespace    string `json:"namespace"`
		Name         string `json:"name"`
		TemplateHash string `json:"template_hash"`
	}{Namespace: norm.Namespace, Name: norm.Name, TemplateHash: tmplHash})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "hash daemonset create args: %v", err)
	}
	id, err := generateWorkloadID("ds")
	if err != nil {
		return nil, status.Errorf(codes.Internal, "generate daemonset id: %v", err)
	}
	now := s.now()
	norm.ID = id
	norm.Revision = 1
	norm.SpecHash = tmplHash
	norm.CreatedAt = now
	norm.UpdatedAt = now

	created, replayed, err := s.store.CreateDaemonSet(norm, req.IdempotencyKey, createHash)
	if err != nil {
		if errors.Is(err, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after create daemonset %s: %v", created.ID, err)
		} else {
			return nil, s.mapWorkloadErr(ctx, err, "create daemonset", req.Name)
		}
	}
	if replayed {
		return &apiv1.DaemonSetResp{DaemonSet: created, Replayed: true}, nil
	}
	s.emitEvent(domain.EventRecord{
		Type:         domain.EventNormal,
		Reason:       "DaemonSetCreated",
		ResourceKind: "DaemonSet",
		ResourceID:   created.ID,
		Namespace:    created.Namespace,
		Message:      fmt.Sprintf("daemonset %s (%s) created (rev=1)", created.Name, created.ID),
	})
	s.triggerReconcileAsync()
	return &apiv1.DaemonSetResp{DaemonSet: created, Replayed: false}, nil
}

func (s *Server) GetDaemonSet(ctx context.Context, req *apiv1.GetDaemonSetReq) (*apiv1.DaemonSetResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ID) == "" {
		return nil, status.Error(codes.InvalidArgument, "daemonset id must not be empty")
	}
	rec, err := s.resolveAuthorizedDaemonSet(ctx, domain.VerbGet, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}
	return &apiv1.DaemonSetResp{DaemonSet: rec}, nil
}

func (s *Server) ListDaemonSets(ctx context.Context, req *apiv1.ListDaemonSetsReq) (*apiv1.ListDaemonSetsResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	if req != nil && req.Namespace != "" {
		ns, err := validateExplicitNamespace(req.Namespace)
		if err != nil {
			return nil, err
		}
		if _, err := s.authorizeRequest(ctx, domain.VerbList, domain.ResourceDaemonSets, ns, ""); err != nil {
			return nil, err
		}
		return &apiv1.ListDaemonSetsResp{DaemonSets: s.store.ListDaemonSets(store.WorkloadFilter{Namespace: ns})}, nil
	}
	p, bypass, err := s.resolvePrincipalForList(ctx)
	if err != nil {
		return nil, err
	}
	all := s.store.ListDaemonSets(store.WorkloadFilter{})
	if bypass {
		return &apiv1.ListDaemonSetsResp{DaemonSets: all}, nil
	}
	allNS, allowedNS := s.allowedNamespacesFor(p, domain.VerbList, domain.ResourceDaemonSets)
	if !allNS && len(allowedNS) == 0 {
		s.emitRBACDenied(p, domain.VerbList, domain.ResourceDaemonSets, "*", "", "no accessible namespaces")
		return nil, status.Error(codes.PermissionDenied, "permission denied: no accessible namespaces")
	}
	if allNS {
		return &apiv1.ListDaemonSetsResp{DaemonSets: all}, nil
	}
	out := make([]domain.DaemonSetRecord, 0, len(all))
	for _, item := range all {
		if _, ok := allowedNS[domain.NormalizeNamespace(item.Namespace)]; ok {
			out = append(out, item)
		}
	}
	return &apiv1.ListDaemonSetsResp{DaemonSets: out}, nil
}

func (s *Server) UpdateDaemonSet(ctx context.Context, req *apiv1.UpdateDaemonSetReq) (*apiv1.DaemonSetResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ID) == "" {
		return nil, status.Error(codes.InvalidArgument, "daemonset id must not be empty")
	}
	cur, err := s.resolveAuthorizedDaemonSet(ctx, domain.VerbUpdate, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}
	mutate := func(ds *domain.DaemonSetRecord) error {
		if ds.Deleting {
			return fmt.Errorf("%w: daemonset %s is deleting", errPrecondition, ds.ID)
		}
		cand := domain.CloneDaemonSetRecord(*ds)
		cand.Template = req.Template
		if err := domain.ValidateDaemonSetRecord(cand); err != nil {
			return fmt.Errorf("%w: %v", errInvalidArg, err)
		}
		norm := domain.NormalizeDaemonSetRecord(cand)
		nextHash, err := computeSpecHash(norm.Template)
		if err != nil {
			return err
		}
		if nextHash == ds.SpecHash {
			return errNoOp
		}
		ds.Template = norm.Template
		ds.SpecHash = nextHash
		ds.Revision++
		return nil
	}
	var (
		updated domain.DaemonSetRecord
		changed bool
	)
	if req.ExpectedVersion > 0 {
		updated, changed, err = s.updateDaemonSetWithExpectedVersion(cur.ID, req.ExpectedVersion, mutate)
	} else {
		updated, changed, err = s.updateDaemonSetCAS(cur.ID, mutate)
	}
	if err != nil {
		return nil, s.mapWorkloadErr(ctx, err, "update daemonset", req.ID)
	}
	if changed {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "DaemonSetUpdated",
			ResourceKind: "DaemonSet",
			ResourceID:   updated.ID,
			Namespace:    updated.Namespace,
			Message:      fmt.Sprintf("daemonset %s updated (rev=%d)", updated.Name, updated.Revision),
		})
		s.triggerReconcileAsync()
	}
	return &apiv1.DaemonSetResp{DaemonSet: updated}, nil
}

func (s *Server) DeleteDaemonSet(ctx context.Context, req *apiv1.DeleteDaemonSetReq) (*apiv1.DaemonSetResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ID) == "" {
		return nil, status.Error(codes.InvalidArgument, "daemonset id must not be empty")
	}
	cur, err := s.resolveAuthorizedDaemonSet(ctx, domain.VerbDelete, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}
	updated, changed, err := s.updateDaemonSetCAS(cur.ID, func(ds *domain.DaemonSetRecord) error {
		if ds.Deleting {
			return errNoOp
		}
		ds.Deleting = true
		return nil
	})
	if err != nil {
		return nil, s.mapWorkloadErr(ctx, err, "delete daemonset", req.ID)
	}
	if changed {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "DaemonSetDeleting",
			ResourceKind: "DaemonSet",
			ResourceID:   updated.ID,
			Namespace:    updated.Namespace,
			Message:      fmt.Sprintf("daemonset %s (%s) marked deleting", updated.Name, updated.ID),
		})
	}
	s.triggerReconcileAsync()
	return &apiv1.DaemonSetResp{DaemonSet: updated}, nil
}

// ==================== Job RPCs ====================

func (s *Server) CreateJob(ctx context.Context, req *apiv1.CreateJobReq) (*apiv1.JobResp, error) {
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
	if _, err := s.authorizeRequest(ctx, domain.VerbCreate, domain.ResourceJobs, ns, req.Name); err != nil {
		return nil, err
	}
	if isReservedIdempotencyPrefix(req.IdempotencyKey) {
		return nil, status.Error(codes.InvalidArgument, reservedIdempotencyPrefixErrMsg)
	}
	// BackoffLimit 为 nil 时应用默认 6，显式传 0 则必须原样保留。
	backoff := domain.DefaultJobBackoffLimit
	if req.BackoffLimit != nil {
		backoff = *req.BackoffLimit
	}
	raw := domain.JobRecord{
		Namespace:    ns,
		Name:         req.Name,
		Completions:  req.Completions,
		Parallelism:  req.Parallelism,
		BackoffLimit: backoff,
		Template:     req.Template,
	}
	if err := domain.ValidateJobRecord(raw); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	norm := domain.NormalizeJobRecord(raw)
	tmplHash, err := computeSpecHash(norm.Template)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "hash job template: %v", err)
	}
	createHash, err := hashJSONPayload(struct {
		Namespace    string `json:"namespace"`
		Name         string `json:"name"`
		Completions  int32  `json:"completions"`
		Parallelism  int32  `json:"parallelism"`
		BackoffLimit int32  `json:"backoff_limit"`
		TemplateHash string `json:"template_hash"`
	}{
		Namespace:    norm.Namespace,
		Name:         norm.Name,
		Completions:  norm.Completions,
		Parallelism:  norm.Parallelism,
		BackoffLimit: norm.BackoffLimit,
		TemplateHash: tmplHash,
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "hash job create args: %v", err)
	}
	id, err := generateWorkloadID("job")
	if err != nil {
		return nil, status.Errorf(codes.Internal, "generate job id: %v", err)
	}
	now := s.now()
	norm.ID = id
	norm.SpecHash = createHash
	norm.CreatedAt = now
	norm.UpdatedAt = now

	created, replayed, err := s.store.CreateJob(norm, req.IdempotencyKey, createHash)
	if err != nil {
		if errors.Is(err, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after create job %s: %v", created.ID, err)
		} else {
			return nil, s.mapWorkloadErr(ctx, err, "create job", req.Name)
		}
	}
	if replayed {
		return &apiv1.JobResp{Job: created, Replayed: true}, nil
	}
	s.emitEvent(domain.EventRecord{
		Type:         domain.EventNormal,
		Reason:       "JobCreated",
		ResourceKind: "Job",
		ResourceID:   created.ID,
		Namespace:    created.Namespace,
		Message:      fmt.Sprintf("job %s (%s) created (completions=%d, parallelism=%d)", created.Name, created.ID, created.Completions, created.Parallelism),
	})
	s.triggerReconcileAsync()
	return &apiv1.JobResp{Job: created, Replayed: false}, nil
}

func (s *Server) GetJob(ctx context.Context, req *apiv1.GetJobReq) (*apiv1.JobResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ID) == "" {
		return nil, status.Error(codes.InvalidArgument, "job id must not be empty")
	}
	rec, err := s.resolveAuthorizedJob(ctx, domain.VerbGet, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}
	return &apiv1.JobResp{Job: rec}, nil
}

func (s *Server) ListJobs(ctx context.Context, req *apiv1.ListJobsReq) (*apiv1.ListJobsResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	cronJobID := ""
	if req != nil {
		cronJobID = strings.TrimSpace(req.CronJobID)
	}
	if req != nil && req.Namespace != "" {
		ns, err := validateExplicitNamespace(req.Namespace)
		if err != nil {
			return nil, err
		}
		if _, err := s.authorizeRequest(ctx, domain.VerbList, domain.ResourceJobs, ns, ""); err != nil {
			return nil, err
		}
		return &apiv1.ListJobsResp{Jobs: s.store.ListJobs(store.JobFilter{Namespace: ns, CronJobID: cronJobID})}, nil
	}
	p, bypass, err := s.resolvePrincipalForList(ctx)
	if err != nil {
		return nil, err
	}
	all := s.store.ListJobs(store.JobFilter{CronJobID: cronJobID})
	if bypass {
		return &apiv1.ListJobsResp{Jobs: all}, nil
	}
	allNS, allowedNS := s.allowedNamespacesFor(p, domain.VerbList, domain.ResourceJobs)
	if !allNS && len(allowedNS) == 0 {
		s.emitRBACDenied(p, domain.VerbList, domain.ResourceJobs, "*", "", "no accessible namespaces")
		return nil, status.Error(codes.PermissionDenied, "permission denied: no accessible namespaces")
	}
	if allNS {
		return &apiv1.ListJobsResp{Jobs: all}, nil
	}
	out := make([]domain.JobRecord, 0, len(all))
	for _, item := range all {
		if _, ok := allowedNS[domain.NormalizeNamespace(item.Namespace)]; ok {
			out = append(out, item)
		}
	}
	return &apiv1.ListJobsResp{Jobs: out}, nil
}

func (s *Server) DeleteJob(ctx context.Context, req *apiv1.DeleteJobReq) (*apiv1.JobResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ID) == "" {
		return nil, status.Error(codes.InvalidArgument, "job id must not be empty")
	}
	cur, err := s.resolveAuthorizedJob(ctx, domain.VerbDelete, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}
	updated, changed, err := s.updateJobCAS(cur.ID, func(j *domain.JobRecord) error {
		if j.Deleting {
			return errNoOp
		}
		j.Deleting = true
		return nil
	})
	if err != nil {
		return nil, s.mapWorkloadErr(ctx, err, "delete job", req.ID)
	}
	if changed {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "JobDeleting",
			ResourceKind: "Job",
			ResourceID:   updated.ID,
			Namespace:    updated.Namespace,
			Message:      fmt.Sprintf("job %s (%s) marked deleting", updated.Name, updated.ID),
		})
	}
	s.triggerReconcileAsync()
	return &apiv1.JobResp{Job: updated}, nil
}

// ==================== CronJob RPCs ====================

func (s *Server) CreateCronJob(ctx context.Context, req *apiv1.CreateCronJobReq) (*apiv1.CronJobResp, error) {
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
	if _, err := s.authorizeRequest(ctx, domain.VerbCreate, domain.ResourceCronJobs, ns, req.Name); err != nil {
		return nil, err
	}
	if isReservedIdempotencyPrefix(req.IdempotencyKey) {
		return nil, status.Error(codes.InvalidArgument, reservedIdempotencyPrefixErrMsg)
	}
	raw := domain.CronJobRecord{
		Namespace:         ns,
		Name:              req.Name,
		Schedule:          req.Schedule,
		ConcurrencyPolicy: req.ConcurrencyPolicy,
		Suspend:           req.Suspend,
		JobTemplate:       req.JobTemplate,
	}
	if err := domain.ValidateCronJobRecord(raw); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	norm := domain.NormalizeCronJobRecord(raw)
	jobTmplHash, err := computeJobSpecHash(norm.JobTemplate)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "hash cronjob template: %v", err)
	}
	createHash, err := hashJSONPayload(struct {
		Namespace         string                   `json:"namespace"`
		Name              string                   `json:"name"`
		Schedule          string                   `json:"schedule"`
		ConcurrencyPolicy domain.ConcurrencyPolicy `json:"concurrency_policy"`
		Suspend           bool                     `json:"suspend"`
		JobTemplateHash   string                   `json:"job_template_hash"`
	}{
		Namespace:         norm.Namespace,
		Name:              norm.Name,
		Schedule:          norm.Schedule,
		ConcurrencyPolicy: norm.ConcurrencyPolicy,
		Suspend:           norm.Suspend,
		JobTemplateHash:   jobTmplHash,
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "hash cronjob create args: %v", err)
	}
	id, err := generateWorkloadID("cj")
	if err != nil {
		return nil, status.Errorf(codes.Internal, "generate cronjob id: %v", err)
	}
	now := s.now()
	norm.ID = id
	norm.SpecHash = jobTmplHash
	norm.CreatedAt = now
	norm.UpdatedAt = now

	created, replayed, err := s.store.CreateCronJob(norm, req.IdempotencyKey, createHash)
	if err != nil {
		if errors.Is(err, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after create cronjob %s: %v", created.ID, err)
		} else {
			return nil, s.mapWorkloadErr(ctx, err, "create cronjob", req.Name)
		}
	}
	if replayed {
		return &apiv1.CronJobResp{CronJob: created, Replayed: true}, nil
	}
	s.emitEvent(domain.EventRecord{
		Type:         domain.EventNormal,
		Reason:       "CronJobCreated",
		ResourceKind: "CronJob",
		ResourceID:   created.ID,
		Namespace:    created.Namespace,
		Message:      fmt.Sprintf("cronjob %s (%s) created (schedule=%q)", created.Name, created.ID, created.Schedule),
	})
	s.triggerReconcileAsync()
	return &apiv1.CronJobResp{CronJob: created, Replayed: false}, nil
}

func (s *Server) GetCronJob(ctx context.Context, req *apiv1.GetCronJobReq) (*apiv1.CronJobResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ID) == "" {
		return nil, status.Error(codes.InvalidArgument, "cronjob id must not be empty")
	}
	rec, err := s.resolveAuthorizedCronJob(ctx, domain.VerbGet, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}
	return &apiv1.CronJobResp{CronJob: rec}, nil
}

func (s *Server) ListCronJobs(ctx context.Context, req *apiv1.ListCronJobsReq) (*apiv1.ListCronJobsResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	if req != nil && req.Namespace != "" {
		ns, err := validateExplicitNamespace(req.Namespace)
		if err != nil {
			return nil, err
		}
		if _, err := s.authorizeRequest(ctx, domain.VerbList, domain.ResourceCronJobs, ns, ""); err != nil {
			return nil, err
		}
		return &apiv1.ListCronJobsResp{CronJobs: s.store.ListCronJobs(store.WorkloadFilter{Namespace: ns})}, nil
	}
	p, bypass, err := s.resolvePrincipalForList(ctx)
	if err != nil {
		return nil, err
	}
	all := s.store.ListCronJobs(store.WorkloadFilter{})
	if bypass {
		return &apiv1.ListCronJobsResp{CronJobs: all}, nil
	}
	allNS, allowedNS := s.allowedNamespacesFor(p, domain.VerbList, domain.ResourceCronJobs)
	if !allNS && len(allowedNS) == 0 {
		s.emitRBACDenied(p, domain.VerbList, domain.ResourceCronJobs, "*", "", "no accessible namespaces")
		return nil, status.Error(codes.PermissionDenied, "permission denied: no accessible namespaces")
	}
	if allNS {
		return &apiv1.ListCronJobsResp{CronJobs: all}, nil
	}
	out := make([]domain.CronJobRecord, 0, len(all))
	for _, item := range all {
		if _, ok := allowedNS[domain.NormalizeNamespace(item.Namespace)]; ok {
			out = append(out, item)
		}
	}
	return &apiv1.ListCronJobsResp{CronJobs: out}, nil
}

func (s *Server) UpdateCronJob(ctx context.Context, req *apiv1.UpdateCronJobReq) (*apiv1.CronJobResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ID) == "" {
		return nil, status.Error(codes.InvalidArgument, "cronjob id must not be empty")
	}
	cur, err := s.resolveAuthorizedCronJob(ctx, domain.VerbUpdate, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}
	mutate := func(cj *domain.CronJobRecord) error {
		if cj.Deleting {
			return fmt.Errorf("%w: cronjob %s is deleting", errPrecondition, cj.ID)
		}
		cand := domain.CloneCronJobRecord(*cj)
		if req.Schedule != "" {
			cand.Schedule = req.Schedule
		}
		if req.ConcurrencyPolicy != "" {
			cand.ConcurrencyPolicy = req.ConcurrencyPolicy
		}
		if req.Suspend != nil {
			cand.Suspend = *req.Suspend
		}
		if req.JobTemplate != nil {
			cand.JobTemplate = domain.CloneJobSpec(*req.JobTemplate)
		}
		if err := domain.ValidateCronJobRecord(cand); err != nil {
			return fmt.Errorf("%w: %v", errInvalidArg, err)
		}
		norm := domain.NormalizeCronJobRecord(cand)
		nextHash, err := computeJobSpecHash(norm.JobTemplate)
		if err != nil {
			return err
		}
		if cj.Schedule == norm.Schedule && cj.ConcurrencyPolicy == norm.ConcurrencyPolicy &&
			cj.Suspend == norm.Suspend && cj.SpecHash == nextHash {
			return errNoOp
		}
		cj.Schedule = norm.Schedule
		cj.ConcurrencyPolicy = norm.ConcurrencyPolicy
		cj.Suspend = norm.Suspend
		cj.JobTemplate = norm.JobTemplate
		cj.SpecHash = nextHash
		return nil
	}
	var (
		updated domain.CronJobRecord
		changed bool
	)
	if req.ExpectedVersion > 0 {
		updated, changed, err = s.updateCronJobWithExpectedVersion(cur.ID, req.ExpectedVersion, mutate)
	} else {
		updated, changed, err = s.updateCronJobCAS(cur.ID, mutate)
	}
	if err != nil {
		return nil, s.mapWorkloadErr(ctx, err, "update cronjob", req.ID)
	}
	if changed {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "CronJobUpdated",
			ResourceKind: "CronJob",
			ResourceID:   updated.ID,
			Namespace:    updated.Namespace,
			Message:      fmt.Sprintf("cronjob %s updated (version=%d)", updated.Name, updated.Version),
		})
		s.triggerReconcileAsync()
	}
	return &apiv1.CronJobResp{CronJob: updated}, nil
}

func (s *Server) SuspendCronJob(ctx context.Context, req *apiv1.SuspendCronJobReq) (*apiv1.CronJobResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ID) == "" {
		return nil, status.Error(codes.InvalidArgument, "cronjob id must not be empty")
	}
	cur, err := s.resolveAuthorizedCronJob(ctx, domain.VerbUpdate, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}
	updated, changed, err := s.updateCronJobCAS(cur.ID, func(cj *domain.CronJobRecord) error {
		if cj.Deleting {
			return fmt.Errorf("%w: cronjob %s is deleting", errPrecondition, cj.ID)
		}
		if cj.Suspend == req.Suspend {
			return errNoOp
		}
		cj.Suspend = req.Suspend
		return nil
	})
	if err != nil {
		return nil, s.mapWorkloadErr(ctx, err, "suspend cronjob", req.ID)
	}
	if changed {
		reason := "CronJobResumed"
		if updated.Suspend {
			reason = "CronJobSuspended"
		}
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       reason,
			ResourceKind: "CronJob",
			ResourceID:   updated.ID,
			Namespace:    updated.Namespace,
			Message:      fmt.Sprintf("cronjob %s suspend=%v", updated.Name, updated.Suspend),
		})
		s.triggerReconcileAsync()
	}
	return &apiv1.CronJobResp{CronJob: updated}, nil
}

// TriggerCronJob 手工立即派生一个归属 CronJob 的子 Job（不推进周期调度锚点 LastScheduleTime）：
//   - 当携带 IdempotencyKey 且目标 Job 仍存在时，跳过 ConcurrencyForbid 预检直接放行至 CreateJob 执行重放/冲突校验；
//   - ConcurrencyReplace 下采用“先创后替”多步非原子顺序：先快照旧活跃子 Job ID 列表并完成 CreateJob 校验与落盘，
//     仅当 CreateJob 成功且 !replayed 时再将快照内的旧活跃 Job 逐个标为 Deleting/Completed/Replaced，
//     防止墓碑重放、幂等冲突、CronJob 删除中、重名、配额不足或切主失败时误杀既有活跃 Job。
func (s *Server) TriggerCronJob(ctx context.Context, req *apiv1.TriggerCronJobReq) (*apiv1.JobResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ID) == "" {
		return nil, status.Error(codes.InvalidArgument, "cronjob id must not be empty")
	}
	if isReservedIdempotencyPrefix(req.IdempotencyKey) {
		return nil, status.Error(codes.InvalidArgument, reservedIdempotencyPrefixErrMsg)
	}
	cj, err := s.resolveAuthorizedCronJob(ctx, domain.VerbTrigger, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}
	if cj.Deleting {
		return nil, status.Errorf(codes.FailedPrecondition, "cronjob %s is deleting", cj.ID)
	}

	now := s.now()
	ns := domain.NormalizeNamespace(cj.Namespace)
	triggerHash, err := hashJSONPayload(struct {
		CronJobID string `json:"cron_job_id"`
		SpecHash  string `json:"spec_hash"`
		Manual    bool   `json:"manual"`
	}{CronJobID: cj.ID, SpecHash: cj.SpecHash, Manual: true})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "hash manual trigger spec: %v", err)
	}

	var jobID, jobName string
	alreadyExists := false
	if req.IdempotencyKey != "" {
		sum := sha256.Sum256([]byte(ns + "\x00" + cj.ID + "\x00" + req.IdempotencyKey))
		short := hex.EncodeToString(sum[:])[:12]
		jobID = "job-manual-" + short
		jobName = trimDNS1123WithSuffix(cj.Name, "-m-"+short)
		if _, gErr := s.store.GetJob(jobID); gErr == nil {
			alreadyExists = true
		}
	} else {
		jobID, err = generateWorkloadID("job")
		if err != nil {
			return nil, status.Errorf(codes.Internal, "generate manual job id: %v", err)
		}
		short := strings.TrimPrefix(jobID, "job-")
		if len(short) > 8 {
			short = short[:8]
		}
		jobName = trimDNS1123WithSuffix(cj.Name, "-m-"+strconv.FormatInt(now.Unix(), 10)+"-"+short)
	}

	var activeJobIDs []string
	if !alreadyExists {
		for _, j := range s.store.ListJobs(store.JobFilter{CronJobID: cj.ID}) {
			if !j.Completed && !j.Deleting {
				activeJobIDs = append(activeJobIDs, j.ID)
			}
		}
		if cj.ConcurrencyPolicy == domain.ConcurrencyForbid && len(activeJobIDs) > 0 {
			return nil, status.Errorf(codes.FailedPrecondition, "cronjob %s has %d active job(s) and concurrency_policy is Forbid", cj.ID, len(activeJobIDs))
		}
	}

	tpl := domain.NormalizeJobSpec(cj.JobTemplate)
	schedAt := now.UTC().Truncate(time.Minute)
	jobRec := domain.JobRecord{
		ID:           jobID,
		Namespace:    ns,
		Name:         jobName,
		CronJobID:    cj.ID,
		ScheduledAt:  &schedAt,
		Completions:  tpl.Completions,
		Parallelism:  tpl.Parallelism,
		BackoffLimit: tpl.BackoffLimit,
		Template:     tpl.Template,
		SpecHash:     cj.SpecHash,
		CreatedAt:    now,
		UpdatedAt:    now,
	}
	// 手工触发刻意复用按命名空间隔离的 "job:" 幂等分桶（而非周期调度专用的 "cjslot:" 分桶），
	// 调用方应避免在同一命名空间内让 CreateJob 与 TriggerCronJob 共用相同的 IdempotencyKey。
	created, replayed, err := s.store.CreateJob(jobRec, req.IdempotencyKey, triggerHash)
	if err != nil {
		if errors.Is(err, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after manual trigger cronjob %s: %v", cj.ID, err)
		} else {
			return nil, s.mapWorkloadErr(ctx, err, "trigger cronjob", cj.ID)
		}
	}
	if replayed {
		return &apiv1.JobResp{Job: created, Replayed: true}, nil
	}
	if cj.ConcurrencyPolicy == domain.ConcurrencyReplace {
		for _, oldID := range activeJobIDs {
			if oldID == created.ID {
				continue
			}
			_, _, rErr := s.updateJobCAS(oldID, func(cur *domain.JobRecord) error {
				if cur.Completed || cur.Deleting {
					return errNoOp
				}
				cur.Deleting = true
				cur.Completed = true
				cur.CompletionReason = "Replaced"
				return nil
			})
			if rErr != nil && !errors.Is(rErr, store.ErrNotFound) {
				return nil, s.mapWorkloadErr(ctx, rErr, "replace active job", oldID)
			}
		}
	}
	s.emitEvent(domain.EventRecord{
		Type:         domain.EventNormal,
		Reason:       "CronJobTriggered",
		ResourceKind: "CronJob",
		ResourceID:   cj.ID,
		Namespace:    ns,
		Message:      fmt.Sprintf("cronjob %s manually triggered job %s", cj.Name, created.ID),
	})
	s.triggerReconcileAsync()
	return &apiv1.JobResp{Job: created, Replayed: false}, nil
}

func (s *Server) DeleteCronJob(ctx context.Context, req *apiv1.DeleteCronJobReq) (*apiv1.CronJobResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ID) == "" {
		return nil, status.Error(codes.InvalidArgument, "cronjob id must not be empty")
	}
	cur, err := s.resolveAuthorizedCronJob(ctx, domain.VerbDelete, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}
	updated, changed, err := s.updateCronJobCAS(cur.ID, func(cj *domain.CronJobRecord) error {
		if cj.Deleting {
			return errNoOp
		}
		cj.Deleting = true
		return nil
	})
	if err != nil {
		return nil, s.mapWorkloadErr(ctx, err, "delete cronjob", req.ID)
	}
	if changed {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "CronJobDeleting",
			ResourceKind: "CronJob",
			ResourceID:   updated.ID,
			Namespace:    updated.Namespace,
			Message:      fmt.Sprintf("cronjob %s (%s) marked deleting", updated.Name, updated.ID),
		})
	}
	s.triggerReconcileAsync()
	return &apiv1.CronJobResp{CronJob: updated}, nil
}

// ==================== StatefulSet RPCs ====================

func (s *Server) CreateStatefulSet(ctx context.Context, req *apiv1.CreateStatefulSetReq) (*apiv1.StatefulSetResp, error) {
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
	if _, err := s.authorizeRequest(ctx, domain.VerbCreate, domain.ResourceStatefulSets, ns, req.Name); err != nil {
		return nil, err
	}
	if isReservedIdempotencyPrefix(req.IdempotencyKey) {
		return nil, status.Error(codes.InvalidArgument, reservedIdempotencyPrefixErrMsg)
	}
	raw := domain.StatefulSetRecord{
		Namespace:            ns,
		Name:                 req.Name,
		ServiceName:          req.ServiceName,
		Replicas:             req.Replicas,
		PodManagementPolicy:  req.PodManagementPolicy,
		Template:             req.Template,
		VolumeClaimTemplates: cloneVolumeClaimTemplates(req.VolumeClaimTemplates),
	}
	if err := domain.ValidateStatefulSetRecord(raw); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	norm := domain.NormalizeStatefulSetRecord(raw)
	tmplHash, err := computeSpecHash(norm.Template)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "hash statefulset template: %v", err)
	}
	createHash, err := hashJSONPayload(struct {
		Namespace            string                       `json:"namespace"`
		Name                 string                       `json:"name"`
		ServiceName          string                       `json:"service_name"`
		Replicas             int32                        `json:"replicas"`
		PodManagementPolicy  domain.PodManagementPolicy   `json:"pod_management_policy"`
		VolumeClaimTemplates []domain.VolumeClaimTemplate `json:"volume_claim_templates,omitempty"`
		TemplateHash         string                       `json:"template_hash"`
	}{
		Namespace:            norm.Namespace,
		Name:                 norm.Name,
		ServiceName:          norm.ServiceName,
		Replicas:             norm.Replicas,
		PodManagementPolicy:  norm.PodManagementPolicy,
		VolumeClaimTemplates: norm.VolumeClaimTemplates,
		TemplateHash:         tmplHash,
	})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "hash statefulset create args: %v", err)
	}
	id, err := generateWorkloadID("sts")
	if err != nil {
		return nil, status.Errorf(codes.Internal, "generate statefulset id: %v", err)
	}
	now := s.now()
	norm.ID = id
	norm.Revision = 1
	norm.SpecHash = tmplHash
	norm.CreatedAt = now
	norm.UpdatedAt = now

	created, replayed, err := s.store.CreateStatefulSet(norm, req.IdempotencyKey, createHash)
	if err != nil {
		if errors.Is(err, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after create statefulset %s: %v", created.ID, err)
		} else {
			return nil, s.mapWorkloadErr(ctx, err, "create statefulset", req.Name)
		}
	}
	if replayed {
		return &apiv1.StatefulSetResp{StatefulSet: created, Replayed: true}, nil
	}
	s.emitEvent(domain.EventRecord{
		Type:         domain.EventNormal,
		Reason:       "StatefulSetCreated",
		ResourceKind: "StatefulSet",
		ResourceID:   created.ID,
		Namespace:    created.Namespace,
		Message:      fmt.Sprintf("statefulset %s (%s) created (replicas=%d, rev=1)", created.Name, created.ID, created.Replicas),
	})
	s.triggerReconcileAsync()
	return &apiv1.StatefulSetResp{StatefulSet: created, Replayed: false}, nil
}

func (s *Server) GetStatefulSet(ctx context.Context, req *apiv1.GetStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ID) == "" {
		return nil, status.Error(codes.InvalidArgument, "statefulset id must not be empty")
	}
	rec, err := s.resolveAuthorizedStatefulSet(ctx, domain.VerbGet, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}
	return &apiv1.StatefulSetResp{StatefulSet: rec}, nil
}

func (s *Server) ListStatefulSets(ctx context.Context, req *apiv1.ListStatefulSetsReq) (*apiv1.ListStatefulSetsResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	if req != nil && req.Namespace != "" {
		ns, err := validateExplicitNamespace(req.Namespace)
		if err != nil {
			return nil, err
		}
		if _, err := s.authorizeRequest(ctx, domain.VerbList, domain.ResourceStatefulSets, ns, ""); err != nil {
			return nil, err
		}
		return &apiv1.ListStatefulSetsResp{StatefulSets: s.store.ListStatefulSets(store.WorkloadFilter{Namespace: ns})}, nil
	}
	p, bypass, err := s.resolvePrincipalForList(ctx)
	if err != nil {
		return nil, err
	}
	all := s.store.ListStatefulSets(store.WorkloadFilter{})
	if bypass {
		return &apiv1.ListStatefulSetsResp{StatefulSets: all}, nil
	}
	allNS, allowedNS := s.allowedNamespacesFor(p, domain.VerbList, domain.ResourceStatefulSets)
	if !allNS && len(allowedNS) == 0 {
		s.emitRBACDenied(p, domain.VerbList, domain.ResourceStatefulSets, "*", "", "no accessible namespaces")
		return nil, status.Error(codes.PermissionDenied, "permission denied: no accessible namespaces")
	}
	if allNS {
		return &apiv1.ListStatefulSetsResp{StatefulSets: all}, nil
	}
	out := make([]domain.StatefulSetRecord, 0, len(all))
	for _, item := range all {
		if _, ok := allowedNS[domain.NormalizeNamespace(item.Namespace)]; ok {
			out = append(out, item)
		}
	}
	return &apiv1.ListStatefulSetsResp{StatefulSets: out}, nil
}

func (s *Server) UpdateStatefulSet(ctx context.Context, req *apiv1.UpdateStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ID) == "" {
		return nil, status.Error(codes.InvalidArgument, "statefulset id must not be empty")
	}
	cur, err := s.resolveAuthorizedStatefulSet(ctx, domain.VerbUpdate, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}
	mutate := func(sts *domain.StatefulSetRecord) error {
		if sts.Deleting {
			return fmt.Errorf("%w: statefulset %s is deleting", errPrecondition, sts.ID)
		}
		cand := domain.CloneStatefulSetRecord(*sts)
		if req.Replicas != nil {
			cand.Replicas = *req.Replicas
		}
		if req.PodManagementPolicy != "" {
			cand.PodManagementPolicy = req.PodManagementPolicy
		}
		if req.Template != nil {
			cand.Template = *req.Template
		}
		if err := domain.ValidateStatefulSetRecord(cand); err != nil {
			return fmt.Errorf("%w: %v", errInvalidArg, err)
		}
		norm := domain.NormalizeStatefulSetRecord(cand)
		nextHash, err := computeSpecHash(norm.Template)
		if err != nil {
			return err
		}
		tmplChanged := nextHash != sts.SpecHash
		if !tmplChanged && sts.Replicas == norm.Replicas && sts.PodManagementPolicy == norm.PodManagementPolicy {
			return errNoOp
		}
		sts.Replicas = norm.Replicas
		sts.PodManagementPolicy = norm.PodManagementPolicy
		if tmplChanged {
			sts.Template = norm.Template
			sts.SpecHash = nextHash
			sts.Revision++
		}
		return nil
	}
	var (
		updated domain.StatefulSetRecord
		changed bool
	)
	if req.ExpectedVersion > 0 {
		updated, changed, err = s.updateStatefulSetWithExpectedVersion(cur.ID, req.ExpectedVersion, mutate)
	} else {
		updated, changed, err = s.updateStatefulSetCAS(cur.ID, mutate)
	}
	if err != nil {
		return nil, s.mapWorkloadErr(ctx, err, "update statefulset", req.ID)
	}
	if changed {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "StatefulSetUpdated",
			ResourceKind: "StatefulSet",
			ResourceID:   updated.ID,
			Namespace:    updated.Namespace,
			Message:      fmt.Sprintf("statefulset %s updated (replicas=%d, rev=%d)", updated.Name, updated.Replicas, updated.Revision),
		})
		s.triggerReconcileAsync()
	}
	return &apiv1.StatefulSetResp{StatefulSet: updated}, nil
}

func (s *Server) ScaleStatefulSet(ctx context.Context, req *apiv1.ScaleStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ID) == "" {
		return nil, status.Error(codes.InvalidArgument, "statefulset id must not be empty")
	}
	if req.Replicas < 0 {
		return nil, status.Errorf(codes.InvalidArgument, "statefulset replicas must be >= 0, got %d", req.Replicas)
	}
	cur, err := s.resolveAuthorizedStatefulSet(ctx, domain.VerbScale, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}
	updated, changed, err := s.updateStatefulSetCAS(cur.ID, func(sts *domain.StatefulSetRecord) error {
		if sts.Deleting {
			return fmt.Errorf("%w: statefulset %s is deleting", errPrecondition, sts.ID)
		}
		if sts.Replicas == req.Replicas {
			return errNoOp
		}
		sts.Replicas = req.Replicas
		return nil
	})
	if err != nil {
		return nil, s.mapWorkloadErr(ctx, err, "scale statefulset", req.ID)
	}
	if changed {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "StatefulSetScaled",
			ResourceKind: "StatefulSet",
			ResourceID:   updated.ID,
			Namespace:    updated.Namespace,
			Message:      fmt.Sprintf("statefulset %s scaled to %d", updated.Name, updated.Replicas),
		})
		s.triggerReconcileAsync()
	}
	return &apiv1.StatefulSetResp{StatefulSet: updated}, nil
}

// ForceDeleteStatefulSetPod 允许运维在节点失联或离线无法确认进程退出时显式解除有状态副本防脑裂围栏：
// 置 ForceDeleted=true 并立即终结旧槽位记录，使后续对账可在健康节点重建该序号并挂载同一独占卷。
func (s *Server) ForceDeleteStatefulSetPod(ctx context.Context, req *apiv1.ForceDeleteStatefulSetPodReq) (*apiv1.ContainerResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ID) == "" {
		return nil, status.Error(codes.InvalidArgument, "statefulset id must not be empty")
	}
	if req.Ordinal < 0 {
		return nil, status.Errorf(codes.InvalidArgument, "ordinal must be >= 0, got %d", req.Ordinal)
	}
	sts, err := s.resolveAuthorizedStatefulSet(ctx, domain.VerbForceDelete, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}
	var target *domain.ContainerRecord
	for _, c := range s.store.ListContainers(store.ContainerFilter{
		OwnerKind: domain.OwnerKindStatefulSet,
		OwnerID:   sts.ID,
	}) {
		if c.Ordinal != nil && *c.Ordinal == req.Ordinal {
			cp := c
			target = &cp
			break
		}
	}
	if target == nil {
		return nil, status.Errorf(codes.NotFound, "statefulset %s ordinal %d pod not found", sts.ID, req.Ordinal)
	}
	updated, _, err := s.updateContainerCAS(target.ID, func(c *domain.ContainerRecord) error {
		nextActual := c.ActualState
		if c.NodeID != "" && isDesiredActiveState(c.ActualState) &&
			domain.CanTransitionActual(c.ActualState, domain.ActualStopping) {
			nextActual = domain.ActualStopping
		}
		c.ForceDeleted = true
		c.DesiredState = domain.DesiredDeleted
		c.ActualState = nextActual
		c.Ready = false
		return nil
	})
	if err != nil {
		return nil, s.mapWorkloadErr(ctx, err, "force delete statefulset pod", target.ID)
	}
	s.evictContainerStats(updated.ID)
	s.clearScheduleFailed(updated.ID)
	// 若旧节点当前仍然 Ready，同步异步下发停止指令加速清理；无论节点状态如何均立即终结记录以解除围栏。
	s.stopAsync(updated, 0, true)
	if err := s.finalizeDeleteCAS(updated.ID); err != nil {
		if errors.Is(err, raft.ErrNotLeader) {
			return nil, s.notLeaderErrFrom(ctx, err)
		}
		return nil, status.Errorf(codes.Internal, "finalize force deleted statefulset pod %s: %v", updated.ID, err)
	}
	updated.ActualState = domain.ActualStopped
	updated.AssignedPorts = nil
	updated.IPAddress = ""
	s.emitEvent(domain.EventRecord{
		Type:         domain.EventWarning,
		Reason:       "StatefulSetPodForceDeleted",
		ResourceKind: "StatefulSet",
		ResourceID:   sts.ID,
		Namespace:    sts.Namespace,
		NodeID:       updated.NodeID,
		Epoch:        updated.PlacementEpoch,
		Message:      fmt.Sprintf("force deleted statefulset %s ordinal %d container %s (node=%s)", sts.Name, req.Ordinal, updated.ID, updated.NodeID),
	})
	s.triggerReconcileAsync()
	return &apiv1.ContainerResp{Container: updated}, nil
}

func (s *Server) DeleteStatefulSet(ctx context.Context, req *apiv1.DeleteStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ID) == "" {
		return nil, status.Error(codes.InvalidArgument, "statefulset id must not be empty")
	}
	cur, err := s.resolveAuthorizedStatefulSet(ctx, domain.VerbDelete, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}
	updated, changed, err := s.updateStatefulSetCAS(cur.ID, func(sts *domain.StatefulSetRecord) error {
		if sts.Deleting {
			return errNoOp
		}
		sts.Deleting = true
		return nil
	})
	if err != nil {
		return nil, s.mapWorkloadErr(ctx, err, "delete statefulset", req.ID)
	}
	if changed {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "StatefulSetDeleting",
			ResourceKind: "StatefulSet",
			ResourceID:   updated.ID,
			Namespace:    updated.Namespace,
			Message:      fmt.Sprintf("statefulset %s (%s) marked deleting", updated.Name, updated.ID),
		})
	}
	s.triggerReconcileAsync()
	return &apiv1.StatefulSetResp{StatefulSet: updated}, nil
}

// ==================== 零存在性预言机鉴权解析 ====================

func (s *Server) resolveAuthorizedHPA(ctx context.Context, verb, reqNS, idOrName string) (domain.HPARecord, error) {
	if reqNS != "" {
		explicitNS, err := validateExplicitNamespace(reqNS)
		if err != nil {
			return domain.HPARecord{}, err
		}
		if _, err := s.authorizeRequest(ctx, verb, domain.ResourceHPAs, explicitNS, idOrName); err != nil {
			return domain.HPARecord{}, err
		}
		rec, err := s.store.GetHPAInNamespace(explicitNS, idOrName)
		if err == nil {
			return rec, nil
		}
		if !errors.Is(err, store.ErrNotFound) {
			return domain.HPARecord{}, status.Errorf(codes.Internal, "get hpa %s: %v", idOrName, err)
		}
		return domain.HPARecord{}, status.Errorf(codes.NotFound, "hpa %s not found in namespace %s", idOrName, explicitNS)
	}
	rec, err := s.store.GetHPA(idOrName)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			if s.cfg.RBAC.Enabled {
				if _, authErr := s.authorizeRequest(ctx, verb, domain.ResourceHPAs, domain.DefaultNamespace, idOrName); authErr != nil {
					return domain.HPARecord{}, authErr
				}
			}
			return domain.HPARecord{}, status.Errorf(codes.NotFound, "hpa %s not found", idOrName)
		}
		return domain.HPARecord{}, status.Errorf(codes.Internal, "get hpa %s: %v", idOrName, err)
	}
	if _, err := s.authorizeRequest(ctx, verb, domain.ResourceHPAs, domain.NormalizeNamespace(rec.Namespace), rec.ID); err != nil {
		return domain.HPARecord{}, err
	}
	return rec, nil
}

func (s *Server) resolveAuthorizedDaemonSet(ctx context.Context, verb, reqNS, idOrName string) (domain.DaemonSetRecord, error) {
	if reqNS != "" {
		explicitNS, err := validateExplicitNamespace(reqNS)
		if err != nil {
			return domain.DaemonSetRecord{}, err
		}
		if _, err := s.authorizeRequest(ctx, verb, domain.ResourceDaemonSets, explicitNS, idOrName); err != nil {
			return domain.DaemonSetRecord{}, err
		}
		rec, err := s.store.GetDaemonSetInNamespace(explicitNS, idOrName)
		if err == nil {
			return rec, nil
		}
		if !errors.Is(err, store.ErrNotFound) {
			return domain.DaemonSetRecord{}, status.Errorf(codes.Internal, "get daemonset %s: %v", idOrName, err)
		}
		return domain.DaemonSetRecord{}, status.Errorf(codes.NotFound, "daemonset %s not found in namespace %s", idOrName, explicitNS)
	}
	rec, err := s.store.GetDaemonSet(idOrName)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			if s.cfg.RBAC.Enabled {
				if _, authErr := s.authorizeRequest(ctx, verb, domain.ResourceDaemonSets, domain.DefaultNamespace, idOrName); authErr != nil {
					return domain.DaemonSetRecord{}, authErr
				}
			}
			return domain.DaemonSetRecord{}, status.Errorf(codes.NotFound, "daemonset %s not found", idOrName)
		}
		return domain.DaemonSetRecord{}, status.Errorf(codes.Internal, "get daemonset %s: %v", idOrName, err)
	}
	if _, err := s.authorizeRequest(ctx, verb, domain.ResourceDaemonSets, domain.NormalizeNamespace(rec.Namespace), rec.ID); err != nil {
		return domain.DaemonSetRecord{}, err
	}
	return rec, nil
}

func (s *Server) resolveAuthorizedJob(ctx context.Context, verb, reqNS, idOrName string) (domain.JobRecord, error) {
	if reqNS != "" {
		explicitNS, err := validateExplicitNamespace(reqNS)
		if err != nil {
			return domain.JobRecord{}, err
		}
		if _, err := s.authorizeRequest(ctx, verb, domain.ResourceJobs, explicitNS, idOrName); err != nil {
			return domain.JobRecord{}, err
		}
		rec, err := s.store.GetJobInNamespace(explicitNS, idOrName)
		if err == nil {
			return rec, nil
		}
		if !errors.Is(err, store.ErrNotFound) {
			return domain.JobRecord{}, status.Errorf(codes.Internal, "get job %s: %v", idOrName, err)
		}
		return domain.JobRecord{}, status.Errorf(codes.NotFound, "job %s not found in namespace %s", idOrName, explicitNS)
	}
	rec, err := s.store.GetJob(idOrName)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			if s.cfg.RBAC.Enabled {
				if _, authErr := s.authorizeRequest(ctx, verb, domain.ResourceJobs, domain.DefaultNamespace, idOrName); authErr != nil {
					return domain.JobRecord{}, authErr
				}
			}
			return domain.JobRecord{}, status.Errorf(codes.NotFound, "job %s not found", idOrName)
		}
		return domain.JobRecord{}, status.Errorf(codes.Internal, "get job %s: %v", idOrName, err)
	}
	if _, err := s.authorizeRequest(ctx, verb, domain.ResourceJobs, domain.NormalizeNamespace(rec.Namespace), rec.ID); err != nil {
		return domain.JobRecord{}, err
	}
	return rec, nil
}

func (s *Server) resolveAuthorizedCronJob(ctx context.Context, verb, reqNS, idOrName string) (domain.CronJobRecord, error) {
	if reqNS != "" {
		explicitNS, err := validateExplicitNamespace(reqNS)
		if err != nil {
			return domain.CronJobRecord{}, err
		}
		if _, err := s.authorizeRequest(ctx, verb, domain.ResourceCronJobs, explicitNS, idOrName); err != nil {
			return domain.CronJobRecord{}, err
		}
		rec, err := s.store.GetCronJobInNamespace(explicitNS, idOrName)
		if err == nil {
			return rec, nil
		}
		if !errors.Is(err, store.ErrNotFound) {
			return domain.CronJobRecord{}, status.Errorf(codes.Internal, "get cronjob %s: %v", idOrName, err)
		}
		return domain.CronJobRecord{}, status.Errorf(codes.NotFound, "cronjob %s not found in namespace %s", idOrName, explicitNS)
	}
	rec, err := s.store.GetCronJob(idOrName)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			if s.cfg.RBAC.Enabled {
				if _, authErr := s.authorizeRequest(ctx, verb, domain.ResourceCronJobs, domain.DefaultNamespace, idOrName); authErr != nil {
					return domain.CronJobRecord{}, authErr
				}
			}
			return domain.CronJobRecord{}, status.Errorf(codes.NotFound, "cronjob %s not found", idOrName)
		}
		return domain.CronJobRecord{}, status.Errorf(codes.Internal, "get cronjob %s: %v", idOrName, err)
	}
	if _, err := s.authorizeRequest(ctx, verb, domain.ResourceCronJobs, domain.NormalizeNamespace(rec.Namespace), rec.ID); err != nil {
		return domain.CronJobRecord{}, err
	}
	return rec, nil
}

func (s *Server) resolveAuthorizedStatefulSet(ctx context.Context, verb, reqNS, idOrName string) (domain.StatefulSetRecord, error) {
	if reqNS != "" {
		explicitNS, err := validateExplicitNamespace(reqNS)
		if err != nil {
			return domain.StatefulSetRecord{}, err
		}
		if _, err := s.authorizeRequest(ctx, verb, domain.ResourceStatefulSets, explicitNS, idOrName); err != nil {
			return domain.StatefulSetRecord{}, err
		}
		rec, err := s.store.GetStatefulSetInNamespace(explicitNS, idOrName)
		if err == nil {
			return rec, nil
		}
		if !errors.Is(err, store.ErrNotFound) {
			return domain.StatefulSetRecord{}, status.Errorf(codes.Internal, "get statefulset %s: %v", idOrName, err)
		}
		return domain.StatefulSetRecord{}, status.Errorf(codes.NotFound, "statefulset %s not found in namespace %s", idOrName, explicitNS)
	}
	rec, err := s.store.GetStatefulSet(idOrName)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			if s.cfg.RBAC.Enabled {
				if _, authErr := s.authorizeRequest(ctx, verb, domain.ResourceStatefulSets, domain.DefaultNamespace, idOrName); authErr != nil {
					return domain.StatefulSetRecord{}, authErr
				}
			}
			return domain.StatefulSetRecord{}, status.Errorf(codes.NotFound, "statefulset %s not found", idOrName)
		}
		return domain.StatefulSetRecord{}, status.Errorf(codes.Internal, "get statefulset %s: %v", idOrName, err)
	}
	if _, err := s.authorizeRequest(ctx, verb, domain.ResourceStatefulSets, domain.NormalizeNamespace(rec.Namespace), rec.ID); err != nil {
		return domain.StatefulSetRecord{}, err
	}
	return rec, nil
}

// ==================== CAS 与错误映射辅助 ====================

func (s *Server) updateHPACAS(id string, mutate func(*domain.HPARecord) error) (domain.HPARecord, bool, error) {
	for i := 0; i < maxCASRetries; i++ {
		cur, err := s.store.GetHPA(id)
		if err != nil {
			return domain.HPARecord{}, false, err
		}
		updated, err := s.store.UpdateHPA(id, cur.Version, mutate)
		if err == nil {
			return updated, true, nil
		}
		if errors.Is(err, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after updating hpa %s: %v", id, err)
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
	return domain.HPARecord{}, false, fmt.Errorf("%w: update hpa %s", store.ErrVersionConflict, id)
}

func (s *Server) updateHPAWithExpectedVersion(id string, expectedVersion uint64, mutate func(*domain.HPARecord) error) (domain.HPARecord, bool, error) {
	updated, err := s.store.UpdateHPA(id, expectedVersion, mutate)
	if err == nil {
		return updated, true, nil
	}
	if errors.Is(err, store.ErrCompactFailed) {
		log.Printf("controlplane: auto compact failed after updating hpa %s: %v", id, err)
		return updated, true, nil
	}
	if errors.Is(err, errNoOp) {
		cur, gErr := s.store.GetHPA(id)
		if gErr != nil {
			return domain.HPARecord{}, false, gErr
		}
		return cur, false, nil
	}
	return domain.HPARecord{}, false, err
}

func (s *Server) updateDaemonSetCAS(id string, mutate func(*domain.DaemonSetRecord) error) (domain.DaemonSetRecord, bool, error) {
	for i := 0; i < maxCASRetries; i++ {
		cur, err := s.store.GetDaemonSet(id)
		if err != nil {
			return domain.DaemonSetRecord{}, false, err
		}
		updated, err := s.store.UpdateDaemonSet(id, cur.Version, mutate)
		if err == nil {
			return updated, true, nil
		}
		if errors.Is(err, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after updating daemonset %s: %v", id, err)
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
	return domain.DaemonSetRecord{}, false, fmt.Errorf("%w: update daemonset %s", store.ErrVersionConflict, id)
}

func (s *Server) updateDaemonSetWithExpectedVersion(id string, expectedVersion uint64, mutate func(*domain.DaemonSetRecord) error) (domain.DaemonSetRecord, bool, error) {
	updated, err := s.store.UpdateDaemonSet(id, expectedVersion, mutate)
	if err == nil {
		return updated, true, nil
	}
	if errors.Is(err, store.ErrCompactFailed) {
		log.Printf("controlplane: auto compact failed after updating daemonset %s: %v", id, err)
		return updated, true, nil
	}
	if errors.Is(err, errNoOp) {
		cur, gErr := s.store.GetDaemonSet(id)
		if gErr != nil {
			return domain.DaemonSetRecord{}, false, gErr
		}
		return cur, false, nil
	}
	return domain.DaemonSetRecord{}, false, err
}

func (s *Server) updateJobCAS(id string, mutate func(*domain.JobRecord) error) (domain.JobRecord, bool, error) {
	for i := 0; i < maxCASRetries; i++ {
		cur, err := s.store.GetJob(id)
		if err != nil {
			return domain.JobRecord{}, false, err
		}
		updated, err := s.store.UpdateJob(id, cur.Version, mutate)
		if err == nil {
			return updated, true, nil
		}
		if errors.Is(err, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after updating job %s: %v", id, err)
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
	return domain.JobRecord{}, false, fmt.Errorf("%w: update job %s", store.ErrVersionConflict, id)
}

func (s *Server) updateCronJobCAS(id string, mutate func(*domain.CronJobRecord) error) (domain.CronJobRecord, bool, error) {
	for i := 0; i < maxCASRetries; i++ {
		cur, err := s.store.GetCronJob(id)
		if err != nil {
			return domain.CronJobRecord{}, false, err
		}
		updated, err := s.store.UpdateCronJob(id, cur.Version, mutate)
		if err == nil {
			return updated, true, nil
		}
		if errors.Is(err, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after updating cronjob %s: %v", id, err)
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
	return domain.CronJobRecord{}, false, fmt.Errorf("%w: update cronjob %s", store.ErrVersionConflict, id)
}

func (s *Server) updateCronJobWithExpectedVersion(id string, expectedVersion uint64, mutate func(*domain.CronJobRecord) error) (domain.CronJobRecord, bool, error) {
	updated, err := s.store.UpdateCronJob(id, expectedVersion, mutate)
	if err == nil {
		return updated, true, nil
	}
	if errors.Is(err, store.ErrCompactFailed) {
		log.Printf("controlplane: auto compact failed after updating cronjob %s: %v", id, err)
		return updated, true, nil
	}
	if errors.Is(err, errNoOp) {
		cur, gErr := s.store.GetCronJob(id)
		if gErr != nil {
			return domain.CronJobRecord{}, false, gErr
		}
		return cur, false, nil
	}
	return domain.CronJobRecord{}, false, err
}

func (s *Server) updateStatefulSetCAS(id string, mutate func(*domain.StatefulSetRecord) error) (domain.StatefulSetRecord, bool, error) {
	for i := 0; i < maxCASRetries; i++ {
		cur, err := s.store.GetStatefulSet(id)
		if err != nil {
			return domain.StatefulSetRecord{}, false, err
		}
		updated, err := s.store.UpdateStatefulSet(id, cur.Version, mutate)
		if err == nil {
			return updated, true, nil
		}
		if errors.Is(err, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after updating statefulset %s: %v", id, err)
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
	return domain.StatefulSetRecord{}, false, fmt.Errorf("%w: update statefulset %s", store.ErrVersionConflict, id)
}

func (s *Server) updateStatefulSetWithExpectedVersion(id string, expectedVersion uint64, mutate func(*domain.StatefulSetRecord) error) (domain.StatefulSetRecord, bool, error) {
	updated, err := s.store.UpdateStatefulSet(id, expectedVersion, mutate)
	if err == nil {
		return updated, true, nil
	}
	if errors.Is(err, store.ErrCompactFailed) {
		log.Printf("controlplane: auto compact failed after updating statefulset %s: %v", id, err)
		return updated, true, nil
	}
	if errors.Is(err, errNoOp) {
		cur, gErr := s.store.GetStatefulSet(id)
		if gErr != nil {
			return domain.StatefulSetRecord{}, false, gErr
		}
		return cur, false, nil
	}
	return domain.StatefulSetRecord{}, false, err
}

func (s *Server) mapWorkloadErr(ctx context.Context, err error, action, target string) error {
	msg := err.Error()
	switch {
	case errors.Is(err, raft.ErrNotLeader):
		return s.notLeaderErrFrom(ctx, err)
	case errors.Is(err, errInvalidArg):
		return status.Error(codes.InvalidArgument, msg)
	case errors.Is(err, errPrecondition),
		errors.Is(err, store.ErrIdempotencyDeleted),
		errors.Is(err, store.ErrDeploymentReferencedByHPA),
		errors.Is(err, store.ErrWorkloadDeleting),
		errors.Is(err, store.ErrWorkloadHasContainers),
		errors.Is(err, store.ErrCronJobHasJobs):
		return status.Error(codes.FailedPrecondition, msg)
	case errors.Is(err, store.ErrVersionConflict):
		return status.Errorf(codes.Aborted, "%s %s: %v", action, target, err)
	case errors.Is(err, store.ErrDuplicateName), errors.Is(err, store.ErrIdempotencyConflict):
		return status.Error(codes.AlreadyExists, msg)
	case strings.Contains(msg, "is deleting"):
		return status.Error(codes.FailedPrecondition, msg)
	case strings.Contains(msg, "immutable"), strings.Contains(msg, "belongs to namespace"):
		return status.Error(codes.InvalidArgument, msg)
	default:
		return s.mapMutationErr(ctx, err, action, target)
	}
}

func hashJSONPayload(v any) (string, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

func computeJobSpecHash(spec domain.JobSpec) (string, error) {
	norm := domain.NormalizeJobSpec(spec)
	tmplHash, err := computeSpecHash(norm.Template)
	if err != nil {
		return "", err
	}
	return hashJSONPayload(struct {
		Completions  int32  `json:"completions"`
		Parallelism  int32  `json:"parallelism"`
		BackoffLimit int32  `json:"backoff_limit"`
		TemplateHash string `json:"template_hash"`
	}{
		Completions:  norm.Completions,
		Parallelism:  norm.Parallelism,
		BackoffLimit: norm.BackoffLimit,
		TemplateHash: tmplHash,
	})
}

func generateWorkloadID(prefix string) (string, error) {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return prefix + "-" + hex.EncodeToString(raw[:]), nil
}

func cloneVolumeClaimTemplates(in []domain.VolumeClaimTemplate) []domain.VolumeClaimTemplate {
	if len(in) == 0 {
		return nil
	}
	out := make([]domain.VolumeClaimTemplate, len(in))
	copy(out, in)
	return out
}

func trimDNS1123WithSuffix(base, suffix string) string {
	const maxLen = 63
	b := strings.TrimSpace(base)
	if len(b)+len(suffix) <= maxLen {
		return b + suffix
	}
	keep := maxLen - len(suffix)
	if keep < 1 {
		return strings.TrimLeft(suffix, "-")
	}
	trimmed := strings.TrimRight(b[:keep], "-")
	if trimmed == "" {
		return "job" + suffix
	}
	return trimmed + suffix
}
