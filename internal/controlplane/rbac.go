package controlplane

import (
	"context"
	"errors"
	"fmt"
	"log"
	randv2 "math/rand/v2"
	"slices"
	"strings"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"github.com/zixiliuyue/container-provisioner/internal/store"
	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	reservedDepIdemPrefix           = "dep:"
	reservedNSIdemPrefix            = "ns:"
	reservedSvcIdemPrefix           = "svc:"
	reservedHPAIdemPrefix           = "hpa:"
	reservedDSIdemPrefix            = "ds:"
	reservedJobIdemPrefix           = "job:"
	reservedCJIdemPrefix            = "cj:"
	reservedCJSlotIdemPrefix        = "cjslot:"
	reservedSTSIdemPrefix           = "sts:"
	reservedIdempotencyPrefixErrMsg = "idempotency_key must not start with reserved prefix \"dep:\", \"ns:\", \"svc:\", \"hpa:\", \"ds:\", \"job:\", \"cj:\", \"cjslot:\" or \"sts:\""
	defaultEventListCap             = 200
	rbacDeniedThrottleWindow        = 10 * time.Second
	maxRBACDeniedThrottleKey        = 1024
)

type rbacDeniedThrottleKey struct {
	principal string
	verb      string
	resource  string
	namespace string
}

type rbacDeniedInfo struct {
	principal    domain.Principal
	verb         string
	resource     string
	namespace    string
	resourceName string
	reason       string
}

// isReservedIdempotencyPrefix 拦截存储层内部保留的 9 类幂等分桶前缀（含 CronJob 槽位隔离前缀 "cjslot:"）；
// 这些前缀用于按资源类型区分幂等键与墓碑作用域，若允许调用方显式传入将导致跨资源碰撞或静默跳过调度。
func isReservedIdempotencyPrefix(key string) bool {
	return strings.HasPrefix(key, reservedDepIdemPrefix) ||
		strings.HasPrefix(key, reservedNSIdemPrefix) ||
		strings.HasPrefix(key, reservedSvcIdemPrefix) ||
		strings.HasPrefix(key, reservedHPAIdemPrefix) ||
		strings.HasPrefix(key, reservedDSIdemPrefix) ||
		strings.HasPrefix(key, reservedJobIdemPrefix) ||
		strings.HasPrefix(key, reservedCJIdemPrefix) ||
		strings.HasPrefix(key, reservedCJSlotIdemPrefix) ||
		strings.HasPrefix(key, reservedSTSIdemPrefix)
}

func (s *Server) isLeader() bool {
	if s.raftBackend == nil {
		return true
	}
	return s.raftBackend.IsLeader()
}

// checkAuthorized 执行纯鉴权判定而不触发事件写入，便于调用方在释放互斥锁（如 rbacMu）后再记录审计事件。
func (s *Server) checkAuthorized(ctx context.Context, verb, resource, namespace, resourceName string) (domain.Principal, *rbacDeniedInfo, error) {
	if !s.cfg.RBAC.Enabled {
		return domain.Principal{}, nil, nil
	}
	p, ok := tlsx.ExtractPrincipal(ctx)
	if !ok {
		return domain.Principal{}, nil, status.Error(codes.Unauthenticated, "client certificate principal required")
	}
	if slices.Contains(p.OUs, tlsx.RoleMaster) {
		return p, nil, nil
	}
	if p.Name != "" && slices.Contains(s.cfg.RBAC.BootstrapClusterAdmins, p.Name) {
		return p, nil, nil
	}
	allowed, reason := domain.Authorize(
		p,
		s.store.ListRoles(),
		s.store.ListRoleBindings(),
		verb,
		resource,
		namespace,
		resourceName,
	)
	if !allowed {
		return domain.Principal{}, &rbacDeniedInfo{
			principal:    p,
			verb:         verb,
			resource:     resource,
			namespace:    namespace,
			resourceName: resourceName,
			reason:       reason,
		}, status.Errorf(codes.PermissionDenied, "permission denied: %s", reason)
	}
	return p, nil, nil
}

// authorizeRequest 对 ControlPlaneService 请求执行默认拒绝（fail-closed）的 RBAC 鉴权：
//   - RBAC 未启用时直接放行，兼容存量 Phase 1~7 部署与单测；
//   - 仅从经 CA 校验的客户端证书链提取 Principal，缺失时返回 Unauthenticated；
//   - master 角色证书与 BootstrapClusterAdmins 名单直接放行；
//   - 拒绝时仅在当前节点为 Leader 且未停机时经时间窗口节流尽力写入集群级 RBACDenied 告警事件。
func (s *Server) authorizeRequest(ctx context.Context, verb, resource, namespace, resourceName string) (domain.Principal, error) {
	p, denied, err := s.checkAuthorized(ctx, verb, resource, namespace, resourceName)
	if denied != nil {
		s.emitRBACDenied(denied.principal, denied.verb, denied.resource, denied.namespace, denied.resourceName, denied.reason)
	}
	return p, err
}

func (s *Server) shouldEmitRBACDenied(key rbacDeniedThrottleKey) bool {
	now := s.now()
	s.rbacDenyMu.Lock()
	defer s.rbacDenyMu.Unlock()
	if s.rbacDeniedLastAt == nil {
		s.rbacDeniedLastAt = make(map[rbacDeniedThrottleKey]time.Time)
	}
	if last, ok := s.rbacDeniedLastAt[key]; ok && now.Sub(last) < rbacDeniedThrottleWindow {
		return false
	}
	if len(s.rbacDeniedLastAt) >= maxRBACDeniedThrottleKey {
		for k, ts := range s.rbacDeniedLastAt {
			if now.Sub(ts) >= rbacDeniedThrottleWindow {
				delete(s.rbacDeniedLastAt, k)
			}
		}
		// 窗口内不同键已达上限时放弃记录新键，防止恶意随机输入引发内存无界增长。
		if len(s.rbacDeniedLastAt) >= maxRBACDeniedThrottleKey {
			return false
		}
	}
	s.rbacDeniedLastAt[key] = now
	return true
}

// emitRBACDenied 尽力将越权拒绝事件写入事件账本：
//   - 非 Leader 或已停机跳过写入以避免无效 Raft 提议；
//   - 按 (principal, verb, resource, namespace) 10s 窗口节流，防止重复越权探测刷爆 WAL/Raft；
//   - Namespace 固定留空（集群级审计作用域），目标命名空间仅写入 Message，防止受害租户在自身事件流看到他人探测身份。
func (s *Server) emitRBACDenied(p domain.Principal, verb, resource, namespace, resourceName, reason string) {
	if !s.isLeader() {
		return
	}
	s.mu.Lock()
	stopped := s.stopped
	s.mu.Unlock()
	if stopped {
		return
	}
	key := rbacDeniedThrottleKey{
		principal: p.Name,
		verb:      verb,
		resource:  resource,
		namespace: namespace,
	}
	if !s.shouldEmitRBACDenied(key) {
		return
	}
	msg := fmt.Sprintf("principal=%q denied verb=%q resource=%q namespace=%q resource_name=%q: %s",
		p.Name, verb, resource, namespace, resourceName, reason)
	if _, err := s.store.AppendEvent(domain.EventRecord{
		Type:         domain.EventWarning,
		Reason:       "RBACDenied",
		ResourceKind: resource,
		ResourceID:   resourceName,
		Namespace:    "",
		Message:      msg,
	}); err != nil && !errors.Is(err, raft.ErrNotLeader) && !errors.Is(err, store.ErrCompactFailed) {
		log.Printf("controlplane: append RBACDenied event failed: %v", err)
	}
}

// resolvePrincipalForList 用于未指定 Namespace 的列表与事件流请求：
// 返回 bypass=true 表示未启用 RBAC、master 内部调用或 BootstrapClusterAdmins，无需按租户过滤。
func (s *Server) resolvePrincipalForList(ctx context.Context) (domain.Principal, bool, error) {
	if !s.cfg.RBAC.Enabled {
		return domain.Principal{}, true, nil
	}
	p, ok := tlsx.ExtractPrincipal(ctx)
	if !ok {
		return domain.Principal{}, false, status.Error(codes.Unauthenticated, "client certificate principal required")
	}
	if slices.Contains(p.OUs, tlsx.RoleMaster) {
		return p, true, nil
	}
	if p.Name != "" && slices.Contains(s.cfg.RBAC.BootstrapClusterAdmins, p.Name) {
		return p, true, nil
	}
	return p, false, nil
}

// allowedNamespacesFor 一次性读取当前 RBAC 快照，判断主体是否拥有全局 "*" 列表权限或计算其可读命名空间集合。
// 避免对每个命名空间重复调用 authorizeRequest 而产生噪音 RBACDenied 审计事件。
func (s *Server) allowedNamespacesFor(p domain.Principal, verb, resource string) (all bool, allowed map[string]struct{}) {
	roles := s.store.ListRoles()
	bindings := s.store.ListRoleBindings()
	if ok, _ := domain.Authorize(p, roles, bindings, verb, resource, "*", ""); ok {
		return true, nil
	}
	namespaces := s.store.ListNamespaces()
	allowed = make(map[string]struct{}, len(namespaces))
	for _, ns := range namespaces {
		if ok, _ := domain.Authorize(p, roles, bindings, verb, resource, ns.Name, ""); ok {
			allowed[ns.Name] = struct{}{}
		}
	}
	return false, allowed
}

func validateExplicitNamespace(raw string) (string, error) {
	ns := domain.NormalizeNamespace(raw)
	if err := domain.ValidateNamespaceName(ns); err != nil {
		return "", status.Error(codes.InvalidArgument, err.Error())
	}
	return ns, nil
}

// resolveAuthorizedContainer 校验容器访问权限：
//   - 显式传入 reqNS 时先对调用方指定的命名空间鉴权；获授权后仅匹配该命名空间内记录，
//     不存在或归属他租户均统一返回相同的 NotFound 文案（零存在性预言机，防跨租户 ID 枚举）；
//   - 未传 reqNS 时按记录真实归属命名空间鉴权（未命中按 default 鉴权），越权统一返回 PermissionDenied。
func (s *Server) resolveAuthorizedContainer(ctx context.Context, verb, resource, reqNS, ctrID string) (domain.ContainerRecord, error) {
	explicitNS := ""
	if reqNS != "" {
		var err error
		explicitNS, err = validateExplicitNamespace(reqNS)
		if err != nil {
			return domain.ContainerRecord{}, err
		}
		if _, err := s.authorizeRequest(ctx, verb, resource, explicitNS, ctrID); err != nil {
			return domain.ContainerRecord{}, err
		}
	}
	c, err := s.store.GetContainer(ctrID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			if explicitNS != "" {
				// 与跨命名空间命中返回完全相同的 NotFound 文案，避免通过错误文本区分 ID 是否存在。
				return domain.ContainerRecord{}, status.Errorf(codes.NotFound, "container %s not found in namespace %s", ctrID, explicitNS)
			}
			// 未指定命名空间时仍按 default 鉴权，防止无权限调用方通过 NotFound 探测容器 ID 是否存在。
			if s.cfg.RBAC.Enabled {
				if _, authErr := s.authorizeRequest(ctx, verb, resource, domain.DefaultNamespace, ctrID); authErr != nil {
					return domain.ContainerRecord{}, authErr
				}
			}
			return domain.ContainerRecord{}, status.Errorf(codes.NotFound, "container %s not found", ctrID)
		}
		return domain.ContainerRecord{}, status.Errorf(codes.Internal, "get container %s: %v", ctrID, err)
	}
	actualNS := domain.NormalizeNamespace(c.Namespace)
	if explicitNS != "" {
		// 零存在性预言机：已在显式命名空间获授权时不再对真实归属命名空间做二次鉴权。
		if actualNS != explicitNS {
			return domain.ContainerRecord{}, status.Errorf(codes.NotFound, "container %s not found in namespace %s", ctrID, explicitNS)
		}
		return c, nil
	}
	if _, err := s.authorizeRequest(ctx, verb, resource, actualNS, c.ID); err != nil {
		return domain.ContainerRecord{}, err
	}
	return c, nil
}

// resolveAuthorizedDeployment 解析并鉴权目标 Deployment：
//   - 显式指定 reqNS 时仅调用 GetDeploymentInNamespace，未命中直接返回 NotFound（不再回退全局 ID 查询），
//     防止已获授权的租户借由 PermissionDenied/NotFound 差异枚举他租户 Deployment ID；
//   - 未传 reqNS 时按真实归属命名空间鉴权（未命中按 default 鉴权），越权统一返回 PermissionDenied。
func (s *Server) resolveAuthorizedDeployment(ctx context.Context, verb, reqNS, idOrName string) (domain.DeploymentRecord, error) {
	if reqNS != "" {
		explicitNS, err := validateExplicitNamespace(reqNS)
		if err != nil {
			return domain.DeploymentRecord{}, err
		}
		if _, err := s.authorizeRequest(ctx, verb, domain.ResourceDeployments, explicitNS, idOrName); err != nil {
			return domain.DeploymentRecord{}, err
		}
		dep, err := s.store.GetDeploymentInNamespace(explicitNS, idOrName)
		if err == nil {
			return dep, nil
		}
		if !errors.Is(err, store.ErrNotFound) {
			return domain.DeploymentRecord{}, status.Errorf(codes.Internal, "get deployment %s: %v", idOrName, err)
		}
		return domain.DeploymentRecord{}, status.Errorf(codes.NotFound, "deployment %s not found in namespace %s", idOrName, explicitNS)
	}

	dep, err := s.store.GetDeployment(idOrName)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			if s.cfg.RBAC.Enabled {
				if _, authErr := s.authorizeRequest(ctx, verb, domain.ResourceDeployments, domain.DefaultNamespace, idOrName); authErr != nil {
					return domain.DeploymentRecord{}, authErr
				}
			}
			return domain.DeploymentRecord{}, status.Errorf(codes.NotFound, "deployment %s not found", idOrName)
		}
		return domain.DeploymentRecord{}, status.Errorf(codes.Internal, "get deployment %s: %v", idOrName, err)
	}
	actualNS := domain.NormalizeNamespace(dep.Namespace)
	if _, err := s.authorizeRequest(ctx, verb, domain.ResourceDeployments, actualNS, dep.ID); err != nil {
		return domain.DeploymentRecord{}, err
	}
	return dep, nil
}

// resolveAuthorizedService 解析并鉴权目标 Service（复用于 services 与 endpoints 两类资源权限）：
//   - 显式指定 reqNS 时仅调用 GetServiceInNamespace，未命中或归属他租户统一返回相同的 NotFound 文案
//     （零存在性预言机，防跨租户 Service ID 枚举）；
//   - 未传 reqNS 时按真实归属命名空间鉴权（未命中按 default 鉴权），越权统一返回 PermissionDenied。
func (s *Server) resolveAuthorizedService(ctx context.Context, verb, resource, reqNS, idOrName string) (domain.ServiceRecord, error) {
	if reqNS != "" {
		explicitNS, err := validateExplicitNamespace(reqNS)
		if err != nil {
			return domain.ServiceRecord{}, err
		}
		if _, err := s.authorizeRequest(ctx, verb, resource, explicitNS, idOrName); err != nil {
			return domain.ServiceRecord{}, err
		}
		svc, err := s.store.GetServiceInNamespace(explicitNS, idOrName)
		if err == nil {
			return svc, nil
		}
		if !errors.Is(err, store.ErrNotFound) {
			return domain.ServiceRecord{}, status.Errorf(codes.Internal, "get service %s: %v", idOrName, err)
		}
		return domain.ServiceRecord{}, status.Errorf(codes.NotFound, "service %s not found in namespace %s", idOrName, explicitNS)
	}

	svc, err := s.store.GetService(idOrName)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			if s.cfg.RBAC.Enabled {
				if _, authErr := s.authorizeRequest(ctx, verb, resource, domain.DefaultNamespace, idOrName); authErr != nil {
					return domain.ServiceRecord{}, authErr
				}
			}
			return domain.ServiceRecord{}, status.Errorf(codes.NotFound, "service %s not found", idOrName)
		}
		return domain.ServiceRecord{}, status.Errorf(codes.Internal, "get service %s: %v", idOrName, err)
	}
	actualNS := domain.NormalizeNamespace(svc.Namespace)
	if _, err := s.authorizeRequest(ctx, verb, resource, actualNS, svc.ID); err != nil {
		return domain.ServiceRecord{}, err
	}
	return svc, nil
}

func onlyAllowedNamespace(allowed map[string]struct{}) (string, bool) {
	if len(allowed) != 1 {
		return "", false
	}
	for ns := range allowed {
		return ns, true
	}
	return "", false
}

// listEventsInAllowedNamespaces 仅保留授权命名空间集合内的事件（显式排除空 Namespace 集群事件），
// 在多命名空间租户下先扫描有界窗口再裁剪 Limit，防止其他租户高频事件挤占当前租户窗口。
func (s *Server) listEventsInAllowedNamespaces(filter store.EventFilter, allowed map[string]struct{}) []domain.EventRecord {
	if singleNS, ok := onlyAllowedNamespace(allowed); ok {
		f := filter
		f.Namespace = singleNS
		return s.store.ListEvents(f)
	}

	limit := filter.Limit
	if limit <= 0 {
		limit = defaultEventListCap
	} else if limit > eventReplayPageSize {
		limit = eventReplayPageSize
	}

	if filter.SinceSeq == 0 {
		scanFilter := filter
		scanFilter.Limit = eventReplayPageSize
		all := s.store.ListEvents(scanFilter)
		var matched []domain.EventRecord
		for _, ev := range all {
			if ev.Namespace != "" {
				if _, ok := allowed[ev.Namespace]; ok {
					matched = append(matched, ev)
				}
			}
		}
		if len(matched) > limit {
			matched = matched[len(matched)-limit:]
		}
		return matched
	}

	cursor := filter.SinceSeq
	var matched []domain.EventRecord
	for len(matched) < limit {
		pageFilter := filter
		pageFilter.SinceSeq = cursor
		pageFilter.Limit = eventReplayPageSize
		page := s.store.ListEvents(pageFilter)
		if len(page) == 0 {
			break
		}
		for _, ev := range page {
			cursor = ev.Seq
			if ev.Namespace == "" {
				continue
			}
			if _, ok := allowed[ev.Namespace]; !ok {
				continue
			}
			matched = append(matched, ev)
			if len(matched) >= limit {
				break
			}
		}
		if len(page) < eventReplayPageSize {
			break
		}
	}
	return matched
}

func allowedEventForPrincipal(ev domain.EventRecord, bypass, allNS bool, allowedNS map[string]struct{}) bool {
	if bypass || allNS {
		return true
	}
	if ev.Namespace == "" {
		return false
	}
	_, ok := allowedNS[ev.Namespace]
	return ok
}

// SnapshotNamespaces 返回本地状态机视图下的全部命名空间副本（按 Name 升序），不触发 Raft 读屏障。
// 供进程内只读 Web UI 在 Leader/Follower 上无阻塞展示已复制状态。
func (s *Server) SnapshotNamespaces() []domain.NamespaceRecord {
	return s.store.ListNamespaces()
}

// CreateNamespace 创建多租户命名空间及可选硬配额；
// 幂等语义由存储层 "ns::<key>" 持久化与删除墓碑保证（同键同参重放、同键异参 AlreadyExists、删后同键重试 FailedPrecondition）。
func (s *Server) CreateNamespace(ctx context.Context, req *apiv1.CreateNamespaceReq) (*apiv1.NamespaceResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request must not be nil")
	}
	if _, err := s.authorizeRequest(ctx, domain.VerbCreate, domain.ResourceNamespaces, "*", req.Name); err != nil {
		return nil, err
	}
	if isReservedIdempotencyPrefix(req.IdempotencyKey) {
		return nil, status.Error(codes.InvalidArgument, reservedIdempotencyPrefixErrMsg)
	}
	nsRec := domain.NamespaceRecord{
		Name:      req.Name,
		Labels:    cloneStringMap(req.Labels),
		HardQuota: cloneQuotaPtr(req.HardQuota),
	}
	if err := domain.ValidateNamespaceRecord(nsRec); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	created, replayed, err := s.store.CreateNamespace(nsRec, req.IdempotencyKey)
	if err != nil {
		if errors.Is(err, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after create namespace %s: %v", created.Name, err)
		} else {
			return nil, s.mapRBACErr(ctx, err, "create namespace", req.Name)
		}
	}
	if replayed {
		return &apiv1.NamespaceResp{Namespace: created, Replayed: true}, nil
	}
	s.emitEvent(domain.EventRecord{
		Type:         domain.EventNormal,
		Reason:       "NamespaceCreated",
		ResourceKind: "Namespace",
		ResourceID:   created.Name,
		Namespace:    created.Name,
		Message:      fmt.Sprintf("namespace %s created", created.Name),
	})
	return &apiv1.NamespaceResp{Namespace: created, Replayed: false}, nil
}

// GetNamespace 按名称查询命名空间详情。
// 使用目标命名空间作为鉴权作用域，同时兼容拥有全局 "*" 的集群管理员与仅获授该租户 get 权限的调用方。
func (s *Server) GetNamespace(ctx context.Context, req *apiv1.GetNamespaceReq) (*apiv1.NamespaceResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.Name) == "" {
		return nil, status.Error(codes.InvalidArgument, "namespace name must not be empty")
	}
	if err := domain.ValidateNamespaceName(req.Name); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if _, err := s.authorizeRequest(ctx, domain.VerbGet, domain.ResourceNamespaces, req.Name, req.Name); err != nil {
		return nil, err
	}
	ns, err := s.store.GetNamespace(req.Name)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "namespace %s not found", req.Name)
		}
		return nil, status.Errorf(codes.Internal, "get namespace %s: %v", req.Name, err)
	}
	return &apiv1.NamespaceResp{Namespace: ns}, nil
}

// ListNamespaces 列出命名空间：拥有全局 "*" 列表权限的集群管理员可见全部，
// 普通租户仅可见自身拥有 get 权限的命名空间；若零个可读则返回 PermissionDenied。
func (s *Server) ListNamespaces(ctx context.Context, _ *apiv1.ListNamespacesReq) (*apiv1.ListNamespacesResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	p, bypass, err := s.resolvePrincipalForList(ctx)
	if err != nil {
		return nil, err
	}
	allNS := s.store.ListNamespaces()
	if bypass {
		return &apiv1.ListNamespacesResp{Namespaces: allNS}, nil
	}
	roles := s.store.ListRoles()
	bindings := s.store.ListRoleBindings()
	if ok, _ := domain.Authorize(p, roles, bindings, domain.VerbList, domain.ResourceNamespaces, "*", ""); ok {
		return &apiv1.ListNamespacesResp{Namespaces: allNS}, nil
	}
	out := make([]domain.NamespaceRecord, 0, len(allNS))
	for _, ns := range allNS {
		if ok, _ := domain.Authorize(p, roles, bindings, domain.VerbGet, domain.ResourceNamespaces, ns.Name, ns.Name); ok {
			out = append(out, ns)
		}
	}
	if len(out) == 0 {
		s.emitRBACDenied(p, domain.VerbList, domain.ResourceNamespaces, "*", "", "no accessible namespaces")
		return nil, status.Error(codes.PermissionDenied, "permission denied: no accessible namespaces")
	}
	return &apiv1.ListNamespacesResp{Namespaces: out}, nil
}

// UpdateNamespaceQuota 更新命名空间标签与硬配额（仅限集群级权限，防止租户自行调高配额）。
// ExpectedVersion > 0 时启用单次 CAS，冲突返回 Aborted；否则按抖动退避重试。
func (s *Server) UpdateNamespaceQuota(ctx context.Context, req *apiv1.UpdateNamespaceQuotaReq) (*apiv1.NamespaceResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.Name) == "" {
		return nil, status.Error(codes.InvalidArgument, "namespace name must not be empty")
	}
	if _, err := s.authorizeRequest(ctx, domain.VerbUpdate, domain.ResourceNamespaces, "*", req.Name); err != nil {
		return nil, err
	}
	checkRec := domain.NamespaceRecord{
		Name:      req.Name,
		Labels:    cloneStringMap(req.Labels),
		HardQuota: cloneQuotaPtr(req.HardQuota),
	}
	if err := domain.ValidateNamespaceRecord(checkRec); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	mutate := func(ns *domain.NamespaceRecord) error {
		if ns.Deleting {
			return fmt.Errorf("%w: namespace %s is deleting", errPrecondition, ns.Name)
		}
		if stringMapsEqual(ns.Labels, checkRec.Labels) && quotaPtrEqual(ns.HardQuota, checkRec.HardQuota) {
			return errNoOp
		}
		ns.Labels = cloneStringMap(checkRec.Labels)
		ns.HardQuota = cloneQuotaPtr(checkRec.HardQuota)
		return nil
	}

	var (
		updated domain.NamespaceRecord
		changed bool
		err     error
	)
	if req.ExpectedVersion > 0 {
		updated, changed, err = s.updateNamespaceWithExpectedVersion(req.Name, req.ExpectedVersion, mutate)
	} else {
		updated, changed, err = s.updateNamespaceCAS(ctx, req.Name, mutate)
	}
	if err != nil {
		return nil, s.mapMutationErr(ctx, err, "update namespace quota", req.Name)
	}
	if changed {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "NamespaceQuotaUpdated",
			ResourceKind: "Namespace",
			ResourceID:   updated.Name,
			Namespace:    updated.Name,
			Message:      fmt.Sprintf("namespace %s quota updated (version=%d)", updated.Name, updated.Version),
		})
	}
	return &apiv1.NamespaceResp{Namespace: updated}, nil
}

// DeleteNamespace 原子移除空闲的非 default 命名空间及其局部 Role/RoleBinding；
// 若为 default 或仍含未终结删除的容器/Deployment 则直接返回 FailedPrecondition，避免遗留卡死的 Deleting 标记。
func (s *Server) DeleteNamespace(ctx context.Context, req *apiv1.DeleteNamespaceReq) (*apiv1.NamespaceResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.Name) == "" {
		return nil, status.Error(codes.InvalidArgument, "namespace name must not be empty")
	}
	if _, err := s.authorizeRequest(ctx, domain.VerbDelete, domain.ResourceNamespaces, "*", req.Name); err != nil {
		return nil, err
	}
	if req.Name == domain.DefaultNamespace {
		return nil, status.Error(codes.FailedPrecondition, store.ErrCannotDeleteDefaultNamespace.Error())
	}

	var deleted domain.NamespaceRecord
	for i := 0; i < maxCASRetries; i++ {
		cur, err := s.store.GetNamespace(req.Name)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return nil, status.Errorf(codes.NotFound, "namespace %s not found", req.Name)
			}
			return nil, status.Errorf(codes.Internal, "get namespace %s: %v", req.Name, err)
		}
		err = s.store.FinalizeDeleteNamespace(cur.Name, cur.Version)
		if err == nil || errors.Is(err, store.ErrCompactFailed) {
			if errors.Is(err, store.ErrCompactFailed) {
				log.Printf("controlplane: auto compact failed after deleting namespace %s: %v", cur.Name, err)
			}
			deleted = cur
			deleted.Deleting = true
			s.emitEvent(domain.EventRecord{
				Type:         domain.EventNormal,
				Reason:       "NamespaceDeleted",
				ResourceKind: "Namespace",
				ResourceID:   deleted.Name,
				Namespace:    deleted.Name,
				Message:      fmt.Sprintf("namespace %s deleted", deleted.Name),
			})
			return &apiv1.NamespaceResp{Namespace: deleted}, nil
		}
		if errors.Is(err, store.ErrVersionConflict) {
			continue
		}
		return nil, s.mapMutationErr(ctx, err, "delete namespace", req.Name)
	}
	return nil, status.Errorf(codes.Aborted, "delete namespace %s: %v", req.Name, store.ErrVersionConflict)
}

// ApplyRole 幂等创建或更新 Role/ClusterRole。
// ID 留空时由 StateEngine 确定性生成跨 Raft 副本一致的主键（crole:/role:），保证重复提交幂等更新；
// 持 rbacMu 串行化跨作用域存在性鉴权，ExpectedVersion CAS 由 StateEngine 原子校验以消除切主或并发删除竞态。
func (s *Server) ApplyRole(ctx context.Context, req *apiv1.ApplyRoleReq) (*apiv1.RoleResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request must not be nil")
	}
	role := domain.NormalizeRoleRecord(req.Role)
	authNS := "*"
	if !role.IsClusterRole {
		authNS = role.Namespace
		if err := domain.ValidateNamespaceName(authNS); err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
	}

	var (
		applied domain.RoleRecord
		denied  *rbacDeniedInfo
	)
	// 先在锁内执行纯鉴权判定 checkAuthorized，确保同步写 Raft 的 emitRBACDenied 始终在释放 rbacMu 之后调用。
	err := func() error {
		s.rbacMu.Lock()
		defer s.rbacMu.Unlock()

		existing, exists := s.findExistingRole(role)
		verb := domain.VerbCreate
		if exists {
			verb = domain.VerbUpdate
			existingNS := "*"
			if !existing.IsClusterRole {
				existingNS = domain.NormalizeNamespace(existing.Namespace)
			}
			// 若传入 ID 指向其他作用域的角色，先对真实归属作用域鉴权以防跨租户覆盖写。
			if existingNS != authNS || existing.IsClusterRole != role.IsClusterRole {
				if _, d, authErr := s.checkAuthorized(ctx, verb, domain.ResourceRoles, existingNS, existing.ID); authErr != nil {
					denied = d
					return authErr
				}
			}
		}
		if _, d, authErr := s.checkAuthorized(ctx, verb, domain.ResourceRoles, authNS, role.Name); authErr != nil {
			denied = d
			return authErr
		}
		if err := domain.ValidateRoleRecord(role); err != nil {
			return status.Error(codes.InvalidArgument, err.Error())
		}

		var applyErr error
		applied, applyErr = s.store.ApplyRole(role, req.ExpectedVersion)
		if applyErr != nil {
			if errors.Is(applyErr, store.ErrCompactFailed) {
				log.Printf("controlplane: auto compact failed after apply role %s: %v", applied.ID, applyErr)
			} else {
				return s.mapRBACErr(ctx, applyErr, "apply role", role.Name)
			}
		}
		return nil
	}()
	if denied != nil {
		s.emitRBACDenied(denied.principal, denied.verb, denied.resource, denied.namespace, denied.resourceName, denied.reason)
	}
	if err != nil {
		return nil, err
	}
	return &apiv1.RoleResp{Role: applied}, nil
}

// GetRole 查询指定 Role 或 ClusterRole：
// 显式命名空间作用域内越界 ID 统一返回与未命中相同的 NotFound（零存在性预言机）；
// ClusterRole 作用域（IsClusterRole=true）保留真实作用域二次鉴权。
func (s *Server) GetRole(ctx context.Context, req *apiv1.GetRoleReq) (*apiv1.RoleResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ID) == "" {
		return nil, status.Error(codes.InvalidArgument, "role id must not be empty")
	}
	authNS := "*"
	if !req.IsClusterRole {
		var err error
		authNS, err = validateExplicitNamespace(req.Namespace)
		if err != nil {
			return nil, err
		}
	}
	if _, err := s.authorizeRequest(ctx, domain.VerbGet, domain.ResourceRoles, authNS, req.ID); err != nil {
		return nil, err
	}
	r, err := s.store.GetRole(req.ID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			if !req.IsClusterRole {
				return nil, status.Errorf(codes.NotFound, "role %s not found in requested scope", req.ID)
			}
			return nil, status.Errorf(codes.NotFound, "role %s not found", req.ID)
		}
		return nil, status.Errorf(codes.Internal, "get role %s: %v", req.ID, err)
	}
	actualNS := "*"
	if !r.IsClusterRole {
		actualNS = domain.NormalizeNamespace(r.Namespace)
	}
	if r.IsClusterRole != req.IsClusterRole || actualNS != authNS {
		if !req.IsClusterRole {
			return nil, status.Errorf(codes.NotFound, "role %s not found in requested scope", req.ID)
		}
		if _, authErr := s.authorizeRequest(ctx, domain.VerbGet, domain.ResourceRoles, actualNS, r.ID); authErr != nil {
			return nil, authErr
		}
		return nil, status.Errorf(codes.NotFound, "role %s not found in requested scope", req.ID)
	}
	return &apiv1.RoleResp{Role: r}, nil
}

// ListRoles 列出命名空间级角色；IncludeCluster 为 true 且调用方具备 "*" 权限时一并返回 ClusterRole。
func (s *Server) ListRoles(ctx context.Context, req *apiv1.ListRolesReq) (*apiv1.ListRolesResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	includeCluster := req != nil && req.IncludeCluster
	if req != nil && req.Namespace != "" {
		ns, err := validateExplicitNamespace(req.Namespace)
		if err != nil {
			return nil, err
		}
		if _, err := s.authorizeRequest(ctx, domain.VerbList, domain.ResourceRoles, ns, ""); err != nil {
			return nil, err
		}
		p, bypass, err := s.resolvePrincipalForList(ctx)
		if err != nil {
			return nil, err
		}
		allRoles := s.store.ListRoles()
		canCluster := bypass
		if includeCluster && !canCluster {
			canCluster, _ = domain.Authorize(p, allRoles, s.store.ListRoleBindings(), domain.VerbList, domain.ResourceRoles, "*", "")
		}
		out := make([]domain.RoleRecord, 0)
		for _, r := range allRoles {
			if r.IsClusterRole {
				if includeCluster && canCluster {
					out = append(out, r)
				}
				continue
			}
			if domain.NormalizeNamespace(r.Namespace) == ns {
				out = append(out, r)
			}
		}
		return &apiv1.ListRolesResp{Roles: out}, nil
	}

	p, bypass, err := s.resolvePrincipalForList(ctx)
	if err != nil {
		return nil, err
	}
	allRoles := s.store.ListRoles()
	allNS := bypass
	var allowedNS map[string]struct{}
	if !bypass {
		allNS, allowedNS = s.allowedNamespacesFor(p, domain.VerbList, domain.ResourceRoles)
		if !allNS && len(allowedNS) == 0 {
			s.emitRBACDenied(p, domain.VerbList, domain.ResourceRoles, "*", "", "no accessible namespaces")
			return nil, status.Error(codes.PermissionDenied, "permission denied: no accessible namespaces")
		}
	}
	out := make([]domain.RoleRecord, 0, len(allRoles))
	for _, r := range allRoles {
		if r.IsClusterRole {
			if includeCluster && allNS {
				out = append(out, r)
			}
			continue
		}
		if allNS {
			out = append(out, r)
			continue
		}
		if _, ok := allowedNS[domain.NormalizeNamespace(r.Namespace)]; ok {
			out = append(out, r)
		}
	}
	return &apiv1.ListRolesResp{Roles: out}, nil
}

// DeleteRole 删除指定 Role 或 ClusterRole；持 rbacMu 串行化存在性校验与删除，并在释放锁后再写入审计事件。
// 显式命名空间作用域内越界 ID 统一返回与未命中相同的 NotFound（零存在性预言机）。
func (s *Server) DeleteRole(ctx context.Context, req *apiv1.DeleteRoleReq) (*apiv1.AckResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ID) == "" {
		return nil, status.Error(codes.InvalidArgument, "role id must not be empty")
	}
	authNS := "*"
	if !req.IsClusterRole {
		var err error
		authNS, err = validateExplicitNamespace(req.Namespace)
		if err != nil {
			return nil, err
		}
	}

	var denied *rbacDeniedInfo
	err := func() error {
		s.rbacMu.Lock()
		defer s.rbacMu.Unlock()

		if _, d, authErr := s.checkAuthorized(ctx, domain.VerbDelete, domain.ResourceRoles, authNS, req.ID); authErr != nil {
			denied = d
			return authErr
		}
		r, err := s.store.GetRole(req.ID)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				if !req.IsClusterRole {
					return status.Errorf(codes.NotFound, "role %s not found in requested scope", req.ID)
				}
				return status.Errorf(codes.NotFound, "role %s not found", req.ID)
			}
			return status.Errorf(codes.Internal, "get role %s: %v", req.ID, err)
		}
		actualNS := "*"
		if !r.IsClusterRole {
			actualNS = domain.NormalizeNamespace(r.Namespace)
		}
		if r.IsClusterRole != req.IsClusterRole || actualNS != authNS {
			if !req.IsClusterRole {
				return status.Errorf(codes.NotFound, "role %s not found in requested scope", req.ID)
			}
			if _, d, authErr := s.checkAuthorized(ctx, domain.VerbDelete, domain.ResourceRoles, actualNS, r.ID); authErr != nil {
				denied = d
				return authErr
			}
			return status.Errorf(codes.NotFound, "role %s not found in requested scope", req.ID)
		}
		if err := s.store.DeleteRole(r.ID); err != nil {
			if errors.Is(err, store.ErrCompactFailed) {
				log.Printf("controlplane: auto compact failed after delete role %s: %v", r.ID, err)
			} else {
				return s.mapMutationErr(ctx, err, "delete role", req.ID)
			}
		}
		return nil
	}()
	if denied != nil {
		s.emitRBACDenied(denied.principal, denied.verb, denied.resource, denied.namespace, denied.resourceName, denied.reason)
	}
	if err != nil {
		return nil, err
	}
	return &apiv1.AckResp{Accepted: true, Message: "deleted"}, nil
}

// ApplyRoleBinding 幂等创建或更新 RoleBinding/ClusterRoleBinding。
// 持 rbacMu 串行化跨作用域存在性鉴权，ExpectedVersion CAS 由 StateEngine 原子校验以消除切主或并发删除竞态。
func (s *Server) ApplyRoleBinding(ctx context.Context, req *apiv1.ApplyRoleBindingReq) (*apiv1.RoleBindingResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request must not be nil")
	}
	rb := domain.NormalizeRoleBindingRecord(req.RoleBinding)
	authNS := "*"
	if !rb.IsClusterBinding {
		authNS = rb.Namespace
		if err := domain.ValidateNamespaceName(authNS); err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
	}

	var (
		applied domain.RoleBindingRecord
		denied  *rbacDeniedInfo
	)
	// 先在锁内执行纯鉴权判定 checkAuthorized，确保同步写 Raft 的 emitRBACDenied 始终在释放 rbacMu 之后调用。
	err := func() error {
		s.rbacMu.Lock()
		defer s.rbacMu.Unlock()

		existing, exists := s.findExistingRoleBinding(rb)
		verb := domain.VerbCreate
		if exists {
			verb = domain.VerbUpdate
			existingNS := "*"
			if !existing.IsClusterBinding {
				existingNS = domain.NormalizeNamespace(existing.Namespace)
			}
			if existingNS != authNS || existing.IsClusterBinding != rb.IsClusterBinding {
				if _, d, authErr := s.checkAuthorized(ctx, verb, domain.ResourceRoleBindings, existingNS, existing.ID); authErr != nil {
					denied = d
					return authErr
				}
			}
		}
		if _, d, authErr := s.checkAuthorized(ctx, verb, domain.ResourceRoleBindings, authNS, rb.Name); authErr != nil {
			denied = d
			return authErr
		}
		if err := domain.ValidateRoleBindingRecord(rb); err != nil {
			return status.Error(codes.InvalidArgument, err.Error())
		}

		var applyErr error
		applied, applyErr = s.store.ApplyRoleBinding(rb, req.ExpectedVersion)
		if applyErr != nil {
			if errors.Is(applyErr, store.ErrCompactFailed) {
				log.Printf("controlplane: auto compact failed after apply role binding %s: %v", applied.ID, applyErr)
			} else {
				return s.mapRBACErr(ctx, applyErr, "apply role binding", rb.Name)
			}
		}
		return nil
	}()
	if denied != nil {
		s.emitRBACDenied(denied.principal, denied.verb, denied.resource, denied.namespace, denied.resourceName, denied.reason)
	}
	if err != nil {
		return nil, err
	}
	return &apiv1.RoleBindingResp{RoleBinding: applied}, nil
}

// GetRoleBinding 查询指定 RoleBinding 或 ClusterRoleBinding：
// 显式命名空间作用域内越界 ID 统一返回与未命中相同的 NotFound（零存在性预言机）；
// ClusterRoleBinding 作用域（IsClusterBinding=true）保留真实作用域二次鉴权。
func (s *Server) GetRoleBinding(ctx context.Context, req *apiv1.GetRoleBindingReq) (*apiv1.RoleBindingResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ID) == "" {
		return nil, status.Error(codes.InvalidArgument, "role binding id must not be empty")
	}
	authNS := "*"
	if !req.IsClusterBinding {
		var err error
		authNS, err = validateExplicitNamespace(req.Namespace)
		if err != nil {
			return nil, err
		}
	}
	if _, err := s.authorizeRequest(ctx, domain.VerbGet, domain.ResourceRoleBindings, authNS, req.ID); err != nil {
		return nil, err
	}
	rb, err := s.store.GetRoleBinding(req.ID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			if !req.IsClusterBinding {
				return nil, status.Errorf(codes.NotFound, "role binding %s not found in requested scope", req.ID)
			}
			return nil, status.Errorf(codes.NotFound, "role binding %s not found", req.ID)
		}
		return nil, status.Errorf(codes.Internal, "get role binding %s: %v", req.ID, err)
	}
	actualNS := "*"
	if !rb.IsClusterBinding {
		actualNS = domain.NormalizeNamespace(rb.Namespace)
	}
	if rb.IsClusterBinding != req.IsClusterBinding || actualNS != authNS {
		if !req.IsClusterBinding {
			return nil, status.Errorf(codes.NotFound, "role binding %s not found in requested scope", req.ID)
		}
		if _, authErr := s.authorizeRequest(ctx, domain.VerbGet, domain.ResourceRoleBindings, actualNS, rb.ID); authErr != nil {
			return nil, authErr
		}
		return nil, status.Errorf(codes.NotFound, "role binding %s not found in requested scope", req.ID)
	}
	return &apiv1.RoleBindingResp{RoleBinding: rb}, nil
}

// ListRoleBindings 列出命名空间级角色绑定；IncludeCluster 为 true 且调用方具备 "*" 权限时一并返回 ClusterRoleBinding。
func (s *Server) ListRoleBindings(ctx context.Context, req *apiv1.ListRoleBindingsReq) (*apiv1.ListRoleBindingsResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	includeCluster := req != nil && req.IncludeCluster
	if req != nil && req.Namespace != "" {
		ns, err := validateExplicitNamespace(req.Namespace)
		if err != nil {
			return nil, err
		}
		if _, err := s.authorizeRequest(ctx, domain.VerbList, domain.ResourceRoleBindings, ns, ""); err != nil {
			return nil, err
		}
		p, bypass, err := s.resolvePrincipalForList(ctx)
		if err != nil {
			return nil, err
		}
		allBindings := s.store.ListRoleBindings()
		canCluster := bypass
		if includeCluster && !canCluster {
			canCluster, _ = domain.Authorize(p, s.store.ListRoles(), allBindings, domain.VerbList, domain.ResourceRoleBindings, "*", "")
		}
		out := make([]domain.RoleBindingRecord, 0)
		for _, rb := range allBindings {
			if rb.IsClusterBinding {
				if includeCluster && canCluster {
					out = append(out, rb)
				}
				continue
			}
			if domain.NormalizeNamespace(rb.Namespace) == ns {
				out = append(out, rb)
			}
		}
		return &apiv1.ListRoleBindingsResp{RoleBindings: out}, nil
	}

	p, bypass, err := s.resolvePrincipalForList(ctx)
	if err != nil {
		return nil, err
	}
	allBindings := s.store.ListRoleBindings()
	allNS := bypass
	var allowedNS map[string]struct{}
	if !bypass {
		allNS, allowedNS = s.allowedNamespacesFor(p, domain.VerbList, domain.ResourceRoleBindings)
		if !allNS && len(allowedNS) == 0 {
			s.emitRBACDenied(p, domain.VerbList, domain.ResourceRoleBindings, "*", "", "no accessible namespaces")
			return nil, status.Error(codes.PermissionDenied, "permission denied: no accessible namespaces")
		}
	}
	out := make([]domain.RoleBindingRecord, 0, len(allBindings))
	for _, rb := range allBindings {
		if rb.IsClusterBinding {
			if includeCluster && allNS {
				out = append(out, rb)
			}
			continue
		}
		if allNS {
			out = append(out, rb)
			continue
		}
		if _, ok := allowedNS[domain.NormalizeNamespace(rb.Namespace)]; ok {
			out = append(out, rb)
		}
	}
	return &apiv1.ListRoleBindingsResp{RoleBindings: out}, nil
}

// DeleteRoleBinding 删除指定 RoleBinding 或 ClusterRoleBinding；持 rbacMu 串行化存在性校验与删除，并在释放锁后再写入审计事件。
// 显式命名空间作用域内越界 ID 统一返回与未命中相同的 NotFound（零存在性预言机）。
func (s *Server) DeleteRoleBinding(ctx context.Context, req *apiv1.DeleteRoleBindingReq) (*apiv1.AckResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ID) == "" {
		return nil, status.Error(codes.InvalidArgument, "role binding id must not be empty")
	}
	authNS := "*"
	if !req.IsClusterBinding {
		var err error
		authNS, err = validateExplicitNamespace(req.Namespace)
		if err != nil {
			return nil, err
		}
	}

	var denied *rbacDeniedInfo
	err := func() error {
		s.rbacMu.Lock()
		defer s.rbacMu.Unlock()

		if _, d, authErr := s.checkAuthorized(ctx, domain.VerbDelete, domain.ResourceRoleBindings, authNS, req.ID); authErr != nil {
			denied = d
			return authErr
		}
		rb, err := s.store.GetRoleBinding(req.ID)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				if !req.IsClusterBinding {
					return status.Errorf(codes.NotFound, "role binding %s not found in requested scope", req.ID)
				}
				return status.Errorf(codes.NotFound, "role binding %s not found", req.ID)
			}
			return status.Errorf(codes.Internal, "get role binding %s: %v", req.ID, err)
		}
		actualNS := "*"
		if !rb.IsClusterBinding {
			actualNS = domain.NormalizeNamespace(rb.Namespace)
		}
		if rb.IsClusterBinding != req.IsClusterBinding || actualNS != authNS {
			if !req.IsClusterBinding {
				return status.Errorf(codes.NotFound, "role binding %s not found in requested scope", req.ID)
			}
			if _, d, authErr := s.checkAuthorized(ctx, domain.VerbDelete, domain.ResourceRoleBindings, actualNS, rb.ID); authErr != nil {
				denied = d
				return authErr
			}
			return status.Errorf(codes.NotFound, "role binding %s not found in requested scope", req.ID)
		}
		if err := s.store.DeleteRoleBinding(rb.ID); err != nil {
			if errors.Is(err, store.ErrCompactFailed) {
				log.Printf("controlplane: auto compact failed after delete role binding %s: %v", rb.ID, err)
			} else {
				return s.mapMutationErr(ctx, err, "delete role binding", req.ID)
			}
		}
		return nil
	}()
	if denied != nil {
		s.emitRBACDenied(denied.principal, denied.verb, denied.resource, denied.namespace, denied.resourceName, denied.reason)
	}
	if err != nil {
		return nil, err
	}
	return &apiv1.AckResp{Accepted: true, Message: "deleted"}, nil
}

func (s *Server) findExistingRole(target domain.RoleRecord) (domain.RoleRecord, bool) {
	if target.ID != "" {
		if r, err := s.store.GetRole(target.ID); err == nil {
			return r, true
		}
	}
	for _, r := range s.store.ListRoles() {
		if r.IsClusterRole == target.IsClusterRole && r.Name == target.Name &&
			(r.IsClusterRole || domain.NormalizeNamespace(r.Namespace) == target.Namespace) {
			return r, true
		}
	}
	return domain.RoleRecord{}, false
}

func (s *Server) findExistingRoleBinding(target domain.RoleBindingRecord) (domain.RoleBindingRecord, bool) {
	if target.ID != "" {
		if rb, err := s.store.GetRoleBinding(target.ID); err == nil {
			return rb, true
		}
	}
	for _, rb := range s.store.ListRoleBindings() {
		if rb.IsClusterBinding == target.IsClusterBinding && rb.Name == target.Name &&
			(rb.IsClusterBinding || domain.NormalizeNamespace(rb.Namespace) == target.Namespace) {
			return rb, true
		}
	}
	return domain.RoleBindingRecord{}, false
}

func (s *Server) updateNamespaceCAS(ctx context.Context, name string, mutate func(*domain.NamespaceRecord) error) (domain.NamespaceRecord, bool, error) {
	for i := 0; i < maxNodeCASRetries; i++ {
		if err := ctx.Err(); err != nil {
			return domain.NamespaceRecord{}, false, err
		}
		cur, err := s.store.GetNamespace(name)
		if err != nil {
			return domain.NamespaceRecord{}, false, err
		}
		updated, err := s.store.UpdateNamespace(name, cur.Version, mutate)
		if err == nil {
			return updated, true, nil
		}
		if errors.Is(err, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after updating namespace %s: %v", name, err)
			return updated, true, nil
		}
		if errors.Is(err, errNoOp) {
			return cur, false, nil
		}
		if errors.Is(err, store.ErrVersionConflict) {
			if i < maxNodeCASRetries-1 {
				timer := time.NewTimer(nodeCASBackoffMin + randv2.N(nodeCASBackoffMax-nodeCASBackoffMin+1))
				select {
				case <-ctx.Done():
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					return domain.NamespaceRecord{}, false, ctx.Err()
				case <-timer.C:
				}
			}
			continue
		}
		return cur, false, err
	}
	return domain.NamespaceRecord{}, false, fmt.Errorf("%w: update namespace %s", store.ErrVersionConflict, name)
}

func (s *Server) updateNamespaceWithExpectedVersion(name string, expectedVersion uint64, mutate func(*domain.NamespaceRecord) error) (domain.NamespaceRecord, bool, error) {
	updated, err := s.store.UpdateNamespace(name, expectedVersion, mutate)
	if err == nil {
		return updated, true, nil
	}
	if errors.Is(err, store.ErrCompactFailed) {
		log.Printf("controlplane: auto compact failed after updating namespace %s: %v", name, err)
		return updated, true, nil
	}
	if errors.Is(err, errNoOp) {
		cur, getErr := s.store.GetNamespace(name)
		if getErr != nil {
			return domain.NamespaceRecord{}, false, getErr
		}
		return cur, false, nil
	}
	return domain.NamespaceRecord{}, false, err
}

func (s *Server) mapRBACErr(ctx context.Context, err error, action, target string) error {
	msg := err.Error()
	switch {
	case errors.Is(err, store.ErrIdempotencyDeleted):
		return status.Error(codes.FailedPrecondition, msg)
	case errors.Is(err, store.ErrIdempotencyConflict), errors.Is(err, store.ErrDuplicateName):
		return status.Error(codes.AlreadyExists, msg)
	case errors.Is(err, store.ErrVersionConflict):
		return status.Errorf(codes.Aborted, "%s %s: %v", action, target, err)
	case strings.Contains(msg, "is deleting"):
		return status.Error(codes.FailedPrecondition, msg)
	case strings.Contains(msg, "immutable"):
		return status.Error(codes.InvalidArgument, msg)
	default:
		return s.mapMutationErr(ctx, err, action, target)
	}
}

func cloneQuotaPtr(in *domain.ResourceQuotaSpec) *domain.ResourceQuotaSpec {
	if in == nil {
		return nil
	}
	cp := *in
	return &cp
}

func quotaPtrEqual(a, b *domain.ResourceQuotaSpec) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func stringMapsEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if bv, ok := b[k]; !ok || bv != v {
			return false
		}
	}
	return true
}
