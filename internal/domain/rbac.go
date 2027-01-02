package domain

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode"
)

const (
	// DefaultNamespace 是空命名空间归一化后的默认租户隔离域，保持历史无命名空间记录向后兼容。
	DefaultNamespace = "default"

	// maxNamespaceNameLen 遵循 DNS-1123 标签长度上限，保证命名空间可安全用于路径、标签与指标键。
	maxNamespaceNameLen = 63
)

// RBAC 动作常量集合（支持 "*" 通配）。
const (
	VerbGet         = "get"
	VerbList        = "list"
	VerbCreate      = "create"
	VerbUpdate      = "update"
	VerbDelete      = "delete"
	VerbScale       = "scale"
	VerbRollback    = "rollback"
	VerbExec        = "exec"
	VerbLogs        = "logs"
	VerbTaint       = "taint"
	VerbDrain       = "drain"
	VerbTrigger     = "trigger"
	VerbForceDelete = "force_delete"
	VerbWildcard    = "*"
)

// RBAC 资源常量集合（与平台领域名词保持一致，使用 containers/exec 而非 pods/exec，并支持 "*" 通配）。
const (
	ResourceContainers     = "containers"
	ResourceDeployments    = "deployments"
	ResourceHPAs           = "hpas"
	ResourceDaemonSets     = "daemonsets"
	ResourceJobs           = "jobs"
	ResourceCronJobs       = "cronjobs"
	ResourceStatefulSets   = "statefulsets"
	ResourceServices       = "services"
	ResourceEndpoints      = "endpoints"
	ResourceNamespaces     = "namespaces"
	ResourceRoles          = "roles"
	ResourceRoleBindings   = "rolebindings"
	ResourceNodes          = "nodes"
	ResourceEvents         = "events"
	ResourceStats          = "stats"
	ResourceContainersExec = "containers/exec"
	ResourceContainersLogs = "containers/logs"
	// ResourceCluster 标识集群级控制面配置与 Raft 成员变更操作，授权时须配合 namespace="*" 使用。
	ResourceCluster  = "cluster"
	ResourceWildcard = "*"
)

// SubjectRef 主体类型常量，与 mTLS/身份认证提取的 Principal 字段一一对应。
const (
	SubjectUser  = "User"
	SubjectGroup = "Group"
	SubjectOU    = "OU"
)

var (
	namespaceNamePattern = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

	validRBACVerbs = map[string]struct{}{
		VerbGet:         {},
		VerbList:        {},
		VerbCreate:      {},
		VerbUpdate:      {},
		VerbDelete:      {},
		VerbScale:       {},
		VerbRollback:    {},
		VerbExec:        {},
		VerbLogs:        {},
		VerbTaint:       {},
		VerbDrain:       {},
		VerbTrigger:     {},
		VerbForceDelete: {},
		VerbWildcard:    {},
	}

	validRBACResources = map[string]struct{}{
		ResourceContainers:     {},
		ResourceDeployments:    {},
		ResourceHPAs:           {},
		ResourceDaemonSets:     {},
		ResourceJobs:           {},
		ResourceCronJobs:       {},
		ResourceStatefulSets:   {},
		ResourceServices:       {},
		ResourceEndpoints:      {},
		ResourceNamespaces:     {},
		ResourceRoles:          {},
		ResourceRoleBindings:   {},
		ResourceNodes:          {},
		ResourceEvents:         {},
		ResourceStats:          {},
		ResourceContainersExec: {},
		ResourceContainersLogs: {},
		ResourceCluster:        {},
		ResourceWildcard:       {},
	}
)

// ResourceQuotaSpec 描述命名空间级硬性资源配额上限。
// 各字段为 0 时表示该维度不设限制，负数在校验阶段被显式拒绝以防扣减或比较逻辑失真。
type ResourceQuotaSpec struct {
	CPUMillis      int64 `json:"cpu_millis,omitempty"`
	MemoryMB       int64 `json:"memory_mb,omitempty"`
	DiskMB         int64 `json:"disk_mb,omitempty"`
	MaxContainers  int32 `json:"max_containers,omitempty"`
	MaxDeployments int32 `json:"max_deployments,omitempty"`
}

// NamespaceRecord 表示控制面持久化的多租户命名空间记录及可选硬配额。
// Deleting 标记用于异步回收保护：删除中拒绝在该命名空间内创建新工作负载。
type NamespaceRecord struct {
	Name      string             `json:"name"`
	Labels    map[string]string  `json:"labels,omitempty"`
	HardQuota *ResourceQuotaSpec `json:"hard_quota,omitempty"`
	Deleting  bool               `json:"deleting,omitempty"`
	Version   uint64             `json:"version"`
	CreatedAt time.Time          `json:"created_at"`
	UpdatedAt time.Time          `json:"updated_at"`
}

// PolicyRule 描述单条 RBAC 授权规则。
// APIGroups 作为扩展字段保留并归一化存储；当前纯求值器仅按 Verbs、Resources 与 ResourceNames 判定放行。
type PolicyRule struct {
	APIGroups     []string `json:"api_groups,omitempty"`
	Resources     []string `json:"resources"`
	Verbs         []string `json:"verbs"`
	ResourceNames []string `json:"resource_names,omitempty"`
}

// RoleRecord 表示命名空间级 Role 或集群级 ClusterRole。
// IsClusterRole == true 时必须保持 Namespace 为空，避免角色作用域产生二义性。
type RoleRecord struct {
	ID            string       `json:"id"`
	Namespace     string       `json:"namespace,omitempty"`
	Name          string       `json:"name"`
	Rules         []PolicyRule `json:"rules"`
	IsClusterRole bool         `json:"is_cluster_role,omitempty"`
	Version       uint64       `json:"version"`
	CreatedAt     time.Time    `json:"created_at"`
	UpdatedAt     time.Time    `json:"updated_at"`
}

// SubjectRef 描述被授权的身份主体引用，Kind 严格限定为 User、Group 或 OU。
type SubjectRef struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}

// RoleBindingRecord 将主体集合绑定到某个 Role 或 ClusterRole。
// IsClusterBinding 用于明确区分“跨全部命名空间/集群资源的全局绑定”与“将 ClusterRole 仅授予单个命名空间的局部绑定”。
type RoleBindingRecord struct {
	ID               string       `json:"id"`
	Namespace        string       `json:"namespace,omitempty"`
	Name             string       `json:"name"`
	RoleRef          string       `json:"role_ref"`
	RoleIsCluster    bool         `json:"role_is_cluster,omitempty"`
	IsClusterBinding bool         `json:"is_cluster_binding,omitempty"`
	Subjects         []SubjectRef `json:"subjects"`
	Version          uint64       `json:"version"`
	CreatedAt        time.Time    `json:"created_at"`
	UpdatedAt        time.Time    `json:"updated_at"`
}

// Principal 表示已认证请求提取出的调用方身份快照，作为 RBAC 纯求值器的输入。
type Principal struct {
	Name   string
	OUs    []string
	Groups []string
}

// NormalizeNamespace 将空白命名空间归一化为 DefaultNamespace，否则返回去首尾空白后的名称。
func NormalizeNamespace(ns string) string {
	trimmed := strings.TrimSpace(ns)
	if trimmed == "" {
		return DefaultNamespace
	}
	return trimmed
}

// ValidateNamespaceName 校验命名空间名称是否符合 DNS-1123 标签规范，
// 显式拒绝空值、首尾或内部空白、'/'、控制字符以及超长名称，防止存储键注入或路径穿越。
func ValidateNamespaceName(name string) error {
	if name == "" {
		return errors.New("namespace name must not be empty")
	}
	if len(name) > maxNamespaceNameLen {
		return fmt.Errorf("namespace name %q exceeds max length %d", name, maxNamespaceNameLen)
	}
	for _, r := range name {
		if r == '/' {
			return fmt.Errorf("namespace name %q must not contain '/'", name)
		}
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return fmt.Errorf("namespace name %q contains invalid whitespace or control character %q", name, r)
		}
	}
	if !namespaceNamePattern.MatchString(name) {
		return fmt.Errorf("namespace name %q must match DNS label [a-z0-9]([-a-z0-9]*[a-z0-9])?", name)
	}
	return nil
}

// ValidateResourceQuotaSpec 校验硬性配额各维度不得为负数（0 表示不限制）。
func ValidateResourceQuotaSpec(q ResourceQuotaSpec) error {
	if q.CPUMillis < 0 {
		return fmt.Errorf("quota.cpu_millis must be >= 0, got %d", q.CPUMillis)
	}
	if q.MemoryMB < 0 {
		return fmt.Errorf("quota.memory_mb must be >= 0, got %d", q.MemoryMB)
	}
	if q.DiskMB < 0 {
		return fmt.Errorf("quota.disk_mb must be >= 0, got %d", q.DiskMB)
	}
	if q.MaxContainers < 0 {
		return fmt.Errorf("quota.max_containers must be >= 0, got %d", q.MaxContainers)
	}
	if q.MaxDeployments < 0 {
		return fmt.Errorf("quota.max_deployments must be >= 0, got %d", q.MaxDeployments)
	}
	return nil
}

// ValidateNamespaceRecord 校验命名空间记录的名称、标签键以及可选配额。
func ValidateNamespaceRecord(ns NamespaceRecord) error {
	if err := ValidateNamespaceName(ns.Name); err != nil {
		return err
	}
	if err := validateLabels(ns.Labels); err != nil {
		return err
	}
	if ns.HardQuota != nil {
		if err := ValidateResourceQuotaSpec(*ns.HardQuota); err != nil {
			return err
		}
	}
	return nil
}

// NormalizePolicyRule 返回切片已深拷贝且 token 已去空白的规则副本。
// APIGroups/Resources/Verbs 统一转为小写；ResourceNames 保留原始大小写以匹配区分大小写的资源标识。
func NormalizePolicyRule(rule PolicyRule) PolicyRule {
	return PolicyRule{
		APIGroups:     normalizeLowerTokens(rule.APIGroups),
		Resources:     normalizeLowerTokens(rule.Resources),
		Verbs:         normalizeLowerTokens(rule.Verbs),
		ResourceNames: normalizeTrimmedTokens(rule.ResourceNames),
	}
}

// ValidatePolicyRule 校验单条授权规则的资源、动作与可选资源名约束是否合法。
func ValidatePolicyRule(rule PolicyRule) error {
	if len(rule.Resources) == 0 {
		return errors.New("policy_rule.resources must not be empty")
	}
	if len(rule.Verbs) == 0 {
		return errors.New("policy_rule.verbs must not be empty")
	}
	for i, raw := range rule.APIGroups {
		tok := strings.TrimSpace(raw)
		if tok == "" {
			return fmt.Errorf("policy_rule.api_groups[%d] must not be empty", i)
		}
		if hasControlChar(tok) {
			return fmt.Errorf("policy_rule.api_groups[%d] %q contains control character", i, raw)
		}
	}
	for i, raw := range rule.Resources {
		tok := strings.ToLower(strings.TrimSpace(raw))
		if tok == "" {
			return fmt.Errorf("policy_rule.resources[%d] must not be empty", i)
		}
		if _, ok := validRBACResources[tok]; !ok {
			return fmt.Errorf("policy_rule.resources[%d] unknown resource %q", i, raw)
		}
	}
	for i, raw := range rule.Verbs {
		tok := strings.ToLower(strings.TrimSpace(raw))
		if tok == "" {
			return fmt.Errorf("policy_rule.verbs[%d] must not be empty", i)
		}
		if _, ok := validRBACVerbs[tok]; !ok {
			return fmt.Errorf("policy_rule.verbs[%d] unknown verb %q", i, raw)
		}
	}
	for i, raw := range rule.ResourceNames {
		tok := strings.TrimSpace(raw)
		if tok == "" {
			return fmt.Errorf("policy_rule.resource_names[%d] must not be empty", i)
		}
		if hasControlChar(tok) {
			return fmt.Errorf("policy_rule.resource_names[%d] %q contains control character", i, raw)
		}
	}
	return nil
}

// NormalizeRoleRecord 返回已深拷贝并规整名称/规则的角色副本。
// 注意：IsClusterRole == true 时刻意保留原始 Namespace，防止静默清空而掩盖 ValidateRoleRecord 应拦截的误配置。
func NormalizeRoleRecord(r RoleRecord) RoleRecord {
	out := CloneRoleRecord(r)
	out.ID = strings.TrimSpace(out.ID)
	out.Name = strings.TrimSpace(out.Name)
	if !out.IsClusterRole {
		out.Namespace = NormalizeNamespace(out.Namespace)
	}
	for i, rule := range out.Rules {
		out.Rules[i] = NormalizePolicyRule(rule)
	}
	return out
}

// ValidateRoleRecord 校验角色名称、作用域与规则合法性。
// 允许 ID 为空，以便调用方在生成持久化 ID 前直接校验请求载荷。
func ValidateRoleRecord(r RoleRecord) error {
	if err := validateRBACName(r.Name, "role.name"); err != nil {
		return err
	}
	if r.IsClusterRole {
		if r.Namespace != "" {
			return fmt.Errorf("cluster role %q must have empty namespace, got %q", r.Name, r.Namespace)
		}
	} else if r.Namespace != "" {
		if err := ValidateNamespaceName(r.Namespace); err != nil {
			return fmt.Errorf("role.namespace: %w", err)
		}
	}
	for i, rule := range r.Rules {
		if err := ValidatePolicyRule(rule); err != nil {
			return fmt.Errorf("role.rules[%d]: %w", i, err)
		}
	}
	return nil
}

// ValidateSubjectRef 校验授权主体类型与名称。
// 主体名称允许 email、DN 或冒号分组（如 "CN=admin,OU=ops"、"team:ops"），仅拒绝空值与控制字符。
func ValidateSubjectRef(sub SubjectRef) error {
	switch sub.Kind {
	case SubjectUser, SubjectGroup, SubjectOU:
	default:
		return fmt.Errorf("subject.kind %q must be User, Group, or OU", sub.Kind)
	}
	trimmed := strings.TrimSpace(sub.Name)
	if trimmed == "" {
		return errors.New("subject.name must not be empty")
	}
	if hasControlChar(trimmed) {
		return fmt.Errorf("subject.name %q contains control character", sub.Name)
	}
	return nil
}

// NormalizeRoleBindingRecord 返回已深拷贝并规整字段的绑定副本。
// 注意：IsClusterBinding == true 时保留原始 Namespace，确保非法传入命名空间能被 ValidateRoleBindingRecord 显式拒绝。
func NormalizeRoleBindingRecord(b RoleBindingRecord) RoleBindingRecord {
	out := CloneRoleBindingRecord(b)
	out.ID = strings.TrimSpace(out.ID)
	out.Name = strings.TrimSpace(out.Name)
	out.RoleRef = strings.TrimSpace(out.RoleRef)
	if !out.IsClusterBinding {
		out.Namespace = NormalizeNamespace(out.Namespace)
	}
	for i, sub := range out.Subjects {
		out.Subjects[i] = SubjectRef{
			Kind: strings.TrimSpace(sub.Kind),
			Name: strings.TrimSpace(sub.Name),
		}
	}
	return out
}

// ValidateRoleBindingRecord 校验绑定名称、作用域、目标角色引用与主体列表。
// 强制 IsClusterBinding 必须同时满足 Namespace=="" 与 RoleIsCluster==true，避免将单命名空间角色误放大为集群权限。
func ValidateRoleBindingRecord(b RoleBindingRecord) error {
	if err := validateRBACName(b.Name, "role_binding.name"); err != nil {
		return err
	}
	if b.IsClusterBinding {
		if b.Namespace != "" {
			return fmt.Errorf("cluster role binding %q must have empty namespace, got %q", b.Name, b.Namespace)
		}
		if !b.RoleIsCluster {
			return fmt.Errorf("cluster role binding %q must set role_is_cluster=true", b.Name)
		}
	} else if b.Namespace != "" {
		if err := ValidateNamespaceName(b.Namespace); err != nil {
			return fmt.Errorf("role_binding.namespace: %w", err)
		}
	}
	roleRef := strings.TrimSpace(b.RoleRef)
	if roleRef == "" {
		return errors.New("role_binding.role_ref must not be empty")
	}
	if hasControlChar(roleRef) {
		return fmt.Errorf("role_binding.role_ref %q contains control character", b.RoleRef)
	}
	if len(b.Subjects) == 0 {
		return errors.New("role_binding.subjects must not be empty")
	}
	for i, sub := range b.Subjects {
		if err := ValidateSubjectRef(sub); err != nil {
			return fmt.Errorf("role_binding.subjects[%d]: %w", i, err)
		}
	}
	return nil
}

// CloneNamespaceRecord 返回 NamespaceRecord 的深拷贝，避免状态引擎读取或修改时共享 Labels 与 HardQuota。
func CloneNamespaceRecord(ns NamespaceRecord) NamespaceRecord {
	out := ns
	out.Labels = cloneStringMap(ns.Labels)
	if ns.HardQuota != nil {
		q := *ns.HardQuota
		out.HardQuota = &q
	}
	return out
}

// CloneRoleRecord 返回 RoleRecord 的深拷贝（覆盖 Rules 及内部各切片）。
func CloneRoleRecord(r RoleRecord) RoleRecord {
	out := r
	if len(r.Rules) > 0 {
		out.Rules = make([]PolicyRule, len(r.Rules))
		for i, rule := range r.Rules {
			out.Rules[i] = PolicyRule{
				APIGroups:     cloneStringSlice(rule.APIGroups),
				Resources:     cloneStringSlice(rule.Resources),
				Verbs:         cloneStringSlice(rule.Verbs),
				ResourceNames: cloneStringSlice(rule.ResourceNames),
			}
		}
	} else {
		out.Rules = nil
	}
	return out
}

// CloneRoleBindingRecord 返回 RoleBindingRecord 的深拷贝（覆盖 Subjects 切片）。
func CloneRoleBindingRecord(b RoleBindingRecord) RoleBindingRecord {
	out := b
	if len(b.Subjects) > 0 {
		out.Subjects = make([]SubjectRef, len(b.Subjects))
		copy(out.Subjects, b.Subjects)
	} else {
		out.Subjects = nil
	}
	return out
}

// Authorize 执行无副作用的 RBAC 默认拒绝（fail-closed）鉴权求值：
//   - 空 Principal 或空 verb/resource 直接拒绝；
//   - namespace == "*"（如 DrainNode、SetNodeTaints、CreateNamespace 等集群操作）仅匹配 IsClusterBinding==true 的绑定；
//   - 普通命名空间（空串归一化为 DefaultNamespace）匹配 IsClusterBinding 或同命名空间绑定；
//   - 角色解析严格拦截跨命名空间 ID 引用及 ClusterBinding 引用命名空间级 Role，防止权限越界放大。
func Authorize(p Principal, roles []RoleRecord, bindings []RoleBindingRecord, verb, resource, namespace, resourceName string) (allowed bool, reason string) {
	if !hasPrincipalIdentity(p) {
		return false, "empty principal"
	}
	normVerb := strings.ToLower(strings.TrimSpace(verb))
	normResource := strings.ToLower(strings.TrimSpace(resource))
	if normVerb == "" || normResource == "" {
		return false, "empty verb or resource"
	}

	targetNS := strings.TrimSpace(namespace)
	if targetNS != "*" {
		targetNS = NormalizeNamespace(targetNS)
	}
	targetName := strings.TrimSpace(resourceName)

	for _, b := range bindings {
		if b.IsClusterBinding {
			// 畸形集群绑定不应携带命名空间；fail-closed 跳过以免损坏数据绕过作用域边界。
			if strings.TrimSpace(b.Namespace) != "" {
				continue
			}
		} else {
			// 集群通配命名空间 "*" 绝不允许被非 IsClusterBinding 绑定匹配，即便存在畸形 Namespace="*" 记录。
			if targetNS == "*" || NormalizeNamespace(b.Namespace) != targetNS {
				continue
			}
		}
		if !bindingMatchesPrincipal(b, p) {
			continue
		}
		for _, r := range roles {
			if !bindingMatchesRole(b, r) {
				continue
			}
			for _, rule := range r.Rules {
				if ruleMatches(rule, normVerb, normResource, targetName) {
					return true, fmt.Sprintf("allowed by binding %q role %q", b.Name, r.Name)
				}
			}
		}
	}

	if targetName != "" {
		return false, fmt.Sprintf("denied: no matching rule for verb=%q resource=%q namespace=%q resource_name=%q", normVerb, normResource, targetNS, targetName)
	}
	return false, fmt.Sprintf("denied: no matching rule for verb=%q resource=%q namespace=%q", normVerb, normResource, targetNS)
}

func validateRBACName(name, field string) error {
	if err := validateKey(name, field); err != nil {
		return err
	}
	if strings.ContainsRune(name, '/') {
		return fmt.Errorf("%s %q must not contain '/'", field, name)
	}
	return nil
}

func hasControlChar(s string) bool {
	for _, r := range s {
		if unicode.IsControl(r) {
			return true
		}
	}
	return false
}

func normalizeLowerTokens(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, len(in))
	for i, s := range in {
		out[i] = strings.ToLower(strings.TrimSpace(s))
	}
	return out
}

func normalizeTrimmedTokens(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, len(in))
	for i, s := range in {
		out[i] = strings.TrimSpace(s)
	}
	return out
}

func hasPrincipalIdentity(p Principal) bool {
	if strings.TrimSpace(p.Name) != "" {
		return true
	}
	for _, g := range p.Groups {
		if strings.TrimSpace(g) != "" {
			return true
		}
	}
	for _, ou := range p.OUs {
		if strings.TrimSpace(ou) != "" {
			return true
		}
	}
	return false
}

func bindingMatchesPrincipal(b RoleBindingRecord, p Principal) bool {
	for _, sub := range b.Subjects {
		subName := strings.TrimSpace(sub.Name)
		if subName == "" {
			continue
		}
		switch sub.Kind {
		case SubjectUser:
			if subName == strings.TrimSpace(p.Name) {
				return true
			}
		case SubjectGroup:
			if containsTrimmedString(p.Groups, subName) {
				return true
			}
		case SubjectOU:
			if containsTrimmedString(p.OUs, subName) {
				return true
			}
		}
	}
	return false
}

// bindingMatchesRole 解析绑定所指向的角色并强制校验作用域边界：
//   - 前置校验 RoleIsCluster 与角色类型严格一致（且 ClusterBinding 仅允许绑定 ClusterRole），
//     确保 ID 与 Name 解析严格对称，防止 RoleIsCluster=false 的绑定经由 ClusterRole.ID 提权；
//   - 非 ClusterRole 即使通过 ID 引用也不得跨命名空间解析。
func bindingMatchesRole(b RoleBindingRecord, r RoleRecord) bool {
	ref := strings.TrimSpace(b.RoleRef)
	if ref == "" {
		return false
	}
	// 畸形的集群级 Role 或 Binding 不应携带非空 Namespace，直接 fail-closed 拒绝匹配。
	if (b.IsClusterBinding && strings.TrimSpace(b.Namespace) != "") ||
		(r.IsClusterRole && strings.TrimSpace(r.Namespace) != "") {
		return false
	}
	if b.RoleIsCluster != r.IsClusterRole || (b.IsClusterBinding && !r.IsClusterRole) {
		return false
	}
	if !r.IsClusterRole && NormalizeNamespace(r.Namespace) != NormalizeNamespace(b.Namespace) {
		return false
	}
	if r.ID != "" && r.ID == ref {
		return true
	}
	return r.Name == ref
}

func ruleMatches(rule PolicyRule, verb, resource, resourceName string) bool {
	if !containsLowerToken(rule.Verbs, verb, true) {
		return false
	}
	if !containsLowerToken(rule.Resources, resource, true) {
		return false
	}
	if len(rule.ResourceNames) == 0 {
		return true
	}
	return resourceName != "" && containsTrimmedString(rule.ResourceNames, resourceName)
}

func containsLowerToken(items []string, target string, allowWildcard bool) bool {
	for _, raw := range items {
		tok := strings.ToLower(strings.TrimSpace(raw))
		if tok == target || (allowWildcard && tok == "*") {
			return true
		}
	}
	return false
}

func containsTrimmedString(items []string, target string) bool {
	for _, raw := range items {
		if strings.TrimSpace(raw) == target {
			return true
		}
	}
	return false
}
