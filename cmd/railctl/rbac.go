package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strconv"
	"strings"
	"text/tabwriter"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

const (
	nsUsage = `用法: railctl ns <subcommand> [flags/args]
子命令: create, get, list, update-quota, delete`
	roleUsage = `用法: railctl role <subcommand> [flags/args]
子命令: apply, get, list, delete`
	roleBindingUsage = `用法: railctl rolebinding <subcommand> [flags/args]
子命令: apply, get, list, delete`
)

// quotaFlagValues 聚合命名空间创建与配额更新共享的五维硬配额旗标。
type quotaFlagValues struct {
	cpuMillis      *int64
	memMB          *int64
	diskMB         *int64
	maxContainers  *int
	maxDeployments *int
}

func (q *quotaFlagValues) register(fs *flag.FlagSet) {
	q.cpuMillis = fs.Int64("cpu-millis", 0, "命名空间 CPU 硬配额上限（毫核，0 表示不限）")
	q.memMB = fs.Int64("mem-mb", 0, "命名空间内存硬配额上限（MB，0 表示不限）")
	q.diskMB = fs.Int64("disk-mb", 0, "命名空间磁盘硬配额上限（MB，0 表示不限）")
	q.maxContainers = fs.Int("max-containers", 0, "命名空间最大容器数（0 表示不限）")
	q.maxDeployments = fs.Int("max-deployments", 0, "命名空间最大 Deployment 数（0 表示不限）")
}

func (q *quotaFlagValues) anyVisited(visited map[string]bool) bool {
	return hasAnyVisited(visited, "cpu-millis", "mem-mb", "disk-mb", "max-containers", "max-deployments")
}

// validateAndApply 仅校验并覆盖 fs.Visit 命中的配额维度，避免未传旗标的默认值 0 误清空既有配额。
func (q *quotaFlagValues) validateAndApply(visited map[string]bool, dst *domain.ResourceQuotaSpec) error {
	if visited["cpu-millis"] {
		v, err := validateNonNegInt64Flag("cpu-millis", *q.cpuMillis)
		if err != nil {
			return err
		}
		dst.CPUMillis = v
	}
	if visited["mem-mb"] {
		v, err := validateNonNegInt64Flag("mem-mb", *q.memMB)
		if err != nil {
			return err
		}
		dst.MemoryMB = v
	}
	if visited["disk-mb"] {
		v, err := validateNonNegInt64Flag("disk-mb", *q.diskMB)
		if err != nil {
			return err
		}
		dst.DiskMB = v
	}
	if visited["max-containers"] {
		v, err := validateNonNegInt32Flag("max-containers", *q.maxContainers)
		if err != nil {
			return err
		}
		dst.MaxContainers = v
	}
	if visited["max-deployments"] {
		v, err := validateNonNegInt32Flag("max-deployments", *q.maxDeployments)
		if err != nil {
			return err
		}
		dst.MaxDeployments = v
	}
	return domain.ValidateResourceQuotaSpec(*dst)
}

func validateNonNegInt64Flag(name string, val int64) (int64, error) {
	if val < 0 {
		return 0, fmt.Errorf("invalid -%s %d (must be >= 0)", name, val)
	}
	return val, nil
}

// resolveRBACScope 强制 -cluster 与 -n/-namespace 互斥，并在拨号前预校验显式非空命名空间格式，
// 防止将集群级与命名空间级作用域混用或把非法命名空间送往服务端。
func resolveRBACScope(ns string, isCluster bool) (string, error) {
	trimmed := strings.TrimSpace(ns)
	if isCluster {
		if trimmed != "" {
			return "", errors.New("-cluster cannot be combined with -n/-namespace")
		}
		return "", nil
	}
	if trimmed != "" {
		if err := domain.ValidateNamespaceName(trimmed); err != nil {
			return "", err
		}
	}
	return trimmed, nil
}

// cmdNS 分发多租户命名空间管理子命令（create/get/list/update-quota/delete）。
func cmdNS(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		fmt.Fprintln(stderr, nsUsage)
		return errors.New("missing ns subcommand")
	}
	sub := args[0]
	subArgs := args[1:]
	switch sub {
	case "-h", "--help", "-help":
		fmt.Fprintln(stderr, nsUsage)
		return flag.ErrHelp
	case "create":
		return cmdNSCreate(ctx, dial, subArgs, stdout, stderr)
	case "get":
		return cmdNSGet(ctx, dial, subArgs, stdout, stderr)
	case "list":
		return cmdNSList(ctx, dial, subArgs, stdout, stderr)
	case "update-quota":
		return cmdNSUpdateQuota(ctx, dial, subArgs, stdout, stderr)
	case "delete":
		return cmdNSDelete(ctx, dial, subArgs, stdout, stderr)
	default:
		fmt.Fprintln(stderr, nsUsage)
		return fmt.Errorf("unknown ns subcommand %q", sub)
	}
}

func cmdNSCreate(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	const usage = "usage: railctl ns create <name> [-label k=v]... [-cpu-millis N] [-mem-mb N] [-disk-mb N] [-max-containers N] [-max-deployments N] [-idempotency-key K] [-output json|table]"
	fs := flag.NewFlagSet("ns create", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		labels multiStringFlag
		quota  quotaFlagValues
	)
	fs.Var(&labels, "label", "命名空间标签，格式 k=v（可重复或逗号分隔）")
	quota.register(fs)
	idempotencyKey := fs.String("idempotency-key", "", "请求幂等键（未传自动生成 UUIDv4）")
	output := fs.String("output", "json", "输出格式: json 或 table")

	name, err := parseSubcommandWithID(fs, args, usage)
	if err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	labelsMap, err := parseKVList(labels)
	if err != nil {
		return fmt.Errorf("parse -label: %w", err)
	}
	// 仅当用户显式传入任一配额旗标时才构造 HardQuota 指针，未传时保持 nil（不设限）。
	visited := collectVisitedFlags(fs)
	var hardQuota *domain.ResourceQuotaSpec
	if quota.anyVisited(visited) {
		q := domain.ResourceQuotaSpec{}
		if err := quota.validateAndApply(visited, &q); err != nil {
			return err
		}
		hardQuota = &q
	}

	rec := domain.NamespaceRecord{
		Name:      name,
		Labels:    labelsMap,
		HardQuota: hardQuota,
	}
	// 拨号控制面前先执行完整的领域校验，使非法 DNS 名称、标签键或负配额立即 fail-fast。
	if err := domain.ValidateNamespaceRecord(rec); err != nil {
		return err
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		resolvedKey := strings.TrimSpace(*idempotencyKey)
		if resolvedKey == "" {
			var genErr error
			resolvedKey, genErr = newUUIDv4()
			if genErr != nil {
				return genErr
			}
		}
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		// 幂等键已确保非空，LeaderPool.CreateNamespace 可安全在 Unavailable 时切主重试。
		resp, err := pool.CreateNamespace(rpcCtx, &apiv1.CreateNamespaceReq{
			IdempotencyKey: resolvedKey,
			Name:           rec.Name,
			Labels:         rec.Labels,
			HardQuota:      rec.HardQuota,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderNamespacesTable(stdout, []domain.NamespaceRecord{resp.Namespace})
		}
		return printJSON(stdout, resp.Namespace)
	})
}

func cmdNSGet(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("ns get", flag.ContinueOnError)
	fs.SetOutput(stderr)
	output := fs.String("output", "json", "输出格式: json 或 table")
	name, err := parseSubcommandWithID(fs, args, "usage: railctl ns get <name> [-output json|table]")
	if err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	if err := domain.ValidateNamespaceName(name); err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.GetNamespace(rpcCtx, &apiv1.GetNamespaceReq{Name: name})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderNamespacesTable(stdout, []domain.NamespaceRecord{resp.Namespace})
		}
		return printJSON(stdout, resp.Namespace)
	})
}

func cmdNSList(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("ns list", flag.ContinueOnError)
	fs.SetOutput(stderr)
	output := fs.String("output", "json", "输出格式: json 或 table")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("usage: railctl ns list [-output json|table]")
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.ListNamespaces(rpcCtx, &apiv1.ListNamespacesReq{})
		if err != nil {
			return err
		}
		items := resp.Namespaces
		if items == nil {
			items = []domain.NamespaceRecord{}
		}
		if format == "table" {
			return renderNamespacesTable(stdout, items)
		}
		return printJSON(stdout, items)
	})
}

// cmdNSUpdateQuota 先拉取当前命名空间记录，将显式传入的配额维度合并到克隆后的 HardQuota，
// 并完整携带现有 Labels 与 CAS ExpectedVersion（未指定时默认使用 cur.Version）：
// 服务端 UpdateNamespaceQuota 会整表替换 Labels，若不回传 Labels 会静默清空既有标签。
func cmdNSUpdateQuota(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	const usage = "usage: railctl ns update-quota <name> [-cpu-millis N] [-mem-mb N] [-disk-mb N] [-max-containers N] [-max-deployments N] [-clear-quota] [-expected-version N] [-output json|table]"
	fs := flag.NewFlagSet("ns update-quota", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var quota quotaFlagValues
	quota.register(fs)
	clearQuota := fs.Bool("clear-quota", false, "清空命名空间硬配额上限")
	expectedVersion := fs.Uint64("expected-version", 0, "可选 CAS 期望版本号（0 表示自动使用拉取到的当前版本）")
	output := fs.String("output", "json", "输出格式: json 或 table")

	name, err := parseSubcommandWithID(fs, args, usage)
	if err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	if err := domain.ValidateNamespaceName(name); err != nil {
		return err
	}

	visited := collectVisitedFlags(fs)
	hasQuotaFlags := quota.anyVisited(visited)
	clearRequested := visited["clear-quota"] && *clearQuota
	if clearRequested && hasQuotaFlags {
		return errors.New("cannot combine -clear-quota with quota value flags")
	}
	if !clearRequested && !hasQuotaFlags {
		return errors.New("at least one quota flag or -clear-quota is required")
	}
	// 拨号前预校验所有显式传入的配额数值，避免非法负数触发无意义的 GetNamespace RPC。
	if hasQuotaFlags {
		var check domain.ResourceQuotaSpec
		if err := quota.validateAndApply(visited, &check); err != nil {
			return err
		}
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		getResp, err := pool.GetNamespace(rpcCtx, &apiv1.GetNamespaceReq{Name: name})
		if err != nil {
			return err
		}
		cur := domain.CloneNamespaceRecord(getResp.Namespace)

		var nextQuota *domain.ResourceQuotaSpec
		if !clearRequested {
			merged := domain.ResourceQuotaSpec{}
			if cur.HardQuota != nil {
				merged = *cur.HardQuota
			}
			if err := quota.validateAndApply(visited, &merged); err != nil {
				return err
			}
			nextQuota = &merged
		}

		expVer := *expectedVersion
		if expVer == 0 {
			expVer = cur.Version
		}
		// Unavailable 重试守卫由 LeaderPool.UpdateNamespaceQuota 依据 ExpectedVersion > 0 判定。
		resp, err := pool.UpdateNamespaceQuota(rpcCtx, &apiv1.UpdateNamespaceQuotaReq{
			Name:            name,
			Labels:          cur.Labels,
			HardQuota:       nextQuota,
			ExpectedVersion: expVer,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderNamespacesTable(stdout, []domain.NamespaceRecord{resp.Namespace})
		}
		return printJSON(stdout, resp.Namespace)
	})
}

func cmdNSDelete(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("ns delete", flag.ContinueOnError)
	fs.SetOutput(stderr)
	name, err := parseSubcommandWithID(fs, args, "usage: railctl ns delete <name>")
	if err != nil {
		return err
	}
	if err := domain.ValidateNamespaceName(name); err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.DeleteNamespace(rpcCtx, &apiv1.DeleteNamespaceReq{Name: name})
		if err != nil {
			return err
		}
		return printJSON(stdout, resp.Namespace)
	})
}

// cmdRole 分发 RBAC Role/ClusterRole 管理子命令（apply/get/list/delete）。
func cmdRole(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		fmt.Fprintln(stderr, roleUsage)
		return errors.New("missing role subcommand")
	}
	sub := args[0]
	subArgs := args[1:]
	switch sub {
	case "-h", "--help", "-help":
		fmt.Fprintln(stderr, roleUsage)
		return flag.ErrHelp
	case "apply":
		return cmdRoleApply(ctx, dial, subArgs, stdout, stderr)
	case "get":
		return cmdRoleGet(ctx, dial, subArgs, stdout, stderr)
	case "list":
		return cmdRoleList(ctx, dial, subArgs, stdout, stderr)
	case "delete":
		return cmdRoleDelete(ctx, dial, subArgs, stdout, stderr)
	default:
		fmt.Fprintln(stderr, roleUsage)
		return fmt.Errorf("unknown role subcommand %q", sub)
	}
}

func cmdRoleApply(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	const usage = `usage: railctl role apply -name <name> [-id id] [-n ns | -cluster] [-rule "verbs=get,list;resources=containers;resourceNames=foo"]... [-expected-version N] [-output json|table]`
	fs := flag.NewFlagSet("role apply", flag.ContinueOnError)
	fs.SetOutput(stderr)
	name := fs.String("name", "", "Role 名称（必填）")
	id := fs.String("id", "", "可选 Role ID（空值由服务端确定性生成）")
	var ns string
	registerNamespaceFlag(fs, &ns)
	isCluster := fs.Bool("cluster", false, "创建/更新集群级 ClusterRole（不可与 -n/-namespace 同时指定）")
	var ruleFlags multiStringFlag
	fs.Var(&ruleFlags, "rule", "授权规则：verbs=v1,v2;resources=r1,r2[;resourceNames=n1,n2][;apiGroups=g1]（可重复）")
	expectedVersion := fs.Uint64("expected-version", 0, "可选 CAS 期望版本号（>0 时启用版本锁）")
	output := fs.String("output", "json", "输出格式: json 或 table")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New(usage)
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	resolvedNS, err := resolveRBACScope(ns, *isCluster)
	if err != nil {
		return err
	}

	rules := make([]domain.PolicyRule, 0, len(ruleFlags))
	for _, raw := range ruleFlags {
		rule, err := parsePolicyRuleFlag(raw)
		if err != nil {
			return fmt.Errorf("parse -rule: %w", err)
		}
		rules = append(rules, rule)
	}
	role := domain.RoleRecord{
		ID:            strings.TrimSpace(*id),
		Namespace:     resolvedNS,
		Name:          strings.TrimSpace(*name),
		Rules:         rules,
		IsClusterRole: *isCluster,
	}
	// 拨号前统一通过领域校验，阻断非法名称、作用域冲突、未知 verb/resource 或空规则段。
	if err := domain.ValidateRoleRecord(role); err != nil {
		return err
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.ApplyRole(rpcCtx, &apiv1.ApplyRoleReq{
			Role:            role,
			ExpectedVersion: *expectedVersion,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderRolesTable(stdout, []domain.RoleRecord{resp.Role})
		}
		return printJSON(stdout, resp.Role)
	})
}

func cmdRoleGet(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("role get", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	isCluster := fs.Bool("cluster", false, "查询集群级 ClusterRole（不可与 -n/-namespace 同时指定）")
	output := fs.String("output", "json", "输出格式: json 或 table")
	id, err := parseSubcommandWithID(fs, args, "usage: railctl role get <id> [-n ns | -cluster] [-output json|table]")
	if err != nil {
		return err
	}
	if strings.TrimSpace(id) == "" {
		return errors.New("role id must not be empty")
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	resolvedNS, err := resolveRBACScope(ns, *isCluster)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.GetRole(rpcCtx, &apiv1.GetRoleReq{
			ID:            id,
			Namespace:     resolvedNS,
			IsClusterRole: *isCluster,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderRolesTable(stdout, []domain.RoleRecord{resp.Role})
		}
		return printJSON(stdout, resp.Role)
	})
}

func cmdRoleList(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("role list", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	includeCluster := fs.Bool("include-cluster", false, "同时列出集群级 ClusterRole")
	output := fs.String("output", "json", "输出格式: json 或 table")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("usage: railctl role list [-n ns] [-include-cluster] [-output json|table]")
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	resolvedNS, err := resolveRBACScope(ns, false)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.ListRoles(rpcCtx, &apiv1.ListRolesReq{
			Namespace:      resolvedNS,
			IncludeCluster: *includeCluster,
		})
		if err != nil {
			return err
		}
		items := resp.Roles
		if items == nil {
			items = []domain.RoleRecord{}
		}
		if format == "table" {
			return renderRolesTable(stdout, items)
		}
		return printJSON(stdout, items)
	})
}

func cmdRoleDelete(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("role delete", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	isCluster := fs.Bool("cluster", false, "删除集群级 ClusterRole（不可与 -n/-namespace 同时指定）")
	id, err := parseSubcommandWithID(fs, args, "usage: railctl role delete <id> [-n ns | -cluster]")
	if err != nil {
		return err
	}
	if strings.TrimSpace(id) == "" {
		return errors.New("role id must not be empty")
	}
	resolvedNS, err := resolveRBACScope(ns, *isCluster)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.DeleteRole(rpcCtx, &apiv1.DeleteRoleReq{
			ID:            id,
			Namespace:     resolvedNS,
			IsClusterRole: *isCluster,
		})
		if err != nil {
			return err
		}
		return printJSON(stdout, resp)
	})
}

// cmdRoleBinding 分发 RBAC RoleBinding/ClusterRoleBinding 管理子命令（apply/get/list/delete）。
func cmdRoleBinding(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		fmt.Fprintln(stderr, roleBindingUsage)
		return errors.New("missing rolebinding subcommand")
	}
	sub := args[0]
	subArgs := args[1:]
	switch sub {
	case "-h", "--help", "-help":
		fmt.Fprintln(stderr, roleBindingUsage)
		return flag.ErrHelp
	case "apply":
		return cmdRoleBindingApply(ctx, dial, subArgs, stdout, stderr)
	case "get":
		return cmdRoleBindingGet(ctx, dial, subArgs, stdout, stderr)
	case "list":
		return cmdRoleBindingList(ctx, dial, subArgs, stdout, stderr)
	case "delete":
		return cmdRoleBindingDelete(ctx, dial, subArgs, stdout, stderr)
	default:
		fmt.Fprintln(stderr, roleBindingUsage)
		return fmt.Errorf("unknown rolebinding subcommand %q", sub)
	}
}

func cmdRoleBindingApply(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	const usage = `usage: railctl rolebinding apply -name <name> [-id id] [-n ns | -cluster] -role <role-ref> [-role-cluster] [-subject "Kind:Name"]... [-expected-version N] [-output json|table]`
	fs := flag.NewFlagSet("rolebinding apply", flag.ContinueOnError)
	fs.SetOutput(stderr)
	name := fs.String("name", "", "RoleBinding 名称（必填）")
	id := fs.String("id", "", "可选 RoleBinding ID（空值由服务端确定性生成）")
	var ns string
	registerNamespaceFlag(fs, &ns)
	isCluster := fs.Bool("cluster", false, "创建/更新集群级 ClusterRoleBinding（需配合 -role-cluster，不可与 -n/-namespace 同时指定）")
	roleRef := fs.String("role", "", "目标 Role/ClusterRole 名称或 ID（必填）")
	roleCluster := fs.Bool("role-cluster", false, "目标角色是否为 ClusterRole")
	var subjectFlags multiStringFlag
	fs.Var(&subjectFlags, "subject", "授权主体 Kind:Name（Kind 为 User/Group/OU，可重复）")
	expectedVersion := fs.Uint64("expected-version", 0, "可选 CAS 期望版本号（>0 时启用版本锁）")
	output := fs.String("output", "json", "输出格式: json 或 table")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New(usage)
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	resolvedNS, err := resolveRBACScope(ns, *isCluster)
	if err != nil {
		return err
	}

	subjects := make([]domain.SubjectRef, 0, len(subjectFlags))
	for _, raw := range subjectFlags {
		sub, err := parseSubjectFlag(raw)
		if err != nil {
			return fmt.Errorf("parse -subject: %w", err)
		}
		subjects = append(subjects, sub)
	}
	rb := domain.RoleBindingRecord{
		ID:               strings.TrimSpace(*id),
		Namespace:        resolvedNS,
		Name:             strings.TrimSpace(*name),
		RoleRef:          strings.TrimSpace(*roleRef),
		RoleIsCluster:    *roleCluster,
		IsClusterBinding: *isCluster,
		Subjects:         subjects,
	}
	// 拨号前统一通过领域校验，防止缺少主体、误将命名空间角色绑定为 ClusterRoleBinding 或非法角色引用。
	if err := domain.ValidateRoleBindingRecord(rb); err != nil {
		return err
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.ApplyRoleBinding(rpcCtx, &apiv1.ApplyRoleBindingReq{
			RoleBinding:     rb,
			ExpectedVersion: *expectedVersion,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderRoleBindingsTable(stdout, []domain.RoleBindingRecord{resp.RoleBinding})
		}
		return printJSON(stdout, resp.RoleBinding)
	})
}

func cmdRoleBindingGet(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("rolebinding get", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	isCluster := fs.Bool("cluster", false, "查询集群级 ClusterRoleBinding（不可与 -n/-namespace 同时指定）")
	output := fs.String("output", "json", "输出格式: json 或 table")
	id, err := parseSubcommandWithID(fs, args, "usage: railctl rolebinding get <id> [-n ns | -cluster] [-output json|table]")
	if err != nil {
		return err
	}
	if strings.TrimSpace(id) == "" {
		return errors.New("rolebinding id must not be empty")
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	resolvedNS, err := resolveRBACScope(ns, *isCluster)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.GetRoleBinding(rpcCtx, &apiv1.GetRoleBindingReq{
			ID:               id,
			Namespace:        resolvedNS,
			IsClusterBinding: *isCluster,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderRoleBindingsTable(stdout, []domain.RoleBindingRecord{resp.RoleBinding})
		}
		return printJSON(stdout, resp.RoleBinding)
	})
}

func cmdRoleBindingList(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("rolebinding list", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	includeCluster := fs.Bool("include-cluster", false, "同时列出集群级 ClusterRoleBinding")
	output := fs.String("output", "json", "输出格式: json 或 table")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("usage: railctl rolebinding list [-n ns] [-include-cluster] [-output json|table]")
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	resolvedNS, err := resolveRBACScope(ns, false)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.ListRoleBindings(rpcCtx, &apiv1.ListRoleBindingsReq{
			Namespace:      resolvedNS,
			IncludeCluster: *includeCluster,
		})
		if err != nil {
			return err
		}
		items := resp.RoleBindings
		if items == nil {
			items = []domain.RoleBindingRecord{}
		}
		if format == "table" {
			return renderRoleBindingsTable(stdout, items)
		}
		return printJSON(stdout, items)
	})
}

func cmdRoleBindingDelete(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("rolebinding delete", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	isCluster := fs.Bool("cluster", false, "删除集群级 ClusterRoleBinding（不可与 -n/-namespace 同时指定）")
	id, err := parseSubcommandWithID(fs, args, "usage: railctl rolebinding delete <id> [-n ns | -cluster]")
	if err != nil {
		return err
	}
	if strings.TrimSpace(id) == "" {
		return errors.New("rolebinding id must not be empty")
	}
	resolvedNS, err := resolveRBACScope(ns, *isCluster)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.DeleteRoleBinding(rpcCtx, &apiv1.DeleteRoleBindingReq{
			ID:               id,
			Namespace:        resolvedNS,
			IsClusterBinding: *isCluster,
		})
		if err != nil {
			return err
		}
		return printJSON(stdout, resp)
	})
}

// parsePolicyRuleFlag 严格解析单条 -rule 表达式（"verbs=get,list;resources=containers;resourceNames=foo;apiGroups=v1"）：
// 拒绝空段、缺 "=" 分隔符、重复字段、未知字段及空列表项，并在返回前复用 domain.ValidatePolicyRule 校验枚举值。
func parsePolicyRuleFlag(raw string) (domain.PolicyRule, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return domain.PolicyRule{}, errors.New("rule expression must not be empty")
	}
	var rule domain.PolicyRule
	seen := make(map[string]bool)
	for _, seg := range strings.Split(s, ";") {
		part := strings.TrimSpace(seg)
		if part == "" {
			return domain.PolicyRule{}, fmt.Errorf("invalid rule %q: empty segment", raw)
		}
		k, v, ok := strings.Cut(part, "=")
		if !ok {
			return domain.PolicyRule{}, fmt.Errorf("invalid rule segment %q: expected key=value", part)
		}
		key := strings.TrimSpace(k)
		if seen[key] {
			return domain.PolicyRule{}, fmt.Errorf("invalid rule %q: duplicate field %q", raw, key)
		}
		seen[key] = true
		vals, err := splitStrictCSV(v, key)
		if err != nil {
			return domain.PolicyRule{}, fmt.Errorf("invalid rule %q: %w", raw, err)
		}
		switch key {
		case "verbs":
			rule.Verbs = vals
		case "resources":
			rule.Resources = vals
		case "resourceNames":
			rule.ResourceNames = vals
		case "apiGroups":
			rule.APIGroups = vals
		default:
			return domain.PolicyRule{}, fmt.Errorf("invalid rule %q: unknown field %q (supported: verbs, resources, resourceNames, apiGroups)", raw, key)
		}
	}
	if err := domain.ValidatePolicyRule(rule); err != nil {
		return domain.PolicyRule{}, err
	}
	return domain.NormalizePolicyRule(rule), nil
}

// splitStrictCSV 切分逗号列表并拒绝空值或尾随逗号，避免配置失误被静默吞掉。
func splitStrictCSV(raw, field string) ([]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, fmt.Errorf("%s must not be empty", field)
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		tok := strings.TrimSpace(p)
		if tok == "" {
			return nil, fmt.Errorf("%s contains empty item", field)
		}
		out = append(out, tok)
	}
	return out, nil
}

// parseSubjectFlag 按首个 ":" 拆分 "Kind:Name"，保留主体名称自身可能包含的冒号（如 "Group:team:ops"）。
func parseSubjectFlag(raw string) (domain.SubjectRef, error) {
	s := strings.TrimSpace(raw)
	kind, name, ok := strings.Cut(s, ":")
	if !ok {
		return domain.SubjectRef{}, fmt.Errorf("invalid subject %q (expected Kind:Name)", raw)
	}
	sub := domain.SubjectRef{
		Kind: strings.TrimSpace(kind),
		Name: strings.TrimSpace(name),
	}
	if err := domain.ValidateSubjectRef(sub); err != nil {
		return domain.SubjectRef{}, err
	}
	return sub, nil
}

func renderNamespacesTable(w io.Writer, items []domain.NamespaceRecord) error {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "NAME\tSTATE\tCPU_QUOTA\tMEM_QUOTA\tDISK_QUOTA\tMAX_CTR\tMAX_DEP\tVERSION\tLABELS")
	for _, ns := range items {
		state := "Active"
		if ns.Deleting {
			state = "Deleting"
		}
		cpuQ, memQ, diskQ, maxCtr, maxDep := "-", "-", "-", "-", "-"
		if ns.HardQuota != nil {
			cpuQ = formatQuotaInt64(ns.HardQuota.CPUMillis)
			memQ = formatQuotaInt64(ns.HardQuota.MemoryMB)
			diskQ = formatQuotaInt64(ns.HardQuota.DiskMB)
			maxCtr = formatQuotaInt32(ns.HardQuota.MaxContainers)
			maxDep = formatQuotaInt32(ns.HardQuota.MaxDeployments)
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%d\t%s\n",
			ns.Name, state, cpuQ, memQ, diskQ, maxCtr, maxDep, ns.Version, formatLabels(ns.Labels),
		)
	}
	return tw.Flush()
}

func formatQuotaInt64(v int64) string {
	if v == 0 {
		return "-"
	}
	return strconv.FormatInt(v, 10)
}

func formatQuotaInt32(v int32) string {
	if v == 0 {
		return "-"
	}
	return strconv.FormatInt(int64(v), 10)
}

func renderRolesTable(w io.Writer, items []domain.RoleRecord) error {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tSCOPE\tNAMESPACE\tNAME\tRULES\tVERSION")
	for _, r := range items {
		scope := "Role"
		ns := domain.NormalizeNamespace(r.Namespace)
		if r.IsClusterRole {
			scope = "ClusterRole"
			ns = "-"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%d\n",
			r.ID, scope, ns, r.Name, formatPolicyRules(r.Rules), r.Version,
		)
	}
	return tw.Flush()
}

func formatPolicyRules(rules []domain.PolicyRule) string {
	if len(rules) == 0 {
		return "-"
	}
	parts := make([]string, 0, len(rules))
	for _, rule := range rules {
		segs := []string{
			"verbs=" + strings.Join(rule.Verbs, ","),
			"resources=" + strings.Join(rule.Resources, ","),
		}
		if len(rule.ResourceNames) > 0 {
			segs = append(segs, "resourceNames="+strings.Join(rule.ResourceNames, ","))
		}
		if len(rule.APIGroups) > 0 {
			segs = append(segs, "apiGroups="+strings.Join(rule.APIGroups, ","))
		}
		parts = append(parts, strings.Join(segs, ";"))
	}
	return strings.Join(parts, " | ")
}

func renderRoleBindingsTable(w io.Writer, items []domain.RoleBindingRecord) error {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tSCOPE\tNAMESPACE\tNAME\tROLE\tSUBJECTS\tVERSION")
	for _, b := range items {
		scope := "RoleBinding"
		ns := domain.NormalizeNamespace(b.Namespace)
		if b.IsClusterBinding {
			scope = "ClusterRoleBinding"
			ns = "-"
		}
		roleKind := "Role"
		if b.RoleIsCluster {
			roleKind = "ClusterRole"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s/%s\t%s\t%d\n",
			b.ID, scope, ns, b.Name, roleKind, b.RoleRef, formatSubjects(b.Subjects), b.Version,
		)
	}
	return tw.Flush()
}

func formatSubjects(subjects []domain.SubjectRef) string {
	if len(subjects) == 0 {
		return "-"
	}
	parts := make([]string, 0, len(subjects))
	for _, s := range subjects {
		parts = append(parts, s.Kind+":"+s.Name)
	}
	return strings.Join(parts, ",")
}
