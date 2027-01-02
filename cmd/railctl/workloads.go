package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

const (
	hpaUsage     = "usage: railctl hpa <create|get|list|update|delete> [flags/args]"
	dsUsage      = "usage: railctl ds <create|get|list|update|delete> [flags/args]"
	jobUsage     = "usage: railctl job <create|get|list|delete> [flags/args]"
	cronJobUsage = "usage: railctl cronjob <create|get|list|update|suspend|resume|trigger|delete> [flags/args]"
	stsUsage     = "usage: railctl sts <create|get|list|update|scale|force-delete-pod|delete> [flags/args]"
)

// schedulingFlags 复用 deploy_expr.go 的标签、亲和性与污点容忍解析逻辑，
// 供 DaemonSet、Job、CronJob 与 StatefulSet 共用而避免重复旗标注册与校验。
type schedulingFlags struct {
	labels           multiStringFlag
	nodeAffinity     multiStringFlag
	affinity         multiStringFlag
	antiAffinity     multiStringFlag
	tolerations      multiStringFlag
	clearAffinity    *bool
	clearTolerations *bool
}

func (s *schedulingFlags) register(fs *flag.FlagSet, forUpdate bool) {
	fs.Var(&s.labels, "label", "容器标签，格式 k=v（可重复或逗号分隔）")
	fs.Var(&s.nodeAffinity, "node-affinity", "节点亲和表达式（可重复）：[required|preferred:<weight>:]<key> <In|NotIn|Exists|DoesNotExist>[ <v1,v2>]")
	fs.Var(&s.affinity, "affinity", "容器间亲和表达式（可重复）：[required|preferred:<weight>:]<topoKey>:<k1=v1,...>")
	fs.Var(&s.antiAffinity, "anti-affinity", "容器间反亲和表达式（可重复）：[required|preferred:<weight>:]<topoKey>:<k1=v1,...>")
	fs.Var(&s.tolerations, "toleration", "污点容忍表达式（可重复）：*|key|key=val[:Effect][:tolSec]")
	if forUpdate {
		s.clearAffinity = fs.Bool("clear-affinity", false, "清空现有全部亲和/反亲和规则")
		s.clearTolerations = fs.Bool("clear-tolerations", false, "清空现有全部污点容忍规则")
	}
}

func (s *schedulingFlags) anyVisited(visited map[string]bool) bool {
	return hasAnyVisited(visited,
		"label", "node-affinity", "affinity", "anti-affinity", "toleration",
		"clear-affinity", "clear-tolerations",
	)
}

func (s *schedulingFlags) applyToSpec(tmpl *domain.ContainerSpec) error {
	var err error
	tmpl.Labels, err = parseKVList(s.labels)
	if err != nil {
		return fmt.Errorf("parse -label: %w", err)
	}
	nodeAff, err := parseNodeAffinityExprs(s.nodeAffinity)
	if err != nil {
		return fmt.Errorf("parse -node-affinity: %w", err)
	}
	contAff, err := parseContainerAffinityExprs(s.affinity)
	if err != nil {
		return fmt.Errorf("parse -affinity: %w", err)
	}
	contAntiAff, err := parseContainerAffinityExprs(s.antiAffinity)
	if err != nil {
		return fmt.Errorf("parse -anti-affinity: %w", err)
	}
	if nodeAff != nil || contAff != nil || contAntiAff != nil {
		tmpl.Affinity = &domain.AffinitySpec{
			NodeAffinity:          nodeAff,
			ContainerAffinity:     contAff,
			ContainerAntiAffinity: contAntiAff,
		}
	}
	tmpl.Tolerations, err = parseTolerationExprs(s.tolerations)
	if err != nil {
		return fmt.Errorf("parse -toleration: %w", err)
	}
	return nil
}

type schedulingPatch struct {
	visited   map[string]bool
	labels    map[string]string
	nodeAff   *domain.NodeAffinitySpec
	aff       *domain.ContainerAffinityRule
	antiAff   *domain.ContainerAffinityRule
	tols      []domain.Toleration
	clearAff  bool
	clearTols bool
}

// parsePatch 在发起任何远程 Get/Update 拨号前完成全部调度表达式的语法校验。
func (s *schedulingFlags) parsePatch(visited map[string]bool) (*schedulingPatch, error) {
	p := &schedulingPatch{visited: visited}
	var err error
	if visited["label"] {
		p.labels, err = parseKVList(s.labels)
		if err != nil {
			return nil, fmt.Errorf("parse -label: %w", err)
		}
	}
	if visited["node-affinity"] {
		p.nodeAff, err = parseNodeAffinityExprs(s.nodeAffinity)
		if err != nil {
			return nil, fmt.Errorf("parse -node-affinity: %w", err)
		}
	}
	if visited["affinity"] {
		p.aff, err = parseContainerAffinityExprs(s.affinity)
		if err != nil {
			return nil, fmt.Errorf("parse -affinity: %w", err)
		}
	}
	if visited["anti-affinity"] {
		p.antiAff, err = parseContainerAffinityExprs(s.antiAffinity)
		if err != nil {
			return nil, fmt.Errorf("parse -anti-affinity: %w", err)
		}
	}
	if visited["toleration"] {
		p.tols, err = parseTolerationExprs(s.tolerations)
		if err != nil {
			return nil, fmt.Errorf("parse -toleration: %w", err)
		}
	}
	if s.clearAffinity != nil && visited["clear-affinity"] {
		p.clearAff = *s.clearAffinity
	}
	if s.clearTolerations != nil && visited["clear-tolerations"] {
		p.clearTols = *s.clearTolerations
	}
	return p, nil
}

func (p *schedulingPatch) apply(tmpl *domain.ContainerSpec) {
	v := p.visited
	if v["label"] {
		if tmpl.Labels == nil && len(p.labels) > 0 {
			tmpl.Labels = make(map[string]string, len(p.labels))
		}
		for k, val := range p.labels {
			tmpl.Labels[k] = val
		}
	}
	if p.clearAff {
		tmpl.Affinity = nil
	}
	if v["node-affinity"] || v["affinity"] || v["anti-affinity"] {
		if tmpl.Affinity == nil {
			tmpl.Affinity = &domain.AffinitySpec{}
		}
		if v["node-affinity"] {
			tmpl.Affinity.NodeAffinity = p.nodeAff
		}
		if v["affinity"] {
			tmpl.Affinity.ContainerAffinity = p.aff
		}
		if v["anti-affinity"] {
			tmpl.Affinity.ContainerAntiAffinity = p.antiAff
		}
	}
	if p.clearTols {
		tmpl.Tolerations = nil
	}
	if v["toleration"] {
		tmpl.Tolerations = p.tols
	}
}

func anyContainerSpecFlagVisited(visited map[string]bool) bool {
	return hasAnyVisited(visited,
		"image", "cmd", "cpu", "mem", "disk", "port", "volume",
		"seccomp", "read-only-rootfs", "user", "cap-drop", "cap-add", "no-new-privs",
		"restart", "max-restarts", "selector",
		"liveness-http", "liveness-tcp", "liveness-cmd",
		"readiness-http", "readiness-tcp", "readiness-cmd",
		"probe-initial-delay", "probe-period", "probe-timeout",
		"probe-failure-threshold", "probe-success-threshold",
	)
}

func validatePositiveInt32Flag(name string, val int) (int32, error) {
	if val < 1 || int64(val) > math.MaxInt32 {
		return 0, fmt.Errorf("invalid -%s %d (must be in [1, %d])", name, val, math.MaxInt32)
	}
	return int32(val), nil
}

// validateOptionalVersionFlag 校验用户显式传入的 CAS -version：
// 控制面记录版本从 1 起算，显式传 0 必定触发冲突，因此提前在拨号前 fail-closed 拦截。
func validateOptionalVersionFlag(visited map[string]bool, version uint64) error {
	if visited["version"] && version == 0 {
		return errors.New("invalid -version 0 (must be > 0)")
	}
	return nil
}

// resolveIdempotencyKeyForRPC 在进入连接池后生成 UUIDv4 兜底幂等键，
// 使 LeaderPool 在 NotLeader 重定向或 Unavailable 切主重试间复用同一键避免重复创建或重复触发。
func resolveIdempotencyKeyForRPC(preValidated string) (string, error) {
	if preValidated != "" {
		return preValidated, nil
	}
	return newUUIDv4()
}

// applyRestartPolicyAlias 兼容 Job/CronJob 的 -restart 与 -restart-policy 两种旗标写法：
// 同时传入时直接拒绝避免后者静默覆盖前者，显式传入空串时同样 fail-closed。
func applyRestartPolicyAlias(visited map[string]bool, specFlags *containerSpecFlags, alias string) error {
	if visited["restart"] && visited["restart-policy"] {
		return errors.New("specify either -restart or -restart-policy, not both")
	}
	if visited["restart-policy"] {
		if strings.TrimSpace(alias) == "" {
			return errors.New(`invalid -restart-policy "" (supported: Never, OnFailure)`)
		}
		*specFlags.restartRaw = alias
		visited["restart"] = true
	}
	return nil
}

func rejectJobRestartAlways(policy domain.RestartPolicy) error {
	if policy == domain.RestartAlways {
		return fmt.Errorf("job.template.restart_policy %q is forbidden for batch jobs; use %q or %q",
			domain.RestartAlways, domain.RestartNever, domain.RestartOnFailure)
	}
	return nil
}

// parseIDFlagOrPositional 复用 splitFlagsAndPositionals 支持 `-id <id>` 或单一位置参数 `<id>`（二者互斥），
// 避免同时传入时静默忽略其中之一导致误操作目标 StatefulSet。
func parseIDFlagOrPositional(fs *flag.FlagSet, idFlag *string, args []string, usage string) (string, error) {
	flagArgs, posArgs := splitFlagsAndPositionals(fs, args)
	if err := fs.Parse(flagArgs); err != nil {
		return "", err
	}
	trimmedFlag := strings.TrimSpace(*idFlag)
	switch len(posArgs) {
	case 0:
		if trimmedFlag == "" {
			return "", errors.New(usage)
		}
		return trimmedFlag, nil
	case 1:
		if trimmedFlag != "" {
			return "", errors.New("specify either -id or positional <id|name>, not both")
		}
		target := strings.TrimSpace(posArgs[0])
		if target == "" {
			return "", errors.New("id or name must not be empty")
		}
		return target, nil
	default:
		return "", errors.New(usage)
	}
}

// parseTargetAndFormat 接收 ns 与 output 指针，保证在 parseSubcommandWithID 完成 flag 解析后再解引用校验。
func parseTargetAndFormat(fs *flag.FlagSet, args []string, ns, output *string, usage, resourceLabel string) (target, validNS, format string, err error) {
	target, err = parseSubcommandWithID(fs, args, usage)
	if err != nil {
		return "", "", "", err
	}
	format, err = validateOutputFormat(*output)
	if err != nil {
		return "", "", "", err
	}
	validNS, err = validateOptionalNamespace(*ns)
	if err != nil {
		return "", "", "", err
	}
	target = strings.TrimSpace(target)
	if target == "" {
		return "", "", "", fmt.Errorf("%s id or name must not be empty", resourceLabel)
	}
	return target, validNS, format, nil
}

// parseVolumeClaimFlags 解析可重复的 StatefulSet 独占卷模板（格式 name:sizeMB:target[:ro|rw]）。
// 保留 name 与 target 原串交给 domain.ValidateStatefulSetRecord 拦截空白、路径穿越与保留挂载点冲突。
func parseVolumeClaimFlags(rawFlags []string) ([]domain.VolumeClaimTemplate, error) {
	if len(rawFlags) == 0 {
		return nil, nil
	}
	out := make([]domain.VolumeClaimTemplate, 0, len(rawFlags))
	for _, raw := range rawFlags {
		if strings.TrimSpace(raw) == "" {
			return nil, errors.New("invalid -volume-claim: spec must not be empty")
		}
		parts := strings.Split(raw, ":")
		if len(parts) < 3 || len(parts) > 4 {
			return nil, fmt.Errorf("invalid -volume-claim %q (expected name:sizeMB:target[:ro|rw])", raw)
		}
		name := parts[0]
		if strings.TrimSpace(name) == "" {
			return nil, fmt.Errorf("invalid -volume-claim %q: name must not be empty", raw)
		}
		sizeStr := parts[1]
		if sizeStr == "" {
			return nil, fmt.Errorf("invalid -volume-claim %q: sizeMB must not be empty", raw)
		}
		sizeMB, err := strconv.ParseInt(sizeStr, 10, 64)
		if err != nil || sizeMB < 0 {
			return nil, fmt.Errorf("invalid -volume-claim %q: sizeMB must be a non-negative integer", raw)
		}
		target := parts[2]
		if strings.TrimSpace(target) == "" {
			return nil, fmt.Errorf("invalid -volume-claim %q: target must not be empty", raw)
		}
		readOnly := false
		if len(parts) == 4 {
			readOnly, err = parseVolumeMode(parts[3], raw)
			if err != nil {
				return nil, fmt.Errorf("invalid -volume-claim: %w", err)
			}
		}
		out = append(out, domain.VolumeClaimTemplate{
			Name:     name,
			SizeMB:   sizeMB,
			Target:   target,
			ReadOnly: readOnly,
		})
	}
	return out, nil
}

// --- HPA ---

func cmdHPA(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		fmt.Fprintln(stderr, hpaUsage)
		return errors.New("missing hpa subcommand")
	}
	sub, subArgs := args[0], args[1:]
	switch sub {
	case "-h", "--help", "-help":
		fmt.Fprintln(stderr, hpaUsage)
		return flag.ErrHelp
	case "create":
		return cmdHPACreate(ctx, dial, subArgs, stdout, stderr)
	case "get":
		return cmdHPAGet(ctx, dial, subArgs, stdout, stderr)
	case "list":
		return cmdHPAList(ctx, dial, subArgs, stdout, stderr)
	case "update":
		return cmdHPAUpdate(ctx, dial, subArgs, stdout, stderr)
	case "delete":
		return cmdHPADelete(ctx, dial, subArgs, stdout, stderr)
	default:
		fmt.Fprintln(stderr, hpaUsage)
		return fmt.Errorf("unknown hpa subcommand %q", sub)
	}
}

func cmdHPACreate(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	const usage = "usage: railctl hpa create [-n ns] -name <hpa> -target <deploy> [-min N] -max N [-cpu P] [-mem P] [-up-cooldown S] [-down-cooldown S] [-idempotency-key key] [-output json|table]"
	fs := flag.NewFlagSet("hpa create", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	name := fs.String("name", "", "HPA 名称（必填，DNS-1123）")
	target := fs.String("target", "", "目标 Deployment 名称（必填）")
	minReplicas := fs.Int("min", 1, "最小副本数（>=1）")
	maxReplicas := fs.Int("max", 0, "最大副本数（必填，>=min）")
	cpuPct := fs.Int("cpu", 0, "目标 CPU 利用率百分比（[0, 10000]）")
	memPct := fs.Int("mem", 0, "目标内存利用率百分比（[0, 10000]）")
	upCooldown := fs.Int("up-cooldown", 0, "扩容冷却秒数（0 使用服务端默认 60s）")
	downCooldown := fs.Int("down-cooldown", 0, "缩容冷却秒数（0 使用服务端默认 300s）")
	idempotencyKey := fs.String("idempotency-key", "", "请求幂等键（未传自动生成 UUIDv4）")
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
	validNS, err := validateOptionalNamespace(ns)
	if err != nil {
		return err
	}
	if strings.TrimSpace(*name) == "" {
		return errors.New("-name is required")
	}
	if strings.TrimSpace(*target) == "" {
		return errors.New("-target is required")
	}
	// 拨号前拦截显式 -min <= 0 与 int32 溢出，避免 0 被静默归一化为 1 掩盖误输入。
	min32, err := validatePositiveInt32Flag("min", *minReplicas)
	if err != nil {
		return err
	}
	max32, err := validateNonNegInt32Flag("max", *maxReplicas)
	if err != nil {
		return err
	}
	cpu32, err := validateNonNegInt32Flag("cpu", *cpuPct)
	if err != nil {
		return err
	}
	mem32, err := validateNonNegInt32Flag("mem", *memPct)
	if err != nil {
		return err
	}
	up32, err := validateNonNegInt32Flag("up-cooldown", *upCooldown)
	if err != nil {
		return err
	}
	down32, err := validateNonNegInt32Flag("down-cooldown", *downCooldown)
	if err != nil {
		return err
	}
	idemKey := strings.TrimSpace(*idempotencyKey)
	if err := validateCLIIdempotencyKey(idemKey); err != nil {
		return err
	}
	rawHPA := domain.HPARecord{
		Namespace:            validNS,
		Name:                 *name,
		TargetDeployment:     *target,
		MinReplicas:          min32,
		MaxReplicas:          max32,
		TargetCPUPercent:     cpu32,
		TargetMemPercent:     mem32,
		ScaleUpCooldownSec:   up32,
		ScaleDownCooldownSec: down32,
	}
	if err := domain.ValidateHPARecord(rawHPA); err != nil {
		return err
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		resolvedKey, err := resolveIdempotencyKeyForRPC(idemKey)
		if err != nil {
			return err
		}
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.CreateHPA(rpcCtx, &apiv1.CreateHPAReq{
			IdempotencyKey:       resolvedKey,
			Namespace:            validNS,
			Name:                 *name,
			TargetDeployment:     *target,
			MinReplicas:          min32,
			MaxReplicas:          max32,
			TargetCPUPercent:     cpu32,
			TargetMemPercent:     mem32,
			ScaleUpCooldownSec:   up32,
			ScaleDownCooldownSec: down32,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderHPAsTable(stdout, []domain.HPARecord{resp.HPA})
		}
		return printJSON(stdout, resp.HPA)
	})
}

func cmdHPAGet(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("hpa get", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, validNS, format, err := parseTargetAndFormat(fs, args, &ns, output, "usage: railctl hpa get <id|name> [-n ns] [-output json|table]", "hpa")
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.GetHPA(rpcCtx, &apiv1.GetHPAReq{Namespace: validNS, ID: target})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderHPAsTable(stdout, []domain.HPARecord{resp.HPA})
		}
		return printJSON(stdout, resp.HPA)
	})
}

func cmdHPAList(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("hpa list", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	output := fs.String("output", "json", "输出格式: json 或 table")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("usage: railctl hpa list [-n ns] [-output json|table]")
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	validNS, err := validateOptionalNamespace(ns)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.ListHPAs(rpcCtx, &apiv1.ListHPAsReq{Namespace: validNS})
		if err != nil {
			return err
		}
		items := resp.HPAs
		if items == nil {
			items = []domain.HPARecord{}
		}
		if format == "table" {
			return renderHPAsTable(stdout, items)
		}
		return printJSON(stdout, items)
	})
}

// cmdHPAUpdate 先拉取现有 HPA 合并未触及字段再提交全量更新；
// 显式传入 -version 时严格按用户指定的 CAS 版本号提交（由服务端判定冲突），
// 省略时自动采用读取到的 existing.Version，确保 ExpectedVersion > 0 以启用安全切主重试。
func cmdHPAUpdate(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	const usage = "usage: railctl hpa update <id|name> [-n ns] [-min N] [-max N] [-cpu P] [-mem P] [-up-cooldown S] [-down-cooldown S] [-version V] [-output json|table]"
	fs := flag.NewFlagSet("hpa update", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	minReplicas := fs.Int("min", 0, "最小副本数（>=1）")
	maxReplicas := fs.Int("max", 0, "最大副本数（>=min）")
	cpuPct := fs.Int("cpu", 0, "目标 CPU 利用率百分比（[0, 10000]）")
	memPct := fs.Int("mem", 0, "目标内存利用率百分比（[0, 10000]）")
	upCooldown := fs.Int("up-cooldown", 0, "扩容冷却秒数（>=0）")
	downCooldown := fs.Int("down-cooldown", 0, "缩容冷却秒数（>=0）")
	version := fs.Uint64("version", 0, "可选 CAS 期望版本号（>0；省略时自动读取当前版本）")
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, validNS, format, err := parseTargetAndFormat(fs, args, &ns, output, usage, "hpa")
	if err != nil {
		return err
	}
	visited := collectVisitedFlags(fs)
	if !hasAnyVisited(visited, "min", "max", "cpu", "mem", "up-cooldown", "down-cooldown") {
		return errors.New("at least one of -min, -max, -cpu, -mem, -up-cooldown, or -down-cooldown is required")
	}
	if err := validateOptionalVersionFlag(visited, *version); err != nil {
		return err
	}
	var (
		min32, max32, cpu32, mem32, up32, down32 int32
	)
	if visited["min"] {
		min32, err = validatePositiveInt32Flag("min", *minReplicas)
		if err != nil {
			return err
		}
	}
	if visited["max"] {
		max32, err = validatePositiveInt32Flag("max", *maxReplicas)
		if err != nil {
			return err
		}
	}
	if visited["min"] && visited["max"] && max32 < min32 {
		return fmt.Errorf("invalid -max %d (must be >= -min %d)", max32, min32)
	}
	if visited["cpu"] {
		cpu32, err = validateNonNegInt32Flag("cpu", *cpuPct)
		if err != nil {
			return err
		}
		if cpu32 > domain.MaxHPATargetPercent {
			return fmt.Errorf("hpa.target_cpu_percent %d out of range [0, %d]", cpu32, domain.MaxHPATargetPercent)
		}
	}
	if visited["mem"] {
		mem32, err = validateNonNegInt32Flag("mem", *memPct)
		if err != nil {
			return err
		}
		if mem32 > domain.MaxHPATargetPercent {
			return fmt.Errorf("hpa.target_mem_percent %d out of range [0, %d]", mem32, domain.MaxHPATargetPercent)
		}
	}
	if visited["up-cooldown"] {
		up32, err = validateNonNegInt32Flag("up-cooldown", *upCooldown)
		if err != nil {
			return err
		}
	}
	if visited["down-cooldown"] {
		down32, err = validateNonNegInt32Flag("down-cooldown", *downCooldown)
		if err != nil {
			return err
		}
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		getResp, err := pool.GetHPA(rpcCtx, &apiv1.GetHPAReq{Namespace: validNS, ID: target})
		if err != nil {
			return err
		}
		merged := domain.CloneHPARecord(getResp.HPA)
		if visited["min"] {
			merged.MinReplicas = min32
		}
		if visited["max"] {
			merged.MaxReplicas = max32
		}
		if visited["cpu"] {
			merged.TargetCPUPercent = cpu32
		}
		if visited["mem"] {
			merged.TargetMemPercent = mem32
		}
		if visited["up-cooldown"] {
			merged.ScaleUpCooldownSec = up32
		}
		if visited["down-cooldown"] {
			merged.ScaleDownCooldownSec = down32
		}
		if err := domain.ValidateHPARecord(merged); err != nil {
			return err
		}
		expectedVer := merged.Version
		if visited["version"] {
			expectedVer = *version
		}
		resp, err := pool.UpdateHPA(rpcCtx, &apiv1.UpdateHPAReq{
			Namespace:            validNS,
			ID:                   merged.ID,
			MinReplicas:          merged.MinReplicas,
			MaxReplicas:          merged.MaxReplicas,
			TargetCPUPercent:     merged.TargetCPUPercent,
			TargetMemPercent:     merged.TargetMemPercent,
			ScaleUpCooldownSec:   merged.ScaleUpCooldownSec,
			ScaleDownCooldownSec: merged.ScaleDownCooldownSec,
			ExpectedVersion:      expectedVer,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderHPAsTable(stdout, []domain.HPARecord{resp.HPA})
		}
		return printJSON(stdout, resp.HPA)
	})
}

func cmdHPADelete(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("hpa delete", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, validNS, format, err := parseTargetAndFormat(fs, args, &ns, output, "usage: railctl hpa delete <id|name> [-n ns] [-output json|table]", "hpa")
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.DeleteHPA(rpcCtx, &apiv1.DeleteHPAReq{Namespace: validNS, ID: target})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderHPAsTable(stdout, []domain.HPARecord{resp.HPA})
		}
		return printJSON(stdout, resp.HPA)
	})
}

// --- DaemonSet ---

func cmdDaemonSet(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		fmt.Fprintln(stderr, dsUsage)
		return errors.New("missing ds subcommand")
	}
	sub, subArgs := args[0], args[1:]
	switch sub {
	case "-h", "--help", "-help":
		fmt.Fprintln(stderr, dsUsage)
		return flag.ErrHelp
	case "create":
		return cmdDaemonSetCreate(ctx, dial, subArgs, stdout, stderr)
	case "get":
		return cmdDaemonSetGet(ctx, dial, subArgs, stdout, stderr)
	case "list":
		return cmdDaemonSetList(ctx, dial, subArgs, stdout, stderr)
	case "update":
		return cmdDaemonSetUpdate(ctx, dial, subArgs, stdout, stderr)
	case "delete":
		return cmdDaemonSetDelete(ctx, dial, subArgs, stdout, stderr)
	default:
		fmt.Fprintln(stderr, dsUsage)
		return fmt.Errorf("unknown ds subcommand %q", sub)
	}
}

func cmdDaemonSetCreate(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	const usage = "usage: railctl ds create [-n ns] -name <ds> -image <img> [container/scheduling flags] [-idempotency-key key] [-output json|table]"
	fs := flag.NewFlagSet("ds create", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		ns        string
		specFlags containerSpecFlags
		sched     schedulingFlags
	)
	registerNamespaceFlag(fs, &ns)
	name := fs.String("name", "", "DaemonSet 名称（必填，DNS-1123）")
	idempotencyKey := fs.String("idempotency-key", "", "请求幂等键（未传自动生成 UUIDv4）")
	output := fs.String("output", "json", "输出格式: json 或 table")
	specFlags.register(fs, "", 0)
	sched.register(fs, false)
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
	validNS, err := validateOptionalNamespace(ns)
	if err != nil {
		return err
	}
	if strings.TrimSpace(*name) == "" {
		return errors.New("-name is required")
	}
	idemKey := strings.TrimSpace(*idempotencyKey)
	if err := validateCLIIdempotencyKey(idemKey); err != nil {
		return err
	}
	tmpl, err := specFlags.build(fs, true)
	if err != nil {
		return err
	}
	if err := sched.applyToSpec(&tmpl); err != nil {
		return err
	}
	if err := domain.ValidateDaemonSetRecord(domain.DaemonSetRecord{
		Namespace: validNS,
		Name:      *name,
		Template:  tmpl,
	}); err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		resolvedKey, err := resolveIdempotencyKeyForRPC(idemKey)
		if err != nil {
			return err
		}
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.CreateDaemonSet(rpcCtx, &apiv1.CreateDaemonSetReq{
			IdempotencyKey: resolvedKey,
			Namespace:      validNS,
			Name:           *name,
			Template:       tmpl,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderDaemonSetsTable(stdout, []domain.DaemonSetRecord{resp.DaemonSet})
		}
		return printJSON(stdout, resp.DaemonSet)
	})
}

func cmdDaemonSetGet(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("ds get", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, validNS, format, err := parseTargetAndFormat(fs, args, &ns, output, "usage: railctl ds get <id|name> [-n ns] [-output json|table]", "daemonset")
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.GetDaemonSet(rpcCtx, &apiv1.GetDaemonSetReq{Namespace: validNS, ID: target})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderDaemonSetsTable(stdout, []domain.DaemonSetRecord{resp.DaemonSet})
		}
		return printJSON(stdout, resp.DaemonSet)
	})
}

func cmdDaemonSetList(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("ds list", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	output := fs.String("output", "json", "输出格式: json 或 table")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("usage: railctl ds list [-n ns] [-output json|table]")
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	validNS, err := validateOptionalNamespace(ns)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.ListDaemonSets(rpcCtx, &apiv1.ListDaemonSetsReq{Namespace: validNS})
		if err != nil {
			return err
		}
		items := resp.DaemonSets
		if items == nil {
			items = []domain.DaemonSetRecord{}
		}
		if format == "table" {
			return renderDaemonSetsTable(stdout, items)
		}
		return printJSON(stdout, items)
	})
}

func cmdDaemonSetUpdate(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	const usage = "usage: railctl ds update <id|name> [-n ns] [container/scheduling flags] [-version V] [-output json|table]"
	fs := flag.NewFlagSet("ds update", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		ns        string
		specFlags containerSpecFlags
		sched     schedulingFlags
	)
	registerNamespaceFlag(fs, &ns)
	version := fs.Uint64("version", 0, "可选 CAS 期望版本号（>0；省略时自动读取当前版本）")
	output := fs.String("output", "json", "输出格式: json 或 table")
	specFlags.register(fs, "", 0)
	sched.register(fs, true)
	target, validNS, format, err := parseTargetAndFormat(fs, args, &ns, output, usage, "daemonset")
	if err != nil {
		return err
	}
	visited := collectVisitedFlags(fs)
	if !anyContainerSpecFlagVisited(visited) && !sched.anyVisited(visited) {
		return errors.New("at least one template or scheduling flag is required for 'ds update'")
	}
	if err := validateOptionalVersionFlag(visited, *version); err != nil {
		return err
	}
	patch, err := specFlags.parsePatch(visited)
	if err != nil {
		return err
	}
	schedPatch, err := sched.parsePatch(visited)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		getResp, err := pool.GetDaemonSet(rpcCtx, &apiv1.GetDaemonSetReq{Namespace: validNS, ID: target})
		if err != nil {
			return err
		}
		merged := domain.CloneDaemonSetRecord(getResp.DaemonSet)
		if err := patch.apply(&merged.Template); err != nil {
			return err
		}
		schedPatch.apply(&merged.Template)
		if err := domain.ValidateDaemonSetRecord(merged); err != nil {
			return err
		}
		expectedVer := merged.Version
		if visited["version"] {
			expectedVer = *version
		}
		resp, err := pool.UpdateDaemonSet(rpcCtx, &apiv1.UpdateDaemonSetReq{
			Namespace:       validNS,
			ID:              merged.ID,
			Template:        merged.Template,
			ExpectedVersion: expectedVer,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderDaemonSetsTable(stdout, []domain.DaemonSetRecord{resp.DaemonSet})
		}
		return printJSON(stdout, resp.DaemonSet)
	})
}

func cmdDaemonSetDelete(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("ds delete", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, validNS, format, err := parseTargetAndFormat(fs, args, &ns, output, "usage: railctl ds delete <id|name> [-n ns] [-output json|table]", "daemonset")
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.DeleteDaemonSet(rpcCtx, &apiv1.DeleteDaemonSetReq{Namespace: validNS, ID: target})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderDaemonSetsTable(stdout, []domain.DaemonSetRecord{resp.DaemonSet})
		}
		return printJSON(stdout, resp.DaemonSet)
	})
}

// --- Job ---

func cmdJob(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		fmt.Fprintln(stderr, jobUsage)
		return errors.New("missing job subcommand")
	}
	sub, subArgs := args[0], args[1:]
	switch sub {
	case "-h", "--help", "-help":
		fmt.Fprintln(stderr, jobUsage)
		return flag.ErrHelp
	case "create":
		return cmdJobCreate(ctx, dial, subArgs, stdout, stderr)
	case "get":
		return cmdJobGet(ctx, dial, subArgs, stdout, stderr)
	case "list":
		return cmdJobList(ctx, dial, subArgs, stdout, stderr)
	case "delete":
		return cmdJobDelete(ctx, dial, subArgs, stdout, stderr)
	default:
		fmt.Fprintln(stderr, jobUsage)
		return fmt.Errorf("unknown job subcommand %q", sub)
	}
}

func cmdJobCreate(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	const usage = "usage: railctl job create [-n ns] -name <job> -image <img> [-completions N] [-parallelism N] [-backoff-limit N] [-restart-policy Never|OnFailure] [container/scheduling flags] [-idempotency-key key] [-output json|table]"
	fs := flag.NewFlagSet("job create", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		ns        string
		specFlags containerSpecFlags
		sched     schedulingFlags
	)
	registerNamespaceFlag(fs, &ns)
	name := fs.String("name", "", "Job 名称（必填，DNS-1123）")
	completions := fs.Int("completions", 1, "期望成功完成次数（>=1）")
	parallelism := fs.Int("parallelism", 1, "最大并发副本数（>=1）")
	backoffLimit := fs.Int("backoff-limit", int(domain.DefaultJobBackoffLimit), "失败重试上限（>=0；显式 0 表示不重试）")
	restartPolicyAlias := fs.String("restart-policy", "", "重启策略（仅允许 Never 或 OnFailure，禁止 Always；与 -restart 互斥）")
	idempotencyKey := fs.String("idempotency-key", "", "请求幂等键（未传自动生成 UUIDv4）")
	output := fs.String("output", "json", "输出格式: json 或 table")
	specFlags.register(fs, string(domain.RestartNever), 0)
	sched.register(fs, false)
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
	validNS, err := validateOptionalNamespace(ns)
	if err != nil {
		return err
	}
	if strings.TrimSpace(*name) == "" {
		return errors.New("-name is required")
	}
	idemKey := strings.TrimSpace(*idempotencyKey)
	if err := validateCLIIdempotencyKey(idemKey); err != nil {
		return err
	}
	visited := collectVisitedFlags(fs)
	if err := applyRestartPolicyAlias(visited, &specFlags, *restartPolicyAlias); err != nil {
		return err
	}
	comp32, err := validatePositiveInt32Flag("completions", *completions)
	if err != nil {
		return err
	}
	para32, err := validatePositiveInt32Flag("parallelism", *parallelism)
	if err != nil {
		return err
	}
	var backoffPtr *int32
	var backoffVal int32
	if visited["backoff-limit"] {
		backoffVal, err = validateNonNegInt32Flag("backoff-limit", *backoffLimit)
		if err != nil {
			return err
		}
		backoffPtr = &backoffVal
	}
	tmpl, err := specFlags.build(fs, false)
	if err != nil {
		return err
	}
	if err := rejectJobRestartAlways(tmpl.RestartPolicy); err != nil {
		return err
	}
	if err := sched.applyToSpec(&tmpl); err != nil {
		return err
	}
	if err := domain.ValidateJobRecord(domain.JobRecord{
		Namespace:    validNS,
		Name:         *name,
		Completions:  comp32,
		Parallelism:  para32,
		BackoffLimit: backoffVal,
		Template:     tmpl,
	}); err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		resolvedKey, err := resolveIdempotencyKeyForRPC(idemKey)
		if err != nil {
			return err
		}
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.CreateJob(rpcCtx, &apiv1.CreateJobReq{
			IdempotencyKey: resolvedKey,
			Namespace:      validNS,
			Name:           *name,
			Completions:    comp32,
			Parallelism:    para32,
			BackoffLimit:   backoffPtr,
			Template:       tmpl,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderJobsTable(stdout, []domain.JobRecord{resp.Job})
		}
		return printJSON(stdout, resp.Job)
	})
}

func cmdJobGet(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("job get", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, validNS, format, err := parseTargetAndFormat(fs, args, &ns, output, "usage: railctl job get <id|name> [-n ns] [-output json|table]", "job")
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.GetJob(rpcCtx, &apiv1.GetJobReq{Namespace: validNS, ID: target})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderJobsTable(stdout, []domain.JobRecord{resp.Job})
		}
		return printJSON(stdout, resp.Job)
	})
}

func cmdJobList(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("job list", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	cronJobID := fs.String("cronjob", "", "按所属 CronJob ID 过滤")
	output := fs.String("output", "json", "输出格式: json 或 table")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("usage: railctl job list [-n ns] [-cronjob cj-id] [-output json|table]")
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	validNS, err := validateOptionalNamespace(ns)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.ListJobs(rpcCtx, &apiv1.ListJobsReq{
			Namespace: validNS,
			CronJobID: strings.TrimSpace(*cronJobID),
		})
		if err != nil {
			return err
		}
		items := resp.Jobs
		if items == nil {
			items = []domain.JobRecord{}
		}
		if format == "table" {
			return renderJobsTable(stdout, items)
		}
		return printJSON(stdout, items)
	})
}

func cmdJobDelete(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("job delete", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, validNS, format, err := parseTargetAndFormat(fs, args, &ns, output, "usage: railctl job delete <id|name> [-n ns] [-output json|table]", "job")
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.DeleteJob(rpcCtx, &apiv1.DeleteJobReq{Namespace: validNS, ID: target})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderJobsTable(stdout, []domain.JobRecord{resp.Job})
		}
		return printJSON(stdout, resp.Job)
	})
}

// --- CronJob ---

func cmdCronJob(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		fmt.Fprintln(stderr, cronJobUsage)
		return errors.New("missing cronjob subcommand")
	}
	sub, subArgs := args[0], args[1:]
	switch sub {
	case "-h", "--help", "-help":
		fmt.Fprintln(stderr, cronJobUsage)
		return flag.ErrHelp
	case "create":
		return cmdCronJobCreate(ctx, dial, subArgs, stdout, stderr)
	case "get":
		return cmdCronJobGet(ctx, dial, subArgs, stdout, stderr)
	case "list":
		return cmdCronJobList(ctx, dial, subArgs, stdout, stderr)
	case "update":
		return cmdCronJobUpdate(ctx, dial, subArgs, stdout, stderr)
	case "suspend":
		return cmdCronJobSetSuspend(ctx, dial, subArgs, true, stdout, stderr)
	case "resume":
		return cmdCronJobSetSuspend(ctx, dial, subArgs, false, stdout, stderr)
	case "trigger":
		return cmdCronJobTrigger(ctx, dial, subArgs, stdout, stderr)
	case "delete":
		return cmdCronJobDelete(ctx, dial, subArgs, stdout, stderr)
	default:
		fmt.Fprintln(stderr, cronJobUsage)
		return fmt.Errorf("unknown cronjob subcommand %q", sub)
	}
}

func cmdCronJobCreate(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	const usage = "usage: railctl cronjob create [-n ns] -name <cj> -schedule <expr> [-concurrency Allow|Forbid|Replace] [-suspend] [-completions N] [-parallelism N] [-backoff-limit N] [-restart-policy Never|OnFailure] -image <img> [container/scheduling flags] [-idempotency-key key] [-output json|table]"
	fs := flag.NewFlagSet("cronjob create", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		ns        string
		specFlags containerSpecFlags
		sched     schedulingFlags
	)
	registerNamespaceFlag(fs, &ns)
	name := fs.String("name", "", "CronJob 名称（必填，DNS-1123）")
	schedule := fs.String("schedule", "", "5 段 UTC Cron 表达式或 @hourly/@daily/@weekly/@monthly 别名（必填）")
	concurrency := fs.String("concurrency", string(domain.ConcurrencyAllow), "并发策略: Allow、Forbid 或 Replace")
	suspend := fs.Bool("suspend", false, "创建时是否直接置为暂停状态")
	completions := fs.Int("completions", 1, "子 Job 期望完成次数（>=1）")
	parallelism := fs.Int("parallelism", 1, "子 Job 最大并发数（>=1）")
	backoffLimit := fs.Int("backoff-limit", int(domain.DefaultJobBackoffLimit), "子 Job 失败重试上限（>=0）")
	restartPolicyAlias := fs.String("restart-policy", "", "子 Job 重启策略（仅允许 Never 或 OnFailure，禁止 Always；与 -restart 互斥）")
	idempotencyKey := fs.String("idempotency-key", "", "请求幂等键（未传自动生成 UUIDv4）")
	output := fs.String("output", "json", "输出格式: json 或 table")
	specFlags.register(fs, string(domain.RestartNever), 0)
	sched.register(fs, false)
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
	validNS, err := validateOptionalNamespace(ns)
	if err != nil {
		return err
	}
	if strings.TrimSpace(*name) == "" {
		return errors.New("-name is required")
	}
	if strings.TrimSpace(*schedule) == "" {
		return errors.New("-schedule is required")
	}
	// 拨号前即调用 domain.ParseCronSchedule，提供即时的表达式语法与日历可达性反馈。
	if _, err := domain.ParseCronSchedule(*schedule); err != nil {
		return fmt.Errorf("invalid -schedule: %w", err)
	}
	idemKey := strings.TrimSpace(*idempotencyKey)
	if err := validateCLIIdempotencyKey(idemKey); err != nil {
		return err
	}
	visited := collectVisitedFlags(fs)
	if err := applyRestartPolicyAlias(visited, &specFlags, *restartPolicyAlias); err != nil {
		return err
	}
	comp32, err := validatePositiveInt32Flag("completions", *completions)
	if err != nil {
		return err
	}
	para32, err := validatePositiveInt32Flag("parallelism", *parallelism)
	if err != nil {
		return err
	}
	backoff32 := domain.DefaultJobBackoffLimit
	if visited["backoff-limit"] {
		backoff32, err = validateNonNegInt32Flag("backoff-limit", *backoffLimit)
		if err != nil {
			return err
		}
	}
	tmpl, err := specFlags.build(fs, false)
	if err != nil {
		return err
	}
	if err := rejectJobRestartAlways(tmpl.RestartPolicy); err != nil {
		return err
	}
	if err := sched.applyToSpec(&tmpl); err != nil {
		return err
	}
	jobTpl := domain.JobSpec{
		Completions:  comp32,
		Parallelism:  para32,
		BackoffLimit: backoff32,
		Template:     tmpl,
	}
	policy := domain.ConcurrencyPolicy(*concurrency)
	if err := domain.ValidateCronJobRecord(domain.CronJobRecord{
		Namespace:         validNS,
		Name:              *name,
		Schedule:          *schedule,
		ConcurrencyPolicy: policy,
		Suspend:           *suspend,
		JobTemplate:       jobTpl,
	}); err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		resolvedKey, err := resolveIdempotencyKeyForRPC(idemKey)
		if err != nil {
			return err
		}
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.CreateCronJob(rpcCtx, &apiv1.CreateCronJobReq{
			IdempotencyKey:    resolvedKey,
			Namespace:         validNS,
			Name:              *name,
			Schedule:          strings.TrimSpace(*schedule),
			ConcurrencyPolicy: policy,
			Suspend:           *suspend,
			JobTemplate:       jobTpl,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderCronJobsTable(stdout, []domain.CronJobRecord{resp.CronJob})
		}
		return printJSON(stdout, resp.CronJob)
	})
}

func cmdCronJobGet(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("cronjob get", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, validNS, format, err := parseTargetAndFormat(fs, args, &ns, output, "usage: railctl cronjob get <id|name> [-n ns] [-output json|table]", "cronjob")
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.GetCronJob(rpcCtx, &apiv1.GetCronJobReq{Namespace: validNS, ID: target})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderCronJobsTable(stdout, []domain.CronJobRecord{resp.CronJob})
		}
		return printJSON(stdout, resp.CronJob)
	})
}

func cmdCronJobList(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("cronjob list", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	output := fs.String("output", "json", "输出格式: json 或 table")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("usage: railctl cronjob list [-n ns] [-output json|table]")
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	validNS, err := validateOptionalNamespace(ns)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.ListCronJobs(rpcCtx, &apiv1.ListCronJobsReq{Namespace: validNS})
		if err != nil {
			return err
		}
		items := resp.CronJobs
		if items == nil {
			items = []domain.CronJobRecord{}
		}
		if format == "table" {
			return renderCronJobsTable(stdout, items)
		}
		return printJSON(stdout, items)
	})
}

func cmdCronJobUpdate(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	const usage = "usage: railctl cronjob update <id|name> [-n ns] [-schedule expr] [-concurrency Allow|Forbid|Replace] [-suspend=true|false] [-completions N] [-parallelism N] [-backoff-limit N] [container/scheduling flags] [-version V] [-output json|table]"
	fs := flag.NewFlagSet("cronjob update", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		ns        string
		specFlags containerSpecFlags
		sched     schedulingFlags
	)
	registerNamespaceFlag(fs, &ns)
	schedule := fs.String("schedule", "", "新的 5 段 UTC Cron 表达式")
	concurrency := fs.String("concurrency", "", "并发策略: Allow、Forbid 或 Replace")
	suspend := fs.Bool("suspend", false, "是否暂停自动调度")
	completions := fs.Int("completions", 0, "子 Job 期望完成次数（>=1）")
	parallelism := fs.Int("parallelism", 0, "子 Job 最大并发数（>=1）")
	backoffLimit := fs.Int("backoff-limit", 0, "子 Job 失败重试上限（>=0）")
	restartPolicyAlias := fs.String("restart-policy", "", "子 Job 重启策略（仅允许 Never 或 OnFailure，禁止 Always；与 -restart 互斥）")
	version := fs.Uint64("version", 0, "可选 CAS 期望版本号（>0；省略时自动读取当前版本）")
	output := fs.String("output", "json", "输出格式: json 或 table")
	specFlags.register(fs, "", 0)
	sched.register(fs, true)
	target, validNS, format, err := parseTargetAndFormat(fs, args, &ns, output, usage, "cronjob")
	if err != nil {
		return err
	}
	visited := collectVisitedFlags(fs)
	if err := applyRestartPolicyAlias(visited, &specFlags, *restartPolicyAlias); err != nil {
		return err
	}
	jobTplChanged := visited["completions"] || visited["parallelism"] || visited["backoff-limit"] ||
		anyContainerSpecFlagVisited(visited) || sched.anyVisited(visited)
	if !visited["schedule"] && !visited["concurrency"] && !visited["suspend"] && !jobTplChanged {
		return errors.New("at least one update flag is required for 'cronjob update'")
	}
	if err := validateOptionalVersionFlag(visited, *version); err != nil {
		return err
	}
	if visited["schedule"] {
		if _, err := domain.ParseCronSchedule(*schedule); err != nil {
			return fmt.Errorf("invalid -schedule: %w", err)
		}
	}
	var policy domain.ConcurrencyPolicy
	if visited["concurrency"] {
		policy = domain.ConcurrencyPolicy(*concurrency)
		if policy != domain.ConcurrencyAllow && policy != domain.ConcurrencyForbid && policy != domain.ConcurrencyReplace {
			return fmt.Errorf("cronjob.concurrency_policy %q must be Allow, Forbid, or Replace", *concurrency)
		}
	}
	var comp32, para32, backoff32 int32
	if visited["completions"] {
		comp32, err = validatePositiveInt32Flag("completions", *completions)
		if err != nil {
			return err
		}
	}
	if visited["parallelism"] {
		para32, err = validatePositiveInt32Flag("parallelism", *parallelism)
		if err != nil {
			return err
		}
	}
	if visited["backoff-limit"] {
		backoff32, err = validateNonNegInt32Flag("backoff-limit", *backoffLimit)
		if err != nil {
			return err
		}
	}
	patch, err := specFlags.parsePatch(visited)
	if err != nil {
		return err
	}
	if visited["restart"] {
		// containerSpecFlags.parsePatch 对空串 -restart 会产空策略并触发默认重置为 Never/MaxRestarts=0，
		// 此处显式 fail-closed，与 -restart-policy "" 及 create 阶段语义保持严格一致。
		if patch.policy == "" {
			return errors.New(`invalid -restart "" (supported: Never, OnFailure)`)
		}
		if err := rejectJobRestartAlways(patch.policy); err != nil {
			return err
		}
	}
	schedPatch, err := sched.parsePatch(visited)
	if err != nil {
		return err
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		getResp, err := pool.GetCronJob(rpcCtx, &apiv1.GetCronJobReq{Namespace: validNS, ID: target})
		if err != nil {
			return err
		}
		merged := domain.CloneCronJobRecord(getResp.CronJob)
		req := &apiv1.UpdateCronJobReq{
			Namespace: validNS,
			ID:        merged.ID,
		}
		if visited["schedule"] {
			merged.Schedule = strings.TrimSpace(*schedule)
			req.Schedule = merged.Schedule
		}
		if visited["concurrency"] {
			merged.ConcurrencyPolicy = policy
			req.ConcurrencyPolicy = policy
		}
		if visited["suspend"] {
			merged.Suspend = *suspend
			s := *suspend
			req.Suspend = &s
		}
		if jobTplChanged {
			if visited["completions"] {
				merged.JobTemplate.Completions = comp32
			}
			if visited["parallelism"] {
				merged.JobTemplate.Parallelism = para32
			}
			if visited["backoff-limit"] {
				merged.JobTemplate.BackoffLimit = backoff32
			}
			if err := patch.apply(&merged.JobTemplate.Template); err != nil {
				return err
			}
			schedPatch.apply(&merged.JobTemplate.Template)
			jt := domain.CloneJobSpec(merged.JobTemplate)
			req.JobTemplate = &jt
		}
		if err := domain.ValidateCronJobRecord(merged); err != nil {
			return err
		}
		req.ExpectedVersion = merged.Version
		if visited["version"] {
			req.ExpectedVersion = *version
		}
		resp, err := pool.UpdateCronJob(rpcCtx, req)
		if err != nil {
			return err
		}
		if format == "table" {
			return renderCronJobsTable(stdout, []domain.CronJobRecord{resp.CronJob})
		}
		return printJSON(stdout, resp.CronJob)
	})
}

func cmdCronJobSetSuspend(ctx context.Context, dial poolDialer, args []string, suspend bool, stdout, stderr io.Writer) error {
	action := "resume"
	if suspend {
		action = "suspend"
	}
	fs := flag.NewFlagSet("cronjob "+action, flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, validNS, format, err := parseTargetAndFormat(fs, args, &ns, output, fmt.Sprintf("usage: railctl cronjob %s <id|name> [-n ns] [-output json|table]", action), "cronjob")
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.SuspendCronJob(rpcCtx, &apiv1.SuspendCronJobReq{
			Namespace: validNS,
			ID:        target,
			Suspend:   suspend,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderCronJobsTable(stdout, []domain.CronJobRecord{resp.CronJob})
		}
		return printJSON(stdout, resp.CronJob)
	})
}

// cmdCronJobTrigger 始终向服务端传递非空幂等键（用户显式传入或本地自动生成的 UUIDv4），
// 确保 LeaderPool 在 NotLeader 重定向或 Unavailable 故障转移重试时不会重复派生子 Job。
func cmdCronJobTrigger(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("cronjob trigger", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	idempotencyKey := fs.String("idempotency-key", "", "请求幂等键（未传自动生成 UUIDv4）")
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, validNS, format, err := parseTargetAndFormat(fs, args, &ns, output, "usage: railctl cronjob trigger <id|name> [-n ns] [-idempotency-key key] [-output json|table]", "cronjob")
	if err != nil {
		return err
	}
	idemKey := strings.TrimSpace(*idempotencyKey)
	if err := validateCLIIdempotencyKey(idemKey); err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		resolvedKey, err := resolveIdempotencyKeyForRPC(idemKey)
		if err != nil {
			return err
		}
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.TriggerCronJob(rpcCtx, &apiv1.TriggerCronJobReq{
			IdempotencyKey: resolvedKey,
			Namespace:      validNS,
			ID:             target,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderJobsTable(stdout, []domain.JobRecord{resp.Job})
		}
		return printJSON(stdout, resp.Job)
	})
}

func cmdCronJobDelete(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("cronjob delete", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, validNS, format, err := parseTargetAndFormat(fs, args, &ns, output, "usage: railctl cronjob delete <id|name> [-n ns] [-output json|table]", "cronjob")
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.DeleteCronJob(rpcCtx, &apiv1.DeleteCronJobReq{Namespace: validNS, ID: target})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderCronJobsTable(stdout, []domain.CronJobRecord{resp.CronJob})
		}
		return printJSON(stdout, resp.CronJob)
	})
}

// --- StatefulSet ---

func cmdStatefulSet(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		fmt.Fprintln(stderr, stsUsage)
		return errors.New("missing sts subcommand")
	}
	sub, subArgs := args[0], args[1:]
	switch sub {
	case "-h", "--help", "-help":
		fmt.Fprintln(stderr, stsUsage)
		return flag.ErrHelp
	case "create":
		return cmdStatefulSetCreate(ctx, dial, subArgs, stdout, stderr)
	case "get":
		return cmdStatefulSetGet(ctx, dial, subArgs, stdout, stderr)
	case "list":
		return cmdStatefulSetList(ctx, dial, subArgs, stdout, stderr)
	case "update":
		return cmdStatefulSetUpdate(ctx, dial, subArgs, stdout, stderr)
	case "scale":
		return cmdStatefulSetScale(ctx, dial, subArgs, stdout, stderr)
	case "force-delete-pod":
		return cmdStatefulSetForceDeletePod(ctx, dial, subArgs, stdout, stderr)
	case "delete":
		return cmdStatefulSetDelete(ctx, dial, subArgs, stdout, stderr)
	default:
		fmt.Fprintln(stderr, stsUsage)
		return fmt.Errorf("unknown sts subcommand %q", sub)
	}
}

func cmdStatefulSetCreate(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	const usage = "usage: railctl sts create [-n ns] -name <sts> [-service <svc>] [-replicas N] [-pod-management OrderedReady|Parallel] [-volume-claim name:sizeMB:target[:ro|rw]] -image <img> [container/scheduling flags] [-idempotency-key key] [-output json|table]"
	fs := flag.NewFlagSet("sts create", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		ns           string
		specFlags    containerSpecFlags
		sched        schedulingFlags
		volumeClaims multiStringFlag
	)
	registerNamespaceFlag(fs, &ns)
	name := fs.String("name", "", "StatefulSet 名称（必填，DNS-1123）")
	serviceName := fs.String("service", "", "关联 Headless Service 名称（可选）")
	replicas := fs.Int("replicas", 1, "期望副本数（>=0）")
	podMgmt := fs.String("pod-management", string(domain.OrderedReady), "副本管理策略: OrderedReady 或 Parallel")
	fs.Var(&volumeClaims, "volume-claim", "独占持久化卷模板，格式 name:sizeMB:target[:ro|rw]（可重复传入）")
	idempotencyKey := fs.String("idempotency-key", "", "请求幂等键（未传自动生成 UUIDv4）")
	output := fs.String("output", "json", "输出格式: json 或 table")
	specFlags.register(fs, "", 0)
	sched.register(fs, false)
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
	validNS, err := validateOptionalNamespace(ns)
	if err != nil {
		return err
	}
	if strings.TrimSpace(*name) == "" {
		return errors.New("-name is required")
	}
	idemKey := strings.TrimSpace(*idempotencyKey)
	if err := validateCLIIdempotencyKey(idemKey); err != nil {
		return err
	}
	replicas32, err := validateNonNegInt32Flag("replicas", *replicas)
	if err != nil {
		return err
	}
	vcts, err := parseVolumeClaimFlags(volumeClaims)
	if err != nil {
		return err
	}
	tmpl, err := specFlags.build(fs, true)
	if err != nil {
		return err
	}
	if err := sched.applyToSpec(&tmpl); err != nil {
		return err
	}
	policy := domain.PodManagementPolicy(*podMgmt)
	if err := domain.ValidateStatefulSetRecord(domain.StatefulSetRecord{
		Namespace:            validNS,
		Name:                 *name,
		ServiceName:          *serviceName,
		Replicas:             replicas32,
		PodManagementPolicy:  policy,
		Template:             tmpl,
		VolumeClaimTemplates: vcts,
	}); err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		resolvedKey, err := resolveIdempotencyKeyForRPC(idemKey)
		if err != nil {
			return err
		}
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.CreateStatefulSet(rpcCtx, &apiv1.CreateStatefulSetReq{
			IdempotencyKey:       resolvedKey,
			Namespace:            validNS,
			Name:                 *name,
			ServiceName:          *serviceName,
			Replicas:             replicas32,
			PodManagementPolicy:  policy,
			Template:             tmpl,
			VolumeClaimTemplates: vcts,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderStatefulSetsTable(stdout, []domain.StatefulSetRecord{resp.StatefulSet})
		}
		return printJSON(stdout, resp.StatefulSet)
	})
}

func cmdStatefulSetGet(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("sts get", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, validNS, format, err := parseTargetAndFormat(fs, args, &ns, output, "usage: railctl sts get <id|name> [-n ns] [-output json|table]", "statefulset")
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.GetStatefulSet(rpcCtx, &apiv1.GetStatefulSetReq{Namespace: validNS, ID: target})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderStatefulSetsTable(stdout, []domain.StatefulSetRecord{resp.StatefulSet})
		}
		return printJSON(stdout, resp.StatefulSet)
	})
}

func cmdStatefulSetList(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("sts list", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	output := fs.String("output", "json", "输出格式: json 或 table")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("usage: railctl sts list [-n ns] [-output json|table]")
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	validNS, err := validateOptionalNamespace(ns)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.ListStatefulSets(rpcCtx, &apiv1.ListStatefulSetsReq{Namespace: validNS})
		if err != nil {
			return err
		}
		items := resp.StatefulSets
		if items == nil {
			items = []domain.StatefulSetRecord{}
		}
		if format == "table" {
			return renderStatefulSetsTable(stdout, items)
		}
		return printJSON(stdout, items)
	})
}

func cmdStatefulSetUpdate(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	const usage = "usage: railctl sts update <id|name> [-n ns] [-replicas N] [-pod-management OrderedReady|Parallel] [container/scheduling flags] [-version V] [-output json|table]"
	fs := flag.NewFlagSet("sts update", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		ns        string
		specFlags containerSpecFlags
		sched     schedulingFlags
	)
	registerNamespaceFlag(fs, &ns)
	replicas := fs.Int("replicas", 0, "期望副本数（>=0）")
	podMgmt := fs.String("pod-management", "", "副本管理策略: OrderedReady 或 Parallel")
	version := fs.Uint64("version", 0, "可选 CAS 期望版本号（>0；省略时自动读取当前版本）")
	output := fs.String("output", "json", "输出格式: json 或 table")
	specFlags.register(fs, "", 0)
	sched.register(fs, true)
	target, validNS, format, err := parseTargetAndFormat(fs, args, &ns, output, usage, "statefulset")
	if err != nil {
		return err
	}
	visited := collectVisitedFlags(fs)
	tmplChanged := anyContainerSpecFlagVisited(visited) || sched.anyVisited(visited)
	if !visited["replicas"] && !visited["pod-management"] && !tmplChanged {
		return errors.New("at least one update flag is required for 'sts update'")
	}
	if err := validateOptionalVersionFlag(visited, *version); err != nil {
		return err
	}
	var replicas32 int32
	if visited["replicas"] {
		replicas32, err = validateNonNegInt32Flag("replicas", *replicas)
		if err != nil {
			return err
		}
	}
	var policy domain.PodManagementPolicy
	if visited["pod-management"] {
		policy = domain.PodManagementPolicy(*podMgmt)
		if policy != domain.OrderedReady && policy != domain.Parallel {
			return fmt.Errorf("statefulset.pod_management_policy %q must be OrderedReady or Parallel", *podMgmt)
		}
	}
	patch, err := specFlags.parsePatch(visited)
	if err != nil {
		return err
	}
	schedPatch, err := sched.parsePatch(visited)
	if err != nil {
		return err
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		getResp, err := pool.GetStatefulSet(rpcCtx, &apiv1.GetStatefulSetReq{Namespace: validNS, ID: target})
		if err != nil {
			return err
		}
		merged := domain.CloneStatefulSetRecord(getResp.StatefulSet)
		req := &apiv1.UpdateStatefulSetReq{
			Namespace: validNS,
			ID:        merged.ID,
		}
		if visited["replicas"] {
			merged.Replicas = replicas32
			r := replicas32
			req.Replicas = &r
		}
		if visited["pod-management"] {
			merged.PodManagementPolicy = policy
			req.PodManagementPolicy = policy
		}
		if tmplChanged {
			if err := patch.apply(&merged.Template); err != nil {
				return err
			}
			schedPatch.apply(&merged.Template)
			tplCopy := merged.Template
			req.Template = &tplCopy
		}
		if err := domain.ValidateStatefulSetRecord(merged); err != nil {
			return err
		}
		req.ExpectedVersion = merged.Version
		if visited["version"] {
			req.ExpectedVersion = *version
		}
		resp, err := pool.UpdateStatefulSet(rpcCtx, req)
		if err != nil {
			return err
		}
		if format == "table" {
			return renderStatefulSetsTable(stdout, []domain.StatefulSetRecord{resp.StatefulSet})
		}
		return printJSON(stdout, resp.StatefulSet)
	})
}

func cmdStatefulSetScale(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	const usage = "usage: railctl sts scale -id <id|name> [-n ns] -replicas <N> [-output json|table]"
	fs := flag.NewFlagSet("sts scale", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	idFlag := fs.String("id", "", "StatefulSet ID 或名称（必填）")
	replicas := fs.Int("replicas", -1, "目标期望副本数（必填，>=0）")
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, err := parseIDFlagOrPositional(fs, idFlag, args, usage)
	if err != nil {
		return err
	}
	visited := collectVisitedFlags(fs)
	if !visited["replicas"] {
		return errors.New("-replicas is required for 'sts scale'")
	}
	replicas32, err := validateNonNegInt32Flag("replicas", *replicas)
	if err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	validNS, err := validateOptionalNamespace(ns)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.ScaleStatefulSet(rpcCtx, &apiv1.ScaleStatefulSetReq{
			Namespace: validNS,
			ID:        target,
			Replicas:  replicas32,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderStatefulSetsTable(stdout, []domain.StatefulSetRecord{resp.StatefulSet})
		}
		return printJSON(stdout, resp.StatefulSet)
	})
}

// cmdStatefulSetForceDeletePod 显式强制终结失联节点上的有状态副本槽位；
// LeaderPool.ForceDeleteStatefulSetPod 仅允许 NotLeader 重定向，禁止在 Unavailable 下自动重试。
func cmdStatefulSetForceDeletePod(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	const usage = "usage: railctl sts force-delete-pod -id <id|name> [-n ns] -ordinal <N> [-output json|table]"
	fs := flag.NewFlagSet("sts force-delete-pod", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	idFlag := fs.String("id", "", "StatefulSet ID 或名称（必填）")
	ordinal := fs.Int("ordinal", -1, "目标副本序号（必填，>=0）")
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, err := parseIDFlagOrPositional(fs, idFlag, args, usage)
	if err != nil {
		return err
	}
	visited := collectVisitedFlags(fs)
	if !visited["ordinal"] {
		return errors.New("-ordinal is required for 'sts force-delete-pod'")
	}
	ordinal32, err := validateNonNegInt32Flag("ordinal", *ordinal)
	if err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	validNS, err := validateOptionalNamespace(ns)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.ForceDeleteStatefulSetPod(rpcCtx, &apiv1.ForceDeleteStatefulSetPodReq{
			Namespace: validNS,
			ID:        target,
			Ordinal:   ordinal32,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderContainersTable(stdout, []domain.ContainerRecord{resp.Container})
		}
		return printJSON(stdout, resp.Container)
	})
}

func cmdStatefulSetDelete(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("sts delete", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, validNS, format, err := parseTargetAndFormat(fs, args, &ns, output, "usage: railctl sts delete <id|name> [-n ns] [-output json|table]", "statefulset")
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.DeleteStatefulSet(rpcCtx, &apiv1.DeleteStatefulSetReq{Namespace: validNS, ID: target})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderStatefulSetsTable(stdout, []domain.StatefulSetRecord{resp.StatefulSet})
		}
		return printJSON(stdout, resp.StatefulSet)
	})
}

// --- Table Renderers ---

func workloadState(deleting bool) string {
	if deleting {
		return "Deleting"
	}
	return "Active"
}

func formatHPATargetMetric(cur, tgt int32) string {
	if tgt <= 0 {
		return "-"
	}
	return fmt.Sprintf("%d%%/%d%%", cur, tgt)
}

func renderHPAsTable(w io.Writer, items []domain.HPARecord) error {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tNAMESPACE\tNAME\tTARGET\tMIN/MAX\tREPLICAS\tCPU\tMEM\tCOOLDOWN\tSTATE\tVERSION")
	for _, h := range items {
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%d/%d\t%d/%d\t%s\t%s\t%ds/%ds\t%s\t%d\n",
			h.ID,
			domain.NormalizeNamespace(h.Namespace),
			h.Name,
			h.TargetDeployment,
			h.MinReplicas, h.MaxReplicas,
			h.CurrentReplicas, h.DesiredReplicas,
			formatHPATargetMetric(h.CurrentCPUPercent, h.TargetCPUPercent),
			formatHPATargetMetric(h.CurrentMemPercent, h.TargetMemPercent),
			h.ScaleUpCooldownSec, h.ScaleDownCooldownSec,
			workloadState(h.Deleting),
			h.Version,
		)
	}
	return tw.Flush()
}

func renderDaemonSetsTable(w io.Writer, items []domain.DaemonSetRecord) error {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tNAMESPACE\tNAME\tDESIRED\tCURRENT\tREADY\tREV\tSTATE\tVERSION\tIMAGE")
	for _, ds := range items {
		image := ds.Template.Image
		if image == "" {
			image = "-"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%d\t%d\t%d\t%s\t%d\t%s\n",
			ds.ID,
			domain.NormalizeNamespace(ds.Namespace),
			ds.Name,
			ds.DesiredNumberScheduled,
			ds.CurrentNumberScheduled,
			ds.NumberReady,
			ds.Revision,
			workloadState(ds.Deleting),
			ds.Version,
			image,
		)
	}
	return tw.Flush()
}

func renderJobsTable(w io.Writer, items []domain.JobRecord) error {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tNAMESPACE\tNAME\tCRONJOB\tCOMPLETIONS\tACTIVE\tSUCCEEDED\tFAILED\tSTATUS\tVERSION\tIMAGE")
	for _, j := range items {
		cj := j.CronJobID
		if cj == "" {
			cj = "-"
		}
		statusText := "Pending"
		switch {
		case j.Deleting:
			statusText = "Deleting"
		case j.Completed:
			if j.CompletionReason != "" {
				statusText = j.CompletionReason
			} else {
				statusText = "Complete"
			}
		case j.Active > 0:
			statusText = "Running"
		}
		image := j.Template.Image
		if image == "" {
			image = "-"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%d/%d\t%d\t%d\t%d\t%s\t%d\t%s\n",
			j.ID,
			domain.NormalizeNamespace(j.Namespace),
			j.Name,
			cj,
			j.Succeeded, j.Completions,
			j.Active,
			j.Succeeded,
			j.Failed,
			statusText,
			j.Version,
			image,
		)
	}
	return tw.Flush()
}

func renderCronJobsTable(w io.Writer, items []domain.CronJobRecord) error {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tNAMESPACE\tNAME\tSCHEDULE\tCONCURRENCY\tSUSPEND\tACTIVE\tLAST_SCHEDULE\tSTATE\tVERSION")
	for _, cj := range items {
		policy := cj.ConcurrencyPolicy
		if policy == "" {
			policy = domain.ConcurrencyAllow
		}
		lastSched := "-"
		if cj.LastScheduleTime != nil && !cj.LastScheduleTime.IsZero() {
			lastSched = cj.LastScheduleTime.UTC().Format(time.RFC3339)
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%t\t%d\t%s\t%s\t%d\n",
			cj.ID,
			domain.NormalizeNamespace(cj.Namespace),
			cj.Name,
			cj.Schedule,
			policy,
			cj.Suspend,
			len(cj.ActiveJobIDs),
			lastSched,
			workloadState(cj.Deleting),
			cj.Version,
		)
	}
	return tw.Flush()
}

func renderStatefulSetsTable(w io.Writer, items []domain.StatefulSetRecord) error {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tNAMESPACE\tNAME\tSERVICE\tREADY/DESIRED\tCURRENT\tPOLICY\tREV\tSTATE\tVERSION\tIMAGE")
	for _, sts := range items {
		svc := sts.ServiceName
		if svc == "" {
			svc = "-"
		}
		policy := sts.PodManagementPolicy
		if policy == "" {
			policy = domain.OrderedReady
		}
		image := sts.Template.Image
		if image == "" {
			image = "-"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%d/%d\t%d\t%s\t%d\t%s\t%d\t%s\n",
			sts.ID,
			domain.NormalizeNamespace(sts.Namespace),
			sts.Name,
			svc,
			sts.ReadyReplicas, sts.Replicas,
			sts.CurrentReplicas,
			policy,
			sts.Revision,
			workloadState(sts.Deleting),
			sts.Version,
			image,
		)
	}
	return tw.Flush()
}
