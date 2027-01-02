package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

const deployUsage = `用法: railctl deploy <subcommand> [flags/args]
子命令: create, get, list, update, scale, pause, resume, history, rollback, delete`

// cmdTaint 执行节点污点原子增删（railctl taint [-output json|table] <node-id> <expr>...）。
// 兼容将 -output 置于节点参数之前或污点表达式之后两种调用习惯。
func cmdTaint(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	const usage = "usage: railctl taint [-output json|table] <node-id> <key[=val]:Effect|key[:Effect]->..."
	fs := flag.NewFlagSet("taint", flag.ContinueOnError)
	fs.SetOutput(stderr)
	output := fs.String("output", "json", "输出格式: json 或 table")
	if len(args) == 0 {
		return errors.New(usage)
	}

	var (
		nodeID string
		exprs  []string
	)
	if strings.HasPrefix(args[0], "-") {
		if err := fs.Parse(args); err != nil {
			return err
		}
		rest := fs.Args()
		if len(rest) < 2 {
			return errors.New(usage)
		}
		nodeID = rest[0]
		exprs = rest[1:]
	} else {
		nodeID = args[0]
		for i := 1; i < len(args); i++ {
			tok := args[i]
			switch {
			case tok == "-h" || tok == "--help" || tok == "-help":
				return fs.Parse([]string{"-h"})
			case tok == "-output" || tok == "--output":
				if i+1 >= len(args) {
					return errors.New("flag needs an argument: -output")
				}
				*output = args[i+1]
				i++
			case strings.HasPrefix(tok, "-output="):
				*output = strings.TrimPrefix(tok, "-output=")
			case strings.HasPrefix(tok, "--output="):
				*output = strings.TrimPrefix(tok, "--output=")
			default:
				exprs = append(exprs, tok)
			}
		}
		if len(exprs) == 0 {
			return errors.New(usage)
		}
	}

	// 节点 ID 为空或纯空白时在拨号前立即失败，覆盖 flag 前置与后置两种参数写法。
	if strings.TrimSpace(nodeID) == "" {
		return errors.New("node id must not be empty")
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	upserts, removes, err := parseTaintExprs(exprs)
	if err != nil {
		return err
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.SetNodeTaints(rpcCtx, &apiv1.SetNodeTaintsReq{
			NodeID: nodeID,
			Upsert: upserts,
			Remove: removes,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderNodeTaintsTable(stdout, resp.Node)
		}
		return printJSON(stdout, resp.Node)
	})
}

func cmdDeploy(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		fmt.Fprintln(stderr, deployUsage)
		return errors.New("missing deploy subcommand")
	}
	sub := args[0]
	subArgs := args[1:]
	switch sub {
	case "-h", "--help", "-help":
		fmt.Fprintln(stderr, deployUsage)
		return flag.ErrHelp
	case "create":
		return cmdDeployCreate(ctx, dial, subArgs, stdout, stderr)
	case "get":
		return cmdDeployGet(ctx, dial, subArgs, stdout, stderr)
	case "list":
		return cmdDeployList(ctx, dial, subArgs, stdout, stderr)
	case "update":
		return cmdDeployUpdate(ctx, dial, subArgs, stdout, stderr)
	case "scale":
		return cmdDeployScale(ctx, dial, subArgs, stdout, stderr)
	case "pause":
		return cmdDeployPause(ctx, dial, subArgs, stdout, stderr)
	case "resume":
		return cmdDeployResume(ctx, dial, subArgs, stdout, stderr)
	case "history":
		return cmdDeployHistory(ctx, dial, subArgs, stdout, stderr)
	case "rollback":
		return cmdDeployRollback(ctx, dial, subArgs, stdout, stderr)
	case "delete":
		return cmdDeployDelete(ctx, dial, subArgs, stdout, stderr)
	default:
		fmt.Fprintln(stderr, deployUsage)
		return fmt.Errorf("unknown deploy subcommand %q", sub)
	}
}

func cmdDeployCreate(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("deploy create", flag.ContinueOnError)
	fs.SetOutput(stderr)
	name := fs.String("name", "", "Deployment 唯一名称（必填）")
	var ns string
	registerNamespaceFlag(fs, &ns)
	replicas := fs.Int("replicas", 1, "期望副本数（>=0）")
	strategyRaw := fs.String("strategy", string(domain.StrategyRollingUpdate), "发布策略: RollingUpdate 或 Recreate")
	maxSurge := fs.Int("max-surge", 0, "滚动升级最大激增副本数（不传由服务端按默认规则补全）")
	maxUnavailable := fs.Int("max-unavailable", 0, "滚动升级最大不可用副本数（不传由服务端按默认规则补全）")
	revLimit := fs.Int("revision-history-limit", 0, "历史修订保留上限（0 使用默认 10，非零范围 [2, 50]）")
	idempotencyKey := fs.String("idempotency-key", "", "请求幂等键（未传自动生成 UUIDv4）")
	output := fs.String("output", "json", "输出格式: json 或 table")

	var (
		specFlags    containerSpecFlags
		labels       multiStringFlag
		nodeAffinity multiStringFlag
		affinity     multiStringFlag
		antiAffinity multiStringFlag
		tolerations  multiStringFlag
	)
	// Deployment 默认重启策略留空交服务端补全 Always，最大重启次数默认 0（不封顶）。
	specFlags.register(fs, "", 0)
	fs.Var(&labels, "label", "容器标签，格式 k=v（可重复或逗号分隔）")
	fs.Var(&nodeAffinity, "node-affinity", "节点亲和表达式（可重复）：[required|preferred:<weight>:]<key> <In|NotIn|Exists|DoesNotExist>[ <v1,v2>]")
	fs.Var(&affinity, "affinity", "容器间亲和表达式（可重复）：[required|preferred:<weight>:]<topoKey>:<k1=v1,...>")
	fs.Var(&antiAffinity, "anti-affinity", "容器间反亲和表达式（可重复）：[required|preferred:<weight>:]<topoKey>:<k1=v1,...>")
	fs.Var(&tolerations, "toleration", "污点容忍表达式（可重复）：*|key|key=val[:Effect][:tolSec]")

	if err := fs.Parse(args); err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	if strings.TrimSpace(*name) == "" {
		return errors.New("-name is required")
	}
	replicas32, err := validateNonNegInt32Flag("replicas", *replicas)
	if err != nil {
		return err
	}
	revLimit32, err := validateNonNegInt32Flag("revision-history-limit", *revLimit)
	if err != nil {
		return err
	}
	strategyType, err := parseDeploymentStrategyType(*strategyRaw)
	if err != nil {
		return err
	}
	visited := collectVisitedFlags(fs)
	strategy := domain.DeploymentStrategy{Type: strategyType}
	if visited["max-surge"] || visited["max-unavailable"] {
		// Recreate 不使用滚动配额参数，拨号前直接拒绝以免静默忽略用户输入。
		if strategyType == domain.StrategyRecreate {
			return errors.New("-max-surge and -max-unavailable are only valid for RollingUpdate strategy")
		}
		ru := &domain.RollingUpdateStrategy{}
		if visited["max-surge"] {
			v, vErr := validateNonNegInt32Flag("max-surge", *maxSurge)
			if vErr != nil {
				return vErr
			}
			ru.MaxSurge = &v
		}
		if visited["max-unavailable"] {
			v, vErr := validateNonNegInt32Flag("max-unavailable", *maxUnavailable)
			if vErr != nil {
				return vErr
			}
			ru.MaxUnavailable = &v
		}
		strategy.RollingUpdate = ru
	}

	tmpl, err := specFlags.build(fs, true)
	if err != nil {
		return err
	}
	tmpl.Labels, err = parseKVList(labels)
	if err != nil {
		return fmt.Errorf("parse -label: %w", err)
	}
	nodeAff, err := parseNodeAffinityExprs(nodeAffinity)
	if err != nil {
		return fmt.Errorf("parse -node-affinity: %w", err)
	}
	contAff, err := parseContainerAffinityExprs(affinity)
	if err != nil {
		return fmt.Errorf("parse -affinity: %w", err)
	}
	contAntiAff, err := parseContainerAffinityExprs(antiAffinity)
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
	tmpl.Tolerations, err = parseTolerationExprs(tolerations)
	if err != nil {
		return fmt.Errorf("parse -toleration: %w", err)
	}

	// 拨号前复用领域层创建校验拦截非法名称、max_surge=max_unavailable=0、历史上限与模板错误。
	if _, _, _, err := domain.ValidateDeploymentCreate(*name, replicas32, strategy, revLimit32, tmpl); err != nil {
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
		// 重试策略由 LeaderPool.CreateDeployment 统一把关（此处已保证 resolvedKey 非空）。
		resp, err := pool.CreateDeployment(rpcCtx, &apiv1.CreateDeploymentReq{
			IdempotencyKey:       resolvedKey,
			Namespace:            strings.TrimSpace(ns),
			Name:                 *name,
			Replicas:             replicas32,
			Strategy:             strategy,
			RevisionHistoryLimit: revLimit32,
			Template:             tmpl,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderDeploymentsTable(stdout, []domain.DeploymentRecord{resp.Deployment})
		}
		return printJSON(stdout, resp.Deployment)
	})
}

func cmdDeployGet(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("deploy get", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, err := parseSubcommandWithID(fs, args, "usage: railctl deploy get <id|name> [-n ns] [-output json|table]")
	if err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	trimmedNS := strings.TrimSpace(ns)
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.GetDeployment(rpcCtx, &apiv1.GetDeploymentReq{ID: target, Namespace: trimmedNS})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderDeploymentsTable(stdout, []domain.DeploymentRecord{resp.Deployment})
		}
		return printJSON(stdout, resp.Deployment)
	})
}

func cmdDeployList(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("deploy list", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	output := fs.String("output", "json", "输出格式: json 或 table")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("usage: railctl deploy list [-n ns] [-output json|table]")
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	trimmedNS := strings.TrimSpace(ns)
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.ListDeployments(rpcCtx, &apiv1.ListDeploymentsReq{Namespace: trimmedNS})
		if err != nil {
			return err
		}
		items := resp.Deployments
		if items == nil {
			items = []domain.DeploymentRecord{}
		}
		if format == "table" {
			return renderDeploymentsTable(stdout, items)
		}
		return printJSON(stdout, items)
	})
}

func cmdDeployHistory(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("deploy history", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, err := parseSubcommandWithID(fs, args, "usage: railctl deploy history <id|name> [-n ns] [-output json|table]")
	if err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	trimmedNS := strings.TrimSpace(ns)
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.GetDeployment(rpcCtx, &apiv1.GetDeploymentReq{ID: target, Namespace: trimmedNS})
		if err != nil {
			return err
		}
		revs := append([]domain.DeploymentRevision(nil), resp.Deployment.Revisions...)
		if revs == nil {
			revs = []domain.DeploymentRevision{}
		}
		sort.Slice(revs, func(i, j int) bool {
			return revs[i].Revision < revs[j].Revision
		})
		if format == "table" {
			return renderDeploymentHistoryTable(stdout, revs)
		}
		return printJSON(stdout, revs)
	})
}

// cmdDeployUpdate 先拉取远端 Deployment 并读取 Version，再仅把 fs.Visit 命中的旗标合入克隆模板，
// 最终携带 ExpectedVersion=dep.Version 执行 CAS 更新，防止并发覆盖或网络重试重复递增 Revision。
func cmdDeployUpdate(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	const usage = "usage: railctl deploy update <id|name> [-n ns] [template/strategy flags] [-change-reason text] [-output json|table]"
	fs := flag.NewFlagSet("deploy update", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)

	// 显式注册 -replicas 并在访问时立即拒绝并引导使用 deploy scale，避免报错信息含糊。
	_ = fs.Int("replicas", 0, "不支持在 update 中修改，请使用 railctl deploy scale <id|name> -replicas <N>")
	strategyRaw := fs.String("strategy", "", "发布策略: RollingUpdate 或 Recreate")
	maxSurge := fs.Int("max-surge", 0, "滚动升级最大激增副本数")
	maxUnavailable := fs.Int("max-unavailable", 0, "滚动升级最大不可用副本数")
	revLimit := fs.Int("revision-history-limit", 0, "历史修订保留上限（范围 [2, 50]）")
	changeReason := fs.String("change-reason", "", "本次变更说明（写入 Revision 快照）")
	clearAffinity := fs.Bool("clear-affinity", false, "清空现有全部亲和/反亲和规则")
	clearTolerations := fs.Bool("clear-tolerations", false, "清空现有全部污点容忍规则")
	output := fs.String("output", "json", "输出格式: json 或 table")

	var (
		specFlags    containerSpecFlags
		labels       multiStringFlag
		nodeAffinity multiStringFlag
		affinity     multiStringFlag
		antiAffinity multiStringFlag
		tolerations  multiStringFlag
	)
	specFlags.register(fs, "", 0)
	fs.Var(&labels, "label", "合并更新容器标签，格式 k=v（可重复或逗号分隔）")
	fs.Var(&nodeAffinity, "node-affinity", "替换节点亲和规则（可重复）")
	fs.Var(&affinity, "affinity", "替换容器间亲和规则（可重复）")
	fs.Var(&antiAffinity, "anti-affinity", "替换容器间反亲和规则（可重复）")
	fs.Var(&tolerations, "toleration", "替换污点容忍列表（可重复）")

	target, err := parseSubcommandWithID(fs, args, usage)
	if err != nil {
		return err
	}
	visited := collectVisitedFlags(fs)
	if visited["replicas"] {
		return errors.New("-replicas is not supported on 'deploy update'; use 'railctl deploy scale <id|name> -replicas <N>'")
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}

	patch, err := specFlags.parsePatch(visited)
	if err != nil {
		return err
	}
	var parsedLabels map[string]string
	if visited["label"] {
		parsedLabels, err = parseKVList(labels)
		if err != nil {
			return fmt.Errorf("parse -label: %w", err)
		}
	}
	var parsedNodeAff *domain.NodeAffinitySpec
	if visited["node-affinity"] {
		parsedNodeAff, err = parseNodeAffinityExprs(nodeAffinity)
		if err != nil {
			return fmt.Errorf("parse -node-affinity: %w", err)
		}
	}
	var parsedAff *domain.ContainerAffinityRule
	if visited["affinity"] {
		parsedAff, err = parseContainerAffinityExprs(affinity)
		if err != nil {
			return fmt.Errorf("parse -affinity: %w", err)
		}
	}
	var parsedAntiAff *domain.ContainerAffinityRule
	if visited["anti-affinity"] {
		parsedAntiAff, err = parseContainerAffinityExprs(antiAffinity)
		if err != nil {
			return fmt.Errorf("parse -anti-affinity: %w", err)
		}
	}
	var parsedTols []domain.Toleration
	if visited["toleration"] {
		parsedTols, err = parseTolerationExprs(tolerations)
		if err != nil {
			return fmt.Errorf("parse -toleration: %w", err)
		}
	}
	var (
		parsedStrategyType domain.DeploymentStrategyType
		parsedMaxSurge     int32
		parsedMaxUnavail   int32
		parsedRevLimit     int32
	)
	if visited["strategy"] {
		parsedStrategyType, err = parseDeploymentStrategyType(*strategyRaw)
		if err != nil {
			return err
		}
	}
	// 显式指定 Recreate 且同时携带滚动配额参数时在拨号前拦截，避免无意义的 GetDeployment RPC；
	// 省略 -strategy 更新既有 Recreate 部署的场景仍保留在下方 GetDeployment 后的校验中。
	if visited["strategy"] && parsedStrategyType == domain.StrategyRecreate && (visited["max-surge"] || visited["max-unavailable"]) {
		return errors.New("-max-surge and -max-unavailable are only valid for RollingUpdate strategy")
	}
	if visited["max-surge"] {
		parsedMaxSurge, err = validateNonNegInt32Flag("max-surge", *maxSurge)
		if err != nil {
			return err
		}
	}
	if visited["max-unavailable"] {
		parsedMaxUnavail, err = validateNonNegInt32Flag("max-unavailable", *maxUnavailable)
		if err != nil {
			return err
		}
	}
	if visited["revision-history-limit"] {
		parsedRevLimit, err = validateNonNegInt32Flag("revision-history-limit", *revLimit)
		if err != nil {
			return err
		}
		// 未传该旗标时 0 表示保留服务端现有上限；显式传入 0 必须拦截，防止被静默忽略。
		if parsedRevLimit == 0 {
			return fmt.Errorf("invalid -revision-history-limit 0 (must be in [%d, %d])", domain.MinDeploymentRevisionHistoryLimit, domain.MaxDeploymentRevisionHistoryLimit)
		}
	}

	trimmedNS := strings.TrimSpace(ns)
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		getResp, err := pool.GetDeployment(rpcCtx, &apiv1.GetDeploymentReq{ID: target, Namespace: trimmedNS})
		if err != nil {
			return err
		}
		dep := domain.CloneDeploymentRecord(getResp.Deployment)
		tmpl := dep.Template
		if err := patch.apply(&tmpl); err != nil {
			return err
		}
		if visited["label"] {
			if tmpl.Labels == nil && len(parsedLabels) > 0 {
				tmpl.Labels = make(map[string]string, len(parsedLabels))
			}
			for k, val := range parsedLabels {
				tmpl.Labels[k] = val
			}
		}
		if visited["clear-affinity"] && *clearAffinity {
			tmpl.Affinity = nil
		}
		if visited["node-affinity"] || visited["affinity"] || visited["anti-affinity"] {
			if tmpl.Affinity == nil {
				tmpl.Affinity = &domain.AffinitySpec{}
			}
			if visited["node-affinity"] {
				tmpl.Affinity.NodeAffinity = parsedNodeAff
			}
			if visited["affinity"] {
				tmpl.Affinity.ContainerAffinity = parsedAff
			}
			if visited["anti-affinity"] {
				tmpl.Affinity.ContainerAntiAffinity = parsedAntiAff
			}
		}
		if visited["clear-tolerations"] && *clearTolerations {
			tmpl.Tolerations = nil
		}
		if visited["toleration"] {
			tmpl.Tolerations = parsedTols
		}

		// 仅当显式传入任一策略旗标时才下发 Strategy 指针，否则传 nil 保留服务端现有策略。
		var strategyPtr *domain.DeploymentStrategy
		effectiveStrategy := dep.Strategy
		if visited["strategy"] || visited["max-surge"] || visited["max-unavailable"] {
			next := dep.Strategy
			if visited["strategy"] {
				next.Type = parsedStrategyType
				if next.Type == domain.StrategyRecreate {
					next.RollingUpdate = nil
				}
			}
			if visited["max-surge"] || visited["max-unavailable"] {
				if next.Type == domain.StrategyRecreate {
					return errors.New("-max-surge and -max-unavailable are only valid for RollingUpdate strategy")
				}
				if next.RollingUpdate == nil {
					next.RollingUpdate = &domain.RollingUpdateStrategy{}
				}
				if visited["max-surge"] {
					v := parsedMaxSurge
					next.RollingUpdate.MaxSurge = &v
				}
				if visited["max-unavailable"] {
					v := parsedMaxUnavail
					next.RollingUpdate.MaxUnavailable = &v
				}
			}
			effectiveStrategy = next
			strategyPtr = &next
		}

		effectiveLimit := dep.RevisionHistoryLimit
		if visited["revision-history-limit"] {
			effectiveLimit = parsedRevLimit
		}
		if _, _, _, err := domain.ValidateDeploymentUpdate(dep.Name, effectiveStrategy, effectiveLimit, tmpl); err != nil {
			return err
		}

		// Unavailable 重试守卫由 LeaderPool.UpdateDeployment 统一依据 ExpectedVersion > 0 判定。
		updateResp, err := pool.UpdateDeployment(rpcCtx, &apiv1.UpdateDeploymentReq{
			ID:                   dep.ID,
			Namespace:            trimmedNS,
			Template:             tmpl,
			Strategy:             strategyPtr,
			RevisionHistoryLimit: parsedRevLimit,
			ChangeReason:         *changeReason,
			ExpectedVersion:      dep.Version,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderDeploymentsTable(stdout, []domain.DeploymentRecord{updateResp.Deployment})
		}
		return printJSON(stdout, updateResp.Deployment)
	})
}

func cmdDeployScale(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("deploy scale", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	replicas := fs.Int("replicas", -1, "目标期望副本数（必填，>=0）")
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, err := parseSubcommandWithID(fs, args, "usage: railctl deploy scale <id|name> [-n ns] -replicas <N> [-output json|table]")
	if err != nil {
		return err
	}
	visited := collectVisitedFlags(fs)
	if !visited["replicas"] {
		return errors.New("-replicas is required for 'deploy scale'")
	}
	replicas32, err := validateNonNegInt32Flag("replicas", *replicas)
	if err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	trimmedNS := strings.TrimSpace(ns)
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.ScaleDeployment(rpcCtx, &apiv1.ScaleDeploymentReq{
			ID:        target,
			Namespace: trimmedNS,
			Replicas:  replicas32,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderDeploymentsTable(stdout, []domain.DeploymentRecord{resp.Deployment})
		}
		return printJSON(stdout, resp.Deployment)
	})
}

func cmdDeployPause(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("deploy pause", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, err := parseSubcommandWithID(fs, args, "usage: railctl deploy pause <id|name> [-n ns] [-output json|table]")
	if err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	trimmedNS := strings.TrimSpace(ns)
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.PauseDeployment(rpcCtx, &apiv1.PauseDeploymentReq{ID: target, Namespace: trimmedNS})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderDeploymentsTable(stdout, []domain.DeploymentRecord{resp.Deployment})
		}
		return printJSON(stdout, resp.Deployment)
	})
}

func cmdDeployResume(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("deploy resume", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, err := parseSubcommandWithID(fs, args, "usage: railctl deploy resume <id|name> [-n ns] [-output json|table]")
	if err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	trimmedNS := strings.TrimSpace(ns)
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.ResumeDeployment(rpcCtx, &apiv1.ResumeDeploymentReq{ID: target, Namespace: trimmedNS})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderDeploymentsTable(stdout, []domain.DeploymentRecord{resp.Deployment})
		}
		return printJSON(stdout, resp.Deployment)
	})
}

// cmdDeployRollback 先查询目标 Deployment 获取最新 Version，再携带 ExpectedVersion 执行 CAS 回滚，
// 避免网络抖动重放导致连续回滚多个修订。
func cmdDeployRollback(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("deploy rollback", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	revision := fs.Uint64("revision", 0, "目标历史修订号（0 表示回退至上一修订）")
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, err := parseSubcommandWithID(fs, args, "usage: railctl deploy rollback <id|name> [-n ns] [-revision N] [-output json|table]")
	if err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	trimmedNS := strings.TrimSpace(ns)
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		getResp, err := pool.GetDeployment(rpcCtx, &apiv1.GetDeploymentReq{ID: target, Namespace: trimmedNS})
		if err != nil {
			return err
		}
		dep := getResp.Deployment
		// Unavailable 重试守卫由 LeaderPool.RollbackDeployment 统一依据 ExpectedVersion > 0 判定。
		resp, err := pool.RollbackDeployment(rpcCtx, &apiv1.RollbackDeploymentReq{
			ID:              dep.ID,
			Namespace:       trimmedNS,
			Revision:        *revision,
			ExpectedVersion: dep.Version,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderDeploymentsTable(stdout, []domain.DeploymentRecord{resp.Deployment})
		}
		return printJSON(stdout, resp.Deployment)
	})
}

func cmdDeployDelete(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("deploy delete", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, err := parseSubcommandWithID(fs, args, "usage: railctl deploy delete <id|name> [-n ns] [-output json|table]")
	if err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	trimmedNS := strings.TrimSpace(ns)
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.DeleteDeployment(rpcCtx, &apiv1.DeleteDeploymentReq{ID: target, Namespace: trimmedNS})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderDeploymentsTable(stdout, []domain.DeploymentRecord{resp.Deployment})
		}
		return printJSON(stdout, resp.Deployment)
	})
}

func renderNodeTaintsTable(w io.Writer, n domain.NodeRecord) error {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "NODE_ID\tCONNECTIVITY\tDRAINING\tTAINTS")
	fmt.Fprintf(tw, "%s\t%s\t%t\t%s\n", n.ID, n.Connectivity, n.Draining, formatTaints(n.Taints))
	return tw.Flush()
}

func formatTaints(taints []domain.Taint) string {
	if len(taints) == 0 {
		return "-"
	}
	parts := make([]string, 0, len(taints))
	for _, t := range taints {
		if t.Value == "" {
			parts = append(parts, fmt.Sprintf("%s:%s", t.Key, t.Effect))
		} else {
			parts = append(parts, fmt.Sprintf("%s=%s:%s", t.Key, t.Value, t.Effect))
		}
	}
	return strings.Join(parts, ",")
}

func renderDeploymentsTable(w io.Writer, items []domain.DeploymentRecord) error {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tNAMESPACE\tNAME\tDESIRED\tREPLICAS\tUPDATED\tREADY\tAVAILABLE\tUNAVAILABLE\tREV\tSTRATEGY\tSTATE\tIMAGE")
	for _, d := range items {
		state := "Active"
		switch {
		case d.Deleting:
			state = "Deleting"
		case d.Paused:
			state = "Paused"
		}
		image := d.Template.Image
		if image == "" {
			image = "-"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%s\t%s\t%s\n",
			d.ID,
			domain.NormalizeNamespace(d.Namespace),
			d.Name,
			d.Replicas,
			d.Status.Replicas,
			d.Status.UpdatedReplicas,
			d.Status.ReadyReplicas,
			d.Status.AvailableReplicas,
			d.Status.UnavailableReplicas,
			d.CurrentRevision,
			formatDeploymentStrategy(d.Strategy),
			state,
			image,
		)
	}
	return tw.Flush()
}

func formatDeploymentStrategy(s domain.DeploymentStrategy) string {
	norm := s.Normalized()
	if norm.Type == domain.StrategyRecreate {
		return string(domain.StrategyRecreate)
	}
	if norm.RollingUpdate != nil && norm.RollingUpdate.MaxUnavailable != nil && norm.RollingUpdate.MaxSurge != nil {
		return fmt.Sprintf("%s(%d/%d)", norm.Type, *norm.RollingUpdate.MaxUnavailable, *norm.RollingUpdate.MaxSurge)
	}
	return string(norm.Type)
}

func renderDeploymentHistoryTable(w io.Writer, revs []domain.DeploymentRevision) error {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "REVISION\tSPEC_HASH\tIMAGE\tCHANGE_REASON\tCREATED_AT")
	for _, rev := range revs {
		hash := rev.SpecHash
		if len(hash) > 12 {
			hash = hash[:12]
		}
		if hash == "" {
			hash = "-"
		}
		image := rev.Template.Image
		if image == "" {
			image = "-"
		}
		reason := rev.ChangeReason
		if reason == "" {
			reason = "-"
		}
		createdAt := "-"
		if !rev.CreatedAt.IsZero() {
			createdAt = rev.CreatedAt.Format(time.RFC3339)
		}
		fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%s\n", rev.Revision, hash, image, reason, createdAt)
	}
	return tw.Flush()
}
