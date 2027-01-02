package main

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

// validateCLIKey 与 domain 键规则保持一致，用于在纯解析函数及拨号前立即拦截非法键名。
func validateCLIKey(key, field string) error {
	if strings.TrimSpace(key) == "" {
		return fmt.Errorf("%s must not be empty", field)
	}
	for _, r := range key {
		if unicode.IsSpace(r) || unicode.IsControl(r) || r == '=' || r == ':' {
			return fmt.Errorf("%s %q contains invalid character %q", field, key, r)
		}
	}
	return nil
}

func isValidCLITaintEffect(effect domain.TaintEffect) bool {
	switch effect {
	case domain.TaintEffectNoSchedule, domain.TaintEffectPreferNoSchedule, domain.TaintEffectNoExecute:
		return true
	default:
		return false
	}
}

func parseAffinityWeight(raw string) (int32, error) {
	w, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil {
		return 0, fmt.Errorf("invalid preferred weight %q: %w", raw, err)
	}
	if w < 1 || w > 100 {
		return 0, fmt.Errorf("preferred weight %d out of range [1, 100]", w)
	}
	return int32(w), nil
}

func parseDeploymentStrategyType(raw string) (domain.DeploymentStrategyType, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "rollingupdate":
		return domain.StrategyRollingUpdate, nil
	case "recreate":
		return domain.StrategyRecreate, nil
	default:
		return "", fmt.Errorf("invalid -strategy %q (supported: RollingUpdate, Recreate)", raw)
	}
}

func validateNonNegInt32Flag(name string, val int) (int32, error) {
	if val < 0 || int64(val) > math.MaxInt32 {
		return 0, fmt.Errorf("invalid -%s %d (must be in [0, %d])", name, val, math.MaxInt32)
	}
	return int32(val), nil
}

// parseTaintExprs 解析污点增删表达式列表并拦截同命令内的矛盾或重复写入操作：
//   - 删除: <key>- (清空该 key 全部 effect) 或 <key>:<Effect>- (精确移除 (key, effect))
//   - 新增/更新: <key>=<val>:<Effect> 或 <key>:<Effect> (空 value)
func parseTaintExprs(exprs []string) (upserts []domain.Taint, removes []domain.Taint, err error) {
	if len(exprs) == 0 {
		return nil, nil, errors.New("at least one taint expression is required")
	}

	type taintPair struct {
		key    string
		effect domain.TaintEffect
	}
	upsertSeen := make(map[taintPair]bool)
	removeSeen := make(map[taintPair]bool)
	removeAllKeys := make(map[string]bool)

	for _, raw := range exprs {
		s := strings.TrimSpace(raw)
		if s == "" {
			return nil, nil, errors.New("taint expression must not be empty")
		}
		if strings.HasSuffix(s, "-") {
			body := strings.TrimSuffix(s, "-")
			if body == "" {
				return nil, nil, fmt.Errorf("invalid taint removal %q: key must not be empty", raw)
			}
			// 删除语法只允许 <key>- 或 <key>:<Effect>-，拒绝携带 "=value" 避免误以为按值删除。
			if strings.Contains(body, "=") {
				return nil, nil, fmt.Errorf("invalid taint removal %q: value is not allowed when removing taint", raw)
			}
			var key string
			var effect domain.TaintEffect
			if idx := strings.LastIndex(body, ":"); idx >= 0 {
				key = body[:idx]
				effStr := body[idx+1:]
				if effStr == "" {
					return nil, nil, fmt.Errorf("invalid taint removal %q: effect must not be empty after ':'", raw)
				}
				effect = domain.TaintEffect(effStr)
				if !isValidCLITaintEffect(effect) {
					return nil, nil, fmt.Errorf("invalid taint effect %q in %q (supported: NoSchedule, PreferNoSchedule, NoExecute)", effStr, raw)
				}
			} else {
				key = body
			}
			if err := validateCLIKey(key, "taint.key"); err != nil {
				return nil, nil, fmt.Errorf("invalid taint removal %q: %w", raw, err)
			}
			if effect == "" {
				removeAllKeys[key] = true
			} else {
				removeSeen[taintPair{key: key, effect: effect}] = true
			}
			removes = append(removes, domain.Taint{Key: key, Effect: effect})
			continue
		}

		// 新增/更新语法：最后一个 ':' 分隔 effect，左侧若含 '=' 则首个 '=' 分隔 key 与 value。
		colonIdx := strings.LastIndex(s, ":")
		if colonIdx < 0 {
			return nil, nil, fmt.Errorf("invalid taint %q (expected key[=val]:Effect or key[:Effect]-)", raw)
		}
		left := s[:colonIdx]
		effect := domain.TaintEffect(s[colonIdx+1:])
		var key, val string
		if k, v, hasEq := strings.Cut(left, "="); hasEq {
			key = k
			val = v
		} else {
			key = left
		}
		t := domain.Taint{Key: key, Value: val, Effect: effect}
		if err := domain.ValidateTaint(t); err != nil {
			return nil, nil, fmt.Errorf("invalid taint %q: %w", raw, err)
		}
		pair := taintPair{key: key, effect: effect}
		if upsertSeen[pair] {
			return nil, nil, fmt.Errorf("conflicting duplicate taint upsert for %s:%s", key, effect)
		}
		upsertSeen[pair] = true
		upserts = append(upserts, t)
	}

	// 同条命令内拒绝互相矛盾的增删组合，避免依赖执行顺序导致运维误判结果。
	for pair := range upsertSeen {
		if removeAllKeys[pair.key] {
			return nil, nil, fmt.Errorf("conflicting taint operations for key %q: cannot upsert %s:%s and remove all effects in one command", pair.key, pair.key, pair.effect)
		}
		if removeSeen[pair] {
			return nil, nil, fmt.Errorf("conflicting taint operations for %s:%s: cannot upsert and remove in one command", pair.key, pair.effect)
		}
	}
	if _, err := domain.ApplyNodeTaints(nil, upserts, removes); err != nil {
		return nil, nil, err
	}
	return upserts, removes, nil
}

// parseNodeAffinityExprs 按 Spec §3.5(2) 解析节点亲和表达式列表：
//   - [required:]<key> <In|NotIn|Exists|DoesNotExist>[ <v1,v2>]
//   - preferred:<weight>:<key> <In|NotIn|Exists|DoesNotExist>[ <v1,v2>]
//
// 多条 required 表达式合并为单个 NodeSelectorTerm 的 AND 条件。
func parseNodeAffinityExprs(exprs []string) (*domain.NodeAffinitySpec, error) {
	if len(exprs) == 0 {
		return nil, nil
	}
	var (
		requiredReqs []domain.LabelSelectorRequirement
		preferred    []domain.PreferredSchedulingTerm
	)
	for _, raw := range exprs {
		s := strings.TrimSpace(raw)
		if s == "" {
			return nil, errors.New("node affinity expression must not be empty")
		}
		var (
			isPreferred bool
			weight      int32
			exprPart    string
		)
		switch {
		case strings.HasPrefix(s, "preferred:"):
			rest := strings.TrimPrefix(s, "preferred:")
			wStr, body, ok := strings.Cut(rest, ":")
			if !ok {
				return nil, fmt.Errorf("invalid preferred node affinity %q (expected preferred:<weight>:<key> <op>[ <v1,v2>])", raw)
			}
			var err error
			weight, err = parseAffinityWeight(wStr)
			if err != nil {
				return nil, fmt.Errorf("invalid node affinity %q: %w", raw, err)
			}
			isPreferred = true
			exprPart = strings.TrimSpace(body)
		case strings.HasPrefix(s, "required:"):
			exprPart = strings.TrimSpace(strings.TrimPrefix(s, "required:"))
		default:
			exprPart = s
		}

		fields := strings.Fields(exprPart)
		if len(fields) < 2 || len(fields) > 3 {
			return nil, fmt.Errorf("invalid node affinity expression %q (expected <key> <In|NotIn|Exists|DoesNotExist>[ <v1,v2>], no spaces in values)", raw)
		}
		key := fields[0]
		if err := validateCLIKey(key, "node_affinity.key"); err != nil {
			return nil, fmt.Errorf("invalid node affinity %q: %w", raw, err)
		}
		op := domain.LabelSelectorOperator(fields[1])
		req := domain.LabelSelectorRequirement{Key: key, Operator: op}
		switch op {
		case domain.LabelOpIn, domain.LabelOpNotIn:
			if len(fields) != 3 {
				return nil, fmt.Errorf("node affinity operator %s requires comma-separated values in %q", op, raw)
			}
			parts := strings.Split(fields[2], ",")
			values := make([]string, 0, len(parts))
			for _, part := range parts {
				v := strings.TrimSpace(part)
				if v == "" {
					return nil, fmt.Errorf("node affinity %q contains empty value in %q", raw, fields[2])
				}
				values = append(values, v)
			}
			req.Values = values
		case domain.LabelOpExists, domain.LabelOpDoesNotExist:
			if len(fields) != 2 {
				return nil, fmt.Errorf("node affinity operator %s must not specify values in %q", op, raw)
			}
		default:
			return nil, fmt.Errorf("invalid node affinity operator %q in %q (supported: In, NotIn, Exists, DoesNotExist)", op, raw)
		}

		if isPreferred {
			preferred = append(preferred, domain.PreferredSchedulingTerm{
				Weight:     weight,
				Preference: domain.NodeSelectorTerm{MatchExpressions: []domain.LabelSelectorRequirement{req}},
			})
		} else {
			requiredReqs = append(requiredReqs, req)
		}
	}

	out := &domain.NodeAffinitySpec{}
	if len(requiredReqs) > 0 {
		out.RequiredDuringScheduling = []domain.NodeSelectorTerm{{MatchExpressions: requiredReqs}}
	}
	if len(preferred) > 0 {
		out.PreferredDuringScheduling = preferred
	}
	return out, nil
}

// parseContainerAffinityExprs 按 Spec §3.5(2) 解析容器亲和或反亲和表达式：
// [required|preferred:<weight>:]<topoKey>:<k1=v1,k2=v2>
func parseContainerAffinityExprs(exprs []string) (*domain.ContainerAffinityRule, error) {
	if len(exprs) == 0 {
		return nil, nil
	}
	out := &domain.ContainerAffinityRule{}
	for _, raw := range exprs {
		s := strings.TrimSpace(raw)
		if s == "" {
			return nil, errors.New("container affinity expression must not be empty")
		}
		var (
			isPreferred bool
			weight      int32
			body        string
		)
		switch {
		case strings.HasPrefix(s, "preferred:"):
			rest := strings.TrimPrefix(s, "preferred:")
			wStr, after, ok := strings.Cut(rest, ":")
			if !ok {
				return nil, fmt.Errorf("invalid preferred container affinity %q (expected preferred:<weight>:<topoKey>:<k1=v1,...>)", raw)
			}
			var err error
			weight, err = parseAffinityWeight(wStr)
			if err != nil {
				return nil, fmt.Errorf("invalid container affinity %q: %w", raw, err)
			}
			isPreferred = true
			body = strings.TrimSpace(after)
		case strings.HasPrefix(s, "required:"):
			body = strings.TrimSpace(strings.TrimPrefix(s, "required:"))
		default:
			body = s
		}

		topoKey, selStr, ok := strings.Cut(body, ":")
		if !ok {
			return nil, fmt.Errorf("invalid container affinity %q (expected [required|preferred:<weight>:]<topoKey>:<k1=v1,...>)", raw)
		}
		topoKey = strings.TrimSpace(topoKey)
		if err := validateCLIKey(topoKey, "topology_key"); err != nil {
			return nil, fmt.Errorf("invalid container affinity %q: %w", raw, err)
		}
		selStr = strings.TrimSpace(selStr)
		if selStr == "" {
			return nil, fmt.Errorf("invalid container affinity %q: label selector must not be empty", raw)
		}
		// parseKVList 会跳过空逗号项，此处预先拦截尾随逗号或空段以确保表达式严格无歧义。
		for _, seg := range strings.Split(selStr, ",") {
			if strings.TrimSpace(seg) == "" {
				return nil, fmt.Errorf("invalid container affinity %q: empty selector item", raw)
			}
		}
		labels, err := parseKVList([]string{selStr})
		if err != nil {
			return nil, fmt.Errorf("invalid container affinity %q: %w", raw, err)
		}
		if len(labels) == 0 {
			return nil, fmt.Errorf("invalid container affinity %q: label selector must not be empty", raw)
		}
		for k := range labels {
			if err := validateCLIKey(k, "label_selector.key"); err != nil {
				return nil, fmt.Errorf("invalid container affinity %q: %w", raw, err)
			}
		}

		term := domain.ContainerAffinityTerm{
			TopologyKey:   topoKey,
			LabelSelector: domain.LabelSelector{MatchLabels: labels},
		}
		if isPreferred {
			out.PreferredDuringScheduling = append(out.PreferredDuringScheduling, domain.WeightedContainerAffinityTerm{
				Weight: weight,
				Term:   term,
			})
		} else {
			out.RequiredDuringScheduling = append(out.RequiredDuringScheduling, term)
		}
	}
	return out, nil
}

// parseTolerationExprs 按 Spec §3.5(2) 解析污点容忍表达式：
//   - *[:Effect][:tolSec]      -> Key="", Operator=Exists
//   - key=val[:Effect][:tolSec] -> Operator=Equal
//   - key[:Effect][:tolSec]     -> Operator=Exists
func parseTolerationExprs(exprs []string) ([]domain.Toleration, error) {
	if len(exprs) == 0 {
		return nil, nil
	}
	out := make([]domain.Toleration, 0, len(exprs))
	for _, raw := range exprs {
		s := strings.TrimSpace(raw)
		if s == "" {
			return nil, errors.New("toleration expression must not be empty")
		}
		parts := strings.Split(s, ":")
		if len(parts) > 3 {
			return nil, fmt.Errorf("invalid toleration %q (expected *|key|key=val[:Effect][:tolSec])", raw)
		}
		head := parts[0]
		if head == "" {
			return nil, fmt.Errorf("invalid toleration %q: key must not be empty (use '*' for wildcard)", raw)
		}

		var tol domain.Toleration
		switch {
		case head == "*":
			tol.Operator = domain.TolerationOpExists
		case strings.Contains(head, "="):
			k, v, _ := strings.Cut(head, "=")
			if err := validateCLIKey(k, "toleration.key"); err != nil {
				return nil, fmt.Errorf("invalid toleration %q: %w", raw, err)
			}
			tol.Key = k
			tol.Operator = domain.TolerationOpEqual
			tol.Value = v
		default:
			if err := validateCLIKey(head, "toleration.key"); err != nil {
				return nil, fmt.Errorf("invalid toleration %q: %w", raw, err)
			}
			tol.Key = head
			tol.Operator = domain.TolerationOpExists
		}

		if len(parts) >= 2 {
			effStr := strings.TrimSpace(parts[1])
			if effStr == "" {
				// 仅允许 "key::30" 形式省略 Effect；"key:" 尾部空冒号视为输入错误。
				if len(parts) == 2 {
					return nil, fmt.Errorf("invalid toleration %q: empty effect", raw)
				}
			} else {
				effect := domain.TaintEffect(effStr)
				if !isValidCLITaintEffect(effect) {
					return nil, fmt.Errorf("invalid toleration effect %q in %q (supported: NoSchedule, PreferNoSchedule, NoExecute)", effStr, raw)
				}
				tol.Effect = effect
			}
		}

		if len(parts) == 3 {
			secStr := strings.TrimSpace(parts[2])
			if secStr == "" {
				return nil, fmt.Errorf("invalid toleration %q: toleration seconds must not be empty", raw)
			}
			sec, err := strconv.ParseInt(secStr, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("invalid toleration seconds %q in %q: %w", secStr, raw, err)
			}
			if sec < 0 {
				return nil, fmt.Errorf("toleration seconds must be >= 0 in %q", raw)
			}
			// NoSchedule/PreferNoSchedule 无驱逐宽限语义，提前在客户端拒绝以防误解。
			if tol.Effect != "" && tol.Effect != domain.TaintEffectNoExecute {
				return nil, fmt.Errorf("toleration seconds is only allowed for NoExecute or empty effect in %q", raw)
			}
			tol.TolerationSeconds = &sec
		}

		out = append(out, tol)
	}
	return out, nil
}
