package domain

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode"
)

// TaintEffect 定义节点污点对调度与在运行容器驱逐的影响语义。
type TaintEffect string

const (
	// TaintEffectNoSchedule 阻止未容忍该污点的新容器被调度到此节点，但不驱逐已在运行的容器。
	TaintEffectNoSchedule TaintEffect = "NoSchedule"
	// TaintEffectPreferNoSchedule 软性排斥未容忍容器：打分阶段严格劣于无未容忍软污点的节点。
	TaintEffectPreferNoSchedule TaintEffect = "PreferNoSchedule"
	// TaintEffectNoExecute 同时阻止新调度并驱逐节点上未容忍（或宽限期已耗尽）的在运行容器。
	TaintEffectNoExecute TaintEffect = "NoExecute"
)

const (
	// TaintKeyDiskPressure 是磁盘压力驱逐/保护机制使用的内置污点键，避免节点在空间告警时继续承接新调度。
	TaintKeyDiskPressure = "node.rail.io/disk-pressure"
	// TaintValueDiskPressure 是磁盘压力内置污点的标准值。
	TaintValueDiskPressure = "true"
)

// Taint 表示节点上的污点标记，同一节点内以 (Key, Effect) 作为唯一键。
type Taint struct {
	Key    string      `json:"key"`
	Value  string      `json:"value,omitempty"`
	Effect TaintEffect `json:"effect"`
}

// TolerationOperator 定义容器容忍度与污点键值之间的匹配方式。
type TolerationOperator string

const (
	// TolerationOpEqual 要求污点 Key 与 Value 均严格相等（Operator 为空时的默认值）。
	TolerationOpEqual TolerationOperator = "Equal"
	// TolerationOpExists 仅要求污点 Key 存在（Key 为空串时表示通配容忍全部键）。
	TolerationOpExists TolerationOperator = "Exists"
)

// Toleration 描述容器对指定节点污点的容忍规则。
// TolerationSeconds 仅在 Effect 为空或 NoExecute 时生效；nil 表示无限期容忍。
type Toleration struct {
	Key               string             `json:"key,omitempty"`
	Operator          TolerationOperator `json:"operator,omitempty"`
	Value             string             `json:"value,omitempty"`
	Effect            TaintEffect        `json:"effect,omitempty"`
	TolerationSeconds *int64             `json:"toleration_seconds,omitempty"`
}

// LabelSelectorOperator 定义标签选择器表达式的操作符集合（缺失键语义对齐 Kubernetes）。
type LabelSelectorOperator string

const (
	// LabelOpIn 要求标签键存在且值命中 Values 集合；缺失键返回 false。
	LabelOpIn LabelSelectorOperator = "In"
	// LabelOpNotIn 要求标签键不存在或值不在 Values 集合；缺失键返回 true。
	LabelOpNotIn LabelSelectorOperator = "NotIn"
	// LabelOpExists 要求标签键存在（允许值为空串）；缺失键返回 false。
	LabelOpExists LabelSelectorOperator = "Exists"
	// LabelOpDoesNotExist 要求标签键不存在；缺失键返回 true。
	LabelOpDoesNotExist LabelSelectorOperator = "DoesNotExist"
)

// LabelSelectorRequirement 描述单条标签匹配表达式。
type LabelSelectorRequirement struct {
	Key      string                `json:"key"`
	Operator LabelSelectorOperator `json:"operator"`
	Values   []string              `json:"values,omitempty"`
}

// NodeSelectorTerm 表示节点亲和规则中的单个合取项（项内表达式全部为 AND 关系）。
type NodeSelectorTerm struct {
	MatchExpressions []LabelSelectorRequirement `json:"match_expressions,omitempty"`
}

// PreferredSchedulingTerm 表示带权重的软性节点偏好项，Weight 合法范围为 [1, 100]。
type PreferredSchedulingTerm struct {
	Weight     int32            `json:"weight"`
	Preference NodeSelectorTerm `json:"preference"`
}

// NodeAffinitySpec 描述容器对目标节点标签的硬性（Required）与软性（Preferred）亲和规则。
type NodeAffinitySpec struct {
	RequiredDuringScheduling  []NodeSelectorTerm        `json:"required_during_scheduling,omitempty"`
	PreferredDuringScheduling []PreferredSchedulingTerm `json:"preferred_during_scheduling,omitempty"`
}

// LabelSelector 描述容器标签选择器，MatchLabels 与 MatchExpressions 之间为 AND 关系。
type LabelSelector struct {
	MatchLabels      map[string]string          `json:"match_labels,omitempty"`
	MatchExpressions []LabelSelectorRequirement `json:"match_expressions,omitempty"`
}

// ContainerAffinityTerm 描述相对目标拓扑域内其他活跃容器的亲和或反亲和条件。
type ContainerAffinityTerm struct {
	LabelSelector LabelSelector `json:"label_selector"`
	TopologyKey   string        `json:"topology_key"`
}

// WeightedContainerAffinityTerm 表示带权重的软性容器亲和/反亲和项，Weight 合法范围为 [1, 100]。
type WeightedContainerAffinityTerm struct {
	Weight int32                 `json:"weight"`
	Term   ContainerAffinityTerm `json:"term"`
}

// ContainerAffinityRule 封装容器间亲和或反亲和的硬性/软性规则集合。
type ContainerAffinityRule struct {
	RequiredDuringScheduling  []ContainerAffinityTerm         `json:"required_during_scheduling,omitempty"`
	PreferredDuringScheduling []WeightedContainerAffinityTerm `json:"preferred_during_scheduling,omitempty"`
}

// AffinitySpec 汇总节点亲和、容器间亲和与容器间反亲和调度策略。
type AffinitySpec struct {
	NodeAffinity          *NodeAffinitySpec      `json:"node_affinity,omitempty"`
	ContainerAffinity     *ContainerAffinityRule `json:"container_affinity,omitempty"`
	ContainerAntiAffinity *ContainerAffinityRule `json:"container_anti_affinity,omitempty"`
}

// DeploymentStrategyType 定义 Deployment 更新副本时的发布策略。
type DeploymentStrategyType string

const (
	// StrategyRollingUpdate 按 MaxUnavailable/MaxSurge 与 Ready 门控执行滚动替换。
	StrategyRollingUpdate DeploymentStrategyType = "RollingUpdate"
	// StrategyRecreate 先彻底销毁全部旧版本副本，再创建新版本副本（适用于单节点有状态卷等互斥场景）。
	StrategyRecreate DeploymentStrategyType = "Recreate"
)

const (
	// DefaultDeploymentRevisionHistoryLimit 表示未显式指定历史保留条数时的默认值。
	DefaultDeploymentRevisionHistoryLimit int32 = 10
	// MinDeploymentRevisionHistoryLimit 保证至少保留当前版本与上一个版本，支持一键回滚。
	MinDeploymentRevisionHistoryLimit int32 = 2
	// MaxDeploymentRevisionHistoryLimit 对内嵌快照数封顶，防止 WAL/Snapshot 无限膨胀。
	MaxDeploymentRevisionHistoryLimit int32 = 50
)

// RollingUpdateStrategy 定义滚动升级的并发激增与不可用预算。
type RollingUpdateStrategy struct {
	MaxUnavailable *int32 `json:"max_unavailable,omitempty"`
	MaxSurge       *int32 `json:"max_surge,omitempty"`
}

// DeploymentStrategy 封装 Deployment 的发布策略类型及滚动升级参数。
type DeploymentStrategy struct {
	Type          DeploymentStrategyType `json:"type,omitempty"`
	RollingUpdate *RollingUpdateStrategy `json:"rolling_update,omitempty"`
}

// Normalized 返回默认策略与指针均已深拷贝补全的 DeploymentStrategy 副本。
// 语义：空 Type 视为 RollingUpdate；均未设时补 1/1；仅设 MaxUnavailable=0 时自动补 MaxSurge=1 保证升级可推进；
// 仅设另一项时缺省项补 0；Recreate 模式下清空 RollingUpdate 保持规范表示一致。
func (s DeploymentStrategy) Normalized() DeploymentStrategy {
	out := DeploymentStrategy{Type: s.Type}
	if out.Type == "" {
		out.Type = StrategyRollingUpdate
	}
	if out.Type == StrategyRecreate {
		return out
	}
	if out.Type != StrategyRollingUpdate {
		// 未知策略原样保留并克隆指针，留给 validateDeploymentStrategy 显式报错。
		if s.RollingUpdate != nil {
			ru := *s.RollingUpdate
			if s.RollingUpdate.MaxUnavailable != nil {
				v := *s.RollingUpdate.MaxUnavailable
				ru.MaxUnavailable = &v
			}
			if s.RollingUpdate.MaxSurge != nil {
				v := *s.RollingUpdate.MaxSurge
				ru.MaxSurge = &v
			}
			out.RollingUpdate = &ru
		}
		return out
	}

	var maxU, maxS int32
	switch {
	case s.RollingUpdate == nil || (s.RollingUpdate.MaxUnavailable == nil && s.RollingUpdate.MaxSurge == nil):
		maxU, maxS = 1, 1
	case s.RollingUpdate.MaxUnavailable != nil && s.RollingUpdate.MaxSurge == nil:
		maxU = *s.RollingUpdate.MaxUnavailable
		if maxU == 0 {
			maxS = 1
		}
	case s.RollingUpdate.MaxUnavailable == nil && s.RollingUpdate.MaxSurge != nil:
		maxS = *s.RollingUpdate.MaxSurge
		maxU = 0
	default:
		maxU = *s.RollingUpdate.MaxUnavailable
		maxS = *s.RollingUpdate.MaxSurge
	}
	out.RollingUpdate = &RollingUpdateStrategy{
		MaxUnavailable: &maxU,
		MaxSurge:       &maxS,
	}
	return out
}

// DeploymentRevision 保存单个历史版本的不可变模板快照与 SpecHash，用于指定版本回滚。
type DeploymentRevision struct {
	Revision     uint64        `json:"revision"`
	SpecHash     string        `json:"spec_hash"`
	Template     ContainerSpec `json:"template"`
	ChangeReason string        `json:"change_reason,omitempty"`
	CreatedAt    time.Time     `json:"created_at"`
}

// DeploymentStatus 汇总控制面对账计算出的 Deployment 实时副本观测状态。
type DeploymentStatus struct {
	ObservedRevision    uint64 `json:"observed_revision"`
	Replicas            int32  `json:"replicas"`
	UpdatedReplicas     int32  `json:"updated_replicas"`
	ReadyReplicas       int32  `json:"ready_replicas"`
	AvailableReplicas   int32  `json:"available_replicas"`
	UnavailableReplicas int32  `json:"unavailable_replicas"`
}

// DeploymentSpec 描述 Deployment 的期望声明规格（供校验、API 与哈希复用）。
type DeploymentSpec struct {
	Name                 string             `json:"name"`
	Replicas             int32              `json:"replicas"`
	Strategy             DeploymentStrategy `json:"strategy"`
	Template             ContainerSpec      `json:"template"`
	RevisionHistoryLimit int32              `json:"revision_history_limit,omitempty"`
}

// DeploymentRecord 表示控制面持久化的多副本 Deployment 完整状态与有界历史修订。
type DeploymentRecord struct {
	ID string `json:"id"`
	// Namespace 标记 Deployment 所属租户命名空间（不写入 Template 以保持 SpecHash 稳定）；omitempty 兼容历史 JSON。
	Namespace            string               `json:"namespace,omitempty"`
	Name                 string               `json:"name"`
	Replicas             int32                `json:"replicas"`
	Paused               bool                 `json:"paused,omitempty"`
	Deleting             bool                 `json:"deleting,omitempty"`
	Strategy             DeploymentStrategy   `json:"strategy"`
	Template             ContainerSpec        `json:"template"`
	RevisionHistoryLimit int32                `json:"revision_history_limit,omitempty"`
	CurrentRevision      uint64               `json:"current_revision"`
	SpecHash             string               `json:"spec_hash"`
	Revisions            []DeploymentRevision `json:"revisions,omitempty"`
	Status               DeploymentStatus     `json:"status"`
	Version              uint64               `json:"version"`
	CreatedAt            time.Time            `json:"created_at"`
	UpdatedAt            time.Time            `json:"updated_at"`
}

type taintKey struct {
	key    string
	effect TaintEffect
}

func isValidTaintEffect(effect TaintEffect) bool {
	switch effect {
	case TaintEffectNoSchedule, TaintEffectPreferNoSchedule, TaintEffectNoExecute:
		return true
	default:
		return false
	}
}

// validateKey 校验污点键、标签键与拓扑键：禁止空值、空白、控制字符以及 CLI 分隔符 '=' 与 ':'。
func validateKey(key, field string) error {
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

// validateDeploymentName 额外拒绝 '/'，保证 Deployment 名称可安全用于标签值与 CLI/路径定位。
func validateDeploymentName(name string) error {
	if err := validateKey(name, "deployment.name"); err != nil {
		return err
	}
	if strings.ContainsRune(name, '/') {
		return fmt.Errorf("deployment.name %q must not contain '/'", name)
	}
	return nil
}

// ValidateTaint 校验单个节点污点的键格式与 Effect 合法性。
func ValidateTaint(t Taint) error {
	if err := validateKey(t.Key, "taint.key"); err != nil {
		return err
	}
	if !isValidTaintEffect(t.Effect) {
		return fmt.Errorf("taint.effect %q must be NoSchedule, PreferNoSchedule, or NoExecute", t.Effect)
	}
	return nil
}

// ApplyNodeTaints 原子地按“先删后增”规则计算节点新污点集合：
// removes 中 Effect 为空时清空对应 Key 的全部污点，非空时精确移除 (Key, Effect)；
// upserts 按 (Key, Effect) 覆盖写入新 Value，最终结果按 (Key, Effect) 字典序稳定排列以保证 Raft 回放确定性。
func ApplyNodeTaints(existing []Taint, upserts []Taint, removes []Taint) ([]Taint, error) {
	for i, rm := range removes {
		if err := validateKey(rm.Key, fmt.Sprintf("removes[%d].key", i)); err != nil {
			return nil, err
		}
		if rm.Effect != "" && !isValidTaintEffect(rm.Effect) {
			return nil, fmt.Errorf("removes[%d].effect %q is invalid", i, rm.Effect)
		}
	}
	for i, up := range upserts {
		if err := ValidateTaint(up); err != nil {
			return nil, fmt.Errorf("upserts[%d]: %w", i, err)
		}
	}

	merged := make(map[taintKey]Taint, len(existing)+len(upserts))
	for _, t := range existing {
		merged[taintKey{key: t.Key, effect: t.Effect}] = t
	}
	for _, rm := range removes {
		if rm.Effect == "" {
			for k := range merged {
				if k.key == rm.Key {
					delete(merged, k)
				}
			}
			continue
		}
		delete(merged, taintKey{key: rm.Key, effect: rm.Effect})
	}
	for _, up := range upserts {
		merged[taintKey{key: up.Key, effect: up.Effect}] = up
	}
	if len(merged) == 0 {
		return nil, nil
	}

	out := make([]Taint, 0, len(merged))
	for _, t := range merged {
		out = append(out, t)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Key != out[j].Key {
			return out[i].Key < out[j].Key
		}
		return out[i].Effect < out[j].Effect
	})
	return out, nil
}

// TaintsEqual 按规范化后的 (Key, Effect, Value) 顺序比较两份污点切片是否相等。
// 拷贝后排序避免修改调用方切片；nil 与空切片视为等价，但不折叠重复项以便识别未规整的历史状态。
func TaintsEqual(a, b []Taint) bool {
	if len(a) != len(b) {
		return false
	}
	if len(a) == 0 {
		return true
	}
	sortedA := CloneTaints(a)
	sortedB := CloneTaints(b)
	less := func(items []Taint) func(i, j int) bool {
		return func(i, j int) bool {
			if items[i].Key != items[j].Key {
				return items[i].Key < items[j].Key
			}
			if items[i].Effect != items[j].Effect {
				return items[i].Effect < items[j].Effect
			}
			return items[i].Value < items[j].Value
		}
	}
	sort.Slice(sortedA, less(sortedA))
	sort.Slice(sortedB, less(sortedB))
	for i := range sortedA {
		if sortedA[i] != sortedB[i] {
			return false
		}
	}
	return true
}

// validateLabels 校验容器标签键（允许空标签值以表达标记语义）。
func validateLabels(labels map[string]string) error {
	for k := range labels {
		if err := validateKey(k, fmt.Sprintf("labels[%q]", k)); err != nil {
			return err
		}
	}
	return nil
}

// validateTolerations 静态校验容忍度组合约束，在规范化前拦截误用。
func validateTolerations(tols []Toleration) error {
	for i, tol := range tols {
		op := tol.Operator
		if op == "" {
			op = TolerationOpEqual
		}
		switch op {
		case TolerationOpEqual, TolerationOpExists:
		default:
			return fmt.Errorf("tolerations[%d].operator %q must be Equal or Exists", i, tol.Operator)
		}
		if tol.Key != "" {
			if err := validateKey(tol.Key, fmt.Sprintf("tolerations[%d].key", i)); err != nil {
				return err
			}
		} else if op != TolerationOpExists {
			// 空键仅允许与 Exists 配合表示通配容忍全部污点键。
			return fmt.Errorf("tolerations[%d] with empty key requires operator Exists", i)
		}
		if op == TolerationOpExists && tol.Value != "" {
			return fmt.Errorf("tolerations[%d].value must be empty when operator is Exists", i)
		}
		if tol.Effect != "" && !isValidTaintEffect(tol.Effect) {
			return fmt.Errorf("tolerations[%d].effect %q is invalid", i, tol.Effect)
		}
		if tol.TolerationSeconds != nil {
			if *tol.TolerationSeconds < 0 {
				return fmt.Errorf("tolerations[%d].toleration_seconds must be >= 0, got %d", i, *tol.TolerationSeconds)
			}
			// NoSchedule/PreferNoSchedule 不存在运行中驱逐宽限期，拒绝挂载 TolerationSeconds 防止配置误解。
			if tol.Effect != "" && tol.Effect != TaintEffectNoExecute {
				return fmt.Errorf("tolerations[%d].toleration_seconds is only allowed for NoExecute or empty effect", i)
			}
		}
	}
	return nil
}

func validateLabelSelectorRequirement(req LabelSelectorRequirement, field string) error {
	if err := validateKey(req.Key, field+".key"); err != nil {
		return err
	}
	switch req.Operator {
	case LabelOpIn, LabelOpNotIn:
		if len(req.Values) == 0 {
			return fmt.Errorf("%s.values must not be empty for operator %s", field, req.Operator)
		}
		for j, v := range req.Values {
			if strings.TrimSpace(v) == "" {
				return fmt.Errorf("%s.values[%d] must not be empty", field, j)
			}
		}
	case LabelOpExists, LabelOpDoesNotExist:
		if len(req.Values) > 0 {
			return fmt.Errorf("%s.values must be empty for operator %s", field, req.Operator)
		}
	default:
		return fmt.Errorf("%s.operator %q is invalid", field, req.Operator)
	}
	return nil
}

func validateNodeSelectorTerm(term NodeSelectorTerm, field string) error {
	if len(term.MatchExpressions) == 0 {
		return fmt.Errorf("%s.match_expressions must not be empty", field)
	}
	for i, req := range term.MatchExpressions {
		if err := validateLabelSelectorRequirement(req, fmt.Sprintf("%s.match_expressions[%d]", field, i)); err != nil {
			return err
		}
	}
	return nil
}

func validateContainerAffinityTerm(term ContainerAffinityTerm, field string) error {
	if err := validateKey(term.TopologyKey, field+".topology_key"); err != nil {
		return err
	}
	sel := term.LabelSelector
	if len(sel.MatchLabels) == 0 && len(sel.MatchExpressions) == 0 {
		// 禁止空选择器，防止误匹配集群全部活跃容器。
		return fmt.Errorf("%s.label_selector must specify match_labels or match_expressions", field)
	}
	for k := range sel.MatchLabels {
		if err := validateKey(k, fmt.Sprintf("%s.label_selector.match_labels[%q]", field, k)); err != nil {
			return err
		}
	}
	for i, req := range sel.MatchExpressions {
		if err := validateLabelSelectorRequirement(req, fmt.Sprintf("%s.label_selector.match_expressions[%d]", field, i)); err != nil {
			return err
		}
	}
	return nil
}

func validateContainerAffinityRule(rule *ContainerAffinityRule, field string) error {
	if rule == nil {
		return nil
	}
	for i, term := range rule.RequiredDuringScheduling {
		if err := validateContainerAffinityTerm(term, fmt.Sprintf("%s.required_during_scheduling[%d]", field, i)); err != nil {
			return err
		}
	}
	for i, pref := range rule.PreferredDuringScheduling {
		if pref.Weight < 1 || pref.Weight > 100 {
			return fmt.Errorf("%s.preferred_during_scheduling[%d].weight %d out of range [1, 100]", field, i, pref.Weight)
		}
		if err := validateContainerAffinityTerm(pref.Term, fmt.Sprintf("%s.preferred_during_scheduling[%d].term", field, i)); err != nil {
			return err
		}
	}
	return nil
}

func validateAffinitySpec(aff *AffinitySpec) error {
	if aff == nil {
		return nil
	}
	if na := aff.NodeAffinity; na != nil {
		for i, term := range na.RequiredDuringScheduling {
			if err := validateNodeSelectorTerm(term, fmt.Sprintf("affinity.node_affinity.required_during_scheduling[%d]", i)); err != nil {
				return err
			}
		}
		for i, pref := range na.PreferredDuringScheduling {
			if pref.Weight < 1 || pref.Weight > 100 {
				return fmt.Errorf("affinity.node_affinity.preferred_during_scheduling[%d].weight %d out of range [1, 100]", i, pref.Weight)
			}
			if err := validateNodeSelectorTerm(pref.Preference, fmt.Sprintf("affinity.node_affinity.preferred_during_scheduling[%d].preference", i)); err != nil {
				return err
			}
		}
	}
	if err := validateContainerAffinityRule(aff.ContainerAffinity, "affinity.container_affinity"); err != nil {
		return err
	}
	if err := validateContainerAffinityRule(aff.ContainerAntiAffinity, "affinity.container_anti_affinity"); err != nil {
		return err
	}
	return nil
}

// NormalizeDeploymentRevisionLimit 校验并规范化历史修订保留上限：0 补全为默认 10，其余必须在 [2, 50] 内。
func NormalizeDeploymentRevisionLimit(limit int32) (int32, error) {
	if limit == 0 {
		return DefaultDeploymentRevisionHistoryLimit, nil
	}
	if limit < MinDeploymentRevisionHistoryLimit || limit > MaxDeploymentRevisionHistoryLimit {
		return 0, fmt.Errorf("revision_history_limit %d out of range [%d, %d]", limit, MinDeploymentRevisionHistoryLimit, MaxDeploymentRevisionHistoryLimit)
	}
	return limit, nil
}

func validateDeploymentStrategy(raw DeploymentStrategy) (DeploymentStrategy, error) {
	switch raw.Type {
	case "", StrategyRollingUpdate:
		if raw.RollingUpdate != nil {
			if raw.RollingUpdate.MaxUnavailable != nil && *raw.RollingUpdate.MaxUnavailable < 0 {
				return DeploymentStrategy{}, fmt.Errorf("rolling_update.max_unavailable must be >= 0, got %d", *raw.RollingUpdate.MaxUnavailable)
			}
			if raw.RollingUpdate.MaxSurge != nil && *raw.RollingUpdate.MaxSurge < 0 {
				return DeploymentStrategy{}, fmt.Errorf("rolling_update.max_surge must be >= 0, got %d", *raw.RollingUpdate.MaxSurge)
			}
		}
		norm := raw.Normalized()
		if *norm.RollingUpdate.MaxUnavailable == 0 && *norm.RollingUpdate.MaxSurge == 0 {
			return DeploymentStrategy{}, errors.New("rolling_update max_unavailable and max_surge cannot both be 0")
		}
		return norm, nil
	case StrategyRecreate:
		return raw.Normalized(), nil
	default:
		return DeploymentStrategy{}, fmt.Errorf("invalid deployment strategy type %q", raw.Type)
	}
}

// applyDeploymentTemplateDefaults 在 Deployment 语义下补全长驻服务默认重启策略与 app 标签。
func applyDeploymentTemplateDefaults(name string, spec *ContainerSpec) {
	if spec.RestartPolicy == "" {
		spec.RestartPolicy = RestartAlways
		spec.MaxRestarts = 0
	}
	if trimmed := strings.TrimSpace(name); trimmed != "" && spec.Labels["app"] == "" {
		if spec.Labels == nil {
			spec.Labels = make(map[string]string, 1)
		}
		spec.Labels["app"] = trimmed
	}
}

// NormalizeDeploymentTemplate 返回已深拷贝、补全 Deployment 默认值（RestartAlways 与 app 标签）并完成字段规整的模板副本。
func NormalizeDeploymentTemplate(name string, tmpl ContainerSpec) ContainerSpec {
	out := cloneContainerSpec(tmpl).Normalized()
	applyDeploymentTemplateDefaults(name, &out)
	return out
}

// ValidateDeploymentUpdate 复用统一校验与归一化规则校验 Deployment 的策略、历史上限与容器模板（供 UpdateDeployment 直接复用）。
// 注意：必须在调用 Normalized 之前执行 ValidateContainerSpec，防止负探针周期/阈值被默认值静默覆盖。
func ValidateDeploymentUpdate(depName string, strategy DeploymentStrategy, limit int32, tmpl ContainerSpec) (DeploymentStrategy, int32, ContainerSpec, error) {
	if err := validateDeploymentName(depName); err != nil {
		return DeploymentStrategy{}, 0, ContainerSpec{}, err
	}
	normStrategy, err := validateDeploymentStrategy(strategy)
	if err != nil {
		return DeploymentStrategy{}, 0, ContainerSpec{}, err
	}
	normLimit, err := NormalizeDeploymentRevisionLimit(limit)
	if err != nil {
		return DeploymentStrategy{}, 0, ContainerSpec{}, err
	}

	candidate := cloneContainerSpec(tmpl)
	if err := validateLabels(candidate.Labels); err != nil {
		return DeploymentStrategy{}, 0, ContainerSpec{}, err
	}
	applyDeploymentTemplateDefaults(depName, &candidate)
	if err := ValidateContainerSpec(candidate); err != nil {
		return DeploymentStrategy{}, 0, ContainerSpec{}, err
	}
	return normStrategy, normLimit, candidate.Normalized(), nil
}

// ValidateDeploymentCreate 校验创建 Deployment 的完整入参（允许 replicas == 0 以支持零副本预创建），并返回归一化后的策略、上限与模板。
func ValidateDeploymentCreate(name string, replicas int32, strategy DeploymentStrategy, limit int32, tmpl ContainerSpec) (DeploymentStrategy, int32, ContainerSpec, error) {
	if replicas < 0 {
		return DeploymentStrategy{}, 0, ContainerSpec{}, fmt.Errorf("deployment replicas must be >= 0, got %d", replicas)
	}
	return ValidateDeploymentUpdate(name, strategy, limit, tmpl)
}

// IsActivePlacementState 判断容器是否仍占据节点调度名额与拓扑域（排除 Pending/Stopped/Failed）。
func IsActivePlacementState(actual ActualState) bool {
	switch actual {
	case ActualScheduled, ActualStarting, ActualRunning, ActualStopping:
		return true
	default:
		return false
	}
}

// MatchLabelSelector 按 Kubernetes 标签语义评估 labels 是否满足 selector（缺失键：In/Exists=false，NotIn/DoesNotExist=true）。
func MatchLabelSelector(selector LabelSelector, labels map[string]string) bool {
	for k, want := range selector.MatchLabels {
		got, exists := labels[k]
		if !exists || got != want {
			return false
		}
	}
	for _, req := range selector.MatchExpressions {
		if !matchLabelSelectorRequirement(req, labels) {
			return false
		}
	}
	return true
}

func matchLabelSelectorRequirement(req LabelSelectorRequirement, labels map[string]string) bool {
	val, exists := labels[req.Key]
	switch req.Operator {
	case LabelOpIn:
		if !exists {
			return false
		}
		return containsString(req.Values, val)
	case LabelOpNotIn:
		if !exists {
			return true
		}
		return !containsString(req.Values, val)
	case LabelOpExists:
		return exists
	case LabelOpDoesNotExist:
		return !exists
	default:
		return false
	}
}

func matchNodeSelectorTerm(term NodeSelectorTerm, nodeLabels map[string]string) bool {
	if len(term.MatchExpressions) == 0 {
		// 空 NodeSelectorTerm 不应意外放行全部节点。
		return false
	}
	for _, req := range term.MatchExpressions {
		if !matchLabelSelectorRequirement(req, nodeLabels) {
			return false
		}
	}
	return true
}

// MatchNodeAffinityRequired 判断节点标签是否满足硬性节点亲和（Term 之间为 OR，Term 内表达式为 AND）。
func MatchNodeAffinityRequired(aff *NodeAffinitySpec, nodeLabels map[string]string) bool {
	if aff == nil || len(aff.RequiredDuringScheduling) == 0 {
		return true
	}
	for _, term := range aff.RequiredDuringScheduling {
		if matchNodeSelectorTerm(term, nodeLabels) {
			return true
		}
	}
	return false
}

// ScoreNodeAffinityPreferred 计算节点在软性节点亲和规则下命中的权重之和与声明总权重之和。
func ScoreNodeAffinityPreferred(aff *NodeAffinitySpec, nodeLabels map[string]string) (matchedWeight, totalWeight int32) {
	if aff == nil || len(aff.PreferredDuringScheduling) == 0 {
		return 0, 0
	}
	for _, pref := range aff.PreferredDuringScheduling {
		if pref.Weight <= 0 {
			continue
		}
		totalWeight += pref.Weight
		if matchNodeSelectorTerm(pref.Preference, nodeLabels) {
			matchedWeight += pref.Weight
		}
	}
	return matchedWeight, totalWeight
}

// NodeTopologyValue 返回节点在指定 topoKey 上的拓扑域值；
// 当 topoKey 为 "node" 或 "hostname" 且节点未显式配置同名标签时，回退使用 node.ID。
func NodeTopologyValue(node NodeRecord, topoKey string) (string, bool) {
	val := strings.TrimSpace(node.Labels[topoKey])
	if val != "" {
		return val, true
	}
	if (topoKey == "node" || topoKey == "hostname") && node.ID != "" {
		return node.ID, true
	}
	return "", false
}

// MatchContainerAffinityTerm 评估候选节点相对活跃容器集合 activePeers 是否满足单条亲和（anti=false）或反亲和（anti=true）规则。
// 调用方负责预先排除待调度容器自身；当 targetNode 缺失 TopologyKey 时，亲和与反亲和均严格返回 false。
func MatchContainerAffinityTerm(term ContainerAffinityTerm, targetNode NodeRecord, activePeers []ContainerRecord, nodesByID map[string]NodeRecord, anti bool) bool {
	targetTopo, ok := NodeTopologyValue(targetNode, term.TopologyKey)
	if !ok {
		return false
	}
	for _, peer := range activePeers {
		if peer.NodeID == "" || !IsActivePlacementState(peer.ActualState) {
			continue
		}
		if !MatchLabelSelector(term.LabelSelector, peer.Spec.Labels) {
			continue
		}
		peerNode, exists := nodesByID[peer.NodeID]
		if !exists {
			continue
		}
		peerTopo, hasTopo := NodeTopologyValue(peerNode, term.TopologyKey)
		if !hasTopo {
			continue
		}
		if peerTopo == targetTopo {
			return !anti
		}
	}
	return anti
}

func tolerationMatchesTaint(tol Toleration, taint Taint) bool {
	if tol.Effect != "" && tol.Effect != taint.Effect {
		return false
	}
	op := tol.Operator
	if op == "" {
		op = TolerationOpEqual
	}
	if tol.Key == "" {
		return op == TolerationOpExists
	}
	if tol.Key != taint.Key {
		return false
	}
	switch op {
	case TolerationOpExists:
		return true
	case TolerationOpEqual:
		return tol.Value == taint.Value
	default:
		return false
	}
}

// effectiveTolerationForTaint 计算单个污点在所有匹配容忍项中的最宽松语义：
// 只要任一匹配项 TolerationSeconds == nil，即视为无限期容忍；否则取所有匹配有限宽限中的最大值。
func effectiveTolerationForTaint(taint Taint, tolerations []Toleration) (matched bool, infinite bool, maxSec int64) {
	for _, tol := range tolerations {
		if !tolerationMatchesTaint(tol, taint) {
			continue
		}
		matched = true
		if tol.TolerationSeconds == nil {
			return true, true, 0
		}
		if *tol.TolerationSeconds > maxSec {
			maxSec = *tol.TolerationSeconds
		}
	}
	return matched, false, maxSec
}

// MatchNodeTaintsForSchedule 在调度过滤阶段检查容器能否容忍节点污点，并统计未容忍的 PreferNoSchedule 数量。
// 对 NoExecute 污点，若最宽松匹配容忍宽限为 0 秒，则在调度期直接拒绝，避免落地即被秒驱逐引发调度活锁。
func MatchNodeTaintsForSchedule(taints []Taint, tolerations []Toleration) (ok bool, untoleratedPreferNoSchedule int) {
	for _, taint := range taints {
		switch taint.Effect {
		case TaintEffectNoSchedule:
			matched, _, _ := effectiveTolerationForTaint(taint, tolerations)
			if !matched {
				return false, 0
			}
		case TaintEffectNoExecute:
			matched, infinite, maxSec := effectiveTolerationForTaint(taint, tolerations)
			if !matched || (!infinite && maxSec == 0) {
				return false, 0
			}
		case TaintEffectPreferNoSchedule:
			matched, _, _ := effectiveTolerationForTaint(taint, tolerations)
			if !matched {
				untoleratedPreferNoSchedule++
			}
		}
	}
	return true, untoleratedPreferNoSchedule
}

// EvaluateNoExecuteTaints 汇总节点全部 NoExecute 污点对在运行容器的生效容忍结果：
// 任一污点未匹配返回 (false, nil)；全部匹配但存在有限宽限时返回所有有限污点中的最严最小值 minTolSec。
func EvaluateNoExecuteTaints(taints []Taint, tolerations []Toleration) (allTolerated bool, minTolSec *int64) {
	for _, taint := range taints {
		if taint.Effect != TaintEffectNoExecute {
			continue
		}
		matched, infinite, maxSec := effectiveTolerationForTaint(taint, tolerations)
		if !matched {
			return false, nil
		}
		if infinite {
			continue
		}
		if minTolSec == nil || maxSec < *minTolSec {
			v := maxSec
			minTolSec = &v
		}
	}
	return true, minTolSec
}

// CloneTaints 返回污点切片的独立副本，空输入统一返回 nil。
func CloneTaints(in []Taint) []Taint {
	if len(in) == 0 {
		return nil
	}
	out := make([]Taint, len(in))
	copy(out, in)
	return out
}

// CloneTolerations 返回深拷贝 TolerationSeconds 指针的容忍度切片，空输入统一返回 nil。
func CloneTolerations(in []Toleration) []Toleration {
	if len(in) == 0 {
		return nil
	}
	out := make([]Toleration, len(in))
	for i, tol := range in {
		out[i] = tol
		if tol.TolerationSeconds != nil {
			v := *tol.TolerationSeconds
			out[i].TolerationSeconds = &v
		}
	}
	return out
}

func normalizeTolerations(in []Toleration) []Toleration {
	out := CloneTolerations(in)
	for i := range out {
		if out[i].Operator == "" {
			out[i].Operator = TolerationOpEqual
		}
	}
	return out
}

// CloneAffinitySpec 返回 AffinitySpec 的全深度副本（覆盖嵌套切片、Map 与指针），保留空子对象以供校验前使用。
func CloneAffinitySpec(in *AffinitySpec) *AffinitySpec {
	if in == nil {
		return nil
	}
	out := &AffinitySpec{}
	if in.NodeAffinity != nil {
		na := &NodeAffinitySpec{}
		if len(in.NodeAffinity.RequiredDuringScheduling) > 0 {
			na.RequiredDuringScheduling = make([]NodeSelectorTerm, len(in.NodeAffinity.RequiredDuringScheduling))
			for i, term := range in.NodeAffinity.RequiredDuringScheduling {
				na.RequiredDuringScheduling[i] = cloneNodeSelectorTerm(term)
			}
		}
		if len(in.NodeAffinity.PreferredDuringScheduling) > 0 {
			na.PreferredDuringScheduling = make([]PreferredSchedulingTerm, len(in.NodeAffinity.PreferredDuringScheduling))
			for i, pref := range in.NodeAffinity.PreferredDuringScheduling {
				na.PreferredDuringScheduling[i] = PreferredSchedulingTerm{
					Weight:     pref.Weight,
					Preference: cloneNodeSelectorTerm(pref.Preference),
				}
			}
		}
		out.NodeAffinity = na
	}
	if in.ContainerAffinity != nil {
		out.ContainerAffinity = cloneContainerAffinityRule(in.ContainerAffinity)
	}
	if in.ContainerAntiAffinity != nil {
		out.ContainerAntiAffinity = cloneContainerAffinityRule(in.ContainerAntiAffinity)
	}
	return out
}

// normalizeAffinitySpec 在深拷贝基础上递归折叠空的亲和子规则与空根对象为 nil，
// 防止 "affinity":{} 等空结构泄漏进持久化 JSON 或引发 SpecHash 漂移。
func normalizeAffinitySpec(in *AffinitySpec) *AffinitySpec {
	out := CloneAffinitySpec(in)
	if out == nil {
		return nil
	}
	if out.NodeAffinity != nil &&
		len(out.NodeAffinity.RequiredDuringScheduling) == 0 &&
		len(out.NodeAffinity.PreferredDuringScheduling) == 0 {
		out.NodeAffinity = nil
	}
	if out.ContainerAffinity != nil &&
		len(out.ContainerAffinity.RequiredDuringScheduling) == 0 &&
		len(out.ContainerAffinity.PreferredDuringScheduling) == 0 {
		out.ContainerAffinity = nil
	}
	if out.ContainerAntiAffinity != nil &&
		len(out.ContainerAntiAffinity.RequiredDuringScheduling) == 0 &&
		len(out.ContainerAntiAffinity.PreferredDuringScheduling) == 0 {
		out.ContainerAntiAffinity = nil
	}
	if out.NodeAffinity == nil && out.ContainerAffinity == nil && out.ContainerAntiAffinity == nil {
		return nil
	}
	return out
}

func cloneNodeSelectorTerm(in NodeSelectorTerm) NodeSelectorTerm {
	if len(in.MatchExpressions) == 0 {
		return NodeSelectorTerm{}
	}
	exprs := make([]LabelSelectorRequirement, len(in.MatchExpressions))
	for i, req := range in.MatchExpressions {
		exprs[i] = LabelSelectorRequirement{
			Key:      req.Key,
			Operator: req.Operator,
			Values:   cloneStringSlice(req.Values),
		}
	}
	return NodeSelectorTerm{MatchExpressions: exprs}
}

func cloneLabelSelector(in LabelSelector) LabelSelector {
	out := LabelSelector{
		MatchLabels: cloneStringMap(in.MatchLabels),
	}
	if len(in.MatchExpressions) > 0 {
		out.MatchExpressions = make([]LabelSelectorRequirement, len(in.MatchExpressions))
		for i, req := range in.MatchExpressions {
			out.MatchExpressions[i] = LabelSelectorRequirement{
				Key:      req.Key,
				Operator: req.Operator,
				Values:   cloneStringSlice(req.Values),
			}
		}
	}
	return out
}

func cloneContainerAffinityTerm(in ContainerAffinityTerm) ContainerAffinityTerm {
	return ContainerAffinityTerm{
		LabelSelector: cloneLabelSelector(in.LabelSelector),
		TopologyKey:   in.TopologyKey,
	}
}

func cloneContainerAffinityRule(in *ContainerAffinityRule) *ContainerAffinityRule {
	if in == nil {
		return nil
	}
	out := &ContainerAffinityRule{}
	if len(in.RequiredDuringScheduling) > 0 {
		out.RequiredDuringScheduling = make([]ContainerAffinityTerm, len(in.RequiredDuringScheduling))
		for i, term := range in.RequiredDuringScheduling {
			out.RequiredDuringScheduling[i] = cloneContainerAffinityTerm(term)
		}
	}
	if len(in.PreferredDuringScheduling) > 0 {
		out.PreferredDuringScheduling = make([]WeightedContainerAffinityTerm, len(in.PreferredDuringScheduling))
		for i, pref := range in.PreferredDuringScheduling {
			out.PreferredDuringScheduling[i] = WeightedContainerAffinityTerm{
				Weight: pref.Weight,
				Term:   cloneContainerAffinityTerm(pref.Term),
			}
		}
	}
	return out
}

func cloneDeploymentStrategy(in DeploymentStrategy) DeploymentStrategy {
	out := DeploymentStrategy{Type: in.Type}
	if in.RollingUpdate != nil {
		ru := &RollingUpdateStrategy{}
		if in.RollingUpdate.MaxUnavailable != nil {
			v := *in.RollingUpdate.MaxUnavailable
			ru.MaxUnavailable = &v
		}
		if in.RollingUpdate.MaxSurge != nil {
			v := *in.RollingUpdate.MaxSurge
			ru.MaxSurge = &v
		}
		out.RollingUpdate = ru
	}
	return out
}

// cloneContainerSpec 执行纯深拷贝而不改写默认值，避免校验前或快照读取时悄悄填充默认字段。
func cloneContainerSpec(in ContainerSpec) ContainerSpec {
	out := in
	out.Command = cloneStringSlice(in.Command)
	out.Args = cloneStringSlice(in.Args)
	out.Env = cloneStringMap(in.Env)
	out.NodeSelector = cloneStringMap(in.NodeSelector)
	out.Labels = cloneStringMap(in.Labels)
	if len(in.Ports) > 0 {
		out.Ports = make([]PortMapping, len(in.Ports))
		copy(out.Ports, in.Ports)
	} else {
		out.Ports = nil
	}
	if in.LivenessProbe != nil {
		p := *in.LivenessProbe
		p.Command = cloneStringSlice(in.LivenessProbe.Command)
		out.LivenessProbe = &p
	}
	if in.ReadinessProbe != nil {
		p := *in.ReadinessProbe
		p.Command = cloneStringSlice(in.ReadinessProbe.Command)
		out.ReadinessProbe = &p
	}
	if len(in.Volumes) > 0 {
		out.Volumes = make([]VolumeMount, len(in.Volumes))
		copy(out.Volumes, in.Volumes)
	} else {
		out.Volumes = nil
	}
	if in.Security != nil {
		sec := *in.Security
		if in.Security.NoNewPrivs != nil {
			v := *in.Security.NoNewPrivs
			sec.NoNewPrivs = &v
		}
		sec.CapDrop = cloneStringSlice(in.Security.CapDrop)
		sec.CapAdd = cloneStringSlice(in.Security.CapAdd)
		out.Security = &sec
	}
	out.Affinity = CloneAffinitySpec(in.Affinity)
	out.Tolerations = CloneTolerations(in.Tolerations)
	return out
}

// CloneDeploymentRecord 返回 DeploymentRecord 的全深度副本（覆盖 Strategy、Template 与全部 Revisions）。
func CloneDeploymentRecord(d DeploymentRecord) DeploymentRecord {
	out := d
	out.Strategy = cloneDeploymentStrategy(d.Strategy)
	out.Template = cloneContainerSpec(d.Template)
	if len(d.Revisions) > 0 {
		out.Revisions = make([]DeploymentRevision, len(d.Revisions))
		for i, rev := range d.Revisions {
			out.Revisions[i] = rev
			out.Revisions[i].Template = cloneContainerSpec(rev.Template)
		}
	} else {
		out.Revisions = nil
	}
	return out
}

// NormalizeDeploymentRecord 返回已深拷贝且命名空间已归一化（空值补全为 DefaultNamespace）的 DeploymentRecord。
// 与 CloneDeploymentRecord 区分开，防止在持久化读取历史空命名空间记录时提前写入 "default" 破坏 omitempty 兼容。
func NormalizeDeploymentRecord(d DeploymentRecord) DeploymentRecord {
	out := CloneDeploymentRecord(d)
	out.Namespace = NormalizeNamespace(out.Namespace)
	return out
}

func cloneStringSlice(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	out := make([]string, len(in))
	copy(out, in)
	return out
}

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func containsString(items []string, target string) bool {
	for _, s := range items {
		if s == target {
			return true
		}
	}
	return false
}
