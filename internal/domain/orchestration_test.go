package domain

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"
)

func int32Ptr(v int32) *int32 { return &v }
func int64Ptr(v int64) *int64 { return &v }

func TestValidateTaintAndApplyNodeTaints(t *testing.T) {
	validTaints := []Taint{
		{Key: "dedicated", Value: "gpu", Effect: TaintEffectNoSchedule},
		{Key: "node-role.kubernetes.io/control-plane", Value: "", Effect: TaintEffectPreferNoSchedule},
		{Key: "maintenance", Value: "true", Effect: TaintEffectNoExecute},
	}
	for _, taint := range validTaints {
		if err := ValidateTaint(taint); err != nil {
			t.Fatalf("expected valid taint %+v to pass, got %v", taint, err)
		}
	}

	invalidTaints := []struct {
		name  string
		taint Taint
	}{
		{name: "empty key", taint: Taint{Key: "", Effect: TaintEffectNoSchedule}},
		{name: "whitespace key", taint: Taint{Key: "   ", Effect: TaintEffectNoSchedule}},
		{name: "leading space key", taint: Taint{Key: " gpu", Effect: TaintEffectNoSchedule}},
		{name: "internal space key", taint: Taint{Key: "gpu node", Effect: TaintEffectNoSchedule}},
		{name: "key with equals", taint: Taint{Key: "gpu=true", Effect: TaintEffectNoSchedule}},
		{name: "key with colon", taint: Taint{Key: "gpu:fast", Effect: TaintEffectNoSchedule}},
		{name: "key with control char", taint: Taint{Key: "gpu\nnode", Effect: TaintEffectNoSchedule}},
		{name: "invalid effect", taint: Taint{Key: "gpu", Effect: TaintEffect("Evict")}},
		{name: "empty effect", taint: Taint{Key: "gpu", Effect: ""}},
	}
	for _, tc := range invalidTaints {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateTaint(tc.taint); err == nil {
				t.Fatalf("expected taint %+v to fail validation, got nil", tc.taint)
			}
		})
	}

	existing := []Taint{
		{Key: "zone", Value: "a", Effect: TaintEffectNoSchedule},
		{Key: "gpu", Value: "old", Effect: TaintEffectNoSchedule},
		{Key: "gpu", Value: "exec-old", Effect: TaintEffectNoExecute},
		{Key: "disk", Value: "hdd", Effect: TaintEffectPreferNoSchedule},
		{Key: "gpu", Value: "dup-last-wins", Effect: TaintEffectNoSchedule},
	}
	existingSnapshot := CloneTaints(existing)

	// 先删后增：删除全部 zone effect、精确删除 (disk, PreferNoSchedule)，
	// 删除全部 gpu 后重新写入 (gpu, NoSchedule)=new，验证确定性字典序输出。
	got, err := ApplyNodeTaints(
		existing,
		[]Taint{
			{Key: "gpu", Value: "new", Effect: TaintEffectNoSchedule},
			{Key: "alpha", Value: "1", Effect: TaintEffectNoExecute},
			{Key: "alpha", Value: "2", Effect: TaintEffectNoExecute}, // 同批次重复 upsert 取最新值
		},
		[]Taint{
			{Key: "zone", Effect: ""},
			{Key: "disk", Effect: TaintEffectPreferNoSchedule},
			{Key: "gpu", Effect: ""},
		},
	)
	if err != nil {
		t.Fatalf("ApplyNodeTaints unexpected error: %v", err)
	}
	want := []Taint{
		{Key: "alpha", Value: "2", Effect: TaintEffectNoExecute},
		{Key: "gpu", Value: "new", Effect: TaintEffectNoSchedule},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ApplyNodeTaints got %+v, want %+v", got, want)
	}
	if !reflect.DeepEqual(existing, existingSnapshot) {
		t.Fatalf("ApplyNodeTaints mutated existing slice: got %+v", existing)
	}

	// 全部移除后应返回 nil，确保 omitempty 省略 JSON 字段。
	cleared, err := ApplyNodeTaints(
		[]Taint{{Key: "gpu", Value: "v", Effect: TaintEffectNoSchedule}},
		nil,
		[]Taint{{Key: "gpu", Effect: TaintEffectNoSchedule}},
	)
	if err != nil {
		t.Fatalf("ApplyNodeTaints clear error: %v", err)
	}
	if cleared != nil {
		t.Fatalf("expected nil slice after removing all taints, got %+v", cleared)
	}

	// 非法 remove / upsert 必须拒绝。
	if _, err := ApplyNodeTaints(existing, nil, []Taint{{Key: "", Effect: TaintEffectNoSchedule}}); err == nil {
		t.Fatal("expected invalid remove key to fail")
	}
	if _, err := ApplyNodeTaints(existing, nil, []Taint{{Key: "gpu", Effect: TaintEffect("Bad")}}); err == nil {
		t.Fatal("expected invalid remove effect to fail")
	}
	if _, err := ApplyNodeTaints(existing, []Taint{{Key: "gpu=1", Effect: TaintEffectNoSchedule}}, nil); err == nil {
		t.Fatal("expected invalid upsert taint to fail")
	}
}

func TestValidateContainerSpecPhase6Orchestration(t *testing.T) {
	base := func() ContainerSpec {
		return ContainerSpec{
			Image:         "alpine:3.19",
			Resources:     ResourceSpec{CPUMillis: 500, MemoryMB: 256},
			RestartPolicy: RestartAlways,
		}
	}

	// 合法全量编排配置应通过校验，且空 Operator 规范化为 Equal。
	valid := base()
	valid.Labels = map[string]string{"app": "api", "tier": ""}
	valid.Tolerations = []Toleration{
		{Key: "gpu", Value: "true", Effect: TaintEffectNoSchedule}, // Operator="" -> Equal
		{Key: "", Operator: TolerationOpExists, Effect: TaintEffectNoExecute, TolerationSeconds: int64Ptr(30)},
		{Key: "maint", Operator: TolerationOpExists, Effect: "", TolerationSeconds: int64Ptr(0)},
	}
	valid.Affinity = &AffinitySpec{
		NodeAffinity: &NodeAffinitySpec{
			RequiredDuringScheduling: []NodeSelectorTerm{
				{MatchExpressions: []LabelSelectorRequirement{{Key: "zone", Operator: LabelOpIn, Values: []string{"az1", "az2"}}}},
			},
			PreferredDuringScheduling: []PreferredSchedulingTerm{
				{Weight: 100, Preference: NodeSelectorTerm{MatchExpressions: []LabelSelectorRequirement{{Key: "ssd", Operator: LabelOpExists}}}},
			},
		},
		ContainerAffinity: &ContainerAffinityRule{
			RequiredDuringScheduling: []ContainerAffinityTerm{
				{LabelSelector: LabelSelector{MatchLabels: map[string]string{"app": "cache"}}, TopologyKey: "zone"},
			},
		},
		ContainerAntiAffinity: &ContainerAffinityRule{
			PreferredDuringScheduling: []WeightedContainerAffinityTerm{
				{
					Weight: 1,
					Term: ContainerAffinityTerm{
						LabelSelector: LabelSelector{MatchExpressions: []LabelSelectorRequirement{{Key: "app", Operator: LabelOpIn, Values: []string{"api"}}}},
						TopologyKey:   "node",
					},
				},
			},
		},
	}
	if err := ValidateContainerSpec(valid); err != nil {
		t.Fatalf("expected valid orchestration spec to pass, got %v", err)
	}
	norm := valid.Normalized()
	if norm.Tolerations[0].Operator != TolerationOpEqual {
		t.Fatalf("expected empty toleration operator to normalize to Equal, got %q", norm.Tolerations[0].Operator)
	}
	if valid.Tolerations[0].Operator != "" {
		t.Fatalf("Normalized must not mutate original toleration operator, got %q", valid.Tolerations[0].Operator)
	}
	*norm.Tolerations[1].TolerationSeconds = 99
	if *valid.Tolerations[1].TolerationSeconds != 30 {
		t.Fatalf("Normalized must deep-copy TolerationSeconds pointer, original=%d", *valid.Tolerations[1].TolerationSeconds)
	}
	norm.Labels["app"] = "mutated"
	if valid.Labels["app"] != "api" {
		t.Fatalf("Normalized must deep-copy Labels map, original=%q", valid.Labels["app"])
	}
	norm.Affinity.NodeAffinity.RequiredDuringScheduling[0].MatchExpressions[0].Values[0] = "az9"
	if valid.Affinity.NodeAffinity.RequiredDuringScheduling[0].MatchExpressions[0].Values[0] != "az1" {
		t.Fatal("Normalized must deep-copy AffinitySpec nested slices")
	}

	// 空 map/slice 应规范为 nil 以维持规范表示一致性。
	emptyPhase6 := base()
	emptyPhase6.Labels = map[string]string{}
	emptyPhase6.Tolerations = []Toleration{}
	normEmpty := emptyPhase6.Normalized()
	if normEmpty.Labels != nil || normEmpty.Tolerations != nil {
		t.Fatalf("expected empty Labels/Tolerations to normalize to nil, got labels=%v tols=%v", normEmpty.Labels, normEmpty.Tolerations)
	}

	invalidCases := []struct {
		name   string
		mutate func(*ContainerSpec)
	}{
		{name: "empty label key", mutate: func(s *ContainerSpec) { s.Labels = map[string]string{"": "v"} }},
		{name: "label key with equals", mutate: func(s *ContainerSpec) { s.Labels = map[string]string{"a=b": "v"} }},
		{name: "label key with colon", mutate: func(s *ContainerSpec) { s.Labels = map[string]string{"a:b": "v"} }},
		{name: "label key with space", mutate: func(s *ContainerSpec) { s.Labels = map[string]string{"a b": "v"} }},
		{name: "toleration empty key with Equal", mutate: func(s *ContainerSpec) {
			s.Tolerations = []Toleration{{Key: "", Operator: TolerationOpEqual}}
		}},
		{name: "toleration empty key with implicit Equal", mutate: func(s *ContainerSpec) {
			s.Tolerations = []Toleration{{Key: ""}}
		}},
		{name: "toleration Exists with non-empty value", mutate: func(s *ContainerSpec) {
			s.Tolerations = []Toleration{{Key: "gpu", Operator: TolerationOpExists, Value: "true"}}
		}},
		{name: "toleration invalid operator", mutate: func(s *ContainerSpec) {
			s.Tolerations = []Toleration{{Key: "gpu", Operator: TolerationOperator("Like")}}
		}},
		{name: "toleration invalid key", mutate: func(s *ContainerSpec) {
			s.Tolerations = []Toleration{{Key: "gpu=1", Operator: TolerationOpExists}}
		}},
		{name: "toleration invalid effect", mutate: func(s *ContainerSpec) {
			s.Tolerations = []Toleration{{Key: "gpu", Operator: TolerationOpExists, Effect: TaintEffect("Drop")}}
		}},
		{name: "toleration seconds with NoSchedule", mutate: func(s *ContainerSpec) {
			s.Tolerations = []Toleration{{Key: "gpu", Operator: TolerationOpExists, Effect: TaintEffectNoSchedule, TolerationSeconds: int64Ptr(10)}}
		}},
		{name: "toleration seconds with PreferNoSchedule", mutate: func(s *ContainerSpec) {
			s.Tolerations = []Toleration{{Key: "gpu", Operator: TolerationOpExists, Effect: TaintEffectPreferNoSchedule, TolerationSeconds: int64Ptr(10)}}
		}},
		{name: "negative toleration seconds", mutate: func(s *ContainerSpec) {
			s.Tolerations = []Toleration{{Key: "gpu", Operator: TolerationOpExists, Effect: TaintEffectNoExecute, TolerationSeconds: int64Ptr(-1)}}
		}},
		{name: "node affinity empty term", mutate: func(s *ContainerSpec) {
			s.Affinity = &AffinitySpec{NodeAffinity: &NodeAffinitySpec{RequiredDuringScheduling: []NodeSelectorTerm{{}}}}
		}},
		{name: "node affinity preferred weight 0", mutate: func(s *ContainerSpec) {
			s.Affinity = &AffinitySpec{NodeAffinity: &NodeAffinitySpec{PreferredDuringScheduling: []PreferredSchedulingTerm{
				{Weight: 0, Preference: NodeSelectorTerm{MatchExpressions: []LabelSelectorRequirement{{Key: "k", Operator: LabelOpExists}}}},
			}}}
		}},
		{name: "node affinity preferred weight 101", mutate: func(s *ContainerSpec) {
			s.Affinity = &AffinitySpec{NodeAffinity: &NodeAffinitySpec{PreferredDuringScheduling: []PreferredSchedulingTerm{
				{Weight: 101, Preference: NodeSelectorTerm{MatchExpressions: []LabelSelectorRequirement{{Key: "k", Operator: LabelOpExists}}}},
			}}}
		}},
		{name: "node affinity invalid operator", mutate: func(s *ContainerSpec) {
			s.Affinity = &AffinitySpec{NodeAffinity: &NodeAffinitySpec{RequiredDuringScheduling: []NodeSelectorTerm{
				{MatchExpressions: []LabelSelectorRequirement{{Key: "k", Operator: LabelSelectorOperator("Match"), Values: []string{"v"}}}},
			}}}
		}},
		{name: "label selector In without values", mutate: func(s *ContainerSpec) {
			s.Affinity = &AffinitySpec{NodeAffinity: &NodeAffinitySpec{RequiredDuringScheduling: []NodeSelectorTerm{
				{MatchExpressions: []LabelSelectorRequirement{{Key: "k", Operator: LabelOpIn}}},
			}}}
		}},
		{name: "label selector NotIn with empty value", mutate: func(s *ContainerSpec) {
			s.Affinity = &AffinitySpec{NodeAffinity: &NodeAffinitySpec{RequiredDuringScheduling: []NodeSelectorTerm{
				{MatchExpressions: []LabelSelectorRequirement{{Key: "k", Operator: LabelOpNotIn, Values: []string{"a", "  "}}}},
			}}}
		}},
		{name: "label selector Exists with values", mutate: func(s *ContainerSpec) {
			s.Affinity = &AffinitySpec{NodeAffinity: &NodeAffinitySpec{RequiredDuringScheduling: []NodeSelectorTerm{
				{MatchExpressions: []LabelSelectorRequirement{{Key: "k", Operator: LabelOpExists, Values: []string{"v"}}}},
			}}}
		}},
		{name: "label selector DoesNotExist with values", mutate: func(s *ContainerSpec) {
			s.Affinity = &AffinitySpec{NodeAffinity: &NodeAffinitySpec{RequiredDuringScheduling: []NodeSelectorTerm{
				{MatchExpressions: []LabelSelectorRequirement{{Key: "k", Operator: LabelOpDoesNotExist, Values: []string{"v"}}}},
			}}}
		}},
		{name: "container affinity empty topology key", mutate: func(s *ContainerSpec) {
			s.Affinity = &AffinitySpec{ContainerAffinity: &ContainerAffinityRule{RequiredDuringScheduling: []ContainerAffinityTerm{
				{LabelSelector: LabelSelector{MatchLabels: map[string]string{"app": "a"}}, TopologyKey: ""},
			}}}
		}},
		{name: "container affinity empty selector", mutate: func(s *ContainerSpec) {
			s.Affinity = &AffinitySpec{ContainerAffinity: &ContainerAffinityRule{RequiredDuringScheduling: []ContainerAffinityTerm{
				{TopologyKey: "node"},
			}}}
		}},
		{name: "container anti affinity invalid weight", mutate: func(s *ContainerSpec) {
			s.Affinity = &AffinitySpec{ContainerAntiAffinity: &ContainerAffinityRule{PreferredDuringScheduling: []WeightedContainerAffinityTerm{
				{Weight: -5, Term: ContainerAffinityTerm{LabelSelector: LabelSelector{MatchLabels: map[string]string{"app": "a"}}, TopologyKey: "node"}},
			}}}
		}},
		{name: "container affinity invalid match label key", mutate: func(s *ContainerSpec) {
			s.Affinity = &AffinitySpec{ContainerAffinity: &ContainerAffinityRule{RequiredDuringScheduling: []ContainerAffinityTerm{
				{LabelSelector: LabelSelector{MatchLabels: map[string]string{"a=b": "v"}}, TopologyKey: "node"},
			}}}
		}},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			s := base()
			tc.mutate(&s)
			if err := ValidateContainerSpec(s); err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
		})
	}
}

func TestMatchLabelSelectorMissingKeySemantics(t *testing.T) {
	labels := map[string]string{"env": "prod", "empty": ""}
	cases := []struct {
		name string
		sel  LabelSelector
		want bool
	}{
		{name: "in_missing", sel: LabelSelector{MatchExpressions: []LabelSelectorRequirement{{Key: "disk", Operator: LabelOpIn, Values: []string{"ssd"}}}}, want: false},
		{name: "exists_missing", sel: LabelSelector{MatchExpressions: []LabelSelectorRequirement{{Key: "disk", Operator: LabelOpExists}}}, want: false},
		{name: "notin_missing", sel: LabelSelector{MatchExpressions: []LabelSelectorRequirement{{Key: "disk", Operator: LabelOpNotIn, Values: []string{"hdd"}}}}, want: true},
		{name: "doesnotexist_missing", sel: LabelSelector{MatchExpressions: []LabelSelectorRequirement{{Key: "disk", Operator: LabelOpDoesNotExist}}}, want: true},
		{name: "match_label_missing_vs_empty", sel: LabelSelector{MatchLabels: map[string]string{"missing": ""}}, want: false},
		{name: "match_label_present_empty", sel: LabelSelector{MatchLabels: map[string]string{"empty": ""}}, want: true},
		{name: "exists_present_empty", sel: LabelSelector{MatchExpressions: []LabelSelectorRequirement{{Key: "empty", Operator: LabelOpExists}}}, want: true},
		{name: "doesnotexist_present_empty", sel: LabelSelector{MatchExpressions: []LabelSelectorRequirement{{Key: "empty", Operator: LabelOpDoesNotExist}}}, want: false},
		{name: "in_present_match", sel: LabelSelector{MatchExpressions: []LabelSelectorRequirement{{Key: "env", Operator: LabelOpIn, Values: []string{"staging", "prod"}}}}, want: true},
		{name: "notin_present_match", sel: LabelSelector{MatchExpressions: []LabelSelectorRequirement{{Key: "env", Operator: LabelOpNotIn, Values: []string{"staging", "prod"}}}}, want: false},
		{name: "unknown_op", sel: LabelSelector{MatchExpressions: []LabelSelectorRequirement{{Key: "env", Operator: LabelSelectorOperator("Unknown")}}}, want: false},
	}
	for _, tc := range cases {
		if got := MatchLabelSelector(tc.sel, labels); got != tc.want {
			t.Fatalf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestMatchNodeAffinityAndContainerAffinity(t *testing.T) {
	nodeAff := &NodeAffinitySpec{
		RequiredDuringScheduling: []NodeSelectorTerm{
			{MatchExpressions: []LabelSelectorRequirement{{Key: "zone", Operator: LabelOpIn, Values: []string{"az1"}}}},
			{MatchExpressions: []LabelSelectorRequirement{
				{Key: "zone", Operator: LabelOpIn, Values: []string{"az2"}},
				{Key: "gpu", Operator: LabelOpExists},
			}},
		},
		PreferredDuringScheduling: []PreferredSchedulingTerm{
			{Weight: 20, Preference: NodeSelectorTerm{MatchExpressions: []LabelSelectorRequirement{{Key: "ssd", Operator: LabelOpExists}}}},
			{Weight: 80, Preference: NodeSelectorTerm{MatchExpressions: []LabelSelectorRequirement{{Key: "tier", Operator: LabelOpIn, Values: []string{"gold"}}}}},
		},
	}
	if !MatchNodeAffinityRequired(nil, nil) {
		t.Fatal("nil NodeAffinity must match")
	}
	if !MatchNodeAffinityRequired(nodeAff, map[string]string{"zone": "az1"}) {
		t.Fatal("first OR term should match az1")
	}
	if MatchNodeAffinityRequired(nodeAff, map[string]string{"zone": "az2"}) {
		t.Fatal("second OR term requires gpu label too")
	}
	if !MatchNodeAffinityRequired(nodeAff, map[string]string{"zone": "az2", "gpu": "a100"}) {
		t.Fatal("second OR term should match az2+gpu")
	}
	if MatchNodeAffinityRequired(&NodeAffinitySpec{RequiredDuringScheduling: []NodeSelectorTerm{{}}}, map[string]string{"zone": "az1"}) {
		t.Fatal("empty NodeSelectorTerm must not match")
	}

	gotMatched, gotTotal := ScoreNodeAffinityPreferred(nodeAff, map[string]string{"ssd": "true"})
	if gotMatched != 20 || gotTotal != 100 {
		t.Fatalf("ScoreNodeAffinityPreferred got (%d, %d), want (20, 100)", gotMatched, gotTotal)
	}
	if m, tot := ScoreNodeAffinityPreferred(nil, nil); m != 0 || tot != 0 {
		t.Fatalf("nil preferred score got (%d, %d), want (0, 0)", m, tot)
	}

	// NodeTopologyValue 测试。
	nNoLabels := NodeRecord{ID: "node-1"}
	if v, ok := NodeTopologyValue(nNoLabels, "node"); !ok || v != "node-1" {
		t.Fatalf("node fallback got (%q, %v), want (node-1, true)", v, ok)
	}
	if v, ok := NodeTopologyValue(nNoLabels, "hostname"); !ok || v != "node-1" {
		t.Fatalf("hostname fallback got (%q, %v), want (node-1, true)", v, ok)
	}
	if v, ok := NodeTopologyValue(nNoLabels, "zone"); ok || v != "" {
		t.Fatalf("missing custom topo got (%q, %v), want (\"\", false)", v, ok)
	}
	nWithLabels := NodeRecord{ID: "node-2", Labels: map[string]string{"hostname": "h-custom", "zone": " az1 "}}
	if v, ok := NodeTopologyValue(nWithLabels, "hostname"); !ok || v != "h-custom" {
		t.Fatalf("explicit hostname got (%q, %v), want (h-custom, true)", v, ok)
	}
	if v, ok := NodeTopologyValue(nWithLabels, "zone"); !ok || v != "az1" {
		t.Fatalf("trimmed zone got (%q, %v), want (az1, true)", v, ok)
	}

	// IsActivePlacementState 全枚举检查。
	for _, st := range []ActualState{ActualScheduled, ActualStarting, ActualRunning, ActualStopping} {
		if !IsActivePlacementState(st) {
			t.Fatalf("expected %s to be active placement state", st)
		}
	}
	for _, st := range []ActualState{ActualPending, ActualStopped, ActualFailed, ActualState("")} {
		if IsActivePlacementState(st) {
			t.Fatalf("expected %s NOT to be active placement state", st)
		}
	}

	// MatchContainerAffinityTerm 检查。
	nodesByID := map[string]NodeRecord{
		"n1": {ID: "n1", Labels: map[string]string{"zone": "az1"}},
		"n2": {ID: "n2", Labels: map[string]string{"zone": "az1"}},
		"n3": {ID: "n3", Labels: map[string]string{"zone": "az2"}},
		"n4": {ID: "n4"}, // 缺少 zone 拓扑标签
	}
	peers := []ContainerRecord{
		{ID: "p-pending", NodeID: "n3", ActualState: ActualPending, Spec: ContainerSpec{Labels: map[string]string{"app": "web"}}},
		{ID: "p-stopped", NodeID: "n3", ActualState: ActualStopped, Spec: ContainerSpec{Labels: map[string]string{"app": "web"}}},
		{ID: "p-failed", NodeID: "n3", ActualState: ActualFailed, Spec: ContainerSpec{Labels: map[string]string{"app": "web"}}},
		{ID: "p-ghost", NodeID: "n-missing", ActualState: ActualRunning, Spec: ContainerSpec{Labels: map[string]string{"app": "web"}}},
		{ID: "p-active", NodeID: "n1", ActualState: ActualScheduled, Spec: ContainerSpec{Labels: map[string]string{"app": "web"}}},
	}
	term := ContainerAffinityTerm{
		LabelSelector: LabelSelector{MatchLabels: map[string]string{"app": "web"}},
		TopologyKey:   "zone",
	}
	// 目标节点缺失 TopologyKey 时，亲和与反亲和都必须返回 false。
	if MatchContainerAffinityTerm(term, nodesByID["n4"], peers, nodesByID, false) {
		t.Fatal("affinity must return false when target node lacks topology key")
	}
	if MatchContainerAffinityTerm(term, nodesByID["n4"], peers, nodesByID, true) {
		t.Fatal("anti-affinity must return false when target node lacks topology key")
	}
	// n2 与 n1 同属 az1，且 p-active 为 Scheduled。
	if !MatchContainerAffinityTerm(term, nodesByID["n2"], peers, nodesByID, false) {
		t.Fatal("expected affinity match in az1")
	}
	if MatchContainerAffinityTerm(term, nodesByID["n2"], peers, nodesByID, true) {
		t.Fatal("expected anti-affinity conflict in az1")
	}
	// n3 在 az2，其上的匹配 peer 全是非活跃态，应视作无同域 peer。
	if MatchContainerAffinityTerm(term, nodesByID["n3"], peers, nodesByID, false) {
		t.Fatal("expected affinity miss in az2 (inactive peers ignored)")
	}
	if !MatchContainerAffinityTerm(term, nodesByID["n3"], peers, nodesByID, true) {
		t.Fatal("expected anti-affinity pass in az2 (inactive peers ignored)")
	}
}

func TestMatchNodeTaintsAndEvaluateNoExecuteTaints(t *testing.T) {
	// NoSchedule 阻止未容忍容器。
	ok, pref := MatchNodeTaintsForSchedule([]Taint{{Key: "gpu", Value: "true", Effect: TaintEffectNoSchedule}}, nil)
	if ok || pref != 0 {
		t.Fatalf("untolerated NoSchedule got (%v, %d), want (false, 0)", ok, pref)
	}
	// Equal 值不匹配仍阻止。
	ok, _ = MatchNodeTaintsForSchedule(
		[]Taint{{Key: "gpu", Value: "a100", Effect: TaintEffectNoSchedule}},
		[]Toleration{{Key: "gpu", Operator: TolerationOpEqual, Value: "t4", Effect: TaintEffectNoSchedule}},
	)
	if ok {
		t.Fatal("mismatched Equal toleration value must not match")
	}
	// 通配容忍放行并消除 PreferNoSchedule 惩罚。
	ok, pref = MatchNodeTaintsForSchedule(
		[]Taint{
			{Key: "gpu", Value: "a100", Effect: TaintEffectNoSchedule},
			{Key: "spot", Value: "true", Effect: TaintEffectPreferNoSchedule},
		},
		[]Toleration{{Key: "", Operator: TolerationOpExists}},
	)
	if !ok || pref != 0 {
		t.Fatalf("wildcard toleration got (%v, %d), want (true, 0)", ok, pref)
	}
	// PreferNoSchedule 不阻止调度，但计入未容忍数。
	ok, pref = MatchNodeTaintsForSchedule(
		[]Taint{
			{Key: "spot", Value: "1", Effect: TaintEffectPreferNoSchedule},
			{Key: "disk", Value: "hdd", Effect: TaintEffectPreferNoSchedule},
		},
		[]Toleration{{Key: "spot", Operator: TolerationOpEqual, Value: "1", Effect: TaintEffectPreferNoSchedule}},
	)
	if !ok || pref != 1 {
		t.Fatalf("PreferNoSchedule count got (%v, %d), want (true, 1)", ok, pref)
	}

	// NoExecute 且 TolerationSeconds == 0 在调度阶段必须返回 false 防止秒驱逐活锁。
	ok, _ = MatchNodeTaintsForSchedule(
		[]Taint{{Key: "maint", Value: "1", Effect: TaintEffectNoExecute}},
		[]Toleration{{Key: "maint", Operator: TolerationOpExists, Effect: TaintEffectNoExecute, TolerationSeconds: int64Ptr(0)}},
	)
	if ok {
		t.Fatal("NoExecute with effective TolerationSeconds==0 must reject scheduling")
	}
	// 同一污点同时匹配 0s 与无限期容忍时，取最宽松（无限期），允许调度。
	ok, _ = MatchNodeTaintsForSchedule(
		[]Taint{{Key: "maint", Value: "1", Effect: TaintEffectNoExecute}},
		[]Toleration{
			{Key: "maint", Operator: TolerationOpExists, Effect: TaintEffectNoExecute, TolerationSeconds: int64Ptr(0)},
			{Key: "maint", Operator: TolerationOpExists, Effect: TaintEffectNoExecute, TolerationSeconds: nil},
		},
	)
	if !ok {
		t.Fatal("infinite toleration should override 0s toleration for same taint")
	}

	// EvaluateNoExecuteTaints：无 NoExecute 污点返回 (true, nil)。
	allTol, minSec := EvaluateNoExecuteTaints([]Taint{{Key: "gpu", Effect: TaintEffectNoSchedule}}, nil)
	if !allTol || minSec != nil {
		t.Fatalf("no NoExecute taints got (%v, %v), want (true, nil)", allTol, minSec)
	}
	// 同一污点多个匹配容忍：nil 赢过 10s。
	allTol, minSec = EvaluateNoExecuteTaints(
		[]Taint{{Key: "a", Effect: TaintEffectNoExecute}},
		[]Toleration{
			{Key: "a", Operator: TolerationOpExists, TolerationSeconds: int64Ptr(10)},
			{Key: "a", Operator: TolerationOpExists, TolerationSeconds: nil},
		},
	)
	if !allTol || minSec != nil {
		t.Fatalf("infinite toleration over 10s got (%v, %v), want (true, nil)", allTol, minSec)
	}
	// 同一污点多个有限容忍：取最大宽限 30s。
	allTol, minSec = EvaluateNoExecuteTaints(
		[]Taint{{Key: "a", Effect: TaintEffectNoExecute}},
		[]Toleration{
			{Key: "a", Operator: TolerationOpExists, Effect: TaintEffectNoExecute, TolerationSeconds: int64Ptr(5)},
			{Key: "a", Operator: TolerationOpExists, Effect: TaintEffectNoExecute, TolerationSeconds: int64Ptr(30)},
		},
	)
	if !allTol || minSec == nil || *minSec != 30 {
		t.Fatalf("same taint max finite got (%v, %v), want (true, 30)", allTol, minSec)
	}
	// 跨多个 NoExecute 污点：取最严有限最小值（a 无限，b=12s，c=25s -> 12s）。
	allTol, minSec = EvaluateNoExecuteTaints(
		[]Taint{
			{Key: "a", Effect: TaintEffectNoExecute},
			{Key: "b", Effect: TaintEffectNoExecute},
			{Key: "c", Effect: TaintEffectNoExecute},
		},
		[]Toleration{
			{Key: "a", Operator: TolerationOpExists},
			{Key: "b", Operator: TolerationOpExists, TolerationSeconds: int64Ptr(12)},
			{Key: "c", Operator: TolerationOpExists, TolerationSeconds: int64Ptr(25)},
		},
	)
	if !allTol || minSec == nil || *minSec != 12 {
		t.Fatalf("multi taint min finite got (%v, %v), want (true, 12)", allTol, minSec)
	}
	// 任一污点未容忍 -> allTolerated == false。
	allTol, minSec = EvaluateNoExecuteTaints(
		[]Taint{
			{Key: "a", Effect: TaintEffectNoExecute},
			{Key: "b", Effect: TaintEffectNoExecute},
		},
		[]Toleration{{Key: "a", Operator: TolerationOpExists, TolerationSeconds: int64Ptr(10)}},
	)
	if allTol || minSec != nil {
		t.Fatalf("untolerated taint got (%v, %v), want (false, nil)", allTol, minSec)
	}
	// 全部容忍但其中一个宽限为 0s -> (true, &0)。
	allTol, minSec = EvaluateNoExecuteTaints(
		[]Taint{{Key: "a", Effect: TaintEffectNoExecute}},
		[]Toleration{{Key: "a", Operator: TolerationOpExists, TolerationSeconds: int64Ptr(0)}},
	)
	if !allTol || minSec == nil || *minSec != 0 {
		t.Fatalf("zero grace got (%v, %v), want (true, 0)", allTol, minSec)
	}
}

func TestValidateDeploymentCreateAndBackwardsCompatJSON(t *testing.T) {
	baseTmpl := func() ContainerSpec {
		return ContainerSpec{
			Image:     "nginx:1.25",
			Command:   nil, // OCI 镜像允许省略 Command
			Resources: ResourceSpec{CPUMillis: 200, MemoryMB: 128},
		}
	}

	// 默认 RollingUpdate 补全为 1/1，limit=0 -> 10，RestartPolicy -> Always/0，Labels["app"] -> depName。
	rawTmpl := baseTmpl()
	strat, limit, normTmpl, err := ValidateDeploymentCreate("web-api", 3, DeploymentStrategy{}, 0, rawTmpl)
	if err != nil {
		t.Fatalf("ValidateDeploymentCreate unexpected error: %v", err)
	}
	if strat.Type != StrategyRollingUpdate || strat.RollingUpdate == nil ||
		*strat.RollingUpdate.MaxUnavailable != 1 || *strat.RollingUpdate.MaxSurge != 1 {
		t.Fatalf("unexpected default strategy: %+v", strat)
	}
	if limit != 10 {
		t.Fatalf("expected default revision limit 10, got %d", limit)
	}
	if normTmpl.RestartPolicy != RestartAlways || normTmpl.MaxRestarts != 0 {
		t.Fatalf("expected RestartAlways/0, got %s/%d", normTmpl.RestartPolicy, normTmpl.MaxRestarts)
	}
	if normTmpl.Labels["app"] != "web-api" {
		t.Fatalf("expected default app label web-api, got %+v", normTmpl.Labels)
	}
	if rawTmpl.Labels != nil || rawTmpl.RestartPolicy != "" {
		t.Fatal("ValidateDeploymentCreate must not mutate caller template")
	}

	// 仅传 MaxUnavailable=0 时默认 MaxSurge=1；仅传 MaxSurge=2 时默认 MaxUnavailable=0。
	s1, _, _, err := ValidateDeploymentUpdate("web", DeploymentStrategy{
		RollingUpdate: &RollingUpdateStrategy{MaxUnavailable: int32Ptr(0)},
	}, 2, baseTmpl())
	if err != nil || *s1.RollingUpdate.MaxUnavailable != 0 || *s1.RollingUpdate.MaxSurge != 1 {
		t.Fatalf("single MaxUnavailable=0 got (%+v, %v), want 0/1", s1, err)
	}
	s2, _, _, err := ValidateDeploymentUpdate("web", DeploymentStrategy{
		RollingUpdate: &RollingUpdateStrategy{MaxSurge: int32Ptr(2)},
	}, 50, baseTmpl())
	if err != nil || *s2.RollingUpdate.MaxUnavailable != 0 || *s2.RollingUpdate.MaxSurge != 2 {
		t.Fatalf("single MaxSurge=2 got (%+v, %v), want 0/2", s2, err)
	}

	// Recreate 清理 RollingUpdate；允许 replicas == 0；保留显式 app 标签与 RestartPolicy。
	customTmpl := baseTmpl()
	customTmpl.RestartPolicy = RestartOnFailure
	customTmpl.MaxRestarts = 5
	customTmpl.Labels = map[string]string{"app": "custom-app", "env": "prod"}
	sRec, limRec, normCustom, err := ValidateDeploymentCreate("web", 0, DeploymentStrategy{
		Type:          StrategyRecreate,
		RollingUpdate: &RollingUpdateStrategy{MaxUnavailable: int32Ptr(0), MaxSurge: int32Ptr(0)},
	}, 5, customTmpl)
	if err != nil {
		t.Fatalf("Recreate create failed: %v", err)
	}
	if sRec.Type != StrategyRecreate || sRec.RollingUpdate != nil || limRec != 5 {
		t.Fatalf("unexpected Recreate result: %+v limit=%d", sRec, limRec)
	}
	if normCustom.Labels["app"] != "custom-app" || normCustom.RestartPolicy != RestartOnFailure || normCustom.MaxRestarts != 5 {
		t.Fatalf("explicit template fields overwritten: %+v", normCustom)
	}

	// 非法参数拒绝。
	if _, err := NormalizeDeploymentRevisionLimit(-1); err == nil {
		t.Fatal("expected limit -1 to fail")
	}
	if _, err := NormalizeDeploymentRevisionLimit(1); err == nil {
		t.Fatal("expected limit 1 to fail")
	}
	if _, err := NormalizeDeploymentRevisionLimit(51); err == nil {
		t.Fatal("expected limit 51 to fail")
	}
	if _, _, _, err := ValidateDeploymentCreate("web", 1, DeploymentStrategy{
		Type:          StrategyRollingUpdate,
		RollingUpdate: &RollingUpdateStrategy{MaxUnavailable: int32Ptr(0), MaxSurge: int32Ptr(0)},
	}, 10, baseTmpl()); err == nil {
		t.Fatal("expected MaxUnavailable=0 && MaxSurge=0 to fail")
	}
	if _, _, _, err := ValidateDeploymentCreate("web", 1, DeploymentStrategy{
		Type:          StrategyRollingUpdate,
		RollingUpdate: &RollingUpdateStrategy{MaxUnavailable: int32Ptr(-1), MaxSurge: int32Ptr(1)},
	}, 10, baseTmpl()); err == nil {
		t.Fatal("expected negative MaxUnavailable to fail")
	}
	if _, _, _, err := ValidateDeploymentCreate("web", 1, DeploymentStrategy{
		Type: DeploymentStrategyType("BlueGreen"),
	}, 10, baseTmpl()); err == nil {
		t.Fatal("expected unknown strategy type to fail")
	}
	if _, _, _, err := ValidateDeploymentCreate("web", -1, DeploymentStrategy{}, 10, baseTmpl()); err == nil {
		t.Fatal("expected negative replicas to fail")
	}
	if _, _, _, err := ValidateDeploymentCreate("bad/name", 1, DeploymentStrategy{}, 10, baseTmpl()); err == nil {
		t.Fatal("expected invalid deployment name to fail")
	}
	negProbe := baseTmpl()
	negProbe.ReadinessProbe = &ProbeSpec{Type: ProbeTCP, Port: 80, Period: -time.Second}
	if _, _, _, err := ValidateDeploymentCreate("web", 1, DeploymentStrategy{}, 10, negProbe); err == nil {
		t.Fatal("expected negative probe period to be caught before normalization")
	}

	// 向后兼容 JSON：无 Phase 6 字段时不得输出任何新键，确保既有 SpecHash 不变。
	legacySpec := ContainerSpec{
		Image:         "alpine:3.19",
		Resources:     ResourceSpec{CPUMillis: 100, MemoryMB: 64},
		RestartPolicy: RestartOnFailure,
	}
	rawSpec, err := json.Marshal(legacySpec)
	if err != nil {
		t.Fatalf("marshal legacy spec: %v", err)
	}
	for _, key := range []string{`"labels"`, `"affinity"`, `"tolerations"`} {
		if strings.Contains(string(rawSpec), key) {
			t.Fatalf("legacy ContainerSpec JSON must omit %s, got %s", key, rawSpec)
		}
	}
	rawNode, err := json.Marshal(NodeRecord{ID: "n1", Connectivity: NodeReady})
	if err != nil {
		t.Fatalf("marshal legacy node: %v", err)
	}
	if strings.Contains(string(rawNode), `"taints"`) {
		t.Fatalf("legacy NodeRecord JSON must omit taints, got %s", rawNode)
	}
	rawCtr, err := json.Marshal(ContainerRecord{ID: "c1", Spec: legacySpec, DesiredState: DesiredRunning, ActualState: ActualPending})
	if err != nil {
		t.Fatalf("marshal legacy container: %v", err)
	}
	for _, key := range []string{`"deployment_id"`, `"deployment_revision"`, `"deployment_spec_hash"`, `"taint_evict_after"`, `"last_evicted_node_id"`, `"last_evicted_at"`} {
		if strings.Contains(string(rawCtr), key) {
			t.Fatalf("legacy ContainerRecord JSON must omit %s, got %s", key, rawCtr)
		}
	}
}

func TestContainerSpecNormalizedCollapsesEmptyAffinity(t *testing.T) {
	base := ContainerSpec{
		Image:         "alpine:3.19",
		Resources:     ResourceSpec{CPUMillis: 100, MemoryMB: 64},
		RestartPolicy: RestartOnFailure,
	}
	baseJSON, err := json.Marshal(base.Normalized())
	if err != nil {
		t.Fatalf("marshal baseline normalized spec: %v", err)
	}

	emptyCases := []struct {
		name string
		aff  *AffinitySpec
	}{
		{name: "empty affinity struct", aff: &AffinitySpec{}},
		{name: "empty node affinity struct", aff: &AffinitySpec{NodeAffinity: &NodeAffinitySpec{}}},
		{name: "empty slices in all sub rules", aff: &AffinitySpec{
			NodeAffinity: &NodeAffinitySpec{
				RequiredDuringScheduling:  []NodeSelectorTerm{},
				PreferredDuringScheduling: []PreferredSchedulingTerm{},
			},
			ContainerAffinity: &ContainerAffinityRule{
				RequiredDuringScheduling:  []ContainerAffinityTerm{},
				PreferredDuringScheduling: []WeightedContainerAffinityTerm{},
			},
			ContainerAntiAffinity: &ContainerAffinityRule{
				RequiredDuringScheduling:  []ContainerAffinityTerm{},
				PreferredDuringScheduling: []WeightedContainerAffinityTerm{},
			},
		}},
	}
	for _, tc := range emptyCases {
		t.Run(tc.name, func(t *testing.T) {
			spec := base
			spec.Affinity = tc.aff
			norm := spec.Normalized()
			if norm.Affinity != nil {
				t.Fatalf("expected empty Affinity normalized to nil, got %+v", norm.Affinity)
			}
			gotJSON, err := json.Marshal(norm)
			if err != nil {
				t.Fatalf("marshal normalized spec: %v", err)
			}
			if string(gotJSON) != string(baseJSON) {
				t.Fatalf("expected normalized JSON %s, got %s", baseJSON, gotJSON)
			}
		})
	}

	// 混合场景：仅清空空子规则，保留非空子规则且不修改调用方原始对象。
	rawMixed := &AffinitySpec{
		NodeAffinity: &NodeAffinitySpec{},
		ContainerAffinity: &ContainerAffinityRule{
			RequiredDuringScheduling: []ContainerAffinityTerm{{
				LabelSelector: LabelSelector{MatchLabels: map[string]string{"app": "cache"}},
				TopologyKey:   "zone",
			}},
		},
		ContainerAntiAffinity: &ContainerAffinityRule{},
	}
	mixedSpec := base
	mixedSpec.Affinity = rawMixed
	normMixed := mixedSpec.Normalized()
	if normMixed.Affinity == nil || normMixed.Affinity.NodeAffinity != nil || normMixed.Affinity.ContainerAntiAffinity != nil || normMixed.Affinity.ContainerAffinity == nil {
		t.Fatalf("expected only non-empty ContainerAffinity retained, got %+v", normMixed.Affinity)
	}
	if rawMixed.NodeAffinity == nil || rawMixed.ContainerAntiAffinity == nil {
		t.Fatal("Normalized must not mutate caller raw AffinitySpec")
	}
	// CloneAffinitySpec 仍保持纯深拷贝语义，不折叠空子对象。
	rawClone := CloneAffinitySpec(&AffinitySpec{NodeAffinity: &NodeAffinitySpec{}})
	if rawClone == nil || rawClone.NodeAffinity == nil {
		t.Fatalf("expected CloneAffinitySpec to preserve raw empty objects, got %+v", rawClone)
	}
}

func TestCloneHelpersDeepCopy(t *testing.T) {
	if CloneTaints(nil) != nil || CloneTaints([]Taint{}) != nil {
		t.Fatal("expected empty CloneTaints to return nil")
	}
	if CloneTolerations(nil) != nil || CloneTolerations([]Toleration{}) != nil {
		t.Fatal("expected empty CloneTolerations to return nil")
	}
	if CloneAffinitySpec(nil) != nil {
		t.Fatal("expected CloneAffinitySpec(nil) to return nil")
	}

	orig := DeploymentRecord{
		ID:       "dep-1",
		Name:     "web",
		Replicas: 2,
		Strategy: DeploymentStrategy{
			Type:          StrategyRollingUpdate,
			RollingUpdate: &RollingUpdateStrategy{MaxUnavailable: int32Ptr(1), MaxSurge: int32Ptr(2)},
		},
		Template: ContainerSpec{
			Image:        "nginx:1.25",
			Command:      []string{"/bin/sh"},
			Args:         []string{"-c", "echo"},
			Env:          map[string]string{"K": "V"},
			NodeSelector: map[string]string{"zone": "az1"},
			Labels:       map[string]string{"app": "web"},
			Tolerations:  []Toleration{{Key: "k", Operator: TolerationOpExists, TolerationSeconds: int64Ptr(15)}},
			Affinity: &AffinitySpec{
				NodeAffinity: &NodeAffinitySpec{
					RequiredDuringScheduling: []NodeSelectorTerm{
						{MatchExpressions: []LabelSelectorRequirement{{Key: "zone", Operator: LabelOpIn, Values: []string{"az1"}}}},
					},
				},
			},
			Ports:          []PortMapping{{ContainerPort: 80, HostPort: 8080, Protocol: "tcp"}},
			Volumes:        []VolumeMount{{Type: VolumeTypeVolume, Name: "data", Target: "/data"}},
			LivenessProbe:  &ProbeSpec{Type: ProbeExec, Command: []string{"true"}},
			ReadinessProbe: &ProbeSpec{Type: ProbeTCP, Port: 80},
			Security:       &SecuritySpec{CapAdd: []string{"NET_BIND_SERVICE"}},
		},
		Revisions: []DeploymentRevision{
			{
				Revision: 1,
				SpecHash: "hash-1",
				Template: ContainerSpec{
					Image:  "nginx:1.24",
					Labels: map[string]string{"app": "web"},
				},
			},
		},
	}

	cloned := CloneDeploymentRecord(orig)
	*cloned.Strategy.RollingUpdate.MaxSurge = 9
	cloned.Template.Command[0] = "mutated"
	cloned.Template.Args[0] = "mutated"
	cloned.Template.Env["K"] = "mutated"
	cloned.Template.NodeSelector["zone"] = "mutated"
	cloned.Template.Labels["app"] = "mutated"
	*cloned.Template.Tolerations[0].TolerationSeconds = 999
	cloned.Template.Affinity.NodeAffinity.RequiredDuringScheduling[0].MatchExpressions[0].Values[0] = "mutated"
	cloned.Template.Ports[0].HostPort = 9999
	cloned.Template.Volumes[0].Name = "mutated"
	cloned.Template.LivenessProbe.Command[0] = "false"
	cloned.Template.Security.CapAdd[0] = "mutated"
	cloned.Revisions[0].Template.Labels["app"] = "mutated"

	if *orig.Strategy.RollingUpdate.MaxSurge != 2 ||
		orig.Template.Command[0] != "/bin/sh" ||
		orig.Template.Args[0] != "-c" ||
		orig.Template.Env["K"] != "V" ||
		orig.Template.NodeSelector["zone"] != "az1" ||
		orig.Template.Labels["app"] != "web" ||
		*orig.Template.Tolerations[0].TolerationSeconds != 15 ||
		orig.Template.Affinity.NodeAffinity.RequiredDuringScheduling[0].MatchExpressions[0].Values[0] != "az1" ||
		orig.Template.Ports[0].HostPort != 8080 ||
		orig.Template.Volumes[0].Name != "data" ||
		orig.Template.LivenessProbe.Command[0] != "true" ||
		orig.Template.Security.CapAdd[0] != "NET_BIND_SERVICE" ||
		orig.Revisions[0].Template.Labels["app"] != "web" {
		t.Fatalf("CloneDeploymentRecord failed to deeply isolate copy: orig=%+v", orig)
	}
}

func TestDiskPressureTaintAndTaintsEqual(t *testing.T) {
	if TaintKeyDiskPressure != "node.rail.io/disk-pressure" {
		t.Fatalf("TaintKeyDiskPressure = %q, want node.rail.io/disk-pressure", TaintKeyDiskPressure)
	}
	if TaintValueDiskPressure != "true" {
		t.Fatalf("TaintValueDiskPressure = %q, want true", TaintValueDiskPressure)
	}

	dpNoSched := Taint{Key: TaintKeyDiskPressure, Value: TaintValueDiskPressure, Effect: TaintEffectNoSchedule}
	dpNoExec := Taint{Key: TaintKeyDiskPressure, Value: TaintValueDiskPressure, Effect: TaintEffectNoExecute}
	if err := ValidateTaint(dpNoSched); err != nil {
		t.Fatalf("expected disk-pressure NoSchedule taint valid, got: %v", err)
	}
	if err := ValidateTaint(dpNoExec); err != nil {
		t.Fatalf("expected disk-pressure NoExecute taint valid, got: %v", err)
	}

	applied, err := ApplyNodeTaints(nil, []Taint{dpNoExec, dpNoSched}, nil)
	if err != nil {
		t.Fatalf("ApplyNodeTaints disk-pressure failed: %v", err)
	}
	wantOrdered := []Taint{dpNoExec, dpNoSched} // NoExecute < NoSchedule
	if !TaintsEqual(applied, wantOrdered) {
		t.Fatalf("TaintsEqual(%+v, %+v) = false, want true", applied, wantOrdered)
	}

	// nil 与空切片等价；顺序不同仍视为相等，且不修改调用方切片。
	if !TaintsEqual(nil, nil) {
		t.Fatal("expected nil == nil")
	}
	if !TaintsEqual(nil, []Taint{}) || !TaintsEqual([]Taint{}, nil) {
		t.Fatal("expected nil and empty slice to compare equal")
	}
	unsortedA := []Taint{
		{Key: "zone", Value: "a", Effect: TaintEffectNoSchedule},
		dpNoSched,
	}
	unsortedB := []Taint{
		dpNoSched,
		{Key: "zone", Value: "a", Effect: TaintEffectNoSchedule},
	}
	snapshotA := CloneTaints(unsortedA)
	snapshotB := CloneTaints(unsortedB)
	if !TaintsEqual(unsortedA, unsortedB) {
		t.Fatalf("expected reordered taints equal: %+v vs %+v", unsortedA, unsortedB)
	}
	if !reflect.DeepEqual(unsortedA, snapshotA) || !reflect.DeepEqual(unsortedB, snapshotB) {
		t.Fatal("TaintsEqual must not mutate input slices")
	}

	// Value、Effect、Key、长度或重复项不同均应返回 false。
	if TaintsEqual([]Taint{dpNoSched}, []Taint{{Key: TaintKeyDiskPressure, Value: "false", Effect: TaintEffectNoSchedule}}) {
		t.Fatal("expected different taint Value to compare unequal")
	}
	if TaintsEqual([]Taint{dpNoSched}, []Taint{dpNoExec}) {
		t.Fatal("expected different taint Effect to compare unequal")
	}
	if TaintsEqual([]Taint{dpNoSched}, []Taint{{Key: "other", Value: TaintValueDiskPressure, Effect: TaintEffectNoSchedule}}) {
		t.Fatal("expected different taint Key to compare unequal")
	}
	if TaintsEqual([]Taint{dpNoSched}, []Taint{dpNoSched, dpNoExec}) {
		t.Fatal("expected different lengths to compare unequal")
	}
	if TaintsEqual([]Taint{dpNoSched, dpNoSched}, []Taint{dpNoSched}) {
		t.Fatal("expected duplicate unnormalized entry to compare unequal")
	}
}
