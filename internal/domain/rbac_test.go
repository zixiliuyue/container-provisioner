package domain

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestNormalizeNamespace(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"", DefaultNamespace},
		{"   \t ", DefaultNamespace},
		{"team-a", "team-a"},
		{"  team-a  ", "team-a"},
	}
	for _, tc := range cases {
		if got := NormalizeNamespace(tc.in); got != tc.want {
			t.Fatalf("NormalizeNamespace(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestValidateNamespaceRoleBindingAndQuota(t *testing.T) {
	t.Run("namespace names", func(t *testing.T) {
		validNames := []string{
			"a",
			"default",
			"team-a",
			"prod-01",
			strings.Repeat("a", 63),
		}
		for _, name := range validNames {
			if err := ValidateNamespaceName(name); err != nil {
				t.Fatalf("expected namespace %q to be valid, got err: %v", name, err)
			}
		}

		invalidNames := []string{
			"",
			"   ",
			" team-a",
			"team-a ",
			"team/a",
			"team a",
			"team\na",
			"team\x00a",
			"Team-A",
			"-team",
			"team-",
			"team_a",
			strings.Repeat("a", 64),
		}
		for _, name := range invalidNames {
			if err := ValidateNamespaceName(name); err == nil {
				t.Fatalf("expected namespace %q to be rejected", name)
			}
		}
	})

	t.Run("resource quota spec", func(t *testing.T) {
		if err := ValidateResourceQuotaSpec(ResourceQuotaSpec{}); err != nil {
			t.Fatalf("zero quota should be valid (unlimited), got: %v", err)
		}
		if err := ValidateResourceQuotaSpec(ResourceQuotaSpec{
			CPUMillis:      4000,
			MemoryMB:       8192,
			DiskMB:         20480,
			MaxContainers:  20,
			MaxDeployments: 5,
		}); err != nil {
			t.Fatalf("positive quota should be valid, got: %v", err)
		}

		negCases := []struct {
			name string
			q    ResourceQuotaSpec
		}{
			{"cpu", ResourceQuotaSpec{CPUMillis: -1}},
			{"mem", ResourceQuotaSpec{MemoryMB: -1}},
			{"disk", ResourceQuotaSpec{DiskMB: -1}},
			{"max_containers", ResourceQuotaSpec{MaxContainers: -1}},
			{"max_deployments", ResourceQuotaSpec{MaxDeployments: -1}},
		}
		for _, tc := range negCases {
			if err := ValidateResourceQuotaSpec(tc.q); err == nil {
				t.Fatalf("expected negative quota %s to be rejected", tc.name)
			}
		}
	})

	t.Run("policy rule validation and normalization", func(t *testing.T) {
		raw := PolicyRule{
			APIGroups:     []string{" Core ", "APPS"},
			Resources:     []string{" Containers ", "Containers/Exec", "Containers/Logs", "*"},
			Verbs:         []string{" Get ", "EXEC", "Logs", "Drain", "Taint", "Scale", "Rollback", "*"},
			ResourceNames: []string{" web-1 "},
		}
		if err := ValidatePolicyRule(raw); err != nil {
			t.Fatalf("expected policy rule valid, got: %v", err)
		}
		norm := NormalizePolicyRule(raw)
		if !reflect.DeepEqual(norm.APIGroups, []string{"core", "apps"}) {
			t.Fatalf("unexpected APIGroups: %v", norm.APIGroups)
		}
		if !reflect.DeepEqual(norm.Resources, []string{"containers", "containers/exec", "containers/logs", "*"}) {
			t.Fatalf("unexpected Resources: %v", norm.Resources)
		}
		if !reflect.DeepEqual(norm.Verbs, []string{"get", "exec", "logs", "drain", "taint", "scale", "rollback", "*"}) {
			t.Fatalf("unexpected Verbs: %v", norm.Verbs)
		}
		if !reflect.DeepEqual(norm.ResourceNames, []string{"web-1"}) {
			t.Fatalf("unexpected ResourceNames: %v", norm.ResourceNames)
		}

		badRules := []struct {
			name string
			rule PolicyRule
		}{
			{"empty resources", PolicyRule{Verbs: []string{"get"}}},
			{"empty verbs", PolicyRule{Resources: []string{"containers"}}},
			{"empty resource token", PolicyRule{Resources: []string{" "}, Verbs: []string{"get"}}},
			{"empty verb token", PolicyRule{Resources: []string{"containers"}, Verbs: []string{""}}},
			{"unknown resource", PolicyRule{Resources: []string{"secrets"}, Verbs: []string{"get"}}},
			{"unknown verb", PolicyRule{Resources: []string{"containers"}, Verbs: []string{"patch"}}},
			{"empty resource name", PolicyRule{Resources: []string{"containers"}, Verbs: []string{"get"}, ResourceNames: []string{"   "}}},
		}
		for _, tc := range badRules {
			if err := ValidatePolicyRule(tc.rule); err == nil {
				t.Fatalf("expected rule %q to fail validation", tc.name)
			}
		}
	})

	t.Run("cluster role vs namespaced role", func(t *testing.T) {
		nsRole := RoleRecord{
			Name:  "team-dev",
			Rules: []PolicyRule{{Resources: []string{ResourceContainers}, Verbs: []string{VerbGet, VerbList}}},
		}
		if err := ValidateRoleRecord(nsRole); err != nil {
			t.Fatalf("namespaced role with empty ns (defaults) should be valid, got: %v", err)
		}
		if got := NormalizeRoleRecord(nsRole).Namespace; got != DefaultNamespace {
			t.Fatalf("NormalizeRoleRecord namespace = %q, want %q", got, DefaultNamespace)
		}

		clusterRole := RoleRecord{
			Name:          "cluster-admin",
			IsClusterRole: true,
			Rules:         []PolicyRule{{Resources: []string{ResourceWildcard}, Verbs: []string{VerbWildcard}}},
		}
		if err := ValidateRoleRecord(clusterRole); err != nil {
			t.Fatalf("valid cluster role rejected: %v", err)
		}

		badClusterRole := clusterRole
		badClusterRole.Namespace = "team-a"
		if err := ValidateRoleRecord(badClusterRole); err == nil {
			t.Fatal("expected cluster role with namespace to be rejected")
		}
		// NormalizeRoleRecord 不得静默清空 ClusterRole 的非法 Namespace 而掩盖校验错误。
		if err := ValidateRoleRecord(NormalizeRoleRecord(badClusterRole)); err == nil {
			t.Fatal("expected normalized bad cluster role with namespace to still be rejected")
		}

		badClusterRoleWS := clusterRole
		badClusterRoleWS.Namespace = "   "
		if err := ValidateRoleRecord(badClusterRoleWS); err == nil {
			t.Fatal("expected cluster role with whitespace namespace to be rejected")
		}

		badNSRole := nsRole
		badNSRole.Namespace = "team/a"
		if err := ValidateRoleRecord(badNSRole); err == nil {
			t.Fatal("expected namespaced role with invalid namespace to be rejected")
		}

		badNameRole := nsRole
		badNameRole.Name = "bad/name"
		if err := ValidateRoleRecord(badNameRole); err == nil {
			t.Fatal("expected role with '/' in name to be rejected")
		}
	})

	t.Run("subject kinds and role binding", func(t *testing.T) {
		validSubjects := []SubjectRef{
			{Kind: SubjectUser, Name: "alice"},
			{Kind: SubjectGroup, Name: "team:ops"},
			{Kind: SubjectOU, Name: "CN=admin,OU=platform"},
		}
		for _, sub := range validSubjects {
			if err := ValidateSubjectRef(sub); err != nil {
				t.Fatalf("expected subject %+v valid, got: %v", sub, err)
			}
		}

		badSubjects := []SubjectRef{
			{Kind: "user", Name: "alice"},
			{Kind: "ServiceAccount", Name: "bot"},
			{Kind: SubjectUser, Name: ""},
			{Kind: SubjectGroup, Name: "   "},
			{Kind: SubjectOU, Name: "bad\nname"},
		}
		for _, sub := range badSubjects {
			if err := ValidateSubjectRef(sub); err == nil {
				t.Fatalf("expected subject %+v to be rejected", sub)
			}
		}

		nsBinding := RoleBindingRecord{
			Namespace:     "team-a",
			Name:          "dev-binding",
			RoleRef:       "team-dev",
			RoleIsCluster: false,
			Subjects:      validSubjects,
		}
		if err := ValidateRoleBindingRecord(nsBinding); err != nil {
			t.Fatalf("valid namespaced binding rejected: %v", err)
		}

		// 命名空间级 RoleBinding 允许引用 ClusterRole（权限仅限该命名空间）。
		nsToCluster := nsBinding
		nsToCluster.RoleIsCluster = true
		if err := ValidateRoleBindingRecord(nsToCluster); err != nil {
			t.Fatalf("namespaced binding to cluster role should be valid, got: %v", err)
		}

		clusterBinding := RoleBindingRecord{
			Name:             "ops-cluster-admin",
			RoleRef:          "cluster-admin",
			RoleIsCluster:    true,
			IsClusterBinding: true,
			Subjects:         []SubjectRef{{Kind: SubjectOU, Name: "platform-ops"}},
		}
		if err := ValidateRoleBindingRecord(clusterBinding); err != nil {
			t.Fatalf("valid cluster binding rejected: %v", err)
		}

		badBindings := []struct {
			name string
			b    RoleBindingRecord
		}{
			{"cluster binding with namespace", RoleBindingRecord{Name: "b1", Namespace: "team-a", RoleRef: "r", RoleIsCluster: true, IsClusterBinding: true, Subjects: validSubjects}},
			{"cluster binding targeting namespaced role", RoleBindingRecord{Name: "b2", RoleRef: "r", RoleIsCluster: false, IsClusterBinding: true, Subjects: validSubjects}},
			{"empty role ref", RoleBindingRecord{Name: "b3", Namespace: "team-a", RoleRef: " ", Subjects: validSubjects}},
			{"empty subjects", RoleBindingRecord{Name: "b4", Namespace: "team-a", RoleRef: "r"}},
			{"invalid namespace", RoleBindingRecord{Name: "b5", Namespace: "Bad_NS", RoleRef: "r", Subjects: validSubjects}},
			{"empty binding name", RoleBindingRecord{Name: "", Namespace: "team-a", RoleRef: "r", Subjects: validSubjects}},
		}
		for _, tc := range badBindings {
			if err := ValidateRoleBindingRecord(tc.b); err == nil {
				t.Fatalf("expected binding %q to be rejected", tc.name)
			}
		}
	})

	t.Run("namespace record validation", func(t *testing.T) {
		rec := NamespaceRecord{
			Name:      "team-a",
			Labels:    map[string]string{"env": "prod"},
			HardQuota: &ResourceQuotaSpec{CPUMillis: 2000, MemoryMB: 4096},
		}
		if err := ValidateNamespaceRecord(rec); err != nil {
			t.Fatalf("expected valid namespace record, got: %v", err)
		}
		rec.HardQuota.DiskMB = -5
		if err := ValidateNamespaceRecord(rec); err == nil {
			t.Fatal("expected negative quota in namespace record to be rejected")
		}
	})
}

func TestAuthorizeRBACMatrix(t *testing.T) {
	roles := []RoleRecord{
		{
			ID:        "role-a-dev",
			Namespace: "team-a",
			Name:      "dev",
			Rules: []PolicyRule{
				{Resources: []string{ResourceContainers, ResourceDeployments}, Verbs: []string{VerbGet, VerbList, VerbCreate}},
				{Resources: []string{ResourceContainersExec}, Verbs: []string{VerbExec}, ResourceNames: []string{"web-1"}},
			},
		},
		{
			ID:        "role-b-dev",
			Namespace: "team-b",
			Name:      "dev",
			Rules: []PolicyRule{
				{Resources: []string{ResourceContainers}, Verbs: []string{VerbDelete}},
			},
		},
		{
			ID:        "role-default-view",
			Namespace: DefaultNamespace,
			Name:      "viewer",
			Rules: []PolicyRule{
				{Resources: []string{ResourceContainers, ResourceEvents}, Verbs: []string{VerbGet, VerbList}},
			},
		},
		{
			ID:            "cluster-node-ops",
			Name:          "node-ops",
			IsClusterRole: true,
			Rules: []PolicyRule{
				{Resources: []string{ResourceNodes}, Verbs: []string{VerbGet, VerbList, VerbTaint, VerbDrain}},
				{Resources: []string{ResourceNamespaces}, Verbs: []string{VerbCreate, VerbDelete}},
			},
		},
		{
			ID:            "cluster-ns-admin",
			Name:          "ns-admin",
			IsClusterRole: true,
			Rules: []PolicyRule{
				{Resources: []string{ResourceWildcard}, Verbs: []string{VerbWildcard}},
			},
		},
	}

	bindings := []RoleBindingRecord{
		{
			ID:        "b-a-user",
			Namespace: "team-a",
			Name:      "alice-dev",
			RoleRef:   "dev",
			Subjects:  []SubjectRef{{Kind: SubjectUser, Name: "alice"}},
		},
		{
			ID:        "b-default-group",
			Namespace: "", // 归一化后等价于 default 命名空间
			Name:      "devs-default-view",
			RoleRef:   "role-default-view",
			Subjects:  []SubjectRef{{Kind: SubjectGroup, Name: "devs"}},
		},
		{
			ID:            "b-a-cluster-role-local",
			Namespace:     "team-a",
			Name:          "bob-team-a-admin",
			RoleRef:       "ns-admin",
			RoleIsCluster: true,
			Subjects:      []SubjectRef{{Kind: SubjectUser, Name: "bob"}},
		},
		{
			ID:               "b-cluster-ou-ops",
			Name:             "sre-node-ops",
			RoleRef:          "node-ops",
			RoleIsCluster:    true,
			IsClusterBinding: true,
			Subjects:         []SubjectRef{{Kind: SubjectOU, Name: "sre"}},
		},
		// 防御性测试：即使出现非 IsClusterBinding 但 Namespace="*" 的畸形记录，也不得匹配集群级 "*" 授权查询。
		{
			ID:               "b-malformed-star",
			Namespace:        "*",
			Name:             "malformed",
			RoleRef:          "ns-admin",
			RoleIsCluster:    true,
			IsClusterBinding: false,
			Subjects:         []SubjectRef{{Kind: SubjectUser, Name: "mallory"}},
		},
		// 防御性测试：team-a binding 通过 RoleRef 引用 team-b 的 Role ID 不得跨命名空间提权。
		{
			ID:        "b-cross-ns-id",
			Namespace: "team-a",
			Name:      "cross-ns-attempt",
			RoleRef:   "role-b-dev",
			Subjects:  []SubjectRef{{Kind: SubjectUser, Name: "eve"}},
		},
		// 防御性测试：ClusterBinding 误指向命名空间级 Role ID 不得提权。
		{
			ID:               "b-cluster-to-ns-id",
			Name:             "cluster-to-ns-attempt",
			RoleRef:          "role-a-dev",
			RoleIsCluster:    true,
			IsClusterBinding: true,
			Subjects:         []SubjectRef{{Kind: SubjectUser, Name: "eve"}},
		},
		// 防御性测试：命名空间级 RoleBinding 未设置 RoleIsCluster=true 时按 Name 不得误命中同名 ClusterRole。
		{
			ID:            "b-unflagged-cluster-name",
			Namespace:     "team-a",
			Name:          "unflagged-cluster-name",
			RoleRef:       "ns-admin",
			RoleIsCluster: false,
			Subjects:      []SubjectRef{{Kind: SubjectUser, Name: "frank"}},
		},
		// 防御性测试：命名空间级 RoleBinding 未设置 RoleIsCluster=true 时按 ClusterRole ID 引用也不得提权，确保 ID 与 Name 解析对称。
		{
			ID:            "b-unflagged-cluster-id",
			Namespace:     "team-a",
			Name:          "unflagged-cluster-id",
			RoleRef:       "cluster-ns-admin",
			RoleIsCluster: false,
			Subjects:      []SubjectRef{{Kind: SubjectUser, Name: "grace"}},
		},
		// 防御性测试：空主体记录绝不能匹配空 Principal。
		{
			ID:        "b-empty-subject",
			Namespace: "team-a",
			Name:      "empty-subject",
			RoleRef:   "dev",
			Subjects:  []SubjectRef{{Kind: SubjectUser, Name: ""}},
		},
	}

	cases := []struct {
		name         string
		principal    Principal
		verb         string
		resource     string
		namespace    string
		resourceName string
		wantAllowed  bool
	}{
		{"user allowed in own namespace", Principal{Name: "alice"}, VerbCreate, ResourceContainers, "team-a", "c1", true},
		{"user case/space normalized verb and resource", Principal{Name: "alice"}, " GET ", " Deployments ", "team-a", "d1", true},
		{"user denied other verb in own namespace", Principal{Name: "alice"}, VerbDelete, ResourceContainers, "team-a", "c1", false},
		{"user denied in other namespace", Principal{Name: "alice"}, VerbGet, ResourceContainers, "team-b", "c1", false},
		{"user denied cluster wildcard namespace", Principal{Name: "alice"}, VerbGet, ResourceContainers, "*", "", false},
		{"resource name matched", Principal{Name: "alice"}, VerbExec, ResourceContainersExec, "team-a", "web-1", true},
		{"resource name mismatched", Principal{Name: "alice"}, VerbExec, ResourceContainersExec, "team-a", "web-2", false},
		{"resource name required when rule restricts", Principal{Name: "alice"}, VerbExec, ResourceContainersExec, "team-a", "", false},
		{"group matched by role ID in default namespace (empty query ns)", Principal{Name: "charlie", Groups: []string{"devs"}}, VerbList, ResourceEvents, "", "", true},
		{"group denied outside default namespace", Principal{Name: "charlie", Groups: []string{"devs"}}, VerbList, ResourceEvents, "team-a", "", false},
		{"cluster role bound in team-a allows wildcard inside team-a", Principal{Name: "bob"}, VerbDelete, ResourceContainers, "team-a", "c1", true},
		{"cluster role bound in team-a denied in team-b", Principal{Name: "bob"}, VerbDelete, ResourceContainers, "team-b", "c1", false},
		{"cluster role bound in team-a denied cluster op", Principal{Name: "bob"}, VerbDrain, ResourceNodes, "*", "node-1", false},
		{"OU cluster binding allows node drain", Principal{Name: "ops-bot", OUs: []string{"sre"}}, VerbDrain, ResourceNodes, "*", "node-1", true},
		{"OU cluster binding allows node taint", Principal{Name: "ops-bot", OUs: []string{"sre"}}, VerbTaint, ResourceNodes, "*", "node-1", true},
		{"OU cluster binding allows create namespace", Principal{Name: "ops-bot", OUs: []string{"sre"}}, VerbCreate, ResourceNamespaces, "*", "team-c", true},
		{"OU cluster binding denied unlisted verb", Principal{Name: "ops-bot", OUs: []string{"sre"}}, VerbDelete, ResourceContainers, "team-a", "c1", false},
		{"malformed star namespace denied without IsClusterBinding", Principal{Name: "mallory"}, VerbDrain, ResourceNodes, "*", "node-1", false},
		{"cross-namespace role ID blocked", Principal{Name: "eve"}, VerbDelete, ResourceContainers, "team-a", "c1", false},
		{"cluster binding referencing namespaced role ID blocked", Principal{Name: "eve"}, VerbGet, ResourceContainers, "*", "c1", false},
		{"unflagged RoleIsCluster does not match ClusterRole by name", Principal{Name: "frank"}, VerbDelete, ResourceContainers, "team-a", "c1", false},
		{"unflagged RoleIsCluster does not match ClusterRole by ID", Principal{Name: "grace"}, VerbDelete, ResourceContainers, "team-a", "c1", false},
		{"empty principal fail closed", Principal{}, VerbGet, ResourceContainers, "team-a", "c1", false},
		{"empty verb fail closed", Principal{Name: "ops-bot", OUs: []string{"sre"}}, "", ResourceNodes, "*", "node-1", false},
		{"empty resource fail closed", Principal{Name: "ops-bot", OUs: []string{"sre"}}, VerbGet, "  ", "*", "node-1", false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, reason := Authorize(tc.principal, roles, bindings, tc.verb, tc.resource, tc.namespace, tc.resourceName)
			if got != tc.wantAllowed {
				t.Fatalf("Authorize() = (%v, %q), want %v", got, reason, tc.wantAllowed)
			}
			if reason == "" {
				t.Fatal("Authorize() must return a non-empty reason")
			}
		})
	}
}

func TestRBACCloneIsolation(t *testing.T) {
	now := time.Now().UTC()
	ns := NamespaceRecord{
		Name:      "team-a",
		Labels:    map[string]string{"owner": "a"},
		HardQuota: &ResourceQuotaSpec{CPUMillis: 1000, MemoryMB: 2048},
		CreatedAt: now,
		UpdatedAt: now,
	}
	nsClone := CloneNamespaceRecord(ns)
	nsClone.Labels["owner"] = "mutated"
	nsClone.HardQuota.CPUMillis = 9999
	if ns.Labels["owner"] != "a" || ns.HardQuota.CPUMillis != 1000 {
		t.Fatalf("CloneNamespaceRecord mutated source: %+v", ns)
	}

	role := RoleRecord{
		ID:        "r1",
		Namespace: "team-a",
		Name:      "dev",
		Rules: []PolicyRule{{
			APIGroups:     []string{"core"},
			Resources:     []string{ResourceContainers},
			Verbs:         []string{VerbGet},
			ResourceNames: []string{"c1"},
		}},
	}
	roleClone := CloneRoleRecord(role)
	roleClone.Rules[0].APIGroups[0] = "x"
	roleClone.Rules[0].Resources[0] = "x"
	roleClone.Rules[0].Verbs[0] = "x"
	roleClone.Rules[0].ResourceNames[0] = "x"
	if role.Rules[0].APIGroups[0] != "core" || role.Rules[0].Resources[0] != ResourceContainers || role.Rules[0].Verbs[0] != VerbGet || role.Rules[0].ResourceNames[0] != "c1" {
		t.Fatalf("CloneRoleRecord mutated source: %+v", role)
	}

	binding := RoleBindingRecord{
		ID:        "b1",
		Namespace: "team-a",
		Name:      "dev-b",
		RoleRef:   "r1",
		Subjects:  []SubjectRef{{Kind: SubjectUser, Name: "alice"}},
	}
	bindingClone := CloneRoleBindingRecord(binding)
	bindingClone.Subjects[0].Name = "bob"
	if binding.Subjects[0].Name != "alice" {
		t.Fatalf("CloneRoleBindingRecord mutated source: %+v", binding)
	}
}

func TestRecordNamespaceOmitEmptyLegacyJSONCompat(t *testing.T) {
	// 确保 ContainerSpec 未引入 Namespace 字段，从而保证 SpecHash 与历史 JSON 字节级兼容。
	specType := reflect.TypeOf(ContainerSpec{})
	if _, ok := specType.FieldByName("Namespace"); ok {
		t.Fatal("ContainerSpec must not have Namespace field")
	}

	specJSON, err := json.Marshal(ContainerSpec{Image: "nginx:1.25"})
	if err != nil {
		t.Fatalf("marshal ContainerSpec: %v", err)
	}
	if strings.Contains(string(specJSON), `"namespace"`) {
		t.Fatalf("ContainerSpec JSON must not contain namespace: %s", specJSON)
	}

	checkOmitAndRoundTrip := func(name string, empty any, populated any, target any, wantNS string) {
		t.Helper()
		bEmpty, err := json.Marshal(empty)
		if err != nil {
			t.Fatalf("%s marshal empty: %v", name, err)
		}
		if strings.Contains(string(bEmpty), `"namespace"`) {
			t.Fatalf("%s empty Namespace must be omitted, got: %s", name, bEmpty)
		}
		bPop, err := json.Marshal(populated)
		if err != nil {
			t.Fatalf("%s marshal populated: %v", name, err)
		}
		if !strings.Contains(string(bPop), `"namespace":"`+wantNS+`"`) {
			t.Fatalf("%s populated Namespace missing in JSON: %s", name, bPop)
		}
		if err := json.Unmarshal(bPop, target); err != nil {
			t.Fatalf("%s unmarshal populated: %v", name, err)
		}
	}

	var gotContainer ContainerRecord
	checkOmitAndRoundTrip("ContainerRecord",
		ContainerRecord{ID: "c1"},
		ContainerRecord{ID: "c1", Namespace: "team-a"},
		&gotContainer, "team-a",
	)
	if gotContainer.Namespace != "team-a" {
		t.Fatalf("ContainerRecord.Namespace = %q, want team-a", gotContainer.Namespace)
	}

	var gotDeployment DeploymentRecord
	checkOmitAndRoundTrip("DeploymentRecord",
		DeploymentRecord{ID: "d1", Name: "web"},
		DeploymentRecord{ID: "d1", Name: "web", Namespace: "team-b"},
		&gotDeployment, "team-b",
	)
	if gotDeployment.Namespace != "team-b" {
		t.Fatalf("DeploymentRecord.Namespace = %q, want team-b", gotDeployment.Namespace)
	}
	if cloned := CloneDeploymentRecord(gotDeployment); cloned.Namespace != "team-b" {
		t.Fatalf("CloneDeploymentRecord lost Namespace: %q", cloned.Namespace)
	}
	if clonedEmpty := CloneDeploymentRecord(DeploymentRecord{ID: "d2"}); clonedEmpty.Namespace != "" {
		t.Fatalf("CloneDeploymentRecord must preserve empty Namespace for legacy compat, got %q", clonedEmpty.Namespace)
	}
	if normDep := NormalizeDeploymentRecord(DeploymentRecord{ID: "d2"}); normDep.Namespace != DefaultNamespace {
		t.Fatalf("NormalizeDeploymentRecord.Namespace = %q, want %q", normDep.Namespace, DefaultNamespace)
	}

	var gotEvent EventRecord
	checkOmitAndRoundTrip("EventRecord",
		EventRecord{ID: "e1", Reason: "Scheduled"},
		EventRecord{ID: "e1", Namespace: "team-c", Reason: "Scheduled"},
		&gotEvent, "team-c",
	)
	if gotEvent.Namespace != "team-c" {
		t.Fatalf("EventRecord.Namespace = %q, want team-c", gotEvent.Namespace)
	}
}

func TestAuthorizeDeniesMalformedClusterScopeWithNamespace(t *testing.T) {
	p := Principal{Name: "alice", Groups: []string{"team-a"}}
	validClusterRole := RoleRecord{
		ID:            "crole:admin",
		Name:          "admin",
		IsClusterRole: true,
		Rules:         []PolicyRule{{Resources: []string{"*"}, Verbs: []string{"*"}}},
	}
	malformedClusterRole := RoleRecord{
		ID:            "crole:bad",
		Name:          "bad-admin",
		Namespace:     "team-a",
		IsClusterRole: true,
		Rules:         []PolicyRule{{Resources: []string{"*"}, Verbs: []string{"*"}}},
	}
	validClusterBinding := RoleBindingRecord{
		ID:               "crb:admin",
		Name:             "admin-binding",
		RoleRef:          validClusterRole.ID,
		RoleIsCluster:    true,
		IsClusterBinding: true,
		Subjects:         []SubjectRef{{Kind: SubjectUser, Name: "alice"}},
	}
	malformedClusterBinding := RoleBindingRecord{
		ID:               "crb:bad",
		Name:             "bad-binding",
		Namespace:        "team-a",
		RoleRef:          validClusterRole.ID,
		RoleIsCluster:    true,
		IsClusterBinding: true,
		Subjects:         []SubjectRef{{Kind: SubjectUser, Name: "alice"}},
	}
	bindingToMalformedClusterRole := RoleBindingRecord{
		ID:               "crb:to-bad-role",
		Name:             "to-bad-role",
		RoleRef:          malformedClusterRole.ID,
		RoleIsCluster:    true,
		IsClusterBinding: true,
		Subjects:         []SubjectRef{{Kind: SubjectUser, Name: "alice"}},
	}
	nsBindingToMalformedClusterRole := RoleBindingRecord{
		ID:            "rb:team-a:to-bad-role",
		Name:          "ns-to-bad-role",
		Namespace:     "team-a",
		RoleRef:       malformedClusterRole.ID,
		RoleIsCluster: true,
		Subjects:      []SubjectRef{{Kind: SubjectUser, Name: "alice"}},
	}

	// 畸形 ClusterRoleBinding（带非空 Namespace）在任何作用域都必须 fail-closed 拒绝。
	for _, targetNS := range []string{"*", "team-a", "team-b"} {
		if ok, _ := Authorize(p, []RoleRecord{validClusterRole}, []RoleBindingRecord{malformedClusterBinding}, VerbGet, ResourceContainers, targetNS, ""); ok {
			t.Fatalf("expected malformed ClusterRoleBinding denied for namespace=%q", targetNS)
		}
	}
	if bindingMatchesRole(malformedClusterBinding, validClusterRole) {
		t.Fatal("bindingMatchesRole must reject ClusterRoleBinding with non-empty Namespace")
	}

	// 畸形 ClusterRole（带非空 Namespace）即使被合法 ClusterRoleBinding 或命名空间级 RoleBinding 引用也必须拒绝。
	for _, targetNS := range []string{"*", "team-a"} {
		if ok, _ := Authorize(p, []RoleRecord{malformedClusterRole}, []RoleBindingRecord{bindingToMalformedClusterRole}, VerbGet, ResourceContainers, targetNS, ""); ok {
			t.Fatalf("expected malformed ClusterRole denied via ClusterRoleBinding for namespace=%q", targetNS)
		}
	}
	if ok, _ := Authorize(p, []RoleRecord{malformedClusterRole}, []RoleBindingRecord{nsBindingToMalformedClusterRole}, VerbGet, ResourceContainers, "team-a", ""); ok {
		t.Fatal("expected malformed ClusterRole denied via namespaced RoleBinding")
	}
	if bindingMatchesRole(validClusterBinding, malformedClusterRole) {
		t.Fatal("bindingMatchesRole must reject ClusterRole with non-empty Namespace")
	}
}

func TestResourceClusterValidationAndAuthorization(t *testing.T) {
	if ResourceCluster != "cluster" {
		t.Fatalf("ResourceCluster = %q, want %q", ResourceCluster, "cluster")
	}
	rule := PolicyRule{
		Resources: []string{" Cluster "},
		Verbs:     []string{VerbUpdate, VerbDelete},
	}
	if err := ValidatePolicyRule(rule); err != nil {
		t.Fatalf("expected ResourceCluster rule to be valid, got: %v", err)
	}
	if got := NormalizePolicyRule(rule).Resources; !reflect.DeepEqual(got, []string{ResourceCluster}) {
		t.Fatalf("normalized resources = %v, want [%s]", got, ResourceCluster)
	}

	roles := []RoleRecord{
		{
			ID:            "crole:cluster-ops",
			Name:          "cluster-ops",
			IsClusterRole: true,
			Rules:         []PolicyRule{{Resources: []string{ResourceCluster}, Verbs: []string{VerbUpdate, VerbDelete}}},
		},
	}
	bindings := []RoleBindingRecord{
		{
			ID:               "crb:ops",
			Name:             "ops-cluster-reconfig",
			RoleRef:          "cluster-ops",
			RoleIsCluster:    true,
			IsClusterBinding: true,
			Subjects:         []SubjectRef{{Kind: SubjectOU, Name: "platform-ops"}},
		},
		{
			ID:            "rb:team-a-local",
			Namespace:     "team-a",
			Name:          "local-cluster-role",
			RoleRef:       "cluster-ops",
			RoleIsCluster: true,
			Subjects:      []SubjectRef{{Kind: SubjectUser, Name: "alice"}},
		},
		{
			ID:               "rb:malformed-star",
			Namespace:        "*",
			Name:             "malformed-star",
			RoleRef:          "cluster-ops",
			RoleIsCluster:    true,
			IsClusterBinding: false,
			Subjects:         []SubjectRef{{Kind: SubjectUser, Name: "mallory"}},
		},
	}

	if ok, reason := Authorize(Principal{Name: "op", OUs: []string{"platform-ops"}}, roles, bindings, VerbUpdate, ResourceCluster, "*", ""); !ok {
		t.Fatalf("expected cluster binding to allow update cluster, denied: %s", reason)
	}
	if ok, reason := Authorize(Principal{Name: "op", OUs: []string{"platform-ops"}}, roles, bindings, VerbDelete, ResourceCluster, "*", ""); !ok {
		t.Fatalf("expected cluster binding to allow delete cluster, denied: %s", reason)
	}
	if ok, _ := Authorize(Principal{Name: "op", OUs: []string{"platform-ops"}}, roles, bindings, VerbGet, ResourceCluster, "*", ""); ok {
		t.Fatal("expected unlisted verb get on cluster to be denied")
	}
	if ok, _ := Authorize(Principal{Name: "alice"}, roles, bindings, VerbUpdate, ResourceCluster, "*", ""); ok {
		t.Fatal("expected namespaced binding to cluster role to be denied on cluster wildcard scope")
	}
	if ok, _ := Authorize(Principal{Name: "mallory"}, roles, bindings, VerbUpdate, ResourceCluster, "*", ""); ok {
		t.Fatal("expected malformed star namespace binding without IsClusterBinding to be denied on cluster resource")
	}
}
