package domain

import (
	"encoding/json"
	"regexp"
	"strings"
	"testing"
	"time"
)

func testBaseWorkloadSpec(policy RestartPolicy) ContainerSpec {
	return ContainerSpec{
		Image: "nginx:1.25",
		Resources: ResourceSpec{
			CPUMillis: 200,
			MemoryMB:  128,
			DiskMB:    64,
		},
		RestartPolicy: policy,
	}
}

func TestWorkloadsSpecHashInvarianceAndContainerOwnershipJSON(t *testing.T) {
	baseSpec := testBaseWorkloadSpec(RestartAlways)
	base := ContainerRecord{
		ID:             "c-1",
		Namespace:      "default",
		Name:           "web-0",
		Spec:           baseSpec,
		DesiredState:   DesiredRunning,
		ActualState:    ActualPending,
		PlacementEpoch: 1,
		Version:        1,
	}
	rawBase, err := json.Marshal(base)
	if err != nil {
		t.Fatalf("marshal base container: %v", err)
	}
	for _, forbidden := range []string{
		"owner_kind", "owner_id", "owner_revision", "owner_spec_hash",
		"ordinal", "hostname", "force_deleted",
	} {
		if strings.Contains(string(rawBase), forbidden) {
			t.Fatalf("zero-value ContainerRecord must omit %q for legacy JSON compat: %s", forbidden, rawBase)
		}
	}

	ord0 := int32(0)
	owned := base
	owned.OwnerKind = OwnerKindStatefulSet
	owned.OwnerID = "sts-1"
	owned.OwnerRevision = 3
	owned.OwnerSpecHash = "sha256:abc"
	owned.Ordinal = &ord0
	owned.Hostname = "web-0"
	owned.ForceDeleted = true

	// ContainerSpec 与其序列化哈希必须与归属字段完全解耦。
	h1 := computeTestSpecHash(t, base.Spec)
	h2 := computeTestSpecHash(t, owned.Spec)
	if h1 != h2 {
		t.Fatalf("SpecHash changed when ownership metadata set: %s vs %s", h1, h2)
	}
	specJSON, err := json.Marshal(owned.Spec)
	if err != nil {
		t.Fatalf("marshal spec: %v", err)
	}
	for _, forbidden := range []string{"owner_kind", "owner_id", "ordinal", "hostname", "force_deleted"} {
		if strings.Contains(string(specJSON), forbidden) {
			t.Fatalf("ContainerSpec must never contain %q: %s", forbidden, specJSON)
		}
	}

	rawOwned, err := json.Marshal(owned)
	if err != nil {
		t.Fatalf("marshal owned container: %v", err)
	}
	var decoded ContainerRecord
	if err := json.Unmarshal(rawOwned, &decoded); err != nil {
		t.Fatalf("unmarshal owned container: %v", err)
	}
	if decoded.OwnerKind != OwnerKindStatefulSet || decoded.OwnerID != "sts-1" ||
		decoded.OwnerRevision != 3 || decoded.OwnerSpecHash != "sha256:abc" ||
		decoded.Ordinal == nil || *decoded.Ordinal != 0 ||
		decoded.Hostname != "web-0" || !decoded.ForceDeleted {
		t.Fatalf("unexpected decoded ownership fields: %+v", decoded)
	}
}

func TestEndpointAddressHostnameJSONCompat(t *testing.T) {
	epEmpty := EndpointAddress{ContainerID: "c1", NodeID: "n1", PodIP: "10.0.0.2"}
	rawEmpty, err := json.Marshal(epEmpty)
	if err != nil {
		t.Fatalf("marshal endpoint without hostname: %v", err)
	}
	if strings.Contains(string(rawEmpty), "hostname") {
		t.Fatalf("empty EndpointAddress.Hostname must be omitted: %s", rawEmpty)
	}
	epWithHost := epEmpty
	epWithHost.Hostname = "db-0"
	rawHost, err := json.Marshal(epWithHost)
	if err != nil {
		t.Fatalf("marshal endpoint with hostname: %v", err)
	}
	var decoded EndpointAddress
	if err := json.Unmarshal(rawHost, &decoded); err != nil {
		t.Fatalf("unmarshal endpoint with hostname: %v", err)
	}
	if decoded.Hostname != "db-0" {
		t.Fatalf("expected hostname db-0, got %q", decoded.Hostname)
	}
}

func TestWorkloadsRBACVocabulary(t *testing.T) {
	resources := []string{
		ResourceHPAs, ResourceDaemonSets, ResourceJobs, ResourceCronJobs, ResourceStatefulSets,
	}
	verbs := []string{VerbTrigger, VerbForceDelete, VerbGet, VerbList, VerbCreate, VerbUpdate, VerbDelete, VerbScale}
	for _, res := range resources {
		rule := PolicyRule{Resources: []string{res}, Verbs: verbs}
		if err := ValidatePolicyRule(rule); err != nil {
			t.Fatalf("expected resource %q with workload verbs valid, got %v", res, err)
		}
	}
}

func TestHPARecordNormalizeValidateClone(t *testing.T) {
	rec := HPARecord{
		Name:             "web-hpa",
		TargetDeployment: "web",
		MinReplicas:      0,
		MaxReplicas:      5,
		TargetCPUPercent: 70,
	}
	if err := ValidateHPARecord(rec); err != nil {
		t.Fatalf("expected valid HPA, got %v", err)
	}
	norm := NormalizeHPARecord(rec)
	if norm.Namespace != DefaultNamespace || norm.MinReplicas != 1 ||
		norm.ScaleUpCooldownSec != 60 || norm.ScaleDownCooldownSec != 300 {
		t.Fatalf("unexpected normalized HPA defaults: %+v", norm)
	}
	now := time.Now().UTC()
	norm.LastScaleAt = &now
	cloned := CloneHPARecord(norm)
	*cloned.LastScaleAt = now.Add(time.Hour)
	if norm.LastScaleAt.Equal(*cloned.LastScaleAt) {
		t.Fatalf("CloneHPARecord must deep-copy LastScaleAt pointer")
	}

	invalidCases := []struct {
		name string
		mut  func(*HPARecord)
	}{
		{"bad name", func(h *HPARecord) { h.Name = "BAD_NAME" }},
		{"bad namespace", func(h *HPARecord) { h.Namespace = "bad/ns" }},
		{"empty target", func(h *HPARecord) { h.TargetDeployment = "" }},
		{"negative min", func(h *HPARecord) { h.MinReplicas = -1 }},
		{"max less than min", func(h *HPARecord) { h.MinReplicas = 3; h.MaxReplicas = 2 }},
		{"max zero with min default 1", func(h *HPARecord) { h.MinReplicas = 0; h.MaxReplicas = 0 }},
		{"no target percent", func(h *HPARecord) { h.TargetCPUPercent = 0; h.TargetMemPercent = 0 }},
		{"cpu over 10000", func(h *HPARecord) { h.TargetCPUPercent = 10001 }},
		{"mem negative", func(h *HPARecord) { h.TargetMemPercent = -1 }},
		{"negative up cooldown", func(h *HPARecord) { h.ScaleUpCooldownSec = -1 }},
		{"negative down cooldown", func(h *HPARecord) { h.ScaleDownCooldownSec = -1 }},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			cand := rec
			tc.mut(&cand)
			if err := ValidateHPARecord(cand); err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestDaemonSetJobCronJobStatefulSetValidation(t *testing.T) {
	// DaemonSet
	ds := DaemonSetRecord{Name: "node-agent", Template: testBaseWorkloadSpec("")}
	if err := ValidateDaemonSetRecord(ds); err != nil {
		t.Fatalf("expected valid DaemonSet, got %v", err)
	}
	normDS := NormalizeDaemonSetRecord(ds)
	if normDS.Namespace != DefaultNamespace || normDS.Template.RestartPolicy != RestartAlways {
		t.Fatalf("unexpected normalized DaemonSet: %+v", normDS)
	}
	badDS := ds
	badDS.Template.LivenessProbe = &ProbeSpec{Type: ProbeTCP, Port: 80, Period: -time.Second}
	if err := ValidateDaemonSetRecord(badDS); err == nil {
		t.Fatalf("expected negative probe rejected before normalize")
	}

	// Job: reject RestartAlways, allow BackoffLimit==0, default empty restart policy to Never.
	job := JobRecord{Name: "migrate-db", BackoffLimit: 0, Template: testBaseWorkloadSpec("")}
	if err := ValidateJobRecord(job); err != nil {
		t.Fatalf("expected valid Job with BackoffLimit=0, got %v", err)
	}
	normJob := NormalizeJobRecord(job)
	if normJob.Completions != 1 || normJob.Parallelism != 1 || normJob.BackoffLimit != 0 || normJob.Template.RestartPolicy != RestartNever {
		t.Fatalf("unexpected normalized Job: %+v", normJob)
	}
	jobAlways := job
	jobAlways.Template = testBaseWorkloadSpec(RestartAlways)
	if err := ValidateJobRecord(jobAlways); err == nil {
		t.Fatalf("expected Job with RestartAlways rejected")
	}
	jobNegBackoff := job
	jobNegBackoff.BackoffLimit = -1
	if err := ValidateJobRecord(jobNegBackoff); err == nil {
		t.Fatalf("expected Job with negative BackoffLimit rejected")
	}
	jobOnFailure := job
	jobOnFailure.Template = testBaseWorkloadSpec(RestartOnFailure)
	if err := ValidateJobRecord(jobOnFailure); err != nil {
		t.Fatalf("expected Job with RestartOnFailure valid, got %v", err)
	}

	// CronJob
	cj := CronJobRecord{
		Name:     "nightly-backup",
		Schedule: "0 2 * * *",
		JobTemplate: JobSpec{
			Template: testBaseWorkloadSpec(RestartNever),
		},
	}
	if err := ValidateCronJobRecord(cj); err != nil {
		t.Fatalf("expected valid CronJob, got %v", err)
	}
	normCJ := NormalizeCronJobRecord(cj)
	if normCJ.ConcurrencyPolicy != ConcurrencyAllow || normCJ.JobTemplate.Completions != 1 || normCJ.JobTemplate.Parallelism != 1 {
		t.Fatalf("unexpected normalized CronJob: %+v", normCJ)
	}
	cjBadPolicy := cj
	cjBadPolicy.ConcurrencyPolicy = "Unknown"
	if err := ValidateCronJobRecord(cjBadPolicy); err == nil {
		t.Fatalf("expected invalid ConcurrencyPolicy rejected")
	}
	cjBadSched := cj
	cjBadSched.Schedule = "0 0 31 2 *"
	if err := ValidateCronJobRecord(cjBadSched); err == nil {
		t.Fatalf("expected unsatisfiable Cron schedule rejected")
	}

	// StatefulSet
	sts := StatefulSetRecord{
		Name:        "pg",
		ServiceName: "pg-headless",
		Replicas:    2,
		Template:    testBaseWorkloadSpec(""),
		VolumeClaimTemplates: []VolumeClaimTemplate{
			{Name: "data", SizeMB: 1024, Target: "/var/lib/postgresql/data"},
		},
	}
	if err := ValidateStatefulSetRecord(sts); err != nil {
		t.Fatalf("expected valid StatefulSet, got %v", err)
	}
	normSTS := NormalizeStatefulSetRecord(sts)
	if normSTS.PodManagementPolicy != OrderedReady || normSTS.Namespace != DefaultNamespace || normSTS.Template.RestartPolicy != RestartAlways {
		t.Fatalf("unexpected normalized StatefulSet: %+v", normSTS)
	}
	stsBadTarget := CloneStatefulSetRecord(sts)
	stsBadTarget.VolumeClaimTemplates[0].Target = "/data/../escape"
	if err := ValidateStatefulSetRecord(stsBadTarget); err == nil {
		t.Fatalf("expected '..' mount target rejected")
	}
	stsDupTarget := CloneStatefulSetRecord(sts)
	stsDupTarget.Template.Volumes = []VolumeMount{{Type: VolumeTypeVolume, Name: "extra", Target: "/var/lib/postgresql/data"}}
	if err := ValidateStatefulSetRecord(stsDupTarget); err == nil {
		t.Fatalf("expected duplicate target across VolumeClaimTemplates and Template.Volumes rejected")
	}
	stsBadPolicy := CloneStatefulSetRecord(sts)
	stsBadPolicy.PodManagementPolicy = "Random"
	if err := ValidateStatefulSetRecord(stsBadPolicy); err == nil {
		t.Fatalf("expected invalid PodManagementPolicy rejected")
	}
	stsNegSize := CloneStatefulSetRecord(sts)
	stsNegSize.VolumeClaimTemplates[0].SizeMB = -1
	if err := ValidateStatefulSetRecord(stsNegSize); err == nil {
		t.Fatalf("expected negative SizeMB rejected")
	}
}

func TestStatefulSetVolumeNameUniquenessAndBounds(t *testing.T) {
	pat := regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$`)

	cases := [][4]any{
		{"default", "web", "data", int32(0)},
		{"team-a", "web", "data", int32(0)},
		{"team-b", "web", "data", int32(0)},
		{"a-b", "c", "data", int32(0)},
		{"a", "b-c", "data", int32(0)},
		{"default", "web", "data", int32(1)},
		{strings.Repeat("n", 60), strings.Repeat("s", 60), strings.Repeat("v", 60), int32(12)},
		{strings.Repeat("m", 60), strings.Repeat("s", 60), strings.Repeat("v", 60), int32(12)},
	}
	seen := make(map[string][4]any, len(cases))
	for _, c := range cases {
		name := StatefulSetVolumeName(c[0].(string), c[1].(string), c[2].(string), c[3].(int32))
		if !pat.MatchString(name) {
			t.Fatalf("volume name %q does not match required pattern for %v", name, c)
		}
		if prev, dup := seen[name]; dup {
			t.Fatalf("volume name collision %q between %v and %v", name, prev, c)
		}
		seen[name] = c
	}
	if StatefulSetVolumeName("", "web", "data", 0) != StatefulSetVolumeName("default", "web", "data", 0) {
		t.Fatalf("empty namespace must normalize identically to default")
	}
}

func TestCronScheduleParserAndDueSlot(t *testing.T) {
	// 基础解析与别名。
	for _, expr := range []string{"* * * * *", "*/15 9-17 * * 1-5", "0 0 1,15 * *", "0 12 * * 7", "@hourly", "@daily", "@weekly", "@monthly", "@yearly"} {
		if _, err := ParseCronSchedule(expr); err != nil {
			t.Fatalf("expected valid cron %q, got %v", expr, err)
		}
	}

	// 非法输入 fail-closed。
	for _, bad := range []string{
		"",
		"* * * *",
		"* * * * * *",
		"60 * * * *",
		"* 24 * * *",
		"* * 0 * *",
		"* * 32 * *",
		"* * * 0 *",
		"* * * 13 *",
		"* * * * 8",
		"5-2 * * * *",
		"*/0 * * * *",
		"*/-2 * * * *",
		"1,,2 * * * *",
		"1/2/3 * * * *",
		"0 0 31 2 *",
		"0 0 30 2 *",
		"0 0 31 4 *",
		"+5 * * * *",
		"*/+2 * * * *",
		"1-+5 * * * *",
		"@unknown",
	} {
		if _, err := ParseCronSchedule(bad); err == nil {
			t.Fatalf("expected invalid cron %q rejected", bad)
		}
	}

	// POSIX / Kubernetes DOM 与 DOW 同时受限时取 OR 语义：每月 13 日 或 星期五。
	s, err := ParseCronSchedule("30 8 13 * 5")
	if err != nil {
		t.Fatalf("parse OR cron: %v", err)
	}
	// 2027-01-12 Tue 08:30 -> 下一次命中为 2027-01-13 Wed 08:30（命中 DOM=13）。
	n1 := s.NextScheduleTime(time.Date(2027, 1, 12, 8, 30, 0, 0, time.UTC))
	want1 := time.Date(2027, 1, 13, 8, 30, 0, 0, time.UTC)
	if !n1.Equal(want1) {
		t.Fatalf("DOM OR match mismatch: got %v want %v", n1, want1)
	}
	// 2027-01-13 08:30 -> 下一次命中为 2027-01-15 Fri 08:30（命中 DOW=5）。
	n2 := s.NextScheduleTime(n1)
	want2 := time.Date(2027, 1, 15, 8, 30, 0, 0, time.UTC)
	if !n2.Equal(want2) {
		t.Fatalf("DOW OR match mismatch: got %v want %v", n2, want2)
	}

	// DOW=7 等价周日 0。
	sunday, err := ParseCronSchedule("0 6 * * 7")
	if err != nil {
		t.Fatalf("parse DOW=7: %v", err)
	}
	nextSun := sunday.NextScheduleTime(time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)) // Sat
	if nextSun.Weekday() != time.Sunday || nextSun.Hour() != 6 {
		t.Fatalf("expected Sunday 06:00 UTC, got %v (%s)", nextSun, nextSun.Weekday())
	}

	// 闰年 2 月 29 日跨年查找。
	leap, err := ParseCronSchedule("0 0 29 2 *")
	if err != nil {
		t.Fatalf("parse leap day: %v", err)
	}
	nextLeap := leap.NextScheduleTime(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC))
	wantLeap := time.Date(2028, 2, 29, 0, 0, 0, 0, time.UTC)
	if !nextLeap.Equal(wantLeap) {
		t.Fatalf("expected leap day %v, got %v", wantLeap, nextLeap)
	}

	// DueScheduleSlot 测试：首次 nil、未到期、恰好到期、跳过多槽取最新到期槽。
	slot, due := DueScheduleSlot("*/5 * * * *", nil, time.Date(2027, 1, 2, 10, 5, 40, 0, time.UTC))
	if !due || !slot.Equal(time.Date(2027, 1, 2, 10, 5, 0, 0, time.UTC)) {
		t.Fatalf("expected nil-last matching slot 10:05 due, got (%v, %v)", slot, due)
	}
	if _, due := DueScheduleSlot("*/5 * * * *", nil, time.Date(2027, 1, 2, 10, 4, 59, 0, time.UTC)); due {
		t.Fatalf("expected nil-last non-matching minute not due")
	}
	last := time.Date(2027, 1, 2, 10, 0, 0, 0, time.UTC)
	if _, due := DueScheduleSlot("*/5 * * * *", &last, time.Date(2027, 1, 2, 10, 4, 59, 0, time.UTC)); due {
		t.Fatalf("expected before next slot not due")
	}
	slot, due = DueScheduleSlot("*/5 * * * *", &last, time.Date(2027, 1, 2, 10, 12, 30, 0, time.UTC))
	if !due || !slot.Equal(time.Date(2027, 1, 2, 10, 10, 0, 0, time.UTC)) {
		t.Fatalf("expected latest missed slot 10:10 due, got (%v, %v)", slot, due)
	}
	if _, due := DueScheduleSlot("invalid cron", &last, time.Date(2027, 1, 2, 10, 12, 0, 0, time.UTC)); due {
		t.Fatalf("expected invalid schedule not due")
	}
}
