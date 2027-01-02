package store

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

func workloadTestSpec(policy domain.RestartPolicy) domain.ContainerSpec {
	return domain.ContainerSpec{
		Image: "busybox:1.36",
		Resources: domain.ResourceSpec{
			CPUMillis: 100,
			MemoryMB:  64,
			DiskMB:    32,
		},
		RestartPolicy: policy,
	}
}

func workloadTestNode(id string) domain.NodeRecord {
	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	return domain.NodeRecord{
		ID:             id,
		Address:        id + ":9000",
		Connectivity:   domain.NodeReady,
		Capacity:       domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 4096, DiskMB: 4096},
		PortRangeStart: 20000,
		PortRangeEnd:   20100,
		LeaseTTL:       15 * time.Second,
		LastHeartbeat:  now,
		LeaseExpiresAt: now.Add(15 * time.Second),
	}
}

func TestWorkloadsReservedIdempotencyPrefixesAndScopeIsolation(t *testing.T) {
	base := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	eng := NewStateEngine(100)

	for _, bad := range []string{"hpa:k", "ds:k", "job:k", "cj:k", "sts:k", "ns:k", "dep:k", "svc:k"} {
		if err := validateIdempotencyKey(bad); err == nil {
			t.Fatalf("expected reserved prefix %q rejected", bad)
		}
	}

	// 在 default 与 team-a 中构造与容器 ID 冲突的各 Workload 幂等键，验证 idempotencyKeyInScope 绝不误命中。
	ns := domain.NamespaceRecord{Name: "team-a"}
	if _, _, _, err := eng.ApplyCommand(1, Command{Op: OpUpsertNamespace, Now: base, Namespace: &ns}); err != nil {
		t.Fatalf("create team-a: %v", err)
	}
	for _, key := range []string{
		"hpa:col", "ds:col", "job:col", "cj:col", "sts:col",
	} {
		if idempotencyKeyInScope(key, domain.DefaultNamespace, false) || idempotencyKeyInScope(key, domain.DefaultNamespace, true) {
			t.Fatalf("default container/deployment scope must exclude %q", key)
		}
		nsKey := "ns:team-a:" + key
		if idempotencyKeyInScope(nsKey, "team-a", false) || idempotencyKeyInScope(nsKey, "team-a", true) {
			t.Fatalf("team-a container/deployment scope must exclude %q", nsKey)
		}
	}

	// 删除同名/同 ID 容器不得墓碑化任何 Workload 幂等键。
	cDef := domain.ContainerRecord{ID: "col-id", Namespace: "default", Spec: workloadTestSpec(domain.RestartAlways)}
	if _, _, _, err := eng.ApplyCommand(2, Command{Op: OpCreateContainer, Now: base, Container: &cDef, IdempotencyKey: "k1", SpecHash: "h-c"}); err != nil {
		t.Fatalf("create default container: %v", err)
	}
	eng.idempotency["hpa:k1"] = domain.IdempotencyRecord{Key: "hpa:k1", ContainerID: "col-id", SpecHash: "h-hpa"}
	eng.idempotency["ds:k1"] = domain.IdempotencyRecord{Key: "ds:k1", ContainerID: "col-id", SpecHash: "h-ds"}
	eng.idempotency["job:k1"] = domain.IdempotencyRecord{Key: "job:k1", ContainerID: "col-id", SpecHash: "h-job"}
	eng.idempotency["cj:k1"] = domain.IdempotencyRecord{Key: "cj:k1", ContainerID: "col-id", SpecHash: "h-cj"}
	eng.idempotency["sts:k1"] = domain.IdempotencyRecord{Key: "sts:k1", ContainerID: "col-id", SpecHash: "h-sts"}

	if _, _, _, err := eng.ApplyCommand(3, Command{Op: OpFinalizeDeleteContainer, Now: base, ContainerID: "col-id", ExpectedVersion: 1}); err != nil {
		t.Fatalf("delete container: %v", err)
	}
	if !eng.idempotency["k1"].Deleted {
		t.Fatalf("expected container idempotency key tombstoned")
	}
	for _, k := range []string{"hpa:k1", "ds:k1", "job:k1", "cj:k1", "sts:k1"} {
		if eng.idempotency[k].Deleted {
			t.Fatalf("deleting container must not tombstone workload key %q", k)
		}
	}
}

func TestPinnedNodeIDEnforcedWithoutVolumes(t *testing.T) {
	base := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	eng := NewStateEngine(100)
	n1, n2 := workloadTestNode("n1"), workloadTestNode("n2")
	_, _, _, _ = eng.ApplyCommand(1, Command{Op: OpUpsertNode, Now: base, Node: &n1})
	_, _, _, _ = eng.ApplyCommand(2, Command{Op: OpUpsertNode, Now: base, Node: &n2})

	ds := domain.DaemonSetRecord{ID: "ds-1", Namespace: "default", Name: "agent", Template: workloadTestSpec(domain.RestartAlways)}
	if _, _, _, err := eng.ApplyCommand(3, Command{Op: OpCreateDaemonSet, Now: base, DaemonSet: &ds}); err != nil {
		t.Fatalf("create ds: %v", err)
	}

	// 无卷 DaemonSet 容器显式指定 PinnedNodeID = "n1"。
	c := domain.ContainerRecord{
		ID:           "c-ds-n1",
		Namespace:    "default",
		Spec:         workloadTestSpec(domain.RestartAlways), // len(Volumes) == 0
		OwnerKind:    domain.OwnerKindDaemonSet,
		OwnerID:      "ds-1",
		PinnedNodeID: "n1",
		Hostname:     "agent-n1",
	}
	if _, _, _, err := eng.ApplyCommand(4, Command{Op: OpCreateContainer, Now: base, Container: &c}); err != nil {
		t.Fatalf("create pinned volumeless container: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(5, Command{Op: OpAssignContainer, Now: base, ContainerID: "c-ds-n1", NodeID: "n2", ExpectedVersion: 1}); !errors.Is(err, ErrNodeNotSchedulable) {
		t.Fatalf("expected ErrNodeNotSchedulable for volumeless pinned container assigned to n2, got %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(6, Command{Op: OpAssignContainer, Now: base, ContainerID: "c-ds-n1", NodeID: "n1", ExpectedVersion: 1}); err != nil {
		t.Fatalf("expected assignment to pinned node n1 to succeed, got %v", err)
	}
}

func TestContainerOwnershipFKImmutabilityAndForceDeleteTransition(t *testing.T) {
	base := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	eng := NewStateEngine(100)
	ns := domain.NamespaceRecord{Name: "team-a"}
	_, _, _, _ = eng.ApplyCommand(1, Command{Op: OpUpsertNamespace, Now: base, Namespace: &ns})

	// 未知 OwnerKind 或不存在的 OwnerID 必须拒绝。
	badOwner := domain.ContainerRecord{ID: "c-bad1", Namespace: "default", Spec: workloadTestSpec(domain.RestartAlways), OwnerKind: "Unknown", OwnerID: "x"}
	if _, _, _, err := eng.ApplyCommand(2, Command{Op: OpCreateContainer, Now: base, Container: &badOwner}); err == nil {
		t.Fatalf("expected unknown OwnerKind rejected")
	}
	missingOwner := domain.ContainerRecord{ID: "c-bad2", Namespace: "default", Spec: workloadTestSpec(domain.RestartAlways), OwnerKind: domain.OwnerKindJob, OwnerID: "job-missing"}
	if _, _, _, err := eng.ApplyCommand(3, Command{Op: OpCreateContainer, Now: base, Container: &missingOwner}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing owner, got %v", err)
	}

	// 跨命名空间归属与 Deleting 归属拒绝。
	sts := domain.StatefulSetRecord{ID: "sts-a", Namespace: "team-a", Name: "db", Replicas: 1, Template: workloadTestSpec(domain.RestartAlways)}
	if _, _, _, err := eng.ApplyCommand(4, Command{Op: OpCreateStatefulSet, Now: base, StatefulSet: &sts}); err != nil {
		t.Fatalf("create sts: %v", err)
	}
	ord0 := int32(0)
	crossNS := domain.ContainerRecord{ID: "c-cross", Namespace: "default", Spec: workloadTestSpec(domain.RestartAlways), OwnerKind: domain.OwnerKindStatefulSet, OwnerID: "sts-a", Ordinal: &ord0}
	if _, _, _, err := eng.ApplyCommand(5, Command{Op: OpCreateContainer, Now: base, Container: &crossNS}); err == nil {
		t.Fatalf("expected cross-namespace owner rejected")
	}

	// 合法创建并验证 OwnerKind/OwnerID/Ordinal/Hostname 不可变，ForceDeleted 允许 false->true 但禁止 true->false。
	okC := domain.ContainerRecord{ID: "c-sts-0", Namespace: "team-a", Spec: workloadTestSpec(domain.RestartAlways), OwnerKind: domain.OwnerKindStatefulSet, OwnerID: "sts-a", Ordinal: &ord0, Hostname: "db-0"}
	res, _, _, err := eng.ApplyCommand(6, Command{Op: OpCreateContainer, Now: base, Container: &okC})
	if err != nil {
		t.Fatalf("create sts container: %v", err)
	}
	// 修改原始指针不得影响状态机内 Ordinal 副本。
	ord0 = 9
	got, _ := eng.GetContainer("c-sts-0")
	if got.Ordinal == nil || *got.Ordinal != 0 {
		t.Fatalf("expected Ordinal deep-copied as 0, got %v", got.Ordinal)
	}

	badMut := cloneContainer(res.Container)
	badMut.OwnerID = "sts-other"
	if _, _, _, err := eng.ApplyCommand(7, Command{Op: OpUpdateContainer, Now: base, ContainerID: "c-sts-0", ExpectedVersion: 1, NextContainer: &badMut}); err == nil {
		t.Fatalf("expected OwnerID mutation rejected")
	}
	badOrd := int32(1)
	badMut2 := cloneContainer(res.Container)
	badMut2.Ordinal = &badOrd
	if _, _, _, err := eng.ApplyCommand(8, Command{Op: OpUpdateContainer, Now: base, ContainerID: "c-sts-0", ExpectedVersion: 1, NextContainer: &badMut2}); err == nil {
		t.Fatalf("expected Ordinal mutation rejected")
	}
	badMut3 := cloneContainer(res.Container)
	badMut3.Hostname = "db-99"
	if _, _, _, err := eng.ApplyCommand(9, Command{Op: OpUpdateContainer, Now: base, ContainerID: "c-sts-0", ExpectedVersion: 1, NextContainer: &badMut3}); err == nil {
		t.Fatalf("expected Hostname mutation rejected")
	}
	forceMut := cloneContainer(res.Container)
	forceMut.ForceDeleted = true
	resForced, _, _, err := eng.ApplyCommand(10, Command{Op: OpUpdateContainer, Now: base, ContainerID: "c-sts-0", ExpectedVersion: 1, NextContainer: &forceMut})
	if err != nil || !resForced.Container.ForceDeleted {
		t.Fatalf("expected ForceDeleted false->true allowed, got res=%+v err=%v", resForced.Container, err)
	}
	unforceMut := cloneContainer(resForced.Container)
	unforceMut.ForceDeleted = false
	if _, _, _, err := eng.ApplyCommand(11, Command{Op: OpUpdateContainer, Now: base, ContainerID: "c-sts-0", ExpectedVersion: 2, NextContainer: &unforceMut}); err == nil {
		t.Fatalf("expected ForceDeleted true->false rejected")
	}

	// Owner 筛选。
	filtered := eng.ListContainers(ContainerFilter{OwnerKind: domain.OwnerKindStatefulSet, OwnerID: "sts-a"})
	if len(filtered) != 1 || filtered[0].ID != "c-sts-0" {
		t.Fatalf("unexpected ListContainers owner filter result: %+v", filtered)
	}
}

func TestAtomicScheduleCronJobRunPoliciesAndTombstoneReplay(t *testing.T) {
	base := time.Date(2027, 1, 2, 10, 0, 0, 0, time.UTC)
	slot1 := time.Date(2027, 1, 2, 10, 5, 0, 0, time.UTC)
	slot2 := time.Date(2027, 1, 2, 10, 10, 0, 0, time.UTC)
	slot3 := time.Date(2027, 1, 2, 10, 15, 0, 0, time.UTC)
	eng := NewStateEngine(100)

	// 1. Forbid 策略：首个 slot 创建 Job + 更新 CronJob 在同一 WAL 帧内；第二个 slot 在有活跃 Job 时 NoOp。
	cj := domain.CronJobRecord{
		ID:                "cj-1",
		Namespace:         "default",
		Name:              "backup",
		Schedule:          "*/5 * * * *",
		ConcurrencyPolicy: domain.ConcurrencyForbid,
		JobTemplate: domain.JobSpec{
			Completions:  1,
			Parallelism:  1,
			BackoffLimit: 2,
			Template:     workloadTestSpec(domain.RestartNever),
		},
		SpecHash: "cj-hash-1",
	}
	resCJ, _, _, err := eng.ApplyCommand(1, Command{Op: OpCreateCronJob, Now: base, CronJob: &cj})
	if err != nil {
		t.Fatalf("create cronjob: %v", err)
	}

	res1, wal1, noOp1, err := eng.ApplyCommand(2, Command{
		Op:              OpScheduleCronJobRun,
		Now:             slot1,
		CronJobID:       "cj-1",
		ExpectedVersion: resCJ.CronJob.Version,
		ScheduledAt:     slot1,
	})
	if err != nil || noOp1 || wal1.Job == nil || wal1.CronJob == nil || len(wal1.Idempotencies) != 1 {
		t.Fatalf("expected single atomic WAL frame with Job+CronJob+Idempotency, got noOp=%v wal=%+v err=%v", noOp1, wal1, err)
	}
	if res1.CronJob.LastScheduleTime == nil || !res1.CronJob.LastScheduleTime.Equal(slot1) {
		t.Fatalf("expected LastScheduleTime advanced to slot1, got %v", res1.CronJob.LastScheduleTime)
	}

	// CAS 冲突检查。
	if _, _, _, err := eng.ApplyCommand(3, Command{
		Op: OpScheduleCronJobRun, Now: slot2, CronJobID: "cj-1", ExpectedVersion: 1, ScheduledAt: slot2,
	}); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("expected ErrVersionConflict, got %v", err)
	}

	// 活跃 Job 未完成时，Forbid 策略应返回 noOp。
	_, _, noOp2, err := eng.ApplyCommand(4, Command{
		Op: OpScheduleCronJobRun, Now: slot2, CronJobID: "cj-1", ExpectedVersion: res1.CronJob.Version, ScheduledAt: slot2,
	})
	if err != nil || !noOp2 {
		t.Fatalf("expected Forbid policy noOp while active job exists, got noOp=%v err=%v", noOp2, err)
	}

	// 2. 切换为 Replace 策略：在单帧 WAL 中标记旧活跃 Job Deleting/Replaced 并创建新 Job。
	cjReplace := domain.CloneCronJobRecord(res1.CronJob)
	cjReplace.ConcurrencyPolicy = domain.ConcurrencyReplace
	resRepCJ, _, _, err := eng.ApplyCommand(5, Command{Op: OpUpdateCronJob, Now: slot2, CronJobID: "cj-1", ExpectedVersion: res1.CronJob.Version, CronJob: &cjReplace})
	if err != nil {
		t.Fatalf("update cronjob to Replace: %v", err)
	}
	res2, wal2, noOpRep, err := eng.ApplyCommand(6, Command{
		Op: OpScheduleCronJobRun, Now: slot2, CronJobID: "cj-1", ExpectedVersion: resRepCJ.CronJob.Version, ScheduledAt: slot2,
	})
	if err != nil || noOpRep || len(wal2.Jobs) != 1 || wal2.Job == nil {
		t.Fatalf("expected Replace atomic frame with superseded Jobs slice + new Job, got noOp=%v wal=%+v err=%v", noOpRep, wal2, err)
	}
	oldJobAfter, _ := eng.GetJob(res1.Job.ID)
	if !oldJobAfter.Deleting || !oldJobAfter.Completed || oldJobAfter.CompletionReason != "Replaced" {
		t.Fatalf("expected old job marked Replaced/Deleting/Completed, got %+v", oldJobAfter)
	}
	if len(res2.CronJob.ActiveJobIDs) != 1 || res2.CronJob.ActiveJobIDs[0] != res2.Job.ID {
		t.Fatalf("expected ActiveJobIDs=[%s], got %v", res2.Job.ID, res2.CronJob.ActiveJobIDs)
	}

	// 3. 模拟槽位 slot3 的幂等墓碑已存在（使用独立 cjslot: 前缀，例如历史 Job 已 GC），
	//    仍应幂等推进 LastScheduleTime 而不报错也不重建重复 Job。
	slot3Key := workloadIdempotencyKey(domain.DefaultNamespace, cronJobSlotIdempotencyPrefix, "cj-1:"+itoa64(slot3.Unix()))
	eng.idempotency[slot3Key] = domain.IdempotencyRecord{Key: slot3Key, ContainerID: "job-gc-gone", SpecHash: "cj-hash-1", Deleted: true}
	jobsBefore := len(eng.jobs)
	res3, _, noOp3, err := eng.ApplyCommand(7, Command{
		Op: OpScheduleCronJobRun, Now: slot3, CronJobID: "cj-1", ExpectedVersion: res2.CronJob.Version, ScheduledAt: slot3,
	})
	if err != nil || noOp3 || !res3.Replayed {
		t.Fatalf("expected tombstoned slot replay to advance LastScheduleTime cleanly, got res=%+v noOp=%v err=%v", res3, noOp3, err)
	}
	if res3.CronJob.LastScheduleTime == nil || !res3.CronJob.LastScheduleTime.Equal(slot3) {
		t.Fatalf("expected LastScheduleTime advanced to slot3, got %v", res3.CronJob.LastScheduleTime)
	}
	if len(eng.jobs) != jobsBefore {
		t.Fatalf("tombstoned slot must not recreate duplicate Job")
	}

	// 4. Suspend 时 noOp。
	cjSusp := domain.CloneCronJobRecord(res3.CronJob)
	cjSusp.Suspend = true
	resSusp, _, _, err := eng.ApplyCommand(8, Command{Op: OpUpdateCronJob, Now: slot3, CronJobID: "cj-1", ExpectedVersion: res3.CronJob.Version, CronJob: &cjSusp})
	if err != nil {
		t.Fatalf("suspend cronjob: %v", err)
	}
	slot4 := slot3.Add(5 * time.Minute)
	if _, _, noOp4, err := eng.ApplyCommand(9, Command{
		Op: OpScheduleCronJobRun, Now: slot4, CronJobID: "cj-1", ExpectedVersion: resSusp.CronJob.Version, ScheduledAt: slot4,
	}); err != nil || !noOp4 {
		t.Fatalf("expected suspended cronjob noOp, got noOp=%v err=%v", noOp4, err)
	}
}

func itoa64(v int64) string {
	return strconv.FormatInt(v, 10)
}

func TestWorkloadsReferenceAndNamespaceDeleteGuards(t *testing.T) {
	base := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	eng := NewStateEngine(100)
	ns := domain.NamespaceRecord{Name: "team-g"}
	_, _, _, _ = eng.ApplyCommand(1, Command{Op: OpUpsertNamespace, Now: base, Namespace: &ns})

	// Deployment 被 HPA 引用时拒绝终结删除。
	dep := domain.DeploymentRecord{ID: "dep-g", Namespace: "team-g", Name: "web", Replicas: 1, Template: workloadTestSpec(domain.RestartAlways)}
	_, _, _, _ = eng.ApplyCommand(2, Command{Op: OpCreateDeployment, Now: base, Deployment: &dep})
	hpa := domain.HPARecord{ID: "hpa-g", Namespace: "team-g", Name: "web-hpa", TargetDeployment: "web", MinReplicas: 1, MaxReplicas: 3, TargetCPUPercent: 60}
	if _, _, _, err := eng.ApplyCommand(3, Command{Op: OpCreateHPA, Now: base, HPA: &hpa}); err != nil {
		t.Fatalf("create hpa: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(4, Command{Op: OpFinalizeDeleteDeployment, Now: base, DeploymentID: "dep-g", ExpectedVersion: 1}); !errors.Is(err, ErrDeploymentReferencedByHPA) {
		t.Fatalf("expected ErrDeploymentReferencedByHPA, got %v", err)
	}

	// DaemonSet / Job / StatefulSet 有归属容器时拒绝终结删除。
	ds := domain.DaemonSetRecord{ID: "ds-g", Namespace: "team-g", Name: "ds", Template: workloadTestSpec(domain.RestartAlways)}
	_, _, _, _ = eng.ApplyCommand(5, Command{Op: OpCreateDaemonSet, Now: base, DaemonSet: &ds})
	cDS := domain.ContainerRecord{ID: "c-ds-g", Namespace: "team-g", Spec: workloadTestSpec(domain.RestartAlways), OwnerKind: domain.OwnerKindDaemonSet, OwnerID: "ds-g"}
	_, _, _, _ = eng.ApplyCommand(6, Command{Op: OpCreateContainer, Now: base, Container: &cDS})
	if _, _, _, err := eng.ApplyCommand(7, Command{Op: OpFinalizeDeleteDaemonSet, Now: base, DaemonSetID: "ds-g", ExpectedVersion: 1}); !errors.Is(err, ErrWorkloadHasContainers) {
		t.Fatalf("expected ErrWorkloadHasContainers for ds, got %v", err)
	}

	// CronJob 有子 Job 时拒绝终结删除。
	cj := domain.CronJobRecord{ID: "cj-g", Namespace: "team-g", Name: "cj", Schedule: "0 * * * *", JobTemplate: domain.JobSpec{Template: workloadTestSpec(domain.RestartNever)}}
	_, _, _, _ = eng.ApplyCommand(8, Command{Op: OpCreateCronJob, Now: base, CronJob: &cj})
	j := domain.JobRecord{ID: "job-g", Namespace: "team-g", Name: "j1", CronJobID: "cj-g", Template: workloadTestSpec(domain.RestartNever)}
	_, _, _, _ = eng.ApplyCommand(9, Command{Op: OpCreateJob, Now: base, Job: &j})
	if _, _, _, err := eng.ApplyCommand(10, Command{Op: OpFinalizeDeleteCronJob, Now: base, CronJobID: "cj-g", ExpectedVersion: 1}); !errors.Is(err, ErrCronJobHasJobs) {
		t.Fatalf("expected ErrCronJobHasJobs, got %v", err)
	}

	// Namespace 在仍存在 HPA 等工作负载时拒绝终结删除。
	_, _, _, _ = eng.ApplyCommand(11, Command{Op: OpFinalizeDeleteContainer, Now: base, ContainerID: "c-ds-g", ExpectedVersion: 1})
	_, _, _, _ = eng.ApplyCommand(12, Command{Op: OpFinalizeDeleteDaemonSet, Now: base, DaemonSetID: "ds-g", ExpectedVersion: 1})
	_, _, _, _ = eng.ApplyCommand(13, Command{Op: OpFinalizeDeleteJob, Now: base, JobID: "job-g", ExpectedVersion: 1})
	_, _, _, _ = eng.ApplyCommand(14, Command{Op: OpFinalizeDeleteCronJob, Now: base, CronJobID: "cj-g", ExpectedVersion: 1})
	if _, _, _, err := eng.ApplyCommand(15, Command{Op: OpFinalizeDeleteNamespace, Now: base, DeleteNamespaceName: "team-g", ExpectedVersion: 1}); !errors.Is(err, ErrNamespaceNotEmpty) {
		t.Fatalf("expected ErrNamespaceNotEmpty while HPA & Deployment remain, got %v", err)
	}
	// 删除 HPA 后才允许删除 Deployment；再清空 Deployment 后才允许删除 Namespace。
	if _, _, _, err := eng.ApplyCommand(16, Command{Op: OpFinalizeDeleteHPA, Now: base, HPAID: "hpa-g", ExpectedVersion: 1}); err != nil {
		t.Fatalf("delete hpa: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(17, Command{Op: OpFinalizeDeleteDeployment, Now: base, DeploymentID: "dep-g", ExpectedVersion: 1}); err != nil {
		t.Fatalf("delete dep after hpa removed: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(18, Command{Op: OpFinalizeDeleteNamespace, Now: base, DeleteNamespaceName: "team-g", ExpectedVersion: 1}); err != nil {
		t.Fatalf("delete empty namespace: %v", err)
	}
}

func TestWorkloadsLegacySnapshotCompatAndStoreRestart(t *testing.T) {
	// 1. 遗留快照（缺少 5 张新表）在 loadSnapshot 与 RaftStore.Restore 下均初始化非 nil map。
	dir := t.TempDir()
	legacySnapPath := filepath.Join(dir, snapFileName)
	legacyPayload := `{"last_seq":5,"nodes":{},"containers":{},"idempotency":{}}`
	if err := os.WriteFile(legacySnapPath, []byte(legacyPayload), 0o644); err != nil {
		t.Fatalf("write legacy snapshot: %v", err)
	}
	snap, err := loadSnapshot(legacySnapPath)
	if err != nil {
		t.Fatalf("loadSnapshot legacy: %v", err)
	}
	if snap.HPAs == nil || snap.DaemonSets == nil || snap.Jobs == nil || snap.CronJobs == nil || snap.StatefulSets == nil {
		t.Fatalf("loadSnapshot must initialize all 5 workload maps non-nil: %+v", snap)
	}

	eng := NewStateEngine(50)
	rs := &RaftStore{engine: eng}
	if err := rs.Restore(5, 1, []byte(legacyPayload)); err != nil {
		t.Fatalf("RaftStore.Restore legacy: %v", err)
	}
	// Restore 后直接写入任意新表不应 panic。
	base := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	hpa := domain.HPARecord{ID: "hpa-r", Namespace: "default", Name: "h", TargetDeployment: "d", MinReplicas: 1, MaxReplicas: 2, TargetCPUPercent: 50}
	if _, _, _, err := rs.engine.ApplyCommand(6, Command{Op: OpCreateHPA, Now: base, HPA: &hpa}); err != nil {
		t.Fatalf("apply HPA after legacy restore: %v", err)
	}

	// 2. Store 全流程 WAL + Snapshot 重启恢复。
	storeDir := t.TempDir()
	st, err := Open(StoreConfig{DataDir: storeDir, CompactThreshold: 100})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	if _, _, err := st.CreateHPA(domain.HPARecord{ID: "hpa-1", Name: "h1", TargetDeployment: "d1", MinReplicas: 1, MaxReplicas: 4, TargetCPUPercent: 80}, "hk1", "hh1"); err != nil {
		t.Fatalf("CreateHPA: %v", err)
	}
	if _, _, err := st.CreateDaemonSet(domain.DaemonSetRecord{ID: "ds-1", Name: "ds1", Template: workloadTestSpec(domain.RestartAlways)}, "dk1", "dh1"); err != nil {
		t.Fatalf("CreateDaemonSet: %v", err)
	}
	if _, _, err := st.CreateCronJob(domain.CronJobRecord{ID: "cj-1", Name: "cj1", Schedule: "*/5 * * * *", JobTemplate: domain.JobSpec{Template: workloadTestSpec(domain.RestartNever)}, SpecHash: "cjh1"}, "ck1", "ch1"); err != nil {
		t.Fatalf("CreateCronJob: %v", err)
	}
	schedRes, err := st.ScheduleCronJobRun("cj-1", 1, base.Truncate(time.Minute), "job-sched-1", "cj1-run-1")
	if err != nil || !schedRes.Created {
		t.Fatalf("ScheduleCronJobRun: res=%+v err=%v", schedRes, err)
	}
	if _, _, err := st.CreateStatefulSet(domain.StatefulSetRecord{ID: "sts-1", Name: "sts1", ServiceName: "svc1", Replicas: 2, Template: workloadTestSpec(domain.RestartAlways)}, "sk1", "sh1"); err != nil {
		t.Fatalf("CreateStatefulSet: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	reopened, err := Open(StoreConfig{DataDir: storeDir, CompactThreshold: 100})
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	if _, err := reopened.GetHPA("h1"); err != nil {
		t.Fatalf("GetHPA after restart: %v", err)
	}
	if _, err := reopened.GetDaemonSet("ds1"); err != nil {
		t.Fatalf("GetDaemonSet after restart: %v", err)
	}
	if _, err := reopened.GetCronJob("cj1"); err != nil {
		t.Fatalf("GetCronJob after restart: %v", err)
	}
	if _, err := reopened.GetJob("job-sched-1"); err != nil {
		t.Fatalf("GetJob after restart: %v", err)
	}
	if _, err := reopened.GetStatefulSet("sts1"); err != nil {
		t.Fatalf("GetStatefulSet after restart: %v", err)
	}

	// 3. 确定性 RestoreSnapshot 名称索引排序（重复名称快照总是让字典序较大的 ID 稳定胜出）。
	dupSnap := newEmptySnapshot()
	dupSnap.HPAs["hpa-b"] = domain.HPARecord{ID: "hpa-b", Namespace: "default", Name: "dup"}
	dupSnap.HPAs["hpa-a"] = domain.HPARecord{ID: "hpa-a", Namespace: "default", Name: "dup"}
	rawDup, _ := json.Marshal(dupSnap)
	var decodedDup StateSnapshot
	_ = json.Unmarshal(rawDup, &decodedDup)
	engDet := NewStateEngine(10)
	engDet.RestoreSnapshot(decodedDup)
	gotDup, err := engDet.GetHPA("dup")
	if err != nil || gotDup.ID != "hpa-b" {
		t.Fatalf("expected deterministic hpa-b winning sorted index rebuild, got %+v err=%v", gotDup, err)
	}
}

func TestFixRound1CronJobSlotIsolationImmutabilityAndGuards(t *testing.T) {
	base := time.Date(2027, 1, 2, 11, 0, 0, 0, time.UTC)
	slot1 := time.Date(2027, 1, 2, 11, 5, 0, 0, time.UTC)
	slot2 := time.Date(2027, 1, 2, 11, 10, 0, 0, time.UTC)
	eng := NewStateEngine(100)

	// 1. cjslot: 前缀必须被拒绝且排除出 default 与非 default 容器/部署作用域。
	if err := validateIdempotencyKey("cjslot:foo"); err == nil {
		t.Fatalf("expected reserved prefix cjslot: rejected")
	}
	ns := domain.NamespaceRecord{Name: "team-s"}
	if _, _, _, err := eng.ApplyCommand(1, Command{Op: OpUpsertNamespace, Now: base, Namespace: &ns}); err != nil {
		t.Fatalf("create team-s: %v", err)
	}
	if idempotencyKeyInScope("cjslot:x", domain.DefaultNamespace, false) ||
		idempotencyKeyInScope("cjslot:x", domain.DefaultNamespace, true) ||
		idempotencyKeyInScope("ns:team-s:cjslot:x", "team-s", false) ||
		idempotencyKeyInScope("ns:team-s:cjslot:x", "team-s", true) {
		t.Fatalf("idempotencyKeyInScope must exclude cjslot: keys in both default and non-default namespaces")
	}

	// 2. 用户 CreateJob 占用 <cjID>:<slotUnix> 幂等键时，绝不得导致 CronJob 静默跳过调度槽位。
	cj := domain.CronJobRecord{
		ID:                "cj-iso",
		Namespace:         "team-s",
		Name:              "backup",
		Schedule:          "*/5 * * * *",
		ConcurrencyPolicy: domain.ConcurrencyAllow,
		JobTemplate:       domain.JobSpec{Template: workloadTestSpec(domain.RestartNever)},
		SpecHash:          "cj-iso-h",
	}
	resCJ, _, _, err := eng.ApplyCommand(2, Command{Op: OpCreateCronJob, Now: base, CronJob: &cj})
	if err != nil {
		t.Fatalf("create cronjob: %v", err)
	}
	collidingUserKey := "cj-iso:" + itoa64(slot1.Unix())
	userJob := domain.JobRecord{ID: "job-user-col", Namespace: "team-s", Name: "user-job", Template: workloadTestSpec(domain.RestartNever)}
	if _, _, _, err := eng.ApplyCommand(3, Command{
		Op: OpCreateJob, Now: base, Job: &userJob, IdempotencyKey: collidingUserKey, SpecHash: "user-h",
	}); err != nil {
		t.Fatalf("create colliding user job: %v", err)
	}
	resS1, walS1, noOp1, err := eng.ApplyCommand(4, Command{
		Op: OpScheduleCronJobRun, Now: slot1, CronJobID: "cj-iso", ExpectedVersion: resCJ.CronJob.Version, ScheduledAt: slot1,
	})
	if err != nil || noOp1 || walS1.Job == nil || resS1.Replayed || resS1.Job.ID == "job-user-col" {
		t.Fatalf("user CreateJob key must not hijack CronJob slot: res=%+v noOp=%v wal=%+v err=%v", resS1, noOp1, walS1, err)
	}
	if len(walS1.Idempotencies) != 1 || !strings.HasPrefix(walS1.Idempotencies[0].Key, "ns:team-s:cjslot:") {
		t.Fatalf("expected cjslot: scoped idempotency key, got %+v", walS1.Idempotencies)
	}

	// 3. ConcurrencyAllow：slot2 应保留两个活跃子 Job。
	resS2, _, noOp2, err := eng.ApplyCommand(5, Command{
		Op: OpScheduleCronJobRun, Now: slot2, CronJobID: "cj-iso", ExpectedVersion: resS1.CronJob.Version, ScheduledAt: slot2,
	})
	if err != nil || noOp2 || len(resS2.CronJob.ActiveJobIDs) != 2 {
		t.Fatalf("expected ConcurrencyAllow to retain 2 active jobs, got res=%+v noOp=%v err=%v", resS2, noOp2, err)
	}

	// 4. FinalizeDeleteJob 必须同步墓碑化 cjslot: 键。
	if _, _, _, err := eng.ApplyCommand(6, Command{Op: OpFinalizeDeleteJob, Now: slot2, JobID: resS1.Job.ID, ExpectedVersion: 1}); err != nil {
		t.Fatalf("delete scheduled job: %v", err)
	}
	if !eng.idempotency[walS1.Idempotencies[0].Key].Deleted {
		t.Fatalf("expected cjslot: key tombstoned on FinalizeDeleteJob")
	}

	// 5. 纵深防御：若异常非墓碑 cjslot: 指向其他 CronJob 的 Job，ScheduleCronJobRun 必须显式报错。
	slot3 := slot2.Add(5 * time.Minute)
	corruptKey := workloadIdempotencyKey("team-s", cronJobSlotIdempotencyPrefix, "cj-iso:"+itoa64(slot3.Unix()))
	eng.idempotency[corruptKey] = domain.IdempotencyRecord{Key: corruptKey, ContainerID: "job-user-col", SpecHash: "cj-iso-h", Deleted: false}
	if _, _, _, err := eng.ApplyCommand(7, Command{
		Op: OpScheduleCronJobRun, Now: slot3, CronJobID: "cj-iso", ExpectedVersion: resS2.CronJob.Version, ScheduledAt: slot3,
	}); err == nil {
		t.Fatalf("expected cross-owner cjslot collision rejected")
	}

	// 6. ScheduleCronJobRun 在 CronJob.Deleting=true 时返回 ErrWorkloadDeleting。
	cjDel := domain.CloneCronJobRecord(resS2.CronJob)
	cjDel.Deleting = true
	resDelCJ, _, _, err := eng.ApplyCommand(8, Command{Op: OpUpdateCronJob, Now: slot3, CronJobID: "cj-iso", ExpectedVersion: resS2.CronJob.Version, CronJob: &cjDel})
	if err != nil {
		t.Fatalf("mark cronjob deleting: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(9, Command{
		Op: OpScheduleCronJobRun, Now: slot3, CronJobID: "cj-iso", ExpectedVersion: resDelCJ.CronJob.Version, ScheduledAt: slot3,
	}); !errors.Is(err, ErrWorkloadDeleting) {
		t.Fatalf("expected ErrWorkloadDeleting on deleting cronjob, got %v", err)
	}

	// 7. UpdateJob 锁定不可变执行参数（Completions/Parallelism/BackoffLimit/Template）。
	for name, mut := range map[string]func(*domain.JobRecord){
		"completions":  func(j *domain.JobRecord) { j.Completions = 2 },
		"parallelism":  func(j *domain.JobRecord) { j.Parallelism = 2 },
		"backoff":      func(j *domain.JobRecord) { j.BackoffLimit = 9 },
		"template_img": func(j *domain.JobRecord) { j.Template.Image = "alpine:3.19" },
	} {
		t.Run("immutable_job_"+name, func(t *testing.T) {
			nextJ := domain.CloneJobRecord(userJob)
			mut(&nextJ)
			if _, _, _, err := eng.ApplyCommand(10, Command{Op: OpUpdateJob, Now: slot3, JobID: "job-user-col", ExpectedVersion: 1, Job: &nextJ}); err == nil {
				t.Fatalf("expected UpdateJob mutation of %s rejected", name)
			}
		})
	}

	// 8. UpdateStatefulSet 锁定 VolumeClaimTemplates 不可变。
	sts := domain.StatefulSetRecord{
		ID: "sts-imm", Namespace: "team-s", Name: "pg", ServiceName: "pg-hl", Replicas: 1,
		Template: workloadTestSpec(domain.RestartAlways),
		VolumeClaimTemplates: []domain.VolumeClaimTemplate{
			{Name: "data", SizeMB: 512, Target: "/data", ReadOnly: false},
		},
	}
	resSTS, _, _, err := eng.ApplyCommand(11, Command{Op: OpCreateStatefulSet, Now: base, StatefulSet: &sts})
	if err != nil {
		t.Fatalf("create sts: %v", err)
	}
	for name, mut := range map[string]func(*domain.StatefulSetRecord){
		"len":      func(s *domain.StatefulSetRecord) { s.VolumeClaimTemplates = nil },
		"name":     func(s *domain.StatefulSetRecord) { s.VolumeClaimTemplates[0].Name = "wal" },
		"size":     func(s *domain.StatefulSetRecord) { s.VolumeClaimTemplates[0].SizeMB = 1024 },
		"target":   func(s *domain.StatefulSetRecord) { s.VolumeClaimTemplates[0].Target = "/var/data" },
		"readonly": func(s *domain.StatefulSetRecord) { s.VolumeClaimTemplates[0].ReadOnly = true },
	} {
		t.Run("immutable_sts_vct_"+name, func(t *testing.T) {
			nextS := domain.CloneStatefulSetRecord(resSTS.StatefulSet)
			mut(&nextS)
			if _, _, _, err := eng.ApplyCommand(12, Command{Op: OpUpdateStatefulSet, Now: slot3, StatefulSetID: "sts-imm", ExpectedVersion: 1, StatefulSet: &nextS}); err == nil || !strings.Contains(err.Error(), "volume_claim_templates are immutable") {
				t.Fatalf("expected immutable volume_claim_templates error for %s, got %v", name, err)
			}
		})
	}

	// 9. OwnerKind == "" 但 Ordinal != nil && *Ordinal < 0 必须拒绝。
	negOrd := int32(-1)
	badOrdC := domain.ContainerRecord{ID: "c-neg-ord", Namespace: "team-s", Spec: workloadTestSpec(domain.RestartAlways), Ordinal: &negOrd}
	if _, _, _, err := eng.ApplyCommand(13, Command{Op: OpCreateContainer, Now: base, Container: &badOrdC}); err == nil {
		t.Fatalf("expected negative Ordinal rejected even when OwnerKind is empty")
	}

	// 10. FinalizeDeleteJob / FinalizeDeleteStatefulSet 残余容器守卫 + 其余 4 张表 ErrNamespaceNotEmpty 断言。
	cJob := domain.ContainerRecord{ID: "c-job-hold", Namespace: "team-s", Spec: workloadTestSpec(domain.RestartNever), OwnerKind: domain.OwnerKindJob, OwnerID: "job-user-col"}
	cSTS := domain.ContainerRecord{ID: "c-sts-hold", Namespace: "team-s", Spec: workloadTestSpec(domain.RestartAlways), OwnerKind: domain.OwnerKindStatefulSet, OwnerID: "sts-imm"}
	_, _, _, _ = eng.ApplyCommand(14, Command{Op: OpCreateContainer, Now: base, Container: &cJob})
	_, _, _, _ = eng.ApplyCommand(15, Command{Op: OpCreateContainer, Now: base, Container: &cSTS})
	if _, _, _, err := eng.ApplyCommand(16, Command{Op: OpFinalizeDeleteJob, Now: base, JobID: "job-user-col", ExpectedVersion: 1}); !errors.Is(err, ErrWorkloadHasContainers) {
		t.Fatalf("expected ErrWorkloadHasContainers for job, got %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(17, Command{Op: OpFinalizeDeleteStatefulSet, Now: base, StatefulSetID: "sts-imm", ExpectedVersion: 1}); !errors.Is(err, ErrWorkloadHasContainers) {
		t.Fatalf("expected ErrWorkloadHasContainers for sts, got %v", err)
	}
	// 逐表验证 Namespace 非空守卫（DaemonSet / Job / CronJob / StatefulSet）。
	for _, tc := range []struct {
		name string
		fn   func(*StateEngine)
	}{
		{"only_daemonset", func(e *StateEngine) {
			ds := domain.DaemonSetRecord{ID: "ds-1", Namespace: "ns-t", Name: "d", Template: workloadTestSpec(domain.RestartAlways)}
			_, _, _, _ = e.ApplyCommand(2, Command{Op: OpCreateDaemonSet, Now: base, DaemonSet: &ds})
		}},
		{"only_job", func(e *StateEngine) {
			j := domain.JobRecord{ID: "j-1", Namespace: "ns-t", Name: "j", Template: workloadTestSpec(domain.RestartNever)}
			_, _, _, _ = e.ApplyCommand(2, Command{Op: OpCreateJob, Now: base, Job: &j})
		}},
		{"only_cronjob", func(e *StateEngine) {
			c := domain.CronJobRecord{ID: "c-1", Namespace: "ns-t", Name: "c", Schedule: "0 * * * *", JobTemplate: domain.JobSpec{Template: workloadTestSpec(domain.RestartNever)}}
			_, _, _, _ = e.ApplyCommand(2, Command{Op: OpCreateCronJob, Now: base, CronJob: &c})
		}},
		{"only_statefulset", func(e *StateEngine) {
			s := domain.StatefulSetRecord{ID: "s-1", Namespace: "ns-t", Name: "s", Replicas: 1, Template: workloadTestSpec(domain.RestartAlways)}
			_, _, _, _ = e.ApplyCommand(2, Command{Op: OpCreateStatefulSet, Now: base, StatefulSet: &s})
		}},
	} {
		t.Run("ns_not_empty_"+tc.name, func(t *testing.T) {
			e := NewStateEngine(10)
			n := domain.NamespaceRecord{Name: "ns-t"}
			_, _, _, _ = e.ApplyCommand(1, Command{Op: OpUpsertNamespace, Now: base, Namespace: &n})
			tc.fn(e)
			if _, _, _, err := e.ApplyCommand(3, Command{Op: OpFinalizeDeleteNamespace, Now: base, DeleteNamespaceName: "ns-t", ExpectedVersion: 1}); !errors.Is(err, ErrNamespaceNotEmpty) {
				t.Fatalf("expected ErrNamespaceNotEmpty for %s, got %v", tc.name, err)
			}
		})
	}
}
