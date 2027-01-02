package controlplane

import (
	"context"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/store"
	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newWorkloadTestServer(t *testing.T, rbac RBACConfig) (*Server, *time.Time, *sync.Mutex) {
	t.Helper()
	var mu sync.Mutex
	// 对齐当前墙钟并放大租约 TTL，防止测试推进伪时钟时把 RegisterNode（墙钟租约）误判失联。
	clock := time.Now().UTC().Truncate(time.Minute)
	srv, err := New(Config{
		DataDir:           t.TempDir(),
		Strategy:          domain.StrategySpread,
		HeartbeatInterval: time.Second,
		LeaseTTL:          2 * time.Hour,
		ReconcileInterval: time.Hour,
		RBAC:              rbac,
	})
	if err != nil {
		t.Fatalf("New controlplane failed: %v", err)
	}
	srv.nowFn = func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return clock
	}
	t.Cleanup(srv.Stop)
	return srv, &clock, &mu
}

func advanceClock(mu *sync.Mutex, clock *time.Time, d time.Duration) time.Time {
	mu.Lock()
	defer mu.Unlock()
	*clock = clock.Add(d)
	return *clock
}

func registerWorkloadNode(t *testing.T, srv *Server, id string, labels map[string]string, taints []domain.Taint, draining bool) {
	t.Helper()
	ctx := context.Background()
	if _, err := srv.RegisterNode(ctx, &apiv1.RegisterNodeReq{
		NodeID:   id,
		Address:  "127.0.0.1:0",
		Capacity: domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 8192, DiskMB: 10240},
		Labels:   labels,
	}); err != nil {
		t.Fatalf("RegisterNode(%s): %v", id, err)
	}
	if len(taints) > 0 {
		if _, err := srv.SetNodeTaints(ctx, &apiv1.SetNodeTaintsReq{
			NodeID: id,
			Upsert: taints,
		}); err != nil {
			t.Fatalf("SetNodeTaints(%s): %v", id, err)
		}
	}
	if draining {
		if _, err := srv.DrainNode(ctx, &apiv1.DrainNodeReq{NodeID: id}); err != nil {
			t.Fatalf("DrainNode(%s): %v", id, err)
		}
	}
}

func markContainerRunningReady(t *testing.T, srv *Server, id string, ready bool) domain.ContainerRecord {
	t.Helper()
	cur, err := srv.store.GetContainer(id)
	if err != nil {
		t.Fatalf("GetContainer(%s): %v", id, err)
	}
	updated, err := srv.store.UpdateContainerState(id, cur.Version, func(c *domain.ContainerRecord) error {
		c.ActualState = domain.ActualRunning
		c.Ready = ready
		c.Pid = 1234
		c.IPAddress = "10.88.0.10"
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateContainerState(%s running): %v", id, err)
	}
	return updated
}

func markContainerStopped(t *testing.T, srv *Server, id string, exitCode int) domain.ContainerRecord {
	t.Helper()
	cur, err := srv.store.GetContainer(id)
	if err != nil {
		t.Fatalf("GetContainer(%s): %v", id, err)
	}
	updated, err := srv.store.UpdateContainerState(id, cur.Version, func(c *domain.ContainerRecord) error {
		c.ActualState = domain.ActualStopped
		c.ExitCode = exitCode
		c.Ready = false
		c.Pid = 0
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateContainerState(%s stopped): %v", id, err)
	}
	return updated
}

func finalizeContainerDirect(t *testing.T, srv *Server, id string) {
	t.Helper()
	cur, err := srv.store.GetContainer(id)
	if err != nil {
		if err == store.ErrNotFound {
			return
		}
		t.Fatalf("GetContainer(%s): %v", id, err)
	}
	if err := srv.store.FinalizeDeleteContainer(id, cur.Version); err != nil {
		t.Fatalf("FinalizeDeleteContainer(%s): %v", id, err)
	}
}

func setStatsAt(srv *Server, c domain.ContainerRecord, cpuPct float64, memBytes int64, collectedAt time.Time) {
	srv.updateContainerStats(c.NodeID, c.ID, c.PlacementEpoch, &domain.ContainerStats{
		ContainerID: c.ID,
		NodeID:      c.NodeID,
		Epoch:       c.PlacementEpoch,
		CPUPercent:  cpuPct,
		MemoryBytes: memBytes,
		CollectedAt: collectedAt,
	})
}

func TestHPAScalingCooldownAndStaleStats(t *testing.T) {
	ctx := context.Background()
	srv, clock, clockMu := newWorkloadTestServer(t, RBACConfig{})
	registerWorkloadNode(t, srv, "n1", nil, nil, false)
	registerWorkloadNode(t, srv, "n2", nil, nil, false)

	depResp, err := srv.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		Namespace: "default",
		Name:      "web",
		Replicas:  2,
		Template: domain.ContainerSpec{
			Image:     "web:v1",
			Resources: domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 512, DiskMB: 100},
		},
	})
	if err != nil {
		t.Fatalf("CreateDeployment: %v", err)
	}
	srv.reconcileOnce()
	pods := srv.store.ListContainers(store.ContainerFilter{DeploymentID: depResp.Deployment.ID})
	if len(pods) != 2 {
		t.Fatalf("expected 2 deployment pods, got %d", len(pods))
	}
	for i := range pods {
		pods[i] = markContainerRunningReady(t, srv, pods[i].ID, true)
	}

	hpaResp, err := srv.CreateHPA(ctx, &apiv1.CreateHPAReq{
		Namespace:            "default",
		Name:                 "web-hpa",
		TargetDeployment:     "web",
		MinReplicas:          1,
		MaxReplicas:          5,
		TargetCPUPercent:     50,
		TargetMemPercent:     60,
		ScaleUpCooldownSec:   60,
		ScaleDownCooldownSec: 300,
	})
	if err != nil {
		t.Fatalf("CreateHPA: %v", err)
	}
	hpaID := hpaResp.HPA.ID

	// 1. 陈旧监控样本（超过 15s）必须被忽略，不得触发扩缩容或改写 LastScaleAt。
	staleAt := srv.now().Add(-16 * time.Second)
	for _, p := range pods {
		setStatsAt(srv, p, 95, 100*1024*1024, staleAt)
	}
	srv.reconcileOnce()
	dep, _ := srv.store.GetDeployment(depResp.Deployment.ID)
	hpa, _ := srv.store.GetHPA(hpaID)
	if dep.Replicas != 2 || hpa.LastScaleAt != nil {
		t.Fatalf("stale stats must not scale: replicas=%d lastScaleAt=%v", dep.Replicas, hpa.LastScaleAt)
	}

	// 2. ±10% 死区内（ratio=1.08 => 54% CPU on 50% target）不扩缩，但仍刷新观测 CPU/Mem 与副本计数。
	now := srv.now()
	for _, p := range pods {
		setStatsAt(srv, p, 54, 128*1024*1024, now.Add(-2*time.Second))
	}
	srv.reconcileOnce()
	dep, _ = srv.store.GetDeployment(depResp.Deployment.ID)
	hpa, _ = srv.store.GetHPA(hpaID)
	if dep.Replicas != 2 || hpa.LastScaleAt != nil {
		t.Fatalf("deadzone must not scale: replicas=%d lastScaleAt=%v", dep.Replicas, hpa.LastScaleAt)
	}
	if hpa.CurrentCPUPercent != 54 {
		t.Fatalf("expected CurrentCPUPercent=54, got %d", hpa.CurrentCPUPercent)
	}

	// 3. 高 CPU 触发扩容：90% / 50% = 1.8 => ceil(2*1.8)=4，并写入 LastScaleAt 与 HPAScaled 事件。
	for _, p := range pods {
		setStatsAt(srv, p, 90, 128*1024*1024, now)
	}
	srv.reconcileOnce()
	dep, _ = srv.store.GetDeployment(depResp.Deployment.ID)
	hpa, _ = srv.store.GetHPA(hpaID)
	if dep.Replicas != 4 {
		t.Fatalf("expected scale up to 4, got %d", dep.Replicas)
	}
	if hpa.LastScaleAt == nil || !hpa.LastScaleAt.Equal(now) {
		t.Fatalf("expected LastScaleAt=%s, got %v", now, hpa.LastScaleAt)
	}
	events := srv.store.ListEvents(store.EventFilter{Reason: "HPAScaled", ResourceID: hpaID})
	if len(events) != 1 {
		t.Fatalf("expected 1 HPAScaled event, got %d", len(events))
	}

	// 将新建副本置 Ready，并验证扩容冷却期（+30s < 60s）拦截二次扩容。
	pods = srv.store.ListContainers(store.ContainerFilter{DeploymentID: depResp.Deployment.ID})
	for i := range pods {
		pods[i] = markContainerRunningReady(t, srv, pods[i].ID, true)
	}
	t30 := advanceClock(clockMu, clock, 30*time.Second)
	for _, p := range pods {
		memBytes := int64((512 * 1024 * 1024 * 95) / 100)
		setStatsAt(srv, p, 10, memBytes, t30)
	}
	srv.reconcileOnce()
	dep, _ = srv.store.GetDeployment(depResp.Deployment.ID)
	if dep.Replicas != 4 {
		t.Fatalf("expected scale-up cooldown to hold replicas=4, got %d", dep.Replicas)
	}

	// 4. 冷却期满（+60s）后允许由内存指标驱动扩容，并截断至 MaxReplicas=5。
	t65 := advanceClock(clockMu, clock, 35*time.Second)
	for _, p := range pods {
		memBytes := int64((512 * 1024 * 1024 * 95) / 100)
		setStatsAt(srv, p, 10, memBytes, t65)
	}
	srv.reconcileOnce()
	dep, _ = srv.store.GetDeployment(depResp.Deployment.ID)
	if dep.Replicas != 5 {
		t.Fatalf("expected mem-driven scale-up clamped to max=5, got %d", dep.Replicas)
	}

	// 5. 低负载触发缩容受独立 ScaleDownCooldownSec=300 保护。
	pods = srv.store.ListContainers(store.ContainerFilter{DeploymentID: depResp.Deployment.ID})
	for i := range pods {
		pods[i] = markContainerRunningReady(t, srv, pods[i].ID, true)
	}
	t120 := advanceClock(clockMu, clock, 120*time.Second)
	for _, p := range pods {
		setStatsAt(srv, p, 2, 10*1024*1024, t120)
	}
	srv.reconcileOnce()
	dep, _ = srv.store.GetDeployment(depResp.Deployment.ID)
	if dep.Replicas != 5 {
		t.Fatalf("expected scale-down cooldown to hold replicas=5, got %d", dep.Replicas)
	}

	// 6. 超过 300s 后缩容至 MinReplicas=1。
	t310 := advanceClock(clockMu, clock, 190*time.Second)
	for _, p := range pods {
		setStatsAt(srv, p, 2, 10*1024*1024, t310)
	}
	srv.reconcileOnce()
	dep, _ = srv.store.GetDeployment(depResp.Deployment.ID)
	if dep.Replicas != 1 {
		t.Fatalf("expected scale-down clamped to min=1, got %d", dep.Replicas)
	}

	// 7. 删除 HPA 后对账器必须自动 FinalizeDeleteHPA，并解除目标 Deployment 删除阻塞。
	if _, err := srv.DeleteHPA(ctx, &apiv1.DeleteHPAReq{Namespace: "default", ID: hpaID}); err != nil {
		t.Fatalf("DeleteHPA: %v", err)
	}
	srv.reconcileOnce()
	if _, err := srv.store.GetHPA(hpaID); err != store.ErrNotFound {
		t.Fatalf("expected HPA finalized and deleted, got err=%v", err)
	}
}

func TestDaemonSetPlacementTaintsAndRollingUpdate(t *testing.T) {
	ctx := context.Background()
	srv, _, _ := newWorkloadTestServer(t, RBACConfig{})
	registerWorkloadNode(t, srv, "n1", map[string]string{"role": "edge"}, nil, false)
	registerWorkloadNode(t, srv, "n2", map[string]string{"role": "edge"}, []domain.Taint{
		{Key: "gpu", Value: "true", Effect: domain.TaintEffectNoSchedule},
	}, false)
	registerWorkloadNode(t, srv, "n3", map[string]string{"role": "edge"}, nil, true)

	dsResp, err := srv.CreateDaemonSet(ctx, &apiv1.CreateDaemonSetReq{
		Namespace: "default",
		Name:      "agent-ds",
		Template: domain.ContainerSpec{
			Image:        "ds:v1",
			NodeSelector: map[string]string{"role": "edge"},
			Resources:    domain.ResourceSpec{CPUMillis: 100, MemoryMB: 128, DiskMB: 100},
		},
	})
	if err != nil {
		t.Fatalf("CreateDaemonSet: %v", err)
	}
	dsID := dsResp.DaemonSet.ID

	// 1. 仅 n1 符合条件（n2 有未容忍 NoSchedule 污点，n3 处于 Draining）。
	srv.reconcileOnce()
	children := srv.store.ListContainers(store.ContainerFilter{OwnerKind: domain.OwnerKindDaemonSet, OwnerID: dsID})
	if len(children) != 1 {
		t.Fatalf("expected 1 daemonset pod on n1, got %d: %+v", len(children), children)
	}
	if children[0].PinnedNodeID != "n1" || children[0].NodeID != "n1" || children[0].OwnerRevision != 1 {
		t.Fatalf("unexpected daemonset pod placement: %+v", children[0])
	}
	markContainerRunningReady(t, srv, children[0].ID, true)
	srv.reconcileOnce()
	ds, _ := srv.store.GetDaemonSet(dsID)
	if ds.DesiredNumberScheduled != 1 || ds.CurrentNumberScheduled != 1 || ds.NumberReady != 1 {
		t.Fatalf("unexpected DS status: %+v", ds)
	}

	// 2. 更新模板容忍 gpu=true:NoSchedule（Revision=2）：先删 n1 旧 rev1，同时在 n2 新建 rev2。
	if _, err := srv.UpdateDaemonSet(ctx, &apiv1.UpdateDaemonSetReq{
		Namespace: "default",
		ID:        dsID,
		Template: domain.ContainerSpec{
			Image:        "ds:v2",
			NodeSelector: map[string]string{"role": "edge"},
			Resources:    domain.ResourceSpec{CPUMillis: 100, MemoryMB: 128, DiskMB: 100},
			Tolerations: []domain.Toleration{
				{Key: "gpu", Value: "true", Operator: domain.TolerationOpEqual, Effect: domain.TaintEffectNoSchedule},
			},
		},
	}); err != nil {
		t.Fatalf("UpdateDaemonSet: %v", err)
	}
	srv.reconcileOnce()
	oldPod, err := srv.store.GetContainer(children[0].ID)
	if err != nil || oldPod.DesiredState != domain.DesiredDeleted {
		t.Fatalf("expected old n1 pod marked DesiredDeleted, got pod=%+v err=%v", oldPod, err)
	}
	// 确认旧容器被 Agent 摘除后，n1 应立即重建 rev2，且 n2 也有 rev2，n3 仍为 0。
	finalizeContainerDirect(t, srv, oldPod.ID)
	srv.reconcileOnce()
	children = srv.store.ListContainers(store.ContainerFilter{OwnerKind: domain.OwnerKindDaemonSet, OwnerID: dsID})
	nodesSeen := map[string]uint64{}
	for _, c := range children {
		nodesSeen[c.PinnedNodeID] = c.OwnerRevision
	}
	if len(children) != 2 || nodesSeen["n1"] != 2 || nodesSeen["n2"] != 2 {
		t.Fatalf("expected rev2 pods on n1 and n2 only, got %+v", nodesSeen)
	}

	// 3. 新节点 n4 加入后自动补齐 rev2 副本；排空 n2 后自动标记删除 n2 副本。
	registerWorkloadNode(t, srv, "n4", map[string]string{"role": "edge"}, nil, false)
	if _, err := srv.DrainNode(ctx, &apiv1.DrainNodeReq{NodeID: "n2"}); err != nil {
		t.Fatalf("DrainNode(n2): %v", err)
	}
	srv.reconcileOnce()
	children = srv.store.ListContainers(store.ContainerFilter{OwnerKind: domain.OwnerKindDaemonSet, OwnerID: dsID})
	var n2Pod *domain.ContainerRecord
	hasN4 := false
	for i := range children {
		if children[i].PinnedNodeID == "n2" {
			n2Pod = &children[i]
		}
		if children[i].PinnedNodeID == "n4" && children[i].OwnerRevision == 2 {
			hasN4 = true
		}
	}
	if !hasN4 || n2Pod == nil || n2Pod.DesiredState != domain.DesiredDeleted {
		t.Fatalf("expected n4 created and n2 marked deleting, hasN4=%v n2Pod=%+v", hasN4, n2Pod)
	}

	// 4. 删除 DaemonSet：标记所有副本删除并确认终结后摘除主记录。
	if _, err := srv.DeleteDaemonSet(ctx, &apiv1.DeleteDaemonSetReq{Namespace: "default", ID: dsID}); err != nil {
		t.Fatalf("DeleteDaemonSet: %v", err)
	}
	srv.reconcileOnce()
	for _, c := range srv.store.ListContainers(store.ContainerFilter{OwnerKind: domain.OwnerKindDaemonSet, OwnerID: dsID}) {
		if c.DesiredState != domain.DesiredDeleted {
			t.Fatalf("expected child %s DesiredDeleted during DS deletion", c.ID)
		}
		finalizeContainerDirect(t, srv, c.ID)
	}
	srv.reconcileOnce()
	if _, err := srv.store.GetDaemonSet(dsID); err != store.ErrNotFound {
		t.Fatalf("expected DaemonSet finalized, got err=%v", err)
	}
}

func TestJobParallelismAndBackoffLimit(t *testing.T) {
	ctx := context.Background()
	srv, _, _ := newWorkloadTestServer(t, RBACConfig{})
	registerWorkloadNode(t, srv, "n1", nil, nil, false)

	// 1. Completions=3, Parallelism=2：并发上限严格为 2，完成 1 个后补第 3 个，全部完成后停止派生并保留历史记录。
	jobResp, err := srv.CreateJob(ctx, &apiv1.CreateJobReq{
		Namespace:   "default",
		Name:        "batch-ok",
		Completions: 3,
		Parallelism: 2,
		Template: domain.ContainerSpec{
			Image:         "job:v1",
			RestartPolicy: domain.RestartNever,
			Resources:     domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
		},
	})
	if err != nil {
		t.Fatalf("CreateJob batch-ok: %v", err)
	}
	if jobResp.Job.BackoffLimit != domain.DefaultJobBackoffLimit {
		t.Fatalf("expected default BackoffLimit=6, got %d", jobResp.Job.BackoffLimit)
	}
	jobID := jobResp.Job.ID

	srv.reconcileOnce()
	children := srv.store.ListContainers(store.ContainerFilter{OwnerKind: domain.OwnerKindJob, OwnerID: jobID})
	if len(children) != 2 {
		t.Fatalf("expected 2 initial parallel job pods, got %d", len(children))
	}
	markContainerStopped(t, srv, children[0].ID, 0)
	srv.reconcileOnce()
	children = srv.store.ListContainers(store.ContainerFilter{OwnerKind: domain.OwnerKindJob, OwnerID: jobID})
	if len(children) != 3 {
		t.Fatalf("expected 3 total pods after 1 succeeded, got %d", len(children))
	}
	for _, c := range children {
		if c.ActualState != domain.ActualStopped {
			markContainerStopped(t, srv, c.ID, 0)
		}
	}
	srv.reconcileOnce()
	job, _ := srv.store.GetJob(jobID)
	if !job.Completed || job.CompletionReason != "Complete" || job.Succeeded != 3 || job.Active != 0 {
		t.Fatalf("unexpected completed job state: %+v", job)
	}
	if got := len(srv.store.ListContainers(store.ContainerFilter{OwnerKind: domain.OwnerKindJob, OwnerID: jobID})); got != 3 {
		t.Fatalf("expected terminal job children retained until DeleteJob, got %d", got)
	}

	// 2. BackoffLimit=1：失败 1 次重试，失败第 2 次（failed > 1）置 BackoffLimitExceeded。
	one := int32(1)
	failJobResp, err := srv.CreateJob(ctx, &apiv1.CreateJobReq{
		Namespace:    "default",
		Name:         "batch-fail",
		Completions:  1,
		Parallelism:  1,
		BackoffLimit: &one,
		Template: domain.ContainerSpec{
			Image:         "job:fail",
			RestartPolicy: domain.RestartNever,
			Resources:     domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
		},
	})
	if err != nil {
		t.Fatalf("CreateJob batch-fail: %v", err)
	}
	srv.reconcileOnce()
	fc := srv.store.ListContainers(store.ContainerFilter{OwnerKind: domain.OwnerKindJob, OwnerID: failJobResp.Job.ID})
	if len(fc) != 1 {
		t.Fatalf("expected 1 pod, got %d", len(fc))
	}
	markContainerStopped(t, srv, fc[0].ID, 1)
	srv.reconcileOnce()
	fc = srv.store.ListContainers(store.ContainerFilter{OwnerKind: domain.OwnerKindJob, OwnerID: failJobResp.Job.ID})
	if len(fc) != 2 {
		t.Fatalf("expected retry pod spawned (total 2), got %d", len(fc))
	}
	for _, c := range fc {
		if c.ActualState != domain.ActualStopped {
			markContainerStopped(t, srv, c.ID, 1)
		}
	}
	srv.reconcileOnce()
	failJob, _ := srv.store.GetJob(failJobResp.Job.ID)
	if !failJob.Completed || failJob.CompletionReason != "BackoffLimitExceeded" || failJob.Failed != 2 {
		t.Fatalf("expected BackoffLimitExceeded with failed=2, got %+v", failJob)
	}

	// 3. 显式 BackoffLimit=0 必须保留，不得被默认值 6 覆盖，首次失败立即终止。
	zero := int32(0)
	zeroResp, err := srv.CreateJob(ctx, &apiv1.CreateJobReq{
		Namespace:    "default",
		Name:         "batch-zero",
		Completions:  1,
		Parallelism:  1,
		BackoffLimit: &zero,
		Template: domain.ContainerSpec{
			Image:         "job:fail",
			RestartPolicy: domain.RestartNever,
			Resources:     domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
		},
	})
	if err != nil {
		t.Fatalf("CreateJob batch-zero: %v", err)
	}
	if zeroResp.Job.BackoffLimit != 0 {
		t.Fatalf("expected BackoffLimit=0 preserved, got %d", zeroResp.Job.BackoffLimit)
	}
	srv.reconcileOnce()
	zc := srv.store.ListContainers(store.ContainerFilter{OwnerKind: domain.OwnerKindJob, OwnerID: zeroResp.Job.ID})
	markContainerStopped(t, srv, zc[0].ID, 2)
	srv.reconcileOnce()
	zj, _ := srv.store.GetJob(zeroResp.Job.ID)
	if !zj.Completed || zj.CompletionReason != "BackoffLimitExceeded" || zj.Failed != 1 {
		t.Fatalf("expected BackoffLimit=0 job terminated after 1 failure, got %+v", zj)
	}

	// 4. DeleteJob 删除子容器并终结删除 Job。
	if _, err := srv.DeleteJob(ctx, &apiv1.DeleteJobReq{Namespace: "default", ID: jobID}); err != nil {
		t.Fatalf("DeleteJob: %v", err)
	}
	srv.reconcileOnce()
	for _, c := range srv.store.ListContainers(store.ContainerFilter{OwnerKind: domain.OwnerKindJob, OwnerID: jobID}) {
		finalizeContainerDirect(t, srv, c.ID)
	}
	srv.reconcileOnce()
	if _, err := srv.store.GetJob(jobID); err != store.ErrNotFound {
		t.Fatalf("expected Job finalized, got err=%v", err)
	}
}

func TestCronJobFailoverDoesNotDoubleSchedule(t *testing.T) {
	// 启动真实 3 节点 mTLS Raft 集群，并在全部节点注入同一确定性时钟对齐 UTC 分钟边界。
	cluster := newRaftHACluster(t, 10*time.Second, time.Hour, 200*time.Millisecond)

	var mu sync.Mutex
	clock := time.Date(2027, 1, 3, 14, 5, 0, 0, time.UTC)
	for _, n := range cluster.nodes {
		n.srv.nowFn = func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return clock
		}
	}

	leader := cluster.waitLeader("", 5*time.Second)
	ctx := context.Background()
	cjResp, err := leader.srv.CreateCronJob(ctx, &apiv1.CreateCronJobReq{
		Namespace:         "default",
		Name:              "nightly",
		Schedule:          "* * * * *",
		ConcurrencyPolicy: domain.ConcurrencyAllow,
		JobTemplate: domain.JobSpec{
			Completions: 1,
			Parallelism: 1,
			Template: domain.ContainerSpec{
				Image:         "cron:v1",
				RestartPolicy: domain.RestartNever,
				Resources:     domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCronJob on leader %s: %v", leader.id, err)
	}
	cjID := cjResp.CronJob.ID

	// 在旧 Leader 触发当前分钟槽位（14:05:00Z）并对账，必须精确创建 1 个 Job。
	leader.srv.reconcileOnce()
	jobs := leader.srv.store.ListJobs(store.JobFilter{CronJobID: cjID})
	if len(jobs) != 1 {
		t.Fatalf("expected strictly 1 job on leader before failover, got %d", len(jobs))
	}
	firstJobID := jobs[0].ID

	// 停止旧 Leader 强制切主至新 Leader（保持时钟仍停在 14:05:30Z 同一分钟槽位内）。
	oldLeaderID := leader.id
	leader.stop()
	advanceClock(&mu, &clock, 30*time.Second)

	newLeader := cluster.waitLeader(oldLeaderID, 5*time.Second)

	// 新 Leader 在同一槽位连续多次对账（含并发重复调用模拟交错竞态），仍只能存在 1 个 Job。
	newLeader.srv.reconcileOnce()
	newLeader.srv.reconcileOnce()
	jobsAfter := newLeader.srv.store.ListJobs(store.JobFilter{CronJobID: cjID})
	if len(jobsAfter) != 1 || jobsAfter[0].ID != firstJobID {
		t.Fatalf("expected strictly 1 job %s after failover, got %+v", firstJobID, jobsAfter)
	}

	// 推进到下一分钟槽位（14:06:00Z），新 Leader 应准确创建第 2 个 Job 且槽位单调不重不漏。
	advanceClock(&mu, &clock, 30*time.Second)
	newLeader.srv.reconcileOnce()
	jobsNext := newLeader.srv.store.ListJobs(store.JobFilter{CronJobID: cjID})
	if len(jobsNext) != 2 {
		t.Fatalf("expected 2 jobs after advancing to next minute slot, got %d", len(jobsNext))
	}
	// 同时校验历史槽位重放幂等：以旧版本再次直接触发 14:05 槽位也不会产生重复 Job。
	cjCur, _ := newLeader.srv.store.GetCronJob(cjID)
	if _, err := newLeader.srv.store.ScheduleCronJobRun(cjID, cjCur.Version, time.Date(2027, 1, 3, 14, 5, 0, 0, time.UTC), "job-dup-check", "dup-check"); err != nil {
		t.Fatalf("replayed ScheduleCronJobRun should be no-op, got err=%v", err)
	}
	if got := len(newLeader.srv.store.ListJobs(store.JobFilter{CronJobID: cjID})); got != 2 {
		t.Fatalf("expected still 2 jobs after replayed slot, got %d", got)
	}
}

func TestStatefulSetOrderedRolloutAndExclusivePVC(t *testing.T) {
	ctx := context.Background()
	srv, _, _ := newWorkloadTestServer(t, RBACConfig{})

	// 启动模拟 Agent 以拦截 dispatchAsync 下发的 ContainerAssignment.Hostname。
	recAgent := &dispatchRecorderAgent{dispatched: make(chan *apiv1.DispatchReq, 16)}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen recorder agent: %v", err)
	}
	gSrv := grpc.NewServer()
	apiv1.RegisterNodeAgentServiceServer(gSrv, recAgent)
	go func() { _ = gSrv.Serve(lis) }()
	t.Cleanup(func() {
		gSrv.Stop()
		_ = lis.Close()
	})
	for _, nid := range []string{"n1", "n2", "n3"} {
		if _, err := srv.RegisterNode(ctx, &apiv1.RegisterNodeReq{
			NodeID:   nid,
			Address:  lis.Addr().String(),
			Capacity: domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 8192, DiskMB: 10240},
		}); err != nil {
			t.Fatalf("RegisterNode(%s): %v", nid, err)
		}
	}

	stsResp, err := srv.CreateStatefulSet(ctx, &apiv1.CreateStatefulSetReq{
		Namespace:           "default",
		Name:                "db",
		ServiceName:         "db-hl",
		Replicas:            3,
		PodManagementPolicy: domain.OrderedReady,
		Template: domain.ContainerSpec{
			Image:     "db:v1",
			Resources: domain.ResourceSpec{CPUMillis: 500, MemoryMB: 256, DiskMB: 256},
		},
		VolumeClaimTemplates: []domain.VolumeClaimTemplate{
			{Name: "data", SizeMB: 100, Target: "/var/lib/db"},
		},
	})
	if err != nil {
		t.Fatalf("CreateStatefulSet: %v", err)
	}
	stsID := stsResp.StatefulSet.ID

	podByOrdinal := func() map[int32]domain.ContainerRecord {
		m := map[int32]domain.ContainerRecord{}
		for _, c := range srv.store.ListContainers(store.ContainerFilter{OwnerKind: domain.OwnerKindStatefulSet, OwnerID: stsID}) {
			if c.Ordinal != nil {
				m[*c.Ordinal] = c
			}
		}
		return m
	}

	// 1. OrderedReady：首轮仅创建 ordinal 0，未就绪前绝不创建 ordinal 1 或 2。
	srv.reconcileOnce()
	pods := podByOrdinal()
	if len(pods) != 1 || pods[0].Name != "db-0" || pods[0].Hostname != "db-0" {
		t.Fatalf("expected only db-0 created, got %+v", pods)
	}
	wantPVC0 := domain.StatefulSetVolumeName("default", "db", "data", 0)
	if len(pods[0].Spec.Volumes) != 1 || pods[0].Spec.Volumes[0].Name != wantPVC0 || pods[0].Spec.Volumes[0].Type != domain.VolumeTypeVolume {
		t.Fatalf("expected exclusive PVC %s on db-0, got %+v", wantPVC0, pods[0].Spec.Volumes)
	}
	// 验证 dispatchAsync 透传 Hostname。
	select {
	case dReq := <-recAgent.dispatched:
		if dReq.Assignment.Hostname != "db-0" {
			t.Fatalf("expected dispatched Hostname=db-0, got %q", dReq.Assignment.Hostname)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for DispatchContainer with Hostname")
	}
	// 验证 Heartbeat 下发 DesiredAssignments 同样透传 Hostname。
	hbResp, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: pods[0].NodeID})
	if err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	var hbHostname string
	for _, asgn := range hbResp.DesiredAssignments {
		if asgn.ContainerID == pods[0].ID {
			hbHostname = asgn.Hostname
		}
	}
	if hbHostname != "db-0" {
		t.Fatalf("expected Heartbeat assignment Hostname=db-0, got %q", hbHostname)
	}

	// 再次对账（db-0 仍未 Ready）仍只能有 1 个 pod。
	srv.reconcileOnce()
	if len(podByOrdinal()) != 1 {
		t.Fatalf("must not create db-1 while db-0 is not Ready")
	}

	// 逐个置 Ready 推动 db-1 -> db-2 顺序创建，并校验各自 PVC 唯一。
	markContainerRunningReady(t, srv, pods[0].ID, true)
	srv.reconcileOnce()
	pods = podByOrdinal()
	if len(pods) != 2 || pods[1].Hostname != "db-1" {
		t.Fatalf("expected db-0 and db-1 only, got %+v", pods)
	}
	wantPVC1 := domain.StatefulSetVolumeName("default", "db", "data", 1)
	if pods[1].Spec.Volumes[0].Name != wantPVC1 || wantPVC1 == wantPVC0 {
		t.Fatalf("expected distinct PVC %s on db-1, got %+v", wantPVC1, pods[1].Spec.Volumes)
	}
	markContainerRunningReady(t, srv, pods[1].ID, true)
	srv.reconcileOnce()
	pods = podByOrdinal()
	if len(pods) != 3 || pods[2].Hostname != "db-2" {
		t.Fatalf("expected db-0, db-1, db-2, got %+v", pods)
	}
	markContainerRunningReady(t, srv, pods[2].ID, true)
	srv.reconcileOnce()
	sts, _ := srv.store.GetStatefulSet(stsID)
	if sts.CurrentReplicas != 3 || sts.ReadyReplicas != 3 {
		t.Fatalf("expected 3/3 ready statefulset, got %+v", sts)
	}

	// 2. 逆序滚动更新（rev 2）：必须先删 db-2，等 db-2 删除重建并 Ready 后才触碰 db-1 -> db-0。
	newTmpl := domain.ContainerSpec{
		Image:     "db:v2",
		Resources: domain.ResourceSpec{CPUMillis: 500, MemoryMB: 256, DiskMB: 256},
	}
	if _, err := srv.UpdateStatefulSet(ctx, &apiv1.UpdateStatefulSetReq{
		Namespace: "default",
		ID:        stsID,
		Template:  &newTmpl,
	}); err != nil {
		t.Fatalf("UpdateStatefulSet: %v", err)
	}
	srv.reconcileOnce()
	pods = podByOrdinal()
	if pods[2].DesiredState != domain.DesiredDeleted || pods[1].DesiredState != domain.DesiredRunning || pods[0].DesiredState != domain.DesiredRunning {
		t.Fatalf("expected only db-2 deleting on rev2 rollout, got 0=%s 1=%s 2=%s", pods[0].DesiredState, pods[1].DesiredState, pods[2].DesiredState)
	}
	finalizeContainerDirect(t, srv, pods[2].ID)
	srv.reconcileOnce()
	pods = podByOrdinal()
	if pods[2].OwnerRevision != 2 {
		t.Fatalf("expected db-2 recreated at rev2, got rev=%d", pods[2].OwnerRevision)
	}
	// db-2 尚未 Ready，不得更新 db-1。
	if pods[1].DesiredState != domain.DesiredRunning {
		t.Fatalf("must not update db-1 before db-2 is Ready at rev2")
	}
	markContainerRunningReady(t, srv, pods[2].ID, true)
	srv.reconcileOnce()
	pods = podByOrdinal()
	if pods[1].DesiredState != domain.DesiredDeleted {
		t.Fatalf("expected db-1 deleting after db-2 Ready at rev2")
	}
	finalizeContainerDirect(t, srv, pods[1].ID)
	srv.reconcileOnce()
	pods = podByOrdinal()
	markContainerRunningReady(t, srv, pods[1].ID, true)
	srv.reconcileOnce()
	pods = podByOrdinal()
	if pods[0].DesiredState != domain.DesiredDeleted {
		t.Fatalf("expected db-0 deleting after db-1 Ready at rev2")
	}
	finalizeContainerDirect(t, srv, pods[0].ID)
	srv.reconcileOnce()
	pods = podByOrdinal()
	markContainerRunningReady(t, srv, pods[0].ID, true)
	srv.reconcileOnce()

	// 3. 失联节点防脑裂围栏：节点失联后 db-1 绝不得被自动释放迁移或终结删除，亦不得创建重复 ordinal 1。
	fencedPod := pods[1]
	fencedNodeID := fencedPod.NodeID
	nodeRec, _ := srv.store.GetNode(fencedNodeID)
	markedNode, changed, err := srv.store.MarkNodeUnreachable(fencedNodeID, nodeRec.LeaseVersion, nodeRec.LeaseExpiresAt.Add(time.Second))
	if err != nil || !changed || markedNode.Connectivity != domain.NodeUnreachable {
		t.Fatalf("MarkNodeUnreachable(%s) failed: node=%+v changed=%v err=%v", fencedNodeID, markedNode, changed, err)
	}
	srv.reconcileOnce()
	afterFence, err := srv.store.GetContainer(fencedPod.ID)
	if err != nil {
		t.Fatalf("fenced StatefulSet pod must NOT be finalized: %v", err)
	}
	if afterFence.NodeID != fencedNodeID {
		t.Fatalf("fenced StatefulSet pod must NOT be released/rescheduled to another node: got node=%q want=%q", afterFence.NodeID, fencedNodeID)
	}
	// 即便调用 DeleteContainer 标记删除，未 ForceDeleted 前在失联节点上也不得终结删除。
	if _, err := srv.DeleteContainer(ctx, &apiv1.DeleteContainerReq{Namespace: "default", ID: fencedPod.ID}); err != nil {
		t.Fatalf("DeleteContainer fenced pod: %v", err)
	}
	srv.reconcileOnce()
	if _, err := srv.store.GetContainer(fencedPod.ID); err != nil {
		t.Fatalf("fenced DesiredDeleted StatefulSet pod must remain anchored until node returns or ForceDelete: %v", err)
	}
	// 同一序号在全集群只能存在 1 条记录。
	countOrd1 := 0
	for _, c := range srv.store.ListContainers(store.ContainerFilter{OwnerKind: domain.OwnerKindStatefulSet, OwnerID: stsID}) {
		if c.Ordinal != nil && *c.Ordinal == 1 {
			countOrd1++
		}
	}
	if countOrd1 != 1 {
		t.Fatalf("expected strictly 1 container record for fenced ordinal 1, got %d", countOrd1)
	}

	// 4. 运维显式 ForceDeleteStatefulSetPod 解除围栏，随后对账在健康节点重建 db-1 并沿用 PVC。
	fdResp, err := srv.ForceDeleteStatefulSetPod(ctx, &apiv1.ForceDeleteStatefulSetPodReq{
		Namespace: "default",
		ID:        stsID,
		Ordinal:   1,
	})
	if err != nil {
		t.Fatalf("ForceDeleteStatefulSetPod: %v", err)
	}
	if !fdResp.Container.ForceDeleted {
		t.Fatalf("expected ForceDeleted=true on response container")
	}
	if _, err := srv.store.GetContainer(fencedPod.ID); err != store.ErrNotFound {
		t.Fatalf("expected fenced pod removed after ForceDeleteStatefulSetPod, got %v", err)
	}
	srv.reconcileOnce()
	pods = podByOrdinal()
	if pods[1].ID == "" || pods[1].ID == fencedPod.ID || pods[1].NodeID == fencedNodeID || pods[1].Hostname != "db-1" {
		t.Fatalf("expected db-1 recreated on healthy node, got %+v", pods[1])
	}
	if pods[1].Spec.Volumes[0].Name != wantPVC1 {
		t.Fatalf("expected recreated db-1 to reuse PVC %s, got %+v", wantPVC1, pods[1].Spec.Volumes)
	}
	markContainerRunningReady(t, srv, pods[1].ID, true)

	// 5. OrderedReady 逆序缩容 3 -> 1：先删 db-2，未删除完成前绝不删 db-1。
	if _, err := srv.ScaleStatefulSet(ctx, &apiv1.ScaleStatefulSetReq{
		Namespace: "default",
		ID:        stsID,
		Replicas:  1,
	}); err != nil {
		t.Fatalf("ScaleStatefulSet(1): %v", err)
	}
	srv.reconcileOnce()
	pods = podByOrdinal()
	if pods[2].DesiredState != domain.DesiredDeleted || pods[1].DesiredState != domain.DesiredRunning {
		t.Fatalf("expected only db-2 deleting during reverse scale-down, got 1=%s 2=%s", pods[1].DesiredState, pods[2].DesiredState)
	}
	finalizeContainerDirect(t, srv, pods[2].ID)
	srv.reconcileOnce()
	pods = podByOrdinal()
	if pods[1].DesiredState != domain.DesiredDeleted {
		t.Fatalf("expected db-1 deleting after db-2 finalized")
	}
	finalizeContainerDirect(t, srv, pods[1].ID)

	// 6. 删除 StatefulSet 并在子容器清空后终结删除。
	if _, err := srv.DeleteStatefulSet(ctx, &apiv1.DeleteStatefulSetReq{Namespace: "default", ID: stsID}); err != nil {
		t.Fatalf("DeleteStatefulSet: %v", err)
	}
	srv.reconcileOnce()
	for _, c := range srv.store.ListContainers(store.ContainerFilter{OwnerKind: domain.OwnerKindStatefulSet, OwnerID: stsID}) {
		finalizeContainerDirect(t, srv, c.ID)
	}
	srv.reconcileOnce()
	if _, err := srv.store.GetStatefulSet(stsID); err != store.ErrNotFound {
		t.Fatalf("expected StatefulSet finalized, got err=%v", err)
	}
}

func TestWorkloadsRPCsRBACValidationAndSnapshots(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pki := tlsx.GenerateTestPKI(t, []string{"m1"}, []string{"n1"}, []string{"127.0.0.1"})
	srv, cpAddr := startRBACTestServer(t, pki, RBACConfig{
		Enabled:                true,
		BootstrapClusterAdmins: []string{"admin"},
	})
	// 选择距当前 UTC 时刻约 12 小时后的每日表达式，避免修改已启动 Server.nowFn 触发 -race 且彻底消除整点抢跑。
	farHour := (time.Now().UTC().Hour() + 12) % 24
	cronSchedule := fmt.Sprintf("37 %d * * *", farHour)
	adminCert, adminKey := tlsx.IssueTenantTestCert(t, pki, "admin", []string{"platform"}, []string{tlsx.RoleCLI})
	aliceCert, aliceKey := tlsx.IssueTenantTestCert(t, pki, "alice", []string{"team-a"}, []string{tlsx.RoleCLI})
	bobCert, bobKey := tlsx.IssueTenantTestCert(t, pki, "bob", []string{"team-b"}, []string{tlsx.RoleCLI})
	eveCert, eveKey := tlsx.IssueTenantTestCert(t, pki, "eve", []string{"nobody"}, []string{tlsx.RoleCLI})
	viewerCert, viewerKey := tlsx.IssueTenantTestCert(t, pki, "viewer", []string{"team-a"}, []string{tlsx.RoleCLI})

	_, adminC := dialMTLSClient(t, cpAddr, pki.CACertPath, adminCert, adminKey)
	_, aliceC := dialMTLSClient(t, cpAddr, pki.CACertPath, aliceCert, aliceKey)
	_, bobC := dialMTLSClient(t, cpAddr, pki.CACertPath, bobCert, bobKey)
	_, eveC := dialMTLSClient(t, cpAddr, pki.CACertPath, eveCert, eveKey)
	_, viewerC := dialMTLSClient(t, cpAddr, pki.CACertPath, viewerCert, viewerKey)

	agentConn, _ := dialMTLSClient(t, cpAddr, pki.CACertPath, pki.AgentCerts["n1"].CertPath, pki.AgentCerts["n1"].KeyPath)
	agentCP := apiv1.NewAgentControlServiceClient(agentConn)
	if _, err := agentCP.RegisterNode(ctx, &apiv1.RegisterNodeReq{
		NodeID:   "n1",
		Address:  "127.0.0.1:0",
		Capacity: domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 8192, DiskMB: 10240},
	}); err != nil {
		t.Fatalf("RegisterNode: %v", err)
	}

	for _, ns := range []string{"ns-a", "ns-b"} {
		if _, err := adminC.CreateNamespace(ctx, &apiv1.CreateNamespaceReq{Name: ns}); err != nil {
			t.Fatalf("CreateNamespace(%s): %v", ns, err)
		}
		if _, err := adminC.ApplyRole(ctx, &apiv1.ApplyRoleReq{
			Role: domain.RoleRecord{
				Namespace: ns,
				Name:      "wl-editor",
				Rules: []domain.PolicyRule{{
					Resources: []string{
						domain.ResourceHPAs,
						domain.ResourceDaemonSets,
						domain.ResourceJobs,
						domain.ResourceCronJobs,
						domain.ResourceStatefulSets,
					},
					Verbs: []string{
						domain.VerbCreate, domain.VerbGet, domain.VerbList,
						domain.VerbUpdate, domain.VerbDelete,
						domain.VerbTrigger, domain.VerbScale, domain.VerbForceDelete,
					},
				}},
			},
		}); err != nil {
			t.Fatalf("ApplyRole(%s): %v", ns, err)
		}
	}
	for _, pair := range []struct{ user, ns string }{{"alice", "ns-a"}, {"bob", "ns-b"}} {
		if _, err := adminC.ApplyRoleBinding(ctx, &apiv1.ApplyRoleBindingReq{
			RoleBinding: domain.RoleBindingRecord{
				Namespace: pair.ns,
				Name:      "bind-" + pair.user,
				RoleRef:   "wl-editor",
				Subjects:  []domain.SubjectRef{{Kind: domain.SubjectUser, Name: pair.user}},
			},
		}); err != nil {
			t.Fatalf("ApplyRoleBinding(%s): %v", pair.user, err)
		}
	}

	// 1. 所有 9 个保留幂等键前缀必须全部被拒绝。
	reserved := []string{"dep:x", "ns:x", "svc:x", "hpa:x", "ds:x", "job:x", "cj:x", "cjslot:x", "sts:x"}
	for _, key := range reserved {
		if !isReservedIdempotencyPrefix(key) {
			t.Fatalf("isReservedIdempotencyPrefix(%q) must be true", key)
		}
		_, err := aliceC.CreateJob(ctx, &apiv1.CreateJobReq{
			IdempotencyKey: key,
			Namespace:      "ns-a",
			Name:           "j-bad",
			Template: domain.ContainerSpec{
				Image:         "job:v1",
				RestartPolicy: domain.RestartNever,
				Resources:     domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
			},
		})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("expected InvalidArgument for reserved prefix %q, got %v", key, err)
		}
	}

	// 2. 在 ns-a 创建全部 5 类资源并验证未授权用户 PermissionDenied。
	hpaResp, err := aliceC.CreateHPA(ctx, &apiv1.CreateHPAReq{
		IdempotencyKey:   "h1",
		Namespace:        "ns-a",
		Name:             "hpa-a",
		TargetDeployment: "web",
		MinReplicas:      1,
		MaxReplicas:      3,
		TargetCPUPercent: 60,
	})
	if err != nil {
		t.Fatalf("CreateHPA ns-a: %v", err)
	}
	if _, err := eveC.CreateHPA(ctx, &apiv1.CreateHPAReq{
		Namespace: "ns-a", Name: "hpa-deny", TargetDeployment: "web",
		MinReplicas: 1, MaxReplicas: 2, TargetCPUPercent: 50,
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for eve CreateHPA, got %v", err)
	}
	dsResp, err := aliceC.CreateDaemonSet(ctx, &apiv1.CreateDaemonSetReq{
		IdempotencyKey: "ds1",
		Namespace:      "ns-a",
		Name:           "ds-a",
		Template: domain.ContainerSpec{
			Image:     "ds:v1",
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
		},
	})
	if err != nil {
		t.Fatalf("CreateDaemonSet ns-a: %v", err)
	}
	jobResp, err := aliceC.CreateJob(ctx, &apiv1.CreateJobReq{
		IdempotencyKey: "j1",
		Namespace:      "ns-a",
		Name:           "job-a",
		Template: domain.ContainerSpec{
			Image:         "job:v1",
			RestartPolicy: domain.RestartNever,
			Resources:     domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
		},
	})
	if err != nil {
		t.Fatalf("CreateJob ns-a: %v", err)
	}
	cjResp, err := aliceC.CreateCronJob(ctx, &apiv1.CreateCronJobReq{
		IdempotencyKey:    "cj1",
		Namespace:         "ns-a",
		Name:              "cj-a",
		Schedule:          cronSchedule,
		ConcurrencyPolicy: domain.ConcurrencyForbid,
		JobTemplate: domain.JobSpec{
			Completions: 1,
			Parallelism: 1,
			Template: domain.ContainerSpec{
				Image:         "cj:v1",
				RestartPolicy: domain.RestartNever,
				Resources:     domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCronJob ns-a: %v", err)
	}
	stsResp, err := aliceC.CreateStatefulSet(ctx, &apiv1.CreateStatefulSetReq{
		IdempotencyKey: "sts1",
		Namespace:      "ns-a",
		Name:           "sts-a",
		Replicas:       1,
		Template: domain.ContainerSpec{
			Image:     "sts:v1",
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
		},
	})
	if err != nil {
		t.Fatalf("CreateStatefulSet ns-a: %v", err)
	}

	// 3. 显式跨命名空间零存在性预言机：查询 ns-a 资源 vs 查询不存在 ID 返回完全相同的 NotFound 文案。
	_, errCross := bobC.GetHPA(ctx, &apiv1.GetHPAReq{Namespace: "ns-b", ID: hpaResp.HPA.ID})
	_, errMiss := bobC.GetHPA(ctx, &apiv1.GetHPAReq{Namespace: "ns-b", ID: "hpa-missing"})
	if status.Code(errCross) != codes.NotFound || status.Code(errMiss) != codes.NotFound {
		t.Fatalf("expected NotFound for cross-ns & missing HPA, got %v / %v", errCross, errMiss)
	}
	normCross := strings.ReplaceAll(status.Convert(errCross).Message(), hpaResp.HPA.ID, "<id>")
	normMiss := strings.ReplaceAll(status.Convert(errMiss).Message(), "hpa-missing", "<id>")
	if normCross != normMiss {
		t.Fatalf("existence oracle leaked: cross=%q miss=%q", normCross, normMiss)
	}
	if _, err := bobC.GetDaemonSet(ctx, &apiv1.GetDaemonSetReq{Namespace: "ns-b", ID: dsResp.DaemonSet.ID}); status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound for cross-ns DS, got %v", err)
	}
	if _, err := bobC.GetJob(ctx, &apiv1.GetJobReq{Namespace: "ns-b", ID: jobResp.Job.ID}); status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound for cross-ns Job, got %v", err)
	}
	if _, err := bobC.GetCronJob(ctx, &apiv1.GetCronJobReq{Namespace: "ns-b", ID: cjResp.CronJob.ID}); status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound for cross-ns CronJob, got %v", err)
	}
	if _, err := bobC.GetStatefulSet(ctx, &apiv1.GetStatefulSetReq{Namespace: "ns-b", ID: stsResp.StatefulSet.ID}); status.Code(err) != codes.NotFound {
		t.Fatalf("expected NotFound for cross-ns StatefulSet, got %v", err)
	}

	// 4. List* 仅返回授权命名空间资源。
	if list, err := bobC.ListHPAs(ctx, &apiv1.ListHPAsReq{}); err != nil || len(list.HPAs) != 0 {
		t.Fatalf("expected bob to see 0 HPAs, got %+v err=%v", list, err)
	}
	if list, err := aliceC.ListDaemonSets(ctx, &apiv1.ListDaemonSetsReq{}); err != nil || len(list.DaemonSets) != 1 {
		t.Fatalf("expected alice to see 1 DS, got %+v err=%v", list, err)
	}
	if list, err := aliceC.ListJobs(ctx, &apiv1.ListJobsReq{}); err != nil || len(list.Jobs) != 1 {
		t.Fatalf("expected alice to see 1 Job, got %+v err=%v", list, err)
	}
	if list, err := aliceC.ListCronJobs(ctx, &apiv1.ListCronJobsReq{}); err != nil || len(list.CronJobs) != 1 {
		t.Fatalf("expected alice to see 1 CronJob, got %+v err=%v", list, err)
	}
	if list, err := aliceC.ListStatefulSets(ctx, &apiv1.ListStatefulSetsReq{}); err != nil || len(list.StatefulSets) != 1 {
		t.Fatalf("expected alice to see 1 StatefulSet, got %+v err=%v", list, err)
	}

	// 5. CronJob Suspend + TriggerCronJob（Forbid 并发拦截与 IdempotencyKey 重放）。
	if resp, err := aliceC.SuspendCronJob(ctx, &apiv1.SuspendCronJobReq{Namespace: "ns-a", ID: cjResp.CronJob.ID, Suspend: true}); err != nil || !resp.CronJob.Suspend {
		t.Fatalf("SuspendCronJob(true) failed: resp=%+v err=%v", resp, err)
	}
	if resp, err := aliceC.SuspendCronJob(ctx, &apiv1.SuspendCronJobReq{Namespace: "ns-a", ID: cjResp.CronJob.ID, Suspend: false}); err != nil || resp.CronJob.Suspend {
		t.Fatalf("SuspendCronJob(false) failed: resp=%+v err=%v", resp, err)
	}
	trig1, err := aliceC.TriggerCronJob(ctx, &apiv1.TriggerCronJobReq{
		IdempotencyKey: "manual-1",
		Namespace:      "ns-a",
		ID:             cjResp.CronJob.ID,
	})
	if err != nil || trig1.Replayed {
		t.Fatalf("first TriggerCronJob failed: resp=%+v err=%v", trig1, err)
	}
	// 相同幂等键重试必须命中 Replayed=true 而非被 Forbid 拦截。
	trig1Replay, err := aliceC.TriggerCronJob(ctx, &apiv1.TriggerCronJobReq{
		IdempotencyKey: "manual-1",
		Namespace:      "ns-a",
		ID:             cjResp.CronJob.ID,
	})
	if err != nil || !trig1Replay.Replayed || trig1Replay.Job.ID != trig1.Job.ID {
		t.Fatalf("TriggerCronJob replay failed: resp=%+v err=%v", trig1Replay, err)
	}
	// 不同幂等键在 Forbid 且仍有活跃子 Job 时必须返回 FailedPrecondition。
	if _, err := aliceC.TriggerCronJob(ctx, &apiv1.TriggerCronJobReq{
		IdempotencyKey: "manual-2",
		Namespace:      "ns-a",
		ID:             cjResp.CronJob.ID,
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for Forbid TriggerCronJob, got %v", err)
	}
	// 切换为 Replace 后手动触发应成功并把旧活跃 Job 标记 Replaced/Deleting。
	if _, err := aliceC.UpdateCronJob(ctx, &apiv1.UpdateCronJobReq{
		Namespace:         "ns-a",
		ID:                cjResp.CronJob.ID,
		ConcurrencyPolicy: domain.ConcurrencyReplace,
	}); err != nil {
		t.Fatalf("UpdateCronJob Replace: %v", err)
	}
	trig2, err := aliceC.TriggerCronJob(ctx, &apiv1.TriggerCronJobReq{
		IdempotencyKey: "manual-2",
		Namespace:      "ns-a",
		ID:             cjResp.CronJob.ID,
	})
	if err != nil || trig2.Job.ID == trig1.Job.ID {
		t.Fatalf("expected Replace TriggerCronJob to create new job, got resp=%+v err=%v", trig2, err)
	}
	oldJ, _ := srv.store.GetJob(trig1.Job.ID)
	if !oldJ.Deleting || oldJ.CompletionReason != "Replaced" {
		t.Fatalf("expected superseded job marked Deleting+Replaced, got %+v", oldJ)
	}

	// 6. Snapshot* 只读辅助方法验证（深拷贝 + 内容一致）。
	if got := srv.SnapshotHPAs(); len(got) != 1 || got[0].ID != hpaResp.HPA.ID {
		t.Fatalf("SnapshotHPAs mismatch: %+v", got)
	}
	if got := srv.SnapshotDaemonSets(); len(got) != 1 || got[0].ID != dsResp.DaemonSet.ID {
		t.Fatalf("SnapshotDaemonSets mismatch: %+v", got)
	}
	if got := srv.SnapshotJobs(); len(got) != 3 {
		t.Fatalf("SnapshotJobs expected 3, got %d", len(got))
	}
	if got := srv.SnapshotCronJobs(); len(got) != 1 || got[0].ID != cjResp.CronJob.ID {
		t.Fatalf("SnapshotCronJobs mismatch: %+v", got)
	}
	if got := srv.SnapshotStatefulSets(); len(got) != 1 || got[0].ID != stsResp.StatefulSet.ID {
		t.Fatalf("SnapshotStatefulSets mismatch: %+v", got)
	}

	// 7. UpdateHPA / ExpectedVersion CAS 冲突映射为 Aborted。
	if _, err := aliceC.UpdateHPA(ctx, &apiv1.UpdateHPAReq{
		Namespace:        "ns-a",
		ID:               hpaResp.HPA.ID,
		MinReplicas:      1,
		MaxReplicas:      4,
		TargetCPUPercent: 70,
		ExpectedVersion:  999,
	}); status.Code(err) != codes.Aborted {
		t.Fatalf("expected Aborted for stale ExpectedVersion UpdateHPA, got %v", err)
	}

	// 8. 全部 28 个 RPC 均不应再返回 Unimplemented，且删除路径可用。
	if _, err := aliceC.DeleteHPA(ctx, &apiv1.DeleteHPAReq{Namespace: "ns-a", ID: hpaResp.HPA.ID}); err != nil {
		t.Fatalf("DeleteHPA: %v", err)
	}
	if _, err := aliceC.DeleteDaemonSet(ctx, &apiv1.DeleteDaemonSetReq{Namespace: "ns-a", ID: dsResp.DaemonSet.ID}); err != nil {
		t.Fatalf("DeleteDaemonSet: %v", err)
	}
	if _, err := aliceC.DeleteJob(ctx, &apiv1.DeleteJobReq{Namespace: "ns-a", ID: jobResp.Job.ID}); err != nil {
		t.Fatalf("DeleteJob: %v", err)
	}
	if _, err := aliceC.DeleteCronJob(ctx, &apiv1.DeleteCronJobReq{Namespace: "ns-a", ID: cjResp.CronJob.ID}); err != nil {
		t.Fatalf("DeleteCronJob: %v", err)
	}
	if _, err := aliceC.DeleteStatefulSet(ctx, &apiv1.DeleteStatefulSetReq{Namespace: "ns-a", ID: stsResp.StatefulSet.ID}); err != nil {
		t.Fatalf("DeleteStatefulSet: %v", err)
	}

	// 9. 验证 RBAC VerbTrigger 与 VerbForceDelete 被独立执行（仅授予 get/list 时拒绝）。
	if _, err := adminC.ApplyRole(ctx, &apiv1.ApplyRoleReq{
		Role: domain.RoleRecord{
			Namespace: "ns-a",
			Name:      "wl-reader",
			Rules: []domain.PolicyRule{{
				Resources: []string{domain.ResourceCronJobs, domain.ResourceStatefulSets},
				Verbs:     []string{domain.VerbGet, domain.VerbList},
			}},
		},
	}); err != nil {
		t.Fatalf("ApplyRole wl-reader: %v", err)
	}
	if _, err := adminC.ApplyRoleBinding(ctx, &apiv1.ApplyRoleBindingReq{
		RoleBinding: domain.RoleBindingRecord{
			Namespace: "ns-a",
			Name:      "bind-reader",
			RoleRef:   "wl-reader",
			Subjects:  []domain.SubjectRef{{Kind: domain.SubjectUser, Name: "viewer"}},
		},
	}); err != nil {
		t.Fatalf("ApplyRoleBinding viewer: %v", err)
	}
	if _, err := viewerC.TriggerCronJob(ctx, &apiv1.TriggerCronJobReq{Namespace: "ns-a", ID: cjResp.CronJob.ID}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for viewer TriggerCronJob, got %v", err)
	}
	if _, err := viewerC.ScaleStatefulSet(ctx, &apiv1.ScaleStatefulSetReq{Namespace: "ns-a", ID: stsResp.StatefulSet.ID, Replicas: 2}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for viewer ScaleStatefulSet, got %v", err)
	}
	if _, err := viewerC.ForceDeleteStatefulSetPod(ctx, &apiv1.ForceDeleteStatefulSetPodReq{Namespace: "ns-a", ID: stsResp.StatefulSet.ID, Ordinal: 0}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for viewer ForceDeleteStatefulSetPod, got %v", err)
	}

	// 验证 CreateDaemonSet 幂等重放与冲突返回 AlreadyExists。
	ds2, err := aliceC.CreateDaemonSet(ctx, &apiv1.CreateDaemonSetReq{
		IdempotencyKey: "ds1",
		Namespace:      "ns-a",
		Name:           "ds-a",
		Template: domain.ContainerSpec{
			Image:     "ds:v1",
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
		},
	})
	if err != nil || !ds2.Replayed || ds2.DaemonSet.ID != dsResp.DaemonSet.ID {
		t.Fatalf("expected DaemonSet replay, got resp=%+v err=%v", ds2, err)
	}
	if _, err := aliceC.CreateDaemonSet(ctx, &apiv1.CreateDaemonSetReq{
		IdempotencyKey: "ds1",
		Namespace:      "ns-a",
		Name:           "ds-a",
		Template: domain.ContainerSpec{
			Image:     "ds:v2",
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
		},
	}); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("expected AlreadyExists on idempotency conflict, got %v", err)
	}
}

// TestTriggerCronJobReplaceAndFenceMinorFixes 回归验证：
//  1. ConcurrencyReplace 下重放已墓碑化或冲突的 IdempotencyKey 时，CreateJob 校验失败绝不得提前误杀活跃子 Job；
//  2. ForceDeleteStatefulSetPod 返回的容器快照已同步置为 ActualStopped 且清空端口与 IP；
//  3. isStatefulSetFenced 在节点记录缺失（ErrNotFound）时按 fail-closed 返回 true。
func TestTriggerCronJobReplaceAndFenceMinorFixes(t *testing.T) {
	ctx := context.Background()
	srv, _, _ := newWorkloadTestServer(t, RBACConfig{})
	registerWorkloadNode(t, srv, "n1", nil, nil, false)

	farHour := (time.Now().UTC().Hour() + 12) % 24
	cjResp, err := srv.CreateCronJob(ctx, &apiv1.CreateCronJobReq{
		Namespace:         "default",
		Name:              "rep-cj",
		Schedule:          fmt.Sprintf("37 %d * * *", farHour),
		ConcurrencyPolicy: domain.ConcurrencyReplace,
		JobTemplate: domain.JobSpec{
			Completions: 1,
			Parallelism: 1,
			Template: domain.ContainerSpec{
				Image:         "cj:v1",
				RestartPolicy: domain.RestartNever,
				Resources:     domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCronJob: %v", err)
	}
	cjID := cjResp.CronJob.ID

	// 1a. 创建并终结删除一个带 IdempotencyKey="tomb-key" 的子 Job，留下 "job:" 幂等墓碑。
	jTomb, err := srv.TriggerCronJob(ctx, &apiv1.TriggerCronJobReq{
		IdempotencyKey: "tomb-key",
		Namespace:      "default",
		ID:             cjID,
	})
	if err != nil {
		t.Fatalf("TriggerCronJob(tomb-key): %v", err)
	}
	if err := srv.store.FinalizeDeleteJob(jTomb.Job.ID, jTomb.Job.Version); err != nil {
		t.Fatalf("FinalizeDeleteJob(tomb): %v", err)
	}

	// 1b. 创建一个当前正在活跃运行的子 Job（live）。
	jLive, err := srv.TriggerCronJob(ctx, &apiv1.TriggerCronJobReq{
		IdempotencyKey: "live-key",
		Namespace:      "default",
		ID:             cjID,
	})
	if err != nil {
		t.Fatalf("TriggerCronJob(live-key): %v", err)
	}

	// 1c. 重放已墓碑化的 tomb-key：必须返回 FailedPrecondition，且 jLive 绝不得被误标 Deleting/Replaced。
	if _, err := srv.TriggerCronJob(ctx, &apiv1.TriggerCronJobReq{
		IdempotencyKey: "tomb-key",
		Namespace:      "default",
		ID:             cjID,
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition for tombstoned key, got %v", err)
	}
	liveAfterTomb, err := srv.store.GetJob(jLive.Job.ID)
	if err != nil || liveAfterTomb.Deleting || liveAfterTomb.Completed || liveAfterTomb.CompletionReason != "" {
		t.Fatalf("live job must remain untouched after tombstoned TriggerCronJob, got %+v err=%v", liveAfterTomb, err)
	}

	// 1d. 复用与已有普通 Job 冲突的 IdempotencyKey（specHash 不同）：返回 AlreadyExists 且 jLive 仍不受影响。
	if _, err := srv.CreateJob(ctx, &apiv1.CreateJobReq{
		IdempotencyKey: "conflict-key",
		Namespace:      "default",
		Name:           "standalone-job",
		Template: domain.ContainerSpec{
			Image:         "other:v1",
			RestartPolicy: domain.RestartNever,
			Resources:     domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
		},
	}); err != nil {
		t.Fatalf("CreateJob conflict-key: %v", err)
	}
	if _, err := srv.TriggerCronJob(ctx, &apiv1.TriggerCronJobReq{
		IdempotencyKey: "conflict-key",
		Namespace:      "default",
		ID:             cjID,
	}); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("expected AlreadyExists for conflicting key, got %v", err)
	}
	liveAfterConflict, err := srv.store.GetJob(jLive.Job.ID)
	if err != nil || liveAfterConflict.Deleting || liveAfterConflict.Completed || liveAfterConflict.CompletionReason != "" {
		t.Fatalf("live job must remain untouched after conflicting TriggerCronJob, got %+v err=%v", liveAfterConflict, err)
	}

	// 1e. 正常新 key 触发 Replace：新 Job 创建成功后，jLive 才被标为 Deleting/Completed/Replaced。
	jNew, err := srv.TriggerCronJob(ctx, &apiv1.TriggerCronJobReq{
		IdempotencyKey: "fresh-key",
		Namespace:      "default",
		ID:             cjID,
	})
	if err != nil || jNew.Replayed || jNew.Job.ID == jLive.Job.ID {
		t.Fatalf("expected fresh Replace trigger success, got resp=%+v err=%v", jNew, err)
	}
	liveReplaced, _ := srv.store.GetJob(jLive.Job.ID)
	if !liveReplaced.Deleting || !liveReplaced.Completed || liveReplaced.CompletionReason != "Replaced" {
		t.Fatalf("expected jLive marked Deleting+Completed+Replaced after fresh TriggerCronJob, got %+v", liveReplaced)
	}

	// 2. isStatefulSetFenced 对缺失节点（ErrNotFound）按 fail-closed 返回 true。
	if !srv.isStatefulSetFenced(domain.ContainerRecord{
		OwnerKind: domain.OwnerKindStatefulSet,
		NodeID:    "node-missing",
	}) {
		t.Fatalf("expected isStatefulSetFenced=true when node record is missing (fail-closed)")
	}
	if srv.isStatefulSetFenced(domain.ContainerRecord{
		OwnerKind:    domain.OwnerKindStatefulSet,
		NodeID:       "node-missing",
		ForceDeleted: true,
	}) {
		t.Fatalf("expected isStatefulSetFenced=false once ForceDeleted=true")
	}

	// 3. ForceDeleteStatefulSetPod 返回的容器快照同步为 ActualStopped 并清空 AssignedPorts/IPAddress。
	stsResp, err := srv.CreateStatefulSet(ctx, &apiv1.CreateStatefulSetReq{
		Namespace: "default",
		Name:      "fd-sts",
		Replicas:  1,
		Template: domain.ContainerSpec{
			Image:     "db:v1",
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
		},
	})
	if err != nil {
		t.Fatalf("CreateStatefulSet: %v", err)
	}
	srv.reconcileOnce()
	stsPods := srv.store.ListContainers(store.ContainerFilter{OwnerKind: domain.OwnerKindStatefulSet, OwnerID: stsResp.StatefulSet.ID})
	if len(stsPods) != 1 {
		t.Fatalf("expected 1 sts pod, got %d", len(stsPods))
	}
	cur := markContainerRunningReady(t, srv, stsPods[0].ID, true)
	if _, err := srv.store.UpdateContainerState(cur.ID, cur.Version, func(c *domain.ContainerRecord) error {
		c.AssignedPorts = []domain.PortMapping{{ContainerPort: 80, HostPort: 18080, Protocol: "tcp"}}
		return nil
	}); err != nil {
		t.Fatalf("set AssignedPorts: %v", err)
	}
	fdResp, err := srv.ForceDeleteStatefulSetPod(ctx, &apiv1.ForceDeleteStatefulSetPodReq{
		Namespace: "default",
		ID:        stsResp.StatefulSet.ID,
		Ordinal:   0,
	})
	if err != nil {
		t.Fatalf("ForceDeleteStatefulSetPod: %v", err)
	}
	if !fdResp.Container.ForceDeleted || fdResp.Container.ActualState != domain.ActualStopped ||
		len(fdResp.Container.AssignedPorts) != 0 || fdResp.Container.IPAddress != "" {
		t.Fatalf("unexpected ForceDeleteStatefulSetPod response container: %+v", fdResp.Container)
	}
}
