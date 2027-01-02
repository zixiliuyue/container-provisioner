package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fakeWorkloadsServer 嵌入 nil ControlPlaneServiceServer，仅覆写 Phase 11 五大工作负载 RPC，
// 用于在单元测试中精准断言请求载荷、幂等键、CAS 版本号以及 NotLeader/Unavailable 重试行为。
type fakeWorkloadsServer struct {
	apiv1.ControlPlaneServiceServer

	createHPAFn func(context.Context, *apiv1.CreateHPAReq) (*apiv1.HPAResp, error)
	getHPAFn    func(context.Context, *apiv1.GetHPAReq) (*apiv1.HPAResp, error)
	listHPAsFn  func(context.Context, *apiv1.ListHPAsReq) (*apiv1.ListHPAsResp, error)
	updateHPAFn func(context.Context, *apiv1.UpdateHPAReq) (*apiv1.HPAResp, error)
	deleteHPAFn func(context.Context, *apiv1.DeleteHPAReq) (*apiv1.HPAResp, error)

	createDSFn func(context.Context, *apiv1.CreateDaemonSetReq) (*apiv1.DaemonSetResp, error)
	getDSFn    func(context.Context, *apiv1.GetDaemonSetReq) (*apiv1.DaemonSetResp, error)
	listDSsFn  func(context.Context, *apiv1.ListDaemonSetsReq) (*apiv1.ListDaemonSetsResp, error)
	updateDSFn func(context.Context, *apiv1.UpdateDaemonSetReq) (*apiv1.DaemonSetResp, error)
	deleteDSFn func(context.Context, *apiv1.DeleteDaemonSetReq) (*apiv1.DaemonSetResp, error)

	createJobFn func(context.Context, *apiv1.CreateJobReq) (*apiv1.JobResp, error)
	getJobFn    func(context.Context, *apiv1.GetJobReq) (*apiv1.JobResp, error)
	listJobsFn  func(context.Context, *apiv1.ListJobsReq) (*apiv1.ListJobsResp, error)
	deleteJobFn func(context.Context, *apiv1.DeleteJobReq) (*apiv1.JobResp, error)

	createCJFn  func(context.Context, *apiv1.CreateCronJobReq) (*apiv1.CronJobResp, error)
	getCJFn     func(context.Context, *apiv1.GetCronJobReq) (*apiv1.CronJobResp, error)
	listCJsFn   func(context.Context, *apiv1.ListCronJobsReq) (*apiv1.ListCronJobsResp, error)
	updateCJFn  func(context.Context, *apiv1.UpdateCronJobReq) (*apiv1.CronJobResp, error)
	suspendCJFn func(context.Context, *apiv1.SuspendCronJobReq) (*apiv1.CronJobResp, error)
	triggerCJFn func(context.Context, *apiv1.TriggerCronJobReq) (*apiv1.JobResp, error)
	deleteCJFn  func(context.Context, *apiv1.DeleteCronJobReq) (*apiv1.CronJobResp, error)

	createSTSFn      func(context.Context, *apiv1.CreateStatefulSetReq) (*apiv1.StatefulSetResp, error)
	getSTSFn         func(context.Context, *apiv1.GetStatefulSetReq) (*apiv1.StatefulSetResp, error)
	listSTSsFn       func(context.Context, *apiv1.ListStatefulSetsReq) (*apiv1.ListStatefulSetsResp, error)
	updateSTSFn      func(context.Context, *apiv1.UpdateStatefulSetReq) (*apiv1.StatefulSetResp, error)
	scaleSTSFn       func(context.Context, *apiv1.ScaleStatefulSetReq) (*apiv1.StatefulSetResp, error)
	forceDeletePodFn func(context.Context, *apiv1.ForceDeleteStatefulSetPodReq) (*apiv1.ContainerResp, error)
	deleteSTSFn      func(context.Context, *apiv1.DeleteStatefulSetReq) (*apiv1.StatefulSetResp, error)
}

func (f *fakeWorkloadsServer) CreateHPA(ctx context.Context, req *apiv1.CreateHPAReq) (*apiv1.HPAResp, error) {
	return f.createHPAFn(ctx, req)
}
func (f *fakeWorkloadsServer) GetHPA(ctx context.Context, req *apiv1.GetHPAReq) (*apiv1.HPAResp, error) {
	return f.getHPAFn(ctx, req)
}
func (f *fakeWorkloadsServer) ListHPAs(ctx context.Context, req *apiv1.ListHPAsReq) (*apiv1.ListHPAsResp, error) {
	return f.listHPAsFn(ctx, req)
}
func (f *fakeWorkloadsServer) UpdateHPA(ctx context.Context, req *apiv1.UpdateHPAReq) (*apiv1.HPAResp, error) {
	return f.updateHPAFn(ctx, req)
}
func (f *fakeWorkloadsServer) DeleteHPA(ctx context.Context, req *apiv1.DeleteHPAReq) (*apiv1.HPAResp, error) {
	return f.deleteHPAFn(ctx, req)
}

func (f *fakeWorkloadsServer) CreateDaemonSet(ctx context.Context, req *apiv1.CreateDaemonSetReq) (*apiv1.DaemonSetResp, error) {
	return f.createDSFn(ctx, req)
}
func (f *fakeWorkloadsServer) GetDaemonSet(ctx context.Context, req *apiv1.GetDaemonSetReq) (*apiv1.DaemonSetResp, error) {
	return f.getDSFn(ctx, req)
}
func (f *fakeWorkloadsServer) ListDaemonSets(ctx context.Context, req *apiv1.ListDaemonSetsReq) (*apiv1.ListDaemonSetsResp, error) {
	return f.listDSsFn(ctx, req)
}
func (f *fakeWorkloadsServer) UpdateDaemonSet(ctx context.Context, req *apiv1.UpdateDaemonSetReq) (*apiv1.DaemonSetResp, error) {
	return f.updateDSFn(ctx, req)
}
func (f *fakeWorkloadsServer) DeleteDaemonSet(ctx context.Context, req *apiv1.DeleteDaemonSetReq) (*apiv1.DaemonSetResp, error) {
	return f.deleteDSFn(ctx, req)
}

func (f *fakeWorkloadsServer) CreateJob(ctx context.Context, req *apiv1.CreateJobReq) (*apiv1.JobResp, error) {
	return f.createJobFn(ctx, req)
}
func (f *fakeWorkloadsServer) GetJob(ctx context.Context, req *apiv1.GetJobReq) (*apiv1.JobResp, error) {
	return f.getJobFn(ctx, req)
}
func (f *fakeWorkloadsServer) ListJobs(ctx context.Context, req *apiv1.ListJobsReq) (*apiv1.ListJobsResp, error) {
	return f.listJobsFn(ctx, req)
}
func (f *fakeWorkloadsServer) DeleteJob(ctx context.Context, req *apiv1.DeleteJobReq) (*apiv1.JobResp, error) {
	return f.deleteJobFn(ctx, req)
}

func (f *fakeWorkloadsServer) CreateCronJob(ctx context.Context, req *apiv1.CreateCronJobReq) (*apiv1.CronJobResp, error) {
	return f.createCJFn(ctx, req)
}
func (f *fakeWorkloadsServer) GetCronJob(ctx context.Context, req *apiv1.GetCronJobReq) (*apiv1.CronJobResp, error) {
	return f.getCJFn(ctx, req)
}
func (f *fakeWorkloadsServer) ListCronJobs(ctx context.Context, req *apiv1.ListCronJobsReq) (*apiv1.ListCronJobsResp, error) {
	return f.listCJsFn(ctx, req)
}
func (f *fakeWorkloadsServer) UpdateCronJob(ctx context.Context, req *apiv1.UpdateCronJobReq) (*apiv1.CronJobResp, error) {
	return f.updateCJFn(ctx, req)
}
func (f *fakeWorkloadsServer) SuspendCronJob(ctx context.Context, req *apiv1.SuspendCronJobReq) (*apiv1.CronJobResp, error) {
	return f.suspendCJFn(ctx, req)
}
func (f *fakeWorkloadsServer) TriggerCronJob(ctx context.Context, req *apiv1.TriggerCronJobReq) (*apiv1.JobResp, error) {
	return f.triggerCJFn(ctx, req)
}
func (f *fakeWorkloadsServer) DeleteCronJob(ctx context.Context, req *apiv1.DeleteCronJobReq) (*apiv1.CronJobResp, error) {
	return f.deleteCJFn(ctx, req)
}

func (f *fakeWorkloadsServer) CreateStatefulSet(ctx context.Context, req *apiv1.CreateStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	return f.createSTSFn(ctx, req)
}
func (f *fakeWorkloadsServer) GetStatefulSet(ctx context.Context, req *apiv1.GetStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	return f.getSTSFn(ctx, req)
}
func (f *fakeWorkloadsServer) ListStatefulSets(ctx context.Context, req *apiv1.ListStatefulSetsReq) (*apiv1.ListStatefulSetsResp, error) {
	return f.listSTSsFn(ctx, req)
}
func (f *fakeWorkloadsServer) UpdateStatefulSet(ctx context.Context, req *apiv1.UpdateStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	return f.updateSTSFn(ctx, req)
}
func (f *fakeWorkloadsServer) ScaleStatefulSet(ctx context.Context, req *apiv1.ScaleStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	return f.scaleSTSFn(ctx, req)
}
func (f *fakeWorkloadsServer) ForceDeleteStatefulSetPod(ctx context.Context, req *apiv1.ForceDeleteStatefulSetPodReq) (*apiv1.ContainerResp, error) {
	return f.forceDeletePodFn(ctx, req)
}
func (f *fakeWorkloadsServer) DeleteStatefulSet(ctx context.Context, req *apiv1.DeleteStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	return f.deleteSTSFn(ctx, req)
}

func startFakeWorkloadsServer(t *testing.T, srv apiv1.ControlPlaneServiceServer) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen failed: %v", err)
	}
	gs := apiv1.NewServer()
	apiv1.RegisterControlPlaneServiceServer(gs, srv)
	go func() {
		_ = gs.Serve(lis)
	}()
	t.Cleanup(func() {
		gs.Stop()
		_ = lis.Close()
	})
	return lis.Addr().String()
}

// TestReservedCLIIdempotencyPrefixes 验证全部 9 个控制面内部幂等保留前缀均在拨号前被拦截。
func TestReservedCLIIdempotencyPrefixes(t *testing.T) {
	prefixes := []string{"dep:", "ns:", "svc:", "hpa:", "ds:", "job:", "cj:", "sts:", "cjslot:"}
	for _, p := range prefixes {
		if !isReservedCLIIdempotencyPrefix(p + "abc") {
			t.Fatalf("expected prefix %q to be reserved", p)
		}
	}
	if isReservedCLIIdempotencyPrefix("user-req-123") {
		t.Fatal("expected normal user key not to be reserved")
	}
	if isReservedCLIIdempotencyPrefix("custom:abc") {
		t.Fatal("expected unrelated colon key not to be reserved")
	}
}

// TestWorkloadsPreDialFailClosed 验证非法参数、非法 Cron、保留幂等键前缀、负序号与帮助查询
// 均在构造 LeaderPool 与读取不存在 TLS 证书文件之前 fail-closed 报错。
func TestWorkloadsPreDialFailClosed(t *testing.T) {
	badTLS := []string{
		"-master", "127.0.0.1:1",
		"-tls-ca", "/no/such/ca.pem",
		"-tls-cert", "/no/such/cert.pem",
		"-tls-key", "/no/such/key.pem",
	}
	tests := []struct {
		name       string
		args       []string
		wantErrIs  error
		wantErrSub string
	}{
		// --- HPA ---
		{name: "hpa missing subcommand", args: []string{"hpa"}, wantErrSub: "missing hpa subcommand"},
		{name: "hpa help", args: []string{"hpa", "-h"}, wantErrIs: flag.ErrHelp},
		{name: "hpa unknown subcommand", args: []string{"hpa", "scale"}, wantErrSub: "unknown hpa subcommand"},
		{name: "hpa create missing name", args: []string{"hpa", "create", "-target", "web", "-max", "3", "-cpu", "70"}, wantErrSub: "-name is required"},
		{name: "hpa create missing target", args: []string{"hpa", "create", "-name", "web-hpa", "-max", "3", "-cpu", "70"}, wantErrSub: "-target is required"},
		{name: "hpa create bad namespace", args: []string{"hpa", "create", "-n", "BAD_NS", "-name", "web-hpa", "-target", "web", "-max", "3", "-cpu", "70"}, wantErrSub: "namespace"},
		{name: "hpa create min zero", args: []string{"hpa", "create", "-name", "web-hpa", "-target", "web", "-min", "0", "-max", "3", "-cpu", "70"}, wantErrSub: "-min"},
		{name: "hpa create max less than min", args: []string{"hpa", "create", "-name", "web-hpa", "-target", "web", "-min", "4", "-max", "2", "-cpu", "70"}, wantErrSub: "max_replicas"},
		{name: "hpa create no cpu or mem", args: []string{"hpa", "create", "-name", "web-hpa", "-target", "web", "-max", "3"}, wantErrSub: "target_cpu_percent"},
		{name: "hpa create cpu overflow", args: []string{"hpa", "create", "-name", "web-hpa", "-target", "web", "-max", "3", "-cpu", "10001"}, wantErrSub: "target_cpu_percent"},
		{name: "hpa create negative cooldown", args: []string{"hpa", "create", "-name", "web-hpa", "-target", "web", "-max", "3", "-cpu", "70", "-up-cooldown", "-1"}, wantErrSub: "up-cooldown"},
		{name: "hpa create negative down cooldown", args: []string{"hpa", "create", "-name", "web-hpa", "-target", "web", "-max", "3", "-cpu", "70", "-down-cooldown", "-5"}, wantErrSub: "down-cooldown"},
		{name: "hpa create reserved prefix hpa:", args: []string{"hpa", "create", "-name", "web-hpa", "-target", "web", "-max", "3", "-cpu", "70", "-idempotency-key", "hpa:x"}, wantErrSub: "reserved prefix"},
		{name: "hpa create reserved prefix cjslot:", args: []string{"hpa", "create", "-name", "web-hpa", "-target", "web", "-max", "3", "-cpu", "70", "-idempotency-key", "cjslot:x"}, wantErrSub: "reserved prefix"},
		{name: "hpa create extra positional", args: []string{"hpa", "create", "-name", "web-hpa", "-target", "web", "-max", "3", "-cpu", "70", "extra"}, wantErrSub: "usage: railctl hpa create"},
		{name: "hpa update no flags", args: []string{"hpa", "update", "web-hpa"}, wantErrSub: "at least one"},
		{name: "hpa update zero version", args: []string{"hpa", "update", "web-hpa", "-max", "5", "-version", "0"}, wantErrSub: "-version"},
		{name: "hpa update max less than min", args: []string{"hpa", "update", "web-hpa", "-min", "5", "-max", "3"}, wantErrSub: "max"},
		{name: "hpa update bad output", args: []string{"hpa", "update", "web-hpa", "-max", "5", "-output", "yaml"}, wantErrSub: "invalid -output"},
		{name: "hpa get blank id", args: []string{"hpa", "get", "   "}, wantErrSub: "must not be empty"},
		{name: "hpa list bad output", args: []string{"hpa", "list", "-output", "xml"}, wantErrSub: "invalid -output"},
		{name: "hpa delete missing id", args: []string{"hpa", "delete"}, wantErrSub: "usage: railctl hpa delete"},

		// --- DaemonSet ---
		{name: "ds missing subcommand", args: []string{"ds"}, wantErrSub: "missing ds subcommand"},
		{name: "daemonset alias help", args: []string{"daemonset", "-h"}, wantErrIs: flag.ErrHelp},
		{name: "ds create missing name", args: []string{"ds", "create", "-image", "fluent:v1"}, wantErrSub: "-name is required"},
		{name: "ds create missing image", args: []string{"ds", "create", "-name", "logs"}, wantErrSub: "-image is required"},
		{name: "ds create reserved prefix ds:", args: []string{"ds", "create", "-name", "logs", "-image", "fluent:v1", "-idempotency-key", "ds:1"}, wantErrSub: "reserved prefix"},
		{name: "ds create bad namespace", args: []string{"ds", "create", "-n", "BAD", "-name", "logs", "-image", "fluent:v1"}, wantErrSub: "namespace"},
		{name: "ds update no flags", args: []string{"ds", "update", "logs"}, wantErrSub: "at least one"},
		{name: "ds update zero version", args: []string{"ds", "update", "logs", "-image", "fluent:v2", "-version", "0"}, wantErrSub: "-version"},
		{name: "ds delete blank id", args: []string{"ds", "delete", " "}, wantErrSub: "must not be empty"},

		// --- Job ---
		{name: "job missing subcommand", args: []string{"job"}, wantErrSub: "missing job subcommand"},
		{name: "job help", args: []string{"job", "-h"}, wantErrIs: flag.ErrHelp},
		{name: "job create missing name", args: []string{"job", "create", "-image", "busybox"}, wantErrSub: "-name is required"},
		{name: "job create restart-policy Always", args: []string{"job", "create", "-name", "migrate", "-image", "busybox", "-restart-policy", "Always"}, wantErrSub: "Always"},
		{name: "job create restart Always", args: []string{"job", "create", "-name", "migrate", "-image", "busybox", "-restart", "Always"}, wantErrSub: "Always"},
		{name: "job create conflicting restart flags", args: []string{"job", "create", "-name", "migrate", "-image", "busybox", "-restart", "Never", "-restart-policy", "OnFailure"}, wantErrSub: "not both"},
		{name: "job create zero completions", args: []string{"job", "create", "-name", "migrate", "-image", "busybox", "-completions", "0"}, wantErrSub: "completions"},
		{name: "job create zero parallelism", args: []string{"job", "create", "-name", "migrate", "-image", "busybox", "-parallelism", "0"}, wantErrSub: "parallelism"},
		{name: "job create negative backoff", args: []string{"job", "create", "-name", "migrate", "-image", "busybox", "-backoff-limit", "-1"}, wantErrSub: "backoff-limit"},
		{name: "job create reserved prefix job:", args: []string{"job", "create", "-name", "migrate", "-image", "busybox", "-idempotency-key", "job:1"}, wantErrSub: "reserved prefix"},
		{name: "job list bad output", args: []string{"job", "list", "-output", "yaml"}, wantErrSub: "invalid -output"},
		{name: "job get missing id", args: []string{"job", "get"}, wantErrSub: "usage: railctl job get"},
		{name: "job delete missing id", args: []string{"job", "delete"}, wantErrSub: "usage: railctl job delete"},

		// --- CronJob ---
		{name: "cronjob missing subcommand", args: []string{"cronjob"}, wantErrSub: "missing cronjob subcommand"},
		{name: "cj alias help", args: []string{"cj", "-h"}, wantErrIs: flag.ErrHelp},
		{name: "cronjob create missing schedule", args: []string{"cronjob", "create", "-name", "nightly", "-image", "busybox"}, wantErrSub: "-schedule is required"},
		{name: "cronjob create invalid cron expr", args: []string{"cronjob", "create", "-name", "nightly", "-schedule", "99 * * * *", "-image", "busybox"}, wantErrSub: "minute"},
		{name: "cronjob create impossible date", args: []string{"cronjob", "create", "-name", "nightly", "-schedule", "0 0 31 2 *", "-image", "busybox"}, wantErrSub: "never matches"},
		{name: "cronjob create bad concurrency", args: []string{"cronjob", "create", "-name", "nightly", "-schedule", "*/5 * * * *", "-concurrency", "Merge", "-image", "busybox"}, wantErrSub: "concurrency_policy"},
		{name: "cronjob create restart-policy Always", args: []string{"cronjob", "create", "-name", "nightly", "-schedule", "*/5 * * * *", "-image", "busybox", "-restart-policy", "Always"}, wantErrSub: "Always"},
		{name: "cronjob create reserved prefix cj:", args: []string{"cronjob", "create", "-name", "nightly", "-schedule", "*/5 * * * *", "-image", "busybox", "-idempotency-key", "cj:1"}, wantErrSub: "reserved prefix"},
		{name: "cronjob create reserved prefix cjslot:", args: []string{"cronjob", "create", "-name", "nightly", "-schedule", "*/5 * * * *", "-image", "busybox", "-idempotency-key", "cjslot:1"}, wantErrSub: "reserved prefix"},
		{name: "cronjob update invalid cron", args: []string{"cronjob", "update", "nightly", "-schedule", "* * *"}, wantErrSub: "5 fields"},
		{name: "cronjob update empty concurrency", args: []string{"cronjob", "update", "nightly", "-concurrency", ""}, wantErrSub: "concurrency"},
		{name: "cronjob update empty restart", args: []string{"cronjob", "update", "nightly", "-restart", ""}, wantErrSub: `invalid -restart ""`},
		{name: "cronjob update restart-policy Always", args: []string{"cronjob", "update", "nightly", "-restart-policy", "Always"}, wantErrSub: "Always"},
		{name: "cronjob update no flags", args: []string{"cronjob", "update", "nightly"}, wantErrSub: "at least one"},
		{name: "cronjob update zero version", args: []string{"cronjob", "update", "nightly", "-suspend=true", "-version", "0"}, wantErrSub: "-version"},
		{name: "cronjob trigger reserved prefix", args: []string{"cronjob", "trigger", "nightly", "-idempotency-key", "cjslot:manual"}, wantErrSub: "reserved prefix"},
		{name: "cronjob trigger missing id", args: []string{"cronjob", "trigger"}, wantErrSub: "usage: railctl cronjob trigger"},
		{name: "cronjob suspend missing id", args: []string{"cronjob", "suspend"}, wantErrSub: "usage: railctl cronjob suspend"},
		{name: "cronjob resume missing id", args: []string{"cronjob", "resume"}, wantErrSub: "usage: railctl cronjob resume"},

		// --- StatefulSet ---
		{name: "sts missing subcommand", args: []string{"sts"}, wantErrSub: "missing sts subcommand"},
		{name: "statefulset alias help", args: []string{"statefulset", "-h"}, wantErrIs: flag.ErrHelp},
		{name: "sts create missing name", args: []string{"sts", "create", "-image", "postgres:16"}, wantErrSub: "-name is required"},
		{name: "sts create negative replicas", args: []string{"sts", "create", "-name", "pg", "-image", "postgres:16", "-replicas", "-1"}, wantErrSub: "replicas"},
		{name: "sts create bad pod-management", args: []string{"sts", "create", "-name", "pg", "-image", "postgres:16", "-pod-management", "Burst"}, wantErrSub: "pod_management_policy"},
		{name: "sts create bad volume-claim format", args: []string{"sts", "create", "-name", "pg", "-image", "postgres:16", "-volume-claim", "data:/var/lib/pg"}, wantErrSub: "volume-claim"},
		{name: "sts create bad volume-claim size", args: []string{"sts", "create", "-name", "pg", "-image", "postgres:16", "-volume-claim", "data:abc:/var/lib/pg"}, wantErrSub: "size"},
		{name: "sts create negative volume-claim size", args: []string{"sts", "create", "-name", "pg", "-image", "postgres:16", "-volume-claim", "data:-10:/var/lib/pg"}, wantErrSub: "size"},
		{name: "sts create bad volume-claim mode", args: []string{"sts", "create", "-name", "pg", "-image", "postgres:16", "-volume-claim", "data:1024:/var/lib/pg:bind"}, wantErrSub: "mode"},
		{name: "sts create volume-claim traversal", args: []string{"sts", "create", "-name", "pg", "-image", "postgres:16", "-volume-claim", "data:1024:/var/../etc"}, wantErrSub: ".."},
		{name: "sts create reserved prefix sts:", args: []string{"sts", "create", "-name", "pg", "-image", "postgres:16", "-idempotency-key", "sts:1"}, wantErrSub: "reserved prefix"},
		{name: "sts update no flags", args: []string{"sts", "update", "pg"}, wantErrSub: "at least one"},
		{name: "sts update zero version", args: []string{"sts", "update", "pg", "-replicas", "2", "-version", "0"}, wantErrSub: "-version"},
		{name: "sts update empty pod-management", args: []string{"sts", "update", "pg", "-pod-management", ""}, wantErrSub: "pod_management_policy"},
		{name: "sts scale missing id", args: []string{"sts", "scale", "-replicas", "3"}, wantErrSub: "usage: railctl sts scale"},
		{name: "sts scale missing replicas", args: []string{"sts", "scale", "-id", "pg"}, wantErrSub: "-replicas is required"},
		{name: "sts scale negative replicas", args: []string{"sts", "scale", "-id", "pg", "-replicas", "-2"}, wantErrSub: "replicas"},
		{name: "sts scale both id and positional", args: []string{"sts", "scale", "-id", "pg", "pg2", "-replicas", "3"}, wantErrSub: "not both"},
		{name: "sts force-delete-pod missing id", args: []string{"sts", "force-delete-pod", "-ordinal", "0"}, wantErrSub: "usage: railctl sts force-delete-pod"},
		{name: "sts force-delete-pod missing ordinal", args: []string{"sts", "force-delete-pod", "-id", "pg"}, wantErrSub: "-ordinal is required"},
		{name: "sts force-delete-pod negative ordinal", args: []string{"sts", "force-delete-pod", "-id", "pg", "-ordinal", "-1"}, wantErrSub: "ordinal"},
		{name: "sts force-delete-pod both id and positional", args: []string{"sts", "force-delete-pod", "-id", "pg", "pg2", "-ordinal", "0"}, wantErrSub: "not both"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fullArgs := append(append([]string{}, badTLS...), tc.args...)
			var stdout, stderr bytes.Buffer
			err := run(fullArgs, &stdout, &stderr)
			if tc.wantErrIs != nil {
				if !errors.Is(err, tc.wantErrIs) {
					t.Fatalf("expected error %v, got %v", tc.wantErrIs, err)
				}
				return
			}
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.wantErrSub)
			}
			lower := strings.ToLower(err.Error())
			if strings.Contains(lower, "no/such") || strings.Contains(lower, "invalid tls config") || strings.Contains(lower, "open ") {
				t.Fatalf("expected pre-dial error BEFORE reading TLS files, got: %v", err)
			}
			if !strings.Contains(lower, strings.ToLower(tc.wantErrSub)) {
				t.Fatalf("expected error containing %q, got: %v", tc.wantErrSub, err)
			}
		})
	}
}

// TestHPARoundTripAndOutputs 覆盖 HPA create/get/list(空 [] 与 table)/update(CAS 与显式 -version)/delete。
func TestHPARoundTripAndOutputs(t *testing.T) {
	var (
		mu         sync.Mutex
		gotCreate  *apiv1.CreateHPAReq
		gotUpdate  *apiv1.UpdateHPAReq
		gotDelete  *apiv1.DeleteHPAReq
		returnList []domain.HPARecord
	)
	now := time.Date(2027, 1, 3, 2, 0, 0, 0, time.UTC)
	existing := domain.HPARecord{
		ID:                   "hpa-1",
		Namespace:            "team-a",
		Name:                 "api-hpa",
		TargetDeployment:     "api",
		MinReplicas:          2,
		MaxReplicas:          6,
		TargetCPUPercent:     70,
		TargetMemPercent:     80,
		ScaleUpCooldownSec:   60,
		ScaleDownCooldownSec: 300,
		CurrentReplicas:      2,
		DesiredReplicas:      3,
		CurrentCPUPercent:    75,
		CurrentMemPercent:    50,
		Version:              4,
		CreatedAt:            now,
		UpdatedAt:            now,
	}
	addr := startFakeWorkloadsServer(t, &fakeWorkloadsServer{
		createHPAFn: func(_ context.Context, req *apiv1.CreateHPAReq) (*apiv1.HPAResp, error) {
			mu.Lock()
			gotCreate = req
			mu.Unlock()
			return &apiv1.HPAResp{HPA: existing}, nil
		},
		getHPAFn: func(_ context.Context, req *apiv1.GetHPAReq) (*apiv1.HPAResp, error) {
			return &apiv1.HPAResp{HPA: existing}, nil
		},
		listHPAsFn: func(_ context.Context, req *apiv1.ListHPAsReq) (*apiv1.ListHPAsResp, error) {
			mu.Lock()
			defer mu.Unlock()
			return &apiv1.ListHPAsResp{HPAs: returnList}, nil
		},
		updateHPAFn: func(_ context.Context, req *apiv1.UpdateHPAReq) (*apiv1.HPAResp, error) {
			mu.Lock()
			gotUpdate = req
			mu.Unlock()
			updated := existing
			updated.MaxReplicas = req.MaxReplicas
			updated.Version = req.ExpectedVersion + 1
			return &apiv1.HPAResp{HPA: updated}, nil
		},
		deleteHPAFn: func(_ context.Context, req *apiv1.DeleteHPAReq) (*apiv1.HPAResp, error) {
			mu.Lock()
			gotDelete = req
			mu.Unlock()
			del := existing
			del.Deleting = true
			return &apiv1.HPAResp{HPA: del}, nil
		},
	})

	var out, errBuf bytes.Buffer
	if err := run([]string{"-master", addr, "hpa", "create", "-n", "team-a", "-name", "api-hpa", "-target", "api", "-min", "2", "-max", "6", "-cpu", "70", "-mem", "80", "-up-cooldown", "30", "-down-cooldown", "120"}, &out, &errBuf); err != nil {
		t.Fatalf("hpa create failed: %v", err)
	}
	if gotCreate == nil || len(gotCreate.IdempotencyKey) != 36 || gotCreate.TargetDeployment != "api" || gotCreate.ScaleUpCooldownSec != 30 || gotCreate.ScaleDownCooldownSec != 120 {
		t.Fatalf("unexpected create req: %+v", gotCreate)
	}

	// 空 list 必须输出 [] 而非 null。
	out.Reset()
	if err := run([]string{"-master", addr, "hpa", "list", "-n", "team-a", "-output", "json"}, &out, &errBuf); err != nil {
		t.Fatalf("hpa empty list failed: %v", err)
	}
	if strings.TrimSpace(out.String()) != "[]" {
		t.Fatalf("expected empty JSON array [], got %q", out.String())
	}

	// 非空 list table 输出校验。
	mu.Lock()
	returnList = []domain.HPARecord{existing}
	mu.Unlock()
	out.Reset()
	if err := run([]string{"-master", addr, "hpa", "list", "-n", "team-a", "-output", "table"}, &out, &errBuf); err != nil {
		t.Fatalf("hpa list table failed: %v", err)
	}
	for _, want := range []string{"ID", "NAMESPACE", "NAME", "TARGET", "MIN/MAX", "api-hpa", "team-a", "2/6", "75%/70%", "Active"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("hpa table missing %q:\n%s", want, out.String())
		}
	}

	// update 省略 -version 时自动读取 existing.Version 执行 CAS 更新并保留未修改字段。
	out.Reset()
	if err := run([]string{"-master", addr, "hpa", "update", "-n", "team-a", "api-hpa", "-max", "10"}, &out, &errBuf); err != nil {
		t.Fatalf("hpa update failed: %v", err)
	}
	if gotUpdate == nil || gotUpdate.Namespace != "team-a" || gotUpdate.ExpectedVersion != 4 || gotUpdate.MinReplicas != 2 || gotUpdate.MaxReplicas != 10 || gotUpdate.TargetCPUPercent != 70 || gotUpdate.TargetMemPercent != 80 {
		t.Fatalf("unexpected hpa update req: %+v", gotUpdate)
	}

	// update 显式传 -version 9 时必须严格透传 9 给服务端执行 CAS。
	out.Reset()
	if err := run([]string{"-master", addr, "hpa", "update", "-n", "team-a", "api-hpa", "-cpu", "65", "-version", "9"}, &out, &errBuf); err != nil {
		t.Fatalf("hpa update with explicit version failed: %v", err)
	}
	if gotUpdate.ExpectedVersion != 9 || gotUpdate.TargetCPUPercent != 65 {
		t.Fatalf("expected explicit version 9 and cpu 65, got %+v", gotUpdate)
	}

	out.Reset()
	if err := run([]string{"-master", addr, "hpa", "get", "-n", "team-a", "hpa-1", "-output", "table"}, &out, &errBuf); err != nil {
		t.Fatalf("hpa get failed: %v", err)
	}
	out.Reset()
	if err := run([]string{"-master", addr, "hpa", "delete", "-n", "team-a", "hpa-1", "-output", "table"}, &out, &errBuf); err != nil {
		t.Fatalf("hpa delete failed: %v", err)
	}
	if gotDelete == nil || gotDelete.Namespace != "team-a" || gotDelete.ID != "hpa-1" || !strings.Contains(out.String(), "Deleting") {
		t.Fatalf("unexpected delete result: req=%+v out=%s", gotDelete, out.String())
	}
}

// TestDaemonSetAndJobRoundTrip 覆盖 DaemonSet CRUD/别名/CAS 更新与 Job CRUD/过滤/空数组输出。
func TestDaemonSetAndJobRoundTrip(t *testing.T) {
	var (
		gotCreateDS *apiv1.CreateDaemonSetReq
		gotUpdateDS *apiv1.UpdateDaemonSetReq
		gotCreateJ  *apiv1.CreateJobReq
		gotListJ    *apiv1.ListJobsReq
	)
	dsRec := domain.DaemonSetRecord{
		ID:        "ds-1",
		Namespace: "ops",
		Name:      "node-agent",
		Template: domain.ContainerSpec{
			Image:         "agent:v1",
			Resources:     domain.ResourceSpec{CPUMillis: 100, MemoryMB: 128, DiskMB: 256},
			RestartPolicy: domain.RestartAlways,
		},
		Revision:               1,
		DesiredNumberScheduled: 3,
		CurrentNumberScheduled: 3,
		NumberReady:            2,
		Version:                2,
	}
	jobRec := domain.JobRecord{
		ID:           "job-1",
		Namespace:    "batch",
		Name:         "etl-run",
		CronJobID:    "cj-9",
		Completions:  3,
		Parallelism:  2,
		BackoffLimit: 0,
		Template: domain.ContainerSpec{
			Image:         "etl:v1",
			Resources:     domain.ResourceSpec{CPUMillis: 100, MemoryMB: 128, DiskMB: 256},
			RestartPolicy: domain.RestartOnFailure,
		},
		Succeeded:        3,
		Completed:        true,
		CompletionReason: "Complete",
		Version:          3,
	}
	addr := startFakeWorkloadsServer(t, &fakeWorkloadsServer{
		createDSFn: func(_ context.Context, req *apiv1.CreateDaemonSetReq) (*apiv1.DaemonSetResp, error) {
			gotCreateDS = req
			return &apiv1.DaemonSetResp{DaemonSet: dsRec}, nil
		},
		getDSFn: func(_ context.Context, req *apiv1.GetDaemonSetReq) (*apiv1.DaemonSetResp, error) {
			return &apiv1.DaemonSetResp{DaemonSet: dsRec}, nil
		},
		listDSsFn: func(_ context.Context, req *apiv1.ListDaemonSetsReq) (*apiv1.ListDaemonSetsResp, error) {
			return &apiv1.ListDaemonSetsResp{DaemonSets: nil}, nil
		},
		updateDSFn: func(_ context.Context, req *apiv1.UpdateDaemonSetReq) (*apiv1.DaemonSetResp, error) {
			gotUpdateDS = req
			up := dsRec
			up.Template = req.Template
			up.Version = req.ExpectedVersion + 1
			return &apiv1.DaemonSetResp{DaemonSet: up}, nil
		},
		deleteDSFn: func(_ context.Context, req *apiv1.DeleteDaemonSetReq) (*apiv1.DaemonSetResp, error) {
			del := dsRec
			del.Deleting = true
			return &apiv1.DaemonSetResp{DaemonSet: del}, nil
		},
		createJobFn: func(_ context.Context, req *apiv1.CreateJobReq) (*apiv1.JobResp, error) {
			gotCreateJ = req
			return &apiv1.JobResp{Job: jobRec}, nil
		},
		getJobFn: func(_ context.Context, req *apiv1.GetJobReq) (*apiv1.JobResp, error) {
			return &apiv1.JobResp{Job: jobRec}, nil
		},
		listJobsFn: func(_ context.Context, req *apiv1.ListJobsReq) (*apiv1.ListJobsResp, error) {
			gotListJ = req
			if req.CronJobID == "empty" {
				return &apiv1.ListJobsResp{Jobs: nil}, nil
			}
			return &apiv1.ListJobsResp{Jobs: []domain.JobRecord{jobRec}}, nil
		},
		deleteJobFn: func(_ context.Context, req *apiv1.DeleteJobReq) (*apiv1.JobResp, error) {
			del := jobRec
			del.Deleting = true
			return &apiv1.JobResp{Job: del}, nil
		},
	})

	var out, errBuf bytes.Buffer
	if err := run([]string{"-master", addr, "daemonset", "create", "-n", "ops", "-name", "node-agent", "-image", "agent:v1", "-label", "role=agent", "-toleration", "disk-pressure:NoSchedule", "-output", "table"}, &out, &errBuf); err != nil {
		t.Fatalf("daemonset create failed: %v", err)
	}
	if gotCreateDS == nil || gotCreateDS.Template.Labels["role"] != "agent" || len(gotCreateDS.Template.Tolerations) != 1 || len(gotCreateDS.IdempotencyKey) != 36 {
		t.Fatalf("unexpected ds create req: %+v", gotCreateDS)
	}
	for _, want := range []string{"DESIRED", "CURRENT", "READY", "node-agent", "agent:v1"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("ds table missing %q:\n%s", want, out.String())
		}
	}

	out.Reset()
	if err := run([]string{"-master", addr, "ds", "list", "-n", "ops", "-output", "json"}, &out, &errBuf); err != nil {
		t.Fatalf("ds empty list failed: %v", err)
	}
	if strings.TrimSpace(out.String()) != "[]" {
		t.Fatalf("expected [] for empty ds list, got %q", out.String())
	}

	out.Reset()
	if err := run([]string{"-master", addr, "ds", "update", "node-agent", "-n", "ops", "-image", "agent:v2"}, &out, &errBuf); err != nil {
		t.Fatalf("ds update failed: %v", err)
	}
	if gotUpdateDS == nil || gotUpdateDS.Namespace != "ops" || gotUpdateDS.ExpectedVersion != 2 || gotUpdateDS.Template.Image != "agent:v2" {
		t.Fatalf("unexpected ds update req: %+v", gotUpdateDS)
	}
	out.Reset()
	if err := run([]string{"-master", addr, "ds", "get", "ds-1", "-n", "ops"}, &out, &errBuf); err != nil {
		t.Fatalf("ds get failed: %v", err)
	}
	out.Reset()
	if err := run([]string{"-master", addr, "ds", "delete", "ds-1", "-n", "ops"}, &out, &errBuf); err != nil {
		t.Fatalf("ds delete failed: %v", err)
	}

	// Job create 显式传 -backoff-limit 0 时 BackoffLimit 指针必须非 nil 且值为 0。
	out.Reset()
	if err := run([]string{"-master", addr, "job", "create", "-n", "batch", "-name", "etl-run", "-image", "etl:v1", "-completions", "3", "-parallelism", "2", "-backoff-limit", "0", "-restart-policy", "OnFailure"}, &out, &errBuf); err != nil {
		t.Fatalf("job create failed: %v", err)
	}
	if gotCreateJ == nil || gotCreateJ.BackoffLimit == nil || *gotCreateJ.BackoffLimit != 0 || gotCreateJ.Template.RestartPolicy != domain.RestartOnFailure {
		t.Fatalf("unexpected job create req: %+v", gotCreateJ)
	}

	out.Reset()
	if err := run([]string{"-master", addr, "job", "list", "-n", "batch", "-cronjob", "empty", "-output", "json"}, &out, &errBuf); err != nil {
		t.Fatalf("job empty list failed: %v", err)
	}
	if strings.TrimSpace(out.String()) != "[]" {
		t.Fatalf("expected [] for empty job list, got %q", out.String())
	}

	out.Reset()
	if err := run([]string{"-master", addr, "job", "list", "-n", "batch", "-cronjob", "cj-9", "-output", "table"}, &out, &errBuf); err != nil {
		t.Fatalf("job list table failed: %v", err)
	}
	if gotListJ == nil || gotListJ.CronJobID != "cj-9" || !strings.Contains(out.String(), "Complete") || !strings.Contains(out.String(), "etl-run") {
		t.Fatalf("unexpected job list: req=%+v out=%s", gotListJ, out.String())
	}
	out.Reset()
	if err := run([]string{"-master", addr, "job", "get", "job-1", "-n", "batch"}, &out, &errBuf); err != nil {
		t.Fatalf("job get failed: %v", err)
	}
	out.Reset()
	if err := run([]string{"-master", addr, "job", "delete", "job-1", "-n", "batch"}, &out, &errBuf); err != nil {
		t.Fatalf("job delete failed: %v", err)
	}
}

// TestCronJobAndStatefulSetRoundTripAndFailover 覆盖 CronJob trigger/suspend/resume、
// StatefulSet scale/force-delete-pod、table/json 输出以及 NotLeader 定向重定向与 Unavailable 幂等重试边界。
func TestCronJobAndStatefulSetRoundTripAndFailover(t *testing.T) {
	var (
		mu             sync.Mutex
		triggerKeys    []string
		gotSuspendReqs []*apiv1.SuspendCronJobReq
		gotUpdateCJ    *apiv1.UpdateCronJobReq
		gotCreateSTS   *apiv1.CreateStatefulSetReq
		gotUpdateSTS   *apiv1.UpdateStatefulSetReq
		gotScaleSTS    *apiv1.ScaleStatefulSetReq
		gotForceDel    *apiv1.ForceDeleteStatefulSetPodReq
		forceDelHits   int
	)
	now := time.Date(2027, 1, 3, 2, 30, 0, 0, time.UTC)
	cjRec := domain.CronJobRecord{
		ID:                "cj-1",
		Namespace:         "batch",
		Name:              "nightly",
		Schedule:          "0 2 * * *",
		ConcurrencyPolicy: domain.ConcurrencyForbid,
		JobTemplate: domain.JobSpec{
			Completions:  1,
			Parallelism:  1,
			BackoffLimit: 6,
			Template: domain.ContainerSpec{
				Image:         "backup:v1",
				Resources:     domain.ResourceSpec{CPUMillis: 100, MemoryMB: 128, DiskMB: 256},
				RestartPolicy: domain.RestartNever,
			},
		},
		LastScheduleTime: &now,
		ActiveJobIDs:     []string{"job-a"},
		Version:          5,
	}
	stsRec := domain.StatefulSetRecord{
		ID:                  "sts-1",
		Namespace:           "db",
		Name:                "pg",
		ServiceName:         "pg-headless",
		Replicas:            3,
		PodManagementPolicy: domain.OrderedReady,
		Template: domain.ContainerSpec{
			Image:         "postgres:16",
			Resources:     domain.ResourceSpec{CPUMillis: 200, MemoryMB: 256, DiskMB: 512},
			RestartPolicy: domain.RestartAlways,
		},
		VolumeClaimTemplates: []domain.VolumeClaimTemplate{
			{Name: "data", SizeMB: 1024, Target: "/var/lib/postgresql/data"},
		},
		Revision:        2,
		ReadyReplicas:   3,
		CurrentReplicas: 3,
		Version:         7,
	}

	// 启动真实 Leader 节点。
	leaderAddr := startFakeWorkloadsServer(t, &fakeWorkloadsServer{
		createCJFn: func(_ context.Context, req *apiv1.CreateCronJobReq) (*apiv1.CronJobResp, error) {
			return &apiv1.CronJobResp{CronJob: cjRec}, nil
		},
		getCJFn: func(_ context.Context, req *apiv1.GetCronJobReq) (*apiv1.CronJobResp, error) {
			return &apiv1.CronJobResp{CronJob: cjRec}, nil
		},
		listCJsFn: func(_ context.Context, req *apiv1.ListCronJobsReq) (*apiv1.ListCronJobsResp, error) {
			return &apiv1.ListCronJobsResp{CronJobs: nil}, nil
		},
		updateCJFn: func(_ context.Context, req *apiv1.UpdateCronJobReq) (*apiv1.CronJobResp, error) {
			mu.Lock()
			gotUpdateCJ = req
			mu.Unlock()
			return &apiv1.CronJobResp{CronJob: cjRec}, nil
		},
		suspendCJFn: func(_ context.Context, req *apiv1.SuspendCronJobReq) (*apiv1.CronJobResp, error) {
			mu.Lock()
			gotSuspendReqs = append(gotSuspendReqs, req)
			mu.Unlock()
			out := cjRec
			out.Suspend = req.Suspend
			return &apiv1.CronJobResp{CronJob: out}, nil
		},
		triggerCJFn: func(_ context.Context, req *apiv1.TriggerCronJobReq) (*apiv1.JobResp, error) {
			mu.Lock()
			triggerKeys = append(triggerKeys, req.IdempotencyKey)
			hit := len(triggerKeys)
			mu.Unlock()
			if hit == 1 {
				return nil, status.Error(codes.Unavailable, "transient leader switch")
			}
			return &apiv1.JobResp{Job: domain.JobRecord{ID: "job-manual-1", Namespace: "batch", Name: "nightly-manual", CronJobID: "cj-1", Completions: 1, Template: cjRec.JobTemplate.Template}}, nil
		},
		deleteCJFn: func(_ context.Context, req *apiv1.DeleteCronJobReq) (*apiv1.CronJobResp, error) {
			out := cjRec
			out.Deleting = true
			return &apiv1.CronJobResp{CronJob: out}, nil
		},
		createSTSFn: func(_ context.Context, req *apiv1.CreateStatefulSetReq) (*apiv1.StatefulSetResp, error) {
			mu.Lock()
			gotCreateSTS = req
			mu.Unlock()
			return &apiv1.StatefulSetResp{StatefulSet: stsRec}, nil
		},
		getSTSFn: func(_ context.Context, req *apiv1.GetStatefulSetReq) (*apiv1.StatefulSetResp, error) {
			return &apiv1.StatefulSetResp{StatefulSet: stsRec}, nil
		},
		listSTSsFn: func(_ context.Context, req *apiv1.ListStatefulSetsReq) (*apiv1.ListStatefulSetsResp, error) {
			return &apiv1.ListStatefulSetsResp{StatefulSets: []domain.StatefulSetRecord{stsRec}}, nil
		},
		updateSTSFn: func(_ context.Context, req *apiv1.UpdateStatefulSetReq) (*apiv1.StatefulSetResp, error) {
			mu.Lock()
			gotUpdateSTS = req
			mu.Unlock()
			return &apiv1.StatefulSetResp{StatefulSet: stsRec}, nil
		},
		scaleSTSFn: func(_ context.Context, req *apiv1.ScaleStatefulSetReq) (*apiv1.StatefulSetResp, error) {
			mu.Lock()
			gotScaleSTS = req
			mu.Unlock()
			out := stsRec
			out.Replicas = req.Replicas
			return &apiv1.StatefulSetResp{StatefulSet: out}, nil
		},
		forceDeletePodFn: func(_ context.Context, req *apiv1.ForceDeleteStatefulSetPodReq) (*apiv1.ContainerResp, error) {
			mu.Lock()
			gotForceDel = req
			forceDelHits++
			hit := forceDelHits
			mu.Unlock()
			if hit == 2 {
				return nil, status.Error(codes.Unavailable, "connection dropped after commit")
			}
			return &apiv1.ContainerResp{Container: domain.ContainerRecord{ID: "ctr-pg-0", Namespace: "db", Name: "pg-0", DesiredState: domain.DesiredDeleted, ActualState: domain.ActualStopped}}, nil
		},
		deleteSTSFn: func(_ context.Context, req *apiv1.DeleteStatefulSetReq) (*apiv1.StatefulSetResp, error) {
			out := stsRec
			out.Deleting = true
			return &apiv1.StatefulSetResp{StatefulSet: out}, nil
		},
	})

	// 启动返回 NotLeader + LeaderHint 的 Follower 节点，验证自动定向跳转至 leaderAddr。
	var followerHits atomic.Int32
	followerAddr := startFakeWorkloadsServer(t, &fakeWorkloadsServer{
		triggerCJFn: func(ctx context.Context, req *apiv1.TriggerCronJobReq) (*apiv1.JobResp, error) {
			followerHits.Add(1)
			apiv1.AttachLeaderHint(ctx, "m-leader", leaderAddr)
			return nil, apiv1.NewNotLeaderError("m-leader", leaderAddr)
		},
		forceDeletePodFn: func(ctx context.Context, req *apiv1.ForceDeleteStatefulSetPodReq) (*apiv1.ContainerResp, error) {
			followerHits.Add(1)
			apiv1.AttachLeaderHint(ctx, "m-leader", leaderAddr)
			return nil, apiv1.NewNotLeaderError("m-leader", leaderAddr)
		},
	})

	var out, errBuf bytes.Buffer
	// 1) CronJob create/list(empty)/update/suspend/resume/trigger(NotLeader + Unavailable 重试复用幂等键)/delete。
	if err := run([]string{"-master", leaderAddr, "cj", "create", "-n", "batch", "-name", "nightly", "-schedule", "0 2 * * *", "-concurrency", "Forbid", "-image", "backup:v1", "-output", "table"}, &out, &errBuf); err != nil {
		t.Fatalf("cj create failed: %v", err)
	}
	if !strings.Contains(out.String(), "SCHEDULE") || !strings.Contains(out.String(), "nightly") || !strings.Contains(out.String(), "Forbid") {
		t.Fatalf("cj table unexpected:\n%s", out.String())
	}

	out.Reset()
	if err := run([]string{"-master", leaderAddr, "cj", "get", "cj-1", "-n", "batch", "-output", "table"}, &out, &errBuf); err != nil {
		t.Fatalf("cj get failed: %v", err)
	}
	if !strings.Contains(out.String(), "cj-1") || !strings.Contains(out.String(), "nightly") {
		t.Fatalf("cj get table unexpected:\n%s", out.String())
	}

	out.Reset()
	if err := run([]string{"-master", leaderAddr, "cj", "list", "-n", "batch", "-output", "json"}, &out, &errBuf); err != nil {
		t.Fatalf("cj empty list failed: %v", err)
	}
	if strings.TrimSpace(out.String()) != "[]" {
		t.Fatalf("expected [] for empty cj list, got %q", out.String())
	}

	out.Reset()
	if err := run([]string{"-master", leaderAddr, "cj", "update", "nightly", "-n", "batch", "-schedule", "*/15 * * * *", "-suspend=true", "-image", "backup:v2"}, &out, &errBuf); err != nil {
		t.Fatalf("cj update failed: %v", err)
	}
	if gotUpdateCJ == nil || gotUpdateCJ.Namespace != "batch" || gotUpdateCJ.ExpectedVersion != 5 || gotUpdateCJ.Schedule != "*/15 * * * *" || gotUpdateCJ.Suspend == nil || !*gotUpdateCJ.Suspend || gotUpdateCJ.JobTemplate == nil || gotUpdateCJ.JobTemplate.Template.Image != "backup:v2" {
		t.Fatalf("unexpected cj update req: %+v", gotUpdateCJ)
	}

	out.Reset()
	if err := run([]string{"-master", leaderAddr, "cronjob", "suspend", "nightly", "-n", "batch"}, &out, &errBuf); err != nil {
		t.Fatalf("cronjob suspend failed: %v", err)
	}
	out.Reset()
	if err := run([]string{"-master", addrPair(leaderAddr, followerAddr), "cronjob", "resume", "nightly", "-n", "batch"}, &out, &errBuf); err != nil {
		t.Fatalf("cronjob resume failed: %v", err)
	}
	if len(gotSuspendReqs) != 2 || !gotSuspendReqs[0].Suspend || gotSuspendReqs[1].Suspend {
		t.Fatalf("unexpected suspend reqs: %+v", gotSuspendReqs)
	}

	// 从 followerAddr 发起 trigger：先被重定向到 leaderAddr，再遇 1 次 Unavailable 后携带同一 UUIDv4 幂等键重试成功。
	out.Reset()
	if err := run([]string{"-master", followerAddr + "," + leaderAddr, "cronjob", "trigger", "nightly", "-n", "batch", "-output", "table"}, &out, &errBuf); err != nil {
		t.Fatalf("cronjob trigger failover+retry failed: %v", err)
	}
	// 预期链路：follower(NotLeader) -> leader(Unavailable) -> follower(NotLeader) -> leader(OK)，
	// 全程复用同一 UUIDv4 幂等键完成重定向与切主重试。
	if followerHits.Load() != 2 || len(triggerKeys) != 2 || triggerKeys[0] == "" || triggerKeys[0] != triggerKeys[1] || len(triggerKeys[0]) != 36 {
		t.Fatalf("expected NotLeader redirect + identical UUIDv4 retry, followerHits=%d keys=%v", followerHits.Load(), triggerKeys)
	}
	if !strings.Contains(out.String(), "job-manual-1") {
		t.Fatalf("expected triggered job table output, got:\n%s", out.String())
	}

	out.Reset()
	if err := run([]string{"-master", leaderAddr, "cronjob", "delete", "cj-1", "-n", "batch"}, &out, &errBuf); err != nil {
		t.Fatalf("cronjob delete failed: %v", err)
	}

	// 2) StatefulSet create(含多 -volume-claim 与 :ro)/list(table)/update/scale(-id)/force-delete-pod(NotLeader 跳转 + Unavailable 不重试)/delete。
	out.Reset()
	if err := run([]string{
		"-master", leaderAddr, "statefulset", "create", "-n", "db",
		"-name", "pg", "-service", "pg-headless", "-replicas", "3",
		"-pod-management", "OrderedReady",
		"-volume-claim", "data:1024:/var/lib/postgresql/data",
		"-volume-claim", "cfg:64:/etc/pg:ro",
		"-image", "postgres:16",
	}, &out, &errBuf); err != nil {
		t.Fatalf("sts create failed: %v", err)
	}
	if gotCreateSTS == nil || gotCreateSTS.ServiceName != "pg-headless" || len(gotCreateSTS.VolumeClaimTemplates) != 2 || !gotCreateSTS.VolumeClaimTemplates[1].ReadOnly || gotCreateSTS.VolumeClaimTemplates[1].SizeMB != 64 {
		t.Fatalf("unexpected sts create req: %+v", gotCreateSTS)
	}

	out.Reset()
	if err := run([]string{"-master", leaderAddr, "sts", "get", "sts-1", "-n", "db", "-output", "table"}, &out, &errBuf); err != nil {
		t.Fatalf("sts get failed: %v", err)
	}
	if !strings.Contains(out.String(), "sts-1") || !strings.Contains(out.String(), "pg-headless") {
		t.Fatalf("sts get table unexpected:\n%s", out.String())
	}

	out.Reset()
	if err := run([]string{"-master", leaderAddr, "sts", "list", "-n", "db", "-output", "table"}, &out, &errBuf); err != nil {
		t.Fatalf("sts list table failed: %v", err)
	}
	for _, want := range []string{"SERVICE", "READY/DESIRED", "POLICY", "pg-headless", "3/3", "OrderedReady"} {
		if !strings.Contains(out.String(), want) {
			t.Fatalf("sts table missing %q:\n%s", want, out.String())
		}
	}

	out.Reset()
	if err := run([]string{"-master", leaderAddr, "sts", "update", "pg", "-n", "db", "-pod-management", "Parallel", "-image", "postgres:17"}, &out, &errBuf); err != nil {
		t.Fatalf("sts update failed: %v", err)
	}
	if gotUpdateSTS == nil || gotUpdateSTS.Namespace != "db" || gotUpdateSTS.ExpectedVersion != 7 || gotUpdateSTS.PodManagementPolicy != domain.Parallel || gotUpdateSTS.Template == nil || gotUpdateSTS.Template.Image != "postgres:17" {
		t.Fatalf("unexpected sts update req: %+v", gotUpdateSTS)
	}

	out.Reset()
	if err := run([]string{"-master", leaderAddr, "sts", "scale", "-id", "sts-1", "-n", "db", "-replicas", "0", "-output", "json"}, &out, &errBuf); err != nil {
		t.Fatalf("sts scale failed: %v", err)
	}
	if gotScaleSTS == nil || gotScaleSTS.ID != "sts-1" || gotScaleSTS.Replicas != 0 {
		t.Fatalf("unexpected sts scale req: %+v", gotScaleSTS)
	}
	var scaled domain.StatefulSetRecord
	if err := json.Unmarshal(out.Bytes(), &scaled); err != nil || scaled.Replicas != 0 {
		t.Fatalf("unexpected scaled json: err=%v raw=%s", err, out.String())
	}

	// force-delete-pod 经 followerAddr 重定向至 leaderAddr 成功。
	followerHits.Store(0)
	out.Reset()
	if err := run([]string{"-master", followerAddr + "," + leaderAddr, "sts", "force-delete-pod", "-id", "sts-1", "-n", "db", "-ordinal", "0", "-output", "table"}, &out, &errBuf); err != nil {
		t.Fatalf("sts force-delete-pod redirect failed: %v", err)
	}
	if followerHits.Load() != 1 || gotForceDel == nil || gotForceDel.ID != "sts-1" || gotForceDel.Ordinal != 0 || !strings.Contains(out.String(), "ctr-pg-0") {
		t.Fatalf("unexpected force-delete-pod result: followerHits=%d req=%+v out=%s", followerHits.Load(), gotForceDel, out.String())
	}

	// force-delete-pod 遇 Unavailable 不得自动重试，防止已提交强删断连后被误报 NotFound。
	out.Reset()
	err := run([]string{"-master", leaderAddr, "sts", "force-delete-pod", "-id", "sts-1", "-n", "db", "-ordinal", "0"}, &out, &errBuf)
	if err == nil || status.Code(err) != codes.Unavailable {
		t.Fatalf("expected Unavailable without retry on force-delete-pod, got %v", err)
	}
	if forceDelHits != 2 {
		t.Fatalf("expected exactly 1 leader attempt on second force-delete-pod (total hits=2), got %d", forceDelHits)
	}

	out.Reset()
	if err := run([]string{"-master", leaderAddr, "sts", "delete", "sts-1", "-n", "db"}, &out, &errBuf); err != nil {
		t.Fatalf("sts delete failed: %v", err)
	}
}

func addrPair(a, b string) string {
	return a + "," + b
}
