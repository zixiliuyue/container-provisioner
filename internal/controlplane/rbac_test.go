package controlplane

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type rbacStubAgent struct {
	execCalls atomic.Int32
	logCalls  atomic.Int32
}

func (a *rbacStubAgent) DispatchContainer(_ context.Context, _ *apiv1.DispatchReq) (*apiv1.AckResp, error) {
	return &apiv1.AckResp{Accepted: true}, nil
}

func (a *rbacStubAgent) StopContainer(_ context.Context, _ *apiv1.StopReq) (*apiv1.AckResp, error) {
	return &apiv1.AckResp{Accepted: true}, nil
}

func (a *rbacStubAgent) StreamLogs(_ *apiv1.StreamLogsReq, stream apiv1.NodeAgentService_StreamLogsServer) error {
	a.logCalls.Add(1)
	return stream.Send(&apiv1.LogEntry{
		Timestamp: time.Now().UTC(),
		Stream:    "stdout",
		Line:      "hello-tenant",
	})
}

func (a *rbacStubAgent) Exec(stream apiv1.NodeAgentService_ExecServer) error {
	a.execCalls.Add(1)
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	if err := stream.Send(&apiv1.ExecFrame{
		Stream: "stdout",
		Data:   []byte("ok:" + first.Init.ContainerID),
	}); err != nil {
		return err
	}
	return stream.Send(&apiv1.ExecFrame{Exited: true, ExitCode: 0})
}

func (a *rbacStubAgent) GetStats(_ context.Context, _ *apiv1.GetStatsReq) (*apiv1.GetStatsResp, error) {
	return &apiv1.GetStatsResp{}, nil
}

func startRBACTestAgent(t *testing.T, pki *tlsx.TestPKI, nodeID string) (string, *rbacStubAgent) {
	t.Helper()
	agentPair := pki.AgentCerts[nodeID]
	tlsOpt, err := tlsx.NewGRPCServerOption(tlsx.Config{
		CAFile:            pki.CACertPath,
		CertFile:          agentPair.CertPath,
		KeyFile:           agentPair.KeyPath,
		RequireClientCert: true,
		AllowedClientOUs:  []string{tlsx.RoleMaster},
	})
	if err != nil {
		t.Fatalf("build agent tls opt: %v", err)
	}
	gs := apiv1.NewServer(tlsOpt)
	stub := &rbacStubAgent{}
	apiv1.RegisterNodeAgentServiceServer(gs, stub)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen agent: %v", err)
	}
	go func() {
		_ = gs.Serve(lis)
	}()
	t.Cleanup(func() {
		gs.Stop()
		_ = lis.Close()
	})
	return lis.Addr().String(), stub
}

func dialMTLSClient(t *testing.T, addr, caPath, certPath, keyPath string) (*grpc.ClientConn, apiv1.ControlPlaneServiceClient) {
	t.Helper()
	opt, err := tlsx.NewGRPCDialOption(tlsx.Config{
		CAFile:     caPath,
		CertFile:   certPath,
		KeyFile:    keyPath,
		ServerName: "m1",
	}, addr)
	if err != nil {
		t.Fatalf("build client tls opt: %v", err)
	}
	conn, err := apiv1.Dial(context.Background(), addr, opt)
	if err != nil {
		t.Fatalf("dial controlplane: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn, apiv1.NewControlPlaneServiceClient(conn)
}

func assertGRPCCode(t *testing.T, err error, want codes.Code, label string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: expected gRPC code %s, got nil", label, want)
	}
	got := status.Code(err)
	if got != want {
		t.Fatalf("%s: expected gRPC code %s, got %s (err=%v)", label, want, got, err)
	}
}

func startRBACTestServer(t *testing.T, pki *tlsx.TestPKI, rbacCfg RBACConfig) (*Server, string) {
	t.Helper()
	masterPair := pki.MasterCerts["m1"]
	srv, err := New(Config{
		DataDir:           t.TempDir(),
		ReconcileInterval: 50 * time.Millisecond,
		LeaseTTL:          10 * time.Second,
		NodeID:            "m1",
		TLS: &tlsx.Config{
			CAFile:            pki.CACertPath,
			CertFile:          masterPair.CertPath,
			KeyFile:           masterPair.KeyPath,
			RequireClientCert: true,
			AllowedClientOUs:  []string{tlsx.RoleMaster, tlsx.RoleAgent, tlsx.RoleCLI},
		},
		RBAC: rbacCfg,
	})
	if err != nil {
		t.Fatalf("controlplane.New: %v", err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen controlplane: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.ServeListener(ctx, lis)
	}()
	t.Cleanup(func() {
		cancel()
		srv.Stop()
		<-done
		_ = lis.Close()
	})
	return srv, lis.Addr().String()
}

func waitRBACCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestControlPlaneCrossTenantRBACDenied(t *testing.T) {
	pki := tlsx.GenerateTestPKI(t, []string{"m1"}, []string{"node-1"}, []string{"127.0.0.1"})
	agentAddr, agentStub := startRBACTestAgent(t, pki, "node-1")

	srv, cpAddr := startRBACTestServer(t, pki, RBACConfig{
		Enabled:                true,
		BootstrapClusterAdmins: []string{"cluster-admin"},
	})

	// 无客户端证书直接调用内部鉴权函数必须 fail-closed 返回 Unauthenticated。
	if _, err := srv.authorizeRequest(context.Background(), domain.VerbList, domain.ResourceContainers, "default", ""); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated without cert, got %v", err)
	}

	adminCert, adminKey := tlsx.IssueTenantTestCert(t, pki, "cluster-admin", []string{"platform"}, []string{tlsx.RoleCLI})
	aliceCert, aliceKey := tlsx.IssueTenantTestCert(t, pki, "alice", []string{"team-a"}, []string{tlsx.RoleCLI})
	bobCert, bobKey := tlsx.IssueTenantTestCert(t, pki, "bob", []string{"team-b"}, []string{tlsx.RoleCLI})
	charlieCert, charlieKey := tlsx.IssueTenantTestCert(t, pki, "charlie", []string{"nobody"}, []string{tlsx.RoleCLI})

	_, adminClient := dialMTLSClient(t, cpAddr, pki.CACertPath, adminCert, adminKey)
	_, aliceClient := dialMTLSClient(t, cpAddr, pki.CACertPath, aliceCert, aliceKey)
	_, bobClient := dialMTLSClient(t, cpAddr, pki.CACertPath, bobCert, bobKey)
	_, charlieClient := dialMTLSClient(t, cpAddr, pki.CACertPath, charlieCert, charlieKey)

	agentConn, _ := dialMTLSClient(t, cpAddr, pki.CACertPath, pki.AgentCerts["node-1"].CertPath, pki.AgentCerts["node-1"].KeyPath)
	agentCPClient := apiv1.NewAgentControlServiceClient(agentConn)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// 注册节点 node-1（走 AgentControlService，不应被 RBAC 误拦）。
	if _, err := agentCPClient.RegisterNode(ctx, &apiv1.RegisterNodeReq{
		NodeID:         "node-1",
		Address:        agentAddr,
		Capacity:       domain.ResourceSpec{CPUMillis: 8000, MemoryMB: 16384, DiskMB: 65536},
		PortRangeStart: 20000,
		PortRangeEnd:   20100,
	}); err != nil {
		t.Fatalf("RegisterNode: %v", err)
	}

	// 管理员创建 team-a/team-b 命名空间及硬配额，并测试保留幂等前缀拦截。
	_, err := adminClient.CreateNamespace(ctx, &apiv1.CreateNamespaceReq{
		Name:           "team-bad",
		IdempotencyKey: "dep:reserved",
	})
	assertGRPCCode(t, err, codes.InvalidArgument, "CreateNamespace reserved dep: prefix")
	_, err = adminClient.CreateNamespace(ctx, &apiv1.CreateNamespaceReq{
		Name:           "team-bad",
		IdempotencyKey: "ns:reserved",
	})
	assertGRPCCode(t, err, codes.InvalidArgument, "CreateNamespace reserved ns: prefix")

	nsAResp, err := adminClient.CreateNamespace(ctx, &apiv1.CreateNamespaceReq{
		IdempotencyKey: "idem-team-a",
		Name:           "team-a",
		Labels:         map[string]string{"owner": "alice"},
		HardQuota:      &domain.ResourceQuotaSpec{CPUMillis: 2000, MemoryMB: 2048, MaxContainers: 3, MaxDeployments: 2},
	})
	if err != nil || nsAResp.Replayed {
		t.Fatalf("CreateNamespace team-a failed: resp=%v err=%v", nsAResp, err)
	}
	nsAReplay, err := adminClient.CreateNamespace(ctx, &apiv1.CreateNamespaceReq{
		IdempotencyKey: "idem-team-a",
		Name:           "team-a",
		Labels:         map[string]string{"owner": "alice"},
		HardQuota:      &domain.ResourceQuotaSpec{CPUMillis: 2000, MemoryMB: 2048, MaxContainers: 3, MaxDeployments: 2},
	})
	if err != nil || !nsAReplay.Replayed {
		t.Fatalf("CreateNamespace team-a replay failed: resp=%v err=%v", nsAReplay, err)
	}
	// 同键异参必须返回 AlreadyExists（ErrIdempotencyConflict），不得静默重放。
	_, err = adminClient.CreateNamespace(ctx, &apiv1.CreateNamespaceReq{
		IdempotencyKey: "idem-team-a",
		Name:           "team-a",
		Labels:         map[string]string{"owner": "other"},
		HardQuota:      &domain.ResourceQuotaSpec{CPUMillis: 2000, MemoryMB: 2048, MaxContainers: 3, MaxDeployments: 2},
	})
	assertGRPCCode(t, err, codes.AlreadyExists, "CreateNamespace team-a same key different params")
	// 不同键同名（即使配置完全相同）必须返回 AlreadyExists，修复旧伪重放缺陷。
	_, err = adminClient.CreateNamespace(ctx, &apiv1.CreateNamespaceReq{
		IdempotencyKey: "idem-team-a-other",
		Name:           "team-a",
		Labels:         map[string]string{"owner": "alice"},
		HardQuota:      &domain.ResourceQuotaSpec{CPUMillis: 2000, MemoryMB: 2048, MaxContainers: 3, MaxDeployments: 2},
	})
	assertGRPCCode(t, err, codes.AlreadyExists, "CreateNamespace team-a different key same params")
	// 验证重放未产生重复 NamespaceCreated 事件。
	nsEvs, err := adminClient.ListEvents(ctx, &apiv1.ListEventsReq{Namespace: "team-a", Reason: "NamespaceCreated"})
	if err != nil || len(nsEvs.Events) != 1 {
		t.Fatalf("expected exactly 1 NamespaceCreated event for team-a, got resp=%v err=%v", nsEvs, err)
	}
	if _, err := adminClient.CreateNamespace(ctx, &apiv1.CreateNamespaceReq{
		Name:      "team-b",
		HardQuota: &domain.ResourceQuotaSpec{MaxContainers: 4, MaxDeployments: 2},
	}); err != nil {
		t.Fatalf("CreateNamespace team-b: %v", err)
	}

	// 验证 SnapshotNamespaces 返回全部已创建命名空间。
	snaps := srv.SnapshotNamespaces()
	if len(snaps) != 3 {
		t.Fatalf("expected 3 snapshot namespaces (default, team-a, team-b), got %d", len(snaps))
	}

	// 校验 UpdateNamespaceQuota CAS 与错误版本返回 Aborted。
	_, err = adminClient.UpdateNamespaceQuota(ctx, &apiv1.UpdateNamespaceQuotaReq{
		Name:            "team-a",
		Labels:          map[string]string{"owner": "alice"},
		HardQuota:       &domain.ResourceQuotaSpec{CPUMillis: 2000, MemoryMB: 2048, MaxContainers: 4, MaxDeployments: 2},
		ExpectedVersion: nsAResp.Namespace.Version + 99,
	})
	assertGRPCCode(t, err, codes.Aborted, "UpdateNamespaceQuota wrong version")
	nsAUpdated, err := adminClient.UpdateNamespaceQuota(ctx, &apiv1.UpdateNamespaceQuotaReq{
		Name:            "team-a",
		Labels:          map[string]string{"owner": "alice", "tier": "gold"},
		HardQuota:       &domain.ResourceQuotaSpec{CPUMillis: 2000, MemoryMB: 2048, MaxContainers: 4, MaxDeployments: 2},
		ExpectedVersion: nsAResp.Namespace.Version,
	})
	if err != nil || nsAUpdated.Namespace.HardQuota.MaxContainers != 4 {
		t.Fatalf("UpdateNamespaceQuota valid CAS failed: resp=%v err=%v", nsAUpdated, err)
	}

	// 创建租户 Role 与 RoleBinding（分别赋予 team-a 与 team-b）。
	setupTenantRBAC := func(ns, group string) {
		t.Helper()
		roleResp, err := adminClient.ApplyRole(ctx, &apiv1.ApplyRoleReq{
			Role: domain.RoleRecord{
				Namespace: ns,
				Name:      "tenant-dev",
				Rules: []domain.PolicyRule{
					{
						Resources: []string{
							domain.ResourceContainers,
							domain.ResourceContainersExec,
							domain.ResourceContainersLogs,
							domain.ResourceDeployments,
							domain.ResourceEvents,
							domain.ResourceStats,
						},
						Verbs: []string{domain.VerbWildcard},
					},
					{
						Resources: []string{domain.ResourceNamespaces},
						Verbs:     []string{domain.VerbGet},
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("ApplyRole(%s): %v", ns, err)
		}
		if _, err := adminClient.ApplyRoleBinding(ctx, &apiv1.ApplyRoleBindingReq{
			RoleBinding: domain.RoleBindingRecord{
				Namespace: ns,
				Name:      "tenant-dev-binding",
				RoleRef:   roleResp.Role.ID,
				Subjects:  []domain.SubjectRef{{Kind: domain.SubjectGroup, Name: group}},
			},
		}); err != nil {
			t.Fatalf("ApplyRoleBinding(%s): %v", ns, err)
		}
	}
	setupTenantRBAC("team-a", "team-a")
	setupTenantRBAC("team-b", "team-b")

	// 管理员验证 ClusterRole CRUD 与 ExpectedVersion 冲突检查。
	cRoleResp, err := adminClient.ApplyRole(ctx, &apiv1.ApplyRoleReq{
		Role: domain.RoleRecord{
			Name:          "node-reader",
			IsClusterRole: true,
			Rules:         []domain.PolicyRule{{Resources: []string{domain.ResourceNodes}, Verbs: []string{domain.VerbGet, domain.VerbList}}},
		},
	})
	if err != nil {
		t.Fatalf("ApplyRole cluster role: %v", err)
	}
	_, err = adminClient.ApplyRole(ctx, &apiv1.ApplyRoleReq{
		Role:            cRoleResp.Role,
		ExpectedVersion: cRoleResp.Role.Version + 10,
	})
	assertGRPCCode(t, err, codes.Aborted, "ApplyRole stale ExpectedVersion")

	// 管理员在 default 创建同名 deployment "web"，验证后续 alice 按 namespace=team-a 查询不会误撞 default/web。
	defaultSpec := domain.ContainerSpec{Image: "nginx:default", Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 128, DiskMB: 100}}
	if _, err := adminClient.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		Namespace: "default",
		Name:      "web",
		Replicas:  0,
		Template:  defaultSpec,
	}); err != nil {
		t.Fatalf("admin CreateDeployment default/web: %v", err)
	}

	// 验证保留幂等键前缀在 CreateContainer / CreateDeployment 均被拒绝。
	aliceSpec := domain.ContainerSpec{Image: "nginx:team-a", Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 128, DiskMB: 100}}
	_, err = aliceClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Namespace:      "team-a",
		IdempotencyKey: "dep:oops",
		Spec:           aliceSpec,
	})
	assertGRPCCode(t, err, codes.InvalidArgument, "CreateContainer dep: prefix")
	_, err = aliceClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Namespace:      "team-a",
		IdempotencyKey: "ns:oops",
		Spec:           aliceSpec,
	})
	assertGRPCCode(t, err, codes.InvalidArgument, "CreateContainer ns: prefix")
	_, err = aliceClient.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		Namespace:      "team-a",
		IdempotencyKey: "dep:oops",
		Name:           "bad-dep",
		Replicas:       0,
		Template:       aliceSpec,
	})
	assertGRPCCode(t, err, codes.InvalidArgument, "CreateDeployment dep: prefix")
	_, err = aliceClient.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		Namespace:      "team-a",
		IdempotencyKey: "ns:oops",
		Name:           "bad-dep",
		Replicas:       0,
		Template:       aliceSpec,
	})
	assertGRPCCode(t, err, codes.InvalidArgument, "CreateDeployment ns: prefix")

	// Alice 在 team-a 创建容器与同名 deployment "web"。
	aliceCtrResp, err := aliceClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Namespace: "team-a",
		Name:      "alice-app",
		Spec:      aliceSpec,
	})
	if err != nil {
		t.Fatalf("alice CreateContainer team-a: %v", err)
	}
	aliceCtrID := aliceCtrResp.Container.ID
	if aliceCtrResp.Container.Namespace != "team-a" {
		t.Fatalf("expected container namespace team-a, got %q", aliceCtrResp.Container.Namespace)
	}
	aliceDepResp, err := aliceClient.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		Namespace: "team-a",
		Name:      "web",
		Replicas:  0,
		Template:  aliceSpec,
	})
	if err != nil {
		t.Fatalf("alice CreateDeployment team-a/web: %v", err)
	}
	if aliceDepResp.Deployment.Namespace != "team-a" {
		t.Fatalf("expected deployment namespace team-a, got %q", aliceDepResp.Deployment.Namespace)
	}
	// 同名查询必须命中 team-a/web 而非 default/web。
	gotAliceDep, err := aliceClient.GetDeployment(ctx, &apiv1.GetDeploymentReq{Namespace: "team-a", ID: "web"})
	if err != nil || gotAliceDep.Deployment.ID != aliceDepResp.Deployment.ID {
		t.Fatalf("alice GetDeployment(team-a, web) mismatch: got=%v err=%v", gotAliceDep, err)
	}

	// 验证 deployment 数量硬配额超限映射为 ResourceExhausted。
	if _, err := aliceClient.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		Namespace: "team-a",
		Name:      "web-2",
		Replicas:  0,
		Template:  aliceSpec,
	}); err != nil {
		t.Fatalf("alice CreateDeployment web-2: %v", err)
	}
	_, err = aliceClient.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		Namespace: "team-a",
		Name:      "web-3",
		Replicas:  0,
		Template:  aliceSpec,
	})
	assertGRPCCode(t, err, codes.ResourceExhausted, "team-a deployment quota exceeded")

	// Bob 在 team-b 创建容器与 Deployment。
	bobSpec := domain.ContainerSpec{Image: "nginx:team-b", Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 128, DiskMB: 100}}
	bobCtrResp, err := bobClient.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Namespace: "team-b",
		Name:      "bob-app",
		Spec:      bobSpec,
	})
	if err != nil {
		t.Fatalf("bob CreateContainer team-b: %v", err)
	}
	bobCtrID := bobCtrResp.Container.ID
	bobDepResp, err := bobClient.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		Namespace: "team-b",
		Name:      "bob-web",
		Replicas:  0,
		Template:  bobSpec,
	})
	if err != nil {
		t.Fatalf("bob CreateDeployment team-b: %v", err)
	}
	bobDepID := bobDepResp.Deployment.ID

	// 上报两个容器均为 Running 且携带 Stats，以便验证 Logs / Exec / Stats 隔离。
	if _, err := agentCPClient.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "node-1",
		Containers: []apiv1.ContainerStatusReport{
			{
				ContainerID: aliceCtrID,
				Epoch:       aliceCtrResp.Container.PlacementEpoch,
				ActualState: domain.ActualRunning,
				Pid:         1001,
				Ready:       true,
				Stats:       &domain.ContainerStats{CPUUsageNanos: 100, MemoryBytes: 1024},
			},
			{
				ContainerID: bobCtrID,
				Epoch:       bobCtrResp.Container.PlacementEpoch,
				ActualState: domain.ActualRunning,
				Pid:         1002,
				Ready:       true,
				Stats:       &domain.ContainerStats{CPUUsageNanos: 200, MemoryBytes: 2048},
			},
		},
	}); err != nil {
		t.Fatalf("Heartbeat running: %v", err)
	}

	// 开启实时事件流验证 alice 订阅 ns="" 仅会收到 team-a 事件而不会收到 team-b 事件。
	evCtx, evCancel := context.WithCancel(ctx)
	defer evCancel()
	aliceEvStream, err := aliceClient.StreamEvents(evCtx, &apiv1.ListEventsReq{})
	if err != nil {
		t.Fatalf("alice StreamEvents: %v", err)
	}
	evCh := make(chan *domain.EventRecord, 16)
	go func() {
		for {
			ev, recvErr := aliceEvStream.Recv()
			if recvErr != nil {
				return
			}
			evCh <- ev
		}
	}()
	// 稍等确保服务端完成 SubscribeEvents 注册后再触发两租户事件。
	time.Sleep(50 * time.Millisecond)
	if _, err := bobClient.PauseDeployment(ctx, &apiv1.PauseDeploymentReq{Namespace: "team-b", ID: bobDepID}); err != nil {
		t.Fatalf("bob PauseDeployment: %v", err)
	}
	if _, err := aliceClient.PauseDeployment(ctx, &apiv1.PauseDeploymentReq{Namespace: "team-a", ID: aliceDepResp.Deployment.ID}); err != nil {
		t.Fatalf("alice PauseDeployment: %v", err)
	}
	select {
	case ev := <-evCh:
		if ev.Namespace != "team-a" {
			t.Fatalf("alice StreamEvents leaked non-team-a event: %+v", ev)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for alice StreamEvents team-a event")
	}
	evCancel()

	// Alice 在自己租户内可正常 StreamContainerLogs 与 ExecContainer。
	logStream, err := aliceClient.StreamContainerLogs(ctx, &apiv1.StreamLogsReq{
		ContainerID: aliceCtrID,
		Namespace:   "team-a",
	})
	if err != nil {
		t.Fatalf("alice StreamContainerLogs open: %v", err)
	}
	entry, err := logStream.Recv()
	if err != nil || entry.Line != "hello-tenant" {
		t.Fatalf("alice StreamContainerLogs recv failed: entry=%v err=%v", entry, err)
	}
	execStream, err := aliceClient.ExecContainer(ctx)
	if err != nil {
		t.Fatalf("alice ExecContainer open: %v", err)
	}
	if err := execStream.Send(&apiv1.ExecFrame{
		Init:       &apiv1.ExecInit{ContainerID: aliceCtrID, Namespace: "team-a", Command: []string{"echo", "hi"}},
		CloseStdin: true,
	}); err != nil {
		t.Fatalf("alice ExecContainer send init: %v", err)
	}
	execResp, err := execStream.Recv()
	if err != nil || string(execResp.Data) != "ok:"+aliceCtrID {
		t.Fatalf("alice ExecContainer recv failed: frame=%v err=%v", execResp, err)
	}
	execBeforeDenied := agentStub.execCalls.Load()
	logsBeforeDenied := agentStub.logCalls.Load()

	// 核心越权拦截矩阵：Alice 访问 team-b 及集群级操作全部必须返回 PermissionDenied。
	_, err = aliceClient.CreateContainer(ctx, &apiv1.CreateContainerReq{Namespace: "team-b", Spec: aliceSpec})
	assertGRPCCode(t, err, codes.PermissionDenied, "alice CreateContainer team-b")
	_, err = aliceClient.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{Namespace: "team-b", Name: "evil", Replicas: 0, Template: aliceSpec})
	assertGRPCCode(t, err, codes.PermissionDenied, "alice CreateDeployment team-b")

	// 零存在性预言机：alice 在已获授权的 team-a 显式作用域查询/流式/执行 bob 资源 ID 统一返回 NotFound
	// （且与随机不存在 ID 的文案完全一致），而未传或传入未授权 team-b 仍返回 PermissionDenied。
	_, missingCtrErr := aliceClient.GetContainer(ctx, &apiv1.GetContainerReq{ID: "nonexistent-ctr-id", Namespace: "team-a"})
	assertGRPCCode(t, missingCtrErr, codes.NotFound, "alice GetContainer nonexistent ns=team-a")
	for _, tc := range []struct {
		ns   string
		want codes.Code
	}{
		{"", codes.PermissionDenied},
		{"team-a", codes.NotFound},
		{"team-b", codes.PermissionDenied},
	} {
		_, err = aliceClient.GetContainer(ctx, &apiv1.GetContainerReq{ID: bobCtrID, Namespace: tc.ns})
		assertGRPCCode(t, err, tc.want, "alice GetContainer bob ns="+tc.ns)
		if tc.ns == "team-a" && strings.ReplaceAll(err.Error(), bobCtrID, "nonexistent-ctr-id") != missingCtrErr.Error() {
			t.Fatalf("GetContainer oracle leak: cross=%q missing=%q", err.Error(), missingCtrErr.Error())
		}
	}
	_, err = aliceClient.StopContainer(ctx, &apiv1.StopContainerReq{ID: bobCtrID})
	assertGRPCCode(t, err, codes.PermissionDenied, "alice StopContainer bob")
	_, err = aliceClient.StartContainer(ctx, &apiv1.StartContainerReq{ID: bobCtrID})
	assertGRPCCode(t, err, codes.PermissionDenied, "alice StartContainer bob")
	_, err = aliceClient.DeleteContainer(ctx, &apiv1.DeleteContainerReq{ID: bobCtrID})
	assertGRPCCode(t, err, codes.PermissionDenied, "alice DeleteContainer bob")

	for _, tc := range []struct {
		ns   string
		want codes.Code
	}{
		{"", codes.PermissionDenied},
		{"team-a", codes.NotFound},
		{"team-b", codes.PermissionDenied},
	} {
		badLogStream, err := aliceClient.StreamContainerLogs(ctx, &apiv1.StreamLogsReq{ContainerID: bobCtrID, Namespace: tc.ns})
		if err == nil {
			_, err = badLogStream.Recv()
		}
		assertGRPCCode(t, err, tc.want, "alice StreamContainerLogs bob ns="+tc.ns)
	}

	for _, tc := range []struct {
		ns   string
		want codes.Code
	}{
		{"", codes.PermissionDenied},
		{"team-a", codes.NotFound},
		{"team-b", codes.PermissionDenied},
	} {
		badExec, err := aliceClient.ExecContainer(ctx)
		if err != nil {
			t.Fatalf("open bad exec stream: %v", err)
		}
		if sendErr := badExec.Send(&apiv1.ExecFrame{
			Init:       &apiv1.ExecInit{ContainerID: bobCtrID, Namespace: tc.ns, Command: []string{"id"}},
			CloseStdin: true,
		}); sendErr != nil && !errors.Is(sendErr, io.EOF) {
			t.Fatalf("send bad exec init: %v", sendErr)
		}
		_, err = badExec.Recv()
		assertGRPCCode(t, err, tc.want, "alice ExecContainer bob ns="+tc.ns)
	}
	if agentStub.execCalls.Load() != execBeforeDenied || agentStub.logCalls.Load() != logsBeforeDenied {
		t.Fatalf("unauthorized request reached agent! exec=%d->%d logs=%d->%d",
			execBeforeDenied, agentStub.execCalls.Load(), logsBeforeDenied, agentStub.logCalls.Load())
	}

	_, missingDepErr := aliceClient.GetDeployment(ctx, &apiv1.GetDeploymentReq{ID: "nonexistent-dep-id", Namespace: "team-a"})
	assertGRPCCode(t, missingDepErr, codes.NotFound, "alice GetDeployment nonexistent ns=team-a")
	for _, tc := range []struct {
		ns   string
		want codes.Code
	}{
		{"", codes.PermissionDenied},
		{"team-a", codes.NotFound},
		{"team-b", codes.PermissionDenied},
	} {
		_, err = aliceClient.GetDeployment(ctx, &apiv1.GetDeploymentReq{ID: bobDepID, Namespace: tc.ns})
		assertGRPCCode(t, err, tc.want, "alice GetDeployment bob ns="+tc.ns)
		if tc.ns == "team-a" && strings.ReplaceAll(err.Error(), bobDepID, "nonexistent-dep-id") != missingDepErr.Error() {
			t.Fatalf("GetDeployment oracle leak: cross=%q missing=%q", err.Error(), missingDepErr.Error())
		}
	}
	_, err = aliceClient.UpdateDeployment(ctx, &apiv1.UpdateDeploymentReq{ID: bobDepID, Template: aliceSpec})
	assertGRPCCode(t, err, codes.PermissionDenied, "alice UpdateDeployment bob")
	_, err = aliceClient.ScaleDeployment(ctx, &apiv1.ScaleDeploymentReq{ID: bobDepID, Replicas: 5})
	assertGRPCCode(t, err, codes.PermissionDenied, "alice ScaleDeployment bob")
	_, err = aliceClient.RollbackDeployment(ctx, &apiv1.RollbackDeploymentReq{ID: bobDepID})
	assertGRPCCode(t, err, codes.PermissionDenied, "alice RollbackDeployment bob")
	_, err = aliceClient.PauseDeployment(ctx, &apiv1.PauseDeploymentReq{ID: bobDepID})
	assertGRPCCode(t, err, codes.PermissionDenied, "alice PauseDeployment bob")
	_, err = aliceClient.ResumeDeployment(ctx, &apiv1.ResumeDeploymentReq{ID: bobDepID})
	assertGRPCCode(t, err, codes.PermissionDenied, "alice ResumeDeployment bob")
	_, err = aliceClient.DeleteDeployment(ctx, &apiv1.DeleteDeploymentReq{ID: bobDepID})
	assertGRPCCode(t, err, codes.PermissionDenied, "alice DeleteDeployment bob")

	_, err = aliceClient.DrainNode(ctx, &apiv1.DrainNodeReq{NodeID: "node-1"})
	assertGRPCCode(t, err, codes.PermissionDenied, "alice DrainNode")
	_, err = aliceClient.UncordonNode(ctx, &apiv1.UncordonNodeReq{NodeID: "node-1"})
	assertGRPCCode(t, err, codes.PermissionDenied, "alice UncordonNode")
	_, err = aliceClient.SetNodeTaints(ctx, &apiv1.SetNodeTaintsReq{NodeID: "node-1", Upsert: []domain.Taint{{Key: "k", Effect: domain.TaintEffectNoSchedule}}})
	assertGRPCCode(t, err, codes.PermissionDenied, "alice SetNodeTaints")
	_, err = aliceClient.ListNodes(ctx, &apiv1.ListNodesReq{})
	assertGRPCCode(t, err, codes.PermissionDenied, "alice ListNodes")
	_, err = aliceClient.GetClusterStatus(ctx, &apiv1.ClusterStatusReq{})
	assertGRPCCode(t, err, codes.PermissionDenied, "alice GetClusterStatus")

	_, err = aliceClient.CreateNamespace(ctx, &apiv1.CreateNamespaceReq{Name: "team-x"})
	assertGRPCCode(t, err, codes.PermissionDenied, "alice CreateNamespace")
	_, err = aliceClient.UpdateNamespaceQuota(ctx, &apiv1.UpdateNamespaceQuotaReq{Name: "team-a"})
	assertGRPCCode(t, err, codes.PermissionDenied, "alice UpdateNamespaceQuota")
	_, err = aliceClient.DeleteNamespace(ctx, &apiv1.DeleteNamespaceReq{Name: "team-a"})
	assertGRPCCode(t, err, codes.PermissionDenied, "alice DeleteNamespace")
	_, err = aliceClient.GetNamespace(ctx, &apiv1.GetNamespaceReq{Name: "team-b"})
	assertGRPCCode(t, err, codes.PermissionDenied, "alice GetNamespace team-b")
	_, err = aliceClient.ApplyRole(ctx, &apiv1.ApplyRoleReq{Role: domain.RoleRecord{Name: "evil", IsClusterRole: true}})
	assertGRPCCode(t, err, codes.PermissionDenied, "alice ApplyRole cluster")
	_, err = aliceClient.ApplyRoleBinding(ctx, &apiv1.ApplyRoleBindingReq{RoleBinding: domain.RoleBindingRecord{Namespace: "team-b", Name: "evil", RoleRef: "r", Subjects: []domain.SubjectRef{{Kind: domain.SubjectUser, Name: "alice"}}}})
	assertGRPCCode(t, err, codes.PermissionDenied, "alice ApplyRoleBinding team-b")

	// ListContainers / ListDeployments / ListEvents / GetContainerStats / ListNamespaces 过滤校验。
	_, err = aliceClient.ListContainers(ctx, &apiv1.ListContainersReq{Namespace: "team-b"})
	assertGRPCCode(t, err, codes.PermissionDenied, "alice ListContainers team-b")
	listC, err := aliceClient.ListContainers(ctx, &apiv1.ListContainersReq{})
	if err != nil || len(listC.Containers) != 1 || listC.Containers[0].ID != aliceCtrID {
		t.Fatalf("alice ListContainers('') leaked or mismatch: resp=%v err=%v", listC, err)
	}
	listD, err := aliceClient.ListDeployments(ctx, &apiv1.ListDeploymentsReq{})
	if err != nil || len(listD.Deployments) != 2 {
		t.Fatalf("alice ListDeployments('') expected 2 team-a deployments, got resp=%v err=%v", listD, err)
	}
	for _, d := range listD.Deployments {
		if d.Namespace != "team-a" {
			t.Fatalf("alice ListDeployments leaked deployment in %q", d.Namespace)
		}
	}
	listEv, err := aliceClient.ListEvents(ctx, &apiv1.ListEventsReq{})
	if err != nil || len(listEv.Events) == 0 {
		t.Fatalf("alice ListEvents('') failed: resp=%v err=%v", listEv, err)
	}
	for _, ev := range listEv.Events {
		if ev.Namespace != "team-a" {
			t.Fatalf("alice ListEvents leaked event namespace=%q reason=%q", ev.Namespace, ev.Reason)
		}
	}
	listStats, err := aliceClient.GetContainerStats(ctx, &apiv1.GetContainerStatsReq{})
	if err != nil || len(listStats.Stats) != 1 || listStats.Stats[0].ContainerID != aliceCtrID {
		t.Fatalf("alice GetContainerStats('') mismatch: resp=%v err=%v", listStats, err)
	}
	listNS, err := aliceClient.ListNamespaces(ctx, &apiv1.ListNamespacesReq{})
	if err != nil || len(listNS.Namespaces) != 1 || listNS.Namespaces[0].Name != "team-a" {
		t.Fatalf("alice ListNamespaces expected [team-a], got resp=%v err=%v", listNS, err)
	}

	// Charlie（零授权）调用全部无命名空间 List/Stream 接口均应返回 PermissionDenied。
	_, err = charlieClient.ListContainers(ctx, &apiv1.ListContainersReq{})
	assertGRPCCode(t, err, codes.PermissionDenied, "charlie ListContainers")
	_, err = charlieClient.ListDeployments(ctx, &apiv1.ListDeploymentsReq{})
	assertGRPCCode(t, err, codes.PermissionDenied, "charlie ListDeployments")
	_, err = charlieClient.ListEvents(ctx, &apiv1.ListEventsReq{})
	assertGRPCCode(t, err, codes.PermissionDenied, "charlie ListEvents")
	_, err = charlieClient.GetContainerStats(ctx, &apiv1.GetContainerStatsReq{})
	assertGRPCCode(t, err, codes.PermissionDenied, "charlie GetContainerStats")
	_, err = charlieClient.ListNamespaces(ctx, &apiv1.ListNamespacesReq{})
	assertGRPCCode(t, err, codes.PermissionDenied, "charlie ListNamespaces")
	cStream, err := charlieClient.StreamEvents(ctx, &apiv1.ListEventsReq{})
	if err == nil {
		_, err = cStream.Recv()
	}
	assertGRPCCode(t, err, codes.PermissionDenied, "charlie StreamEvents")

	// 管理员显式传错命名空间查询真实存在容器时应返回 NotFound。
	_, err = adminClient.GetContainer(ctx, &apiv1.GetContainerReq{Namespace: "team-a", ID: bobCtrID})
	assertGRPCCode(t, err, codes.NotFound, "admin GetContainer mismatched namespace")

	// I1：预置 default 命名空间携带任意非空 IdempotencyKey 创建仍须严格返回 AlreadyExists。
	_, err = adminClient.CreateNamespace(ctx, &apiv1.CreateNamespaceReq{
		IdempotencyKey: "k-default-should-conflict",
		Name:           "default",
	})
	assertGRPCCode(t, err, codes.AlreadyExists, "CreateNamespace default with idempotency key")

	// I3.5 + I2 节流验证：连续 8 次相同越权调用应全部返回 PermissionDenied，但仅写入 1 条集群级 RBACDenied 事件。
	for i := 0; i < 8; i++ {
		_, err = aliceClient.GetContainerStats(ctx, &apiv1.GetContainerStatsReq{Namespace: "team-b"})
		assertGRPCCode(t, err, codes.PermissionDenied, "alice GetContainerStats team-b")
	}

	// I2 隐私边界：bob 在自身租户事件流中绝不应看到 alice 的越权探测 RBACDenied 事件。
	bobDeniedEv, err := bobClient.ListEvents(ctx, &apiv1.ListEventsReq{Namespace: "team-b", Reason: "RBACDenied"})
	if err != nil || len(bobDeniedEv.Events) != 0 {
		t.Fatalf("bob team-b event stream leaked RBACDenied events: resp=%v err=%v", bobDeniedEv, err)
	}

	// 验证控制面记录了集群级 RBACDenied 审计告警事件（Namespace==""），且重复越权已被时间窗口节流。
	adminEv, err := adminClient.ListEvents(ctx, &apiv1.ListEventsReq{Reason: "RBACDenied"})
	if err != nil || len(adminEv.Events) == 0 {
		t.Fatalf("expected RBACDenied warning events, got resp=%v err=%v", adminEv, err)
	}
	statsDeniedCount := 0
	for _, ev := range adminEv.Events {
		if ev.Namespace != "" {
			t.Fatalf("expected RBACDenied event namespace to be empty cluster scope, got %q (msg=%s)", ev.Namespace, ev.Message)
		}
		if ev.ResourceKind == domain.ResourceStats &&
			strings.Contains(ev.Message, `principal="alice"`) &&
			strings.Contains(ev.Message, `namespace="team-b"`) {
			statsDeniedCount++
		}
	}
	if statsDeniedCount != 1 {
		t.Fatalf("expected throttled RBACDenied count=1 for repeated GetContainerStats(team-b), got %d", statsDeniedCount)
	}

	// 验证 DeleteNamespace 保护 default 与非空命名空间，并允许清理空命名空间及墓碑化幂等键防复活。
	_, err = adminClient.DeleteNamespace(ctx, &apiv1.DeleteNamespaceReq{Name: "default"})
	assertGRPCCode(t, err, codes.FailedPrecondition, "DeleteNamespace default")
	_, err = adminClient.DeleteNamespace(ctx, &apiv1.DeleteNamespaceReq{Name: "team-b"})
	assertGRPCCode(t, err, codes.FailedPrecondition, "DeleteNamespace non-empty team-b")

	if _, err := adminClient.CreateNamespace(ctx, &apiv1.CreateNamespaceReq{IdempotencyKey: "k-team-empty", Name: "team-empty"}); err != nil {
		t.Fatalf("CreateNamespace team-empty: %v", err)
	}
	if _, err := adminClient.DeleteNamespace(ctx, &apiv1.DeleteNamespaceReq{Name: "team-empty"}); err != nil {
		t.Fatalf("DeleteNamespace team-empty: %v", err)
	}
	_, err = adminClient.GetNamespace(ctx, &apiv1.GetNamespaceReq{Name: "team-empty"})
	assertGRPCCode(t, err, codes.NotFound, "GetNamespace deleted team-empty")
	_, err = adminClient.CreateNamespace(ctx, &apiv1.CreateNamespaceReq{IdempotencyKey: "k-team-empty", Name: "team-empty"})
	assertGRPCCode(t, err, codes.FailedPrecondition, "CreateNamespace team-empty retry deleted key")
	_, err = adminClient.GetNamespace(ctx, &apiv1.GetNamespaceReq{Name: "team-empty"})
	assertGRPCCode(t, err, codes.NotFound, "GetNamespace team-empty must not resurrect")
	if _, err := adminClient.CreateNamespace(ctx, &apiv1.CreateNamespaceReq{IdempotencyKey: "k-team-empty-new", Name: "team-empty"}); err != nil {
		t.Fatalf("CreateNamespace team-empty with new key after delete failed: %v", err)
	}

	// 验证删除 Role 与 RoleBinding，以及 IncludeCluster 租户隔离。
	aliceRoles, err := aliceClient.ListRoles(ctx, &apiv1.ListRolesReq{Namespace: "team-a", IncludeCluster: true})
	if err != nil {
		// alice 没有 roles 权限，应拒绝。
		assertGRPCCode(t, err, codes.PermissionDenied, "alice ListRoles without role perm")
	} else {
		t.Fatalf("alice ListRoles unexpectedly succeeded: %v", aliceRoles)
	}
	adminRolesWithCluster, err := adminClient.ListRoles(ctx, &apiv1.ListRolesReq{Namespace: "team-a", IncludeCluster: true})
	if err != nil || len(adminRolesWithCluster.Roles) < 2 {
		t.Fatalf("admin ListRoles(team-a, include_cluster) failed: resp=%v err=%v", adminRolesWithCluster, err)
	}
	adminRolesNoCluster, err := adminClient.ListRoles(ctx, &apiv1.ListRolesReq{Namespace: "team-a", IncludeCluster: false})
	if err != nil || len(adminRolesNoCluster.Roles) != 1 || adminRolesNoCluster.Roles[0].IsClusterRole {
		t.Fatalf("admin ListRoles(team-a, include_cluster=false) mismatch: resp=%v err=%v", adminRolesNoCluster, err)
	}
	cBindingResp, err := adminClient.ApplyRoleBinding(ctx, &apiv1.ApplyRoleBindingReq{
		RoleBinding: domain.RoleBindingRecord{
			Name:             "node-reader-binding",
			RoleRef:          cRoleResp.Role.ID,
			RoleIsCluster:    true,
			IsClusterBinding: true,
			Subjects:         []domain.SubjectRef{{Kind: domain.SubjectUser, Name: "viewer"}},
		},
	})
	if err != nil {
		t.Fatalf("ApplyRoleBinding cluster: %v", err)
	}
	if _, err := adminClient.GetRoleBinding(ctx, &apiv1.GetRoleBindingReq{ID: cBindingResp.RoleBinding.ID, IsClusterBinding: true}); err != nil {
		t.Fatalf("GetRoleBinding cluster: %v", err)
	}
	if _, err := adminClient.ListRoleBindings(ctx, &apiv1.ListRoleBindingsReq{IncludeCluster: true}); err != nil {
		t.Fatalf("ListRoleBindings cluster: %v", err)
	}
	if _, err := adminClient.DeleteRoleBinding(ctx, &apiv1.DeleteRoleBindingReq{ID: cBindingResp.RoleBinding.ID, IsClusterBinding: true}); err != nil {
		t.Fatalf("DeleteRoleBinding cluster: %v", err)
	}
	_, err = adminClient.GetRoleBinding(ctx, &apiv1.GetRoleBindingReq{ID: cBindingResp.RoleBinding.ID, IsClusterBinding: true})
	assertGRPCCode(t, err, codes.NotFound, "GetRoleBinding deleted")

	if _, err := adminClient.DeleteRole(ctx, &apiv1.DeleteRoleReq{ID: cRoleResp.Role.ID, IsClusterRole: true}); err != nil {
		t.Fatalf("DeleteRole cluster role: %v", err)
	}
	_, err = adminClient.GetRole(ctx, &apiv1.GetRoleReq{ID: cRoleResp.Role.ID, IsClusterRole: true})
	assertGRPCCode(t, err, codes.NotFound, "GetRole deleted")

	// 确认 RBAC 拒绝未修改 team-b 资源。
	waitRBACCondition(t, 2*time.Second, "bob container intact", func() bool {
		c, gErr := srv.store.GetContainer(bobCtrID)
		return gErr == nil && c.DesiredState == domain.DesiredRunning
	})
}

func TestRBACDisabledLegacyCompatibilityAndDeploymentHash(t *testing.T) {
	srv, err := New(Config{DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("controlplane.New legacy: %v", err)
	}
	defer srv.Stop()

	ctx := context.Background()
	if _, err := srv.CreateNamespace(ctx, &apiv1.CreateNamespaceReq{Name: "legacy-ns"}); err != nil {
		t.Fatalf("CreateNamespace when RBAC disabled: %v", err)
	}
	if _, err := srv.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Namespace: "legacy-ns",
		Spec:      domain.ContainerSpec{Image: "nginx:1", Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 128, DiskMB: 100}},
	}); err != nil {
		t.Fatalf("CreateContainer when RBAC disabled: %v", err)
	}

	// 验证 default 命名空间 CreateDeployment 哈希严格保持 Phase 6 无 namespace 字段的 JSON 字节布局。
	strategy := domain.DeploymentStrategy{}.Normalized()
	legacyPayload := struct {
		Name                 string                    `json:"name"`
		Replicas             int32                     `json:"replicas"`
		Strategy             domain.DeploymentStrategy `json:"strategy"`
		RevisionHistoryLimit int32                     `json:"revision_history_limit"`
		TemplateSpecHash     string                    `json:"template_spec_hash"`
	}{
		Name:                 "web",
		Replicas:             2,
		Strategy:             strategy,
		RevisionHistoryLimit: 10,
		TemplateSpecHash:     "abc123",
	}
	raw, err := json.Marshal(legacyPayload)
	if err != nil {
		t.Fatalf("marshal legacy payload: %v", err)
	}
	sum := sha256.Sum256(raw)
	wantDefaultHash := hex.EncodeToString(sum[:])

	gotDefaultHash, err := computeDeploymentCreateHash("default", "web", 2, strategy, 10, "abc123")
	if err != nil {
		t.Fatalf("computeDeploymentCreateHash default: %v", err)
	}
	if gotDefaultHash != wantDefaultHash {
		t.Fatalf("default namespace deployment hash diverged: got=%s want=%s", gotDefaultHash, wantDefaultHash)
	}
	gotTeamHash, err := computeDeploymentCreateHash("team-a", "web", 2, strategy, 10, "abc123")
	if err != nil {
		t.Fatalf("computeDeploymentCreateHash team-a: %v", err)
	}
	if gotTeamHash == gotDefaultHash {
		t.Fatal("non-default namespace deployment hash must differ from default namespace")
	}
}

func TestRBACRoleScopeIsolationEventsAndStreamPagination(t *testing.T) {
	pki := tlsx.GenerateTestPKI(t, []string{"m1"}, []string{"node-1"}, []string{"127.0.0.1"})
	srv, cpAddr := startRBACTestServer(t, pki, RBACConfig{
		Enabled:                true,
		BootstrapClusterAdmins: []string{"cluster-admin"},
	})

	adminCert, adminKey := tlsx.IssueTenantTestCert(t, pki, "cluster-admin", []string{"platform"}, []string{tlsx.RoleCLI})
	multiCert, multiKey := tlsx.IssueTenantTestCert(t, pki, "diana", []string{"multi-ac"}, []string{tlsx.RoleCLI})
	roleAdminACert, roleAdminAKey := tlsx.IssueTenantTestCert(t, pki, "role-admin-a", []string{"roles-a"}, []string{tlsx.RoleCLI})

	_, adminClient := dialMTLSClient(t, cpAddr, pki.CACertPath, adminCert, adminKey)
	_, multiClient := dialMTLSClient(t, cpAddr, pki.CACertPath, multiCert, multiKey)
	_, roleAdminAClient := dialMTLSClient(t, cpAddr, pki.CACertPath, roleAdminACert, roleAdminAKey)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	for _, ns := range []string{"team-a", "team-b", "team-c"} {
		if _, err := adminClient.CreateNamespace(ctx, &apiv1.CreateNamespaceReq{Name: ns}); err != nil {
			t.Fatalf("CreateNamespace(%s): %v", ns, err)
		}
	}

	// 准备跨作用域 Role/RoleBinding 与集群级 Role/RoleBinding。
	clusterRoleResp, err := adminClient.ApplyRole(ctx, &apiv1.ApplyRoleReq{
		Role: domain.RoleRecord{
			Name:          "global-auditor",
			IsClusterRole: true,
			Rules:         []domain.PolicyRule{{Resources: []string{domain.ResourceNodes}, Verbs: []string{domain.VerbGet}}},
		},
	})
	if err != nil {
		t.Fatalf("ApplyRole cluster: %v", err)
	}
	clusterBindingResp, err := adminClient.ApplyRoleBinding(ctx, &apiv1.ApplyRoleBindingReq{
		RoleBinding: domain.RoleBindingRecord{
			Name:             "global-auditor-rb",
			RoleRef:          clusterRoleResp.Role.ID,
			RoleIsCluster:    true,
			IsClusterBinding: true,
			Subjects:         []domain.SubjectRef{{Kind: domain.SubjectUser, Name: "auditor"}},
		},
	})
	if err != nil {
		t.Fatalf("ApplyRoleBinding cluster: %v", err)
	}
	teamBRoleResp, err := adminClient.ApplyRole(ctx, &apiv1.ApplyRoleReq{
		Role: domain.RoleRecord{
			Namespace: "team-b",
			Name:      "team-b-role",
			Rules:     []domain.PolicyRule{{Resources: []string{domain.ResourceContainers}, Verbs: []string{domain.VerbGet}}},
		},
	})
	if err != nil {
		t.Fatalf("ApplyRole team-b: %v", err)
	}
	teamBBindingResp, err := adminClient.ApplyRoleBinding(ctx, &apiv1.ApplyRoleBindingReq{
		RoleBinding: domain.RoleBindingRecord{
			Namespace: "team-b",
			Name:      "team-b-rb",
			RoleRef:   teamBRoleResp.Role.ID,
			Subjects:  []domain.SubjectRef{{Kind: domain.SubjectGroup, Name: "team-b"}},
		},
	})
	if err != nil {
		t.Fatalf("ApplyRoleBinding team-b: %v", err)
	}

	// 赋予 role-admin-a 仅在 team-a 内的 roles 与 rolebindings 全权限（无 *、无 team-b）。
	roleAdminARole, err := adminClient.ApplyRole(ctx, &apiv1.ApplyRoleReq{
		Role: domain.RoleRecord{
			Namespace: "team-a",
			Name:      "team-a-rbac-admin",
			Rules: []domain.PolicyRule{
				{Resources: []string{domain.ResourceRoles, domain.ResourceRoleBindings}, Verbs: []string{domain.VerbWildcard}},
			},
		},
	})
	if err != nil {
		t.Fatalf("ApplyRole team-a rbac admin: %v", err)
	}
	if _, err := adminClient.ApplyRoleBinding(ctx, &apiv1.ApplyRoleBindingReq{
		RoleBinding: domain.RoleBindingRecord{
			Namespace: "team-a",
			Name:      "team-a-rbac-admin-rb",
			RoleRef:   roleAdminARole.Role.ID,
			Subjects:  []domain.SubjectRef{{Kind: domain.SubjectGroup, Name: "roles-a"}},
		},
	}); err != nil {
		t.Fatalf("ApplyRoleBinding team-a rbac admin: %v", err)
	}

	// 赋予 diana（multi-ac）仅在 team-a 与 team-c 的 events list 权限（无 team-b、无 *）。
	for _, ns := range []string{"team-a", "team-c"} {
		evRole, err := adminClient.ApplyRole(ctx, &apiv1.ApplyRoleReq{
			Role: domain.RoleRecord{
				Namespace: ns,
				Name:      "ev-reader",
				Rules:     []domain.PolicyRule{{Resources: []string{domain.ResourceEvents}, Verbs: []string{domain.VerbList}}},
			},
		})
		if err != nil {
			t.Fatalf("ApplyRole ev-reader(%s): %v", ns, err)
		}
		if _, err := adminClient.ApplyRoleBinding(ctx, &apiv1.ApplyRoleBindingReq{
			RoleBinding: domain.RoleBindingRecord{
				Namespace: ns,
				Name:      "ev-reader-rb",
				RoleRef:   evRole.Role.ID,
				Subjects:  []domain.SubjectRef{{Kind: domain.SubjectGroup, Name: "multi-ac"}},
			},
		}); err != nil {
			t.Fatalf("ApplyRoleBinding ev-reader(%s): %v", ns, err)
		}
	}

	// I3.3：拥有命名空间级 list 权限且传 IncludeCluster=true 时，应静默剔除集群级与他租户角色/绑定，不报 PermissionDenied。
	for _, ns := range []string{"team-a", ""} {
		gotRoles, err := roleAdminAClient.ListRoles(ctx, &apiv1.ListRolesReq{Namespace: ns, IncludeCluster: true})
		if err != nil {
			t.Fatalf("role-admin-a ListRoles(ns=%q, include_cluster=true) failed: %v", ns, err)
		}
		if len(gotRoles.Roles) == 0 {
			t.Fatalf("role-admin-a ListRoles(ns=%q) expected team-a roles", ns)
		}
		for _, r := range gotRoles.Roles {
			if r.IsClusterRole || r.Namespace != "team-a" {
				t.Fatalf("role-admin-a ListRoles leaked role: %+v", r)
			}
		}
		gotRBs, err := roleAdminAClient.ListRoleBindings(ctx, &apiv1.ListRoleBindingsReq{Namespace: ns, IncludeCluster: true})
		if err != nil {
			t.Fatalf("role-admin-a ListRoleBindings(ns=%q, include_cluster=true) failed: %v", ns, err)
		}
		if len(gotRBs.RoleBindings) == 0 {
			t.Fatalf("role-admin-a ListRoleBindings(ns=%q) expected team-a bindings", ns)
		}
		for _, rb := range gotRBs.RoleBindings {
			if rb.IsClusterBinding || rb.Namespace != "team-a" {
				t.Fatalf("role-admin-a ListRoleBindings leaked binding: %+v", rb)
			}
		}
	}

	// I3.4：ApplyRole/ApplyRoleBinding 携带跨作用域已有 ID 及跨作用域 DeleteRole/DeleteRoleBinding 必须返回 PermissionDenied。
	_, err = roleAdminAClient.ApplyRole(ctx, &apiv1.ApplyRoleReq{
		Role: domain.RoleRecord{
			ID:        clusterRoleResp.Role.ID,
			Namespace: "team-a",
			Name:      "hijack-cluster",
			Rules:     []domain.PolicyRule{{Resources: []string{domain.ResourceContainers}, Verbs: []string{domain.VerbGet}}},
		},
	})
	assertGRPCCode(t, err, codes.PermissionDenied, "ApplyRole cross-scope cluster ID")
	_, err = roleAdminAClient.ApplyRole(ctx, &apiv1.ApplyRoleReq{
		Role: domain.RoleRecord{
			ID:        teamBRoleResp.Role.ID,
			Namespace: "team-a",
			Name:      "hijack-team-b",
			Rules:     []domain.PolicyRule{{Resources: []string{domain.ResourceContainers}, Verbs: []string{domain.VerbGet}}},
		},
	})
	assertGRPCCode(t, err, codes.PermissionDenied, "ApplyRole cross-scope team-b ID")
	_, err = roleAdminAClient.ApplyRoleBinding(ctx, &apiv1.ApplyRoleBindingReq{
		RoleBinding: domain.RoleBindingRecord{
			ID:        clusterBindingResp.RoleBinding.ID,
			Namespace: "team-a",
			Name:      "hijack-cluster-rb",
			RoleRef:   roleAdminARole.Role.ID,
			Subjects:  []domain.SubjectRef{{Kind: domain.SubjectUser, Name: "evil"}},
		},
	})
	assertGRPCCode(t, err, codes.PermissionDenied, "ApplyRoleBinding cross-scope cluster ID")
	_, err = roleAdminAClient.ApplyRoleBinding(ctx, &apiv1.ApplyRoleBindingReq{
		RoleBinding: domain.RoleBindingRecord{
			ID:        teamBBindingResp.RoleBinding.ID,
			Namespace: "team-a",
			Name:      "hijack-team-b-rb",
			RoleRef:   roleAdminARole.Role.ID,
			Subjects:  []domain.SubjectRef{{Kind: domain.SubjectUser, Name: "evil"}},
		},
	})
	assertGRPCCode(t, err, codes.PermissionDenied, "ApplyRoleBinding cross-scope team-b ID")

	// 零存在性预言机：在已获授权的 team-a 显式作用域查询/删除他人或集群 Role/RoleBinding 统一返回 NotFound，
	// 且与随机不存在 ID 的文案完全一致；而 team-b / IsClusterRole / IsClusterBinding 及写入劫持仍返回 PermissionDenied。
	_, missingRoleGetErr := roleAdminAClient.GetRole(ctx, &apiv1.GetRoleReq{ID: "nonexistent-role", Namespace: "team-a"})
	assertGRPCCode(t, missingRoleGetErr, codes.NotFound, "GetRole nonexistent via team-a")
	_, err = roleAdminAClient.GetRole(ctx, &apiv1.GetRoleReq{ID: teamBRoleResp.Role.ID, Namespace: "team-a"})
	assertGRPCCode(t, err, codes.NotFound, "GetRole team-b ID via team-a")
	if strings.ReplaceAll(err.Error(), teamBRoleResp.Role.ID, "nonexistent-role") != missingRoleGetErr.Error() {
		t.Fatalf("GetRole oracle leak: cross=%q missing=%q", err.Error(), missingRoleGetErr.Error())
	}
	_, err = roleAdminAClient.GetRole(ctx, &apiv1.GetRoleReq{ID: clusterRoleResp.Role.ID, Namespace: "team-a"})
	assertGRPCCode(t, err, codes.NotFound, "GetRole cluster ID via team-a")
	_, err = roleAdminAClient.GetRole(ctx, &apiv1.GetRoleReq{ID: teamBRoleResp.Role.ID, Namespace: "team-b"})
	assertGRPCCode(t, err, codes.PermissionDenied, "GetRole team-b")
	_, err = roleAdminAClient.GetRole(ctx, &apiv1.GetRoleReq{ID: clusterRoleResp.Role.ID, IsClusterRole: true})
	assertGRPCCode(t, err, codes.PermissionDenied, "GetRole cluster")

	_, missingRoleDelErr := roleAdminAClient.DeleteRole(ctx, &apiv1.DeleteRoleReq{ID: "nonexistent-role", Namespace: "team-a"})
	assertGRPCCode(t, missingRoleDelErr, codes.NotFound, "DeleteRole nonexistent via team-a")
	_, err = roleAdminAClient.DeleteRole(ctx, &apiv1.DeleteRoleReq{ID: teamBRoleResp.Role.ID, Namespace: "team-a"})
	assertGRPCCode(t, err, codes.NotFound, "DeleteRole team-b ID via team-a")
	if strings.ReplaceAll(err.Error(), teamBRoleResp.Role.ID, "nonexistent-role") != missingRoleDelErr.Error() {
		t.Fatalf("DeleteRole oracle leak: cross=%q missing=%q", err.Error(), missingRoleDelErr.Error())
	}
	_, err = roleAdminAClient.DeleteRole(ctx, &apiv1.DeleteRoleReq{ID: teamBRoleResp.Role.ID, Namespace: "team-b"})
	assertGRPCCode(t, err, codes.PermissionDenied, "DeleteRole team-b")
	_, err = roleAdminAClient.DeleteRole(ctx, &apiv1.DeleteRoleReq{ID: clusterRoleResp.Role.ID, IsClusterRole: true})
	assertGRPCCode(t, err, codes.PermissionDenied, "DeleteRole cluster")

	_, missingRBGetErr := roleAdminAClient.GetRoleBinding(ctx, &apiv1.GetRoleBindingReq{ID: "nonexistent-rb", Namespace: "team-a"})
	assertGRPCCode(t, missingRBGetErr, codes.NotFound, "GetRoleBinding nonexistent via team-a")
	_, err = roleAdminAClient.GetRoleBinding(ctx, &apiv1.GetRoleBindingReq{ID: teamBBindingResp.RoleBinding.ID, Namespace: "team-a"})
	assertGRPCCode(t, err, codes.NotFound, "GetRoleBinding team-b ID via team-a")
	if strings.ReplaceAll(err.Error(), teamBBindingResp.RoleBinding.ID, "nonexistent-rb") != missingRBGetErr.Error() {
		t.Fatalf("GetRoleBinding oracle leak: cross=%q missing=%q", err.Error(), missingRBGetErr.Error())
	}
	_, err = roleAdminAClient.GetRoleBinding(ctx, &apiv1.GetRoleBindingReq{ID: clusterBindingResp.RoleBinding.ID, Namespace: "team-a"})
	assertGRPCCode(t, err, codes.NotFound, "GetRoleBinding cluster ID via team-a")
	_, err = roleAdminAClient.GetRoleBinding(ctx, &apiv1.GetRoleBindingReq{ID: teamBBindingResp.RoleBinding.ID, Namespace: "team-b"})
	assertGRPCCode(t, err, codes.PermissionDenied, "GetRoleBinding team-b")
	_, err = roleAdminAClient.GetRoleBinding(ctx, &apiv1.GetRoleBindingReq{ID: clusterBindingResp.RoleBinding.ID, IsClusterBinding: true})
	assertGRPCCode(t, err, codes.PermissionDenied, "GetRoleBinding cluster")

	_, missingRBDelErr := roleAdminAClient.DeleteRoleBinding(ctx, &apiv1.DeleteRoleBindingReq{ID: "nonexistent-rb", Namespace: "team-a"})
	assertGRPCCode(t, missingRBDelErr, codes.NotFound, "DeleteRoleBinding nonexistent via team-a")
	_, err = roleAdminAClient.DeleteRoleBinding(ctx, &apiv1.DeleteRoleBindingReq{ID: teamBBindingResp.RoleBinding.ID, Namespace: "team-a"})
	assertGRPCCode(t, err, codes.NotFound, "DeleteRoleBinding team-b ID via team-a")
	if strings.ReplaceAll(err.Error(), teamBBindingResp.RoleBinding.ID, "nonexistent-rb") != missingRBDelErr.Error() {
		t.Fatalf("DeleteRoleBinding oracle leak: cross=%q missing=%q", err.Error(), missingRBDelErr.Error())
	}
	_, err = roleAdminAClient.DeleteRoleBinding(ctx, &apiv1.DeleteRoleBindingReq{ID: teamBBindingResp.RoleBinding.ID, Namespace: "team-b"})
	assertGRPCCode(t, err, codes.PermissionDenied, "DeleteRoleBinding team-b")
	_, err = roleAdminAClient.DeleteRoleBinding(ctx, &apiv1.DeleteRoleBindingReq{ID: clusterBindingResp.RoleBinding.ID, IsClusterBinding: true})
	assertGRPCCode(t, err, codes.PermissionDenied, "DeleteRoleBinding cluster")

	// I2 复核：ApplyRole 释放 rbacMu 后仍正确记录了集群作用域 RBACDenied 审计事件。
	roleDeniedEvs, err := adminClient.ListEvents(ctx, &apiv1.ListEventsReq{Reason: "RBACDenied", ResourceKind: domain.ResourceRoles})
	if err != nil || len(roleDeniedEvs.Events) == 0 {
		t.Fatalf("expected RBACDenied event for cross-scope ApplyRole/DeleteRole, got resp=%v err=%v", roleDeniedEvs, err)
	}
	for _, ev := range roleDeniedEvs.Events {
		if ev.Namespace != "" {
			t.Fatalf("expected cluster-scoped RBACDenied event, got namespace=%q", ev.Namespace)
		}
	}

	// I3.1 & I3.2：构造跨租户与空命名空间集群事件，验证多命名空间 ListEvents / StreamEvents(Limit) 与 SinceSeq 跳过推进。
	baseEv, err := srv.store.AppendEvent(domain.EventRecord{
		Type:         domain.EventNormal,
		Reason:       "Marker",
		ResourceKind: "Cluster",
		ResourceID:   "base",
		Namespace:    "",
		Message:      "cursor baseline",
	})
	if err != nil {
		t.Fatalf("AppendEvent baseline: %v", err)
	}
	appendEv := func(ns, id string) domain.EventRecord {
		t.Helper()
		ev, appendErr := srv.store.AppendEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "TenantProbe",
			ResourceKind: "Container",
			ResourceID:   id,
			Namespace:    ns,
			Message:      id,
		})
		if appendErr != nil {
			t.Fatalf("AppendEvent(%s/%s): %v", ns, id, appendErr)
		}
		return ev
	}
	// 先写入 team-b 与集群事件（排在游标最前），再写入 team-a、team-c、team-b、空命名空间、team-c。
	appendEv("team-b", "b-1")
	appendEv("", "cluster-1")
	evA1 := appendEv("team-a", "a-1")
	evC1 := appendEv("team-c", "c-1")
	appendEv("team-b", "b-2")
	appendEv("", "cluster-2")
	evC2 := appendEv("team-c", "c-2")

	// I3.2：多授权命名空间租户 ListEvents(ns="", Limit=2) 仅返回最新的 2 条 {team-a, team-c} 事件（c-1, c-2）。
	multiList, err := multiClient.ListEvents(ctx, &apiv1.ListEventsReq{Reason: "TenantProbe", Limit: 2})
	if err != nil {
		t.Fatalf("diana ListEvents failed: %v", err)
	}
	if len(multiList.Events) != 2 || multiList.Events[0].ResourceID != evC1.ResourceID || multiList.Events[1].ResourceID != evC2.ResourceID {
		t.Fatalf("diana ListEvents(limit=2) expected [c-1 c-2], got %+v", multiList.Events)
	}

	// I3.2：StreamEvents(SinceSeq=0, Limit=2) 初始尾部窗口同样严格裁剪为 [c-1, c-2]。
	tailCtx, tailCancel := context.WithCancel(ctx)
	tailStream, err := multiClient.StreamEvents(tailCtx, &apiv1.ListEventsReq{Reason: "TenantProbe", Limit: 2})
	if err != nil {
		tailCancel()
		t.Fatalf("diana StreamEvents(limit=2): %v", err)
	}
	var tailIDs []string
	for i := 0; i < 2; i++ {
		ev, recvErr := tailStream.Recv()
		if recvErr != nil {
			tailCancel()
			t.Fatalf("diana StreamEvents(limit=2) recv[%d]: %v", i, recvErr)
		}
		tailIDs = append(tailIDs, ev.ResourceID)
	}
	tailCancel()
	if tailIDs[0] != evC1.ResourceID || tailIDs[1] != evC2.ResourceID {
		t.Fatalf("diana StreamEvents(limit=2) expected [c-1 c-2], got %v", tailIDs)
	}

	// I3.1：StreamEvents(SinceSeq=baseEv.Seq) 跳过前导 team-b 与集群事件，无重复精确回放 [a-1, c-1, c-2] 并继续接收实时增量。
	sinceCtx, sinceCancel := context.WithCancel(ctx)
	sinceStream, err := multiClient.StreamEvents(sinceCtx, &apiv1.ListEventsReq{Reason: "TenantProbe", SinceSeq: baseEv.Seq})
	if err != nil {
		sinceCancel()
		t.Fatalf("diana StreamEvents(since_seq): %v", err)
	}
	var replayedIDs []string
	for i := 0; i < 3; i++ {
		ev, recvErr := sinceStream.Recv()
		if recvErr != nil {
			sinceCancel()
			t.Fatalf("diana StreamEvents(since_seq) recv[%d]: %v", i, recvErr)
		}
		replayedIDs = append(replayedIDs, ev.ResourceID)
	}
	if replayedIDs[0] != evA1.ResourceID || replayedIDs[1] != evC1.ResourceID || replayedIDs[2] != evC2.ResourceID {
		sinceCancel()
		t.Fatalf("diana StreamEvents(since_seq) expected [a-1 c-1 c-2], got %v", replayedIDs)
	}
	// 追加 team-b 与 team-a 实时事件，确认只收到 team-a 且无旧事件重复。
	appendEv("team-b", "b-live")
	appendEv("", "cluster-live")
	evALive := appendEv("team-a", "a-live")
	liveEv, err := sinceStream.Recv()
	sinceCancel()
	if err != nil || liveEv.ResourceID != evALive.ResourceID {
		t.Fatalf("diana StreamEvents live expected a-live, got ev=%v err=%v", liveEv, err)
	}
}
