package controlplane

import (
	"context"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"github.com/zixiliuyue/container-provisioner/internal/store"
	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func newServiceTestServer(t *testing.T) *Server {
	t.Helper()
	srv, err := New(Config{
		DataDir:           t.TempDir(),
		Strategy:          domain.StrategyBinPack,
		HeartbeatInterval: time.Second,
		LeaseTTL:          10 * time.Second,
		ReconcileInterval: time.Hour,
	})
	if err != nil {
		t.Fatalf("New controlplane failed: %v", err)
	}
	t.Cleanup(srv.Stop)
	return srv
}

func registerServiceTestNode(t *testing.T, srv *Server, nodeID, addr string) {
	t.Helper()
	if _, err := srv.RegisterNode(context.Background(), &apiv1.RegisterNodeReq{
		NodeID:         nodeID,
		Address:        addr,
		Capacity:       domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4096},
		PortRangeStart: 30000,
		PortRangeEnd:   30100,
	}); err != nil {
		t.Fatalf("RegisterNode(%s) failed: %v", nodeID, err)
	}
}

func TestServiceCRUDIdempotencyAndReservedPrefix(t *testing.T) {
	ctx := context.Background()
	srv := newServiceTestServer(t)
	registerServiceTestNode(t, srv, "n1", "127.0.0.1:18081")

	// 四类创建接口均必须拒绝保留前缀 "svc:"（以及既有的 "dep:" / "ns:"）。
	for _, pfx := range []string{"svc:bad", "dep:bad", "ns:bad"} {
		_, err := srv.CreateContainer(ctx, &apiv1.CreateContainerReq{
			IdempotencyKey: pfx,
			Name:           "c-pfx",
			Spec: domain.ContainerSpec{
				Image:     "app:v1",
				Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 32},
			},
		})
		assertGRPCCode(t, err, codes.InvalidArgument, "CreateContainer "+pfx)

		_, err = srv.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
			IdempotencyKey: pfx,
			Name:           "d-pfx",
			Replicas:       1,
			Strategy:       domain.DeploymentStrategy{Type: domain.StrategyRollingUpdate},
			Template: domain.ContainerSpec{
				Image:     "app:v1",
				Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 32},
			},
		})
		assertGRPCCode(t, err, codes.InvalidArgument, "CreateDeployment "+pfx)

		_, err = srv.CreateNamespace(ctx, &apiv1.CreateNamespaceReq{
			IdempotencyKey: pfx,
			Name:           "ns-pfx",
		})
		assertGRPCCode(t, err, codes.InvalidArgument, "CreateNamespace "+pfx)

		_, err = srv.CreateService(ctx, &apiv1.CreateServiceReq{
			IdempotencyKey: pfx,
			Name:           "s-pfx",
			Ports:          []domain.ServicePort{{Port: 80}},
		})
		assertGRPCCode(t, err, codes.InvalidArgument, "CreateService "+pfx)
	}

	// 非法端口必须在 store 前 fail-fast 返回 InvalidArgument。
	_, err := srv.CreateService(ctx, &apiv1.CreateServiceReq{
		Name:  "bad-port",
		Ports: []domain.ServicePort{{Port: 0}},
	})
	assertGRPCCode(t, err, codes.InvalidArgument, "CreateService invalid port")

	// 首次创建自动分配 ClusterIP 并补全默认值。
	createReq := &apiv1.CreateServiceReq{
		IdempotencyKey: "k-web-1",
		Name:           "web",
		Ports:          []domain.ServicePort{{Name: "http", Port: 80, TargetPort: 8080}},
		Selector:       map[string]string{"app": "web"},
	}
	cResp, err := srv.CreateService(ctx, createReq)
	if err != nil {
		t.Fatalf("CreateService failed: %v", err)
	}
	if cResp.Replayed {
		t.Fatalf("expected Replayed=false on first create")
	}
	svc := cResp.Service
	if svc.ClusterIP == "" || svc.ClusterIP == domain.ClusterIPNone {
		t.Fatalf("expected allocated ClusterIP, got %q", svc.ClusterIP)
	}
	if svc.SessionAffinity != domain.SessionAffinityNone || svc.Ports[0].Protocol != "tcp" {
		t.Fatalf("expected normalized defaults, got %+v", svc)
	}

	// 同键同参重放返回 Replayed=true（即使 Selector 为等价顺序或默认字段省略）。
	replayResp, err := srv.CreateService(ctx, &apiv1.CreateServiceReq{
		IdempotencyKey:  "k-web-1",
		Name:            "web",
		Ports:           []domain.ServicePort{{Name: "http", Protocol: "TCP", Port: 80, TargetPort: 8080}},
		Selector:        map[string]string{"app": "web"},
		SessionAffinity: domain.SessionAffinityNone,
	})
	if err != nil {
		t.Fatalf("CreateService replay failed: %v", err)
	}
	if !replayResp.Replayed || replayResp.Service.ID != svc.ID || replayResp.Service.ClusterIP != svc.ClusterIP {
		t.Fatalf("unexpected replay resp: %+v", replayResp)
	}

	// 同键异参返回 AlreadyExists。
	_, err = srv.CreateService(ctx, &apiv1.CreateServiceReq{
		IdempotencyKey: "k-web-1",
		Name:           "web",
		Ports:          []domain.ServicePort{{Name: "http", Port: 81, TargetPort: 8080}},
		Selector:       map[string]string{"app": "web"},
	})
	assertGRPCCode(t, err, codes.AlreadyExists, "CreateService idempotency conflict")

	// 显式 ClusterIP 冲突返回 AlreadyExists，越界返回 FailedPrecondition。
	_, err = srv.CreateService(ctx, &apiv1.CreateServiceReq{
		Name:      "dup-ip",
		ClusterIP: svc.ClusterIP,
		Ports:     []domain.ServicePort{{Port: 80}},
	})
	assertGRPCCode(t, err, codes.AlreadyExists, "CreateService duplicate ClusterIP")

	_, err = srv.CreateService(ctx, &apiv1.CreateServiceReq{
		Name:      "oob-ip",
		ClusterIP: "192.168.1.10",
		Ports:     []domain.ServicePort{{Port: 80}},
	})
	assertGRPCCode(t, err, codes.FailedPrecondition, "CreateService out-of-range ClusterIP")

	// Headless Service 合法创建且不占用 ClusterIP。
	hlResp, err := srv.CreateService(ctx, &apiv1.CreateServiceReq{
		Name:      "db-headless",
		ClusterIP: domain.ClusterIPNone,
		Ports:     []domain.ServicePort{{Port: 5432}},
	})
	if err != nil {
		t.Fatalf("CreateService headless failed: %v", err)
	}
	if hlResp.Service.ClusterIP != domain.ClusterIPNone {
		t.Fatalf("expected ClusterIP=None, got %q", hlResp.Service.ClusterIP)
	}

	// 尚未对账生成 Endpoints 前，GetEndpoints 返回空切片记录。
	epResp, err := srv.GetEndpoints(ctx, &apiv1.GetEndpointsReq{ServiceID: svc.ID})
	if err != nil {
		t.Fatalf("GetEndpoints empty failed: %v", err)
	}
	if epResp.Endpoints.ServiceID != svc.ID || len(epResp.Endpoints.ReadyAddresses) != 0 || len(epResp.Endpoints.NotReadyAddresses) != 0 {
		t.Fatalf("unexpected empty endpoints: %+v", epResp.Endpoints)
	}

	// GetService / ListServices / SnapshotServices 验证。
	gotResp, err := srv.GetService(ctx, &apiv1.GetServiceReq{ID: "web"})
	if err != nil || gotResp.Service.ID != svc.ID {
		t.Fatalf("GetService by name failed: resp=%+v err=%v", gotResp, err)
	}
	listResp, err := srv.ListServices(ctx, &apiv1.ListServicesReq{})
	if err != nil || len(listResp.Services) != 2 {
		t.Fatalf("ListServices expected 2, got resp=%+v err=%v", listResp, err)
	}
	if len(srv.SnapshotServices()) != 2 {
		t.Fatalf("SnapshotServices expected 2, got %d", len(srv.SnapshotServices()))
	}

	// UpdateService CAS 冲突返回 Aborted，正确版本可更新 Ports/Selector/SessionAffinity。
	_, err = srv.UpdateService(ctx, &apiv1.UpdateServiceReq{
		ID:              svc.ID,
		SessionAffinity: domain.SessionAffinityClientIP,
		ExpectedVersion: svc.Version + 99,
	})
	assertGRPCCode(t, err, codes.Aborted, "UpdateService version conflict")

	updResp, err := srv.UpdateService(ctx, &apiv1.UpdateServiceReq{
		ID:              svc.ID,
		SessionAffinity: domain.SessionAffinityClientIP,
		ExpectedVersion: svc.Version,
	})
	if err != nil {
		t.Fatalf("UpdateService failed: %v", err)
	}
	if updResp.Service.SessionAffinity != domain.SessionAffinityClientIP || updResp.Service.Version != svc.Version+1 {
		t.Fatalf("unexpected updated service: %+v", updResp.Service)
	}
	// 非法 SessionAffinity 返回 InvalidArgument。
	_, err = srv.UpdateService(ctx, &apiv1.UpdateServiceReq{
		ID:              svc.ID,
		SessionAffinity: "Bogus",
	})
	assertGRPCCode(t, err, codes.InvalidArgument, "UpdateService invalid session_affinity")

	// DeleteService 标记 Deleting 后再对账物理移除，并墓碑化幂等键。
	delResp, err := srv.DeleteService(ctx, &apiv1.DeleteServiceReq{ID: svc.ID})
	if err != nil || !delResp.Service.Deleting {
		t.Fatalf("DeleteService failed: resp=%+v err=%v", delResp, err)
	}
	// 幂等重复删除保持成功。
	if _, err := srv.DeleteService(ctx, &apiv1.DeleteServiceReq{ID: svc.ID}); err != nil {
		t.Fatalf("idempotent DeleteService failed: %v", err)
	}
	srv.reconcileOnce()
	_, err = srv.GetService(ctx, &apiv1.GetServiceReq{ID: svc.ID})
	assertGRPCCode(t, err, codes.NotFound, "GetService after finalize delete")

	_, err = srv.CreateService(ctx, createReq)
	assertGRPCCode(t, err, codes.FailedPrecondition, "CreateService idempotency tombstone after delete")
}

func TestEndpointsReadinessRemovalAndMultiPortResolution(t *testing.T) {
	ctx := context.Background()
	srv := newServiceTestServer(t)
	registerServiceTestNode(t, srv, "n1", "10.0.0.11:9001")

	// 带空 Selector 的 Service 绝不能自动匹配全部容器。
	emptySvc, err := srv.CreateService(ctx, &apiv1.CreateServiceReq{
		Name:  "manual-svc",
		Ports: []domain.ServicePort{{Port: 80, TargetPort: 8080}},
	})
	if err != nil {
		t.Fatalf("CreateService empty selector failed: %v", err)
	}

	// 多端口 Service 验证每个 TargetPort 分别解析对应 HostPort。
	multiSvc, err := srv.CreateService(ctx, &apiv1.CreateServiceReq{
		Name: "api-svc",
		Ports: []domain.ServicePort{
			{Name: "http", Port: 80, TargetPort: 8080, Protocol: "tcp"},
			{Name: "metrics", Port: 9090, TargetPort: 9091, Protocol: "tcp"},
		},
		Selector: map[string]string{"app": "api"},
	})
	if err != nil {
		t.Fatalf("CreateService multi-port failed: %v", err)
	}

	cResp, err := srv.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "api-1",
		Spec: domain.ContainerSpec{
			Image:     "api:v1",
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 32},
			Labels:    map[string]string{"app": "api"},
			Ports: []domain.PortMapping{
				{ContainerPort: 8080, HostPort: 30080, Protocol: "tcp"},
				{ContainerPort: 9091, HostPort: 30091, Protocol: "tcp"},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer failed: %v", err)
	}
	c1 := cResp.Container

	// 上报 Running + Ready + IPAddress -> 两个端口均应进入 ReadyAddresses。
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "n1",
		Containers: []apiv1.ContainerStatusReport{{
			ContainerID: c1.ID,
			Epoch:       c1.PlacementEpoch,
			ActualState: domain.ActualRunning,
			IPAddress:   "10.244.1.5",
			Ready:       true,
			AssignedPorts: []domain.PortMapping{
				{ContainerPort: 8080, HostPort: 30080, Protocol: "tcp"},
				{ContainerPort: 9091, HostPort: 30091, Protocol: "tcp"},
			},
		}},
	}); err != nil {
		t.Fatalf("Heartbeat ready failed: %v", err)
	}
	srv.reconcileOnce()

	emptyEp, err := srv.GetEndpoints(ctx, &apiv1.GetEndpointsReq{ServiceID: emptySvc.Service.ID})
	if err != nil {
		t.Fatalf("GetEndpoints empty selector failed: %v", err)
	}
	if len(emptyEp.Endpoints.ReadyAddresses) != 0 || len(emptyEp.Endpoints.NotReadyAddresses) != 0 {
		t.Fatalf("empty selector must match zero containers, got %+v", emptyEp.Endpoints)
	}

	ep1, err := srv.GetEndpoints(ctx, &apiv1.GetEndpointsReq{ServiceID: multiSvc.Service.ID})
	if err != nil {
		t.Fatalf("GetEndpoints api-svc failed: %v", err)
	}
	if len(ep1.Endpoints.ReadyAddresses) != 2 || len(ep1.Endpoints.NotReadyAddresses) != 0 {
		t.Fatalf("expected 2 ready multi-port addresses, got %+v", ep1.Endpoints)
	}
	if ep1.Endpoints.ReadyAddresses[0].TargetPort != 8080 || ep1.Endpoints.ReadyAddresses[0].HostPort != 30080 ||
		ep1.Endpoints.ReadyAddresses[0].PodIP != "10.244.1.5" || ep1.Endpoints.ReadyAddresses[0].HostIP != "10.0.0.11" {
		t.Fatalf("unexpected first endpoint address: %+v", ep1.Endpoints.ReadyAddresses[0])
	}
	if ep1.Endpoints.ReadyAddresses[1].TargetPort != 9091 || ep1.Endpoints.ReadyAddresses[1].HostPort != 30091 {
		t.Fatalf("unexpected second endpoint address: %+v", ep1.Endpoints.ReadyAddresses[1])
	}
	if len(srv.SnapshotEndpoints()) < 1 {
		t.Fatalf("expected SnapshotEndpoints non-empty")
	}

	// 稳态重复对账不得无谓递增 Endpoints.Version。
	v1 := ep1.Endpoints.Version
	srv.reconcileOnce()
	epNoChange, err := srv.GetEndpoints(ctx, &apiv1.GetEndpointsReq{ServiceID: multiSvc.Service.ID})
	if err != nil || epNoChange.Endpoints.Version != v1 {
		t.Fatalf("steady-state reconcile must not bump Endpoints version: want %d got %d err=%v", v1, epNoChange.Endpoints.Version, err)
	}

	// Review Focus #3a：Ready=true -> false 必须立即从 ReadyAddresses 移入 NotReadyAddresses。
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "n1",
		Containers: []apiv1.ContainerStatusReport{{
			ContainerID: c1.ID,
			Epoch:       c1.PlacementEpoch,
			ActualState: domain.ActualRunning,
			IPAddress:   "10.244.1.5",
			Ready:       false,
			AssignedPorts: []domain.PortMapping{
				{ContainerPort: 8080, HostPort: 30080, Protocol: "tcp"},
				{ContainerPort: 9091, HostPort: 30091, Protocol: "tcp"},
			},
		}},
	}); err != nil {
		t.Fatalf("Heartbeat unready failed: %v", err)
	}
	srv.reconcileOnce()
	epUnready, err := srv.GetEndpoints(ctx, &apiv1.GetEndpointsReq{ServiceID: multiSvc.Service.ID})
	if err != nil {
		t.Fatalf("GetEndpoints unready failed: %v", err)
	}
	if len(epUnready.Endpoints.ReadyAddresses) != 0 || len(epUnready.Endpoints.NotReadyAddresses) != 2 {
		t.Fatalf("unready container must move to NotReadyAddresses, got %+v", epUnready.Endpoints)
	}

	// 恢复 Ready 后，测试 Review Focus #3b：DeleteContainer 置 DesiredDeleted 后（即便仍处于 Running/Stopping 未终结）必须立即摘流。
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "n1",
		Containers: []apiv1.ContainerStatusReport{{
			ContainerID: c1.ID,
			Epoch:       c1.PlacementEpoch,
			ActualState: domain.ActualRunning,
			IPAddress:   "10.244.1.5",
			Ready:       true,
			AssignedPorts: []domain.PortMapping{
				{ContainerPort: 8080, HostPort: 30080, Protocol: "tcp"},
				{ContainerPort: 9091, HostPort: 30091, Protocol: "tcp"},
			},
		}},
	}); err != nil {
		t.Fatalf("Heartbeat re-ready failed: %v", err)
	}
	srv.reconcileOnce()
	if _, err := srv.DeleteContainer(ctx, &apiv1.DeleteContainerReq{ID: c1.ID}); err != nil {
		t.Fatalf("DeleteContainer failed: %v", err)
	}
	srv.reconcileOnce()
	epDeleting, err := srv.GetEndpoints(ctx, &apiv1.GetEndpointsReq{ServiceID: multiSvc.Service.ID})
	if err != nil {
		t.Fatalf("GetEndpoints after DeleteContainer failed: %v", err)
	}
	if len(epDeleting.Endpoints.ReadyAddresses) != 0 || len(epDeleting.Endpoints.NotReadyAddresses) != 2 {
		t.Fatalf("DesiredDeleted container must be removed from ReadyAddresses immediately, got %+v", epDeleting.Endpoints)
	}

	// Review Focus #3c：RollingUpdate 淘汰旧副本时（旧副本被标记 DesiredDeleted），同一轮对账必须立即将其从 ReadyAddresses 摘除。
	rollSvc, err := srv.CreateService(ctx, &apiv1.CreateServiceReq{
		Name:     "roll-svc",
		Ports:    []domain.ServicePort{{Port: 80, TargetPort: 8080}},
		Selector: map[string]string{"app": "roll"},
	})
	if err != nil {
		t.Fatalf("CreateService roll-svc failed: %v", err)
	}
	maxSurge := int32(1)
	maxUnavailable := int32(0)
	depResp, err := srv.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		Name:     "roll-dep",
		Replicas: 1,
		Strategy: domain.DeploymentStrategy{
			Type: domain.StrategyRollingUpdate,
			RollingUpdate: &domain.RollingUpdateStrategy{
				MaxSurge:       &maxSurge,
				MaxUnavailable: &maxUnavailable,
			},
		},
		Template: domain.ContainerSpec{
			Image:     "roll:v1",
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 32},
			Labels:    map[string]string{"app": "roll"},
			Ports:     []domain.PortMapping{{ContainerPort: 8080, HostPort: 0, Protocol: "tcp"}},
		},
	})
	if err != nil {
		t.Fatalf("CreateDeployment failed: %v", err)
	}
	srv.reconcileOnce()
	v1Ctrs := srv.store.ListContainers(store.ContainerFilter{DeploymentID: depResp.Deployment.ID})
	if len(v1Ctrs) != 1 {
		t.Fatalf("expected 1 v1 container, got %d", len(v1Ctrs))
	}
	oldC := v1Ctrs[0]
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "n1",
		Containers: []apiv1.ContainerStatusReport{{
			ContainerID:   oldC.ID,
			Epoch:         oldC.PlacementEpoch,
			ActualState:   domain.ActualRunning,
			IPAddress:     "10.244.1.20",
			Ready:         true,
			AssignedPorts: []domain.PortMapping{{ContainerPort: 8080, HostPort: 30010, Protocol: "tcp"}},
		}},
	}); err != nil {
		t.Fatalf("Heartbeat oldC ready failed: %v", err)
	}
	srv.reconcileOnce()

	// 触发滚动更新到 v2。
	if _, err := srv.UpdateDeployment(ctx, &apiv1.UpdateDeploymentReq{
		ID: depResp.Deployment.ID,
		Template: domain.ContainerSpec{
			Image:     "roll:v2",
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 32},
			Labels:    map[string]string{"app": "roll"},
			Ports:     []domain.PortMapping{{ContainerPort: 8080, HostPort: 0, Protocol: "tcp"}},
		},
	}); err != nil {
		t.Fatalf("UpdateDeployment failed: %v", err)
	}
	srv.reconcileOnce()

	var newC domain.ContainerRecord
	for _, c := range srv.store.ListContainers(store.ContainerFilter{DeploymentID: depResp.Deployment.ID}) {
		if c.ID != oldC.ID {
			newC = c
		}
	}
	if newC.ID == "" {
		t.Fatalf("expected surge v2 container created")
	}
	// 上报新副本就绪，随后对账应同时把 oldC 置 DesiredDeleted 并立即移出 ReadyAddresses。
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "n1",
		Containers: []apiv1.ContainerStatusReport{
			{
				ContainerID:   oldC.ID,
				Epoch:         oldC.PlacementEpoch,
				ActualState:   domain.ActualRunning,
				IPAddress:     "10.244.1.20",
				Ready:         true,
				AssignedPorts: []domain.PortMapping{{ContainerPort: 8080, HostPort: 30010, Protocol: "tcp"}},
			},
			{
				ContainerID:   newC.ID,
				Epoch:         newC.PlacementEpoch,
				ActualState:   domain.ActualRunning,
				IPAddress:     "10.244.1.21",
				Ready:         true,
				AssignedPorts: []domain.PortMapping{{ContainerPort: 8080, HostPort: 30011, Protocol: "tcp"}},
			},
		},
	}); err != nil {
		t.Fatalf("Heartbeat v1+v2 ready failed: %v", err)
	}
	srv.reconcileOnce()

	rollEp, err := srv.GetEndpoints(ctx, &apiv1.GetEndpointsReq{ServiceID: rollSvc.Service.ID})
	if err != nil {
		t.Fatalf("GetEndpoints roll-svc failed: %v", err)
	}
	if len(rollEp.Endpoints.ReadyAddresses) != 1 || rollEp.Endpoints.ReadyAddresses[0].ContainerID != newC.ID {
		t.Fatalf("expected only newC in ReadyAddresses after RollingUpdate termination, got %+v", rollEp.Endpoints)
	}
	if len(rollEp.Endpoints.NotReadyAddresses) != 1 || rollEp.Endpoints.NotReadyAddresses[0].ContainerID != oldC.ID {
		t.Fatalf("expected terminating oldC in NotReadyAddresses, got %+v", rollEp.Endpoints)
	}

	// DeleteService 时必须先清空 Endpoints，再移除 Service。
	if _, err := srv.DeleteService(ctx, &apiv1.DeleteServiceReq{ID: rollSvc.Service.ID}); err != nil {
		t.Fatalf("DeleteService roll-svc failed: %v", err)
	}
	srv.reconcileOnce()
	if _, err := srv.store.GetEndpoints(rollSvc.Service.ID); err == nil {
		t.Fatalf("expected endpoints removed after DeleteService finalize")
	}
}

func TestContainerIPAddressLifecycleAndAssignmentNamespace(t *testing.T) {
	ctx := context.Background()
	srv := newServiceTestServer(t)

	dispatched := make(chan *apiv1.DispatchReq, 4)
	agentLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen agent: %v", err)
	}
	gs := apiv1.NewServer()
	apiv1.RegisterNodeAgentServiceServer(gs, &dispatchRecorderAgent{dispatched: dispatched})
	go func() { _ = gs.Serve(agentLis) }()
	t.Cleanup(func() {
		gs.Stop()
		_ = agentLis.Close()
	})

	registerServiceTestNode(t, srv, "n1", agentLis.Addr().String())
	if _, err := srv.CreateNamespace(ctx, &apiv1.CreateNamespaceReq{Name: "team-a"}); err != nil {
		t.Fatalf("CreateNamespace failed: %v", err)
	}

	// 验证 CreateContainer dispatchAsync 与 Heartbeat DesiredAssignments 均透传 Namespace。
	cResp, err := srv.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Namespace: "team-a",
		Name:      "app-ip",
		Spec: domain.ContainerSpec{
			Image:     "app:v1",
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 32},
			Ports:     []domain.PortMapping{{ContainerPort: 8080, HostPort: 0, Protocol: "tcp"}},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer failed: %v", err)
	}
	c := cResp.Container

	select {
	case req := <-dispatched:
		if req.Assignment.Namespace != "team-a" {
			t.Fatalf("expected dispatchAsync Namespace=team-a, got %q", req.Assignment.Namespace)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for dispatchAsync")
	}

	hbResp, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: "n1"})
	if err != nil {
		t.Fatalf("Heartbeat failed: %v", err)
	}
	if len(hbResp.DesiredAssignments) != 1 || hbResp.DesiredAssignments[0].Namespace != "team-a" {
		t.Fatalf("expected Heartbeat DesiredAssignments Namespace=team-a, got %+v", hbResp.DesiredAssignments)
	}

	// Starting / Running 上报带空白 IPAddress 应去空白并持久化。
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "n1",
		Containers: []apiv1.ContainerStatusReport{{
			ContainerID: c.ID,
			Epoch:       c.PlacementEpoch,
			ActualState: domain.ActualStarting,
			IPAddress:   "  10.244.1.9  ",
		}},
	}); err != nil {
		t.Fatalf("Heartbeat Starting failed: %v", err)
	}
	got, _ := srv.store.GetContainer(c.ID)
	if got.IPAddress != "10.244.1.9" {
		t.Fatalf("expected trimmed IPAddress on Starting, got %q", got.IPAddress)
	}

	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "n1",
		Containers: []apiv1.ContainerStatusReport{{
			ContainerID: c.ID,
			Epoch:       c.PlacementEpoch,
			ActualState: domain.ActualRunning,
			IPAddress:   "10.244.1.10",
			Ready:       true,
		}},
	}); err != nil {
		t.Fatalf("Heartbeat Running failed: %v", err)
	}
	got, _ = srv.store.GetContainer(c.ID)
	if got.IPAddress != "10.244.1.10" {
		t.Fatalf("expected updated IPAddress on Running, got %q", got.IPAddress)
	}

	// Stopping / Stopped / Failed 上报必须立即清空 IPAddress。
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "n1",
		Containers: []apiv1.ContainerStatusReport{{
			ContainerID: c.ID,
			Epoch:       c.PlacementEpoch,
			ActualState: domain.ActualStopping,
			IPAddress:   "10.244.1.10",
		}},
	}); err != nil {
		t.Fatalf("Heartbeat Stopping failed: %v", err)
	}
	got, _ = srv.store.GetContainer(c.ID)
	if got.IPAddress != "" {
		t.Fatalf("expected IPAddress cleared on Stopping, got %q", got.IPAddress)
	}

	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "n1",
		Containers: []apiv1.ContainerStatusReport{{
			ContainerID: c.ID,
			Epoch:       c.PlacementEpoch,
			ActualState: domain.ActualFailed,
			IPAddress:   "10.244.1.10",
		}},
	}); err != nil {
		t.Fatalf("Heartbeat Failed failed: %v", err)
	}
	got, _ = srv.store.GetContainer(c.ID)
	if got.IPAddress != "" {
		t.Fatalf("expected IPAddress cleared on Failed, got %q", got.IPAddress)
	}

	// 验证 releaseNodeContainers 清空 IPAddress。
	c2, err := srv.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Namespace: "team-a",
		Name:      "app-release",
		Spec: domain.ContainerSpec{
			Image:     "app:v1",
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 32},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer c2 failed: %v", err)
	}
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "n1",
		Containers: []apiv1.ContainerStatusReport{{
			ContainerID: c2.Container.ID,
			Epoch:       c2.Container.PlacementEpoch,
			ActualState: domain.ActualRunning,
			IPAddress:   "10.244.1.22",
			Ready:       true,
		}},
	}); err != nil {
		t.Fatalf("Heartbeat c2 failed: %v", err)
	}
	srv.releaseNodeContainers("n1", "test release", false)
	got2, _ := srv.store.GetContainer(c2.Container.ID)
	if got2.IPAddress != "" {
		t.Fatalf("expected releaseNodeContainers to clear IPAddress, got %q", got2.IPAddress)
	}

	// 重新调度并验证 evictContainerForTaintLocked 清空 IPAddress。
	c2Sched, ok, err := srv.scheduleOneSerialized(c2.Container.ID)
	if err != nil || !ok {
		t.Fatalf("reschedule c2 failed: ok=%v err=%v", ok, err)
	}
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "n1",
		Containers: []apiv1.ContainerStatusReport{{
			ContainerID: c2Sched.ID,
			Epoch:       c2Sched.PlacementEpoch,
			ActualState: domain.ActualRunning,
			IPAddress:   "10.244.1.23",
			Ready:       true,
		}},
	}); err != nil {
		t.Fatalf("Heartbeat c2Sched failed: %v", err)
	}
	if err := srv.evictContainerForTaintLocked(c2Sched.ID, "n1", "taint test", time.Now().UTC()); err != nil {
		t.Fatalf("evictContainerForTaintLocked failed: %v", err)
	}
	got2, _ = srv.store.GetContainer(c2Sched.ID)
	if got2.IPAddress != "" {
		t.Fatalf("expected evictContainerForTaintLocked to clear IPAddress, got %q", got2.IPAddress)
	}

	// 重新调度并验证 markReportPortConflict 清空 IPAddress。
	c2Port, ok, err := srv.scheduleOneSerialized(c2.Container.ID)
	if err != nil || !ok {
		t.Fatalf("reschedule c2 for port conflict failed: ok=%v err=%v", ok, err)
	}
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "n1",
		Containers: []apiv1.ContainerStatusReport{{
			ContainerID: c2Port.ID,
			Epoch:       c2Port.PlacementEpoch,
			ActualState: domain.ActualRunning,
			IPAddress:   "10.244.1.24",
			Ready:       true,
		}},
	}); err != nil {
		t.Fatalf("Heartbeat c2Port failed: %v", err)
	}
	srv.markReportPortConflict("n1", apiv1.ContainerStatusReport{
		ContainerID: c2Port.ID,
		Epoch:       c2Port.PlacementEpoch,
	}, store.ErrPortConflict)
	got2, _ = srv.store.GetContainer(c2Port.ID)
	if got2.IPAddress != "" {
		t.Fatalf("expected markReportPortConflict to clear IPAddress, got %q", got2.IPAddress)
	}
}

func TestTriggerReconcileWakeupOnContainerAndNodeTransitions(t *testing.T) {
	ctx := context.Background()
	srv := newServiceTestServer(t)
	var wakes atomic.Int32
	srv.reconcileWakeFn = func() {
		wakes.Add(1)
	}
	reset := func() { wakes.Store(0) }
	expectWoken := func(label string) {
		t.Helper()
		if wakes.Load() == 0 {
			t.Fatalf("%s: expected triggerReconcileAsync wakeup", label)
		}
	}

	registerServiceTestNode(t, srv, "n1", "127.0.0.1:18090")

	reset()
	cResp, err := srv.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "w1",
		Spec: domain.ContainerSpec{
			Image:     "app:v1",
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 32},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer failed: %v", err)
	}
	expectWoken("CreateContainer")
	c := cResp.Container

	// Heartbeat 有状态变化 -> 唤醒。
	reset()
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "n1",
		Containers: []apiv1.ContainerStatusReport{{
			ContainerID: c.ID,
			Epoch:       c.PlacementEpoch,
			ActualState: domain.ActualRunning,
			IPAddress:   "10.244.2.2",
			Ready:       true,
		}},
	}); err != nil {
		t.Fatalf("Heartbeat Running failed: %v", err)
	}
	expectWoken("Heartbeat state changed")

	// 稳态重复 Heartbeat 无变化 -> 不应无谓唤醒。
	reset()
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "n1",
		Containers: []apiv1.ContainerStatusReport{{
			ContainerID: c.ID,
			Epoch:       c.PlacementEpoch,
			ActualState: domain.ActualRunning,
			IPAddress:   "10.244.2.2",
			Ready:       true,
		}},
	}); err != nil {
		t.Fatalf("Heartbeat steady failed: %v", err)
	}
	if wakes.Load() != 0 {
		t.Fatalf("steady-state Heartbeat should not wake reconciler, got %d", wakes.Load())
	}

	// StopContainer -> 唤醒。
	reset()
	if _, err := srv.StopContainer(ctx, &apiv1.StopContainerReq{ID: c.ID}); err != nil {
		t.Fatalf("StopContainer failed: %v", err)
	}
	expectWoken("StopContainer")

	// 先推进到 ActualStopped 再测试 StartContainer。
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "n1",
		Containers: []apiv1.ContainerStatusReport{{
			ContainerID: c.ID,
			Epoch:       c.PlacementEpoch,
			ActualState: domain.ActualStopped,
		}},
	}); err != nil {
		t.Fatalf("Heartbeat Stopped failed: %v", err)
	}
	reset()
	if _, err := srv.StartContainer(ctx, &apiv1.StartContainerReq{ID: c.ID}); err != nil {
		t.Fatalf("StartContainer failed: %v", err)
	}
	expectWoken("StartContainer")

	// DeleteContainer -> 唤醒。
	reset()
	if _, err := srv.DeleteContainer(ctx, &apiv1.DeleteContainerReq{ID: c.ID}); err != nil {
		t.Fatalf("DeleteContainer failed: %v", err)
	}
	expectWoken("DeleteContainer")

	// Heartbeat 缺失上报导致 DesiredDeleted 终结删除 -> 唤醒。
	reset()
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: "n1"}); err != nil {
		t.Fatalf("Heartbeat finalize delete failed: %v", err)
	}
	expectWoken("Heartbeat finalize delete")

	// DrainNode / UncordonNode / DeregisterNode -> 均唤醒。
	reset()
	if _, err := srv.DrainNode(ctx, &apiv1.DrainNodeReq{NodeID: "n1"}); err != nil {
		t.Fatalf("DrainNode failed: %v", err)
	}
	expectWoken("DrainNode")

	reset()
	if _, err := srv.UncordonNode(ctx, &apiv1.UncordonNodeReq{NodeID: "n1"}); err != nil {
		t.Fatalf("UncordonNode failed: %v", err)
	}
	expectWoken("UncordonNode")

	reset()
	if _, err := srv.DeregisterNode(ctx, &apiv1.DeregisterNodeReq{NodeID: "n1"}); err != nil {
		t.Fatalf("DeregisterNode failed: %v", err)
	}
	expectWoken("DeregisterNode")
}

func TestHeartbeatServicesRevisionGatingAndFailover(t *testing.T) {
	ctx := context.Background()
	srv := newServiceTestServer(t)
	registerServiceTestNode(t, srv, "n1", "10.0.0.12:9002")

	// 空集群首跳学习到非零空集群版本号 R_empty。
	hb0, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: "n1", KnownServicesRevision: 0})
	if err != nil {
		t.Fatalf("Heartbeat empty initial failed: %v", err)
	}
	if hb0.ServicesRevision == 0 {
		t.Fatalf("expected non-zero ServicesRevision for empty cluster")
	}
	emptyRev := hb0.ServicesRevision

	// 稳态携带相同版本 -> 省略 ClusterServices。
	hb1, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: "n1", KnownServicesRevision: emptyRev})
	if err != nil {
		t.Fatalf("Heartbeat empty steady failed: %v", err)
	}
	if hb1.ServicesRevision != emptyRev || hb1.ClusterServices != nil {
		t.Fatalf("expected omitted ClusterServices when revision unchanged, got rev=%d len=%d nil=%v",
			hb1.ServicesRevision, len(hb1.ClusterServices), hb1.ClusterServices == nil)
	}

	// 新增 Service -> 版本变化并下发完整快照。
	sResp, err := srv.CreateService(ctx, &apiv1.CreateServiceReq{
		Name:     "echo",
		Ports:    []domain.ServicePort{{Port: 80, TargetPort: 8080}},
		Selector: map[string]string{"app": "echo"},
	})
	if err != nil {
		t.Fatalf("CreateService failed: %v", err)
	}
	hb2, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: "n1", KnownServicesRevision: emptyRev})
	if err != nil {
		t.Fatalf("Heartbeat after CreateService failed: %v", err)
	}
	if hb2.ServicesRevision == emptyRev || len(hb2.ClusterServices) != 1 || hb2.ClusterServices[0].Service.ID != sResp.Service.ID {
		t.Fatalf("expected updated ClusterServices snapshot, got %+v", hb2)
	}

	// Endpoints 更新 -> 版本再次变化并重发快照。
	cResp, err := srv.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "echo-1",
		Spec: domain.ContainerSpec{
			Image:     "echo:v1",
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 32},
			Labels:    map[string]string{"app": "echo"},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer failed: %v", err)
	}
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID:                "n1",
		KnownServicesRevision: hb2.ServicesRevision,
		Containers: []apiv1.ContainerStatusReport{{
			ContainerID: cResp.Container.ID,
			Epoch:       cResp.Container.PlacementEpoch,
			ActualState: domain.ActualRunning,
			IPAddress:   "10.244.3.7",
			Ready:       true,
		}},
	}); err != nil {
		t.Fatalf("Heartbeat container ready failed: %v", err)
	}
	srv.reconcileOnce()
	hb3, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: "n1", KnownServicesRevision: hb2.ServicesRevision})
	if err != nil {
		t.Fatalf("Heartbeat after Endpoints update failed: %v", err)
	}
	if hb3.ServicesRevision == hb2.ServicesRevision || len(hb3.ClusterServices) != 1 || len(hb3.ClusterServices[0].ReadyAddresses) != 1 {
		t.Fatalf("expected resent snapshot with 1 ready address, got %+v", hb3)
	}

	// 携带新版本稳态心跳 -> 再次省略 ClusterServices。
	hb4, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: "n1", KnownServicesRevision: hb3.ServicesRevision})
	if err != nil {
		t.Fatalf("Heartbeat steady with service failed: %v", err)
	}
	if hb4.ClusterServices != nil || hb4.ServicesRevision != hb3.ServicesRevision {
		t.Fatalf("expected omitted ClusterServices on steady revision, got %+v", hb4)
	}

	// 删除最后一个 Service -> 版本切回 R_empty（与 hb3 不同）并下发空快照切片触发 Agent 清理。
	if _, err := srv.DeleteService(ctx, &apiv1.DeleteServiceReq{ID: sResp.Service.ID}); err != nil {
		t.Fatalf("DeleteService failed: %v", err)
	}
	srv.reconcileOnce()
	hb5, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: "n1", KnownServicesRevision: hb3.ServicesRevision})
	if err != nil {
		t.Fatalf("Heartbeat after deleting last service failed: %v", err)
	}
	if hb5.ServicesRevision != emptyRev || hb5.ClusterServices == nil || len(hb5.ClusterServices) != 0 {
		t.Fatalf("expected empty ClusterServices slice with emptyRev=%d, got rev=%d len=%d nil=%v",
			emptyRev, hb5.ServicesRevision, len(hb5.ClusterServices), hb5.ClusterServices == nil)
	}

	// 三节点 Raft 切主验证：基于复制状态计算的确定性 ServicesRevision 在新 Leader 上不会回退或碰撞。
	t.Run("deterministic revision across raft leader failover", func(t *testing.T) {
		masterIDs := []string{"m1", "m2", "m3"}
		listeners := make([]net.Listener, 3)
		peers := make([]raft.Peer, 3)
		for i, id := range masterIDs {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listen %s: %v", id, err)
			}
			listeners[i] = lis
			peers[i] = raft.Peer{ID: id, Address: lis.Addr().String()}
		}

		srvs := make([]*Server, 3)
		cancels := make([]context.CancelFunc, 3)
		dones := make([]chan struct{}, 3)
		for i, id := range masterIDs {
			s, err := New(Config{
				DataDir:               t.TempDir(),
				NodeID:                id,
				Peers:                 peers,
				ReconcileInterval:     50 * time.Millisecond,
				LeaseTTL:              10 * time.Second,
				RaftElectionTimeout:   150 * time.Millisecond,
				RaftHeartbeatInterval: 50 * time.Millisecond,
			})
			if err != nil {
				t.Fatalf("New master %s: %v", id, err)
			}
			srvs[i] = s
			mCtx, mCancel := context.WithCancel(context.Background())
			cancels[i] = mCancel
			done := make(chan struct{})
			dones[i] = done
			go func(idx int) {
				defer close(done)
				_ = srvs[idx].ServeListener(mCtx, listeners[idx])
			}(i)
		}
		t.Cleanup(func() {
			for i := range srvs {
				cancels[i]()
				srvs[i].Stop()
				<-dones[i]
				_ = listeners[i].Close()
			}
		})

		waitLeader := func(skipIdx int) int {
			t.Helper()
			deadline := time.Now().Add(8 * time.Second)
			for time.Now().Before(deadline) {
				for i, s := range srvs {
					if i == skipIdx {
						continue
					}
					if s.isLeader() {
						return i
					}
				}
				time.Sleep(25 * time.Millisecond)
			}
			t.Fatalf("timed out waiting for raft leader (skip=%d)", skipIdx)
			return -1
		}

		l1 := waitLeader(-1)
		if _, err := srvs[l1].RegisterNode(ctx, &apiv1.RegisterNodeReq{
			NodeID:   "w1",
			Address:  "127.0.0.1:18123",
			Capacity: domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 1024},
		}); err != nil {
			t.Fatalf("RegisterNode on leader1 failed: %v", err)
		}
		s1, err := srvs[l1].CreateService(ctx, &apiv1.CreateServiceReq{
			Name:     "ha-svc",
			Ports:    []domain.ServicePort{{Port: 80}},
			Selector: map[string]string{"app": "ha"},
		})
		if err != nil {
			t.Fatalf("CreateService on leader1 failed: %v", err)
		}
		// 必须先等待 CreateService 触发的首次对账把空 EndpointsRecord（Version=1）通过 Raft 提交，
		// 否则 hbL1 可能读到尚未落盘 Endpoints 的瞬态版本，导致停机切换后新 Leader 完成首次对账进而版本合理推进。
		epDeadline := time.Now().Add(5 * time.Second)
		epReady := false
		for time.Now().Before(epDeadline) {
			if _, epErr := srvs[l1].store.GetEndpoints(s1.Service.ID); epErr == nil {
				epReady = true
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if !epReady {
			t.Fatalf("timed out waiting for initial reconciled Endpoints on leader1")
		}
		hbL1, err := srvs[l1].Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: "w1", KnownServicesRevision: 0})
		if err != nil || len(hbL1.ClusterServices) != 1 {
			t.Fatalf("Heartbeat on leader1 failed: resp=%+v err=%v", hbL1, err)
		}

		// 关闭旧 Leader 并等待选出新 Leader。
		cancels[l1]()
		srvs[l1].Stop()
		<-dones[l1]
		_ = listeners[l1].Close()

		l2 := waitLeader(l1)
		// 新 Leader 无变更时对同一已同步版本仍一致省略快照；Agent 以 0 重连则全量重发。
		hbL2Same, err := srvs[l2].Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: "w1", KnownServicesRevision: hbL1.ServicesRevision})
		if err != nil {
			t.Fatalf("Heartbeat same rev on leader2 failed: %v", err)
		}
		if hbL2Same.ServicesRevision != hbL1.ServicesRevision || hbL2Same.ClusterServices != nil {
			t.Fatalf("expected deterministic identical revision across failover, l1=%d l2=%d len=%d",
				hbL1.ServicesRevision, hbL2Same.ServicesRevision, len(hbL2Same.ClusterServices))
		}
		hbL2Reset, err := srvs[l2].Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: "w1", KnownServicesRevision: 0})
		if err != nil || len(hbL2Reset.ClusterServices) != 1 || hbL2Reset.ClusterServices[0].Service.ID != s1.Service.ID {
			t.Fatalf("expected full resend on leader2 when KnownServicesRevision=0, got %+v err=%v", hbL2Reset, err)
		}

		// 新 Leader 更新 Service 后版本必变化并向持有旧版本的节点全量重发。
		if _, err := srvs[l2].UpdateService(ctx, &apiv1.UpdateServiceReq{
			ID:              s1.Service.ID,
			SessionAffinity: domain.SessionAffinityClientIP,
		}); err != nil {
			t.Fatalf("UpdateService on leader2 failed: %v", err)
		}
		hbL2Changed, err := srvs[l2].Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: "w1", KnownServicesRevision: hbL1.ServicesRevision})
		if err != nil {
			t.Fatalf("Heartbeat changed on leader2 failed: %v", err)
		}
		if hbL2Changed.ServicesRevision == hbL1.ServicesRevision || len(hbL2Changed.ClusterServices) != 1 ||
			hbL2Changed.ClusterServices[0].Service.SessionAffinity != domain.SessionAffinityClientIP {
			t.Fatalf("expected resent updated snapshot after leader2 mutation, got %+v", hbL2Changed)
		}
	})
}

func TestControlPlaneServiceRBACAndZeroOracle(t *testing.T) {
	pki := tlsx.GenerateTestPKI(t, []string{"m1"}, []string{"node-1"}, []string{"127.0.0.1"})
	agentAddr, _ := startRBACTestAgent(t, pki, "node-1")

	_, cpAddr := startRBACTestServer(t, pki, RBACConfig{
		Enabled:                true,
		BootstrapClusterAdmins: []string{"cluster-admin"},
	})

	adminCert, adminKey := tlsx.IssueTenantTestCert(t, pki, "cluster-admin", []string{"platform"}, []string{tlsx.RoleCLI})
	aliceCert, aliceKey := tlsx.IssueTenantTestCert(t, pki, "alice", []string{"team-a"}, []string{tlsx.RoleCLI})
	bobCert, bobKey := tlsx.IssueTenantTestCert(t, pki, "bob", []string{"team-b"}, []string{tlsx.RoleCLI})
	noEpCert, noEpKey := tlsx.IssueTenantTestCert(t, pki, "svc-only", []string{"team-a"}, []string{tlsx.RoleCLI})

	_, adminClient := dialMTLSClient(t, cpAddr, pki.CACertPath, adminCert, adminKey)
	_, aliceClient := dialMTLSClient(t, cpAddr, pki.CACertPath, aliceCert, aliceKey)
	_, bobClient := dialMTLSClient(t, cpAddr, pki.CACertPath, bobCert, bobKey)
	_, noEpClient := dialMTLSClient(t, cpAddr, pki.CACertPath, noEpCert, noEpKey)

	agentConn, _ := dialMTLSClient(t, cpAddr, pki.CACertPath, pki.AgentCerts["node-1"].CertPath, pki.AgentCerts["node-1"].KeyPath)
	agentCPClient := apiv1.NewAgentControlServiceClient(agentConn)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	if _, err := agentCPClient.RegisterNode(ctx, &apiv1.RegisterNodeReq{
		NodeID:         "node-1",
		Address:        agentAddr,
		Capacity:       domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4096},
		PortRangeStart: 30000,
		PortRangeEnd:   30100,
	}); err != nil {
		t.Fatalf("RegisterNode failed: %v", err)
	}

	for _, ns := range []string{"team-a", "team-b"} {
		if _, err := adminClient.CreateNamespace(ctx, &apiv1.CreateNamespaceReq{Name: ns}); err != nil {
			t.Fatalf("CreateNamespace(%s) failed: %v", ns, err)
		}
	}

	// alice 拥有 team-a 的 services 全权 + endpoints get。
	if _, err := adminClient.ApplyRole(ctx, &apiv1.ApplyRoleReq{
		Role: domain.RoleRecord{
			Namespace: "team-a",
			Name:      "svc-admin",
			Rules: []domain.PolicyRule{
				{Verbs: []string{domain.VerbGet, domain.VerbList, domain.VerbCreate, domain.VerbUpdate, domain.VerbDelete}, Resources: []string{domain.ResourceServices}},
				{Verbs: []string{domain.VerbGet}, Resources: []string{domain.ResourceEndpoints}},
			},
		},
	}); err != nil {
		t.Fatalf("ApplyRole svc-admin failed: %v", err)
	}
	if _, err := adminClient.ApplyRoleBinding(ctx, &apiv1.ApplyRoleBindingReq{
		RoleBinding: domain.RoleBindingRecord{
			Namespace: "team-a",
			Name:      "alice-svc",
			RoleRef:   "svc-admin",
			Subjects:  []domain.SubjectRef{{Kind: domain.SubjectUser, Name: "alice"}},
		},
	}); err != nil {
		t.Fatalf("ApplyRoleBinding alice-svc failed: %v", err)
	}

	// svc-only 仅拥有 services get，没有 endpoints get，用于验证两个资源鉴权隔离。
	if _, err := adminClient.ApplyRole(ctx, &apiv1.ApplyRoleReq{
		Role: domain.RoleRecord{
			Namespace: "team-a",
			Name:      "svc-reader",
			Rules:     []domain.PolicyRule{{Verbs: []string{domain.VerbGet}, Resources: []string{domain.ResourceServices}}},
		},
	}); err != nil {
		t.Fatalf("ApplyRole svc-reader failed: %v", err)
	}
	if _, err := adminClient.ApplyRoleBinding(ctx, &apiv1.ApplyRoleBindingReq{
		RoleBinding: domain.RoleBindingRecord{
			Namespace: "team-a",
			Name:      "svconly-bind",
			RoleRef:   "svc-reader",
			Subjects:  []domain.SubjectRef{{Kind: domain.SubjectUser, Name: "svc-only"}},
		},
	}); err != nil {
		t.Fatalf("ApplyRoleBinding svconly-bind failed: %v", err)
	}

	// bob 拥有 team-b 的 services 全权 + endpoints get。
	if _, err := adminClient.ApplyRole(ctx, &apiv1.ApplyRoleReq{
		Role: domain.RoleRecord{
			Namespace: "team-b",
			Name:      "svc-admin",
			Rules: []domain.PolicyRule{
				{Verbs: []string{domain.VerbGet, domain.VerbList, domain.VerbCreate, domain.VerbUpdate, domain.VerbDelete}, Resources: []string{domain.ResourceServices}},
				{Verbs: []string{domain.VerbGet}, Resources: []string{domain.ResourceEndpoints}},
			},
		},
	}); err != nil {
		t.Fatalf("ApplyRole team-b svc-admin failed: %v", err)
	}
	if _, err := adminClient.ApplyRoleBinding(ctx, &apiv1.ApplyRoleBindingReq{
		RoleBinding: domain.RoleBindingRecord{
			Namespace: "team-b",
			Name:      "bob-svc",
			RoleRef:   "svc-admin",
			Subjects:  []domain.SubjectRef{{Kind: domain.SubjectUser, Name: "bob"}},
		},
	}); err != nil {
		t.Fatalf("ApplyRoleBinding bob-svc failed: %v", err)
	}

	aResp, err := aliceClient.CreateService(ctx, &apiv1.CreateServiceReq{
		Namespace: "team-a",
		Name:      "svc-a",
		Ports:     []domain.ServicePort{{Port: 80}},
		Selector:  map[string]string{"app": "a"},
	})
	if err != nil {
		t.Fatalf("alice CreateService team-a failed: %v", err)
	}
	bResp, err := bobClient.CreateService(ctx, &apiv1.CreateServiceReq{
		Namespace: "team-b",
		Name:      "svc-b",
		Ports:     []domain.ServicePort{{Port: 80}},
		Selector:  map[string]string{"app": "b"},
	})
	if err != nil {
		t.Fatalf("bob CreateService team-b failed: %v", err)
	}

	// svc-only 可 GetService，但 GetEndpoints 必须返回 PermissionDenied。
	if _, err := noEpClient.GetService(ctx, &apiv1.GetServiceReq{Namespace: "team-a", ID: aResp.Service.ID}); err != nil {
		t.Fatalf("svc-only GetService should succeed, got %v", err)
	}
	_, err = noEpClient.GetEndpoints(ctx, &apiv1.GetEndpointsReq{Namespace: "team-a", ServiceID: aResp.Service.ID})
	assertGRPCCode(t, err, codes.PermissionDenied, "svc-only GetEndpoints")

	// Zero Existence Oracle：alice 显式在 team-a 查询 bob 的真实 ID 与不存在 ID，必须返回完全相同的 NotFound 文案。
	_, errCross := aliceClient.GetService(ctx, &apiv1.GetServiceReq{Namespace: "team-a", ID: bResp.Service.ID})
	_, errMissing := aliceClient.GetService(ctx, &apiv1.GetServiceReq{Namespace: "team-a", ID: "svc-nonexistent"})
	assertGRPCCode(t, errCross, codes.NotFound, "cross-ns explicit GetService")
	assertGRPCCode(t, errMissing, codes.NotFound, "missing explicit GetService")
	if status.Convert(errCross).Message() != strings.ReplaceAll(status.Convert(errMissing).Message(), "svc-nonexistent", bResp.Service.ID) {
		t.Fatalf("existence oracle leak: cross=%q missing=%q", errCross, errMissing)
	}

	// 同样校验 GetEndpoints 显式命名空间零存在性预言机。
	_, errEpCross := aliceClient.GetEndpoints(ctx, &apiv1.GetEndpointsReq{Namespace: "team-a", ServiceID: bResp.Service.ID})
	assertGRPCCode(t, errEpCross, codes.NotFound, "cross-ns explicit GetEndpoints")

	// 未传 Namespace 时按真实归属命名空间鉴权，越权返回 PermissionDenied。
	_, err = aliceClient.GetService(ctx, &apiv1.GetServiceReq{ID: bResp.Service.ID})
	assertGRPCCode(t, err, codes.PermissionDenied, "omitted-ns cross-tenant GetService")
	_, err = aliceClient.UpdateService(ctx, &apiv1.UpdateServiceReq{ID: bResp.Service.ID, SessionAffinity: domain.SessionAffinityClientIP})
	assertGRPCCode(t, err, codes.PermissionDenied, "omitted-ns cross-tenant UpdateService")
	_, err = aliceClient.DeleteService(ctx, &apiv1.DeleteServiceReq{ID: bResp.Service.ID})
	assertGRPCCode(t, err, codes.PermissionDenied, "omitted-ns cross-tenant DeleteService")
	_, err = aliceClient.GetEndpoints(ctx, &apiv1.GetEndpointsReq{ServiceID: bResp.Service.ID})
	assertGRPCCode(t, err, codes.PermissionDenied, "omitted-ns cross-tenant GetEndpoints")

	// 跨租户 CreateService 必须返回 PermissionDenied。
	_, err = aliceClient.CreateService(ctx, &apiv1.CreateServiceReq{
		Namespace: "team-b",
		Name:      "evil",
		Ports:     []domain.ServicePort{{Port: 80}},
	})
	assertGRPCCode(t, err, codes.PermissionDenied, "cross-tenant CreateService")

	// 空 Namespace 的 ListServices 仅返回 alice 授权的 team-a Service。
	aliceList, err := aliceClient.ListServices(ctx, &apiv1.ListServicesReq{})
	if err != nil {
		t.Fatalf("alice ListServices empty ns failed: %v", err)
	}
	if len(aliceList.Services) != 1 || aliceList.Services[0].ID != aResp.Service.ID {
		t.Fatalf("alice ListServices expected only team-a svc, got %+v", aliceList.Services)
	}

	// svc-only 没有 list 权限，空 Namespace ListServices 必须返回 PermissionDenied。
	_, err = noEpClient.ListServices(ctx, &apiv1.ListServicesReq{})
	assertGRPCCode(t, err, codes.PermissionDenied, "svc-only ListServices")

	// alice 在自身命名空间内可完整执行 Get/GetEndpoints/Update/Delete。
	if _, err := aliceClient.GetEndpoints(ctx, &apiv1.GetEndpointsReq{Namespace: "team-a", ServiceID: aResp.Service.ID}); err != nil {
		t.Fatalf("alice GetEndpoints team-a failed: %v", err)
	}
	if _, err := aliceClient.UpdateService(ctx, &apiv1.UpdateServiceReq{
		Namespace:       "team-a",
		ID:              aResp.Service.ID,
		SessionAffinity: domain.SessionAffinityClientIP,
	}); err != nil {
		t.Fatalf("alice UpdateService team-a failed: %v", err)
	}
	if _, err := aliceClient.DeleteService(ctx, &apiv1.DeleteServiceReq{
		Namespace: "team-a",
		ID:        aResp.Service.ID,
	}); err != nil {
		t.Fatalf("alice DeleteService team-a failed: %v", err)
	}
}

func TestEndpointsExcludeContainersOnUnreachableNode(t *testing.T) {
	ctx := context.Background()
	srv := newServiceTestServer(t)
	registerServiceTestNode(t, srv, "n1", "10.0.0.21:9001")

	svcResp, err := srv.CreateService(ctx, &apiv1.CreateServiceReq{
		Name:     "node-ready-svc",
		Ports:    []domain.ServicePort{{Name: "http", Port: 80, TargetPort: 8080}},
		Selector: map[string]string{"app": "web"},
	})
	if err != nil {
		t.Fatalf("CreateService failed: %v", err)
	}
	cResp, err := srv.CreateContainer(ctx, &apiv1.CreateContainerReq{
		Name: "web-n1",
		Spec: domain.ContainerSpec{
			Image:     "web:v1",
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 32},
			Labels:    map[string]string{"app": "web"},
			Ports:     []domain.PortMapping{{ContainerPort: 8080, HostPort: 30080, Protocol: "tcp"}},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer failed: %v", err)
	}
	c := cResp.Container
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "n1",
		Containers: []apiv1.ContainerStatusReport{{
			ContainerID:   c.ID,
			Epoch:         c.PlacementEpoch,
			ActualState:   domain.ActualRunning,
			IPAddress:     "10.244.3.5",
			Ready:         true,
			AssignedPorts: []domain.PortMapping{{ContainerPort: 8080, HostPort: 30080, Protocol: "tcp"}},
		}},
	}); err != nil {
		t.Fatalf("Heartbeat ready failed: %v", err)
	}

	srv.reconcileServicesLocked(ctx)
	epReady, err := srv.GetEndpoints(ctx, &apiv1.GetEndpointsReq{ServiceID: svcResp.Service.ID})
	if err != nil {
		t.Fatalf("GetEndpoints ready failed: %v", err)
	}
	if len(epReady.Endpoints.ReadyAddresses) != 1 || len(epReady.Endpoints.NotReadyAddresses) != 0 {
		t.Fatalf("expected 1 ready address on NodeReady, got %+v", epReady.Endpoints)
	}

	// 节点转为 NodeUnreachable 后，即使容器记录尚未被释放，reconcileServicesLocked 也必须立即将其摘流。
	node, err := srv.store.GetNode("n1")
	if err != nil {
		t.Fatalf("GetNode failed: %v", err)
	}
	if _, transitioned, err := srv.store.MarkNodeUnreachable("n1", node.LeaseVersion, node.LeaseExpiresAt.Add(time.Second)); err != nil || !transitioned {
		t.Fatalf("MarkNodeUnreachable failed: transitioned=%v err=%v", transitioned, err)
	}

	srv.reconcileServicesLocked(ctx)
	epUnreach, err := srv.GetEndpoints(ctx, &apiv1.GetEndpointsReq{ServiceID: svcResp.Service.ID})
	if err != nil {
		t.Fatalf("GetEndpoints unreachable failed: %v", err)
	}
	if len(epUnreach.Endpoints.ReadyAddresses) != 0 || len(epUnreach.Endpoints.NotReadyAddresses) != 1 {
		t.Fatalf("container on Unreachable node must move out of ReadyAddresses immediately, got %+v", epUnreach.Endpoints)
	}

	// 节点恢复 NodeReady 后，下一次对账恢复进入 ReadyAddresses。
	registerServiceTestNode(t, srv, "n1", "10.0.0.21:9001")
	srv.reconcileServicesLocked(ctx)
	epRecovered, err := srv.GetEndpoints(ctx, &apiv1.GetEndpointsReq{ServiceID: svcResp.Service.ID})
	if err != nil {
		t.Fatalf("GetEndpoints recovered failed: %v", err)
	}
	if len(epRecovered.Endpoints.ReadyAddresses) != 1 || len(epRecovered.Endpoints.NotReadyAddresses) != 0 {
		t.Fatalf("expected container restored to ReadyAddresses after NodeReady, got %+v", epRecovered.Endpoints)
	}
}

func TestHeadlessEndpointHostnamesSortingAndRevision(t *testing.T) {
	ctx := context.Background()
	srv := newServiceTestServer(t)
	registerServiceTestNode(t, srv, "n1", "10.0.0.31:9001")

	hlResp, err := srv.CreateService(ctx, &apiv1.CreateServiceReq{
		Name:      "web-hs",
		ClusterIP: domain.ClusterIPNone,
		Ports: []domain.ServicePort{
			{Name: "http", Port: 80, TargetPort: 8080, Protocol: "tcp"},
			{Name: "metrics", Port: 9090, TargetPort: 9091, Protocol: "tcp"},
		},
		Selector: map[string]string{"app": "web-hs"},
	})
	if err != nil {
		t.Fatalf("CreateService headless failed: %v", err)
	}

	// 通过 store 创建带 Hostname（含首尾空白）的容器记录，再经正常调度与心跳推进至 Running+Ready，
	// 验证控制面对账会裁剪并写入 EndpointAddress.Hostname（不设置 OwnerKind 以免依赖未创建的 StatefulSet 外键）。
	ord0 := int32(0)
	c0 := domain.ContainerRecord{
		ID:           "c-web-0",
		Namespace:    domain.DefaultNamespace,
		Name:         "web-0",
		Hostname:     "  web-0  ",
		Ordinal:      &ord0,
		DesiredState: domain.DesiredRunning,
		ActualState:  domain.ActualPending,
		Spec: domain.ContainerSpec{
			Image:     "web:v1",
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 32},
			Labels:    map[string]string{"app": "web-hs"},
		}.Normalized(),
	}
	if _, _, err := srv.store.CreateContainer(c0, "", ""); err != nil {
		t.Fatalf("store.CreateContainer failed: %v", err)
	}
	scheduled, _, err := srv.scheduleOneSerialized(c0.ID)
	if err != nil {
		t.Fatalf("scheduleOneSerialized c-web-0 failed: %v", err)
	}
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "n1",
		Containers: []apiv1.ContainerStatusReport{{
			ContainerID: scheduled.ID,
			Epoch:       scheduled.PlacementEpoch,
			ActualState: domain.ActualRunning,
			IPAddress:   "10.244.9.10",
			Ready:       true,
			AssignedPorts: []domain.PortMapping{
				{ContainerPort: 8080, HostPort: 30080, Protocol: "tcp"},
				{ContainerPort: 9091, HostPort: 30091, Protocol: "tcp"},
			},
		}},
	}); err != nil {
		t.Fatalf("Heartbeat c-web-0 ready failed: %v", err)
	}

	srv.reconcileServicesLocked(ctx)
	ep, err := srv.GetEndpoints(ctx, &apiv1.GetEndpointsReq{ServiceID: hlResp.Service.ID})
	if err != nil {
		t.Fatalf("GetEndpoints web-hs failed: %v", err)
	}
	if len(ep.Endpoints.ReadyAddresses) != 2 {
		t.Fatalf("expected 2 ready multi-port addresses, got %+v", ep.Endpoints.ReadyAddresses)
	}
	for i, addr := range ep.Endpoints.ReadyAddresses {
		if addr.Hostname != "web-0" {
			t.Fatalf("ready[%d].Hostname = %q, want %q", i, addr.Hostname, "web-0")
		}
	}

	// 同时验证普通 ClusterIP Service 也透传裁剪后的 Hostname。
	cipResp, err := srv.CreateService(ctx, &apiv1.CreateServiceReq{
		Name:     "web-cip",
		Ports:    []domain.ServicePort{{Name: "http", Port: 80, TargetPort: 8080, Protocol: "tcp"}},
		Selector: map[string]string{"app": "web-hs"},
	})
	if err != nil {
		t.Fatalf("CreateService web-cip failed: %v", err)
	}
	srv.reconcileServicesLocked(ctx)
	cipEp, err := srv.GetEndpoints(ctx, &apiv1.GetEndpointsReq{ServiceID: cipResp.Service.ID})
	if err != nil {
		t.Fatalf("GetEndpoints web-cip failed: %v", err)
	}
	if len(cipEp.Endpoints.ReadyAddresses) != 1 || cipEp.Endpoints.ReadyAddresses[0].Hostname != "web-0" {
		t.Fatalf("ClusterIP ready address expected Hostname=web-0, got %+v", cipEp.Endpoints.ReadyAddresses)
	}

	// 验证 sortEndpointAddresses 与 endpointsEqual 对 Hostname 字段敏感。
	addrs := []domain.EndpointAddress{
		{ContainerID: "c1", NodeID: "n1", PodIP: "10.244.0.2", HostIP: "10.0.0.1", Hostname: "web-b"},
		{ContainerID: "c1", NodeID: "n1", PodIP: "10.244.0.2", HostIP: "10.0.0.1", Hostname: "web-a"},
	}
	sortEndpointAddresses(addrs)
	if addrs[0].Hostname != "web-a" || addrs[1].Hostname != "web-b" {
		t.Fatalf("sortEndpointAddresses did not order by Hostname: %+v", addrs)
	}
	epA := domain.EndpointsRecord{
		ServiceID:      "svc-eq",
		Namespace:      domain.DefaultNamespace,
		Name:           "eq",
		ReadyAddresses: []domain.EndpointAddress{{ContainerID: "c1", NodeID: "n1", PodIP: "10.244.0.2", Hostname: "web-0"}},
	}
	epB := domain.EndpointsRecord{
		ServiceID:      "svc-eq",
		Namespace:      domain.DefaultNamespace,
		Name:           "eq",
		ReadyAddresses: []domain.EndpointAddress{{ContainerID: "c1", NodeID: "n1", PodIP: "10.244.0.2", Hostname: "web-1"}},
	}
	if endpointsEqual(epA, epB) {
		t.Fatalf("endpointsEqual must detect Hostname change")
	}

	// 构造两个 Service.Version 与 Endpoints.Version 完全一致、仅 ReadyAddresses[0].Hostname 不同的状态机，
	// 断言 buildClusterServicesSnapshot 直接将 Hostname 纳入 FNV-64a 摘要计算。
	makeServerWithEndpointHost := func(hostname string) *Server {
		s := newServiceTestServer(t)
		now := time.Now().UTC()
		svc := domain.ServiceRecord{
			ID:        "svc-rev",
			Namespace: domain.DefaultNamespace,
			Name:      "rev-hs",
			ClusterIP: domain.ClusterIPNone,
			Ports:     []domain.ServicePort{{Name: "http", Protocol: "tcp", Port: 80, TargetPort: 80}},
			CreatedAt: now,
			UpdatedAt: now,
		}
		if _, _, err := s.store.CreateService(svc, "", ""); err != nil {
			t.Fatalf("CreateService rev-hs failed: %v", err)
		}
		if _, err := s.store.UpsertEndpoints(domain.EndpointsRecord{
			ServiceID: svc.ID,
			Namespace: domain.DefaultNamespace,
			Name:      svc.Name,
			ReadyAddresses: []domain.EndpointAddress{
				{ContainerID: "c1", NodeID: "n1", PodIP: "10.244.0.5", Hostname: hostname},
			},
		}, 0); err != nil {
			t.Fatalf("UpsertEndpoints rev-hs failed: %v", err)
		}
		return s
	}
	sHost0 := makeServerWithEndpointHost("web-0")
	sHost1 := makeServerWithEndpointHost("web-1")
	rev0, snap0 := sHost0.buildClusterServicesSnapshot(0)
	rev1, snap1 := sHost1.buildClusterServicesSnapshot(0)
	if rev0 == rev1 {
		t.Fatalf("expected different ServicesRevision when endpoint Hostname differs at same Endpoints.Version (both=%d)", rev0)
	}
	if len(snap0) != 1 || snap0[0].ReadyAddresses[0].Hostname != "web-0" ||
		len(snap1) != 1 || snap1[0].ReadyAddresses[0].Hostname != "web-1" {
		t.Fatalf("expected Hostname preserved in ClusterServices snapshot: snap0=%+v snap1=%+v", snap0, snap1)
	}
}
