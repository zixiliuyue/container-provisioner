package agent

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/runtime"
	"github.com/zixiliuyue/container-provisioner/internal/runtime/sim"
	"golang.org/x/net/dns/dnsmessage"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

type svcSyncFakeMaster struct {
	mu          sync.Mutex
	knownRevs   []uint64
	servicesRev uint64
	services    []apiv1.ServiceEndpointsSnapshot
}

func (m *svcSyncFakeMaster) RegisterNode(_ context.Context, req *apiv1.RegisterNodeReq) (*apiv1.RegisterNodeResp, error) {
	return &apiv1.RegisterNodeResp{
		Node:                domain.NodeRecord{ID: req.NodeID, Connectivity: domain.NodeReady},
		HeartbeatIntervalMs: 500,
		LeaseTTLMs:          5000,
	}, nil
}

func (m *svcSyncFakeMaster) Heartbeat(_ context.Context, req *apiv1.HeartbeatReq) (*apiv1.HeartbeatResp, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.knownRevs = append(m.knownRevs, req.KnownServicesRevision)
	resp := &apiv1.HeartbeatResp{
		LeaseExpiresAt:   time.Now().UTC().Add(5 * time.Second),
		ServicesRevision: m.servicesRev,
	}
	if m.servicesRev != req.KnownServicesRevision {
		resp.ClusterServices = append([]apiv1.ServiceEndpointsSnapshot(nil), m.services...)
	}
	return resp, nil
}

func (m *svcSyncFakeMaster) DeregisterNode(_ context.Context, _ *apiv1.DeregisterNodeReq) (*apiv1.DeregisterNodeResp, error) {
	return &apiv1.DeregisterNodeResp{Accepted: true}, nil
}

type captureSpecDriver struct {
	runtime.RuntimeDriver
	mu    sync.Mutex
	specs []runtime.ContainerSpec
}

func (d *captureSpecDriver) CreateAndStart(ctx context.Context, spec runtime.ContainerSpec) (runtime.RuntimeStatus, error) {
	d.mu.Lock()
	d.specs = append(d.specs, spec)
	d.mu.Unlock()
	return d.RuntimeDriver.CreateAndStart(ctx, spec)
}

func dnsQueryLocalA(t *testing.T, addr, name string) (dnsmessage.RCode, []string) {
	t.Helper()
	conn, err := net.DialTimeout("udp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial udp %s: %v", addr, err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	b := dnsmessage.NewBuilder(nil, dnsmessage.Header{ID: 7, RecursionDesired: true})
	_ = b.StartQuestions()
	_ = b.Question(dnsmessage.Question{
		Name:  dnsmessage.MustNewName(name),
		Type:  dnsmessage.TypeA,
		Class: dnsmessage.ClassINET,
	})
	raw, err := b.Finish()
	if err != nil {
		t.Fatalf("finish query: %v", err)
	}
	if _, err := conn.Write(raw); err != nil {
		t.Fatalf("write query: %v", err)
	}
	buf := make([]byte, 1024)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatalf("read resp: %v", err)
	}
	var msg dnsmessage.Message
	if err := msg.Unpack(buf[:n]); err != nil {
		t.Fatalf("unpack resp: %v", err)
	}
	var ips []string
	for _, ans := range msg.Answers {
		if a, ok := ans.Body.(*dnsmessage.AResource); ok {
			ips = append(ips, net.IP(a.A[:]).String())
		}
	}
	return msg.Header.RCode, ips
}

func TestAgentHeartbeatSyncsServicesWithoutReconcileLock(t *testing.T) {
	lis := bufconn.Listen(1024 * 1024)
	gs := grpc.NewServer()
	master := &svcSyncFakeMaster{
		servicesRev: 1,
		services: []apiv1.ServiceEndpointsSnapshot{
			{
				Service: domain.ServiceRecord{
					ID:        "svc-1",
					Namespace: "team-a",
					Name:      "api",
					ClusterIP: "10.96.0.77",
					Ports:     []domain.ServicePort{{Name: "http", Protocol: "tcp", Port: 80, TargetPort: 8080}},
				},
				ReadyAddresses: []domain.EndpointAddress{
					{ContainerID: "c1", NodeID: "node-1", HostIP: "127.0.0.1", HostPort: 18080, TargetPort: 8080},
				},
			},
		},
	}
	apiv1.RegisterAgentControlServiceServer(gs, master)
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()

	drv := sim.NewDriver(sim.SimConfig{})
	ag, err := New(Config{
		NodeID:     "node-1",
		MasterAddr: "passthrough:///bufconn",
		DialOpts: []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				return lis.DialContext(ctx)
			}),
		},
		DNS: &DNSConfig{
			Enabled:    true,
			ListenAddr: "127.0.0.1:0",
		},
		ServiceProxy: &ServiceProxyConfig{
			Enabled:              true,
			BindLocalhostForTest: true,
		},
	}, drv)
	if err != nil {
		t.Fatalf("agent.New failed: %v", err)
	}
	if ag.DNSServer() == nil || ag.ServiceProxy() == nil {
		t.Fatal("expected DNSServer and ServiceProxy initialized")
	}
	if err := ag.DNSServer().Start(context.Background()); err != nil {
		t.Fatalf("DNSServer.Start failed: %v", err)
	}
	defer ag.DNSServer().Stop()
	if err := ag.ServiceProxy().Start(context.Background()); err != nil {
		t.Fatalf("ServiceProxy.Start failed: %v", err)
	}
	defer ag.ServiceProxy().Stop()

	pool, err := apiv1.NewLeaderPool(ag.cfg.MasterAddrs, nil, ag.cfg.DialOpts, nil)
	if err != nil {
		t.Fatalf("NewLeaderPool failed: %v", err)
	}
	defer pool.Close()

	// 显式长期持有 reconcileMu，模拟慢镜像拉取或顽固容器 Stop，验证心跳仍立即同步服务快照。
	ag.reconcileMu.Lock()
	hbErr := ag.heartbeatOnce(context.Background(), pool)
	if hbErr != nil {
		ag.reconcileMu.Unlock()
		t.Fatalf("heartbeatOnce failed while reconcileMu held: %v", hbErr)
	}

	rcode, ips := dnsQueryLocalA(t, ag.DNSServer().Addr(), "api.team-a.svc.cluster.local.")
	if rcode != dnsmessage.RCodeSuccess || len(ips) != 1 || ips[0] != "10.96.0.77" {
		ag.reconcileMu.Unlock()
		t.Fatalf("expected DNS resolved 10.96.0.77 while reconcileMu held, got rcode=%v ips=%v", rcode, ips)
	}
	if _, ok := ag.ServiceProxy().ProxyEndpoint("svc-1", 80); !ok {
		ag.reconcileMu.Unlock()
		t.Fatal("expected ServiceProxy listener for svc-1:80 while reconcileMu held")
	}

	// 删除最后一个服务（rev=2, ClusterServices 为空）也必须生效并回传 KnownServicesRevision=1 -> 2。
	master.mu.Lock()
	master.servicesRev = 2
	master.services = nil
	master.mu.Unlock()
	if err := ag.heartbeatOnce(context.Background(), pool); err != nil {
		ag.reconcileMu.Unlock()
		t.Fatalf("second heartbeatOnce failed: %v", err)
	}
	ag.reconcileMu.Unlock()

	rcode, _ = dnsQueryLocalA(t, ag.DNSServer().Addr(), "api.team-a.svc.cluster.local.")
	if rcode != dnsmessage.RCodeNameError {
		t.Fatalf("expected NXDOMAIN after last service deleted, got %v", rcode)
	}
	if _, ok := ag.ServiceProxy().ProxyEndpoint("svc-1", 80); ok {
		t.Fatal("expected ServiceProxy listener removed after last service deleted")
	}

	master.mu.Lock()
	defer master.mu.Unlock()
	if len(master.knownRevs) != 2 || master.knownRevs[0] != 0 || master.knownRevs[1] != 1 {
		t.Fatalf("unexpected KnownServicesRevision sequence: %v, want [0 1]", master.knownRevs)
	}
}

func TestAgentPropagatesNamespaceToRuntimeSpec(t *testing.T) {
	capDrv := &captureSpecDriver{RuntimeDriver: sim.NewDriver(sim.SimConfig{})}
	ag, err := New(Config{
		NodeID:     "node-ns",
		MasterAddr: "127.0.0.1:19999",
	}, capDrv)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	ag.reconcileMu.Lock()
	ag.startNewAssignmentLocked(context.Background(), apiv1.ContainerAssignment{
		ContainerID: "c-ns",
		Epoch:       1,
		Namespace:   "team-b",
		Spec:        domain.ContainerSpec{Image: "busybox"},
	}, nil)
	ag.startNewAssignmentLocked(context.Background(), apiv1.ContainerAssignment{
		ContainerID: "c-default",
		Epoch:       1,
		Namespace:   "",
		Spec:        domain.ContainerSpec{Image: "busybox"},
	}, nil)
	ag.reconcileMu.Unlock()

	capDrv.mu.Lock()
	defer capDrv.mu.Unlock()
	if len(capDrv.specs) != 2 {
		t.Fatalf("expected 2 specs, got %d", len(capDrv.specs))
	}
	if capDrv.specs[0].Namespace != "team-b" {
		t.Fatalf("expected team-b namespace, got %q", capDrv.specs[0].Namespace)
	}
	if capDrv.specs[1].Namespace != domain.DefaultNamespace {
		t.Fatalf("expected default namespace when empty, got %q", capDrv.specs[1].Namespace)
	}
}

func TestServiceProxyDialAddrPrecedence(t *testing.T) {
	// 1. 本节点非 loopback PodIP 优先。
	if got := resolveEndpointDialAddr("node-1", domain.EndpointAddress{
		NodeID: "node-1", PodIP: "10.88.0.5", HostIP: "192.168.1.10", HostPort: 20001,
	}, 8080); got != "10.88.0.5:8080" {
		t.Fatalf("got %q, want 10.88.0.5:8080", got)
	}
	// 2. 本节点 loopback PodIP 跳过并优先选择 HostIP:HostPort（兼容同机多 ProcDriver）。
	if got := resolveEndpointDialAddr("node-1", domain.EndpointAddress{
		NodeID: "node-1", PodIP: "127.0.0.1", HostIP: "127.0.0.1", HostPort: 20002,
	}, 8080); got != "127.0.0.1:20002" {
		t.Fatalf("got %q, want 127.0.0.1:20002", got)
	}
	// 3. 跨节点走 HostIP:HostPort。
	if got := resolveEndpointDialAddr("node-1", domain.EndpointAddress{
		NodeID: "node-2", PodIP: "10.88.1.5", HostIP: "192.168.1.11", HostPort: 20003,
	}, 8080); got != "192.168.1.11:20003" {
		t.Fatalf("got %q, want 192.168.1.11:20003", got)
	}
	// 4. 本节点仅剩 loopback PodIP 且无 HostPort 时兜底拨号 PodIP:TargetPort。
	if got := resolveEndpointDialAddr("node-1", domain.EndpointAddress{
		NodeID: "node-1", PodIP: "127.0.0.1",
	}, 8080); got != "127.0.0.1:8080" {
		t.Fatalf("got %q, want 127.0.0.1:8080", got)
	}
	// 5. 跨节点无 HostIP/HostPort 时返回空（不可路由）。
	if got := resolveEndpointDialAddr("node-1", domain.EndpointAddress{
		NodeID: "node-2", PodIP: "10.88.1.5",
	}, 8080); got != "" {
		t.Fatalf("got %q, want empty", got)
	}
}

type stopHookDriver struct {
	runtime.RuntimeDriver
	onStop func()
}

func (d *stopHookDriver) Stop(ctx context.Context, id string, grace time.Duration) error {
	if d.onStop != nil {
		d.onStop()
	}
	return d.RuntimeDriver.Stop(ctx, id, grace)
}

func TestAgentRunShutdownStopsDataPlaneAfterContainers(t *testing.T) {
	lis := bufconn.Listen(1024 * 1024)
	gs := grpc.NewServer()
	master := &svcSyncFakeMaster{
		servicesRev: 1,
		services: []apiv1.ServiceEndpointsSnapshot{
			{
				Service: domain.ServiceRecord{
					ID:        "svc-run",
					Namespace: "default",
					Name:      "web",
					ClusterIP: "10.96.0.88",
					Ports:     []domain.ServicePort{{Name: "http", Protocol: "tcp", Port: 80, TargetPort: 8080}},
				},
			},
		},
	}
	apiv1.RegisterAgentControlServiceServer(gs, master)
	go func() { _ = gs.Serve(lis) }()
	defer gs.Stop()

	var (
		ag           *Agent
		stopObserved bool
		dnsAlive     bool
		proxyAlive   bool
		checkMu      sync.Mutex
	)
	drv := &stopHookDriver{
		RuntimeDriver: sim.NewDriver(sim.SimConfig{}),
		onStop: func() {
			checkMu.Lock()
			defer checkMu.Unlock()
			if stopObserved || ag == nil {
				return
			}
			stopObserved = true
			if ag.DNSServer() != nil && ag.DNSServer().Addr() != "" {
				rcode, ips := dnsQueryLocalA(t, ag.DNSServer().Addr(), "web.default.svc.cluster.local.")
				dnsAlive = rcode == dnsmessage.RCodeSuccess && len(ips) == 1 && ips[0] == "10.96.0.88"
			}
			if ag.ServiceProxy() != nil {
				_, proxyAlive = ag.ServiceProxy().ProxyEndpoint("svc-run", 80)
			}
		},
	}

	var err error
	ag, err = New(Config{
		NodeID:     "node-shutdown",
		MasterAddr: "passthrough:///bufconn",
		DialOpts: []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				return lis.DialContext(ctx)
			}),
		},
		DNS: &DNSConfig{
			Enabled:    true,
			ListenAddr: "127.0.0.1:0",
		},
		ServiceProxy: &ServiceProxyConfig{
			Enabled:              true,
			BindLocalhostForTest: true,
		},
	}, drv)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- ag.Run(ctx) }()

	// 等待首拍心跳将 Service 同步进 DNS 与 ServiceProxy，再插入托管容器验证优雅停机顺序。
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if ag.knownServicesRev.Load() == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if ag.knownServicesRev.Load() != 1 {
		cancel()
		<-done
		t.Fatal("timed out waiting for Agent.Run to sync services")
	}

	ag.reconcileMu.Lock()
	ag.startNewAssignmentLocked(context.Background(), apiv1.ContainerAssignment{
		ContainerID: "c-live",
		Epoch:       1,
		Spec:        domain.ContainerSpec{Image: "busybox"},
	}, nil)
	ag.reconcileMu.Unlock()

	cancel()
	if runErr := <-done; runErr != nil {
		t.Fatalf("Agent.Run failed: %v", runErr)
	}

	checkMu.Lock()
	defer checkMu.Unlock()
	if !stopObserved || !dnsAlive || !proxyAlive {
		t.Fatalf("expected DNS and ServiceProxy alive during container stop: observed=%v dns=%v proxy=%v",
			stopObserved, dnsAlive, proxyAlive)
	}
	if _, ok := ag.ServiceProxy().ProxyEndpoint("svc-run", 80); ok {
		t.Fatal("expected ServiceProxy listener closed after Agent.Run returned")
	}
	if conn, dialErr := net.DialTimeout("tcp", ag.DNSServer().Addr(), 150*time.Millisecond); dialErr == nil {
		_ = conn.Close()
		t.Fatal("expected DNS TCP listener closed after Agent.Run returned")
	}
}
