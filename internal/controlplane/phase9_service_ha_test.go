package controlplane_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/agent"
	"github.com/zixiliuyue/container-provisioner/internal/controlplane"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"github.com/zixiliuyue/container-provisioner/internal/runtime"
	"github.com/zixiliuyue/container-provisioner/internal/runtime/sim"
	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
	"golang.org/x/net/dns/dnsmessage"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
)

// 本文件在 package controlplane_test 下组装真实的 3 节点 mTLS Raft 控制面、
// 真实 agent.Agent（含 DNSServer 与 ServiceProxy）以及真实本地 HTTP 后端，
// 验证 Phase 9 服务发现、Cluster DNS、零丢包滚动发布与多租户 RBAC 隔离闭环。

const phase9TestServiceCIDR = "10.97.0.0/24"

type phase9MasterNode struct {
	id      string
	addr    string
	lis     net.Listener
	srv     *controlplane.Server
	cancel  context.CancelFunc
	done    chan error
	stopped atomic.Bool
}

func (n *phase9MasterNode) stop() {
	if n.stopped.Swap(true) {
		return
	}
	if n.cancel != nil {
		n.cancel()
	}
	if n.srv != nil {
		n.srv.Stop()
	}
	if n.lis != nil {
		_ = n.lis.Close()
	}
	if n.done != nil {
		select {
		case <-n.done:
		case <-time.After(5 * time.Second):
		}
		n.done = nil
	}
}

type phase9AgentWorker struct {
	nodeID string
	ag     *agent.Agent
	drv    *httpBackendSimDriver
	cancel context.CancelFunc
	done   chan error
	closed atomic.Bool
}

func (w *phase9AgentWorker) stop() {
	if w.closed.Swap(true) {
		return
	}
	if w.cancel != nil {
		w.cancel()
	}
	if w.done != nil {
		select {
		case <-w.done:
		case <-time.After(5 * time.Second):
		}
		w.done = nil
	}
	if w.drv != nil {
		w.drv.closeAll()
	}
}

type phase9HACluster struct {
	t       *testing.T
	pki     *tlsx.TestPKI
	masters []*phase9MasterNode
	addrs   []string
	workers []*phase9AgentWorker
}

func newPhase9HACluster(t *testing.T, rbacCfg controlplane.RBACConfig) *phase9HACluster {
	t.Helper()
	masterIDs := []string{"m1", "m2", "m3"}
	workerIDs := []string{"worker-1", "worker-2"}
	pki := tlsx.GenerateTestPKI(t, masterIDs, workerIDs, []string{"127.0.0.1"})

	listeners := make([]net.Listener, len(masterIDs))
	addrs := make([]string, len(masterIDs))
	peers := make([]raft.Peer, len(masterIDs))
	for i, id := range masterIDs {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen %s: %v", id, err)
		}
		listeners[i] = lis
		addrs[i] = lis.Addr().String()
		peers[i] = raft.Peer{ID: id, Address: addrs[i]}
	}

	masters := make([]*phase9MasterNode, len(masterIDs))
	for i, id := range masterIDs {
		pair := pki.MasterCerts[id]
		srv, err := controlplane.New(controlplane.Config{
			NodeID:                id,
			Peers:                 peers,
			ListenAddr:            addrs[i],
			DataDir:               t.TempDir(),
			Strategy:              domain.StrategySpread,
			ServiceCIDR:           phase9TestServiceCIDR,
			HeartbeatInterval:     150 * time.Millisecond,
			LeaseTTL:              6 * time.Second,
			ReconcileInterval:     40 * time.Millisecond,
			SnapshotThreshold:     64,
			RaftElectionTimeout:   300 * time.Millisecond,
			RaftHeartbeatInterval: 75 * time.Millisecond,
			TLS: &tlsx.Config{
				CAFile:            pki.CACertPath,
				CertFile:          pair.CertPath,
				KeyFile:           pair.KeyPath,
				RequireClientCert: true,
				AllowedClientOUs:  []string{tlsx.RoleMaster, tlsx.RoleAgent, tlsx.RoleCLI},
			},
			RBAC: rbacCfg,
		})
		if err != nil {
			for _, prev := range masters {
				if prev != nil {
					prev.stop()
				}
			}
			for j := i; j < len(listeners); j++ {
				_ = listeners[j].Close()
			}
			t.Fatalf("controlplane.New(%s): %v", id, err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func(s *controlplane.Server, l net.Listener) {
			done <- s.ServeListener(ctx, l)
		}(srv, listeners[i])
		masters[i] = &phase9MasterNode{
			id:     id,
			addr:   addrs[i],
			lis:    listeners[i],
			srv:    srv,
			cancel: cancel,
			done:   done,
		}
	}

	c := &phase9HACluster{t: t, pki: pki, masters: masters, addrs: addrs}
	// 先注册 master 清理，后注册 worker 清理，借助 t.Cleanup LIFO 确保 Agent 先下线再停 Raft 集群。
	t.Cleanup(func() {
		for _, m := range c.masters {
			if m != nil {
				m.stop()
			}
		}
	})
	return c
}

func (c *phase9HACluster) waitLeader(excludeID string, timeout time.Duration) *phase9MasterNode {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, m := range c.masters {
			if m == nil || m.stopped.Load() || m.id == excludeID {
				continue
			}
			if m.srv.RaftStatus().Role == raft.RoleLeader {
				return m
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	c.t.Fatalf("timed out waiting for raft leader (exclude=%s)", excludeID)
	return nil
}

func (c *phase9HACluster) newClientPool(certPath, keyPath string) *apiv1.LeaderPool {
	c.t.Helper()
	pool, err := apiv1.NewLeaderPool(c.addrs, &tlsx.Config{
		CAFile:   c.pki.CACertPath,
		CertFile: certPath,
		KeyFile:  keyPath,
	}, nil, nil)
	if err != nil {
		c.t.Fatalf("NewLeaderPool: %v", err)
	}
	c.t.Cleanup(func() { _ = pool.Close() })
	return pool
}

func (c *phase9HACluster) startAgent(nodeID string, ipSubnetOctet byte, portStart, portEnd int32, dnsUpstreams []string, drainBeforeStop time.Duration) *phase9AgentWorker {
	c.t.Helper()
	pair := c.pki.AgentCerts[nodeID]
	drv := newHTTPBackendSimDriver(ipSubnetOctet, portStart, portEnd, drainBeforeStop)
	ag, err := agent.New(agent.Config{
		NodeID:         nodeID,
		MasterAddrs:    c.addrs,
		ListenAddr:     "127.0.0.1:0",
		Capacity:       domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 8192},
		PortRangeStart: portStart,
		PortRangeEnd:   portEnd,
		Labels:         map[string]string{"node": nodeID},
		ServerTLS: &tlsx.Config{
			CAFile:            c.pki.CACertPath,
			CertFile:          pair.CertPath,
			KeyFile:           pair.KeyPath,
			RequireClientCert: true,
			AllowedClientOUs:  []string{tlsx.RoleMaster},
		},
		ClientTLS: &tlsx.Config{
			CAFile:   c.pki.CACertPath,
			CertFile: pair.CertPath,
			KeyFile:  pair.KeyPath,
		},
		DNS: &agent.DNSConfig{
			Enabled:         true,
			ListenAddr:      "127.0.0.1:0",
			UpstreamServers: dnsUpstreams,
			ClusterDomain:   domain.ClusterDomain,
		},
		ServiceProxy: &agent.ServiceProxyConfig{
			Enabled:              true,
			NodeID:               nodeID,
			BindLocalhostForTest: true,
			DialTimeout:          250 * time.Millisecond,
		},
	}, drv)
	if err != nil {
		drv.closeAll()
		c.t.Fatalf("agent.New(%s): %v", nodeID, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- ag.Run(ctx)
	}()
	w := &phase9AgentWorker{nodeID: nodeID, ag: ag, drv: drv, cancel: cancel, done: done}
	c.workers = append(c.workers, w)
	c.t.Cleanup(w.stop)

	waitPhase9(c.t, 8*time.Second, fmt.Sprintf("agent %s DNSServer started", nodeID), func() bool {
		return ag.DNSServer() != nil && ag.DNSServer().Addr() != ""
	})
	return w
}

type simHTTPContainer struct {
	podIP     string
	srv       *http.Server
	listeners []net.Listener
}

// httpBackendSimDriver 在 sim.Driver 之上为每个模拟容器分配独立的 127.0.<subnet>.<n> 回环 PodIP
// 并启动真实本地 HTTP 服务（同时绑定 PodIP:TargetPort 与 127.0.0.1:HostPort），
// 从而让真实 ReadinessProbe、本机 PodIP 直连和跨节点 HostIP:HostPort 转发在同一单测进程内闭环运行。
type httpBackendSimDriver struct {
	*sim.Driver
	subnetOctet     byte
	drainBeforeStop time.Duration
	nextHostOctet   atomic.Uint32

	mu      sync.Mutex
	entries map[string]*simHTTPContainer
	podIPs  map[string]string
}

func newHTTPBackendSimDriver(subnetOctet byte, portStart, portEnd int32, drainBeforeStop time.Duration) *httpBackendSimDriver {
	d := &httpBackendSimDriver{
		Driver: sim.NewDriver(sim.SimConfig{
			PortAllocator: runtime.NewPortAllocator(portStart, portEnd, true),
		}),
		subnetOctet:     subnetOctet,
		drainBeforeStop: drainBeforeStop,
		entries:         make(map[string]*simHTTPContainer),
		podIPs:          make(map[string]string),
	}
	d.nextHostOctet.Store(1)
	return d
}

func (d *httpBackendSimDriver) allocPodIP() string {
	n := d.nextHostOctet.Add(1)
	// 单测试生命周期远小于 250 个容器；取模仅作防御性边界保护且避开 .0/.1/.255。
	host := byte((n-2)%250 + 2)
	return fmt.Sprintf("127.0.%d.%d", d.subnetOctet, host)
}

func (d *httpBackendSimDriver) CreateAndStart(ctx context.Context, spec runtime.ContainerSpec) (runtime.RuntimeStatus, error) {
	st, err := d.Driver.CreateAndStart(ctx, spec)
	if err != nil {
		return st, err
	}
	podIP := d.allocPodIP()
	body := backendBodyFromImage(spec.Image)
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "ok")
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-Container-ID", spec.ID)
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, body)
	})
	httpSrv := &http.Server{Handler: mux}

	var listeners []net.Listener
	cleanupListeners := func() {
		_ = httpSrv.Close()
		for _, ln := range listeners {
			_ = ln.Close()
		}
	}

	for _, pm := range st.AssignedPorts {
		norm := pm.Normalized()
		if norm.Protocol != "tcp" {
			continue
		}
		podLn, err := net.Listen("tcp", net.JoinHostPort(podIP, strconv.Itoa(int(norm.ContainerPort))))
		if err != nil {
			cleanupListeners()
			_ = d.Driver.Remove(context.Background(), spec.ID)
			return runtime.RuntimeStatus{}, fmt.Errorf("bind pod backend %s:%d: %w", podIP, norm.ContainerPort, err)
		}
		listeners = append(listeners, podLn)
		go func(l net.Listener) {
			_ = httpSrv.Serve(l)
		}(podLn)

		if norm.HostPort > 0 {
			hostLn, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(int(norm.HostPort))))
			if err != nil {
				cleanupListeners()
				_ = d.Driver.Remove(context.Background(), spec.ID)
				return runtime.RuntimeStatus{}, fmt.Errorf("bind host backend 127.0.0.1:%d: %w", norm.HostPort, err)
			}
			listeners = append(listeners, hostLn)
			go func(l net.Listener) {
				_ = httpSrv.Serve(l)
			}(hostLn)
		}
	}

	d.mu.Lock()
	d.entries[spec.ID] = &simHTTPContainer{podIP: podIP, srv: httpSrv, listeners: listeners}
	d.podIPs[spec.ID] = podIP
	d.mu.Unlock()

	st.IPAddress = podIP
	return st, nil
}

func (d *httpBackendSimDriver) Inspect(ctx context.Context, id string) (runtime.RuntimeStatus, error) {
	st, err := d.Driver.Inspect(ctx, id)
	if err != nil {
		return st, err
	}
	d.mu.Lock()
	podIP := d.podIPs[id]
	d.mu.Unlock()
	if podIP != "" {
		st.IPAddress = podIP
	}
	return st, nil
}

func (d *httpBackendSimDriver) Stop(ctx context.Context, id string, gracePeriod time.Duration) error {
	d.mu.Lock()
	entry := d.entries[id]
	delete(d.entries, id)
	d.mu.Unlock()

	if entry != nil {
		// 模拟真实容器收到 SIGTERM 后的短优雅排空窗口，使节点 ServiceProxy 在下一次心跳前完成摘流，
		// 同时依赖 Shutdown 排空在途请求以杜绝连接重置。
		if d.drainBeforeStop > 0 {
			timer := time.NewTimer(d.drainBeforeStop)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
			}
		}
		timeout := gracePeriod
		if timeout <= 0 || timeout > time.Second {
			timeout = time.Second
		}
		shCtx, cancel := context.WithTimeout(context.Background(), timeout)
		_ = entry.srv.Shutdown(shCtx)
		cancel()
		for _, ln := range entry.listeners {
			_ = ln.Close()
		}
	}
	return d.Driver.Stop(ctx, id, gracePeriod)
}

func (d *httpBackendSimDriver) Remove(ctx context.Context, id string) error {
	d.mu.Lock()
	entry := d.entries[id]
	delete(d.entries, id)
	delete(d.podIPs, id)
	d.mu.Unlock()

	if entry != nil {
		_ = entry.srv.Close()
		for _, ln := range entry.listeners {
			_ = ln.Close()
		}
	}
	return d.Driver.Remove(ctx, id)
}

func (d *httpBackendSimDriver) closeAll() {
	d.mu.Lock()
	entries := make([]*simHTTPContainer, 0, len(d.entries))
	for id, e := range d.entries {
		entries = append(entries, e)
		delete(d.entries, id)
	}
	d.podIPs = make(map[string]string)
	d.mu.Unlock()

	for _, e := range entries {
		_ = e.srv.Close()
		for _, ln := range e.listeners {
			_ = ln.Close()
		}
	}
}

func backendBodyFromImage(image string) string {
	switch {
	case strings.Contains(image, ":v2"):
		return "v2"
	case strings.Contains(image, ":v1"):
		return "v1"
	default:
		return image
	}
}

type mockUpstreamDNS struct {
	pc   net.PacketConn
	addr string
	hits atomic.Int32
	done chan struct{}
}

func startMockUpstreamDNS(t *testing.T, answerIP [4]byte) *mockUpstreamDNS {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock upstream dns: %v", err)
	}
	m := &mockUpstreamDNS{
		pc:   pc,
		addr: pc.LocalAddr().String(),
		done: make(chan struct{}),
	}
	go func() {
		defer close(m.done)
		buf := make([]byte, 4096)
		for {
			n, remote, err := pc.ReadFrom(buf)
			if err != nil {
				return
			}
			m.hits.Add(1)
			var req dnsmessage.Message
			if err := req.Unpack(buf[:n]); err != nil || len(req.Questions) == 0 {
				continue
			}
			q := req.Questions[0]
			b := dnsmessage.NewBuilder(nil, dnsmessage.Header{
				ID:                 req.Header.ID,
				Response:           true,
				RecursionAvailable: true,
				RCode:              dnsmessage.RCodeSuccess,
			})
			_ = b.StartQuestions()
			_ = b.Question(q)
			_ = b.StartAnswers()
			_ = b.AResource(dnsmessage.ResourceHeader{
				Name:  q.Name,
				Type:  dnsmessage.TypeA,
				Class: dnsmessage.ClassINET,
				TTL:   60,
			}, dnsmessage.AResource{A: answerIP})
			resp, err := b.Finish()
			if err != nil {
				continue
			}
			_, _ = pc.WriteTo(resp, remote)
		}
	}()
	t.Cleanup(func() {
		_ = pc.Close()
		<-m.done
	})
	return m
}

func queryDNSUDP(t *testing.T, addr, name string, qtype dnsmessage.Type) dnsmessage.Message {
	t.Helper()
	conn, err := net.DialTimeout("udp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial dns udp %s: %v", addr, err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))

	b := dnsmessage.NewBuilder(nil, dnsmessage.Header{ID: 42, RecursionDesired: true})
	_ = b.StartQuestions()
	_ = b.Question(dnsmessage.Question{
		Name:  dnsmessage.MustNewName(name),
		Type:  qtype,
		Class: dnsmessage.ClassINET,
	})
	raw, err := b.Finish()
	if err != nil {
		t.Fatalf("pack dns query %s: %v", name, err)
	}
	if _, err := conn.Write(raw); err != nil {
		t.Fatalf("write dns query %s: %v", name, err)
	}
	buf := make([]byte, 4096)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatalf("read dns response %s: %v", name, err)
	}
	var msg dnsmessage.Message
	if err := msg.Unpack(buf[:n]); err != nil {
		t.Fatalf("unpack dns response %s: %v", name, err)
	}
	return msg
}

func extractDNSA(msg dnsmessage.Message) []string {
	var ips []string
	for _, ans := range msg.Answers {
		if a, ok := ans.Body.(*dnsmessage.AResource); ok {
			ips = append(ips, net.IP(a.A[:]).String())
		}
	}
	return ips
}

func httpGetBody(client *http.Client, url string) (int, string, error) {
	resp, err := client.Get(url)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, "", err
	}
	return resp.StatusCode, string(body), nil
}

func waitPhase9(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func phase9Int32Ptr(v int32) *int32 {
	return &v
}

func phase9RollingStrategy(maxSurge, maxUnavailable int32) domain.DeploymentStrategy {
	return domain.DeploymentStrategy{
		Type: domain.StrategyRollingUpdate,
		RollingUpdate: &domain.RollingUpdateStrategy{
			MaxSurge:       phase9Int32Ptr(maxSurge),
			MaxUnavailable: phase9Int32Ptr(maxUnavailable),
		},
	}
}

func waitNodesReady(t *testing.T, pool *apiv1.LeaderPool, want int) {
	t.Helper()
	ctx := context.Background()
	waitPhase9(t, 10*time.Second, fmt.Sprintf("%d Ready nodes", want), func() bool {
		var resp *apiv1.ListNodesResp
		err := pool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = client.ListNodes(callCtx, &apiv1.ListNodesReq{}, opts...)
			return e
		})
		if err != nil || resp == nil {
			return false
		}
		ready := 0
		for _, n := range resp.Nodes {
			if n.Connectivity == domain.NodeReady {
				ready++
			}
		}
		return ready == want
	})
}

func allocFreeLoopbackPort(t *testing.T) int32 {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("alloc free port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return int32(port)
}

// TestPhase9ClusterDNSAndHeadlessE2E 验证真实 3 节点 mTLS Raft + 2 Agent 下
// 心跳快照同步、ClusterIP A/SRV、Headless 多 A 轮询、集群 NXDOMAIN 拦截（不泄漏上游）与外部域名转发。
func TestPhase9ClusterDNSAndHeadlessE2E(t *testing.T) {
	ctx := context.Background()
	cluster := newPhase9HACluster(t, controlplane.RBACConfig{})
	cluster.waitLeader("", 10*time.Second)

	upstream := startMockUpstreamDNS(t, [4]byte{203, 0, 113, 55})
	w1 := cluster.startAgent("worker-1", 21, 24000, 24199, []string{upstream.addr}, 50*time.Millisecond)
	w2 := cluster.startAgent("worker-2", 22, 24200, 24399, []string{upstream.addr}, 50*time.Millisecond)

	cliPool := cluster.newClientPool(cluster.pki.CLICert.CertPath, cluster.pki.CLICert.KeyPath)
	waitNodesReady(t, cliPool, 2)

	apiPort := allocFreeLoopbackPort(t)
	dbPort := allocFreeLoopbackPort(t)

	// 创建 ClusterIP Service（从自定义 ServiceCIDR 10.97.0.0/24 分配）与 Headless Service（ClusterIP="None"）。
	apiSvcResp, err := cliPool.CreateService(ctx, &apiv1.CreateServiceReq{
		IdempotencyKey: "p9-dns-api-svc",
		Name:           "api",
		Ports:          []domain.ServicePort{{Name: "http", Protocol: "tcp", Port: 80, TargetPort: apiPort}},
		Selector:       map[string]string{"app": "api"},
	})
	if err != nil {
		t.Fatalf("CreateService api: %v", err)
	}
	if !strings.HasPrefix(apiSvcResp.Service.ClusterIP, "10.97.0.") {
		t.Fatalf("expected api ClusterIP in 10.97.0.0/24, got %q", apiSvcResp.Service.ClusterIP)
	}
	if _, err := cliPool.CreateService(ctx, &apiv1.CreateServiceReq{
		IdempotencyKey: "p9-dns-db-svc",
		Name:           "db",
		ClusterIP:      domain.ClusterIPNone,
		Ports:          []domain.ServicePort{{Name: "pg", Protocol: "tcp", Port: 5432, TargetPort: dbPort}},
		Selector:       map[string]string{"app": "db"},
	}); err != nil {
		t.Fatalf("CreateService db headless: %v", err)
	}

	// 分别启动 1 个 api 后端与 2 个 db 后端，确保 Headless Service 拥有 2 个不同 PodIP。
	if _, err := cliPool.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		IdempotencyKey: "p9-dns-api-dep",
		Name:           "api",
		Replicas:       1,
		Strategy:       phase9RollingStrategy(1, 0),
		Template: domain.ContainerSpec{
			Image:     "api:v1",
			Labels:    map[string]string{"app": "api"},
			Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 128},
			Ports:     []domain.PortMapping{{ContainerPort: apiPort, Protocol: "tcp"}},
			ReadinessProbe: &domain.ProbeSpec{
				Type: domain.ProbeHTTP, Port: apiPort, Path: "/healthz", Period: 50 * time.Millisecond, Timeout: 500 * time.Millisecond, SuccessThreshold: 1,
			},
		},
	}); err != nil {
		t.Fatalf("CreateDeployment api: %v", err)
	}
	if _, err := cliPool.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		IdempotencyKey: "p9-dns-db-dep",
		Name:           "db",
		Replicas:       2,
		Strategy:       phase9RollingStrategy(1, 0),
		Template: domain.ContainerSpec{
			Image:     "db:v1",
			Labels:    map[string]string{"app": "db"},
			Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 128},
			Ports:     []domain.PortMapping{{ContainerPort: dbPort, Protocol: "tcp"}},
			ReadinessProbe: &domain.ProbeSpec{
				Type: domain.ProbeHTTP, Port: dbPort, Path: "/healthz", Period: 50 * time.Millisecond, Timeout: 500 * time.Millisecond, SuccessThreshold: 1,
			},
		},
	}); err != nil {
		t.Fatalf("CreateDeployment db: %v", err)
	}

	var wantPodIPs []string
	waitPhase9(t, 12*time.Second, "api(1) and db(2) endpoints Ready", func() bool {
		apiEp, errA := cliPool.GetEndpoints(ctx, &apiv1.GetEndpointsReq{ServiceID: "api"})
		dbEp, errD := cliPool.GetEndpoints(ctx, &apiv1.GetEndpointsReq{ServiceID: "db"})
		if errA != nil || errD != nil || len(apiEp.Endpoints.ReadyAddresses) != 1 || len(dbEp.Endpoints.ReadyAddresses) != 2 {
			return false
		}
		wantPodIPs = []string{dbEp.Endpoints.ReadyAddresses[0].PodIP, dbEp.Endpoints.ReadyAddresses[1].PodIP}
		sort.Strings(wantPodIPs)
		return wantPodIPs[0] != "" && wantPodIPs[1] != "" && wantPodIPs[0] != wantPodIPs[1]
	})

	// 等待两个 Worker 节点都通过心跳 KnownServicesRevision 同步到完整服务快照。
	for _, w := range []*phase9AgentWorker{w1, w2} {
		dnsAddr := w.ag.DNSServer().Addr()
		waitPhase9(t, 8*time.Second, fmt.Sprintf("%s DNS synced api & db", w.nodeID), func() bool {
			apiMsg := queryDNSUDP(t, dnsAddr, "api.default.svc.cluster.local.", dnsmessage.TypeA)
			dbMsg := queryDNSUDP(t, dnsAddr, "db.default.svc.cluster.local.", dnsmessage.TypeA)
			return apiMsg.Header.RCode == dnsmessage.RCodeSuccess &&
				len(extractDNSA(apiMsg)) == 1 &&
				dbMsg.Header.RCode == dnsmessage.RCodeSuccess &&
				len(extractDNSA(dbMsg)) == 2
		})
	}

	dnsAddr := w1.ag.DNSServer().Addr()
	// 1) ClusterIP A 记录。
	apiA := queryDNSUDP(t, dnsAddr, "api.default.svc.cluster.local.", dnsmessage.TypeA)
	if got := extractDNSA(apiA); len(got) != 1 || got[0] != apiSvcResp.Service.ClusterIP {
		t.Fatalf("api A mismatch: got=%v want=[%s]", got, apiSvcResp.Service.ClusterIP)
	}

	// 2) Headless 多 A 记录与轮询旋转。
	dbFirst := extractDNSA(queryDNSUDP(t, dnsAddr, "db.default.svc.cluster.local.", dnsmessage.TypeA))
	dbSecond := extractDNSA(queryDNSUDP(t, dnsAddr, "db.default.svc.cluster.local.", dnsmessage.TypeA))
	sortedFirst := append([]string(nil), dbFirst...)
	sort.Strings(sortedFirst)
	if len(dbFirst) != 2 || sortedFirst[0] != wantPodIPs[0] || sortedFirst[1] != wantPodIPs[1] {
		t.Fatalf("headless db A mismatch: got=%v want=%v", dbFirst, wantPodIPs)
	}
	if dbFirst[0] == dbSecond[0] {
		t.Fatalf("expected headless A rotation across queries, first=%v second=%v", dbFirst, dbSecond)
	}

	// 3) SRV 记录（_http._tcp.api.default.svc.cluster.local.）。
	srvMsg := queryDNSUDP(t, dnsAddr, "_http._tcp.api.default.svc.cluster.local.", dnsmessage.TypeSRV)
	if srvMsg.Header.RCode != dnsmessage.RCodeSuccess || len(srvMsg.Answers) != 1 {
		t.Fatalf("expected 1 SRV answer for api, got rcode=%v answers=%d", srvMsg.Header.RCode, len(srvMsg.Answers))
	}
	srv, ok := srvMsg.Answers[0].Body.(*dnsmessage.SRVResource)
	if !ok || srv.Port != 80 || srv.Target.String() != "api.default.svc.cluster.local." {
		t.Fatalf("unexpected SRV answer: %+v", srvMsg.Answers[0].Body)
	}

	// 4) 未知集群域名返回 NXDOMAIN 且绝不穿透上游 mock DNS。
	missingMsg := queryDNSUDP(t, dnsAddr, "missing.default.svc.cluster.local.", dnsmessage.TypeA)
	if missingMsg.Header.RCode != dnsmessage.RCodeNameError {
		t.Fatalf("expected NXDOMAIN for missing cluster domain, got %v", missingMsg.Header.RCode)
	}
	if hits := upstream.hits.Load(); hits != 0 {
		t.Fatalf("unknown cluster domain leaked to upstream DNS (hits=%d)", hits)
	}

	// 5) 非集群域名正常转发至上游 mock DNS。
	extMsg := queryDNSUDP(t, dnsAddr, "example.com.", dnsmessage.TypeA)
	if extMsg.Header.RCode != dnsmessage.RCodeSuccess {
		t.Fatalf("expected Success for example.com., got %v", extMsg.Header.RCode)
	}
	if got := extractDNSA(extMsg); len(got) != 1 || got[0] != "203.0.113.55" {
		t.Fatalf("unexpected forwarded A answer for example.com.: %v", got)
	}
	if hits := upstream.hits.Load(); hits == 0 {
		t.Fatal("expected example.com. query to hit mock upstream DNS")
	}

	// 6) 顺带验证 worker-1 ServiceProxy 可稳定代理流量至真实 api 后端。
	var proxyAddr string
	waitPhase9(t, 5*time.Second, "worker-1 ServiceProxy api endpoint", func() bool {
		var ok bool
		proxyAddr, ok = w1.ag.ServiceProxy().ProxyEndpoint("default/api", 80)
		return ok
	})
	httpClient := &http.Client{Timeout: time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	code, body, err := httpGetBody(httpClient, "http://"+proxyAddr+"/")
	if err != nil || code != http.StatusOK || body != "v1" {
		t.Fatalf("ServiceProxy api GET failed: code=%d body=%q err=%v", code, body, err)
	}
}

// TestPhase9HAServiceZeroLossRollingUpdateAndFailover 覆盖 Review Focus #3：
// 在 3 节点 mTLS Raft 集群执行 RollingUpdate(MaxSurge=1, MaxUnavailable=0) 并中途强杀 Leader，
// 持续高频请求单个不变的 ServiceProxy VIP 监听器，断言零失败、零端口变化且流量平滑切换至 v2。
func TestPhase9HAServiceZeroLossRollingUpdateAndFailover(t *testing.T) {
	ctx := context.Background()
	cluster := newPhase9HACluster(t, controlplane.RBACConfig{})
	oldLeader := cluster.waitLeader("", 10*time.Second)

	// 为模拟容器设置 300ms 优雅排空延迟，覆盖心跳快照下发周期，叠加 ServiceProxy 故障转移实现零丢包。
	w1 := cluster.startAgent("worker-1", 31, 24400, 24599, nil, 300*time.Millisecond)
	_ = cluster.startAgent("worker-2", 32, 24600, 24799, nil, 300*time.Millisecond)

	cliPool := cluster.newClientPool(cluster.pki.CLICert.CertPath, cluster.pki.CLICert.KeyPath)
	waitNodesReady(t, cliPool, 2)

	targetPort := allocFreeLoopbackPort(t)
	strategy := phase9RollingStrategy(1, 0)
	depResp, err := cliPool.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		IdempotencyKey: "p9-ha-web-dep",
		Name:           "web",
		Replicas:       2,
		Strategy:       strategy,
		Template: domain.ContainerSpec{
			Image:     "app:v1",
			Labels:    map[string]string{"app": "web"},
			Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 128},
			Ports:     []domain.PortMapping{{ContainerPort: targetPort, Protocol: "tcp"}},
			ReadinessProbe: &domain.ProbeSpec{
				Type:             domain.ProbeHTTP,
				Port:             targetPort,
				Path:             "/healthz",
				Period:           50 * time.Millisecond,
				Timeout:          500 * time.Millisecond,
				SuccessThreshold: 1,
				FailureThreshold: 2,
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateDeployment web v1: %v", err)
	}
	if _, err := cliPool.CreateService(ctx, &apiv1.CreateServiceReq{
		IdempotencyKey: "p9-ha-web-svc",
		Name:           "web-svc",
		Ports:          []domain.ServicePort{{Name: "http", Protocol: "tcp", Port: 80, TargetPort: targetPort}},
		Selector:       map[string]string{"app": "web"},
	}); err != nil {
		t.Fatalf("CreateService web-svc: %v", err)
	}

	var v1CtrIDs = make(map[string]struct{})
	waitPhase9(t, 12*time.Second, "web v1 Ready=2 and Endpoints=2", func() bool {
		d, errD := cliPool.GetDeployment(ctx, &apiv1.GetDeploymentReq{ID: depResp.Deployment.ID})
		ep, errE := cliPool.GetEndpoints(ctx, &apiv1.GetEndpointsReq{ServiceID: "web-svc"})
		if errD != nil || errE != nil {
			return false
		}
		if d.Deployment.Status.ReadyReplicas != 2 || len(ep.Endpoints.ReadyAddresses) != 2 {
			return false
		}
		v1CtrIDs = make(map[string]struct{}, 2)
		for _, a := range ep.Endpoints.ReadyAddresses {
			v1CtrIDs[a.ContainerID] = struct{}{}
		}
		return true
	})

	// 仅在初始化解析一次代理监听地址；整个滚动发布与切主期间该 VIP 监听端口必须保持恒定。
	var proxyAddr string
	waitPhase9(t, 8*time.Second, "worker-1 ServiceProxy web-svc endpoint", func() bool {
		var ok bool
		proxyAddr, ok = w1.ag.ServiceProxy().ProxyEndpoint("default/web-svc", 80)
		return ok
	})

	// 启动高频短连接压测协程，确保每次请求都经由 ServiceProxy 新建 TCP 连接并触发实时负载均衡。
	trafficCtx, stopTraffic := context.WithCancel(ctx)
	var (
		statMu            sync.Mutex
		totalReqs         int
		v1Reqs            int
		v2Reqs            int
		consecV2          int
		failures          []string
		endpointDriftErrs []string
	)
	trafficDone := make(chan struct{})
	go func() {
		defer close(trafficDone)
		httpClient := &http.Client{
			Timeout:   1500 * time.Millisecond,
			Transport: &http.Transport{DisableKeepAlives: true},
		}
		for {
			select {
			case <-trafficCtx.Done():
				return
			default:
			}
			if curAddr, ok := w1.ag.ServiceProxy().ProxyEndpoint("default/web-svc", 80); !ok || curAddr != proxyAddr {
				statMu.Lock()
				endpointDriftErrs = append(endpointDriftErrs, fmt.Sprintf("proxy endpoint drifted: got=%q ok=%v want=%q", curAddr, ok, proxyAddr))
				statMu.Unlock()
			}
			code, body, err := httpGetBody(httpClient, "http://"+proxyAddr+"/")
			statMu.Lock()
			totalReqs++
			if err != nil || code != http.StatusOK || (body != "v1" && body != "v2") {
				failures = append(failures, fmt.Sprintf("req#%d code=%d body=%q err=%v", totalReqs, code, body, err))
				consecV2 = 0
			} else if body == "v1" {
				v1Reqs++
				consecV2 = 0
			} else {
				v2Reqs++
				consecV2++
			}
			statMu.Unlock()
			time.Sleep(5 * time.Millisecond)
		}
	}()

	waitPhase9(t, 5*time.Second, "baseline v1 requests through ServiceProxy", func() bool {
		statMu.Lock()
		defer statMu.Unlock()
		return v1Reqs >= 5
	})

	// 触发 v1 -> v2 滚动升级，并在发布进行中强制停掉当前 Raft Leader。
	curDep, err := cliPool.GetDeployment(ctx, &apiv1.GetDeploymentReq{ID: depResp.Deployment.ID})
	if err != nil {
		stopTraffic()
		<-trafficDone
		t.Fatalf("GetDeployment before update: %v", err)
	}
	v2Tmpl := curDep.Deployment.Template
	v2Tmpl.Image = "app:v2"
	if _, err := cliPool.UpdateDeployment(ctx, &apiv1.UpdateDeploymentReq{
		ID:              curDep.Deployment.ID,
		Template:        v2Tmpl,
		Strategy:        &strategy,
		ChangeReason:    "rollout-v2-with-failover",
		ExpectedVersion: curDep.Deployment.Version,
	}); err != nil {
		stopTraffic()
		<-trafficDone
		t.Fatalf("UpdateDeployment v2: %v", err)
	}

	time.Sleep(80 * time.Millisecond)
	oldLeader.stop()
	newLeader := cluster.waitLeader(oldLeader.id, 10*time.Second)
	if newLeader.id == oldLeader.id {
		stopTraffic()
		<-trafficDone
		t.Fatalf("expected raft leader failover away from %s", oldLeader.id)
	}

	// 等待滚动升级收敛至 UpdatedReplicas=2 && ReadyReplicas=2，且 Endpoints 仅含全新 v2 实例。
	waitPhase9(t, 20*time.Second, "v2 rollout complete and endpoints switched", func() bool {
		d, errD := cliPool.GetDeployment(ctx, &apiv1.GetDeploymentReq{ID: depResp.Deployment.ID})
		ep, errE := cliPool.GetEndpoints(ctx, &apiv1.GetEndpointsReq{ServiceID: "web-svc"})
		if errD != nil || errE != nil {
			return false
		}
		if d.Deployment.Status.UpdatedReplicas != 2 || d.Deployment.Status.ReadyReplicas != 2 || d.Deployment.Status.Replicas != 2 {
			return false
		}
		if len(ep.Endpoints.ReadyAddresses) != 2 {
			return false
		}
		for _, a := range ep.Endpoints.ReadyAddresses {
			if _, isOld := v1CtrIDs[a.ContainerID]; isOld {
				return false
			}
		}
		for _, a := range ep.Endpoints.NotReadyAddresses {
			if _, isOld := v1CtrIDs[a.ContainerID]; isOld {
				return false
			}
		}
		return true
	})

	// 等待代理快照收敛，确认连续请求全部稳定落到 v2。
	waitPhase9(t, 8*time.Second, "consecutive v2 responses after rollout", func() bool {
		statMu.Lock()
		defer statMu.Unlock()
		return consecV2 >= 10
	})

	stopTraffic()
	<-trafficDone

	postAddr, ok := w1.ag.ServiceProxy().ProxyEndpoint("default/web-svc", 80)
	if !ok || postAddr != proxyAddr {
		t.Fatalf("ServiceProxy listener changed across rollout/failover: before=%q after=%q ok=%v", proxyAddr, postAddr, ok)
	}

	statMu.Lock()
	defer statMu.Unlock()
	if len(endpointDriftErrs) > 0 {
		t.Fatalf("ServiceProxy endpoint drifted during rollout/failover: %v", endpointDriftErrs[:min(len(endpointDriftErrs), 5)])
	}
	if len(failures) > 0 {
		t.Fatalf("expected ZERO failed requests across RollingUpdate(MaxUnavailable=0) + leader failover, got %d/%d failures (samples: %v)",
			len(failures), totalReqs, failures[:min(len(failures), 5)])
	}
	if v1Reqs == 0 || v2Reqs == 0 {
		t.Fatalf("expected both v1 and v2 traffic observed, got total=%d v1=%d v2=%d", totalReqs, v1Reqs, v2Reqs)
	}
	t.Logf("zero-loss rolling update + leader failover verified: total=%d v1=%d v2=%d failures=0 proxyAddr=%s newLeader=%s",
		totalReqs, v1Reqs, v2Reqs, proxyAddr, newLeader.id)
}

// TestPhase9MultiTenantServiceRBACAndProxyIsolation 验证多租户 RBAC 启用的 3 节点 mTLS Raft 集群中
// Service/Endpoints 跨租户零存在性预言机隔离、同名 Service 独立 ClusterIP 以及 DNS/ServiceProxy 隔离。
func TestPhase9MultiTenantServiceRBACAndProxyIsolation(t *testing.T) {
	ctx := context.Background()
	cluster := newPhase9HACluster(t, controlplane.RBACConfig{
		Enabled:                true,
		BootstrapClusterAdmins: []string{"cluster-admin"},
	})
	oldLeader := cluster.waitLeader("", 10*time.Second)

	w1 := cluster.startAgent("worker-1", 41, 24800, 24999, nil, 50*time.Millisecond)
	_ = cluster.startAgent("worker-2", 42, 25000, 25199, nil, 50*time.Millisecond)

	adminCert, adminKey := tlsx.IssueTenantTestCert(t, cluster.pki, "cluster-admin", nil, []string{tlsx.RoleCLI})
	aliceCert, aliceKey := tlsx.IssueTenantTestCert(t, cluster.pki, "alice", []string{"team-a"}, []string{tlsx.RoleCLI})
	bobCert, bobKey := tlsx.IssueTenantTestCert(t, cluster.pki, "bob", []string{"team-b"}, []string{tlsx.RoleCLI})

	adminPool := cluster.newClientPool(adminCert, adminKey)
	alicePool := cluster.newClientPool(aliceCert, aliceKey)
	bobPool := cluster.newClientPool(bobCert, bobKey)

	waitNodesReady(t, adminPool, 2)

	for _, ns := range []string{"team-a", "team-b"} {
		if _, err := adminPool.CreateNamespace(ctx, &apiv1.CreateNamespaceReq{
			IdempotencyKey: "p9-rbac-ns-" + ns,
			Name:           ns,
		}); err != nil {
			t.Fatalf("CreateNamespace %s: %v", ns, err)
		}
		if _, err := adminPool.ApplyRole(ctx, &apiv1.ApplyRoleReq{
			Role: domain.RoleRecord{
				Namespace: ns,
				Name:      "svc-dev",
				Rules: []domain.PolicyRule{
					{
						Verbs:     []string{domain.VerbGet, domain.VerbList, domain.VerbCreate, domain.VerbUpdate, domain.VerbDelete},
						Resources: []string{domain.ResourceServices, domain.ResourceContainers},
					},
					{
						Verbs:     []string{domain.VerbGet, domain.VerbList},
						Resources: []string{domain.ResourceEndpoints},
					},
				},
			},
		}); err != nil {
			t.Fatalf("ApplyRole %s: %v", ns, err)
		}
		if _, err := adminPool.ApplyRoleBinding(ctx, &apiv1.ApplyRoleBindingReq{
			RoleBinding: domain.RoleBindingRecord{
				Namespace: ns,
				Name:      "svc-dev-binding",
				RoleRef:   "svc-dev",
				Subjects:  []domain.SubjectRef{{Kind: domain.SubjectGroup, Name: ns}},
			},
		}); err != nil {
			t.Fatalf("ApplyRoleBinding %s: %v", ns, err)
		}
	}

	portA := allocFreeLoopbackPort(t)
	portB := allocFreeLoopbackPort(t)

	// team-a 与 team-b 创建同名 Service "api"，并分别部署各自独立的后端容器。
	svcAResp, err := alicePool.CreateService(ctx, &apiv1.CreateServiceReq{
		IdempotencyKey: "p9-rbac-svc-a",
		Namespace:      "team-a",
		Name:           "api",
		Ports:          []domain.ServicePort{{Name: "http", Protocol: "tcp", Port: 80, TargetPort: portA}},
		Selector:       map[string]string{"app": "api"},
	})
	if err != nil {
		t.Fatalf("alice CreateService team-a/api: %v", err)
	}
	svcBResp, err := bobPool.CreateService(ctx, &apiv1.CreateServiceReq{
		IdempotencyKey: "p9-rbac-svc-b",
		Namespace:      "team-b",
		Name:           "api",
		Ports:          []domain.ServicePort{{Name: "http", Protocol: "tcp", Port: 80, TargetPort: portB}},
		Selector:       map[string]string{"app": "api"},
	})
	if err != nil {
		t.Fatalf("bob CreateService team-b/api: %v", err)
	}
	if svcAResp.Service.ID == svcBResp.Service.ID || svcAResp.Service.ClusterIP == svcBResp.Service.ClusterIP {
		t.Fatalf("expected isolated service IDs and ClusterIPs, a=%+v b=%+v", svcAResp.Service, svcBResp.Service)
	}

	for _, item := range []struct {
		pool  *apiv1.LeaderPool
		ns    string
		image string
		port  int32
	}{
		{alicePool, "team-a", "team-a-api", portA},
		{bobPool, "team-b", "team-b-api", portB},
	} {
		if err := item.pool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			_, e := client.CreateContainer(callCtx, &apiv1.CreateContainerReq{
				IdempotencyKey: "p9-rbac-ctr-" + item.ns,
				Namespace:      item.ns,
				Name:           "api-1",
				Spec: domain.ContainerSpec{
					Image:     item.image,
					Labels:    map[string]string{"app": "api"},
					Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 128},
					Ports:     []domain.PortMapping{{ContainerPort: item.port, Protocol: "tcp"}},
					ReadinessProbe: &domain.ProbeSpec{
						Type: domain.ProbeHTTP, Port: item.port, Path: "/healthz", Period: 50 * time.Millisecond, Timeout: 500 * time.Millisecond, SuccessThreshold: 1,
					},
				},
			}, opts...)
			return e
		}); err != nil {
			t.Fatalf("CreateContainer %s: %v", item.ns, err)
		}
	}

	// 验证跨租户 RBAC 拒绝与 Zero Oracle（用自己命名空间探测他租户 ID 必须返回 NotFound）。
	_, err = bobPool.GetService(ctx, &apiv1.GetServiceReq{Namespace: "team-a", ID: "api"})
	assertPhase8GRPCCode(t, err, codes.PermissionDenied, "bob GetService team-a/api")
	_, err = bobPool.GetService(ctx, &apiv1.GetServiceReq{Namespace: "team-b", ID: svcAResp.Service.ID})
	assertPhase8GRPCCode(t, err, codes.NotFound, "bob GetService team-b with team-a ID (zero oracle)")
	_, err = bobPool.GetEndpoints(ctx, &apiv1.GetEndpointsReq{Namespace: "team-a", ServiceID: svcAResp.Service.ID})
	assertPhase8GRPCCode(t, err, codes.PermissionDenied, "bob GetEndpoints team-a")
	_, err = bobPool.GetEndpoints(ctx, &apiv1.GetEndpointsReq{Namespace: "team-b", ServiceID: svcAResp.Service.ID})
	assertPhase8GRPCCode(t, err, codes.NotFound, "bob GetEndpoints team-b with team-a ID (zero oracle)")
	_, err = bobPool.UpdateService(ctx, &apiv1.UpdateServiceReq{Namespace: "team-a", ID: svcAResp.Service.ID, SessionAffinity: domain.SessionAffinityClientIP})
	assertPhase8GRPCCode(t, err, codes.PermissionDenied, "bob UpdateService team-a")
	_, err = bobPool.DeleteService(ctx, &apiv1.DeleteServiceReq{Namespace: "team-a", ID: svcAResp.Service.ID})
	assertPhase8GRPCCode(t, err, codes.PermissionDenied, "bob DeleteService team-a")

	bobList, err := bobPool.ListServices(ctx, &apiv1.ListServicesReq{})
	if err != nil {
		t.Fatalf("bob ListServices: %v", err)
	}
	if len(bobList.Services) != 1 || bobList.Services[0].Namespace != "team-b" || bobList.Services[0].ID != svcBResp.Service.ID {
		t.Fatalf("expected bob ListServices to only expose team-b/api, got %+v", bobList.Services)
	}

	// 等待双方 Endpoints 与 worker-1 DNS / ServiceProxy 完成同步并验证隔离。
	dnsAddr := w1.ag.DNSServer().Addr()
	var proxyA, proxyB string
	httpClient := &http.Client{Timeout: time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	waitPhase9(t, 12*time.Second, "team-a and team-b DNS and ServiceProxy isolated", func() bool {
		aMsg := queryDNSUDP(t, dnsAddr, "api.team-a.svc.cluster.local.", dnsmessage.TypeA)
		bMsg := queryDNSUDP(t, dnsAddr, "api.team-b.svc.cluster.local.", dnsmessage.TypeA)
		aIPs, bIPs := extractDNSA(aMsg), extractDNSA(bMsg)
		if len(aIPs) != 1 || aIPs[0] != svcAResp.Service.ClusterIP || len(bIPs) != 1 || bIPs[0] != svcBResp.Service.ClusterIP {
			return false
		}
		var okA, okB bool
		proxyA, okA = w1.ag.ServiceProxy().ProxyEndpoint("team-a/api", 80)
		proxyB, okB = w1.ag.ServiceProxy().ProxyEndpoint("team-b/api", 80)
		if !okA || !okB {
			return false
		}
		cA, bodyA, eA := httpGetBody(httpClient, "http://"+proxyA+"/")
		cB, bodyB, eB := httpGetBody(httpClient, "http://"+proxyB+"/")
		return eA == nil && cA == http.StatusOK && bodyA == "team-a-api" &&
			eB == nil && cB == http.StatusOK && bodyB == "team-b-api"
	})

	// 切换 Raft Leader 后再次确认同名服务隔离与 RBAC 策略保持一致。
	oldLeader.stop()
	_ = cluster.waitLeader(oldLeader.id, 10*time.Second)

	gotA, err := alicePool.GetService(ctx, &apiv1.GetServiceReq{Namespace: "team-a", ID: "api"})
	if err != nil || gotA.Service.ClusterIP != svcAResp.Service.ClusterIP {
		t.Fatalf("post-failover alice GetService team-a/api mismatch: got=%+v err=%v", gotA, err)
	}
	_, err = bobPool.GetService(ctx, &apiv1.GetServiceReq{Namespace: "team-b", ID: svcAResp.Service.ID})
	assertPhase8GRPCCode(t, err, codes.NotFound, "post-failover bob zero oracle")
}
