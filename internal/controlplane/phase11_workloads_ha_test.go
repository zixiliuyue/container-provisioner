package controlplane_test

import (
	"context"
	"fmt"
	"net"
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
	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
	"golang.org/x/net/dns/dnsmessage"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// 本文件组装真实的 3 节点 mTLS Raft 控制面与真实 agent.Agent（含 DNSServer），
// 验证 Phase 11 全栈闭环：
//  1. Headless Service + OrderedReady StatefulSet：Hostname 透传、序号有序启动、独占 PVC 命名隔离，
//     以及 Agent DNSServer 返回单副本 A 记录（<pod>.<svc>.<ns>.svc.cluster.local）与 4 标签 SRV 目标；
//  2. DaemonSet 污点放置与容忍、HPA 基于新鲜心跳 Stats 扩容与冷却保护、CronJob 切主后不重复触发；
//  3. deployments.go 跨文件围栏修复：
//     - Unreachable 节点挂载 NoExecute 污点时，无卷 StatefulSet 副本仍被围栏保护不重调度，直到 ForceDeleteStatefulSetPod 解锁；
//     - Ready 节点挂载 NoExecute 污点时，无卷 StatefulSet 副本驱逐后保留 PinnedNodeID 不跨节点漂移；
//     - CreateDeployment / CreateService 复用统一的 reservedIdempotencyPrefixErrMsg。

type phase11MasterNode struct {
	id      string
	addr    string
	lis     net.Listener
	srv     *controlplane.Server
	cancel  context.CancelFunc
	done    chan error
	stopped atomic.Bool
}

func (n *phase11MasterNode) stop() {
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

// phase11StatsDriver 在 httpBackendSimDriver 之上记录下发的 ContainerSpec.Hostname 与 Volumes，
// 并支持按容器覆盖上报的 CPU 利用率，用于无特权环境下确定性验证 PVC/Hostname 透传与 HPA 指标扩容。
type phase11StatsDriver struct {
	*httpBackendSimDriver
	mu          sync.Mutex
	hostnames   map[string]string
	volumes     map[string][]domain.VolumeMount
	cpuOverride map[string]float64
}

func newPhase11StatsDriver(subnetOctet byte, portStart, portEnd int32) *phase11StatsDriver {
	return &phase11StatsDriver{
		httpBackendSimDriver: newHTTPBackendSimDriver(subnetOctet, portStart, portEnd, 0),
		hostnames:            make(map[string]string),
		volumes:              make(map[string][]domain.VolumeMount),
		cpuOverride:          make(map[string]float64),
	}
}

func (d *phase11StatsDriver) CreateAndStart(ctx context.Context, spec runtime.ContainerSpec) (runtime.RuntimeStatus, error) {
	d.mu.Lock()
	d.hostnames[spec.ID] = spec.Hostname
	d.volumes[spec.ID] = append([]domain.VolumeMount(nil), spec.Volumes...)
	d.mu.Unlock()
	// sim.Driver 默认 fail-closed 拒绝 Volumes；测试桩记录控制面实际下发的卷定义后清空副本以完成无特权运行。
	simSpec := spec
	simSpec.Volumes = nil
	return d.httpBackendSimDriver.CreateAndStart(ctx, simSpec)
}

func (d *phase11StatsDriver) hostnameOf(containerID string) string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.hostnames[containerID]
}

func (d *phase11StatsDriver) volumesOf(containerID string) []domain.VolumeMount {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]domain.VolumeMount(nil), d.volumes[containerID]...)
}

func (d *phase11StatsDriver) setCPUForID(containerID string, cpuPct float64) {
	d.mu.Lock()
	d.cpuOverride[containerID] = cpuPct
	d.mu.Unlock()
}

func (d *phase11StatsDriver) Stats(ctx context.Context, id string) (domain.ContainerStats, error) {
	st, err := d.httpBackendSimDriver.Stats(ctx, id)
	if err != nil {
		return st, err
	}
	d.mu.Lock()
	override, ok := d.cpuOverride[id]
	d.mu.Unlock()
	if ok {
		st.CPUPercent = override
	}
	if st.CollectedAt.IsZero() {
		st.CollectedAt = time.Now().UTC()
	}
	return st, nil
}

type phase11AgentWorker struct {
	nodeID string
	ag     *agent.Agent
	drv    *phase11StatsDriver
	cancel context.CancelFunc
	done   chan error
	closed atomic.Bool
}

func (w *phase11AgentWorker) stop() {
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

type phase11HACluster struct {
	t       *testing.T
	pki     *tlsx.TestPKI
	masters []*phase11MasterNode
	addrs   []string
	workers []*phase11AgentWorker
}

func newPhase11HACluster(t *testing.T, leaseTTL time.Duration) *phase11HACluster {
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

	masters := make([]*phase11MasterNode, len(masterIDs))
	for i, id := range masterIDs {
		pair := pki.MasterCerts[id]
		srv, err := controlplane.New(controlplane.Config{
			NodeID:                id,
			Peers:                 peers,
			ListenAddr:            addrs[i],
			DataDir:               t.TempDir(),
			Strategy:              domain.StrategySpread,
			ServiceCIDR:           "10.98.0.0/24",
			HeartbeatInterval:     120 * time.Millisecond,
			LeaseTTL:              leaseTTL,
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
		masters[i] = &phase11MasterNode{
			id:     id,
			addr:   addrs[i],
			lis:    listeners[i],
			srv:    srv,
			cancel: cancel,
			done:   done,
		}
	}

	c := &phase11HACluster{t: t, pki: pki, masters: masters, addrs: addrs}
	// 先注册 master 清理，后注册 worker 清理，利用 t.Cleanup LIFO 确保 Agent 先于控制面退出。
	t.Cleanup(func() {
		for _, m := range c.masters {
			if m != nil {
				m.stop()
			}
		}
	})
	return c
}

func (c *phase11HACluster) waitLeader(excludeID string, timeout time.Duration) *phase11MasterNode {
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

func (c *phase11HACluster) newClientPool() *apiv1.LeaderPool {
	c.t.Helper()
	pool, err := apiv1.NewLeaderPool(c.addrs, &tlsx.Config{
		CAFile:   c.pki.CACertPath,
		CertFile: c.pki.CLICert.CertPath,
		KeyFile:  c.pki.CLICert.KeyPath,
	}, nil, nil)
	if err != nil {
		c.t.Fatalf("NewLeaderPool: %v", err)
	}
	c.t.Cleanup(func() { _ = pool.Close() })
	return pool
}

func (c *phase11HACluster) startAgent(nodeID string, ipSubnetOctet byte, portStart, portEnd int32) *phase11AgentWorker {
	c.t.Helper()
	pair := c.pki.AgentCerts[nodeID]
	drv := newPhase11StatsDriver(ipSubnetOctet, portStart, portEnd)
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
			Enabled:       true,
			ListenAddr:    "127.0.0.1:0",
			ClusterDomain: domain.ClusterDomain,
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
	w := &phase11AgentWorker{nodeID: nodeID, ag: ag, drv: drv, cancel: cancel, done: done}
	c.workers = append(c.workers, w)
	c.t.Cleanup(w.stop)

	waitPhase9(c.t, 8*time.Second, fmt.Sprintf("agent %s DNSServer started", nodeID), func() bool {
		return ag.DNSServer() != nil && ag.DNSServer().Addr() != ""
	})
	return w
}

func extractDNSSRVTargets(msg dnsmessage.Message) []string {
	var targets []string
	for _, ans := range msg.Answers {
		if srv, ok := ans.Body.(*dnsmessage.SRVResource); ok {
			targets = append(targets, strings.TrimSuffix(srv.Target.String(), "."))
		}
	}
	return targets
}

func listContainersViaPool(ctx context.Context, pool *apiv1.LeaderPool, ns string) (*apiv1.ListContainersResp, error) {
	var resp *apiv1.ListContainersResp
	err := pool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var e error
		resp, e = client.ListContainers(callCtx, &apiv1.ListContainersReq{Namespace: ns}, opts...)
		return e
	})
	return resp, err
}

func getContainerViaPool(ctx context.Context, pool *apiv1.LeaderPool, ns, id string) (*apiv1.ContainerResp, error) {
	var resp *apiv1.ContainerResp
	err := pool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var e error
		resp, e = client.GetContainer(callCtx, &apiv1.GetContainerReq{Namespace: ns, ID: id}, opts...)
		return e
	})
	return resp, err
}

func listNodesViaPool(ctx context.Context, pool *apiv1.LeaderPool) (*apiv1.ListNodesResp, error) {
	var resp *apiv1.ListNodesResp
	err := pool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var e error
		resp, e = client.ListNodes(callCtx, &apiv1.ListNodesReq{}, opts...)
		return e
	})
	return resp, err
}

// TestPhase11WorkloadsHAAndHeadlessDNS 覆盖 StatefulSet OrderedReady、独占 PVC、Hostname 透传、
// Headless 单副本 DNS A/SRV 解析、DaemonSet 污点放置、HPA 基于新鲜指标扩容与 CronJob 切主持续收敛。
func TestPhase11WorkloadsHAAndHeadlessDNS(t *testing.T) {
	ctx := context.Background()
	cluster := newPhase11HACluster(t, 6*time.Second)
	leader := cluster.waitLeader("", 10*time.Second)

	w1 := cluster.startAgent("worker-1", 31, 25000, 25199)
	w2 := cluster.startAgent("worker-2", 32, 25200, 25399)
	workersByID := map[string]*phase11AgentWorker{"worker-1": w1, "worker-2": w2}

	cliPool := cluster.newClientPool()
	waitNodesReady(t, cliPool, 2)

	// 校验跨文件统一的保留幂等前缀错误文案。
	for _, tc := range []struct {
		name string
		fn   func() error
	}{
		{
			name: "CreateDeployment",
			fn: func() error {
				_, err := cliPool.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
					Namespace:      "default",
					Name:           "bad-dep",
					IdempotencyKey: "sts:reserved",
					Replicas:       1,
					Template: domain.ContainerSpec{
						Image:     "web:v1",
						Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
					},
				})
				return err
			},
		},
		{
			name: "CreateService",
			fn: func() error {
				_, err := cliPool.CreateService(ctx, &apiv1.CreateServiceReq{
					Namespace:      "default",
					Name:           "bad-svc",
					IdempotencyKey: "cjslot:reserved",
					Ports:          []domain.ServicePort{{Name: "http", Protocol: "tcp", Port: 80, TargetPort: 8080}},
				})
				return err
			},
		},
	} {
		err := tc.fn()
		if status.Code(err) != codes.InvalidArgument || !strings.Contains(err.Error(), "cjslot:") || !strings.Contains(err.Error(), "sts:") {
			t.Fatalf("%s expected unified reservedIdempotencyPrefixErrMsg, got %v", tc.name, err)
		}
	}

	// 1. 创建 Headless Service + 2 副本 OrderedReady StatefulSet（带独占 PVC 模板）。
	webPort := allocFreeLoopbackPort(t)
	if _, err := cliPool.CreateService(ctx, &apiv1.CreateServiceReq{
		IdempotencyKey: "p11-sts-svc",
		Namespace:      "default",
		Name:           "web-hl",
		ClusterIP:      domain.ClusterIPNone,
		Ports:          []domain.ServicePort{{Name: "http", Protocol: "tcp", Port: webPort, TargetPort: webPort}},
		Selector:       map[string]string{"app": "web-sts"},
	}); err != nil {
		t.Fatalf("CreateService web-hl: %v", err)
	}

	stsResp, err := cliPool.CreateStatefulSet(ctx, &apiv1.CreateStatefulSetReq{
		IdempotencyKey:      "p11-sts-create",
		Namespace:           "default",
		Name:                "web",
		ServiceName:         "web-hl",
		Replicas:            2,
		PodManagementPolicy: domain.OrderedReady,
		Template: domain.ContainerSpec{
			Image:     "web:v1",
			Labels:    map[string]string{"app": "web-sts"},
			Resources: domain.ResourceSpec{CPUMillis: 150, MemoryMB: 64, DiskMB: 64},
			Ports:     []domain.PortMapping{{ContainerPort: webPort, Protocol: "tcp"}},
			ReadinessProbe: &domain.ProbeSpec{
				Type: domain.ProbeHTTP, Port: webPort, Path: "/healthz", Period: 50 * time.Millisecond, Timeout: 500 * time.Millisecond, SuccessThreshold: 1,
			},
		},
		VolumeClaimTemplates: []domain.VolumeClaimTemplate{
			{Name: "data", SizeMB: 128, Target: "/data"},
		},
	})
	if err != nil {
		t.Fatalf("CreateStatefulSet: %v", err)
	}
	stsID := stsResp.StatefulSet.ID

	// 等待 2 个副本全部 Running+Ready，校验序号、独占 PVC、Hostname 透传与有序创建时间。
	var stsPods []domain.ContainerRecord
	waitPhase9(t, 12*time.Second, "statefulset web-0 and web-1 ready", func() bool {
		resp, err := listContainersViaPool(ctx, cliPool, "default")
		if err != nil {
			return false
		}
		var found []domain.ContainerRecord
		for _, c := range resp.Containers {
			if c.OwnerKind == domain.OwnerKindStatefulSet && c.OwnerID == stsID {
				found = append(found, c)
			}
		}
		if len(found) != 2 {
			return false
		}
		for _, c := range found {
			if c.ActualState != domain.ActualRunning || !c.Ready || c.IPAddress == "" {
				return false
			}
		}
		stsPods = found
		return true
	})

	podsByOrd := map[int32]domain.ContainerRecord{}
	for _, c := range stsPods {
		if c.Ordinal == nil {
			t.Fatalf("statefulset pod %s missing ordinal", c.ID)
		}
		podsByOrd[*c.Ordinal] = c
	}
	pod0, pod1 := podsByOrd[0], podsByOrd[1]
	if pod0.Hostname != "web-0" || pod1.Hostname != "web-1" {
		t.Fatalf("expected hostnames web-0/web-1, got %q/%q", pod0.Hostname, pod1.Hostname)
	}
	if !pod1.CreatedAt.After(pod0.CreatedAt) {
		t.Fatalf("OrderedReady violation: expected web-1 created (%s) strictly after web-0 (%s)", pod1.CreatedAt, pod0.CreatedAt)
	}
	wantVol0 := domain.StatefulSetVolumeName("default", "web", "data", 0)
	wantVol1 := domain.StatefulSetVolumeName("default", "web", "data", 1)
	if len(pod0.Spec.Volumes) != 1 || pod0.Spec.Volumes[0].Name != wantVol0 ||
		len(pod1.Spec.Volumes) != 1 || pod1.Spec.Volumes[0].Name != wantVol1 {
		t.Fatalf("expected scoped unique PVCs (%s, %s), got pod0=%+v pod1=%+v", wantVol0, wantVol1, pod0.Spec.Volumes, pod1.Spec.Volumes)
	}
	if got := workersByID[pod0.NodeID].drv.hostnameOf(pod0.ID); got != "web-0" {
		t.Fatalf("agent driver did not receive Hostname=web-0 for pod0, got %q", got)
	}
	if got := workersByID[pod1.NodeID].drv.hostnameOf(pod1.ID); got != "web-1" {
		t.Fatalf("agent driver did not receive Hostname=web-1 for pod1, got %q", got)
	}
	if vols := workersByID[pod0.NodeID].drv.volumesOf(pod0.ID); len(vols) != 1 || vols[0].Name != wantVol0 {
		t.Fatalf("agent driver did not receive PVC %s for pod0, got %+v", wantVol0, vols)
	}
	if vols := workersByID[pod1.NodeID].drv.volumesOf(pod1.ID); len(vols) != 1 || vols[0].Name != wantVol1 {
		t.Fatalf("agent driver did not receive PVC %s for pod1, got %+v", wantVol1, vols)
	}

	// 验证 Agent DNSServer 解析单副本 A 记录与 4 标签 SRV 目标。
	dnsAddr := w1.ag.DNSServer().Addr()
	fqdn0 := "web-0.web-hl.default.svc.cluster.local."
	fqdn1 := "web-1.web-hl.default.svc.cluster.local."
	srvName := "_http._tcp.web-hl.default.svc.cluster.local."
	waitPhase9(t, 10*time.Second, "headless per-pod DNS A and SRV synced", func() bool {
		a0 := extractDNSA(queryDNSUDP(t, dnsAddr, fqdn0, dnsmessage.TypeA))
		a1 := extractDNSA(queryDNSUDP(t, dnsAddr, fqdn1, dnsmessage.TypeA))
		targets := extractDNSSRVTargets(queryDNSUDP(t, dnsAddr, srvName, dnsmessage.TypeSRV))
		return len(a0) == 1 && a0[0] == pod0.IPAddress &&
			len(a1) == 1 && a1[0] == pod1.IPAddress &&
			len(targets) == 2
	})
	srvTargets := extractDNSSRVTargets(queryDNSUDP(t, dnsAddr, srvName, dnsmessage.TypeSRV))
	want0 := strings.TrimSuffix(fqdn0, ".")
	want1 := strings.TrimSuffix(fqdn1, ".")
	seen0, seen1 := false, false
	for _, tgt := range srvTargets {
		if tgt == want0 {
			seen0 = true
		}
		if tgt == want1 {
			seen1 = true
		}
	}
	if !seen0 || !seen1 {
		t.Fatalf("expected SRV targets [%s, %s], got %v", want0, want1, srvTargets)
	}

	// 2. DaemonSet 污点放置：对 worker-2 加 NoSchedule 污点，未容忍 DaemonSet 仅调度到 worker-1。
	if _, err := cliPool.SetNodeTaints(ctx, &apiv1.SetNodeTaintsReq{
		NodeID: "worker-2",
		Upsert: []domain.Taint{{Key: "dedicated", Value: "gpu", Effect: domain.TaintEffectNoSchedule}},
	}); err != nil {
		t.Fatalf("SetNodeTaints worker-2: %v", err)
	}
	dsResp, err := cliPool.CreateDaemonSet(ctx, &apiv1.CreateDaemonSetReq{
		IdempotencyKey: "p11-ds-create",
		Namespace:      "default",
		Name:           "node-agent",
		Template: domain.ContainerSpec{
			Image:     "ds:v1",
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
		},
	})
	if err != nil {
		t.Fatalf("CreateDaemonSet: %v", err)
	}
	waitPhase9(t, 10*time.Second, "DaemonSet placed only on worker-1", func() bool {
		resp, err := cliPool.GetDaemonSet(ctx, &apiv1.GetDaemonSetReq{Namespace: "default", ID: dsResp.DaemonSet.ID})
		return err == nil && resp.DaemonSet.DesiredNumberScheduled == 1 && resp.DaemonSet.NumberReady == 1
	})
	// 添加对应容忍后，worker-2 也应调度 1 个 DaemonSet 副本。
	curDS, _ := cliPool.GetDaemonSet(ctx, &apiv1.GetDaemonSetReq{Namespace: "default", ID: dsResp.DaemonSet.ID})
	tmplWithTol := curDS.DaemonSet.Template
	tmplWithTol.Tolerations = []domain.Toleration{{Key: "dedicated", Operator: domain.TolerationOpEqual, Value: "gpu", Effect: domain.TaintEffectNoSchedule}}
	if _, err := cliPool.UpdateDaemonSet(ctx, &apiv1.UpdateDaemonSetReq{
		Namespace:       "default",
		ID:              dsResp.DaemonSet.ID,
		Template:        tmplWithTol,
		ExpectedVersion: curDS.DaemonSet.Version,
	}); err != nil {
		t.Fatalf("UpdateDaemonSet with toleration: %v", err)
	}
	waitPhase9(t, 10*time.Second, "DaemonSet placed on both workers", func() bool {
		resp, err := cliPool.GetDaemonSet(ctx, &apiv1.GetDaemonSetReq{Namespace: "default", ID: dsResp.DaemonSet.ID})
		return err == nil && resp.DaemonSet.DesiredNumberScheduled == 2 && resp.DaemonSet.NumberReady == 2
	})
	// 清除 worker-2 污点供后续 HPA 测试自由调度。
	if _, err := cliPool.SetNodeTaints(ctx, &apiv1.SetNodeTaintsReq{
		NodeID: "worker-2",
		Remove: []domain.Taint{{Key: "dedicated"}},
	}); err != nil {
		t.Fatalf("clear worker-2 taints: %v", err)
	}

	// 3. HPA 基于 Agent 实时上报的高 CPU 指标触发 Deployment 从 1 -> 2 扩容并遵守冷却窗口。
	hpaDepResp, err := cliPool.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		IdempotencyKey: "p11-hpa-dep",
		Namespace:      "default",
		Name:           "scaled-app",
		Replicas:       1,
		Strategy:       phase9RollingStrategy(1, 0),
		Template: domain.ContainerSpec{
			Image:     "app:v1",
			Resources: domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 64, DiskMB: 64},
		},
	})
	if err != nil {
		t.Fatalf("CreateDeployment scaled-app: %v", err)
	}
	var initialHPAPod domain.ContainerRecord
	waitPhase9(t, 10*time.Second, "scaled-app initial replica running", func() bool {
		resp, err := listContainersViaPool(ctx, cliPool, "default")
		if err != nil {
			return false
		}
		for _, c := range resp.Containers {
			if c.DeploymentID == hpaDepResp.Deployment.ID && c.ActualState == domain.ActualRunning && c.Ready {
				initialHPAPod = c
				return true
			}
		}
		return false
	})
	// 1000m = 1 core = 100% CPUPercent；设置上报 90% 相对目标 50% -> ceil(1 * 90/50) = 2。
	workersByID[initialHPAPod.NodeID].drv.setCPUForID(initialHPAPod.ID, 90.0)
	hpaResp, err := cliPool.CreateHPA(ctx, &apiv1.CreateHPAReq{
		IdempotencyKey:       "p11-hpa-create",
		Namespace:            "default",
		Name:                 "scaled-hpa",
		TargetDeployment:     "scaled-app",
		MinReplicas:          1,
		MaxReplicas:          3,
		TargetCPUPercent:     50,
		ScaleUpCooldownSec:   60,
		ScaleDownCooldownSec: 300,
	})
	if err != nil {
		t.Fatalf("CreateHPA: %v", err)
	}
	var firstScaleAt time.Time
	waitPhase9(t, 12*time.Second, "HPA scales deployment to 2 replicas", func() bool {
		d, errD := cliPool.GetDeployment(ctx, &apiv1.GetDeploymentReq{Namespace: "default", ID: hpaDepResp.Deployment.ID})
		h, errH := cliPool.GetHPA(ctx, &apiv1.GetHPAReq{Namespace: "default", ID: hpaResp.HPA.ID})
		if errD == nil && errH == nil && d.Deployment.Replicas == 2 && h.HPA.LastScaleAt != nil {
			firstScaleAt = *h.HPA.LastScaleAt
			return true
		}
		return false
	})
	// 验证扩容冷却窗口抑制二次扩容：将当前运行副本 CPU 上报拉升至 150%（目标 50%），
	// 断言 HPA 已观测到新负载并算出 DesiredReplicas=3，但受 60s ScaleUpCooldownSec 限制不推进 Deployment.Replicas 与 LastScaleAt。
	waitPhase9(t, 10*time.Second, "scaled-app 2 replicas running for cooldown check", func() bool {
		resp, err := listContainersViaPool(ctx, cliPool, "default")
		if err != nil {
			return false
		}
		var readyPods []domain.ContainerRecord
		for _, c := range resp.Containers {
			if c.DeploymentID == hpaDepResp.Deployment.ID && c.ActualState == domain.ActualRunning && c.Ready {
				readyPods = append(readyPods, c)
			}
		}
		if len(readyPods) != 2 {
			return false
		}
		for _, p := range readyPods {
			workersByID[p.NodeID].drv.setCPUForID(p.ID, 150.0)
		}
		return true
	})
	waitPhase9(t, 10*time.Second, "HPA recomputes DesiredReplicas=3 under cooldown", func() bool {
		h, errH := cliPool.GetHPA(ctx, &apiv1.GetHPAReq{Namespace: "default", ID: hpaResp.HPA.ID})
		return errH == nil && h.HPA.DesiredReplicas == 3
	})
	time.Sleep(300 * time.Millisecond)
	dAfterCooldown, errD := cliPool.GetDeployment(ctx, &apiv1.GetDeploymentReq{Namespace: "default", ID: hpaDepResp.Deployment.ID})
	hAfterCooldown, errH := cliPool.GetHPA(ctx, &apiv1.GetHPAReq{Namespace: "default", ID: hpaResp.HPA.ID})
	if errD != nil || errH != nil {
		t.Fatalf("read deployment/hpa after cooldown check failed: depErr=%v hpaErr=%v", errD, errH)
	}
	if dAfterCooldown.Deployment.Replicas != 2 || hAfterCooldown.HPA.LastScaleAt == nil || !hAfterCooldown.HPA.LastScaleAt.Equal(firstScaleAt) {
		t.Fatalf("HPA cooldown failed to suppress secondary scale-up: replicas=%d lastScaleAt=%v (want 2, %v)",
			dAfterCooldown.Deployment.Replicas, hAfterCooldown.HPA.LastScaleAt, firstScaleAt)
	}

	// 4. CronJob 触发后执行 Raft Leader 切换，验证新 Leader 持续追踪子 Job 且不丢失状态。
	farHour := (time.Now().UTC().Hour() + 12) % 24
	cjResp, err := cliPool.CreateCronJob(ctx, &apiv1.CreateCronJobReq{
		IdempotencyKey:    "p11-cj-create",
		Namespace:         "default",
		Name:              "nightly-job",
		Schedule:          fmt.Sprintf("15 %d * * *", farHour),
		ConcurrencyPolicy: domain.ConcurrencyForbid,
		JobTemplate: domain.JobSpec{
			Completions: 1,
			Parallelism: 1,
			Template: domain.ContainerSpec{
				Image:         "job:v1",
				RestartPolicy: domain.RestartNever,
				Resources:     domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateCronJob: %v", err)
	}
	trigJob, err := cliPool.TriggerCronJob(ctx, &apiv1.TriggerCronJobReq{
		IdempotencyKey: "p11-cj-trig-1",
		Namespace:      "default",
		ID:             cjResp.CronJob.ID,
	})
	if err != nil {
		t.Fatalf("TriggerCronJob: %v", err)
	}

	// 停止当前 Leader 触发 Raft 切主。
	oldLeaderID := leader.id
	leader.stop()
	newLeader := cluster.waitLeader(oldLeaderID, 10*time.Second)
	if newLeader.id == oldLeaderID {
		t.Fatalf("expected new leader after stopping %s", oldLeaderID)
	}
	waitPhase9(t, 10*time.Second, "CronJob child job tracked on new leader", func() bool {
		jobs, err := cliPool.ListJobs(ctx, &apiv1.ListJobsReq{Namespace: "default", CronJobID: cjResp.CronJob.ID})
		return err == nil && len(jobs.Jobs) == 1 && jobs.Jobs[0].ID == trigJob.Job.ID
	})
}

// TestPhase11NoExecuteUnreachableFencingAndPinnedNodePreservation 验证 deployments.go 跨文件修复：
//  1. 节点失联（Unreachable）且带 NoExecute 污点时，无卷 StatefulSet 副本不会被 reconcileNoExecuteTaintsLocked 误驱逐重调度；
//     显式调用 ForceDeleteStatefulSetPod 后立即解锁并在健康节点重建。
//  2. 节点在线（Ready）且带 NoExecute 污点时，无卷 StatefulSet 副本被驱逐后保留 PinnedNodeID，不会跨节点漂移。
func TestPhase11NoExecuteUnreachableFencingAndPinnedNodePreservation(t *testing.T) {
	ctx := context.Background()
	cluster := newPhase11HACluster(t, 1200*time.Millisecond)
	cluster.waitLeader("", 10*time.Second)

	w1 := cluster.startAgent("worker-1", 41, 26000, 26199)
	_ = w1

	// worker-2 使用直连 mTLS LeaderPool 调用 AgentControlService 注册并上报运行状态（自动跟随选主），
	// 停止续约时故意不调用 DeregisterNode，从而真实复现进程崩溃/网络分区触发的 NodeUnreachable（区别于优雅退出的 NodeOffline）。
	w2Pool, err := apiv1.NewLeaderPool(cluster.addrs, &tlsx.Config{
		CAFile:   cluster.pki.CACertPath,
		CertFile: cluster.pki.AgentCerts["worker-2"].CertPath,
		KeyFile:  cluster.pki.AgentCerts["worker-2"].KeyPath,
	}, nil, nil)
	if err != nil {
		t.Fatalf("worker-2 NewLeaderPool: %v", err)
	}
	t.Cleanup(func() { _ = w2Pool.Close() })
	if err := w2Pool.Invoke(ctx, true, func(callCtx context.Context, cc *grpc.ClientConn, setHT func(*metadata.MD, *metadata.MD) []grpc.CallOption) error {
		var hdr, trl metadata.MD
		_, e := apiv1.NewAgentControlServiceClient(cc).RegisterNode(callCtx, &apiv1.RegisterNodeReq{
			NodeID:         "worker-2",
			Address:        "127.0.0.1:26200",
			Capacity:       domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 8192},
			PortRangeStart: 26200,
			PortRangeEnd:   26399,
			Labels:         map[string]string{"node": "worker-2"},
		}, setHT(&hdr, &trl)...)
		return e
	}); err != nil {
		t.Fatalf("RegisterNode worker-2: %v", err)
	}

	hbActive := atomic.Bool{}
	hbActive.Store(true)
	var (
		hbMu          sync.Mutex
		reportedPodID string
		reportedEpoch uint64
		sentStarting  bool
	)
	hbCtx, hbCancel := context.WithCancel(ctx)
	hbDone := make(chan struct{})
	go func() {
		defer close(hbDone)
		ticker := time.NewTicker(120 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case <-ticker.C:
				if !hbActive.Load() {
					continue
				}
				hbMu.Lock()
				pid, ep, startingDone := reportedPodID, reportedEpoch, sentStarting
				if pid != "" && !sentStarting {
					sentStarting = true
				}
				hbMu.Unlock()
				var reports []apiv1.ContainerStatusReport
				if pid != "" {
					st := domain.ActualRunning
					if !startingDone {
						st = domain.ActualStarting
					}
					reports = append(reports, apiv1.ContainerStatusReport{
						ContainerID: pid,
						Epoch:       ep,
						ActualState: st,
						Ready:       st == domain.ActualRunning,
						IPAddress:   "127.0.42.2",
					})
				}
				_ = w2Pool.Invoke(hbCtx, true, func(callCtx context.Context, cc *grpc.ClientConn, setHT func(*metadata.MD, *metadata.MD) []grpc.CallOption) error {
					var hdr, trl metadata.MD
					_, e := apiv1.NewAgentControlServiceClient(cc).Heartbeat(callCtx, &apiv1.HeartbeatReq{
						NodeID:     "worker-2",
						Containers: reports,
					}, setHT(&hdr, &trl)...)
					return e
				})
			}
		}
	}()
	defer func() {
		hbCancel()
		<-hbDone
	}()

	cliPool := cluster.newClientPool()
	waitNodesReady(t, cliPool, 2)

	// 创建 1 副本无卷 StatefulSet，使其落到指定节点 worker-2（通过先污点 worker-1 再清除）。
	if _, err := cliPool.SetNodeTaints(ctx, &apiv1.SetNodeTaintsReq{
		NodeID: "worker-1",
		Upsert: []domain.Taint{{Key: "hold", Value: "1", Effect: domain.TaintEffectNoSchedule}},
	}); err != nil {
		t.Fatalf("taint worker-1: %v", err)
	}
	stsResp, err := cliPool.CreateStatefulSet(ctx, &apiv1.CreateStatefulSetReq{
		IdempotencyKey:      "p11-fence-sts",
		Namespace:           "default",
		Name:                "stateless-sts",
		Replicas:            1,
		PodManagementPolicy: domain.OrderedReady,
		Template: domain.ContainerSpec{
			Image:     "sts:v1",
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
		},
	})
	if err != nil {
		t.Fatalf("CreateStatefulSet: %v", err)
	}
	stsID := stsResp.StatefulSet.ID

	var initialPod domain.ContainerRecord
	waitPhase9(t, 10*time.Second, "stateless-sts-0 assigned and running on worker-2", func() bool {
		resp, err := listContainersViaPool(ctx, cliPool, "default")
		if err != nil {
			return false
		}
		for _, c := range resp.Containers {
			if c.OwnerKind == domain.OwnerKindStatefulSet && c.OwnerID == stsID {
				if c.NodeID == "worker-2" {
					hbMu.Lock()
					reportedPodID = c.ID
					reportedEpoch = c.PlacementEpoch
					hbMu.Unlock()
				}
				if c.NodeID == "worker-2" && c.ActualState == domain.ActualRunning {
					initialPod = c
					return true
				}
			}
		}
		return false
	})
	if initialPod.NodeID != "worker-2" || len(initialPod.Spec.Volumes) != 0 {
		t.Fatalf("expected volumeless statefulset pod on worker-2, got node=%s vols=%v", initialPod.NodeID, initialPod.Spec.Volumes)
	}
	// 放开 worker-1 以便验证故障时是否被错误漂移。
	if _, err := cliPool.SetNodeTaints(ctx, &apiv1.SetNodeTaintsReq{
		NodeID: "worker-1",
		Remove: []domain.Taint{{Key: "hold"}},
	}); err != nil {
		t.Fatalf("untaint worker-1: %v", err)
	}

	// 场景 A：暂停 worker-2 心跳模拟失联（Unreachable），同时对 worker-2 施加 NoExecute 污点。
	hbActive.Store(false)
	waitPhase9(t, 8*time.Second, "worker-2 becomes Unreachable", func() bool {
		resp, err := listNodesViaPool(ctx, cliPool)
		if err != nil {
			return false
		}
		for _, n := range resp.Nodes {
			if n.ID == "worker-2" && n.Connectivity == domain.NodeUnreachable {
				return true
			}
		}
		return false
	})
	if _, err := cliPool.SetNodeTaints(ctx, &apiv1.SetNodeTaintsReq{
		NodeID: "worker-2",
		Upsert: []domain.Taint{{Key: "evict", Value: "now", Effect: domain.TaintEffectNoExecute}},
	}); err != nil {
		t.Fatalf("apply NoExecute taint to unreachable worker-2: %v", err)
	}

	// 等待多轮对账周期，断言无卷 StatefulSet 副本依然被围栏锁定在 worker-2，未重调度至 worker-1。
	time.Sleep(500 * time.Millisecond)
	ctrAfterResp, err := getContainerViaPool(ctx, cliPool, "default", initialPod.ID)
	if err != nil {
		t.Fatalf("GetContainer initialPod: %v", err)
	}
	if ctrAfterResp.Container.NodeID != "worker-2" || ctrAfterResp.Container.ActualState == domain.ActualPending {
		t.Fatalf("fenced volumeless StatefulSet pod must NOT be evicted by NoExecute taint on Unreachable node, got node=%s state=%s",
			ctrAfterResp.Container.NodeID, ctrAfterResp.Container.ActualState)
	}

	// 显式调用 ForceDeleteStatefulSetPod 解锁围栏后，控制面必须在健康节点 worker-1 重建序号 0。
	if _, err := cliPool.ForceDeleteStatefulSetPod(ctx, &apiv1.ForceDeleteStatefulSetPodReq{
		Namespace: "default",
		ID:        stsID,
		Ordinal:   0,
	}); err != nil {
		t.Fatalf("ForceDeleteStatefulSetPod: %v", err)
	}
	var recoveredPod domain.ContainerRecord
	waitPhase9(t, 10*time.Second, "statefulset pod 0 recovered on worker-1 after ForceDelete", func() bool {
		resp, err := listContainersViaPool(ctx, cliPool, "default")
		if err != nil {
			return false
		}
		for _, c := range resp.Containers {
			if c.OwnerKind == domain.OwnerKindStatefulSet && c.OwnerID == stsID &&
				c.ID != initialPod.ID && c.NodeID == "worker-1" && c.ActualState == domain.ActualRunning {
				recoveredPod = c
				return true
			}
		}
		return false
	})

	// 场景 B：停止模拟心跳并重新拉起真实 worker-2，先清除场景 A 遗留的 evict:NoExecute 污点并断言 worker-2 真正具备可调度资格，
	// 再对在线节点 worker-1 施加 NoExecute 污点；验证无卷 StatefulSet 副本驱逐后保留 PinnedNodeID="worker-1" 与既有 Epoch，
	// 触发 worker-1 FenceStop 且绝不跨节点漂移到健康无污点的 worker-2。
	hbCancel()
	<-hbDone
	cluster.startAgent("worker-2", 43, 26400, 26599)
	waitNodesReady(t, cliPool, 2)
	if _, err := cliPool.SetNodeTaints(ctx, &apiv1.SetNodeTaintsReq{
		NodeID: "worker-2",
		Remove: []domain.Taint{{Key: "evict"}},
	}); err != nil {
		t.Fatalf("clear evict taint on worker-2 before scenario B: %v", err)
	}
	waitPhase9(t, 5*time.Second, "worker-2 Ready with zero taints", func() bool {
		resp, err := listNodesViaPool(ctx, cliPool)
		if err != nil {
			return false
		}
		for _, n := range resp.Nodes {
			if n.ID == "worker-2" {
				return n.Connectivity == domain.NodeReady && !n.Draining && len(n.Taints) == 0
			}
		}
		return false
	})

	origEpoch := recoveredPod.PlacementEpoch
	if _, err := cliPool.SetNodeTaints(ctx, &apiv1.SetNodeTaintsReq{
		NodeID: "worker-1",
		Upsert: []domain.Taint{{Key: "drain", Value: "true", Effect: domain.TaintEffectNoExecute}},
	}); err != nil {
		t.Fatalf("apply NoExecute taint to ready worker-1: %v", err)
	}
	waitPhase9(t, 8*time.Second, "volumeless StatefulSet pod evicted with PinnedNodeID preserved", func() bool {
		resp, err := getContainerViaPool(ctx, cliPool, "default", recoveredPod.ID)
		return err == nil && resp.Container.ActualState == domain.ActualPending && resp.Container.PinnedNodeID == "worker-1"
	})
	// 验证 worker-1 收到 FenceStop 并在本地驱动中移除旧副本，且控制面记录 TaintEvicted 事件。
	waitPhase9(t, 8*time.Second, "worker-1 executes FenceStop for evicted pod", func() bool {
		_, err := w1.drv.Inspect(ctx, recoveredPod.ID)
		return err != nil
	})
	waitPhase9(t, 5*time.Second, "TaintEvicted event recorded for recoveredPod", func() bool {
		var evResp *apiv1.ListEventsResp
		err := cliPool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			evResp, e = client.ListEvents(callCtx, &apiv1.ListEventsReq{
				Namespace:    "default",
				ResourceKind: "Container",
				ResourceID:   recoveredPod.ID,
				Reason:       "TaintEvicted",
			}, opts...)
			return e
		})
		if err != nil || evResp == nil {
			return false
		}
		for _, ev := range evResp.Events {
			if ev.NodeID == "worker-1" && ev.Epoch == origEpoch {
				return true
			}
		}
		return false
	})
	// 等待多轮对账确认：在 worker-2 健康且零污点可调度的条件下，无卷 StatefulSet 副本仍钉死在 worker-1 不发生漂移。
	time.Sleep(500 * time.Millisecond)
	checkResp, err := getContainerViaPool(ctx, cliPool, "default", recoveredPod.ID)
	if err != nil {
		t.Fatalf("GetContainer recoveredPod: %v", err)
	}
	if checkResp.Container.NodeID != "" || checkResp.Container.ActualState != domain.ActualPending ||
		checkResp.Container.PinnedNodeID != "worker-1" || checkResp.Container.PlacementEpoch != origEpoch {
		t.Fatalf("volumeless StatefulSet pod must stay Pending+pinned to worker-1 with unchanged epoch=%d even when worker-2 is schedulable, got node=%s state=%s pinned=%s epoch=%d",
			origEpoch, checkResp.Container.NodeID, checkResp.Container.ActualState, checkResp.Container.PinnedNodeID, checkResp.Container.PlacementEpoch)
	}
}
