//go:build linux

package linux_e2e_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/agent"
	"github.com/zixiliuyue/container-provisioner/internal/controlplane"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"github.com/zixiliuyue/container-provisioner/internal/runtime"
	"github.com/zixiliuyue/container-provisioner/internal/runtime/linux"
	"github.com/zixiliuyue/container-provisioner/internal/tlsx"

	"github.com/vishvananda/netlink"
	"golang.org/x/net/dns/dnsmessage"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// 为 Phase 12 全栈生产混沌 E2E 分配独立网桥、子网、cgroup 前缀与端口段，
// 避免与 provision_linux_test.go（10.89.x / raile2e*）及 oci_security_e2e_test.go（10.90.x / railp5n*）冲突。
const (
	prodServiceCIDR = "10.99.0.0/24"

	prodBridge1       = "railp12a"
	prodCIDR1         = "10.92.1.0/24"
	prodCgroupPrefix1 = "rail-p12-1"
	prodPortStart1    = int32(26400)
	prodPortEnd1      = int32(26599)

	prodBridge2       = "railp12b"
	prodCIDR2         = "10.92.2.0/24"
	prodCgroupPrefix2 = "rail-p12-2"
	prodPortStart2    = int32(26600)
	prodPortEnd2      = int32(26799)

	prodBridge3       = "railp12c"
	prodCIDR3         = "10.92.3.0/24"
	prodCgroupPrefix3 = "rail-p12-3"
	prodPortStart3    = int32(26800)
	prodPortEnd3      = int32(26999)
)

type prodMasterNode struct {
	id      string
	addr    string
	lis     net.Listener
	srv     *controlplane.Server
	cancel  context.CancelFunc
	done    chan error
	stopped atomic.Bool
}

func (n *prodMasterNode) stop() {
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

type prodRaftCluster struct {
	t       *testing.T
	pki     *tlsx.TestPKI
	masters []*prodMasterNode
	addrs   []string
}

func startProdRaftCluster(t *testing.T, masterIDs, agentIDs []string, rbacCfg controlplane.RBACConfig) *prodRaftCluster {
	t.Helper()
	pki := tlsx.GenerateTestPKI(t, masterIDs, agentIDs, []string{"127.0.0.1"})

	listeners := make([]net.Listener, len(masterIDs))
	addrs := make([]string, len(masterIDs))
	peers := make([]raft.Peer, len(masterIDs))
	for i, id := range masterIDs {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			for j := 0; j < i; j++ {
				_ = listeners[j].Close()
			}
			t.Fatalf("listen raft master %s: %v", id, err)
		}
		listeners[i] = lis
		addrs[i] = lis.Addr().String()
		peers[i] = raft.Peer{ID: id, Address: addrs[i]}
	}

	masters := make([]*prodMasterNode, len(masterIDs))
	for i, id := range masterIDs {
		pair := pki.MasterCerts[id]
		srv, err := controlplane.New(controlplane.Config{
			NodeID:                id,
			Peers:                 peers,
			ListenAddr:            addrs[i],
			DataDir:               t.TempDir(),
			Strategy:              domain.StrategySpread,
			ServiceCIDR:           prodServiceCIDR,
			HeartbeatInterval:     120 * time.Millisecond,
			LeaseTTL:              6 * time.Second, // 放宽租约避免 Raft 切主与 OverlayFS 拉取叠加引发误驱逐。
			ReconcileInterval:     50 * time.Millisecond,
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
		masters[i] = &prodMasterNode{
			id:     id,
			addr:   addrs[i],
			lis:    listeners[i],
			srv:    srv,
			cancel: cancel,
			done:   done,
		}
	}

	c := &prodRaftCluster{t: t, pki: pki, masters: masters, addrs: addrs}
	// 先注册 Master 清理钩子，配合后注册的 Agent 清理钩子利用 t.Cleanup LIFO 确保 Agent 先于控制面优雅退场。
	t.Cleanup(func() {
		for _, m := range c.masters {
			if m != nil {
				m.stop()
			}
		}
	})
	return c
}

func (c *prodRaftCluster) waitLeader(excludeID string, timeout time.Duration) *prodMasterNode {
	c.t.Helper()
	var found *prodMasterNode
	waitUntil(c.t, timeout, fmt.Sprintf("raft leader (exclude=%s)", excludeID), func() (bool, string) {
		for _, m := range c.masters {
			if m == nil || m.stopped.Load() || m.id == excludeID {
				continue
			}
			if m.srv.RaftStatus().Role == raft.RoleLeader {
				found = m
				return true, ""
			}
		}
		return false, "no active leader elected yet"
	})
	return found
}

func (c *prodRaftCluster) newClientPool(certFile, keyFile string) *apiv1.LeaderPool {
	c.t.Helper()
	pool, err := apiv1.NewLeaderPool(c.addrs, &tlsx.Config{
		CAFile:   c.pki.CACertPath,
		CertFile: certFile,
		KeyFile:  keyFile,
	}, nil, nil)
	if err != nil {
		c.t.Fatalf("NewLeaderPool: %v", err)
	}
	c.t.Cleanup(func() { _ = pool.Close() })
	return pool
}

// startProdE2EAgent 启动真实 Agent 并返回实例指针，以便测试直接查询其动态监听的 DNSServer 与 ServiceProxy 端口。
func startProdE2EAgent(t *testing.T, cfg agent.Config, drv runtime.RuntimeDriver) *agent.Agent {
	t.Helper()
	ag, err := agent.New(cfg, drv)
	if err != nil {
		t.Fatalf("agent.New(%s): %v", cfg.NodeID, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- ag.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case runErr := <-done:
			if runErr != nil {
				t.Errorf("agent %s exited with error: %v", cfg.NodeID, runErr)
			}
		case <-time.After(10 * time.Second):
			t.Errorf("timed out waiting for agent %s shutdown", cfg.NodeID)
		}
	})
	waitUntil(t, 8*time.Second, fmt.Sprintf("agent %s DNSServer and ServiceProxy started", cfg.NodeID), func() (bool, string) {
		if ag.DNSServer() == nil || ag.DNSServer().Addr() == "" {
			return false, "DNSServer not ready"
		}
		if ag.ServiceProxy() == nil {
			return false, "ServiceProxy not initialized"
		}
		return true, ""
	})
	return ag
}

// startUniqueExtraOCIRegistry 构造携带独占层内容摘要的未引用 OCI 镜像源，
// 确保 CollectImageGarbage 不仅回收 tag 引用，也能真实回收独占 layer 与 blob 字节。
func startUniqueExtraOCIRegistry(t *testing.T, repo, tag, marker string) (host, ref string) {
	t.Helper()
	layer := buildOCIGzipLayer(t, []e2eOCITarEntry{
		{name: "app/", isDir: true, mode: 0o755},
		{name: "app/gc-unique.txt", mode: 0o644, body: []byte(marker)},
	})
	cfgBytes, err := json.Marshal(map[string]any{
		"architecture": goruntime.GOARCH,
		"os":           "linux",
		"config": map[string]any{
			"Entrypoint": []string{"/bin/true"},
		},
	})
	if err != nil {
		t.Fatalf("marshal unused oci config: %v", err)
	}
	cfgDigest := digestBytes(cfgBytes)
	layerDigest := digestBytes(layer)
	manifestBytes, err := json.Marshal(map[string]any{
		"schemaVersion": 2,
		"mediaType":     "application/vnd.oci.image.manifest.v1+json",
		"config": map[string]any{
			"mediaType": "application/vnd.oci.image.config.v1+json",
			"digest":    cfgDigest,
			"size":      len(cfgBytes),
		},
		"layers": []map[string]any{
			{"mediaType": "application/vnd.oci.image.layer.v1.tar+gzip", "digest": layerDigest, "size": len(layer)},
		},
	})
	if err != nil {
		t.Fatalf("marshal unused oci manifest: %v", err)
	}
	manifestDigest := digestBytes(manifestBytes)
	blobs := map[string][]byte{
		cfgDigest:   cfgBytes,
		layerDigest: layer,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/v2/"+repo+"/manifests/"+tag, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
		w.Header().Set("Docker-Content-Digest", manifestDigest)
		_, _ = w.Write(manifestBytes)
	})
	mux.HandleFunc("/v2/"+repo+"/blobs/", func(w http.ResponseWriter, r *http.Request) {
		d := strings.TrimPrefix(r.URL.Path, "/v2/"+repo+"/blobs/")
		blob, ok := blobs[d]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Docker-Content-Digest", d)
		_, _ = w.Write(blob)
	})

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	host = srv.Listener.Addr().String()
	ref = fmt.Sprintf("%s/%s:%s", host, repo, tag)
	return host, ref
}

// TestPrivilegedProdClusterEndToEndChaos 在具备 CAP_SYS_ADMIN/CAP_NET_ADMIN 的真实 Linux 特权宿主机上
// 串联验收全部核心生产子系统：3 节点 mTLS Raft HA + RBAC + 3 台 OverlayFS/Seccomp/DNS/ServiceProxy/GC Agent，
// 覆盖跨租户鉴权拒绝、反亲和与 NoExecute 容忍 Deployment 跨越 Raft 切主零丢包滚动升级、
// OrderedReady StatefulSet 真实 UTS hostname 与 4 标签 Headless DNS、基于真实 cgroup 内存指标的 HPA 扩容、
// OCI GC 活跃层保护以及最终零资源泄漏核验。
func TestPrivilegedProdClusterEndToEndChaos(t *testing.T) {
	linux.RequireContainerPrivilegesOrSkip(t, "requires CAP_SYS_ADMIN and CAP_NET_ADMIN capabilities")

	ctx := context.Background()
	tmpDir := t.TempDir()
	workloadBin := buildStaticTestWorkload(t)
	regHost, imgRef := startE2EOCIRegistry(t, workloadBin, "demo/prod-app", "v1", "1000:1000")
	unusedHost, unusedImgRef := startUniqueExtraOCIRegistry(t, "demo/prod-unused", "gc-target", "unused-gc-marker-payload")

	type nodePlan struct {
		id           string
		bridge       string
		cidr         string
		cgroupPrefix string
		portStart    int32
		portEnd      int32
	}
	plans := []nodePlan{
		{id: "prod-n1", bridge: prodBridge1, cidr: prodCIDR1, cgroupPrefix: prodCgroupPrefix1, portStart: prodPortStart1, portEnd: prodPortEnd1},
		{id: "prod-n2", bridge: prodBridge2, cidr: prodCIDR2, cgroupPrefix: prodCgroupPrefix2, portStart: prodPortStart2, portEnd: prodPortEnd2},
		{id: "prod-n3", bridge: prodBridge3, cidr: prodCIDR3, cgroupPrefix: prodCgroupPrefix3, portStart: prodPortStart3, portEnd: prodPortEnd3},
	}
	bridges := []string{prodBridge1, prodBridge2, prodBridge3}
	cgroupPrefixes := []string{prodCgroupPrefix1, prodCgroupPrefix2, prodCgroupPrefix3}
	nodeIDs := []string{"prod-n1", "prod-n2", "prod-n3"}

	// 必须先于 Master/Agent 注册网桥与 cgroup 前缀清理钩子，利用 t.Cleanup 后进先出顺序在服务全部停机后兜底清理。
	t.Cleanup(func() {
		for _, br := range bridges {
			cleanupBridge(br)
		}
		for _, prefix := range cgroupPrefixes {
			cleanupCgroupPrefix(prefix)
		}
	})

	// 1. 启动启用 mTLS 与 RBAC 的 3 节点 Raft 控制面与 3 台特权 LinuxDriver Agent。
	cluster := startProdRaftCluster(t, []string{"m1", "m2", "m3"}, nodeIDs, controlplane.RBACConfig{
		Enabled:                true,
		BootstrapClusterAdmins: []string{"prod-admin"},
	})
	leader := cluster.waitLeader("", 10*time.Second)

	adminCert, adminKey := tlsx.IssueTenantTestCert(t, cluster.pki, "prod-admin", []string{"platform"}, []string{tlsx.RoleCLI})
	tenantCert, tenantKey := tlsx.IssueTenantTestCert(t, cluster.pki, "alice", []string{"team-a"}, []string{tlsx.RoleCLI})
	adminPool := cluster.newClientPool(adminCert, adminKey)
	tenantPool := cluster.newClientPool(tenantCert, tenantKey)

	agentsByNode := make(map[string]*agent.Agent, len(plans))
	driversByNode := make(map[string]*linux.Driver, len(plans))
	for _, p := range plans {
		stateDir := filepath.Join(tmpDir, p.id+"-state")
		drv := newLinuxDriver(t, linux.Config{
			StateDir:              stateDir,
			BridgeName:            p.bridge,
			BridgeCIDR:            p.cidr,
			CgroupPrefix:          p.cgroupPrefix,
			PortAllocator:         runtime.NewPortAllocator(p.portStart, p.portEnd, true),
			PidsMax:               128,
			StorageDriver:         linux.StorageDriverOverlay,
			OCIInsecureRegistries: []string{regHost, unusedHost},
		})
		pair := cluster.pki.AgentCerts[p.id]
		ag := startProdE2EAgent(t, agent.Config{
			NodeID:         p.id,
			MasterAddrs:    cluster.addrs,
			ListenAddr:     "127.0.0.1:0",
			Capacity:       domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 1024, DiskMB: 512},
			PortRangeStart: p.portStart,
			PortRangeEnd:   p.portEnd,
			Labels:         map[string]string{"node": p.id, "driver": "linux"},
			BackoffBase:    300 * time.Millisecond,
			BackoffMax:     time.Second,
			ServerTLS: &tlsx.Config{
				CAFile:            cluster.pki.CACertPath,
				CertFile:          pair.CertPath,
				KeyFile:           pair.KeyPath,
				RequireClientCert: true,
				AllowedClientOUs:  []string{tlsx.RoleMaster},
			},
			ClientTLS: &tlsx.Config{
				CAFile:   cluster.pki.CACertPath,
				CertFile: pair.CertPath,
				KeyFile:  pair.KeyPath,
			},
			DNS: &agent.DNSConfig{
				Enabled:       true,
				ListenAddr:    "127.0.0.1:0",
				ClusterDomain: domain.ClusterDomain,
			},
			// 单机同 netns 并行运行 3 台 Agent 时启用 BindLocalhostForTest 避免共享 VIP 端口冲突；
			// 注意边界：此时 DNSServer 与 ServiceProxy 监听宿主机 127.0.0.1，而容器 /etc/resolv.conf 仍指向各网桥网关
			// 10.92.{1,2,3}.1，因此 DNS 与 VIP HTTP 探测在宿主机回环套接字发起而非进入容器 netns。
			ServiceProxy: &agent.ServiceProxyConfig{
				Enabled:              true,
				NodeID:               p.id,
				BindLocalhostForTest: true,
				DialTimeout:          500 * time.Millisecond,
			},
			// 注入稳定 50% 磁盘水位样本，既真实启用 GC/滞回监控循环，又避免 CI 宿主机磁盘波动触发非预期驱逐。
			DiskPressure: agent.NodeDiskPressureConfig{
				Enabled:              true,
				HighThresholdPercent: 95,
				LowThresholdPercent:  85,
				CheckInterval:        2 * time.Second,
				StateDir:             stateDir,
				StatfsFn: func(string) (uint64, uint64, error) {
					return 50, 100, nil
				},
			},
		}, drv)
		agentsByNode[p.id] = ag
		driversByNode[p.id] = drv
	}
	waitProdNodesReady(t, adminPool, nodeIDs...)

	// 创建租户命名空间与局部角色，校验 RBAC 精确放行本命名空间并拒绝跨命名空间与集群级操作。
	if _, err := adminPool.CreateNamespace(ctx, &apiv1.CreateNamespaceReq{
		IdempotencyKey: "p12-ns-team-a",
		Name:           "team-a",
	}); err != nil {
		t.Fatalf("CreateNamespace(team-a): %v", err)
	}
	if _, err := adminPool.ApplyRole(ctx, &apiv1.ApplyRoleReq{
		Role: domain.RoleRecord{
			Namespace: "team-a",
			Name:      "tenant-dev",
			Rules: []domain.PolicyRule{
				{
					Resources: []string{domain.ResourceContainers, domain.ResourceDeployments, domain.ResourceServices, domain.ResourceEndpoints},
					Verbs:     []string{domain.VerbWildcard},
				},
			},
		},
	}); err != nil {
		t.Fatalf("ApplyRole(tenant-dev): %v", err)
	}
	if _, err := adminPool.ApplyRoleBinding(ctx, &apiv1.ApplyRoleBindingReq{
		RoleBinding: domain.RoleBindingRecord{
			Namespace: "team-a",
			Name:      "tenant-dev-binding",
			RoleRef:   "tenant-dev",
			Subjects:  []domain.SubjectRef{{Kind: domain.SubjectGroup, Name: "team-a"}},
		},
	}); err != nil {
		t.Fatalf("ApplyRoleBinding(tenant-dev-binding): %v", err)
	}

	if _, err := listContainersViaLeaderPool(ctx, tenantPool, "team-a"); err != nil {
		t.Fatalf("expected authorized tenant ListContainers(team-a) to succeed, got %v", err)
	}
	if _, err := listContainersViaLeaderPool(ctx, tenantPool, "default"); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected cross-namespace ListContainers(default) PermissionDenied, got %v", err)
	}
	err := tenantPool.CallControlPlane(ctx, false, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		_, e := client.CreateContainer(callCtx, &apiv1.CreateContainerReq{
			Namespace: "default",
			Name:      "unauthorized-ctr",
			Spec: domain.ContainerSpec{
				Image:     imgRef,
				Args:      []string{"-mode=serve", "-addr=:8080"},
				Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 32},
			},
		}, opts...)
		return e
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected cross-namespace CreateContainer(default) PermissionDenied, got %v", err)
	}
	if _, err := tenantPool.SetNodeTaints(ctx, &apiv1.SetNodeTaintsReq{
		NodeID: "prod-n3",
		Upsert: []domain.Taint{{Key: "dedicated", Value: "prod", Effect: domain.TaintEffectNoExecute}},
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected tenant SetNodeTaints PermissionDenied, got %v", err)
	}

	// 记录测试全生命周期内出现过的全部容器 ID、PID 与动态宿主机端口，供步骤 5 核验零泄漏（含滚动升级替换掉的旧副本）。
	var (
		trackMu   sync.Mutex
		allIDs    = make(map[string]struct{})
		allPIDs   = make(map[int]struct{})
		allPorts  = make(map[int32]struct{})
		trackRecs = func(recs []domain.ContainerRecord) {
			trackMu.Lock()
			defer trackMu.Unlock()
			for _, r := range recs {
				allIDs[r.ID] = struct{}{}
				if r.Pid > 0 {
					allPIDs[r.Pid] = struct{}{}
				}
				for _, pm := range r.AssignedPorts {
					if pm.HostPort > 0 {
						allPorts[pm.HostPort] = struct{}{}
					}
				}
			}
		}
	)

	// 2. 给 prod-n3 打 NoExecute 污点，验证 Deployment（反亲和 + NoExecute 容忍）与 ClusterIP Service
	//    在 Raft Leader 故障切换并发 RollingUpdate(MaxSurge=1, MaxUnavailable=0) 期间 HTTP 探针零失败。
	if _, err := adminPool.SetNodeTaints(ctx, &apiv1.SetNodeTaintsReq{
		NodeID: "prod-n3",
		Upsert: []domain.Taint{{Key: "dedicated", Value: "prod", Effect: domain.TaintEffectNoExecute}},
	}); err != nil {
		t.Fatalf("SetNodeTaints(prod-n3): %v", err)
	}

	svcResp, err := adminPool.CreateService(ctx, &apiv1.CreateServiceReq{
		IdempotencyKey: "p12-web-svc",
		Namespace:      "default",
		Name:           "prod-web-svc",
		Ports:          []domain.ServicePort{{Name: "http", Protocol: "tcp", Port: 8080, TargetPort: 8080}},
		Selector:       map[string]string{"app": "prod-web"},
	})
	if err != nil {
		t.Fatalf("CreateService(prod-web-svc): %v", err)
	}
	webClusterIP := svcResp.Service.ClusterIP

	noNewPrivs := true
	maxSurge := int32(1)
	maxUnavail := int32(0)
	prodSecurity := &domain.SecuritySpec{
		User:           "1000:1000",
		NoNewPrivs:     &noNewPrivs,
		CapDrop:        []string{"ALL"},
		SeccompProfile: domain.SeccompDefault,
		ReadOnlyRootfs: true,
	}
	webTemplate := domain.ContainerSpec{
		Image: imgRef,
		// 配置 1400ms 优雅摘流宽限期：当旧副本落在远端节点（prod-n2/prod-n3）时，prod-n1 的 ServiceProxy
		// 会先拨号本地 tcpProxy，一旦 DialContext 建立连接即跳出故障转移循环；若 :8080 过早关闭将直接返回 EOF。
		// 切主期间 Raft 选主（RaftElectionTimeout=300ms，约 300–600ms）+ Agent 重连退避（defaultRetryInterval=200ms）
		// + 心跳周期（HeartbeatInterval=120ms）叠加可达 620–920ms+，1400ms 可留足摘除裕度且仍安全低于 defaultGracePeriod（2s）。
		Args:      []string{"-mode=serve", "-addr=:8080", "-drain-delay=1400ms"},
		Env:       map[string]string{"APP_REV": "v1"},
		Labels:    map[string]string{"app": "prod-web"},
		Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 64, DiskMB: 32},
		Ports:     []domain.PortMapping{{ContainerPort: 8080, HostPort: 0, Protocol: "tcp"}},
		ReadinessProbe: &domain.ProbeSpec{
			Type:             domain.ProbeHTTP,
			Port:             8080,
			Path:             "/",
			Period:           200 * time.Millisecond,
			Timeout:          time.Second,
			FailureThreshold: 3,
			SuccessThreshold: 1,
		},
		Security: prodSecurity,
		Affinity: &domain.AffinitySpec{
			ContainerAntiAffinity: &domain.ContainerAffinityRule{
				RequiredDuringScheduling: []domain.ContainerAffinityTerm{
					{
						TopologyKey: "node",
						LabelSelector: domain.LabelSelector{
							MatchLabels: map[string]string{"app": "prod-web"},
						},
					},
				},
			},
		},
		Tolerations: []domain.Toleration{
			{Key: "dedicated", Operator: domain.TolerationOpEqual, Value: "prod", Effect: domain.TaintEffectNoExecute},
		},
	}

	depResp, err := adminPool.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		IdempotencyKey: "p12-web-dep",
		Namespace:      "default",
		Name:           "prod-web",
		Replicas:       2,
		Strategy: domain.DeploymentStrategy{
			Type: domain.StrategyRollingUpdate,
			RollingUpdate: &domain.RollingUpdateStrategy{
				MaxSurge:       &maxSurge,
				MaxUnavailable: &maxUnavail,
			},
		},
		Template: webTemplate,
	})
	if err != nil {
		t.Fatalf("CreateDeployment(prod-web): %v", err)
	}
	depID := depResp.Deployment.ID

	var webV1Pods []domain.ContainerRecord
	waitUntil(t, 45*time.Second, "prod-web v1 2 replicas running and ready", func() (bool, string) {
		resp, listErr := listContainersViaLeaderPool(ctx, adminPool, "default")
		if listErr != nil {
			return false, listErr.Error()
		}
		trackRecs(resp.Containers)
		var ready []domain.ContainerRecord
		for _, c := range resp.Containers {
			if c.DeploymentID == depID && c.ActualState == domain.ActualRunning && c.Ready {
				ready = append(ready, c)
			}
		}
		if len(ready) != 2 {
			return false, fmt.Sprintf("ready=%d", len(ready))
		}
		webV1Pods = ready
		return true, ""
	})
	if webV1Pods[0].NodeID == webV1Pods[1].NodeID {
		t.Fatalf("expected ContainerAntiAffinity to spread prod-web replicas across distinct nodes, both on %s", webV1Pods[0].NodeID)
	}

	// 验证 ClusterIP DNS 解析与 ServiceProxy 转发就绪。
	dnsAddr := agentsByNode["prod-n1"].DNSServer().Addr()
	webFQDN := "prod-web-svc.default.svc.cluster.local."
	waitUntil(t, 10*time.Second, "ClusterIP DNS A record synced", func() (bool, string) {
		msg, qErr := queryProdDNSUDP(dnsAddr, webFQDN, dnsmessage.TypeA)
		if qErr != nil {
			return false, qErr.Error()
		}
		ips := extractProdDNSA(msg)
		if len(ips) == 1 && ips[0] == webClusterIP {
			return true, ""
		}
		return false, fmt.Sprintf("got=%v want=[%s]", ips, webClusterIP)
	})
	var proxyAddr string
	waitUntil(t, 10*time.Second, "ServiceProxy endpoint ready for prod-web-svc", func() (bool, string) {
		addr, ok := agentsByNode["prod-n1"].ServiceProxy().ProxyEndpoint("default/prod-web-svc", 8080)
		if !ok || addr == "" {
			return false, "proxy endpoint not bound yet"
		}
		proxyAddr = addr
		return true, ""
	})

	// 关闭 HTTP Keep-Alive，确保每次探测建立新 TCP 连接真实穿越滚动升级期间的后端摘流/切换逻辑。
	probeClient := &http.Client{
		Timeout:   2 * time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	defer probeClient.CloseIdleConnections()
	probeURL := fmt.Sprintf("http://%s/", proxyAddr)
	waitUntil(t, 10*time.Second, "initial HTTP 200 via ServiceProxy", func() (bool, string) {
		resp, getErr := probeClient.Get(probeURL)
		if getErr != nil {
			return false, getErr.Error()
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "pid=1") {
			return false, fmt.Sprintf("status=%d body=%q", resp.StatusCode, strings.TrimSpace(string(body)))
		}
		return true, ""
	})

	probeCtx, stopProbes := context.WithCancel(ctx)
	var (
		probeMu     sync.Mutex
		probeTotal  int
		probeErrors []string
		probeDone   = make(chan struct{})
	)
	go func() {
		defer close(probeDone)
		ticker := time.NewTicker(40 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-probeCtx.Done():
				return
			case <-ticker.C:
				req, reqErr := http.NewRequestWithContext(probeCtx, http.MethodGet, probeURL, nil)
				if reqErr != nil {
					if probeCtx.Err() != nil {
						return
					}
					probeMu.Lock()
					probeErrors = append(probeErrors, fmt.Sprintf("NewRequest err=%v", reqErr))
					probeMu.Unlock()
					continue
				}
				resp, getErr := probeClient.Do(req)
				if getErr != nil {
					if probeCtx.Err() != nil {
						return
					}
					probeMu.Lock()
					probeErrors = append(probeErrors, fmt.Sprintf("GET err=%v", getErr))
					probeMu.Unlock()
					continue
				}
				body, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				probeMu.Lock()
				probeTotal++
				if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "pid=1") {
					probeErrors = append(probeErrors, fmt.Sprintf("status=%d body=%q", resp.StatusCode, strings.TrimSpace(string(body))))
				}
				probeMu.Unlock()
			}
		}
	}()

	curDep, err := adminPool.GetDeployment(ctx, &apiv1.GetDeploymentReq{Namespace: "default", ID: depID})
	if err != nil {
		stopProbes()
		<-probeDone
		t.Fatalf("GetDeployment(prod-web): %v", err)
	}
	v2Template := webTemplate
	v2Template.Env = map[string]string{"APP_REV": "v2"}
	updatedDep, err := adminPool.UpdateDeployment(ctx, &apiv1.UpdateDeploymentReq{
		Namespace:       "default",
		ID:              depID,
		Template:        v2Template,
		ExpectedVersion: curDep.Deployment.Version,
		ChangeReason:    "phase12-rolling-update-chaos",
	})
	if err != nil {
		stopProbes()
		<-probeDone
		t.Fatalf("UpdateDeployment(prod-web v2): %v", err)
	}
	v2Hash := updatedDep.Deployment.SpecHash

	// 先等待至少 1 个 v2 副本被控制面创建/下发，再终止当前 Raft Leader，
	// 确保切主稳定落在滚动升级途中而非 UpdateDeployment 尚未对账之前，验证 LeaderPool 透明重定向与零断流收敛。
	waitUntil(t, 10*time.Second, "at least one prod-web v2 container created before leader failover", func() (bool, string) {
		lResp, lErr := listContainersViaLeaderPool(ctx, adminPool, "default")
		if lErr != nil {
			return false, fmt.Sprintf("ListContainers err=%v", lErr)
		}
		trackRecs(lResp.Containers)
		for _, c := range lResp.Containers {
			if c.DeploymentID == depID && c.DeploymentSpecHash == v2Hash {
				return true, ""
			}
		}
		return false, fmt.Sprintf("no container with deployment=%s specHash=%s yet", depID, v2Hash)
	})
	oldLeaderID := leader.id
	leader.stop()
	newLeader := cluster.waitLeader(oldLeaderID, 10*time.Second)
	if newLeader.id == oldLeaderID {
		stopProbes()
		<-probeDone
		t.Fatalf("expected new Raft leader after stopping %s", oldLeaderID)
	}

	var webV2Pods []domain.ContainerRecord
	waitUntil(t, 45*time.Second, "prod-web v2 rolling update convergence", func() (bool, string) {
		dResp, dErr := adminPool.GetDeployment(ctx, &apiv1.GetDeploymentReq{Namespace: "default", ID: depID})
		if dErr != nil {
			return false, fmt.Sprintf("GetDeployment err=%v", dErr)
		}
		lResp, lErr := listContainersViaLeaderPool(ctx, adminPool, "default")
		if lErr != nil {
			return false, fmt.Sprintf("ListContainers err=%v", lErr)
		}
		trackRecs(lResp.Containers)
		var v2Ready []domain.ContainerRecord
		for _, c := range lResp.Containers {
			if c.DeploymentID == depID && c.DeploymentSpecHash == v2Hash && c.ActualState == domain.ActualRunning && c.Ready {
				v2Ready = append(v2Ready, c)
			}
		}
		st := dResp.Deployment.Status
		if st.Replicas == 2 && st.UpdatedReplicas == 2 && st.ReadyReplicas == 2 && len(v2Ready) == 2 {
			webV2Pods = v2Ready
			return true, ""
		}
		return false, fmt.Sprintf("status=%+v v2Ready=%d", st, len(v2Ready))
	})

	stopProbes()
	<-probeDone
	probeMu.Lock()
	gotTotal, gotErrs := probeTotal, slices.Clone(probeErrors)
	probeMu.Unlock()
	if gotTotal < 5 {
		t.Fatalf("expected at least 5 HTTP probes during RollingUpdate+failover, got %d", gotTotal)
	}
	if len(gotErrs) > 0 {
		t.Fatalf("expected 0 HTTP probe failures during RollingUpdate+Raft failover, got %d failure(s): %v", len(gotErrs), gotErrs)
	}
	if webV2Pods[0].NodeID == webV2Pods[1].NodeID {
		t.Fatalf("expected ContainerAntiAffinity preserved after RollingUpdate, both v2 replicas on %s", webV2Pods[0].NodeID)
	}
	if curProxyAddr, ok := agentsByNode["prod-n1"].ServiceProxy().ProxyEndpoint("default/prod-web-svc", 8080); !ok || curProxyAddr != proxyAddr {
		t.Fatalf("expected ServiceProxy endpoint to stay constant at %q across RollingUpdate+Raft failover, got ok=%v addr=%q", proxyAddr, ok, curProxyAddr)
	}

	// 3. 验证 OrderedReady StatefulSet：严格序号顺序、真实 Linux UTS hostname（HTTP + Exec）与 4 标签 Headless DNS/SRV。
	stsHLResp, err := adminPool.CreateService(ctx, &apiv1.CreateServiceReq{
		IdempotencyKey: "p12-sts-hl",
		Namespace:      "default",
		Name:           "prod-sts-hl",
		ClusterIP:      domain.ClusterIPNone,
		Ports:          []domain.ServicePort{{Name: "http", Protocol: "tcp", Port: 8080, TargetPort: 8080}},
		Selector:       map[string]string{"app": "prod-sts"},
	})
	if err != nil {
		t.Fatalf("CreateService(prod-sts-hl): %v", err)
	}
	stsResp, err := adminPool.CreateStatefulSet(ctx, &apiv1.CreateStatefulSetReq{
		IdempotencyKey:      "p12-sts-create",
		Namespace:           "default",
		Name:                "prod-sts",
		ServiceName:         "prod-sts-hl",
		Replicas:            2,
		PodManagementPolicy: domain.OrderedReady,
		Template: domain.ContainerSpec{
			Image:     imgRef,
			Args:      []string{"-mode=serve", "-addr=:8080"},
			Labels:    map[string]string{"app": "prod-sts"},
			Resources: domain.ResourceSpec{CPUMillis: 150, MemoryMB: 64, DiskMB: 32},
			Ports:     []domain.PortMapping{{ContainerPort: 8080, HostPort: 0, Protocol: "tcp"}},
			ReadinessProbe: &domain.ProbeSpec{
				Type:             domain.ProbeHTTP,
				Port:             8080,
				Path:             "/",
				Period:           200 * time.Millisecond,
				Timeout:          time.Second,
				FailureThreshold: 3,
				SuccessThreshold: 1,
			},
			Security: prodSecurity,
		},
		VolumeClaimTemplates: []domain.VolumeClaimTemplate{
			{Name: "data", SizeMB: 64, Target: "/data"},
		},
	})
	if err != nil {
		t.Fatalf("CreateStatefulSet(prod-sts): %v", err)
	}
	stsID := stsResp.StatefulSet.ID

	var stsPods []domain.ContainerRecord
	waitUntil(t, 45*time.Second, "StatefulSet prod-sts-0 and prod-sts-1 ready", func() (bool, string) {
		resp, listErr := listContainersViaLeaderPool(ctx, adminPool, "default")
		if listErr != nil {
			return false, listErr.Error()
		}
		trackRecs(resp.Containers)
		var found []domain.ContainerRecord
		for _, c := range resp.Containers {
			if c.OwnerKind == domain.OwnerKindStatefulSet && c.OwnerID == stsID &&
				c.ActualState == domain.ActualRunning && c.Ready && c.IPAddress != "" {
				found = append(found, c)
			}
		}
		if len(found) != 2 {
			return false, fmt.Sprintf("ready=%d", len(found))
		}
		stsPods = found
		return true, ""
	})
	podsByOrd := map[int32]domain.ContainerRecord{}
	for _, p := range stsPods {
		if p.Ordinal == nil {
			t.Fatalf("statefulset pod %s missing ordinal", p.ID)
		}
		podsByOrd[*p.Ordinal] = p
	}
	pod0, pod1 := podsByOrd[0], podsByOrd[1]
	if !pod1.CreatedAt.After(pod0.CreatedAt) {
		t.Fatalf("OrderedReady violation: pod1 created %s not after pod0 created %s", pod1.CreatedAt, pod0.CreatedAt)
	}
	// prod-sts 未容忍 prod-n3 上的 NoExecute 污点，应严格避开 prod-n3。
	if pod0.NodeID == "prod-n3" || pod1.NodeID == "prod-n3" {
		t.Fatalf("expected StatefulSet without toleration to avoid tainted prod-n3, got pod0=%s pod1=%s", pod0.NodeID, pod1.NodeID)
	}
	for _, tc := range []struct {
		ord  int32
		pod  domain.ContainerRecord
		host string
	}{
		{0, pod0, "prod-sts-0"},
		{1, pod1, "prod-sts-1"},
	} {
		// 经 HTTP 与容器命名空间 Exec 双重验证内核真实 UTS hostname。
		resp, getErr := probeClient.Get(fmt.Sprintf("http://%s:8080/", tc.pod.IPAddress))
		if getErr != nil {
			t.Fatalf("HTTP probe to %s (%s) failed: %v", tc.host, tc.pod.IPAddress, getErr)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "hostname="+tc.host) || !strings.Contains(string(body), "pid=1") {
			t.Fatalf("unexpected HTTP identity for %s: status=%d body=%q", tc.host, resp.StatusCode, strings.TrimSpace(string(body)))
		}
		// Exec 进程不是容器 PID 1（PID 1 为常驻 serve 主进程），此处断言真实 UTS Hostname。
		execInfo := execInfoViaLeaderPool(t, adminPool, tc.pod.ID)
		if !strings.Contains(execInfo, "HOSTNAME="+tc.host) {
			t.Fatalf("unexpected Exec -mode=info output for %s: %q", tc.host, execInfo)
		}
		wantVol := domain.StatefulSetVolumeName("default", "prod-sts", "data", tc.ord)
		if len(tc.pod.Spec.Volumes) != 1 || tc.pod.Spec.Volumes[0].Name != wantVol {
			t.Fatalf("expected scoped PVC %s on %s, got %+v", wantVol, tc.host, tc.pod.Spec.Volumes)
		}
	}

	fqdn0 := "prod-sts-0.prod-sts-hl.default.svc.cluster.local."
	fqdn1 := "prod-sts-1.prod-sts-hl.default.svc.cluster.local."
	wantSRVTargets := []string{
		strings.TrimSuffix(fqdn0, "."),
		strings.TrimSuffix(fqdn1, "."),
	}
	slices.Sort(wantSRVTargets)
	srvName := "_http._tcp.prod-sts-hl.default.svc.cluster.local."
	waitUntil(t, 10*time.Second, "Headless 4-label per-pod DNS A and SRV synced", func() (bool, string) {
		msg0, err0 := queryProdDNSUDP(dnsAddr, fqdn0, dnsmessage.TypeA)
		if err0 != nil {
			return false, fmt.Sprintf("query %s: %v", fqdn0, err0)
		}
		msg1, err1 := queryProdDNSUDP(dnsAddr, fqdn1, dnsmessage.TypeA)
		if err1 != nil {
			return false, fmt.Sprintf("query %s: %v", fqdn1, err1)
		}
		msgSRV, errSRV := queryProdDNSUDP(dnsAddr, srvName, dnsmessage.TypeSRV)
		if errSRV != nil {
			return false, fmt.Sprintf("query %s: %v", srvName, errSRV)
		}
		a0 := extractProdDNSA(msg0)
		a1 := extractProdDNSA(msg1)
		srvRecords := extractProdDNSSRVRecords(msgSRV)
		if len(a0) != 1 || a0[0] != pod0.IPAddress || len(a1) != 1 || a1[0] != pod1.IPAddress {
			return false, fmt.Sprintf("a0=%v(want [%s]) a1=%v(want [%s])", a0, pod0.IPAddress, a1, pod1.IPAddress)
		}
		if len(srvRecords) != len(wantSRVTargets) {
			return false, fmt.Sprintf("srv=%+v want targets=%v port=8080", srvRecords, wantSRVTargets)
		}
		gotTargets := make([]string, 0, len(srvRecords))
		for _, rec := range srvRecords {
			if rec.port != 8080 {
				return false, fmt.Sprintf("srv record %+v port=%d want=8080", rec, rec.port)
			}
			gotTargets = append(gotTargets, rec.target)
		}
		slices.Sort(gotTargets)
		if !slices.Equal(gotTargets, wantSRVTargets) {
			return false, fmt.Sprintf("srv targets=%v want=%v", gotTargets, wantSRVTargets)
		}
		return true, ""
	})

	// 4. 基于 testworkload -mode=alloc 的真实 Linux cgroup 内存指标驱动 HPA 扩容，并验证 OCI GC 保护活跃运行层。
	//    说明：testworkload -mode=alloc 分配并逐页写入内存以产生确定性 cgroup RSS，避免 CI 宿主机 CPU 抖动导致误判。
	memDepResp, err := adminPool.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
		IdempotencyKey: "p12-mem-dep",
		Namespace:      "default",
		Name:           "prod-mem",
		Replicas:       1,
		Strategy: domain.DeploymentStrategy{
			Type: domain.StrategyRollingUpdate,
			RollingUpdate: &domain.RollingUpdateStrategy{
				MaxSurge:       &maxSurge,
				MaxUnavailable: &maxUnavail,
			},
		},
		Template: domain.ContainerSpec{
			Image:     imgRef,
			Args:      []string{"-mode=alloc", "-mb=48"},
			Labels:    map[string]string{"app": "prod-mem"},
			Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 32},
			Security:  prodSecurity,
			Tolerations: []domain.Toleration{
				{Key: "dedicated", Operator: domain.TolerationOpEqual, Value: "prod", Effect: domain.TaintEffectNoExecute},
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateDeployment(prod-mem): %v", err)
	}
	memDepID := memDepResp.Deployment.ID

	waitUntil(t, 30*time.Second, "prod-mem running with >=40MiB real cgroup MemoryBytes", func() (bool, string) {
		lResp, lErr := listContainersViaLeaderPool(ctx, adminPool, "default")
		if lErr != nil {
			return false, lErr.Error()
		}
		trackRecs(lResp.Containers)
		var memPodID string
		for _, c := range lResp.Containers {
			if c.DeploymentID != memDepID || c.ActualState != domain.ActualRunning || !c.Ready {
				continue
			}
			memPodID = c.ID
		}
		if memPodID == "" {
			return false, "prod-mem pod not ready yet"
		}
		var statsResp *apiv1.GetContainerStatsResp
		sErr := adminPool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			statsResp, e = client.GetContainerStats(callCtx, &apiv1.GetContainerStatsReq{ContainerID: memPodID}, opts...)
			return e
		})
		if sErr != nil {
			return false, sErr.Error()
		}
		if len(statsResp.Stats) != 1 || statsResp.Stats[0].MemoryBytes < 40*1024*1024 {
			return false, fmt.Sprintf("stats=%+v", statsResp.Stats)
		}
		return true, ""
	})

	hpaResp, err := adminPool.CreateHPA(ctx, &apiv1.CreateHPAReq{
		IdempotencyKey:       "p12-mem-hpa",
		Namespace:            "default",
		Name:                 "prod-mem-hpa",
		TargetDeployment:     "prod-mem",
		MinReplicas:          1,
		MaxReplicas:          3,
		TargetMemPercent:     20,
		ScaleUpCooldownSec:   60,
		ScaleDownCooldownSec: 300,
	})
	if err != nil {
		t.Fatalf("CreateHPA(prod-mem-hpa): %v", err)
	}
	hpaID := hpaResp.HPA.ID

	waitUntil(t, 25*time.Second, "HPA scale-up and HPAScaled event", func() (bool, string) {
		dResp, dErr := adminPool.GetDeployment(ctx, &apiv1.GetDeploymentReq{Namespace: "default", ID: memDepID})
		if dErr != nil {
			return false, dErr.Error()
		}
		if dResp.Deployment.Replicas < 2 {
			return false, fmt.Sprintf("replicas=%d", dResp.Deployment.Replicas)
		}
		var evResp *apiv1.ListEventsResp
		eErr := adminPool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			evResp, e = client.ListEvents(callCtx, &apiv1.ListEventsReq{
				Namespace:  "default",
				ResourceID: hpaID,
				Reason:     "HPAScaled",
				Limit:      10,
			}, opts...)
			return e
		})
		if eErr != nil {
			return false, eErr.Error()
		}
		if len(evResp.Events) == 0 {
			return false, "HPAScaled event not yet recorded"
		}
		return true, ""
	})

	// 在确定运行着 imgRef 容器的节点上拉取额外未使用镜像并执行 GC，校验活跃镜像/Overlay 层不受影响而未使用镜像与独占层被回收。
	gcDrv := driversByNode[pod0.NodeID]
	if err := gcDrv.EnsureImage(ctx, unusedImgRef); err != nil {
		t.Fatalf("EnsureImage(unusedImgRef) on %s: %v", pod0.NodeID, err)
	}
	if !gcDrv.IsImageReady(unusedImgRef) {
		t.Fatalf("expected unused image %s to be cached before GC", unusedImgRef)
	}
	gcRes, err := gcDrv.CollectImageGarbage(nil, 0)
	if err != nil {
		t.Fatalf("CollectImageGarbage on %s: %v", pod0.NodeID, err)
	}
	if !slices.Contains(gcRes.RemovedRefs, unusedImgRef) {
		t.Fatalf("expected unused ref %s removed by GC, got %+v", unusedImgRef, gcRes)
	}
	if len(gcRes.RemovedLayers) == 0 || len(gcRes.RemovedBlobs) == 0 || gcRes.ReclaimedBytes <= 0 {
		t.Fatalf("expected unused image unique layer/blob/bytes reclaimed, got %+v", gcRes)
	}
	if gcDrv.IsImageReady(unusedImgRef) {
		t.Fatalf("expected unused image %s evicted after GC", unusedImgRef)
	}
	if !gcDrv.IsImageReady(imgRef) {
		t.Fatalf("expected active image %s retained after GC", imgRef)
	}
	// 复核 GC 后活跃容器仍正常提供 HTTP 响应（OverlayFS lowerdir 完好无损）。
	resp, err := probeClient.Get(fmt.Sprintf("http://%s:8080/", pod0.IPAddress))
	if err != nil {
		t.Fatalf("HTTP probe to %s after GC failed: %v", pod0.Hostname, err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "hostname=prod-sts-0") {
		t.Fatalf("unexpected HTTP response after GC: status=%d body=%q", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	// 5. 先删除 HPA 解除依赖，再删除全部工作负载与 Service，等待全部容器彻底终结后校验零内核资源泄漏。
	if _, err := adminPool.DeleteHPA(ctx, &apiv1.DeleteHPAReq{Namespace: "default", ID: hpaID}); err != nil {
		t.Fatalf("DeleteHPA: %v", err)
	}
	waitUntil(t, 15*time.Second, "HPA deleted", func() (bool, string) {
		_, gErr := adminPool.GetHPA(ctx, &apiv1.GetHPAReq{Namespace: "default", ID: hpaID})
		if status.Code(gErr) == codes.NotFound {
			return true, ""
		}
		return false, fmt.Sprintf("err=%v", gErr)
	})
	for _, delDepID := range []string{memDepID, depID} {
		if _, err := adminPool.DeleteDeployment(ctx, &apiv1.DeleteDeploymentReq{Namespace: "default", ID: delDepID}); err != nil {
			t.Fatalf("DeleteDeployment(%s): %v", delDepID, err)
		}
	}
	if _, err := adminPool.DeleteStatefulSet(ctx, &apiv1.DeleteStatefulSetReq{Namespace: "default", ID: stsID}); err != nil {
		t.Fatalf("DeleteStatefulSet(%s): %v", stsID, err)
	}
	if _, err := adminPool.DeleteService(ctx, &apiv1.DeleteServiceReq{Namespace: "default", ID: svcResp.Service.ID}); err != nil {
		t.Fatalf("DeleteService(prod-web-svc): %v", err)
	}
	if _, err := adminPool.DeleteService(ctx, &apiv1.DeleteServiceReq{Namespace: "default", ID: stsHLResp.Service.ID}); err != nil {
		t.Fatalf("DeleteService(prod-sts-hl): %v", err)
	}

	waitUntil(t, 30*time.Second, "all default namespace containers deleted", func() (bool, string) {
		lResp, lErr := listContainersViaLeaderPool(ctx, adminPool, "default")
		if lErr != nil {
			return false, lErr.Error()
		}
		trackRecs(lResp.Containers)
		if len(lResp.Containers) == 0 {
			return true, ""
		}
		return false, fmt.Sprintf("remaining=%d", len(lResp.Containers))
	})

	trackMu.Lock()
	ids := make([]string, 0, len(allIDs))
	for id := range allIDs {
		ids = append(ids, id)
	}
	pids := make(map[int]struct{}, len(allPIDs))
	for pid := range allPIDs {
		pids[pid] = struct{}{}
	}
	ports := make(map[int32]struct{}, len(allPorts))
	for port := range allPorts {
		ports[port] = struct{}{}
	}
	trackMu.Unlock()

	// 在 t.Cleanup 删除网桥前校验全部历史容器进程、宿主机端口、veth、网桥 slave 与 cgroup 目录零残留。
	assertZeroLeaksForCluster(t, bridges, cgroupPrefixes, ids, pids, ports)
}

func waitProdNodesReady(t *testing.T, pool *apiv1.LeaderPool, nodeIDs ...string) {
	t.Helper()
	waitUntil(t, 15*time.Second, fmt.Sprintf("nodes %v Ready", nodeIDs), func() (bool, string) {
		var resp *apiv1.ListNodesResp
		err := pool.CallControlPlane(context.Background(), true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = client.ListNodes(callCtx, &apiv1.ListNodesReq{}, opts...)
			return e
		})
		if err != nil {
			return false, err.Error()
		}
		states := make(map[string]domain.NodeConnectivity, len(resp.Nodes))
		for _, n := range resp.Nodes {
			states[n.ID] = n.Connectivity
		}
		for _, id := range nodeIDs {
			if states[id] != domain.NodeReady {
				return false, fmt.Sprintf("node %s state=%q (all=%v)", id, states[id], states)
			}
		}
		return true, ""
	})
}

func listContainersViaLeaderPool(ctx context.Context, pool *apiv1.LeaderPool, namespace string) (*apiv1.ListContainersResp, error) {
	var resp *apiv1.ListContainersResp
	err := pool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var e error
		resp, e = client.ListContainers(callCtx, &apiv1.ListContainersReq{Namespace: namespace}, opts...)
		return e
	})
	return resp, err
}

func execInfoViaLeaderPool(t *testing.T, pool *apiv1.LeaderPool, containerID string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var out strings.Builder
	err := pool.CallControlPlane(ctx, false, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		out.Reset()
		stream, err := client.ExecContainer(callCtx, opts...)
		if err != nil {
			return err
		}
		if err := stream.Send(&apiv1.ExecFrame{
			Init: &apiv1.ExecInit{
				ContainerID: containerID,
				Command:     []string{"/bin/app", "-mode=info"},
			},
		}); err != nil {
			return err
		}
		if err := stream.CloseSend(); err != nil {
			return err
		}
		var sawExited bool
		for {
			fr, recvErr := stream.Recv()
			if errors.Is(recvErr, io.EOF) {
				break
			}
			if recvErr != nil {
				return recvErr
			}
			if len(fr.Data) > 0 && fr.Stream != "stderr" {
				out.Write(fr.Data)
			}
			if fr.Exited {
				sawExited = true
				if fr.Error != "" || fr.ExitCode != 0 {
					return fmt.Errorf("exec exit=%d err=%q", fr.ExitCode, fr.Error)
				}
			}
		}
		if !sawExited {
			return errors.New("exec stream ended without exit frame")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("execInfoViaLeaderPool(%s) failed: %v", containerID, err)
	}
	return out.String()
}

type prodSRVRecord struct {
	target string
	port   uint16
}

func queryProdDNSUDP(addr, name string, qtype dnsmessage.Type) (dnsmessage.Message, error) {
	conn, err := net.DialTimeout("udp", addr, 2*time.Second)
	if err != nil {
		return dnsmessage.Message{}, fmt.Errorf("dial dns udp %s: %w", addr, err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))

	b := dnsmessage.NewBuilder(nil, dnsmessage.Header{ID: 1202, RecursionDesired: true})
	_ = b.StartQuestions()
	_ = b.Question(dnsmessage.Question{
		Name:  dnsmessage.MustNewName(name),
		Type:  qtype,
		Class: dnsmessage.ClassINET,
	})
	raw, err := b.Finish()
	if err != nil {
		return dnsmessage.Message{}, fmt.Errorf("pack dns query %s: %w", name, err)
	}
	if _, err := conn.Write(raw); err != nil {
		return dnsmessage.Message{}, fmt.Errorf("write dns query %s: %w", name, err)
	}
	buf := make([]byte, 4096)
	n, err := conn.Read(buf)
	if err != nil {
		return dnsmessage.Message{}, fmt.Errorf("read dns response %s: %w", name, err)
	}
	var msg dnsmessage.Message
	if err := msg.Unpack(buf[:n]); err != nil {
		return dnsmessage.Message{}, fmt.Errorf("unpack dns response %s: %w", name, err)
	}
	return msg, nil
}

func extractProdDNSA(msg dnsmessage.Message) []string {
	var ips []string
	for _, ans := range msg.Answers {
		if a, ok := ans.Body.(*dnsmessage.AResource); ok {
			ips = append(ips, net.IP(a.A[:]).String())
		}
	}
	return ips
}

func extractProdDNSSRVRecords(msg dnsmessage.Message) []prodSRVRecord {
	var records []prodSRVRecord
	for _, ans := range msg.Answers {
		if srv, ok := ans.Body.(*dnsmessage.SRVResource); ok {
			records = append(records, prodSRVRecord{
				target: strings.TrimSuffix(srv.Target.String(), "."),
				port:   srv.Port,
			})
		}
	}
	return records
}

// assertZeroLeaksForCluster 复用 provision_linux_test.go 的底层校验原语，
// 对任意数量节点网桥与 cgroup 前缀核验零残留进程、端口、veth、网桥 slave 与 cgroup 目录。
func assertZeroLeaksForCluster(t *testing.T, bridges, cgroupPrefixes, containerIDs []string, pids map[int]struct{}, ports map[int32]struct{}) {
	t.Helper()
	for pid := range pids {
		if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
			t.Errorf("leaked container process pid=%d (kill(0) err=%v)", pid, err)
		}
	}
	for port := range ports {
		if !isTCPPortBindable(port) {
			t.Errorf("leaked host port %d still occupied after delete", port)
		}
	}
	for _, id := range containerIDs {
		for _, brName := range bridges {
			hostVeth := expectedHostVeth(brName, id)
			if _, err := netlink.LinkByName(hostVeth); err == nil {
				t.Errorf("leaked host veth %s on bridge %s for container %s", hostVeth, brName, id)
			} else if !isLinkNotFound(err) {
				t.Errorf("check host veth %s on bridge %s for container %s failed: %v", hostVeth, brName, id, err)
			}
		}
		for _, prefix := range cgroupPrefixes {
			for _, dir := range findContainerCgroupDirs(prefix, id) {
				t.Errorf("leaked cgroup dir %s", dir)
			}
		}
	}
	for _, brName := range bridges {
		slaves, err := listBridgeSlaves(brName)
		if err != nil {
			t.Errorf("list slaves on bridge %s failed: %v", brName, err)
			continue
		}
		if len(slaves) > 0 {
			t.Errorf("bridge %s has leaked slave veths: %v", brName, slaves)
		}
	}
}
