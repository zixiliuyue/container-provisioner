package chaos_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"sort"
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
	"github.com/zixiliuyue/container-provisioner/internal/oci"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"github.com/zixiliuyue/container-provisioner/internal/runtime"
	"github.com/zixiliuyue/container-provisioner/internal/runtime/sim"
	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// chaosDiskGCDriver 在无特权 SimDriver 上叠加 ImageDriver、ImagePinDriver 与 DiskGCDriver 能力，
// 通过可控拉取闸门与快照计数确定性验证“在途拉取 Pin 保护、未引用镜像/遗留目录 GC 与启动交接后 Unpin”。
type chaosDiskGCDriver struct {
	*sim.Driver

	mu             sync.Mutex
	cached         map[string]bool
	staleDirs      map[string]bool
	pinned         map[string]int
	pinCountAtGC   map[string]int
	blockedPulls   map[string]chan struct{}
	pullStartedCh  map[string]chan struct{}
	inFlightPulls  map[string]int
	removedRefs    []string
	removedDirs    []string
	gcRunCount     int
	prunedDirCount int
}

func newChaosDiskGCDriver(portAlloc *runtime.PortAllocator, initialImages, initialStaleDirs []string) *chaosDiskGCDriver {
	cached := make(map[string]bool, len(initialImages))
	for _, img := range initialImages {
		cached[img] = true
	}
	staleDirs := make(map[string]bool, len(initialStaleDirs))
	for _, dir := range initialStaleDirs {
		staleDirs[dir] = true
	}
	return &chaosDiskGCDriver{
		Driver:        sim.NewDriver(sim.SimConfig{PortAllocator: portAlloc}),
		cached:        cached,
		staleDirs:     staleDirs,
		pinned:        make(map[string]int),
		pinCountAtGC:  make(map[string]int),
		blockedPulls:  make(map[string]chan struct{}),
		pullStartedCh: make(map[string]chan struct{}),
		inFlightPulls: make(map[string]int),
	}
}

// blockPull 为指定镜像安装一次性阻塞闸门，用于在 EnsureImage 途中确定性触发 GC 与磁盘压力。
func (d *chaosDiskGCDriver) blockPull(ref string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.blockedPulls[ref] = make(chan struct{})
	d.pullStartedCh[ref] = make(chan struct{}, 1)
}

func (d *chaosDiskGCDriver) waitPullStarted(t *testing.T, ref string, timeout time.Duration) {
	t.Helper()
	d.mu.Lock()
	ch := d.pullStartedCh[ref]
	d.mu.Unlock()
	if ch == nil {
		t.Fatalf("no pullStarted channel registered for %s", ref)
	}
	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatalf("timed out waiting for EnsureImage(%s) to start", ref)
	}
}

func (d *chaosDiskGCDriver) releasePull(ref string) {
	d.mu.Lock()
	ch := d.blockedPulls[ref]
	delete(d.blockedPulls, ref)
	d.mu.Unlock()
	if ch != nil {
		close(ch)
	}
}

// PinImage 按引用计数锁定镜像，并返回幂等的 unpin 闭包（与真实 oci.Store.PinRef 语义一致）。
func (d *chaosDiskGCDriver) PinImage(ref string) (func(), error) {
	d.mu.Lock()
	d.pinned[ref]++
	d.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			d.mu.Lock()
			if d.pinned[ref] > 1 {
				d.pinned[ref]--
			} else {
				delete(d.pinned, ref)
			}
			d.mu.Unlock()
		})
	}, nil
}

func (d *chaosDiskGCDriver) IsImageReady(ref string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.cached[ref]
}

func (d *chaosDiskGCDriver) EnsureImage(ctx context.Context, ref string) error {
	d.mu.Lock()
	d.inFlightPulls[ref]++
	// 模拟内存态在途拉取登记（对应 oci.Store 的 flights/activePullDigests），供 GC 在拉取期间保护该镜像。
	gate := d.blockedPulls[ref]
	started := d.pullStartedCh[ref]
	d.mu.Unlock()

	if started != nil {
		select {
		case started <- struct{}{}:
		default:
		}
	}
	defer func() {
		d.mu.Lock()
		if d.inFlightPulls[ref] > 1 {
			d.inFlightPulls[ref]--
		} else {
			delete(d.inFlightPulls, ref)
		}
		d.mu.Unlock()
	}()

	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	d.mu.Lock()
	d.cached[ref] = true
	d.mu.Unlock()
	return nil
}

// CollectImageGarbage 记录触发 GC 瞬间的各镜像 Pin 计数，并仅回收不在 keepRefs / pinned / inFlightPulls 中的缓存镜像。
func (d *chaosDiskGCDriver) CollectImageGarbage(keepRefs []string, maxUnusedBytes int64) (oci.GCResult, error) {
	_ = maxUnusedBytes
	d.mu.Lock()
	defer d.mu.Unlock()

	d.gcRunCount++
	protected := make(map[string]bool, len(keepRefs))
	for _, ref := range keepRefs {
		protected[ref] = true
	}
	for ref, cnt := range d.pinned {
		if cnt > 0 {
			protected[ref] = true
			if cnt > d.pinCountAtGC[ref] {
				d.pinCountAtGC[ref] = cnt
			}
		}
	}
	for ref, cnt := range d.inFlightPulls {
		if cnt > 0 {
			protected[ref] = true
		}
	}

	var res oci.GCResult
	var cachedList []string
	for ref := range d.cached {
		cachedList = append(cachedList, ref)
	}
	sort.Strings(cachedList)
	for _, ref := range cachedList {
		if protected[ref] {
			continue
		}
		delete(d.cached, ref)
		d.removedRefs = append(d.removedRefs, ref)
		res.RemovedRefs = append(res.RemovedRefs, ref)
		res.ReclaimedBytes += 1024
	}
	return res, nil
}

func (d *chaosDiskGCDriver) PruneUnusedContainerDirs(keepContainerIDs map[string]bool) (int, int64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	var dirs []string
	for dir := range d.staleDirs {
		dirs = append(dirs, dir)
	}
	sort.Strings(dirs)

	removed := 0
	var reclaimed int64
	for _, dir := range dirs {
		if keepContainerIDs[dir] {
			continue
		}
		delete(d.staleDirs, dir)
		d.removedDirs = append(d.removedDirs, dir)
		removed++
		reclaimed += 512
	}
	d.prunedDirCount += removed
	return removed, reclaimed, nil
}

func (d *chaosDiskGCDriver) pinCount(ref string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.pinned[ref]
}

func (d *chaosDiskGCDriver) maxPinCountDuringGC(ref string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.pinCountAtGC[ref]
}

func (d *chaosDiskGCDriver) snapshotState() (gcRuns int, cached map[string]bool, stale map[string]bool, removedRefs, removedDirs []string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	cached = make(map[string]bool, len(d.cached))
	for k, v := range d.cached {
		cached[k] = v
	}
	stale = make(map[string]bool, len(d.staleDirs))
	for k, v := range d.staleDirs {
		stale[k] = v
	}
	removedRefs = append([]string(nil), d.removedRefs...)
	removedDirs = append([]string(nil), d.removedDirs...)
	return d.gcRunCount, cached, stale, removedRefs, removedDirs
}

// mutableCertDir 维护可原地原子替换的 ca.crt / node.crt / node.key 目录，模拟运维工具轮换凭据。
type mutableCertDir struct {
	caPath   string
	certPath string
	keyPath  string
}

func newMutableCertDir(t *testing.T, caSrc string, pair tlsx.CertKeyPair) mutableCertDir {
	t.Helper()
	dir := t.TempDir()
	mc := mutableCertDir{
		caPath:   filepath.Join(dir, "ca.crt"),
		certPath: filepath.Join(dir, "node.crt"),
		keyPath:  filepath.Join(dir, "node.key"),
	}
	copyChaosFileAtomic(t, caSrc, mc.caPath)
	copyChaosFileAtomic(t, pair.CertPath, mc.certPath)
	copyChaosFileAtomic(t, pair.KeyPath, mc.keyPath)
	return mc
}

func copyChaosFileAtomic(t *testing.T, src, dst string) {
	t.Helper()
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatalf("read %s: %v", src, err)
	}
	writeChaosFileAtomic(t, dst, data)
}

func writeChaosFileAtomic(t *testing.T, dst string, data []byte) {
	t.Helper()
	tmp := dst + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		t.Fatalf("write %s: %v", tmp, err)
	}
	if err := os.Rename(tmp, dst); err != nil {
		t.Fatalf("rename %s -> %s: %v", tmp, dst, err)
	}
}

func loadChaosCertSerial(t *testing.T, certPath, keyPath string) string {
	t.Helper()
	cert, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		t.Fatalf("load key pair %s: %v", certPath, err)
	}
	if len(cert.Certificate) == 0 {
		t.Fatalf("empty certificate chain in %s", certPath)
	}
	parsed, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		t.Fatalf("parse cert %s: %v", certPath, err)
	}
	return parsed.SerialNumber.String()
}

// TestChaosPhase10LiveReconfigTLSHotReloadAndDiskPressure 在同一个真实 mTLS + Raft + Agent 集群上
// 串联验收 Phase 10 三大生产生命周期能力：
//  1. 活跃多副本 Deployment 期间在线执行 3 -> 5 -> 3 Raft 扩缩容、Leader 强杀选主与被移除节点防扰动；
//  2. 不重启任何 controlplane.Server / agent.Agent 协程，分阶段完成 CA1+CA2 双根过渡 -> PKI2 叶子轮换 -> CA2 单根收口，
//     验证 LeaderPool / Raft 复制 / Agent 心跳持续健康且旧 PKI1 客户端被拒绝；
//  3. 注入 StatfsFn 触发磁盘高压 -> 验证在途拉取 Pin 保护、未引用镜像/孤儿目录 GC、NoSchedule+NoExecute 污点 CAS 零重复事件、
//     非容忍容器驱逐重调度与容忍副本存活 -> 验证 [Low, High) 滞回保持与 < Low 恢复可调度。
func TestChaosPhase10LiveReconfigTLSHotReloadAndDiskPressure(t *testing.T) {
	masterIDs := []string{"n1", "n2", "n3", "n4", "n5"}
	agentIDs := []string{"a1", "a2"}
	pki1 := tlsx.GenerateTestPKI(t, masterIDs, agentIDs, []string{"127.0.0.1"})
	pki2 := tlsx.GenerateRotatedTestPKI(t, "rail-ca-2", masterIDs, agentIDs, []string{"127.0.0.1"})

	ca1PEM, err := os.ReadFile(pki1.CACertPath)
	if err != nil {
		t.Fatalf("read ca1: %v", err)
	}
	ca2PEM, err := os.ReadFile(pki2.CACertPath)
	if err != nil {
		t.Fatalf("read ca2: %v", err)
	}
	caBundlePEM := append(append([]byte(nil), ca1PEM...), '\n')
	caBundlePEM = append(caBundlePEM, ca2PEM...)

	// 为 5 个控制面节点、2 个 Agent 与 LeaderPool CLI 分别准备可原子替换的凭据目录。
	masterCerts := make(map[string]mutableCertDir, len(masterIDs))
	for _, id := range masterIDs {
		masterCerts[id] = newMutableCertDir(t, pki1.CACertPath, pki1.MasterCerts[id])
	}
	agentCerts := make(map[string]mutableCertDir, len(agentIDs))
	for _, id := range agentIDs {
		agentCerts[id] = newMutableCertDir(t, pki1.CACertPath, pki1.AgentCerts[id])
	}
	cliCertDir := newMutableCertDir(t, pki1.CACertPath, pki1.CLICert)

	// 先绑定全部 5 个监听器再启动初始 3 节点集群，避免随机端口竞态。
	masterAddrs := make([]string, len(masterIDs))
	masterDataDirs := make([]string, len(masterIDs))
	initListeners := make([]net.Listener, len(masterIDs))
	for i := range masterIDs {
		lis, listenErr := net.Listen("tcp", "127.0.0.1:0")
		if listenErr != nil {
			t.Fatalf("listen %s: %v", masterIDs[i], listenErr)
		}
		initListeners[i] = lis
		masterAddrs[i] = lis.Addr().String()
		masterDataDirs[i] = t.TempDir()
	}
	initialPeers := []raft.Peer{
		{ID: "n1", Address: masterAddrs[0]},
		{ID: "n2", Address: masterAddrs[1]},
		{ID: "n3", Address: masterAddrs[2]},
	}

	buildMasterCfg := func(idx int) controlplane.Config {
		id := masterIDs[idx]
		mc := masterCerts[id]
		return controlplane.Config{
			NodeID:                id,
			Peers:                 initialPeers, // n4/n5 复用初始 seed Peers，严格对齐 -join 运行时拓扑
			ListenAddr:            masterAddrs[idx],
			DataDir:               masterDataDirs[idx],
			Strategy:              domain.StrategyBinPack,
			HeartbeatInterval:     100 * time.Millisecond,
			LeaseTTL:              2500 * time.Millisecond,
			ReconcileInterval:     100 * time.Millisecond,
			SnapshotThreshold:     32,
			RaftElectionTimeout:   400 * time.Millisecond,
			RaftHeartbeatInterval: 60 * time.Millisecond,
			TLSReloadInterval:     40 * time.Millisecond,
			TLS: &tlsx.Config{
				CAFile:            mc.caPath,
				CertFile:          mc.certPath,
				KeyFile:           mc.keyPath,
				RequireClientCert: true,
			},
		}
	}

	masters := make([]*masterHandle, len(masterIDs))
	for i := 0; i < 3; i++ {
		masters[i] = startRaftClusterNode(t, initListeners[i], buildMasterCfg(i))
	}
	t.Cleanup(func() {
		for _, lis := range initListeners[3:] {
			if lis != nil {
				_ = lis.Close()
			}
		}
	})

	waitForRaftLeader(t, 15*time.Second, masters[:3], "")

	// 启动 2 个开启 mTLS 自动热轮换的 Agent；a1 额外挂载可控 DiskGCDriver 与注入水位采样函数。
	var a1UsagePct atomic.Int64
	a1UsagePct.Store(50)
	a1Drv := newChaosDiskGCDriver(
		runtime.NewPortAllocator(27000, 27299, false),
		[]string{"active:v1", "evict-img:v1", "unused:old"},
		[]string{"orphan-ctr-dir"},
	)
	a2Drv := sim.NewDriver(sim.SimConfig{
		PortAllocator: runtime.NewPortAllocator(27300, 27599, false),
	})

	coreAddrs := []string{masterAddrs[0], masterAddrs[1], masterAddrs[2]}
	a1Cert := agentCerts["a1"]
	startAgent(t, agent.Config{
		NodeID:            "a1",
		MasterAddrs:       coreAddrs,
		ListenAddr:        "127.0.0.1:0",
		Capacity:          domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 8192},
		PortRangeStart:    27000,
		PortRangeEnd:      27299,
		Labels:            map[string]string{"zone": "a"},
		TLSReloadInterval: 40 * time.Millisecond,
		DiskPressure: agent.NodeDiskPressureConfig{
			Enabled:              true,
			HighThresholdPercent: 85,
			LowThresholdPercent:  75,
			CheckInterval:        50 * time.Millisecond,
			EvictNoExecute:       true,
			StateDir:             t.TempDir(),
			StatfsFn: func(string) (uint64, uint64, error) {
				pct := uint64(a1UsagePct.Load())
				return pct * 1024, 100 * 1024, nil
			},
		},
		ServerTLS: &tlsx.Config{
			CAFile:            a1Cert.caPath,
			CertFile:          a1Cert.certPath,
			KeyFile:           a1Cert.keyPath,
			RequireClientCert: true,
			AllowedClientOUs:  []string{tlsx.RoleMaster},
		},
		ClientTLS: &tlsx.Config{
			CAFile:   a1Cert.caPath,
			CertFile: a1Cert.certPath,
			KeyFile:  a1Cert.keyPath,
		},
	}, a1Drv)

	a2Cert := agentCerts["a2"]
	startAgent(t, agent.Config{
		NodeID:            "a2",
		MasterAddrs:       coreAddrs,
		ListenAddr:        "127.0.0.1:0",
		Capacity:          domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 8192},
		PortRangeStart:    27300,
		PortRangeEnd:      27599,
		Labels:            map[string]string{"zone": "b"},
		TLSReloadInterval: 40 * time.Millisecond,
		ServerTLS: &tlsx.Config{
			CAFile:            a2Cert.caPath,
			CertFile:          a2Cert.certPath,
			KeyFile:           a2Cert.keyPath,
			RequireClientCert: true,
			AllowedClientOUs:  []string{tlsx.RoleMaster},
		},
		ClientTLS: &tlsx.Config{
			CAFile:   a2Cert.caPath,
			CertFile: a2Cert.certPath,
			KeyFile:  a2Cert.keyPath,
		},
	}, a2Drv)

	// 为 LeaderPool 配置外部 CertReloader，并在证书切换时调用 ResetConns() 触发零重启重拨。
	cliReloader, err := tlsx.NewCertReloader(tlsx.Config{
		CAFile:   cliCertDir.caPath,
		CertFile: cliCertDir.certPath,
		KeyFile:  cliCertDir.keyPath,
	})
	if err != nil {
		t.Fatalf("NewCertReloader(cli): %v", err)
	}
	cliWatchCtx, cliWatchCancel := context.WithCancel(context.Background())
	cliReloader.StartWatch(cliWatchCtx, 40*time.Millisecond, false)
	t.Cleanup(func() {
		cliWatchCancel()
		_ = cliReloader.Close()
	})

	pool, err := apiv1.NewLeaderPool(coreAddrs, &tlsx.Config{
		CAFile:   cliCertDir.caPath,
		CertFile: cliCertDir.certPath,
		KeyFile:  cliCertDir.keyPath,
		Reloader: cliReloader,
	}, nil, nil)
	if err != nil {
		t.Fatalf("NewLeaderPool: %v", err)
	}
	var cliReloadCount atomic.Int32
	unregCLI := cliReloader.AddOnChange(func() {
		cliReloadCount.Add(1)
		_ = pool.ResetConns()
	})
	// 按 LIFO 顺序注册清理：先注销回调 -> 再关闭 pool -> 最后关闭 cliReloader。
	t.Cleanup(func() { _ = pool.Close() })
	t.Cleanup(unregCLI)

	fetchNodes := func() (map[string]domain.NodeRecord, error) {
		var resp *apiv1.ListNodesResp
		callErr := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = c.ListNodes(ctx, &apiv1.ListNodesReq{}, opts...)
			return e
		})
		if callErr != nil {
			return nil, callErr
		}
		return nodeMap(resp.Nodes), nil
	}
	waitNodesReady := func() map[string]domain.NodeRecord {
		t.Helper()
		var nodes map[string]domain.NodeRecord
		waitUntil(t, 15*time.Second, "both mTLS agents ready", func() (bool, string) {
			var err error
			nodes, err = fetchNodes()
			if err != nil {
				return false, err.Error()
			}
			if len(nodes) != 2 {
				return false, fmt.Sprintf("got %d nodes", len(nodes))
			}
			for _, id := range agentIDs {
				if n, ok := nodes[id]; !ok || n.Connectivity != domain.NodeReady {
					return false, fmt.Sprintf("node %s not ready", id)
				}
			}
			return true, ""
		})
		return nodes
	}
	initNodes := waitNodesReady()
	agentListenAddrs := map[string]string{
		"a1": initNodes["a1"].Address,
		"a2": initNodes["a2"].Address,
	}

	// 创建 2 副本滚动 Deployment：强制反亲和落在 a1/a2 各 1 副本，并容忍磁盘压力污点，
	// 以便阶段 1 验证扩缩容持续可用、阶段 3 验证容忍副本存活且持续保护 active:v1。
	var depResp *apiv1.DeploymentResp
	if err := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var e error
		depResp, e = c.CreateDeployment(ctx, &apiv1.CreateDeploymentReq{
			IdempotencyKey: "chaos-phase10-dep",
			Name:           "phase10-web",
			Replicas:       2,
			Strategy: domain.DeploymentStrategy{
				Type: domain.StrategyRollingUpdate,
			},
			Template: domain.ContainerSpec{
				Image:     "active:v1",
				Resources: domain.ResourceSpec{CPUMillis: 400, MemoryMB: 256, DiskMB: 256},
				Labels:    map[string]string{"app": "phase10-web"},
				Affinity: &domain.AffinitySpec{
					ContainerAntiAffinity: &domain.ContainerAffinityRule{
						RequiredDuringScheduling: []domain.ContainerAffinityTerm{{
							TopologyKey: "node",
							LabelSelector: domain.LabelSelector{
								MatchLabels: map[string]string{"app": "phase10-web"},
							},
						}},
					},
				},
				Tolerations: []domain.Toleration{{
					Key:      domain.TaintKeyDiskPressure,
					Operator: domain.TolerationOpExists,
				}},
			},
		}, opts...)
		return e
	}); err != nil {
		t.Fatalf("CreateDeployment phase10-web: %v", err)
	}
	depID := depResp.Deployment.ID

	assertDeploymentReady := func(desc string) {
		t.Helper()
		waitUntil(t, 15*time.Second, desc, func() (bool, string) {
			var resp *apiv1.DeploymentResp
			callErr := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
				var e error
				resp, e = c.GetDeployment(ctx, &apiv1.GetDeploymentReq{ID: depID}, opts...)
				return e
			})
			if callErr != nil {
				return false, callErr.Error()
			}
			st := resp.Deployment.Status
			return st.ReadyReplicas == 2 && st.AvailableReplicas == 2,
				fmt.Sprintf("ready=%d available=%d replicas=%d", st.ReadyReplicas, st.AvailableReplicas, st.Replicas)
		})
	}
	assertDeploymentReady("phase10-web ready=2 before scaling")

	// =========================================================================
	// 阶段 1：活跃 Deployment 期间在线执行 3 -> 5 -> 3 Raft 扩缩容与 Leader 强杀切换
	// =========================================================================
	masters[3] = startRaftClusterNode(t, initListeners[3], buildMasterCfg(3))
	initListeners[3] = nil
	masters[4] = startRaftClusterNode(t, initListeners[4], buildMasterCfg(4))
	initListeners[4] = nil

	for _, idx := range []int{3, 4} {
		id := masterIDs[idx]
		addr := masterAddrs[idx]
		addResp, addErr := pool.AddClusterMember(context.Background(), &apiv1.AddClusterMemberReq{
			NodeID:  id,
			Address: addr,
		})
		if addErr != nil {
			t.Fatalf("AddClusterMember(%s): %v", id, addErr)
		}
		wantRemotePeers := idx // idx=3 -> 4 节点(3 remote), idx=4 -> 5 节点(4 remote)
		if len(addResp.Peers) != wantRemotePeers {
			t.Fatalf("after adding %s: remote peers=%d, want %d", id, len(addResp.Peers), wantRemotePeers)
		}
	}

	// 验证全部 5 个成员收敛健康，且 n4/n5 均复制了 phase10-web 状态。
	fiveLeaderIdx, fiveLeaderSt := waitForRaftLeader(t, 15*time.Second, masters, "")
	if len(fiveLeaderSt.Peers) != 4 {
		t.Fatalf("expected 4 remote peers on 5-node leader, got %d", len(fiveLeaderSt.Peers))
	}
	waitUntil(t, 15*time.Second, "n4 and n5 replicated deployment state", func() (bool, string) {
		for _, idx := range []int{3, 4} {
			deps := masters[idx].srv.SnapshotDeployments()
			found := false
			for _, dep := range deps {
				if dep.ID == depID {
					found = true
					break
				}
			}
			if !found {
				return false, fmt.Sprintf("%s missing deployment %s", masterIDs[idx], depID)
			}
		}
		return true, ""
	})
	assertDeploymentReady("phase10-web ready=2 on 5-node raft")

	// 强杀 5 节点 Leader，验证剩余 4 节点无缝选出新 Leader 且 Deployment 保持可用。
	killedIdx := fiveLeaderIdx
	killedID := fiveLeaderSt.NodeID
	stopMaster(t, masters[killedIdx])
	masters[killedIdx] = nil

	_, postKillLeaderSt := waitForRaftLeader(t, 15*time.Second, masters, killedID)
	assertDeploymentReady("phase10-web ready=2 after killing 5-node leader")

	// 重启被强杀节点并等待追平（复用同一 DataDir/地址/凭据），确保缩回 3 节点后 n1..n3 均在线参与阶段 2 轮换。
	reboundLis, err := net.Listen("tcp", masterAddrs[killedIdx])
	if err != nil {
		t.Fatalf("re-listen %s: %v", killedID, err)
	}
	masters[killedIdx] = startRaftClusterNode(t, reboundLis, buildMasterCfg(killedIdx))
	waitUntil(t, 15*time.Second, "restarted 5-node member caught up", func() (bool, string) {
		reSt := masters[killedIdx].srv.RaftStatus()
		return reSt.Role == raft.RoleFollower && reSt.AppliedIndex >= postKillLeaderSt.AppliedIndex,
			fmt.Sprintf("role=%s applied=%d want>=%d", reSt.Role, reSt.AppliedIndex, postKillLeaderSt.AppliedIndex)
	})

	// waitActiveLeaderViaPool 先等待集群选出唯一 Leader，再经 LeaderPool 执行一次线性读（requireLeaderRead），
	// 确保新 Leader 已完成 NoOp 激活屏障且 pool 的 preferred 指向活跃 Leader，避免随后的不可盲目重试变更 RPC 撞上切主瞬态。
	waitActiveLeaderViaPool := func(desc string, group []*masterHandle, excludeID string) (int, raft.Status) {
		t.Helper()
		idx, st := waitForRaftLeader(t, 15*time.Second, group, excludeID)
		waitUntil(t, 15*time.Second, desc, func() (bool, string) {
			nodes, callErr := fetchNodes()
			if callErr != nil {
				return false, callErr.Error()
			}
			cur := group[idx].srv.RaftStatus()
			if cur.Role != raft.RoleLeader {
				// 期间若再次切主，重新定位当前活跃 Leader。
				for i, n := range group {
					if n != nil && n.srv.RaftStatus().Role == raft.RoleLeader {
						idx = i
						cur = n.srv.RaftStatus()
						break
					}
				}
			}
			st = cur
			return cur.Role == raft.RoleLeader && len(nodes) >= 1, fmt.Sprintf("role=%s nodes=%d", cur.Role, len(nodes))
		})
		return idx, st
	}

	// 依次缩容移除 n4 与 n5，回到 3 节点核心集群 [n1, n2, n3]。
	waitActiveLeaderViaPool("active leader before removing n4", masters, "")
	if _, err := pool.RemoveClusterMember(context.Background(), &apiv1.RemoveClusterMemberReq{NodeID: "n4"}); err != nil {
		t.Fatalf("RemoveClusterMember(n4): %v", err)
	}
	waitActiveLeaderViaPool("active leader after removing n4", []*masterHandle{masters[0], masters[1], masters[2], masters[4]}, "")

	if _, err := pool.RemoveClusterMember(context.Background(), &apiv1.RemoveClusterMemberReq{NodeID: "n5"}); err != nil {
		t.Fatalf("RemoveClusterMember(n5): %v", err)
	}
	coreLeaderIdx, coreLeaderSt := waitActiveLeaderViaPool("active core leader after removing n5", masters[:3], "")
	if len(coreLeaderSt.Peers) != 2 {
		t.Fatalf("expected 2 remote peers after shrinking to 3 nodes, got %d", len(coreLeaderSt.Peers))
	}

	// 刻意保留被移除节点 n4/n5 在线运行 >= 4.5x ElectionTimeout，断言无法当选且绝不扰动核心集群 Term/Leader。
	stableTerm := coreLeaderSt.Term
	stableLeaderID := coreLeaderSt.LeaderID
	observeDeadline := time.Now().Add(1800 * time.Millisecond)
	for time.Now().Before(observeDeadline) {
		for _, idx := range []int{3, 4} {
			if st := masters[idx].srv.RaftStatus(); st.Role == raft.RoleLeader {
				t.Fatalf("removed node %s unexpectedly became Leader: %+v", masterIDs[idx], st)
			}
		}
		for _, idx := range []int{0, 1, 2} {
			st := masters[idx].srv.RaftStatus()
			if st.Term != stableTerm || st.LeaderID != stableLeaderID {
				t.Fatalf("core node %s disturbed by removed nodes: got(term=%d,leader=%s) want(term=%d,leader=%s)",
					masterIDs[idx], st.Term, st.LeaderID, stableTerm, stableLeaderID)
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	assertDeploymentReady("phase10-web ready=2 after shrinking back to 3 nodes")

	stopMaster(t, masters[3])
	masters[3] = nil
	stopMaster(t, masters[4])
	masters[4] = nil

	// 记录阶段 2 前各节点的 RaftStatus 与 Agent 心跳时间戳，确认轮换期间零重启持续工作。
	preRotateNodes := waitNodesReady()
	preRotateHB := map[string]time.Time{
		"a1": preRotateNodes["a1"].LastHeartbeat,
		"a2": preRotateNodes["a2"].LastHeartbeat,
	}
	preRotateMasterPtrs := []*controlplane.Server{masters[0].srv, masters[1].srv, masters[2].srv}

	// =========================================================================
	// 阶段 2：零重启 CA1+CA2 双根过渡 -> PKI2 叶子轮换 -> CA2 单根收口
	// =========================================================================
	// (2a) 原子写入 CA1+CA2 双根信任包（叶子仍为 PKI1）。
	for i := 0; i < 3; i++ {
		writeChaosFileAtomic(t, masterCerts[masterIDs[i]].caPath, caBundlePEM)
	}
	for _, aid := range agentIDs {
		writeChaosFileAtomic(t, agentCerts[aid].caPath, caBundlePEM)
	}
	writeChaosFileAtomic(t, cliCertDir.caPath, caBundlePEM)

	ca1Pool := loadChaosCAPool(t, pki1.CACertPath)
	ca2Pool := loadChaosCAPool(t, pki2.CACertPath)
	pki1CLICert := mustLoadChaosKeyPair(t, pki1.CLICert)
	pki2CLICert := mustLoadChaosKeyPair(t, pki2.CLICert)
	pki2MasterCert := mustLoadChaosKeyPair(t, pki2.MasterCerts["n1"])
	pki1MasterCert := mustLoadChaosKeyPair(t, pki1.MasterCerts["n1"])

	// 确认 3 个 Master 与 2 个 Agent 均已接受 PKI2 客户端证书（证明双根 CA 已生效）。
	for i := 0; i < 3; i++ {
		addr := masterAddrs[i]
		waitUntil(t, 5*time.Second, fmt.Sprintf("master %s accepts PKI2 client under dual CA", masterIDs[i]), func() (bool, string) {
			if dialErr := tryRawTLSDial(addr, &tls.Config{
				Certificates: []tls.Certificate{pki2CLICert},
				RootCAs:      ca1Pool,
				ServerName:   "127.0.0.1",
			}); dialErr != nil {
				return false, dialErr.Error()
			}
			return true, ""
		})
	}
	for _, aid := range agentIDs {
		addr := agentListenAddrs[aid]
		waitUntil(t, 5*time.Second, fmt.Sprintf("agent %s accepts PKI2 master under dual CA", aid), func() (bool, string) {
			if dialErr := tryRawTLSDial(addr, &tls.Config{
				Certificates: []tls.Certificate{pki2MasterCert},
				RootCAs:      ca1Pool,
				ServerName:   "127.0.0.1",
			}); dialErr != nil {
				return false, dialErr.Error()
			}
			return true, ""
		})
	}
	waitUntil(t, 5*time.Second, "cli reloader picked up dual CA", func() (bool, string) {
		return cliReloadCount.Load() >= 1, fmt.Sprintf("reloads=%d", cliReloadCount.Load())
	})
	reloadsAfterDualCA := cliReloadCount.Load()

	// (2b) 原子轮换全部节点与 CLI 的叶子证书/私钥至 PKI2（CA 仍保持双根以防切换抖动）。
	pki2MasterSerials := make(map[string]string, 3)
	for i := 0; i < 3; i++ {
		id := masterIDs[i]
		mc := masterCerts[id]
		copyChaosFileAtomic(t, pki2.MasterCerts[id].CertPath, mc.certPath)
		copyChaosFileAtomic(t, pki2.MasterCerts[id].KeyPath, mc.keyPath)
		pki2MasterSerials[id] = loadChaosCertSerial(t, pki2.MasterCerts[id].CertPath, pki2.MasterCerts[id].KeyPath)
	}
	pki2AgentSerials := make(map[string]string, 2)
	for _, aid := range agentIDs {
		ac := agentCerts[aid]
		copyChaosFileAtomic(t, pki2.AgentCerts[aid].CertPath, ac.certPath)
		copyChaosFileAtomic(t, pki2.AgentCerts[aid].KeyPath, ac.keyPath)
		pki2AgentSerials[aid] = loadChaosCertSerial(t, pki2.AgentCerts[aid].CertPath, pki2.AgentCerts[aid].KeyPath)
	}
	copyChaosFileAtomic(t, pki2.CLICert.CertPath, cliCertDir.certPath)
	copyChaosFileAtomic(t, pki2.CLICert.KeyPath, cliCertDir.keyPath)

	for i := 0; i < 3; i++ {
		id := masterIDs[i]
		addr := masterAddrs[i]
		wantSerial := pki2MasterSerials[id]
		waitUntil(t, 5*time.Second, fmt.Sprintf("master %s serves PKI2 leaf cert", id), func() (bool, string) {
			return checkRawTLSPeerSerial(addr, &tls.Config{
				Certificates: []tls.Certificate{pki2CLICert},
				RootCAs:      ca2Pool,
				ServerName:   "127.0.0.1",
			}, wantSerial)
		})
	}
	for _, aid := range agentIDs {
		addr := agentListenAddrs[aid]
		wantSerial := pki2AgentSerials[aid]
		waitUntil(t, 5*time.Second, fmt.Sprintf("agent %s serves PKI2 leaf cert", aid), func() (bool, string) {
			return checkRawTLSPeerSerial(addr, &tls.Config{
				Certificates: []tls.Certificate{pki2MasterCert},
				RootCAs:      ca2Pool,
				ServerName:   "127.0.0.1",
			}, wantSerial)
		})
	}
	waitUntil(t, 5*time.Second, "cli reloader picked up PKI2 leaf", func() (bool, string) {
		return cliReloadCount.Load() > reloadsAfterDualCA, fmt.Sprintf("reloads=%d prev=%d", cliReloadCount.Load(), reloadsAfterDualCA)
	})
	reloadsAfterLeaf := cliReloadCount.Load()

	// (2c) 收口信任根至仅 CA2，彻底吊销旧 CA1 信任。
	for i := 0; i < 3; i++ {
		writeChaosFileAtomic(t, masterCerts[masterIDs[i]].caPath, ca2PEM)
	}
	for _, aid := range agentIDs {
		writeChaosFileAtomic(t, agentCerts[aid].caPath, ca2PEM)
	}
	writeChaosFileAtomic(t, cliCertDir.caPath, ca2PEM)

	// 断言全部 3 个 Master 与 2 个 Agent 均已拒绝旧 PKI1 客户端证书（仍信任 CA2 确保失败仅因客户端证书被拒，并显式排除超时/拒连等非 TLS 错误）。
	for i := 0; i < 3; i++ {
		id := masterIDs[i]
		addr := masterAddrs[i]
		waitUntil(t, 5*time.Second, fmt.Sprintf("master %s rejects stale PKI1 client", id), func() (bool, string) {
			dialErr := tryRawTLSDial(addr, &tls.Config{
				Certificates: []tls.Certificate{pki1CLICert},
				RootCAs:      ca2Pool,
				ServerName:   "127.0.0.1",
			})
			if dialErr == nil {
				return false, "unexpectedly accepted PKI1"
			}
			if !isTLSClientRejectedErr(dialErr) {
				return false, "non-TLS error (not counted as rejection): " + dialErr.Error()
			}
			return true, ""
		})
	}
	for _, aid := range agentIDs {
		addr := agentListenAddrs[aid]
		waitUntil(t, 5*time.Second, fmt.Sprintf("agent %s rejects stale PKI1 master", aid), func() (bool, string) {
			dialErr := tryRawTLSDial(addr, &tls.Config{
				Certificates: []tls.Certificate{pki1MasterCert},
				RootCAs:      ca2Pool,
				ServerName:   "127.0.0.1",
			})
			if dialErr == nil {
				return false, "unexpectedly accepted PKI1"
			}
			if !isTLSClientRejectedErr(dialErr) {
				return false, "non-TLS error (not counted as rejection): " + dialErr.Error()
			}
			return true, ""
		})
	}

	// 验证通过标准 gRPC 拨号的旧 PKI1 客户端同样因 TLS 握手失败被拒绝（排除超时或非 TLS 断连）。
	staleOpt, err := tlsx.NewGRPCDialOption(tlsx.Config{
		CAFile:   pki1.CACertPath,
		CertFile: pki1.CLICert.CertPath,
		KeyFile:  pki1.CLICert.KeyPath,
	}, masterAddrs[coreLeaderIdx])
	if err != nil {
		t.Fatalf("build stale PKI1 dial opt: %v", err)
	}
	staleConn, err := apiv1.Dial(context.Background(), masterAddrs[coreLeaderIdx], staleOpt)
	if err != nil {
		t.Fatalf("apiv1.Dial(stale PKI1): %v", err)
	}
	t.Cleanup(func() { _ = staleConn.Close() })
	staleCtx, staleCancel := context.WithTimeout(context.Background(), 2*time.Second)
	_, staleErr := apiv1.NewControlPlaneServiceClient(staleConn).ListNodes(staleCtx, &apiv1.ListNodesReq{})
	staleCancel()
	if !isGRPCTLSRejectedErr(staleErr) {
		t.Fatalf("expected stale PKI1 gRPC call rejected by TLS handshake/alert, got %v", staleErr)
	}

	// 等待 cliReloader 完成 CA2 单根收口切换，然后通过现有 LeaderPool 写入并验证 Raft 全量复制与心跳推进。
	waitUntil(t, 5*time.Second, "cli reloader applied CA2-only bundle", func() (bool, string) {
		return cliReloadCount.Load() > reloadsAfterLeaf, fmt.Sprintf("reloads=%d prev=%d", cliReloadCount.Load(), reloadsAfterLeaf)
	})
	var markerResp *apiv1.CreateContainerResp
	if err := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var e error
		markerResp, e = c.CreateContainer(ctx, &apiv1.CreateContainerReq{
			IdempotencyKey: "chaos-phase10-post-tls-rotate",
			Name:           "post-tls-marker",
			Spec: domain.ContainerSpec{
				Image:     "active:v1",
				Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
				Tolerations: []domain.Toleration{{
					Key:      domain.TaintKeyDiskPressure,
					Operator: domain.TolerationOpExists,
				}},
			},
		}, opts...)
		return e
	}); err != nil {
		t.Fatalf("CreateContainer via LeaderPool after CA2 rotation failed: %v", err)
	}
	markerID := markerResp.Container.ID

	_, postRotateLeaderSt := waitForRaftLeader(t, 10*time.Second, masters[:3], "")
	waitUntil(t, 10*time.Second, "all 3 masters replicated post-rotation state under PKI2", func() (bool, string) {
		for i := 0; i < 3; i++ {
			st := masters[i].srv.RaftStatus()
			if st.AppliedIndex < postRotateLeaderSt.AppliedIndex {
				return false, fmt.Sprintf("%s applied=%d want>=%d", masterIDs[i], st.AppliedIndex, postRotateLeaderSt.AppliedIndex)
			}
		}
		return true, ""
	})
	waitUntil(t, 10*time.Second, "agents resumed heartbeats under PKI2", func() (bool, string) {
		nodes, err := fetchNodes()
		if err != nil {
			return false, err.Error()
		}
		for _, aid := range agentIDs {
			n, ok := nodes[aid]
			if !ok || n.Connectivity != domain.NodeReady {
				return false, fmt.Sprintf("%s not ready", aid)
			}
			if !n.LastHeartbeat.After(preRotateHB[aid]) {
				return false, fmt.Sprintf("%s heartbeat not advanced: got=%v prev=%v", aid, n.LastHeartbeat, preRotateHB[aid])
			}
		}
		return true, ""
	})
	// 确认控制面实例指针未变更（零重启）。
	for i := 0; i < 3; i++ {
		if masters[i].srv != preRotateMasterPtrs[i] {
			t.Fatalf("master %s unexpectedly restarted during TLS rotation", masterIDs[i])
		}
	}

	// 清理阶段 2 临时标记容器，避免干扰阶段 3 磁盘压力调度与稳态 Version 断言。
	if err := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		_, e := c.DeleteContainer(ctx, &apiv1.DeleteContainerReq{ID: markerID}, opts...)
		return e
	}); err != nil {
		t.Fatalf("DeleteContainer post-tls-marker: %v", err)
	}
	waitUntil(t, 10*time.Second, "post-tls-marker deleted", func() (bool, string) {
		var resp *apiv1.ListContainersResp
		callErr := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = c.ListContainers(ctx, &apiv1.ListContainersReq{}, opts...)
			return e
		})
		if callErr != nil {
			return false, callErr.Error()
		}
		for _, ctr := range resp.Containers {
			if ctr.ID == markerID {
				return false, fmt.Sprintf("marker still present state=%s", ctr.ActualState)
			}
		}
		return true, ""
	})

	// =========================================================================
	// 阶段 3：磁盘压力 Pin 保护、GC、滞回防抖、污点 CAS 零重复事件与驱逐重调度
	// =========================================================================
	// 3a) 先在 a1 上启动不带磁盘压力容忍的 evict-me（使用首选 zone=a 亲和，但不设硬 selector 以便驱逐后可迁往 a2）。
	var evictResp *apiv1.CreateContainerResp
	if err := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var e error
		evictResp, e = c.CreateContainer(ctx, &apiv1.CreateContainerReq{
			IdempotencyKey: "chaos-phase10-evict-me",
			Name:           "evict-me",
			Spec: domain.ContainerSpec{
				Image:     "evict-img:v1",
				Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 128},
				Affinity: &domain.AffinitySpec{
					NodeAffinity: &domain.NodeAffinitySpec{
						PreferredDuringScheduling: []domain.PreferredSchedulingTerm{{
							Weight: 100,
							Preference: domain.NodeSelectorTerm{
								MatchExpressions: []domain.LabelSelectorRequirement{{
									Key:      "zone",
									Operator: domain.LabelOpIn,
									Values:   []string{"a"},
								}},
							},
						}},
					},
				},
			},
		}, opts...)
		return e
	}); err != nil {
		t.Fatalf("CreateContainer evict-me: %v", err)
	}
	evictID := evictResp.Container.ID
	waitUntil(t, 10*time.Second, "evict-me running on a1", func() (bool, string) {
		ctr := mustGetContainer(t, pool, evictID)
		return ctr.ActualState == domain.ActualRunning && ctr.NodeID == "a1",
			fmt.Sprintf("node=%s state=%s", ctr.NodeID, ctr.ActualState)
	})

	// 记录 phase10-web 在 a1 上存活副本的 ID 与 PlacementEpoch，确保后续高压驱逐不会动摇容忍副本。
	var depReplicaOnA1ID string
	var depReplicaOnA1Epoch uint64
	waitUntil(t, 10*time.Second, "locate phase10-web replica on a1", func() (bool, string) {
		var resp *apiv1.ListContainersResp
		callErr := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = c.ListContainers(ctx, &apiv1.ListContainersReq{}, opts...)
			return e
		})
		if callErr != nil {
			return false, callErr.Error()
		}
		for _, ctr := range resp.Containers {
			if ctr.DeploymentID == depID && ctr.NodeID == "a1" && ctr.ActualState == domain.ActualRunning {
				depReplicaOnA1ID = ctr.ID
				depReplicaOnA1Epoch = ctr.PlacementEpoch
				return true, ""
			}
		}
		return false, "no running phase10-web replica on a1"
	})

	// 3b) 在 a1 上阻塞拉取 pinned-pull:v1（带磁盘压力容忍），确保 GC 运行瞬间该镜像处于 Pin 保护状态。
	a1Drv.blockPull("pinned-pull:v1")
	var pullResp *apiv1.CreateContainerResp
	if err := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var e error
		pullResp, e = c.CreateContainer(ctx, &apiv1.CreateContainerReq{
			IdempotencyKey: "chaos-phase10-pull-pinned",
			Name:           "pull-pinned",
			Spec: domain.ContainerSpec{
				Image:        "pinned-pull:v1",
				Resources:    domain.ResourceSpec{CPUMillis: 200, MemoryMB: 128, DiskMB: 128},
				NodeSelector: map[string]string{"zone": "a"},
				Tolerations: []domain.Toleration{{
					Key:      domain.TaintKeyDiskPressure,
					Operator: domain.TolerationOpExists,
				}},
			},
		}, opts...)
		return e
	}); err != nil {
		t.Fatalf("CreateContainer pull-pinned: %v", err)
	}
	pullID := pullResp.Container.ID
	a1Drv.waitPullStarted(t, "pinned-pull:v1", 10*time.Second)
	if cnt := a1Drv.pinCount("pinned-pull:v1"); cnt < 1 {
		t.Fatalf("expected pinned-pull:v1 pin count >= 1 during EnsureImage, got %d", cnt)
	}

	// 3c) 将 a1 磁盘水位推高至 90%（>= High=85%）。
	a1UsagePct.Store(90)

	dpNoSched := domain.Taint{Key: domain.TaintKeyDiskPressure, Value: domain.TaintValueDiskPressure, Effect: domain.TaintEffectNoSchedule}
	dpNoExec := domain.Taint{Key: domain.TaintKeyDiskPressure, Value: domain.TaintValueDiskPressure, Effect: domain.TaintEffectNoExecute}
	waitUntil(t, 12*time.Second, "a1 GC collected garbage, pinned images survived, taint attached, evict-me moved to a2", func() (bool, string) {
		runs, cached, stale, _, _ := a1Drv.snapshotState()
		if runs < 1 {
			return false, "gc has not run yet"
		}
		if cached["unused:old"] {
			return false, "unused:old not collected yet"
		}
		if stale["orphan-ctr-dir"] {
			return false, "orphan-ctr-dir not pruned yet"
		}
		if !cached["active:v1"] {
			return false, "active:v1 was erroneously collected"
		}
		nodes, err := fetchNodes()
		if err != nil {
			return false, err.Error()
		}
		a1 := nodes["a1"]
		if !hasTaint(a1.Taints, dpNoSched) || !hasTaint(a1.Taints, dpNoExec) {
			return false, fmt.Sprintf("a1 taints=%+v", a1.Taints)
		}
		evictCtr := mustGetContainer(t, pool, evictID)
		if evictCtr.NodeID != "a2" || evictCtr.ActualState != domain.ActualRunning {
			return false, fmt.Sprintf("evict-me node=%s state=%s", evictCtr.NodeID, evictCtr.ActualState)
		}
		return true, ""
	})

	if got := a1Drv.maxPinCountDuringGC("pinned-pull:v1"); got < 1 {
		t.Fatalf("expected pinned-pull:v1 to be pinned when GC executed, maxPinCountDuringGC=%d", got)
	}
	assertDeploymentReady("phase10-web ready=2 during a1 disk pressure")
	repA1 := mustGetContainer(t, pool, depReplicaOnA1ID)
	if repA1.NodeID != "a1" || repA1.PlacementEpoch != depReplicaOnA1Epoch || repA1.ActualState != domain.ActualRunning {
		t.Fatalf("tolerating deployment replica on a1 disturbed by disk pressure: %+v", repA1)
	}

	// 在 evict-me 已迁出、a1 资源占用已稳定后验证持续 90% 高水位心跳不触发 CAS Version 递增或重复事件。
	steadyA1 := waitNodesReady()["a1"]
	steadyVer := steadyA1.Version
	time.Sleep(350 * time.Millisecond)
	afterSteadyA1 := waitNodesReady()["a1"]
	if afterSteadyA1.Version != steadyVer {
		t.Fatalf("steady disk pressure heartbeat bumped a1 version: got=%d want=%d", afterSteadyA1.Version, steadyVer)
	}
	if cnt := countNodeEvents(t, pool, "a1", "NodeDiskPressure"); cnt != 1 {
		t.Fatalf("expected strictly 1 NodeDiskPressure event for a1, got %d", cnt)
	}

	// 放行 pinned-pull:v1 完成启动，验证交接完成后 Pin 计数归零（零 Pin 泄漏）。
	a1Drv.releasePull("pinned-pull:v1")
	waitUntil(t, 10*time.Second, "pull-pinned running on a1 and unpinned", func() (bool, string) {
		ctr := mustGetContainer(t, pool, pullID)
		if ctr.ActualState != domain.ActualRunning || ctr.NodeID != "a1" {
			return false, fmt.Sprintf("node=%s state=%s", ctr.NodeID, ctr.ActualState)
		}
		if pin := a1Drv.pinCount("pinned-pull:v1"); pin != 0 {
			return false, fmt.Sprintf("pin count still %d", pin)
		}
		return true, ""
	})

	// 3d) 水位回落至 [Low=75%, High=85%) 滞回区间（80%）：污点必须保持且新建非容忍工作负载不得落入 a1。
	a1UsagePct.Store(80)
	time.Sleep(350 * time.Millisecond)
	hystA1 := waitNodesReady()["a1"]
	if !hasTaint(hystA1.Taints, dpNoSched) || !hasTaint(hystA1.Taints, dpNoExec) {
		t.Fatalf("hysteresis failed to hold disk-pressure taints at 80%%: %+v", hystA1.Taints)
	}
	if cnt := countNodeEvents(t, pool, "a1", "NodeDiskPressureCleared"); cnt != 0 {
		t.Fatalf("expected 0 NodeDiskPressureCleared events in hysteresis band, got %d", cnt)
	}

	hystID := createPreferZoneAContainer(t, pool, "chaos-phase10-hyst-guard", "hyst-guard")
	waitUntil(t, 10*time.Second, "hyst-guard routed to a2 while a1 holds taint", func() (bool, string) {
		ctr := mustGetContainer(t, pool, hystID)
		return ctr.ActualState == domain.ActualRunning && ctr.NodeID == "a2",
			fmt.Sprintf("node=%s state=%s", ctr.NodeID, ctr.ActualState)
	})

	// 3e) 水位回落至 < Low=75%（70%）：污点清除、仅发出 1 次 NodeDiskPressureCleared，且 a1 恢复可调度。
	a1UsagePct.Store(70)
	waitUntil(t, 10*time.Second, "a1 disk pressure cleared at 70%", func() (bool, string) {
		nodes, err := fetchNodes()
		if err != nil {
			return false, err.Error()
		}
		a1 := nodes["a1"]
		if hasTaint(a1.Taints, dpNoSched) || hasTaint(a1.Taints, dpNoExec) {
			return false, fmt.Sprintf("a1 still tainted: %+v", a1.Taints)
		}
		return true, ""
	})
	time.Sleep(250 * time.Millisecond)
	if cnt := countNodeEvents(t, pool, "a1", "NodeDiskPressureCleared"); cnt != 1 {
		t.Fatalf("expected strictly 1 NodeDiskPressureCleared event for a1, got %d", cnt)
	}

	recoveredID := createPreferZoneAContainer(t, pool, "chaos-phase10-after-clear", "after-clear")
	waitUntil(t, 10*time.Second, "after-clear scheduled back onto a1", func() (bool, string) {
		ctr := mustGetContainer(t, pool, recoveredID)
		return ctr.ActualState == domain.ActualRunning && ctr.NodeID == "a1",
			fmt.Sprintf("node=%s state=%s", ctr.NodeID, ctr.ActualState)
	})

	// 清理测试工作负载。
	_ = pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		_, _ = c.DeleteDeployment(ctx, &apiv1.DeleteDeploymentReq{ID: depID}, opts...)
		for _, id := range []string{evictID, pullID, hystID, recoveredID} {
			_, _ = c.DeleteContainer(ctx, &apiv1.DeleteContainerReq{ID: id}, opts...)
		}
		return nil
	})
}

func loadChaosCAPool(t *testing.T, caPath string) *x509.CertPool {
	t.Helper()
	pemData, err := os.ReadFile(caPath)
	if err != nil {
		t.Fatalf("read CA file %s: %v", caPath, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemData) {
		t.Fatalf("append CA PEM from %s failed", caPath)
	}
	return pool
}

func mustLoadChaosKeyPair(t *testing.T, pair tlsx.CertKeyPair) tls.Certificate {
	t.Helper()
	cert, err := tls.LoadX509KeyPair(pair.CertPath, pair.KeyPath)
	if err != nil {
		t.Fatalf("load key pair %s: %v", pair.CertPath, err)
	}
	return cert
}

func tryRawTLSDial(addr string, cfg *tls.Config) error {
	// 协商 h2 并执行首字节读取：Go TLS 1.3 客户端在发送 ClientFinished 后 tls.Dial 即返回 nil，
	// 只有读到服务端 HTTP/2 SETTINGS 帧才证明服务端真正接受了客户端证书，读到 TLS alert/EOF 则说明被拒绝。
	dialCfg := cfg.Clone()
	if len(dialCfg.NextProtos) == 0 {
		dialCfg.NextProtos = []string{"h2"}
	}
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 400 * time.Millisecond}, "tcp", addr, dialCfg)
	if err != nil {
		return err
	}
	defer conn.Close()
	_ = conn.SetReadDeadline(time.Now().Add(400 * time.Millisecond))
	var buf [1]byte
	if _, err := conn.Read(buf[:]); err != nil {
		return err
	}
	return nil
}

// isTLSClientRejectedErr 仅在错误明确源于 TLS 握手/alert 拒绝或握手后立即关闭（io.EOF）时返回 true，
// 显式排除 TCP/Read 超时与 connection refused，防止 -race 抖动或监听器瞬态卡顿造成假阳性通过。
func isTLSClientRejectedErr(err error) bool {
	if err == nil {
		return false
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || errors.Is(err, syscall.ECONNREFUSED) {
		return false
	}
	var alertErr tls.AlertError
	if errors.As(err, &alertErr) {
		return true
	}
	var unknownAuth x509.UnknownAuthorityError
	var certInvalid x509.CertificateInvalidError
	if errors.As(err, &unknownAuth) || errors.As(err, &certInvalid) {
		return true
	}
	if errors.Is(err, io.EOF) {
		return true
	}
	lower := strings.ToLower(err.Error())
	return strings.Contains(lower, "remote error: tls:") ||
		strings.Contains(lower, "bad certificate") ||
		strings.Contains(lower, "unknown certificate authority") ||
		strings.Contains(lower, "certificate required")
}

// isGRPCTLSRejectedErr 验证 gRPC 调用确实因 TLS 鉴权/握手拒绝返回 Unavailable，
// 而非因超时（DeadlineExceeded / i/o timeout）、取消或未监听拒连（connection refused）误判为拒绝。
func isGRPCTLSRejectedErr(err error) bool {
	if err == nil {
		return false
	}
	if status.Code(err) != codes.Unavailable {
		return false
	}
	lower := strings.ToLower(err.Error())
	if strings.Contains(lower, "i/o timeout") ||
		strings.Contains(lower, "deadline exceeded") ||
		strings.Contains(lower, "connection refused") {
		return false
	}
	return strings.Contains(lower, "authentication handshake failed") ||
		strings.Contains(lower, "remote error: tls:") ||
		strings.Contains(lower, "x509:") ||
		strings.Contains(lower, "bad certificate") ||
		strings.Contains(lower, "unknown certificate authority") ||
		strings.Contains(lower, "certificate")
}

// TestRawTLSDialRejectionClassification 验证 TLS 拒绝分类器不会把超时或拒连误判为证书拒绝，
// 并能准确识别真实停滞监听器超时与真实 TLS 客户端证书拒绝。
func TestRawTLSDialRejectionClassification(t *testing.T) {
	if isTLSClientRejectedErr(nil) {
		t.Fatal("nil must not be classified as TLS rejection")
	}
	if isTLSClientRejectedErr(context.DeadlineExceeded) {
		t.Fatal("DeadlineExceeded must not be classified as TLS rejection")
	}
	if isTLSClientRejectedErr(syscall.ECONNREFUSED) {
		t.Fatal("ECONNREFUSED must not be classified as TLS rejection")
	}
	if !isTLSClientRejectedErr(tls.AlertError(48)) {
		t.Fatal("tls.AlertError(unknown_ca) must be classified as TLS rejection")
	}
	if !isTLSClientRejectedErr(io.EOF) {
		t.Fatal("post-handshake io.EOF must be classified as TLS rejection")
	}

	if isGRPCTLSRejectedErr(status.Error(codes.DeadlineExceeded, "rpc deadline")) {
		t.Fatal("DeadlineExceeded must not be classified as gRPC TLS rejection")
	}
	if isGRPCTLSRejectedErr(status.Error(codes.Unavailable, "dial tcp 127.0.0.1:1: i/o timeout")) {
		t.Fatal("i/o timeout must not be classified as gRPC TLS rejection")
	}
	if isGRPCTLSRejectedErr(status.Error(codes.Unavailable, "dial tcp 127.0.0.1:1: connect: connection refused")) {
		t.Fatal("connection refused must not be classified as gRPC TLS rejection")
	}
	if !isGRPCTLSRejectedErr(status.Error(codes.Unavailable, "connection error: desc = \"transport: authentication handshake failed: x509: certificate signed by unknown authority\"")) {
		t.Fatal("gRPC x509 handshake failure must be classified as gRPC TLS rejection")
	}

	// 启动一个接受连接但永不回应的 TCP 监听器，验证 tryRawTLSDial 返回超时且被分类器拒绝当作 TLS 拒绝。
	stallLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen stall: %v", err)
	}
	defer stallLis.Close()
	stallDone := make(chan struct{})
	go func() {
		defer close(stallDone)
		conn, acceptErr := stallLis.Accept()
		if acceptErr != nil {
			return
		}
		defer conn.Close()
		time.Sleep(600 * time.Millisecond)
	}()
	stallErr := tryRawTLSDial(stallLis.Addr().String(), &tls.Config{ServerName: "127.0.0.1", InsecureSkipVerify: true})
	<-stallDone
	if stallErr == nil || isTLSClientRejectedErr(stallErr) {
		t.Fatalf("stalled TCP listener timeout must not pass as TLS rejection, got err=%v", stallErr)
	}
}

func checkRawTLSPeerSerial(addr string, cfg *tls.Config, wantSerial string) (bool, string) {
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 400 * time.Millisecond}, "tcp", addr, cfg)
	if err != nil {
		return false, err.Error()
	}
	defer conn.Close()
	st := conn.ConnectionState()
	if len(st.PeerCertificates) == 0 {
		return false, "no peer certs"
	}
	got := st.PeerCertificates[0].SerialNumber.String()
	return got == wantSerial, fmt.Sprintf("got serial=%s want=%s", got, wantSerial)
}

func mustGetContainer(t *testing.T, pool *apiv1.LeaderPool, id string) domain.ContainerRecord {
	t.Helper()
	var resp *apiv1.ContainerResp
	if err := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var e error
		resp, e = c.GetContainer(ctx, &apiv1.GetContainerReq{ID: id}, opts...)
		return e
	}); err != nil {
		t.Fatalf("GetContainer(%s): %v", id, err)
	}
	return resp.Container
}

func hasTaint(list []domain.Taint, target domain.Taint) bool {
	for _, t := range list {
		if t.Key == target.Key && t.Value == target.Value && t.Effect == target.Effect {
			return true
		}
	}
	return false
}

func countNodeEvents(t *testing.T, pool *apiv1.LeaderPool, nodeID, reason string) int {
	t.Helper()
	var resp *apiv1.ListEventsResp
	if err := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var e error
		resp, e = c.ListEvents(ctx, &apiv1.ListEventsReq{
			ResourceKind: "Node",
			ResourceID:   nodeID,
			Reason:       reason,
			Limit:        100,
		}, opts...)
		return e
	}); err != nil {
		t.Fatalf("ListEvents(%s, %s): %v", nodeID, reason, err)
	}
	return len(resp.Events)
}

func createPreferZoneAContainer(t *testing.T, pool *apiv1.LeaderPool, idemKey, name string) string {
	t.Helper()
	var resp *apiv1.CreateContainerResp
	if err := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var e error
		resp, e = c.CreateContainer(ctx, &apiv1.CreateContainerReq{
			IdempotencyKey: idemKey,
			Name:           name,
			Spec: domain.ContainerSpec{
				Image:     "active:v1",
				Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 64},
				Affinity: &domain.AffinitySpec{
					NodeAffinity: &domain.NodeAffinitySpec{
						PreferredDuringScheduling: []domain.PreferredSchedulingTerm{{
							Weight: 100,
							Preference: domain.NodeSelectorTerm{
								MatchExpressions: []domain.LabelSelectorRequirement{{
									Key:      "zone",
									Operator: domain.LabelOpIn,
									Values:   []string{"a"},
								}},
							},
						}},
					},
				},
			},
		}, opts...)
		return e
	}); err != nil {
		t.Fatalf("CreateContainer(%s): %v", name, err)
	}
	return resp.Container.ID
}
