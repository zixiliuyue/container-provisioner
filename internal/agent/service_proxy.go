package agent

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

const (
	defaultServiceProxyDialTimeout    = 500 * time.Millisecond
	defaultServiceProxyUDPIdleTimeout = 30 * time.Second
	maxServiceUDPDatagramBytes        = 65535
)

// VIPIfaceManager 抽象宿主机网卡（如 lo 或网桥）上的 ClusterIP/32 挂载与摘除动作。
// 生产 Linux 实现应幂等忽略 EEXIST；单测或无特权环境可留空或注入内存实现。
type VIPIfaceManager interface {
	EnsureVIP(clusterIP string) error
	RemoveVIP(clusterIP string) error
}

// BindAddrFn 允许自定义 ClusterIP:Port 的真实监听地址及卸载清理回调（如无特权单测重定向至 127.0.0.1:0）。
type BindAddrFn func(clusterIP string, port int32, proto string) (listenAddr string, cleanup func(), err error)

// ServiceProxyConfig 定义节点 L4 服务代理的参数。
type ServiceProxyConfig struct {
	Enabled              bool
	NodeID               string
	BindLocalhostForTest bool
	ListenHost           string
	DialTimeout          time.Duration
	UDPIdleTimeout       time.Duration
	VIPManager           VIPIfaceManager
	BindAddrFn           BindAddrFn
}

type proxyPortKey struct {
	serviceID string
	port      int32
	proto     string
}

type endpointSet struct {
	targets  []string
	affinity string
}

type proxyListener struct {
	key         proxyPortKey
	clusterIP   string
	addr        string
	bindCleanup func()
	usesVIP     bool
	endpoints   atomic.Pointer[endpointSet]
	rr          atomic.Uint64
	dialTimeout time.Duration
	udpIdle     time.Duration

	ctx    context.Context
	cancel context.CancelFunc

	tcpLis net.Listener
	udpPC  net.PacketConn

	mu        sync.Mutex
	closed    bool
	tcpConns  map[net.Conn]struct{}
	udpSess   map[string]*udpSession
	wg        sync.WaitGroup
	closeOnce sync.Once
}

type udpSession struct {
	clientAddr      *net.UDPAddr
	backendAddr     string   // 受 proxyListener.mu 保护
	backendConn     net.Conn // 受 proxyListener.mu 保护
	lastActive      atomic.Int64
	gotReply        bool     // 仅由 pumpUDPReply 协程独占读写
	firstPayload    []byte   // 仅由 pumpUDPReply 协程独占读写，收到首包应答或耗尽候选后立即置 nil
	fallbackTargets []string // 仅由 pumpUDPReply 协程独占读写
}

// ServiceProxy 为集群 Service（非 Headless）维护常驻 L4 TCP/UDP 监听器与无锁后端快照。
// 快照变更时就地原子替换 endpointSet，避免重建监听器造成连接中断，并在建连失败时自动故障转移。
type ServiceProxy struct {
	cfg ServiceProxyConfig

	// reconcileMu 串行化 Start/UpdateSnapshot/Stop 的监听器增删与 VIP 引用计数变更；
	// mu 仅保护内存映射读取，确保 ProxyEndpoint 查询不被 socket 操作阻塞。
	reconcileMu sync.Mutex
	vipMu       sync.Mutex

	mu          sync.Mutex
	started     bool
	stopped     bool
	pendingInit bool
	pendingRev  uint64
	pendingSvcs []apiv1.ServiceEndpointsSnapshot
	listeners   map[proxyPortKey]*proxyListener
	aliases     map[string]string
	vipRefs     map[string]int
}

// NewServiceProxy 校验配置并初始化 L4 ServiceProxy 实例。
func NewServiceProxy(cfg ServiceProxyConfig) (*ServiceProxy, error) {
	if cfg.ListenHost != "" && net.ParseIP(strings.TrimSpace(cfg.ListenHost)) == nil {
		return nil, fmt.Errorf("invalid service proxy listen_host %q", cfg.ListenHost)
	}
	cfg.ListenHost = strings.TrimSpace(cfg.ListenHost)
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = defaultServiceProxyDialTimeout
	}
	if cfg.UDPIdleTimeout <= 0 {
		cfg.UDPIdleTimeout = defaultServiceProxyUDPIdleTimeout
	}
	return &ServiceProxy{
		cfg:       cfg,
		listeners: make(map[proxyPortKey]*proxyListener),
		aliases:   make(map[string]string),
		vipRefs:   make(map[string]int),
	}, nil
}

// Start 激活 ServiceProxy 并立即应用启动前缓存的最新服务快照（若有）。
func (p *ServiceProxy) Start(ctx context.Context) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	p.reconcileMu.Lock()
	defer p.reconcileMu.Unlock()

	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return errors.New("service proxy already stopped")
	}
	if p.started {
		p.mu.Unlock()
		return nil
	}
	p.started = true
	hasPending := p.pendingInit
	pendingRev := p.pendingRev
	pendingSvcs := p.pendingSvcs
	p.pendingInit = false
	p.pendingSvcs = nil
	p.mu.Unlock()

	if hasPending {
		p.reconcileSnapshotLocked(pendingRev, pendingSvcs)
	}
	return nil
}

// Stop 幂等关闭全部 TCP/UDP 监听器与活跃会话，等待转发协程退出并释放剩余 VIP 引用。
func (p *ServiceProxy) Stop() error {
	p.reconcileMu.Lock()
	defer p.reconcileMu.Unlock()

	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return nil
	}
	p.stopped = true
	p.started = false
	toClose := make([]*proxyListener, 0, len(p.listeners))
	for _, l := range p.listeners {
		toClose = append(toClose, l)
	}
	p.listeners = make(map[proxyPortKey]*proxyListener)
	p.aliases = make(map[string]string)
	p.pendingInit = false
	p.pendingSvcs = nil
	p.mu.Unlock()

	for _, l := range toClose {
		l.close()
		if l.usesVIP {
			p.releaseVIP(l.clusterIP)
		}
	}
	return nil
}

// ProxyEndpoint 返回指定 Service（支持 Service ID 或 "<namespace>/<name>"）与服务端口的实际监听地址。
func (p *ServiceProxy) ProxyEndpoint(svcKey string, port int32) (string, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	svcID := svcKey
	if mapped, ok := p.aliases[svcKey]; ok {
		svcID = mapped
	}
	if l, ok := p.listeners[proxyPortKey{serviceID: svcID, port: port, proto: "tcp"}]; ok {
		return l.addr, true
	}
	if l, ok := p.listeners[proxyPortKey{serviceID: svcID, port: port, proto: "udp"}]; ok {
		return l.addr, true
	}
	return "", false
}

// UpdateSnapshot 根据最新集群 Service/Endpoints 快照增量对账监听器：
// - 跳过 Headless（ClusterIP=="None"）与 Deleting 服务；
// - 对已存在的监听端口仅原子更新后端集合，保证滚动更新期间零断流；
// - 对已删除服务或移除的端口关闭监听器并按引用计数摘除 VIP。
func (p *ServiceProxy) UpdateSnapshot(rev uint64, services []apiv1.ServiceEndpointsSnapshot) {
	p.reconcileMu.Lock()
	defer p.reconcileMu.Unlock()

	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return
	}
	if !p.started {
		p.pendingInit = true
		p.pendingRev = rev
		p.pendingSvcs = cloneServiceSnapshots(services)
		p.mu.Unlock()
		return
	}
	p.mu.Unlock()

	p.reconcileSnapshotLocked(rev, services)
}

type desiredProxyPort struct {
	key       proxyPortKey
	clusterIP string
	endpoints endpointSet
}

func (p *ServiceProxy) reconcileSnapshotLocked(_ uint64, services []apiv1.ServiceEndpointsSnapshot) {
	desired := make(map[proxyPortKey]desiredProxyPort)
	aliases := make(map[string]string, len(services))

	for _, snap := range services {
		svc := domain.NormalizeServiceRecord(snap.Service)
		if svc.Deleting || svc.ID == "" || svc.ClusterIP == "" || svc.ClusterIP == domain.ClusterIPNone {
			continue
		}
		if net.ParseIP(svc.ClusterIP).To4() == nil {
			log.Printf("agent service proxy: skip service %s/%s with non-IPv4 ClusterIP %q", svc.Namespace, svc.Name, svc.ClusterIP)
			continue
		}
		if svc.Name != "" {
			aliases[svc.Namespace+"/"+svc.Name] = svc.ID
		}
		for _, sp := range svc.Ports {
			targets := selectTargetsForPort(p.cfg.NodeID, snap.ReadyAddresses, sp.TargetPort)
			key := proxyPortKey{serviceID: svc.ID, port: sp.Port, proto: sp.Protocol}
			desired[key] = desiredProxyPort{
				key:       key,
				clusterIP: svc.ClusterIP,
				endpoints: endpointSet{
					targets:  targets,
					affinity: svc.SessionAffinity,
				},
			}
		}
	}

	var (
		toClose []*proxyListener
		toAdd   []desiredProxyPort
	)

	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return
	}
	p.aliases = aliases
	for key, existing := range p.listeners {
		want, ok := desired[key]
		if !ok || existing.clusterIP != want.clusterIP {
			delete(p.listeners, key)
			toClose = append(toClose, existing)
			continue
		}
		// 仅原子替换后端集合，保持现有监听器不断开，杜绝端点抖动引发连接重置。
		epCopy := endpointSet{
			targets:  append([]string(nil), want.endpoints.targets...),
			affinity: want.endpoints.affinity,
		}
		existing.endpoints.Store(&epCopy)
	}
	for key, want := range desired {
		if _, exists := p.listeners[key]; !exists {
			toAdd = append(toAdd, want)
		}
	}
	p.mu.Unlock()

	for _, l := range toClose {
		l.close()
		if l.usesVIP {
			p.releaseVIP(l.clusterIP)
		}
	}

	for _, want := range toAdd {
		l, err := p.openListener(want)
		if err != nil {
			log.Printf("agent service proxy: bind %s:%d/%s for service %s failed: %v",
				want.clusterIP, want.key.port, want.key.proto, want.key.serviceID, err)
			continue
		}
		p.mu.Lock()
		if p.stopped {
			p.mu.Unlock()
			l.close()
			if l.usesVIP {
				p.releaseVIP(l.clusterIP)
			}
			return
		}
		p.listeners[want.key] = l
		p.mu.Unlock()
	}
}

func (p *ServiceProxy) openListener(want desiredProxyPort) (*proxyListener, error) {
	var (
		listenAddr  string
		bindCleanup func()
		usesVIP     bool
		err         error
	)
	switch {
	case p.cfg.BindAddrFn != nil:
		// 注入 VIPManager 时仍走统一引用计数，避免多端口共享同一 ClusterIP 时被提前摘除。
		if p.cfg.VIPManager != nil {
			if err := p.acquireVIP(want.clusterIP); err != nil {
				return nil, err
			}
			usesVIP = true
		}
		listenAddr, bindCleanup, err = p.cfg.BindAddrFn(want.clusterIP, want.key.port, want.key.proto)
		if err != nil {
			if usesVIP {
				p.releaseVIP(want.clusterIP)
			}
			return nil, err
		}
	case p.cfg.BindLocalhostForTest:
		host := p.cfg.ListenHost
		if host == "" {
			host = "127.0.0.1"
		}
		listenAddr = net.JoinHostPort(host, "0")
	default:
		host := want.clusterIP
		if p.cfg.ListenHost != "" {
			host = p.cfg.ListenHost
		} else if p.cfg.VIPManager != nil {
			if err := p.acquireVIP(want.clusterIP); err != nil {
				return nil, err
			}
			usesVIP = true
		}
		listenAddr = net.JoinHostPort(host, strconv.Itoa(int(want.key.port)))
	}

	ctx, cancel := context.WithCancel(context.Background())
	l := &proxyListener{
		key:         want.key,
		clusterIP:   want.clusterIP,
		bindCleanup: bindCleanup,
		usesVIP:     usesVIP,
		dialTimeout: p.cfg.DialTimeout,
		udpIdle:     p.cfg.UDPIdleTimeout,
		ctx:         ctx,
		cancel:      cancel,
		tcpConns:    make(map[net.Conn]struct{}),
		udpSess:     make(map[string]*udpSession),
	}
	epCopy := endpointSet{
		targets:  append([]string(nil), want.endpoints.targets...),
		affinity: want.endpoints.affinity,
	}
	l.endpoints.Store(&epCopy)

	if want.key.proto == "udp" {
		pc, err := net.ListenPacket("udp", listenAddr)
		if err != nil {
			cancel()
			if bindCleanup != nil {
				bindCleanup()
			}
			if usesVIP {
				p.releaseVIP(want.clusterIP)
			}
			return nil, err
		}
		l.udpPC = pc
		l.addr = pc.LocalAddr().String()
		l.wg.Add(1)
		go l.serveUDP()
		return l, nil
	}

	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		cancel()
		if bindCleanup != nil {
			bindCleanup()
		}
		if usesVIP {
			p.releaseVIP(want.clusterIP)
		}
		return nil, err
	}
	l.tcpLis = ln
	l.addr = ln.Addr().String()
	l.wg.Add(1)
	go l.serveTCP()
	return l, nil
}

// acquireVIP 与 releaseVIP 通过 vipMu 串行化 EnsureVIP/RemoveVIP，并按 ClusterIP 引用计数，
// 防止多端口 Service 移除单个端口时提前摘除仍被其他端口监听的 VIP。
func (p *ServiceProxy) acquireVIP(clusterIP string) error {
	p.vipMu.Lock()
	defer p.vipMu.Unlock()
	if p.vipRefs[clusterIP] == 0 {
		if err := p.cfg.VIPManager.EnsureVIP(clusterIP); err != nil {
			return fmt.Errorf("ensure vip %s: %w", clusterIP, err)
		}
	}
	p.vipRefs[clusterIP]++
	return nil
}

func (p *ServiceProxy) releaseVIP(clusterIP string) {
	p.vipMu.Lock()
	defer p.vipMu.Unlock()
	count := p.vipRefs[clusterIP]
	if count <= 1 {
		delete(p.vipRefs, clusterIP)
		if err := p.cfg.VIPManager.RemoveVIP(clusterIP); err != nil {
			log.Printf("agent service proxy: remove vip %s failed: %v", clusterIP, err)
		}
		return
	}
	p.vipRefs[clusterIP] = count - 1
}

func (l *proxyListener) close() {
	l.closeOnce.Do(func() {
		l.mu.Lock()
		l.closed = true
		tcpConns := make([]net.Conn, 0, len(l.tcpConns))
		for c := range l.tcpConns {
			tcpConns = append(tcpConns, c)
		}
		udpConns := make([]net.Conn, 0, len(l.udpSess))
		for _, s := range l.udpSess {
			udpConns = append(udpConns, s.backendConn)
		}
		l.tcpConns = make(map[net.Conn]struct{})
		l.udpSess = make(map[string]*udpSession)
		l.mu.Unlock()

		l.cancel()
		if l.tcpLis != nil {
			_ = l.tcpLis.Close()
		}
		if l.udpPC != nil {
			_ = l.udpPC.Close()
		}
		for _, c := range tcpConns {
			_ = c.Close()
		}
		for _, c := range udpConns {
			_ = c.Close()
		}
		l.wg.Wait()
		if l.bindCleanup != nil {
			l.bindCleanup()
		}
	})
}

func (l *proxyListener) serveTCP() {
	defer l.wg.Done()
	for {
		client, err := l.tcpLis.Accept()
		if err != nil {
			if l.ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		if !l.trackTCPConn(client) {
			_ = client.Close()
			return
		}
		l.wg.Add(1)
		go l.handleTCPConn(client)
	}
}

func (l *proxyListener) handleTCPConn(client net.Conn) {
	defer func() {
		l.untrackTCPConn(client)
		_ = client.Close()
		l.wg.Done()
	}()

	remoteIP := client.RemoteAddr().String()
	if host, _, err := net.SplitHostPort(remoteIP); err == nil {
		remoteIP = host
	}
	candidates := orderedCandidates(remoteIP, l.endpoints.Load(), &l.rr)
	if len(candidates) == 0 {
		return
	}

	// 零丢包故障转移拨号：滚动升级旧副本退场返回 connection refused/reset 时，
	// 立即在同一 Accept 处理器内轮询剩余全部候选后端，避免把瞬态抖动暴露给调用方。
	dialer := net.Dialer{Timeout: l.dialTimeout}
	var backend net.Conn
	for _, target := range candidates {
		conn, err := dialer.DialContext(l.ctx, "tcp", target)
		if err == nil {
			backend = conn
			break
		}
		if l.ctx.Err() != nil {
			return
		}
	}
	if backend == nil {
		return
	}
	if !l.trackTCPConn(backend) {
		_ = backend.Close()
		return
	}
	defer func() {
		l.untrackTCPConn(backend)
		_ = backend.Close()
	}()

	copyDone := make(chan struct{})
	go func() {
		defer close(copyDone)
		if _, err := io.Copy(backend, client); err != nil {
			_ = backend.Close()
			return
		}
		proxyCloseWrite(backend)
	}()
	if _, err := io.Copy(client, backend); err != nil {
		_ = client.Close()
	} else {
		proxyCloseWrite(client)
	}
	<-copyDone
}

func (l *proxyListener) trackTCPConn(c net.Conn) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return false
	}
	l.tcpConns[c] = struct{}{}
	return true
}

func (l *proxyListener) untrackTCPConn(c net.Conn) {
	l.mu.Lock()
	delete(l.tcpConns, c)
	l.mu.Unlock()
}

func (l *proxyListener) serveUDP() {
	defer l.wg.Done()
	buf := make([]byte, maxServiceUDPDatagramBytes)
	for {
		n, rawAddr, err := l.udpPC.ReadFrom(buf)
		if err != nil {
			if l.ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		clientAddr, ok := rawAddr.(*net.UDPAddr)
		if !ok {
			continue
		}
		l.forwardUDPDatagram(clientAddr, buf[:n])
	}
}

func (l *proxyListener) forwardUDPDatagram(clientAddr *net.UDPAddr, payload []byte) {
	sessKey := clientAddr.String()
	set := l.endpoints.Load()
	if set == nil || len(set.targets) == 0 {
		return
	}

	l.mu.Lock()
	existing := l.udpSess[sessKey]
	var existingConn net.Conn
	if existing != nil {
		if !containsString(set.targets, existing.backendAddr) {
			delete(l.udpSess, sessKey)
			_ = existing.backendConn.Close()
			existing = nil
		} else {
			existingConn = existing.backendConn
		}
	}
	l.mu.Unlock()

	if existing != nil {
		existing.lastActive.Store(time.Now().UnixNano())
		if _, err := existingConn.Write(payload); err == nil {
			return
		}
		// 若并发 failoverUDPSession 已将该会话切换到新后端 socket，先在新 socket 上重试写入，
		// 避免误落入新建会话路径并关闭刚完成故障转移的活跃连接。
		l.mu.Lock()
		cur := l.udpSess[sessKey]
		var swappedConn net.Conn
		var swappedAllowed bool
		if !l.closed && cur == existing && cur.backendConn != nil && cur.backendConn != existingConn {
			swappedConn = cur.backendConn
			if curEp := l.endpoints.Load(); curEp != nil && containsString(curEp.targets, cur.backendAddr) {
				swappedAllowed = true
			}
		}
		l.mu.Unlock()
		if swappedConn != nil {
			if swappedAllowed {
				existing.lastActive.Store(time.Now().UnixNano())
				if _, err := swappedConn.Write(payload); err == nil {
					return
				}
			}
			// 新 socket 已被快照摘除或同样写入失败，按新连接执行摘除并继续重选后端。
			l.evictUDPSession(sessKey, existing, swappedConn)
		} else {
			// 既有会话写入失败（如旧后端已关闭返回 ICMP 端口不可达），仅当仍是同一底层 socket 时摘除并重新选路。
			l.evictUDPSession(sessKey, existing, existingConn)
		}
	}

	// 重选前刷新快照，避免并发 UpdateSnapshot 期间继续向已下线后端拨号。
	set = l.endpoints.Load()
	if set == nil || len(set.targets) == 0 {
		return
	}

	candidates := orderedCandidates(clientAddr.IP.String(), set, &l.rr)
	dialer := net.Dialer{Timeout: l.dialTimeout}
	for i, target := range candidates {
		backendConn, err := dialer.DialContext(l.ctx, "udp", target)
		if err != nil {
			if l.ctx.Err() != nil {
				return
			}
			continue
		}
		if _, err := backendConn.Write(payload); err != nil {
			_ = backendConn.Close()
			continue
		}
		var firstPayload []byte
		var fallbacks []string
		if i+1 < len(candidates) {
			// Linux 已连接 UDP socket 首包发往已关闭端口时要到 Read 才返回 ECONNREFUSED；
			// 保留首包副本与剩余候选，以便在首包收到 ICMP 拒绝时无感重放到健康后端。
			firstPayload = append([]byte(nil), payload...)
			fallbacks = append([]string(nil), candidates[i+1:]...)
		}
		sess := &udpSession{
			clientAddr:      clientAddr,
			backendAddr:     target,
			backendConn:     backendConn,
			firstPayload:    firstPayload,
			fallbackTargets: fallbacks,
		}
		sess.lastActive.Store(time.Now().UnixNano())

		l.mu.Lock()
		if l.closed {
			l.mu.Unlock()
			_ = backendConn.Close()
			return
		}
		if prev := l.udpSess[sessKey]; prev != nil {
			_ = prev.backendConn.Close()
		}
		l.udpSess[sessKey] = sess
		l.wg.Add(1)
		l.mu.Unlock()

		go l.pumpUDPReply(sessKey, sess, backendConn)
		return
	}
}

func (l *proxyListener) pumpUDPReply(sessKey string, sess *udpSession, conn net.Conn) {
	defer func() {
		l.evictUDPSession(sessKey, sess, conn)
		l.wg.Done()
	}()
	buf := make([]byte, maxServiceUDPDatagramBytes)
	for {
		_ = conn.SetReadDeadline(time.Now().Add(l.udpIdle))
		n, err := conn.Read(buf)
		if err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				// 客户端仍在持续发送单向流量时延长会话，避免误回收活跃映射。
				idle := time.Since(time.Unix(0, sess.lastActive.Load()))
				if idle < l.udpIdle && l.ctx.Err() == nil {
					continue
				}
			}
			// 仅在首包尚未收到应答且内核回报 ECONNREFUSED（旧后端刚退出）时，回放首包至剩余候选。
			if !sess.gotReply && len(sess.fallbackTargets) > 0 && errors.Is(err, syscall.ECONNREFUSED) && l.ctx.Err() == nil {
				if nextConn, ok := l.failoverUDPSession(sessKey, sess, conn); ok {
					conn = nextConn
					continue
				}
			}
			return
		}
		if !sess.gotReply {
			sess.gotReply = true
			sess.firstPayload = nil
			sess.fallbackTargets = nil
		}
		sess.lastActive.Store(time.Now().UnixNano())
		if _, err := l.udpPC.WriteTo(buf[:n], sess.clientAddr); err != nil {
			return
		}
	}
}

func (l *proxyListener) failoverUDPSession(sessKey string, sess *udpSession, oldConn net.Conn) (net.Conn, bool) {
	dialer := net.Dialer{Timeout: l.dialTimeout}
	for len(sess.fallbackTargets) > 0 {
		target := sess.fallbackTargets[0]
		sess.fallbackTargets = sess.fallbackTargets[1:]
		// 跳过已被新快照摘除的陈旧候选后端，避免故障转移重新拨号到已下线实例。
		cur := l.endpoints.Load()
		if cur == nil || !containsString(cur.targets, target) {
			continue
		}
		nextConn, err := dialer.DialContext(l.ctx, "udp", target)
		if err != nil {
			if l.ctx.Err() != nil {
				return nil, false
			}
			continue
		}
		if _, err := nextConn.Write(sess.firstPayload); err != nil {
			_ = nextConn.Close()
			continue
		}

		l.mu.Lock()
		if l.closed || l.udpSess[sessKey] != sess || sess.backendConn != oldConn {
			l.mu.Unlock()
			_ = nextConn.Close()
			return nil, false
		}
		sess.backendConn = nextConn
		sess.backendAddr = target
		l.mu.Unlock()

		_ = oldConn.Close()
		sess.lastActive.Store(time.Now().UnixNano())
		return nextConn, true
	}
	sess.firstPayload = nil
	return nil, false
}

func (l *proxyListener) evictUDPSession(sessKey string, sess *udpSession, conn net.Conn) {
	l.mu.Lock()
	if l.udpSess[sessKey] == sess && sess.backendConn == conn {
		delete(l.udpSess, sessKey)
	}
	l.mu.Unlock()
	_ = conn.Close()
}

func selectTargetsForPort(selfNodeID string, addrs []domain.EndpointAddress, targetPort int32) []string {
	if len(addrs) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(addrs))
	out := make([]string, 0, len(addrs))
	for _, addr := range addrs {
		if addr.TargetPort != 0 && addr.TargetPort != targetPort {
			continue
		}
		dialAddr := resolveEndpointDialAddr(selfNodeID, addr, targetPort)
		if dialAddr == "" {
			continue
		}
		if _, dup := seen[dialAddr]; dup {
			continue
		}
		seen[dialAddr] = struct{}{}
		out = append(out, dialAddr)
	}
	// 对候选地址字典序排序，保证相同端点集合下的 ClientIP FNV-1a 哈希映射稳定。
	sort.Strings(out)
	return out
}

// resolveEndpointDialAddr 按优先级选择后端拨号地址：
// 1. 本节点非 loopback PodIP 直连容器 netns（避免多跳代理开销）；
// 2. HostIP:HostPort（同时兼容 Linux 跨节点与同机多 ProcDriver）；
// 3. 本节点仅剩 loopback PodIP 且无 HostPort 时兜底拨号 PodIP:TargetPort。
func resolveEndpointDialAddr(selfNodeID string, addr domain.EndpointAddress, targetPort int32) string {
	podIP := strings.TrimSpace(addr.PodIP)
	hostIP := strings.TrimSpace(addr.HostIP)
	if addr.NodeID == selfNodeID && podIP != "" && podIP != "127.0.0.1" && targetPort > 0 {
		return net.JoinHostPort(podIP, strconv.Itoa(int(targetPort)))
	}
	if hostIP != "" && addr.HostPort > 0 {
		return net.JoinHostPort(hostIP, strconv.Itoa(int(addr.HostPort)))
	}
	if addr.NodeID == selfNodeID && podIP != "" && targetPort > 0 {
		return net.JoinHostPort(podIP, strconv.Itoa(int(targetPort)))
	}
	return ""
}

// orderedCandidates 按负载均衡策略生成从首选下标开始的完整候选序列，供故障转移顺序重试。
func orderedCandidates(remoteIP string, set *endpointSet, rr *atomic.Uint64) []string {
	if set == nil || len(set.targets) == 0 {
		return nil
	}
	n := len(set.targets)
	var start int
	if set.affinity == domain.SessionAffinityClientIP {
		h := fnv.New64a()
		_, _ = h.Write([]byte(remoteIP))
		start = int(h.Sum64() % uint64(n))
	} else {
		start = int((rr.Add(1) - 1) % uint64(n))
	}
	out := make([]string, n)
	for i := 0; i < n; i++ {
		out[i] = set.targets[(start+i)%n]
	}
	return out
}

func containsString(list []string, target string) bool {
	for _, s := range list {
		if s == target {
			return true
		}
	}
	return false
}

func proxyCloseWrite(c net.Conn) {
	if cw, ok := c.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
	}
}

func cloneServiceSnapshots(in []apiv1.ServiceEndpointsSnapshot) []apiv1.ServiceEndpointsSnapshot {
	if in == nil {
		return nil
	}
	out := make([]apiv1.ServiceEndpointsSnapshot, len(in))
	for i, s := range in {
		out[i] = apiv1.ServiceEndpointsSnapshot{
			Service:          domain.CloneServiceRecord(s.Service),
			ReadyAddresses:   append([]domain.EndpointAddress(nil), s.ReadyAddresses...),
			EndpointsVersion: s.EndpointsVersion,
		}
	}
	return out
}
