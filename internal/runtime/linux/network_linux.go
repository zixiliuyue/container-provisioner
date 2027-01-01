//go:build linux

package linux

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"container-provisioner/internal/domain"
	appruntime "container-provisioner/internal/runtime"
	"github.com/vishvananda/netlink"
	"github.com/vishvananda/netns"
)

const (
	defaultBridgeName       = "rail0"
	defaultSubnetCIDR       = "10.88.0.0/16"
	defaultProxyListenHost  = "0.0.0.0"
	defaultProxyDialTimeout = 5 * time.Second
	maxProxyBindRetries     = 5

	// Linux IFNAMSIZ 为 16 字节（含结尾 NUL），因此网卡名最多 15 字节。
	linuxIfNameMaxLen = 15
	containerIfName   = "eth0"
	vethHostPrefix    = "vh"
	vethPeerPrefix    = "vc"
	vethHashBytes     = 5 // 5 字节 -> 10 个十六进制字符，加 2 字节前缀共 12 字节（<= 15）

	// IPAM 子网掩码范围：<=30 保证扣除网络/网关/广播地址后至少有 1 个可用 IP；
	// >=8 避免超大掩码（如 /0）分配数百 MB 位图导致内存失控。
	minIPAMPrefixLen = 8
	maxIPAMPrefixLen = 30
)

// IPAM 基于内存位图管理单个 IPv4 子网的容器地址分配，
// 预留网络地址（.0）、网关地址（第一个可用地址 .1）与广播地址，并保证并发安全。
type IPAM struct {
	mu        sync.Mutex
	cidr      string
	base      uint32
	gateway   net.IP
	mask      net.IPMask
	prefixLen int
	total     uint32
	cursor    uint32            // 滚动分配游标，降低刚释放 IP 被立即复用引发的 ARP/TIME_WAIT 冲突
	bitmap    []uint64          // 位值为 1 表示已占用或系统保留
	allocs    map[string]uint32 // containerID -> 相对 base 的偏移量
}

// NewIPAM 解析 IPv4 CIDR 并初始化位图；cidr 为空时默认使用 "10.88.0.0/16"。
func NewIPAM(cidr string) (*IPAM, error) {
	if strings.TrimSpace(cidr) == "" {
		cidr = defaultSubnetCIDR
	}
	_, ipNet, err := net.ParseCIDR(cidr)
	if err != nil {
		return nil, fmt.Errorf("parse IPAM CIDR %q: %w", cidr, err)
	}
	ip4 := ipNet.IP.To4()
	if ip4 == nil {
		return nil, fmt.Errorf("IPAM only supports IPv4 CIDR, got %q", cidr)
	}
	ones, bits := ipNet.Mask.Size()
	if bits != 32 || ones < minIPAMPrefixLen || ones > maxIPAMPrefixLen {
		return nil, fmt.Errorf("IPAM CIDR %q prefix length /%d out of supported range [/%d, /%d]", cidr, ones, minIPAMPrefixLen, maxIPAMPrefixLen)
	}

	mask4 := net.IPv4Mask(ipNet.Mask[0], ipNet.Mask[1], ipNet.Mask[2], ipNet.Mask[3])
	base := ipToUint32(ip4) & maskToUint32(mask4)
	total := uint32(1) << uint(32-ones)

	words := (total + 63) / 64
	m := &IPAM{
		cidr:      (&net.IPNet{IP: uint32ToIP(base), Mask: mask4}).String(),
		base:      base,
		gateway:   uint32ToIP(base + 1),
		mask:      mask4,
		prefixLen: ones,
		total:     total,
		cursor:    2, // 从 .2（跳过网络地址与网关）开始分配
		bitmap:    make([]uint64, words),
		allocs:    make(map[string]uint32),
	}
	// 预先占用网络地址（0）、网关地址（1）与广播地址（total-1），从数据结构上杜绝误分配。
	m.setBitLocked(0)
	m.setBitLocked(1)
	m.setBitLocked(total - 1)
	return m, nil
}

// Allocate 为容器分配一个唯一 IPv4 地址；同一容器已有活跃租约或地址池耗尽时返回显式错误。
func (m *IPAM) Allocate(containerID string) (net.IP, error) {
	if err := validateContainerID(containerID); err != nil {
		return nil, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.allocs[containerID]; exists {
		return nil, fmt.Errorf("ipam allocation already exists for container %q", containerID)
	}

	usableCount := m.total - 3
	first := uint32(2)
	last := m.total - 2
	for i := uint32(0); i < usableCount; i++ {
		offset := m.cursor
		m.cursor++
		if m.cursor > last {
			m.cursor = first
		}
		if m.isBitSetLocked(offset) {
			continue
		}
		m.setBitLocked(offset)
		m.allocs[containerID] = offset
		return uint32ToIP(m.base + offset), nil
	}
	return nil, fmt.Errorf("ipam pool exhausted for subnet %s", m.cidr)
}

// Release 幂等归还指定容器占用的 IP 地址；未分配或重复释放时安全忽略。
func (m *IPAM) Release(containerID string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	offset, ok := m.allocs[containerID]
	if !ok {
		return
	}
	// 防御性校验确保绝不会误清网络/网关/广播保留位。
	if offset >= 2 && offset < m.total-1 {
		m.clearBitLocked(offset)
	}
	delete(m.allocs, containerID)
}

// Gateway 返回网桥网关 IPv4 的独立拷贝，防止调用方原地修改内部状态。
func (m *IPAM) Gateway() net.IP {
	cp := make(net.IP, len(m.gateway))
	copy(cp, m.gateway)
	return cp
}

// Mask 返回子网掩码的独立拷贝。
func (m *IPAM) Mask() net.IPMask {
	cp := make(net.IPMask, len(m.mask))
	copy(cp, m.mask)
	return cp
}

// PrefixLen 返回子网掩码前缀长度（如 16、29）。
func (m *IPAM) PrefixLen() int {
	return m.prefixLen
}

func (m *IPAM) setBitLocked(offset uint32) {
	m.bitmap[offset/64] |= uint64(1) << (offset % 64)
}

func (m *IPAM) clearBitLocked(offset uint32) {
	m.bitmap[offset/64] &^= uint64(1) << (offset % 64)
}

func (m *IPAM) isBitSetLocked(offset uint32) bool {
	return (m.bitmap[offset/64] & (uint64(1) << (offset % 64))) != 0
}

func ipToUint32(ip net.IP) uint32 {
	ip4 := ip.To4()
	return uint32(ip4[0])<<24 | uint32(ip4[1])<<16 | uint32(ip4[2])<<8 | uint32(ip4[3])
}

func maskToUint32(mask net.IPMask) uint32 {
	return uint32(mask[0])<<24 | uint32(mask[1])<<16 | uint32(mask[2])<<8 | uint32(mask[3])
}

func uint32ToIP(v uint32) net.IP {
	return net.IPv4(byte(v>>24), byte(v>>16), byte(v>>8), byte(v)).To4()
}

// vethPairNames 基于 containerID 的 SHA-256 前缀生成确定性且严格 <=15 字节的 veth 对名称，
// 避免直接使用 "veth-<containerID>" 超出 Linux IFNAMSIZ 限制导致 netlink 返回 EINVAL。
// 确定性命名同时支持 Teardown 在进程重启后定位并回收残留宿主机端 veth。
func vethPairNames(containerID string) (hostName, peerName string) {
	sum := sha256.Sum256([]byte(containerID))
	suffix := hex.EncodeToString(sum[:vethHashBytes])
	return vethHostPrefix + suffix, vethPeerPrefix + suffix
}

// tcpProxy 是纯 Go 用户态 TCP 端口转发代理，替代外部 iptables DNAT 规则；
// 显式追踪监听器及全部活跃客户端/后端连接，确保 Close 时立即断开连接并等待全部协程退出。
type tcpProxy struct {
	ln        net.Listener
	target    string
	ctx       context.Context
	cancel    context.CancelFunc
	dialer    net.Dialer
	mu        sync.Mutex
	closed    bool
	conns     map[net.Conn]struct{}
	wg        sync.WaitGroup
	closeOnce sync.Once
	closeErr  error
}

func newTCPProxy(listenAddr, targetAddr string) (*tcpProxy, error) {
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	p := &tcpProxy{
		ln:     ln,
		target: targetAddr,
		ctx:    ctx,
		cancel: cancel,
		dialer: net.Dialer{Timeout: defaultProxyDialTimeout},
		conns:  make(map[net.Conn]struct{}),
	}
	p.wg.Add(1)
	go p.acceptLoop()
	return p, nil
}

// Addr 返回代理实际监听地址（监听端口为 0 时可用于读取内核分配的临时端口）。
func (p *tcpProxy) Addr() net.Addr {
	return p.ln.Addr()
}

func (p *tcpProxy) acceptLoop() {
	defer p.wg.Done()
	for {
		client, err := p.ln.Accept()
		if err != nil {
			if p.ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			// 临时超时错误做短退避，避免文件句柄耗尽等瞬间异常触发忙等占满 CPU。
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				select {
				case <-p.ctx.Done():
					return
				case <-time.After(10 * time.Millisecond):
					continue
				}
			}
			return
		}
		if !p.trackConn(client) {
			_ = client.Close()
			return
		}
		p.wg.Add(1)
		go p.handleConn(client)
	}
}

func (p *tcpProxy) handleConn(client net.Conn) {
	defer func() {
		p.untrackConn(client)
		_ = client.Close()
		p.wg.Done()
	}()

	// 绑定 p.ctx 后，若在建连期间触发 Close，DialContext 会立即取消而无需等待拨号超时。
	backend, err := p.dialer.DialContext(p.ctx, "tcp", p.target)
	if err != nil {
		return
	}
	if !p.trackConn(backend) {
		_ = backend.Close()
		return
	}
	defer func() {
		p.untrackConn(backend)
		_ = backend.Close()
	}()

	copyDone := make(chan struct{})
	go func() {
		defer close(copyDone)
		if _, err := io.Copy(backend, client); err != nil {
			// 非正常中断（如客户端 RST）时直接关闭对端，避免另一方向 io.Copy 长期挂起。
			_ = backend.Close()
			return
		}
		closeWrite(backend)
	}()

	if _, err := io.Copy(client, backend); err != nil {
		_ = client.Close()
	} else {
		closeWrite(client)
	}
	<-copyDone
}

func closeWrite(c net.Conn) {
	if cw, ok := c.(interface{ CloseWrite() error }); ok {
		_ = cw.CloseWrite()
	}
}

func (p *tcpProxy) trackConn(c net.Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return false
	}
	p.conns[c] = struct{}{}
	return true
}

func (p *tcpProxy) untrackConn(c net.Conn) {
	p.mu.Lock()
	delete(p.conns, c)
	p.mu.Unlock()
}

// Close 幂等关闭监听器、取消在途拨号、强制关闭全部活跃连接并等待后台协程完全退出。
func (p *tcpProxy) Close() error {
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closed = true
		active := make([]net.Conn, 0, len(p.conns))
		for c := range p.conns {
			active = append(active, c)
		}
		p.mu.Unlock()

		p.cancel()
		err := p.ln.Close()
		if err != nil && !errors.Is(err, net.ErrClosed) {
			p.closeErr = err
		}
		for _, c := range active {
			_ = c.Close()
		}
		p.wg.Wait()
	})
	return p.closeErr
}

type containerNetState struct {
	hostVeth string
	ip       string
	proxies  []*tcpProxy
}

// NetworkManager 通过 pure-Go netlink/netns 管理容器网桥、veth 对、IPAM 与用户态 TCP 端口代理，
// 全程不依赖外部 ip 或 iptables 命令行工具。
type NetworkManager struct {
	bridgeName string
	cidr       string
	listenHost string
	ipam       *IPAM
	portAlloc  *appruntime.PortAllocator

	// bridgeMu 串行化网桥创建与地址初始化，避免多容器并发 Setup 竞争创建同一网桥。
	bridgeMu sync.Mutex
	mu       sync.Mutex
	// pending 占位防止同一 containerID 并发执行两次 Setup 导致 veth/IPAM 状态竞争。
	pending    map[string]struct{}
	containers map[string]*containerNetState
}

// NewNetworkManager 构造网络管理器；bridgeName 默认 "rail0"，cidr 默认 "10.88.0.0/16"，
// portAlloc 为空时默认创建启用 OS bind 探测的端口分配器（20000~29999）。
func NewNetworkManager(bridgeName, cidr string, portAlloc *appruntime.PortAllocator) (*NetworkManager, error) {
	if strings.TrimSpace(bridgeName) == "" {
		bridgeName = defaultBridgeName
	}
	if err := validateInterfaceName(bridgeName); err != nil {
		return nil, err
	}
	if strings.TrimSpace(cidr) == "" {
		cidr = defaultSubnetCIDR
	}
	ipam, err := NewIPAM(cidr)
	if err != nil {
		return nil, err
	}
	if portAlloc == nil {
		portAlloc = appruntime.NewPortAllocator(0, 0, true)
	}
	return &NetworkManager{
		bridgeName: bridgeName,
		cidr:       cidr,
		listenHost: defaultProxyListenHost,
		ipam:       ipam,
		portAlloc:  portAlloc,
		pending:    make(map[string]struct{}),
		containers: make(map[string]*containerNetState),
	}, nil
}

// Setup 为已创建独立 network namespace 的容器进程（pid）完成网络初始化：
// 1. 确保宿主机网桥存在、配置网关 IP 并置 UP；
// 2. 通过 IPAM 分配容器 IPv4；
// 3. 创建 veth 对并将宿主机端挂接网桥置 UP；
// 4. 将容器端移入 /proc/<pid>/ns/net，重命名为 eth0、启用 lo、配置 IP 与默认网关；
// 5. 为请求映射的 TCP 端口分配宿主机端口并启动用户态转发代理。
// 任意步骤失败都会按逆序完整回滚（关代理 -> 删 host veth -> 释放端口 -> 释放 IP）。
func (m *NetworkManager) Setup(ctx context.Context, containerID string, pid int, ports []domain.PortMapping) (ip string, assigned []domain.PortMapping, retErr error) {
	if err := validateContainerID(containerID); err != nil {
		return "", nil, err
	}
	if pid <= 0 {
		return "", nil, fmt.Errorf("invalid container pid %d for network setup", pid)
	}
	if err := ctx.Err(); err != nil {
		return "", nil, err
	}

	normalizedPorts, err := validateAndNormalizePorts(ports)
	if err != nil {
		return "", nil, err
	}

	m.mu.Lock()
	if _, exists := m.containers[containerID]; exists {
		m.mu.Unlock()
		return "", nil, fmt.Errorf("network already set up for container %q", containerID)
	}
	if _, busy := m.pending[containerID]; busy {
		m.mu.Unlock()
		return "", nil, fmt.Errorf("network setup already in progress for container %q", containerID)
	}
	m.pending[containerID] = struct{}{}
	m.mu.Unlock()

	hostName, peerName := vethPairNames(containerID)
	var (
		allocatedIP     bool
		allocatedPorts  bool
		hostVethCreated bool
		proxies         []*tcpProxy
	)
	defer func() {
		if retErr == nil {
			return
		}
		for i := len(proxies) - 1; i >= 0; i-- {
			_ = proxies[i].Close()
		}
		if hostVethCreated {
			// 删除宿主机端 veth 会由内核连带销毁已移入容器 netns 的 peer 端。
			if delErr := deleteLinkIfExists(hostName); delErr != nil {
				log.Printf("[WARN] network rollback: failed to delete veth %s for %s: %v", hostName, containerID, delErr)
			}
		}
		if allocatedPorts {
			m.portAlloc.Release(containerID)
		}
		if allocatedIP {
			m.ipam.Release(containerID)
		}
		m.mu.Lock()
		delete(m.pending, containerID)
		m.mu.Unlock()
	}()

	// 步骤 1：确保网桥存在并配置网关 IP。
	bridgeLink, err := m.ensureBridge()
	if err != nil {
		return "", nil, err
	}
	if err := ctx.Err(); err != nil {
		return "", nil, err
	}

	// 步骤 2：分配容器唯一 IP。
	allocIP, err := m.ipam.Allocate(containerID)
	if err != nil {
		return "", nil, err
	}
	allocatedIP = true
	containerIPStr := allocIP.String()
	containerIPNet := &net.IPNet{IP: allocIP, Mask: m.ipam.Mask()}

	// 步骤 3：创建 veth 对并将宿主机端挂载至网桥置 UP。
	veth := &netlink.Veth{
		LinkAttrs: netlink.LinkAttrs{Name: hostName},
		PeerName:  peerName,
	}
	if err := netlink.LinkAdd(veth); err != nil {
		return "", nil, fmt.Errorf("create veth pair (%s, %s): %w", hostName, peerName, err)
	}
	hostVethCreated = true

	hostLink, err := netlink.LinkByName(hostName)
	if err != nil {
		return "", nil, fmt.Errorf("lookup host veth %s: %w", hostName, err)
	}
	if err := netlink.LinkSetMaster(hostLink, bridgeLink); err != nil {
		return "", nil, fmt.Errorf("attach veth %s to bridge %s: %w", hostName, m.bridgeName, err)
	}
	if err := netlink.LinkSetUp(hostLink); err != nil {
		return "", nil, fmt.Errorf("set host veth %s up: %w", hostName, err)
	}
	if err := ctx.Err(); err != nil {
		return "", nil, err
	}

	// 步骤 4：打开容器 netns，移入 peer 并在容器 netns 内完成 eth0 与默认路由配置。
	peerLink, err := netlink.LinkByName(peerName)
	if err != nil {
		return "", nil, fmt.Errorf("lookup peer veth %s: %w", peerName, err)
	}
	targetNS, err := netns.GetFromPid(pid)
	if err != nil {
		return "", nil, fmt.Errorf("open netns for pid %d: %w", pid, err)
	}
	defer func() { _ = targetNS.Close() }()

	if err := netlink.LinkSetNsFd(peerLink, int(targetNS)); err != nil {
		return "", nil, fmt.Errorf("move veth %s into pid %d netns: %w", peerName, pid, err)
	}
	if err := configureContainerNetNS(targetNS, peerName, containerIPNet, m.ipam.Gateway()); err != nil {
		return "", nil, fmt.Errorf("configure container %s netns (pid %d): %w", containerID, pid, err)
	}
	if err := ctx.Err(); err != nil {
		return "", nil, err
	}

	// 步骤 5：分配宿主机端口并启动纯 Go TCP 转发代理。
	if len(normalizedPorts) > 0 {
		assigned, proxies, err = m.setupPortProxies(ctx, containerID, containerIPStr, normalizedPorts)
		if err != nil {
			return "", nil, err
		}
		allocatedPorts = true
	}

	if err := ctx.Err(); err != nil {
		return "", nil, err
	}

	m.mu.Lock()
	delete(m.pending, containerID)
	m.containers[containerID] = &containerNetState{
		hostVeth: hostName,
		ip:       containerIPStr,
		proxies:  proxies,
	}
	m.mu.Unlock()

	return containerIPStr, assigned, nil
}

// Teardown 幂等关闭容器对应的端口代理、删除宿主机端 veth 并释放端口与 IP 租约。
func (m *NetworkManager) Teardown(containerID string) error {
	if err := validateContainerID(containerID); err != nil {
		return err
	}

	m.mu.Lock()
	state := m.containers[containerID]
	delete(m.containers, containerID)
	m.mu.Unlock()

	var errs []error
	if state != nil {
		// 在锁外关闭代理，避免某容器排空活跃连接阻塞其他容器的网络操作。
		for i := len(state.proxies) - 1; i >= 0; i-- {
			if err := state.proxies[i].Close(); err != nil {
				errs = append(errs, fmt.Errorf("close tcp proxy for %s: %w", containerID, err))
			}
		}
	}

	hostName := ""
	if state != nil && state.hostVeth != "" {
		hostName = state.hostVeth
	} else {
		hostName, _ = vethPairNames(containerID)
	}
	if err := deleteLinkIfExists(hostName); err != nil {
		errs = append(errs, fmt.Errorf("delete host veth %s for %s: %w", hostName, containerID, err))
	}

	m.portAlloc.Release(containerID)
	m.ipam.Release(containerID)
	return errors.Join(errs...)
}

func (m *NetworkManager) ensureBridge() (netlink.Link, error) {
	m.bridgeMu.Lock()
	defer m.bridgeMu.Unlock()

	link, err := netlink.LinkByName(m.bridgeName)
	if err != nil {
		if !isLinkNotFound(err) {
			return nil, fmt.Errorf("lookup bridge %s: %w", m.bridgeName, err)
		}
		br := &netlink.Bridge{
			LinkAttrs: netlink.LinkAttrs{Name: m.bridgeName},
		}
		if addErr := netlink.LinkAdd(br); addErr != nil && !errors.Is(addErr, syscall.EEXIST) {
			return nil, fmt.Errorf("create bridge %s: %w", m.bridgeName, addErr)
		}
		link, err = netlink.LinkByName(m.bridgeName)
		if err != nil {
			return nil, fmt.Errorf("lookup newly created bridge %s: %w", m.bridgeName, err)
		}
	}

	if _, ok := link.(*netlink.Bridge); !ok {
		return nil, fmt.Errorf("existing interface %s is %T, expected *netlink.Bridge", m.bridgeName, link)
	}

	gwIPNet := &net.IPNet{
		IP:   m.ipam.Gateway(),
		Mask: m.ipam.Mask(),
	}
	addrs, err := netlink.AddrList(link, netlink.FAMILY_V4)
	if err != nil {
		return nil, fmt.Errorf("list IPv4 addresses on bridge %s: %w", m.bridgeName, err)
	}
	hasGateway := false
	for _, a := range addrs {
		if a.IPNet != nil && a.IPNet.IP.Equal(gwIPNet.IP) {
			onesA, _ := a.IPNet.Mask.Size()
			onesGW, _ := gwIPNet.Mask.Size()
			if onesA == onesGW {
				hasGateway = true
				break
			}
		}
	}
	if !hasGateway {
		if err := netlink.AddrAdd(link, &netlink.Addr{IPNet: gwIPNet}); err != nil && !errors.Is(err, syscall.EEXIST) {
			return nil, fmt.Errorf("assign gateway %s to bridge %s: %w", gwIPNet.String(), m.bridgeName, err)
		}
	}

	if err := netlink.LinkSetUp(link); err != nil {
		return nil, fmt.Errorf("set bridge %s up: %w", m.bridgeName, err)
	}
	return link, nil
}

// configureContainerNetNS 切换当前 OS 线程到目标容器网络命名空间完成 lo/eth0/路由配置。
// 必须配合 runtime.LockOSThread 使用，否则 Go 调度器可能在 netns.Set 期间把协程迁移到其他线程，
// 或将停留在容器 netns 的污染线程分配给其他无关协程。
// 若恢复原命名空间失败，刻意不调用 UnlockOSThread，使 Go 运行时在协程退出后直接销毁该受污染 OS 线程。
func configureContainerNetNS(targetNS netns.NsHandle, peerName string, ipNet *net.IPNet, gateway net.IP) (retErr error) {
	runtime.LockOSThread()
	restoreOK := false
	defer func() {
		if restoreOK {
			runtime.UnlockOSThread()
		}
	}()

	origNS, err := netns.Get()
	if err != nil {
		restoreOK = true
		return fmt.Errorf("get current host netns: %w", err)
	}
	defer func() { _ = origNS.Close() }()

	if err := netns.Set(targetNS); err != nil {
		restoreOK = true
		return fmt.Errorf("enter container netns: %w", err)
	}
	defer func() {
		if setErr := netns.Set(origNS); setErr != nil {
			log.Printf("[ERROR] failed to restore host netns; leaving OS thread locked for termination: %v", setErr)
			if retErr == nil {
				retErr = fmt.Errorf("restore host netns: %w", setErr)
			}
			return
		}
		restoreOK = true
	}()

	loLink, err := netlink.LinkByName("lo")
	if err != nil {
		return fmt.Errorf("lookup loopback lo: %w", err)
	}
	if err := netlink.LinkSetUp(loLink); err != nil {
		return fmt.Errorf("set loopback lo up: %w", err)
	}

	peerLink, err := netlink.LinkByName(peerName)
	if err != nil {
		return fmt.Errorf("lookup moved peer %s: %w", peerName, err)
	}
	if err := netlink.LinkSetName(peerLink, containerIfName); err != nil {
		return fmt.Errorf("rename %s to %s: %w", peerName, containerIfName, err)
	}

	// 重命名后重新查询以获取最新的 LinkAttrs 与索引。
	eth0, err := netlink.LinkByName(containerIfName)
	if err != nil {
		return fmt.Errorf("lookup renamed interface %s: %w", containerIfName, err)
	}
	if err := netlink.AddrAdd(eth0, &netlink.Addr{IPNet: ipNet}); err != nil {
		return fmt.Errorf("assign %s to %s: %w", ipNet.String(), containerIfName, err)
	}
	if err := netlink.LinkSetUp(eth0); err != nil {
		return fmt.Errorf("set %s up: %w", containerIfName, err)
	}

	defaultDst := &net.IPNet{IP: net.IPv4zero, Mask: net.CIDRMask(0, 32)}
	route := &netlink.Route{
		LinkIndex: eth0.Attrs().Index,
		Dst:       defaultDst,
		Gw:        gateway,
	}
	if err := netlink.RouteAdd(route); err != nil && !errors.Is(err, syscall.EEXIST) {
		return fmt.Errorf("add default route via %s on %s: %w", gateway.String(), containerIfName, err)
	}
	return nil
}

// setupPortProxies 分配端口并启动 TCP 代理；若动态端口（HostPort == 0）在探测与真正 listen 之间
// 被宿主机其他进程抢占（EADDRINUSE），则自动释放并有限次重试，降低 TOCTOU 竞争失败率。
func (m *NetworkManager) setupPortProxies(ctx context.Context, containerID, containerIP string, ports []domain.PortMapping) ([]domain.PortMapping, []*tcpProxy, error) {
	for attempt := 0; attempt < maxProxyBindRetries; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}

		assigned, err := m.portAlloc.Allocate(containerID, ports)
		if err != nil {
			return nil, nil, fmt.Errorf("allocate host ports for %s: %w", containerID, err)
		}

		proxies := make([]*tcpProxy, 0, len(assigned))
		retryDynamic := false
		var bindErr error

		for i, pm := range assigned {
			listenAddr := net.JoinHostPort(m.listenHost, strconv.Itoa(int(pm.HostPort)))
			targetAddr := net.JoinHostPort(containerIP, strconv.Itoa(int(pm.ContainerPort)))
			proxy, err := newTCPProxy(listenAddr, targetAddr)
			if err != nil {
				bindErr = fmt.Errorf("listen tcp proxy %s -> %s: %w", listenAddr, targetAddr, err)
				// 仅当冲突端口属于动态分配请求且未达重试上限时重试，避免静态端口冲突做无效循环。
				if ports[i].HostPort == 0 && errors.Is(err, syscall.EADDRINUSE) && attempt+1 < maxProxyBindRetries {
					retryDynamic = true
				}
				break
			}
			proxies = append(proxies, proxy)
		}

		if bindErr == nil {
			return assigned, proxies, nil
		}
		for i := len(proxies) - 1; i >= 0; i-- {
			_ = proxies[i].Close()
		}
		m.portAlloc.Release(containerID)
		if !retryDynamic {
			return nil, nil, bindErr
		}
	}
	return nil, nil, fmt.Errorf("exhausted %d retries binding dynamic port proxies for %s", maxProxyBindRetries, containerID)
}

func validateAndNormalizePorts(ports []domain.PortMapping) ([]domain.PortMapping, error) {
	if len(ports) == 0 {
		return nil, nil
	}
	out := make([]domain.PortMapping, len(ports))
	for i, raw := range ports {
		pm := raw.Normalized()
		// 当前纯 Go 用户态代理仅实现 TCP 转发，显式拒绝 UDP 等其他协议，避免静默丢弃映射造成假象。
		if pm.Protocol != "tcp" {
			return nil, fmt.Errorf("unsupported port proxy protocol %q (only tcp is supported)", pm.Protocol)
		}
		if pm.ContainerPort <= 0 || pm.ContainerPort > 65535 {
			return nil, fmt.Errorf("invalid container port %d", pm.ContainerPort)
		}
		if pm.HostPort < 0 || pm.HostPort > 65535 {
			return nil, fmt.Errorf("invalid host port %d", pm.HostPort)
		}
		out[i] = pm
	}
	return out, nil
}

func validateInterfaceName(name string) error {
	if strings.TrimSpace(name) == "" {
		return fmt.Errorf("interface name must not be empty")
	}
	if len(name) > linuxIfNameMaxLen {
		return fmt.Errorf("interface name %q exceeds Linux IFNAMSIZ limit (%d bytes)", name, linuxIfNameMaxLen)
	}
	if strings.ContainsAny(name, " \t\r\n/\\\x00") {
		return fmt.Errorf("interface name %q contains forbidden characters", name)
	}
	return nil
}

func deleteLinkIfExists(name string) error {
	link, err := netlink.LinkByName(name)
	if err != nil {
		if isLinkNotFound(err) {
			return nil
		}
		return err
	}
	if err := netlink.LinkDel(link); err != nil && !isLinkNotFound(err) {
		return err
	}
	return nil
}

func isLinkNotFound(err error) bool {
	if err == nil {
		return false
	}
	var notFound netlink.LinkNotFoundError
	return errors.As(err, &notFound) || errors.Is(err, syscall.ENODEV)
}
