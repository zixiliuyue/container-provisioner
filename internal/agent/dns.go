package agent

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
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
	"golang.org/x/net/dns/dnsmessage"
)

const (
	defaultDNSRecordTTL      = 30
	defaultDNSFwdTimeout     = 2 * time.Second
	defaultDNSTCPTimeout     = 5 * time.Second
	maxDNSUDPRequestBytes    = 4096
	standardDNSUDPMaxBytes   = 512
	ednsDNSUDPMaxBytes       = 4096
	maxEphemeralBindAttempts = 16
)

// DNSConfig 定义节点本地纯 Go 集群 DNS 服务参数。
type DNSConfig struct {
	Enabled         bool
	ListenAddr      string
	UpstreamServers []string
	ClusterDomain   string
}

type dnsServiceEntry struct {
	svc          domain.ServiceRecord
	headless     bool
	clusterIP    [4]byte
	hasClusterIP bool
	podIPs       [][4]byte
	// hostIPs 与 srvHosts 仅对 Headless Service 维护：
	// hostIPs 按小写归一化主机名保存去重且升序的 IPv4 列表，供 4 标签 <pod>.<svc>.<ns>.svc.<domain> 查询；
	// srvHosts 保存存在有效 IPv4 且可编码为单标签 DNS 名称的唯一主机名升序列表，供 SRV 目标与附加 A 记录使用。
	hostIPs  map[string][][4]byte
	srvHosts []string
	rr       atomic.Uint64
}

type dnsTable struct {
	rev     uint64
	entries map[string]*dnsServiceEntry
}

// DNSServer 基于 golang.org/x/net/dns/dnsmessage 同时提供 UDP 与 TCP 集群服务发现解析。
// 解析表采用 atomic.Pointer 不可变快照替换，使高并发 DNS 查询与心跳快照同步完全无锁并行。
type DNSServer struct {
	cfg           DNSConfig
	clusterDomain string
	table         atomic.Pointer[dnsTable]

	mu        sync.Mutex
	started   bool
	boundAddr string
	udpConn   net.PacketConn
	tcpLis    net.Listener
	tcpConns  map[net.Conn]struct{}
	fwdCtx    context.Context
	fwdCancel context.CancelFunc
	wg        sync.WaitGroup
}

// NewDNSServer 校验并归一化 DNS 配置（默认根域 cluster.local，并为裸上游 IP 补全 :53 端口）。
func NewDNSServer(cfg DNSConfig) (*DNSServer, error) {
	listenAddr := strings.TrimSpace(cfg.ListenAddr)
	if listenAddr == "" {
		return nil, errors.New("dns listen_addr must not be empty")
	}
	if _, _, err := net.SplitHostPort(listenAddr); err != nil {
		return nil, fmt.Errorf("invalid dns listen_addr %q: %w", cfg.ListenAddr, err)
	}

	clusterDomain, err := validateAndNormalizeClusterDomain(cfg.ClusterDomain)
	if err != nil {
		return nil, err
	}

	upstreams := make([]string, 0, len(cfg.UpstreamServers))
	for _, raw := range cfg.UpstreamServers {
		u := strings.TrimSpace(raw)
		if u == "" {
			continue
		}
		host, portStr, err := net.SplitHostPort(u)
		if err != nil {
			if net.ParseIP(u) == nil {
				return nil, fmt.Errorf("invalid dns upstream server %q", raw)
			}
			u = net.JoinHostPort(u, "53")
		} else {
			// 严格校验上游主机与十进制端口 [1, 65535]，拦截 :0、:99999、:abc、:+53、空 host 或含空白/控制字符地址。
			if !isValidDNSUpstreamHost(host) {
				return nil, fmt.Errorf("invalid dns upstream host in %q", raw)
			}
			port, convErr := strconv.Atoi(portStr)
			if convErr != nil || !isDecimalDigits(portStr) || port < 1 || port > 65535 {
				return nil, fmt.Errorf("invalid dns upstream port in %q (must be decimal [1, 65535])", raw)
			}
			u = net.JoinHostPort(host, portStr)
		}
		upstreams = append(upstreams, u)
	}

	cfg.ListenAddr = listenAddr
	cfg.ClusterDomain = clusterDomain
	cfg.UpstreamServers = upstreams

	s := &DNSServer{
		cfg:           cfg,
		clusterDomain: clusterDomain,
		tcpConns:      make(map[net.Conn]struct{}),
	}
	s.table.Store(&dnsTable{entries: make(map[string]*dnsServiceEntry)})
	return s, nil
}

// Start 绑定 UDP 与 TCP 监听器并启动服务循环。
// 使用 :0 动态端口时先绑定 UDP，再将 TCP 绑定到同一实际地址，确保双协议对外暴露一致的 Addr()。
// 注意：ctx 仅用于启动前取消校验；服务生命周期由 Stop() 显式控制，确保 Agent 退出时先停容器再停 DNS。
func (s *DNSServer) Start(ctx context.Context) error {
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started {
		return nil
	}

	_, reqPort, _ := net.SplitHostPort(s.cfg.ListenAddr)
	attempts := 1
	if reqPort == "0" {
		// Linux 内核的 UDP 与 TCP 临时端口池相互独立；传入 :0 时若 UDP 分配的端口恰好被并发 TCP 占用（或处于 TIME_WAIT），
		// 重试双协议配对绑定最多 16 次，避免高并发测试或动态端口启动偶发 EADDRINUSE。
		attempts = maxEphemeralBindAttempts
	}

	var (
		udpConn net.PacketConn
		tcpLis  net.Listener
		bound   string
	)
	for i := 0; i < attempts; i++ {
		var err error
		udpConn, err = net.ListenPacket("udp", s.cfg.ListenAddr)
		if err != nil {
			return fmt.Errorf("dns listen udp %s: %w", s.cfg.ListenAddr, err)
		}
		bound = udpConn.LocalAddr().String()
		tcpLis, err = net.Listen("tcp", bound)
		if err == nil {
			break
		}
		_ = udpConn.Close()
		udpConn = nil
		if i+1 < attempts && errors.Is(err, syscall.EADDRINUSE) {
			continue
		}
		return fmt.Errorf("dns listen tcp %s: %w", bound, err)
	}

	s.fwdCtx, s.fwdCancel = context.WithCancel(context.Background())
	s.udpConn = udpConn
	s.tcpLis = tcpLis
	s.boundAddr = bound
	s.started = true

	s.wg.Add(2)
	go s.serveUDP(udpConn)
	go s.serveTCP(tcpLis)
	return nil
}

// Stop 幂等关闭 UDP/TCP 监听器、取消在途上游转发、断开活跃 TCP 会话并等待全部协程退出。
func (s *DNSServer) Stop() error {
	s.mu.Lock()
	if !s.started {
		s.mu.Unlock()
		return nil
	}
	s.started = false
	udpConn := s.udpConn
	tcpLis := s.tcpLis
	fwdCancel := s.fwdCancel
	s.udpConn = nil
	s.tcpLis = nil
	s.fwdCancel = nil
	conns := make([]net.Conn, 0, len(s.tcpConns))
	for c := range s.tcpConns {
		conns = append(conns, c)
	}
	s.tcpConns = make(map[net.Conn]struct{})
	s.mu.Unlock()

	if fwdCancel != nil {
		fwdCancel()
	}
	var errs []error
	if udpConn != nil {
		if err := udpConn.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			errs = append(errs, err)
		}
	}
	if tcpLis != nil {
		if err := tcpLis.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			errs = append(errs, err)
		}
	}
	for _, c := range conns {
		_ = c.Close()
	}
	s.wg.Wait()
	return errors.Join(errs...)
}

// Addr 线程安全地返回当前实际绑定的 IP:Port（未启动时返回空字符串）。
func (s *DNSServer) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.boundAddr
}

// UpdateSnapshot 原子替换本地服务 DNS 解析表（<svc>.<ns>.svc.<clusterDomain>）。
// 会深拷贝 ServiceRecord 端口并去重排序就绪 IPv4 列表，避免受调用方后续切片修改影响。
func (s *DNSServer) UpdateSnapshot(rev uint64, services []apiv1.ServiceEndpointsSnapshot) {
	entries := make(map[string]*dnsServiceEntry, len(services))
	for _, snap := range services {
		svc := domain.NormalizeServiceRecord(snap.Service)
		if svc.Deleting || svc.Name == "" {
			continue
		}
		key := strings.ToLower(svc.Name) + "." + strings.ToLower(svc.Namespace)
		entry := &dnsServiceEntry{
			svc:      svc,
			headless: svc.ClusterIP == domain.ClusterIPNone,
		}
		if !entry.headless && svc.ClusterIP != "" {
			if ip4 := net.ParseIP(svc.ClusterIP).To4(); ip4 != nil {
				copy(entry.clusterIP[:], ip4)
				entry.hasClusterIP = true
			}
		}
		if len(snap.ReadyAddresses) > 0 {
			seen := make(map[[4]byte]struct{}, len(snap.ReadyAddresses))
			podIPs := make([][4]byte, 0, len(snap.ReadyAddresses))
			var (
				hostIPMap  map[string][][4]byte
				hostIPSeen map[string]map[[4]byte]struct{}
			)
			for _, addr := range snap.ReadyAddresses {
				ip4 := net.ParseIP(strings.TrimSpace(addr.PodIP)).To4()
				if ip4 == nil {
					continue
				}
				var keyIP [4]byte
				copy(keyIP[:], ip4)
				if _, dup := seen[keyIP]; !dup {
					seen[keyIP] = struct{}{}
					podIPs = append(podIPs, keyIP)
				}
				// 仅 Headless Service 索引 4 标签单副本记录；同一容器多端口会产生重复 (Hostname, PodIP)，
				// 需按主机名独立去重，并跳过含点号或无法经 dnsmessage.NewName 编码的异常名称。
				if entry.headless {
					host := strings.ToLower(strings.TrimSpace(addr.Hostname))
					if host != "" && !strings.Contains(host, ".") {
						if _, err := dnsmessage.NewName(host + "." + key + ".svc." + s.clusterDomain + "."); err == nil {
							if hostIPMap == nil {
								hostIPMap = make(map[string][][4]byte)
								hostIPSeen = make(map[string]map[[4]byte]struct{})
							}
							if hostIPSeen[host] == nil {
								hostIPSeen[host] = make(map[[4]byte]struct{})
							}
							if _, dup := hostIPSeen[host][keyIP]; !dup {
								hostIPSeen[host][keyIP] = struct{}{}
								hostIPMap[host] = append(hostIPMap[host], keyIP)
							}
						}
					}
				}
			}
			// 对 Headless 就绪 IP 排序后再按原子轮询游标旋转，确保相同快照下顺序确定且负载均衡。
			sort.Slice(podIPs, func(i, j int) bool {
				return bytes.Compare(podIPs[i][:], podIPs[j][:]) < 0
			})
			entry.podIPs = podIPs
			if len(hostIPMap) > 0 {
				srvHosts := make([]string, 0, len(hostIPMap))
				for host, ips := range hostIPMap {
					sort.Slice(ips, func(i, j int) bool {
						return bytes.Compare(ips[i][:], ips[j][:]) < 0
					})
					hostIPMap[host] = ips
					srvHosts = append(srvHosts, host)
				}
				sort.Strings(srvHosts)
				entry.hostIPs = hostIPMap
				entry.srvHosts = srvHosts
			}
		}
		entries[key] = entry
	}
	s.table.Store(&dnsTable{rev: rev, entries: entries})
}

func (s *DNSServer) serveUDP(pc net.PacketConn) {
	defer s.wg.Done()
	buf := make([]byte, maxDNSUDPRequestBytes)
	for {
		n, addr, err := pc.ReadFrom(buf)
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		// 复制请求字节以支持每请求独立协程处理，避免慢上游转发阻塞其他集群内低延迟查询。
		reqRaw := append([]byte(nil), buf[:n]...)
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			resp := s.handleQuery(reqRaw, false)
			if len(resp) > 0 {
				_, _ = pc.WriteTo(resp, addr)
			}
		}()
	}
}

func (s *DNSServer) serveTCP(lis net.Listener) {
	defer s.wg.Done()
	for {
		conn, err := lis.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		if !s.trackTCPConn(conn) {
			_ = conn.Close()
			return
		}
		s.wg.Add(1)
		go s.handleTCPConn(conn)
	}
}

func (s *DNSServer) handleTCPConn(conn net.Conn) {
	defer func() {
		s.untrackTCPConn(conn)
		_ = conn.Close()
		s.wg.Done()
	}()
	var lenBuf [2]byte
	for {
		_ = conn.SetDeadline(time.Now().Add(defaultDNSTCPTimeout))
		if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
			return
		}
		msgLen := int(binary.BigEndian.Uint16(lenBuf[:]))
		if msgLen == 0 {
			return
		}
		reqRaw := make([]byte, msgLen)
		if _, err := io.ReadFull(conn, reqRaw); err != nil {
			return
		}
		resp := s.handleQuery(reqRaw, true)
		if len(resp) == 0 || len(resp) > 65535 {
			return
		}
		binary.BigEndian.PutUint16(lenBuf[:], uint16(len(resp)))
		if _, err := conn.Write(lenBuf[:]); err != nil {
			return
		}
		if _, err := conn.Write(resp); err != nil {
			return
		}
	}
}

func (s *DNSServer) trackTCPConn(c net.Conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.started {
		return false
	}
	s.tcpConns[c] = struct{}{}
	return true
}

func (s *DNSServer) untrackTCPConn(c net.Conn) {
	s.mu.Lock()
	delete(s.tcpConns, c)
	s.mu.Unlock()
}

func (s *DNSServer) handleQuery(raw []byte, isTCP bool) []byte {
	var req dnsmessage.Message
	if err := req.Unpack(raw); err != nil {
		return nil
	}
	// 丢弃 QR=1 的响应报文，避免伪造响应包被反射放大。
	if req.Header.Response {
		return nil
	}
	if len(req.Questions) == 0 {
		return buildEmptyResponse(req.Header, dnsmessage.Question{}, false, false, dnsmessage.RCodeFormatError, false)
	}
	q := req.Questions[0]
	qname := normalizeDomainLabel(q.Name.String())
	maxUDPBytes := standardDNSUDPMaxBytes
	for _, add := range req.Additionals {
		if add.Header.Type == dnsmessage.TypeOPT {
			// 按 RFC 6891 §6.2.3 读取 OPT 记录 Class 字段声明的 UDP payload 上限，
			// 并夹紧在 [512, 4096] 之间，防止超过客户端接收上限触发分片丢包或异常小值破坏响应。
			advertised := int(add.Header.Class)
			if advertised < standardDNSUDPMaxBytes {
				advertised = standardDNSUDPMaxBytes
			} else if advertised > ednsDNSUDPMaxBytes {
				advertised = ednsDNSUDPMaxBytes
			}
			maxUDPBytes = advertised
			break
		}
	}

	// 集群域名内的所有查询必须由本机权威作答（命中/NODATA/NXDOMAIN），绝不泄漏到上游 DNS，
	// 防止未知服务名引发外网查询超时并消除 search 域回退放大。
	if qname == s.clusterDomain || strings.HasSuffix(qname, "."+s.clusterDomain) {
		return s.resolveClusterQuery(req.Header, q, qname, isTCP, maxUDPBytes)
	}

	// 非集群域名仅在显式配置上游时转发；无上游时立即返回 NXDOMAIN 避免阻塞。
	if len(s.cfg.UpstreamServers) == 0 {
		return buildEmptyResponse(req.Header, q, true, false, dnsmessage.RCodeNameError, false)
	}
	if resp, err := s.forwardUpstream(req.Header.ID, raw, isTCP); err == nil {
		return resp
	}
	return buildEmptyResponse(req.Header, q, true, false, dnsmessage.RCodeServerFailure, true)
}

func (s *DNSServer) resolveClusterQuery(reqHdr dnsmessage.Header, q dnsmessage.Question, qname string, isTCP bool, maxUDPBytes int) []byte {
	if q.Class != dnsmessage.ClassINET && q.Class != dnsmessage.ClassANY {
		return buildEmptyResponse(reqHdr, q, true, true, dnsmessage.RCodeNotImplemented, len(s.cfg.UpstreamServers) > 0)
	}
	if qname == s.clusterDomain {
		return buildEmptyResponse(reqHdr, q, true, true, dnsmessage.RCodeNameError, len(s.cfg.UpstreamServers) > 0)
	}
	rel := strings.TrimSuffix(qname, "."+s.clusterDomain)
	labels := strings.Split(rel, ".")

	var (
		podName     string
		svcName     string
		ns          string
		srvPortName string
		srvProto    string
	)
	switch {
	case len(labels) == 3 && labels[2] == "svc":
		svcName, ns = labels[0], labels[1]
	case len(labels) == 4 && labels[3] == "svc":
		// 4 标签 <pod-hostname>.<svc>.<ns>.svc.<clusterDomain> 仅用于 Headless 单副本 DNS 解析。
		podName, svcName, ns = labels[0], labels[1], labels[2]
		if podName == "" {
			return buildEmptyResponse(reqHdr, q, true, true, dnsmessage.RCodeNameError, len(s.cfg.UpstreamServers) > 0)
		}
	case len(labels) == 5 && labels[4] == "svc" && strings.HasPrefix(labels[0], "_") && strings.HasPrefix(labels[1], "_"):
		srvPortName = strings.TrimPrefix(labels[0], "_")
		srvProto = strings.TrimPrefix(labels[1], "_")
		svcName, ns = labels[2], labels[3]
		if srvPortName == "" || srvProto == "" {
			return buildEmptyResponse(reqHdr, q, true, true, dnsmessage.RCodeNameError, len(s.cfg.UpstreamServers) > 0)
		}
	default:
		return buildEmptyResponse(reqHdr, q, true, true, dnsmessage.RCodeNameError, len(s.cfg.UpstreamServers) > 0)
	}

	tbl := s.table.Load()
	entry, ok := tbl.entries[svcName+"."+ns]
	if !ok {
		return buildEmptyResponse(reqHdr, q, true, true, dnsmessage.RCodeNameError, len(s.cfg.UpstreamServers) > 0)
	}

	ra := len(s.cfg.UpstreamServers) > 0
	hdr := dnsmessage.Header{
		ID:                 reqHdr.ID,
		Response:           true,
		Authoritative:      true,
		RecursionDesired:   reqHdr.RecursionDesired,
		RecursionAvailable: ra,
		RCode:              dnsmessage.RCodeSuccess,
	}

	if podName != "" {
		// 对齐 Kubernetes DNS：非 Headless（ClusterIP）Service 不暴露 4 标签单副本记录，未知副本名同样返回 NXDOMAIN。
		if !entry.headless {
			return buildEmptyResponse(reqHdr, q, true, true, dnsmessage.RCodeNameError, ra)
		}
		ips := entry.hostIPs[podName]
		if len(ips) == 0 {
			return buildEmptyResponse(reqHdr, q, true, true, dnsmessage.RCodeNameError, ra)
		}
		if q.Type == dnsmessage.TypeA {
			return buildIPListAResponse(hdr, q, ips, isTCP, maxUDPBytes)
		}
		// 单副本主机名已存在时，对 SRV/AAAA 等其他记录类型返回 NOERROR 空 NODATA，避免客户端沿 search 域重试风暴。
		return buildEmptyResponse(reqHdr, q, true, true, dnsmessage.RCodeSuccess, ra)
	}

	switch q.Type {
	case dnsmessage.TypeA:
		// _port._proto.<svc>.<ns>.svc 仅用于 SRV 查询；对未知端口返回 NXDOMAIN，匹配端口返回空 NODATA。
		if srvPortName != "" {
			if len(matchSRVPorts(entry.svc.Ports, srvPortName, srvProto)) == 0 {
				return buildEmptyResponse(reqHdr, q, true, true, dnsmessage.RCodeNameError, ra)
			}
			return buildEmptyResponse(reqHdr, q, true, true, dnsmessage.RCodeSuccess, ra)
		}
		return buildAResponse(hdr, q, entry, isTCP, maxUDPBytes)

	case dnsmessage.TypeSRV:
		matched := entry.svc.Ports
		if srvPortName != "" {
			matched = matchSRVPorts(entry.svc.Ports, srvPortName, srvProto)
			if len(matched) == 0 {
				return buildEmptyResponse(reqHdr, q, true, true, dnsmessage.RCodeNameError, ra)
			}
		}
		return buildSRVResponse(hdr, q, entry, s.clusterDomain, matched, isTCP, maxUDPBytes)

	default:
		if srvPortName != "" && len(matchSRVPorts(entry.svc.Ports, srvPortName, srvProto)) == 0 {
			return buildEmptyResponse(reqHdr, q, true, true, dnsmessage.RCodeNameError, ra)
		}
		// 对 AAAA/TXT 等不支持类型返回 NOERROR + 0 Answers（NODATA），避免客户端继续沿 search 列表反复查询。
		return buildEmptyResponse(reqHdr, q, true, true, dnsmessage.RCodeSuccess, ra)
	}
}

func buildAResponse(hdr dnsmessage.Header, q dnsmessage.Question, entry *dnsServiceEntry, isTCP bool, maxUDPBytes int) []byte {
	b := dnsmessage.NewBuilder(nil, hdr)
	if err := b.StartQuestions(); err != nil {
		return nil
	}
	if err := b.Question(q); err != nil {
		return nil
	}
	if err := b.StartAnswers(); err != nil {
		return nil
	}

	if entry.headless {
		// Headless 服务无就绪后端时按标准 DNS 语义返回 NOERROR 空答案而非 NXDOMAIN。
		if n := len(entry.podIPs); n > 0 {
			start := int((entry.rr.Add(1) - 1) % uint64(n))
			for i := 0; i < n; i++ {
				ip4 := entry.podIPs[(start+i)%n]
				if err := b.AResource(dnsmessage.ResourceHeader{
					Name:  q.Name,
					Type:  dnsmessage.TypeA,
					Class: dnsmessage.ClassINET,
					TTL:   defaultDNSRecordTTL,
				}, dnsmessage.AResource{A: ip4}); err != nil {
					return nil
				}
			}
		}
	} else if entry.hasClusterIP {
		if err := b.AResource(dnsmessage.ResourceHeader{
			Name:  q.Name,
			Type:  dnsmessage.TypeA,
			Class: dnsmessage.ClassINET,
			TTL:   defaultDNSRecordTTL,
		}, dnsmessage.AResource{A: entry.clusterIP}); err != nil {
			return nil
		}
	}

	wire, err := b.Finish()
	if err != nil {
		return nil
	}
	if !isTCP && len(wire) > maxUDPBytes {
		hdr.Truncated = true
		return buildEmptyWithHeader(hdr, q)
	}
	return wire
}

// buildIPListAResponse 为确定性 IPv4 列表构造 A 记录响应（供 4 标签 Headless 单副本查询复用），
// 超出 UDP payload 上限时返回 TC=1 截断头以触发客户端 TCP 回退。
func buildIPListAResponse(hdr dnsmessage.Header, q dnsmessage.Question, ips [][4]byte, isTCP bool, maxUDPBytes int) []byte {
	b := dnsmessage.NewBuilder(nil, hdr)
	if err := b.StartQuestions(); err != nil {
		return nil
	}
	if err := b.Question(q); err != nil {
		return nil
	}
	if err := b.StartAnswers(); err != nil {
		return nil
	}
	for _, ip4 := range ips {
		if err := b.AResource(dnsmessage.ResourceHeader{
			Name:  q.Name,
			Type:  dnsmessage.TypeA,
			Class: dnsmessage.ClassINET,
			TTL:   defaultDNSRecordTTL,
		}, dnsmessage.AResource{A: ip4}); err != nil {
			return nil
		}
	}
	wire, err := b.Finish()
	if err != nil {
		return nil
	}
	if !isTCP && len(wire) > maxUDPBytes {
		hdr.Truncated = true
		return buildEmptyWithHeader(hdr, q)
	}
	return wire
}

type srvTarget struct {
	name dnsmessage.Name
	host string // 非空时对应 Headless 单副本主机名，用于附加 Additional A 记录
}

func buildSRVResponse(hdr dnsmessage.Header, q dnsmessage.Question, entry *dnsServiceEntry, clusterDomain string, ports []domain.ServicePort, isTCP bool, maxUDPBytes int) []byte {
	svcTarget := strings.ToLower(entry.svc.Name) + "." + strings.ToLower(entry.svc.Namespace) + ".svc." + clusterDomain + "."
	var targets []srvTarget
	if entry.headless && len(entry.srvHosts) > 0 {
		// Headless Service 存在合法 Hostname 时，为每个唯一就绪副本输出 4 标签 SRV 目标；
		// 逐条校验 dnsmessage.NewName 并跳过非法名称，防止异常名称引发整包 SERVFAIL。
		for _, host := range entry.srvHosts {
			targetName, err := dnsmessage.NewName(host + "." + svcTarget)
			if err != nil {
				continue
			}
			targets = append(targets, srvTarget{name: targetName, host: host})
		}
	}
	// 非 Headless Service 或没有任何合法单副本 Hostname 时回退为 3 标签服务名目标，保持历史行为兼容。
	if len(targets) == 0 {
		targetName, err := dnsmessage.NewName(svcTarget)
		if err != nil {
			hdr.RCode = dnsmessage.RCodeServerFailure
			return buildEmptyWithHeader(hdr, q)
		}
		targets = []srvTarget{{name: targetName}}
	}

	buildWire := func(includeAdditionals bool) []byte {
		b := dnsmessage.NewBuilder(nil, hdr)
		if err := b.StartQuestions(); err != nil {
			return nil
		}
		if err := b.Question(q); err != nil {
			return nil
		}
		if err := b.StartAnswers(); err != nil {
			return nil
		}
		for _, p := range ports {
			if p.Port <= 0 || p.Port > 65535 {
				continue
			}
			for _, tgt := range targets {
				if err := b.SRVResource(dnsmessage.ResourceHeader{
					Name:  q.Name,
					Type:  dnsmessage.TypeSRV,
					Class: dnsmessage.ClassINET,
					TTL:   defaultDNSRecordTTL,
				}, dnsmessage.SRVResource{
					Priority: 0,
					Weight:   100,
					Port:     uint16(p.Port),
					Target:   tgt.name,
				}); err != nil {
					return nil
				}
			}
		}
		if includeAdditionals && entry.headless && len(ports) > 0 {
			started := false
			for _, tgt := range targets {
				if tgt.host == "" {
					continue
				}
				ips := entry.hostIPs[tgt.host]
				if len(ips) == 0 {
					continue
				}
				if !started {
					if err := b.StartAdditionals(); err != nil {
						return nil
					}
					started = true
				}
				for _, ip4 := range ips {
					if err := b.AResource(dnsmessage.ResourceHeader{
						Name:  tgt.name,
						Type:  dnsmessage.TypeA,
						Class: dnsmessage.ClassINET,
						TTL:   defaultDNSRecordTTL,
					}, dnsmessage.AResource{A: ip4}); err != nil {
						return nil
					}
				}
			}
		}
		wire, err := b.Finish()
		if err != nil {
			return nil
		}
		return wire
	}

	// 优先附带 Additional A 记录（RFC 2782）；若 UDP 报文因此超限，则剥离 Additional 避免无谓触发 TC=1/TCP 回退。
	hasHeadlessTarget := entry.headless && len(targets) > 0 && targets[0].host != ""
	if hasHeadlessTarget {
		if withAdd := buildWire(true); len(withAdd) > 0 && (isTCP || len(withAdd) <= maxUDPBytes) {
			return withAdd
		}
	}
	wire := buildWire(false)
	if len(wire) == 0 {
		return nil
	}
	if !isTCP && len(wire) > maxUDPBytes {
		hdr.Truncated = true
		return buildEmptyWithHeader(hdr, q)
	}
	return wire
}

func matchSRVPorts(ports []domain.ServicePort, wantName, wantProto string) []domain.ServicePort {
	var out []domain.ServicePort
	for _, p := range ports {
		if strings.ToLower(p.Name) == wantName && strings.ToLower(p.Protocol) == wantProto {
			out = append(out, p)
		}
	}
	return out
}

func buildEmptyResponse(reqHdr dnsmessage.Header, q dnsmessage.Question, includeQuestion, authoritative bool, rcode dnsmessage.RCode, ra bool) []byte {
	hdr := dnsmessage.Header{
		ID:                 reqHdr.ID,
		Response:           true,
		Authoritative:      authoritative,
		RecursionDesired:   reqHdr.RecursionDesired,
		RecursionAvailable: ra,
		RCode:              rcode,
	}
	if !includeQuestion {
		b := dnsmessage.NewBuilder(nil, hdr)
		wire, err := b.Finish()
		if err != nil {
			return nil
		}
		return wire
	}
	return buildEmptyWithHeader(hdr, q)
}

func buildEmptyWithHeader(hdr dnsmessage.Header, q dnsmessage.Question) []byte {
	b := dnsmessage.NewBuilder(nil, hdr)
	if err := b.StartQuestions(); err != nil {
		return nil
	}
	if err := b.Question(q); err != nil {
		return nil
	}
	wire, err := b.Finish()
	if err != nil {
		return nil
	}
	return wire
}

func (s *DNSServer) forwardUpstream(reqID uint16, raw []byte, isTCP bool) ([]byte, error) {
	s.mu.Lock()
	baseCtx := s.fwdCtx
	s.mu.Unlock()
	if baseCtx == nil {
		return nil, net.ErrClosed
	}

	proto := "udp"
	if isTCP {
		proto = "tcp"
	}
	dialer := net.Dialer{Timeout: defaultDNSFwdTimeout}
	var lastErr error
	for _, upstream := range s.cfg.UpstreamServers {
		ctx, cancel := context.WithTimeout(baseCtx, defaultDNSFwdTimeout)
		conn, err := dialer.DialContext(ctx, proto, upstream)
		if err != nil {
			cancel()
			lastErr = err
			if baseCtx.Err() != nil {
				return nil, baseCtx.Err()
			}
			continue
		}
		// DialContext 返回后 ctx 取消不会打断阻塞中的 Read；绑定 AfterFunc 在 Stop()/超时取消时立即关闭 conn，
		// 确保 DNSServer.Stop() 毫秒级唤醒并回收转发协程，而非死等 defaultDNSFwdTimeout（2s）。
		stopClose := context.AfterFunc(ctx, func() {
			_ = conn.Close()
		})
		_ = conn.SetDeadline(time.Now().Add(defaultDNSFwdTimeout))
		var resp []byte
		if isTCP {
			resp, err = exchangeTCP(conn, raw, reqID)
		} else {
			resp, err = exchangeUDP(conn, raw, reqID)
		}
		stopClose()
		_ = conn.Close()
		cancel()
		if err == nil && len(resp) > 0 {
			return resp, nil
		}
		lastErr = err
		if ctx.Err() != nil {
			if baseCtx.Err() != nil {
				return nil, baseCtx.Err()
			}
			continue
		}
	}
	if lastErr == nil {
		lastErr = errors.New("no responsive upstream dns server")
	}
	log.Printf("agent dns: forward query to %v failed: %v", s.cfg.UpstreamServers, lastErr)
	return nil, lastErr
}

func exchangeUDP(conn net.Conn, raw []byte, reqID uint16) ([]byte, error) {
	if _, err := conn.Write(raw); err != nil {
		return nil, err
	}
	buf := make([]byte, maxDNSUDPRequestBytes)
	n, err := conn.Read(buf)
	if err != nil {
		return nil, err
	}
	resp := append([]byte(nil), buf[:n]...)
	if err := validateUpstreamReply(resp, reqID); err != nil {
		return nil, err
	}
	return resp, nil
}

func exchangeTCP(conn net.Conn, raw []byte, reqID uint16) ([]byte, error) {
	if len(raw) > 65535 {
		return nil, errors.New("dns tcp query exceeds 65535 bytes")
	}
	var lenBuf [2]byte
	binary.BigEndian.PutUint16(lenBuf[:], uint16(len(raw)))
	if _, err := conn.Write(lenBuf[:]); err != nil {
		return nil, err
	}
	if _, err := conn.Write(raw); err != nil {
		return nil, err
	}
	if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
		return nil, err
	}
	respLen := int(binary.BigEndian.Uint16(lenBuf[:]))
	if respLen == 0 {
		return nil, io.ErrUnexpectedEOF
	}
	resp := make([]byte, respLen)
	if _, err := io.ReadFull(conn, resp); err != nil {
		return nil, err
	}
	if err := validateUpstreamReply(resp, reqID); err != nil {
		return nil, err
	}
	return resp, nil
}

// validateUpstreamReply 校验上游响应头部合法性、QR=1 响应位与事务 ID 匹配，
// 防止畸形或伪造/串包响应被转发回客户端。
func validateUpstreamReply(reply []byte, reqID uint16) error {
	var p dnsmessage.Parser
	respHdr, err := p.Start(reply)
	if err != nil {
		return fmt.Errorf("malformed upstream dns reply: %w", err)
	}
	if !respHdr.Response {
		return errors.New("upstream dns reply missing QR response bit")
	}
	if respHdr.ID != reqID {
		return fmt.Errorf("upstream dns reply id mismatch: got %d want %d", respHdr.ID, reqID)
	}
	return nil
}

// validateAndNormalizeClusterDomain 校验集群根域名各标签均为合法小写 DNS-1123 标签（允许单个可选尾点），
// 拒绝空标签（如 "bad..domain"）、空白、控制字符、下划线与大写字母。
func validateAndNormalizeClusterDomain(raw string) (string, error) {
	if raw == "" {
		return domain.ClusterDomain, nil
	}
	trimmed := strings.TrimSuffix(raw, ".")
	if trimmed == "" {
		return "", fmt.Errorf("invalid cluster_domain %q: must not be empty", raw)
	}
	for _, label := range strings.Split(trimmed, ".") {
		if err := domain.ValidateNamespaceName(label); err != nil {
			return "", fmt.Errorf("invalid cluster_domain %q: %w", raw, err)
		}
	}
	return trimmed, nil
}

func isValidDNSUpstreamHost(host string) bool {
	if host == "" || host != strings.TrimSpace(host) {
		return false
	}
	if net.ParseIP(host) != nil {
		return true
	}
	trimmed := strings.TrimSuffix(host, ".")
	if trimmed == "" {
		return false
	}
	for _, label := range strings.Split(trimmed, ".") {
		// 主机名允许大小写 ASCII 字母，先拒绝空白/控制字符后再按 DNS-1123 标签校验。
		if err := domain.ValidateNamespaceName(strings.ToLower(label)); err != nil {
			return false
		}
	}
	return true
}

func isDecimalDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func normalizeDomainLabel(s string) string {
	return strings.Trim(strings.ToLower(strings.TrimSpace(s)), ".")
}
