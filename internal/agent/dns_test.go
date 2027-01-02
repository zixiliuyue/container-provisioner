package agent_test

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/agent"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"golang.org/x/net/dns/dnsmessage"
)

func buildDNSQuery(t *testing.T, id uint16, name string, qtype dnsmessage.Type) []byte {
	t.Helper()
	b := dnsmessage.NewBuilder(nil, dnsmessage.Header{
		ID:               id,
		RecursionDesired: true,
	})
	if err := b.StartQuestions(); err != nil {
		t.Fatalf("StartQuestions: %v", err)
	}
	if err := b.Question(dnsmessage.Question{
		Name:  dnsmessage.MustNewName(name),
		Type:  qtype,
		Class: dnsmessage.ClassINET,
	}); err != nil {
		t.Fatalf("Question(%s): %v", name, err)
	}
	wire, err := b.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}
	return wire
}

func queryDNSUDP(t *testing.T, addr, name string, qtype dnsmessage.Type) dnsmessage.Message {
	t.Helper()
	conn, err := net.DialTimeout("udp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial udp %s: %v", addr, err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))

	raw := buildDNSQuery(t, 0x1234, name, qtype)
	if _, err := conn.Write(raw); err != nil {
		t.Fatalf("write udp query: %v", err)
	}
	buf := make([]byte, 4096)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatalf("read udp response: %v", err)
	}
	var msg dnsmessage.Message
	if err := msg.Unpack(buf[:n]); err != nil {
		t.Fatalf("unpack dns response: %v", err)
	}
	return msg
}

func queryDNSTCP(t *testing.T, addr, name string, qtype dnsmessage.Type) dnsmessage.Message {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial tcp %s: %v", addr, err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))

	raw := buildDNSQuery(t, 0x5678, name, qtype)
	var lenBuf [2]byte
	binary.BigEndian.PutUint16(lenBuf[:], uint16(len(raw)))
	if _, err := conn.Write(lenBuf[:]); err != nil {
		t.Fatalf("write tcp len: %v", err)
	}
	if _, err := conn.Write(raw); err != nil {
		t.Fatalf("write tcp query: %v", err)
	}
	if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
		t.Fatalf("read tcp resp len: %v", err)
	}
	resp := make([]byte, binary.BigEndian.Uint16(lenBuf[:]))
	if _, err := io.ReadFull(conn, resp); err != nil {
		t.Fatalf("read tcp resp: %v", err)
	}
	var msg dnsmessage.Message
	if err := msg.Unpack(resp); err != nil {
		t.Fatalf("unpack tcp dns response: %v", err)
	}
	return msg
}

func extractARecords(msg dnsmessage.Message) []string {
	var ips []string
	for _, ans := range msg.Answers {
		if res, ok := ans.Body.(*dnsmessage.AResource); ok {
			ips = append(ips, net.IP(res.A[:]).String())
		}
	}
	return ips
}

func startMockUpstreamDNS(t *testing.T, answers map[string][4]byte) (string, *atomic.Int64, func()) {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock upstream udp: %v", err)
	}
	var hits atomic.Int64
	done := make(chan struct{})
	go func() {
		defer close(done)
		buf := make([]byte, 4096)
		for {
			n, addr, readErr := pc.ReadFrom(buf)
			if readErr != nil {
				return
			}
			hits.Add(1)
			var req dnsmessage.Message
			if err := req.Unpack(buf[:n]); err != nil || len(req.Questions) == 0 {
				continue
			}
			q := req.Questions[0]
			b := dnsmessage.NewBuilder(nil, dnsmessage.Header{
				ID:                 req.Header.ID,
				Response:           true,
				RecursionDesired:   req.Header.RecursionDesired,
				RecursionAvailable: true,
			})
			_ = b.StartQuestions()
			_ = b.Question(q)
			_ = b.StartAnswers()
			if ip4, ok := answers[q.Name.String()]; ok && q.Type == dnsmessage.TypeA {
				_ = b.AResource(dnsmessage.ResourceHeader{
					Name:  q.Name,
					Type:  dnsmessage.TypeA,
					Class: dnsmessage.ClassINET,
					TTL:   60,
				}, dnsmessage.AResource{A: ip4})
			}
			if wire, err := b.Finish(); err == nil {
				_, _ = pc.WriteTo(wire, addr)
			}
		}
	}()
	return pc.LocalAddr().String(), &hits, func() {
		_ = pc.Close()
		<-done
	}
}

func TestDNSServerResolutionSemantics(t *testing.T) {
	upstreamAddr, upstreamHits, stopUpstream := startMockUpstreamDNS(t, map[string][4]byte{
		"example.com.": {93, 184, 216, 34},
	})
	defer stopUpstream()

	srv, err := agent.NewDNSServer(agent.DNSConfig{
		Enabled:         true,
		ListenAddr:      "127.0.0.1:0",
		UpstreamServers: []string{upstreamAddr},
	})
	if err != nil {
		t.Fatalf("NewDNSServer failed: %v", err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("DNSServer.Start failed: %v", err)
	}
	defer func() {
		if stopErr := srv.Stop(); stopErr != nil {
			t.Errorf("DNSServer.Stop failed: %v", stopErr)
		}
	}()

	srv.UpdateSnapshot(1, []apiv1.ServiceEndpointsSnapshot{
		{
			Service: domain.ServiceRecord{
				ID:        "svc-web",
				Namespace: "default",
				Name:      "web",
				ClusterIP: "10.96.0.10",
				Ports: []domain.ServicePort{
					{Name: "http", Protocol: "tcp", Port: 80, TargetPort: 8080},
					{Name: "metrics", Protocol: "udp", Port: 9100, TargetPort: 9100},
				},
			},
			ReadyAddresses: []domain.EndpointAddress{
				{ContainerID: "c1", NodeID: "n1", PodIP: "10.88.0.2"},
			},
		},
		{
			Service: domain.ServiceRecord{
				ID:        "svc-headless",
				Namespace: "team-a",
				Name:      "db",
				ClusterIP: domain.ClusterIPNone,
				Ports: []domain.ServicePort{
					{Name: "pg", Protocol: "tcp", Port: 5432, TargetPort: 5432},
				},
			},
			ReadyAddresses: []domain.EndpointAddress{
				{ContainerID: "p1", NodeID: "n1", PodIP: "10.88.0.10"},
				{ContainerID: "p2", NodeID: "n2", PodIP: "10.88.0.11"},
				{ContainerID: "p3", NodeID: "n2", PodIP: "10.88.0.11"}, // 重复 PodIP 必须去重
				{ContainerID: "p4", NodeID: "n2", PodIP: "not-an-ip"},  // 非法 IP 必须跳过
			},
		},
		{
			Service: domain.ServiceRecord{
				ID:        "svc-headless-empty",
				Namespace: "team-a",
				Name:      "empty-db",
				ClusterIP: domain.ClusterIPNone,
				Ports: []domain.ServicePort{
					{Name: "pg", Protocol: "tcp", Port: 5432, TargetPort: 5432},
				},
			},
		},
	})

	// 1. 普通 Service A 记录（含大小写混排与末尾点），同时验证 UDP 与 TCP。
	msgUDP := queryDNSUDP(t, srv.Addr(), "WEB.DEFAULT.SVC.CLUSTER.LOCAL.", dnsmessage.TypeA)
	if msgUDP.Header.RCode != dnsmessage.RCodeSuccess {
		t.Fatalf("expected NOERROR for web A query, got %v", msgUDP.Header.RCode)
	}
	if got := extractARecords(msgUDP); !reflect.DeepEqual(got, []string{"10.96.0.10"}) {
		t.Fatalf("unexpected web UDP A records: %v", got)
	}
	msgTCP := queryDNSTCP(t, srv.Addr(), "web.default.svc.cluster.local.", dnsmessage.TypeA)
	if got := extractARecords(msgTCP); !reflect.DeepEqual(got, []string{"10.96.0.10"}) {
		t.Fatalf("unexpected web TCP A records: %v", got)
	}

	// 2. Headless Service 返回全部去重有效 IPv4 且连续查询发生轮转。
	h1 := extractARecords(queryDNSUDP(t, srv.Addr(), "db.team-a.svc.cluster.local.", dnsmessage.TypeA))
	h2 := extractARecords(queryDNSUDP(t, srv.Addr(), "db.team-a.svc.cluster.local.", dnsmessage.TypeA))
	if !reflect.DeepEqual(h1, []string{"10.88.0.10", "10.88.0.11"}) {
		t.Fatalf("unexpected headless A #1: %v", h1)
	}
	if !reflect.DeepEqual(h2, []string{"10.88.0.11", "10.88.0.10"}) {
		t.Fatalf("expected rotated headless A #2, got: %v", h2)
	}

	// 3. Headless Service 0 就绪后端返回 NOERROR 空答案（非 NXDOMAIN）。
	emptyMsg := queryDNSUDP(t, srv.Addr(), "empty-db.team-a.svc.cluster.local.", dnsmessage.TypeA)
	if emptyMsg.Header.RCode != dnsmessage.RCodeSuccess || len(emptyMsg.Answers) != 0 {
		t.Fatalf("expected NOERROR empty answer for headless with 0 ready pods, got rcode=%v answers=%d",
			emptyMsg.Header.RCode, len(emptyMsg.Answers))
	}

	// 4. SRV 记录支持 RFC 2782 精确匹配与服务名全端口查询。
	srvExact := queryDNSUDP(t, srv.Addr(), "_http._tcp.web.default.svc.cluster.local.", dnsmessage.TypeSRV)
	if srvExact.Header.RCode != dnsmessage.RCodeSuccess || len(srvExact.Answers) != 1 {
		t.Fatalf("expected 1 SRV answer for _http._tcp.web, got rcode=%v len=%d", srvExact.Header.RCode, len(srvExact.Answers))
	}
	res, ok := srvExact.Answers[0].Body.(*dnsmessage.SRVResource)
	if !ok || res.Port != 80 || res.Target.String() != "web.default.svc.cluster.local." {
		t.Fatalf("unexpected exact SRV body: %+v", srvExact.Answers[0].Body)
	}

	srvAll := queryDNSUDP(t, srv.Addr(), "web.default.svc.cluster.local.", dnsmessage.TypeSRV)
	if srvAll.Header.RCode != dnsmessage.RCodeSuccess || len(srvAll.Answers) != 2 {
		t.Fatalf("expected 2 SRV answers for web service, got rcode=%v len=%d", srvAll.Header.RCode, len(srvAll.Answers))
	}

	srvMissingPort := queryDNSUDP(t, srv.Addr(), "_nope._tcp.web.default.svc.cluster.local.", dnsmessage.TypeSRV)
	if srvMissingPort.Header.RCode != dnsmessage.RCodeNameError {
		t.Fatalf("expected NXDOMAIN for unknown SRV port, got %v", srvMissingPort.Header.RCode)
	}

	// 5. AAAA 等未支持类型返回 NOERROR 空 NODATA，避免客户端沿 search 域反复重试风暴。
	aaaa := queryDNSUDP(t, srv.Addr(), "web.default.svc.cluster.local.", dnsmessage.TypeAAAA)
	if aaaa.Header.RCode != dnsmessage.RCodeSuccess || len(aaaa.Answers) != 0 {
		t.Fatalf("expected NOERROR empty NODATA for AAAA, got rcode=%v len=%d", aaaa.Header.RCode, len(aaaa.Answers))
	}

	// 6. 集群域名内未知服务必须立即返回 NXDOMAIN 且绝不访问上游 DNS。
	nx := queryDNSUDP(t, srv.Addr(), "ghost.default.svc.cluster.local.", dnsmessage.TypeA)
	if nx.Header.RCode != dnsmessage.RCodeNameError {
		t.Fatalf("expected NXDOMAIN for unknown cluster svc, got %v", nx.Header.RCode)
	}
	if upstreamHits.Load() != 0 {
		t.Fatalf("unknown .cluster.local query must not hit upstream, got %d hits", upstreamHits.Load())
	}

	// 7. 非集群域名转发到本地 mock 上游 UDP DNS。
	ext := queryDNSUDP(t, srv.Addr(), "example.com.", dnsmessage.TypeA)
	if ext.Header.RCode != dnsmessage.RCodeSuccess {
		t.Fatalf("expected NOERROR for forwarded external domain, got %v", ext.Header.RCode)
	}
	if got := extractARecords(ext); !reflect.DeepEqual(got, []string{"93.184.216.34"}) {
		t.Fatalf("unexpected external A records: %v", got)
	}
	if upstreamHits.Load() != 1 {
		t.Fatalf("expected 1 upstream hit, got %d", upstreamHits.Load())
	}
}

func TestDNSServerNoUpstreamReturnsNXDOMAIN(t *testing.T) {
	srv, err := agent.NewDNSServer(agent.DNSConfig{
		Enabled:    true,
		ListenAddr: "127.0.0.1:0",
	})
	if err != nil {
		t.Fatalf("NewDNSServer failed: %v", err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer srv.Stop()

	msg := queryDNSUDP(t, srv.Addr(), "external.invalid.", dnsmessage.TypeA)
	if msg.Header.RCode != dnsmessage.RCodeNameError {
		t.Fatalf("expected NXDOMAIN when no upstream configured, got %v", msg.Header.RCode)
	}
}

func TestDNSServerConcurrentUpdateAndQueries(t *testing.T) {
	srv, err := agent.NewDNSServer(agent.DNSConfig{
		Enabled:    true,
		ListenAddr: "127.0.0.1:0",
	})
	if err != nil {
		t.Fatalf("NewDNSServer failed: %v", err)
	}
	if err := srv.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer srv.Stop()

	var wg sync.WaitGroup
	stop := make(chan struct{})

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := uint64(1); ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			ip := "10.96.0.10"
			if i%2 == 0 {
				ip = "10.96.0.11"
			}
			srv.UpdateSnapshot(i, []apiv1.ServiceEndpointsSnapshot{
				{
					Service: domain.ServiceRecord{
						ID:        "svc-api",
						Namespace: "default",
						Name:      "api",
						ClusterIP: ip,
						Ports:     []domain.ServicePort{{Name: "http", Protocol: "tcp", Port: 80, TargetPort: 80}},
					},
				},
			})
		}
	}()

	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 40; i++ {
				msg := queryDNSUDP(t, srv.Addr(), "api.default.svc.cluster.local.", dnsmessage.TypeA)
				if msg.Header.RCode != dnsmessage.RCodeSuccess && msg.Header.RCode != dnsmessage.RCodeNameError {
					t.Errorf("unexpected rcode: %v", msg.Header.RCode)
				}
			}
		}()
	}

	time.Sleep(100 * time.Millisecond)
	close(stop)
	wg.Wait()
}
