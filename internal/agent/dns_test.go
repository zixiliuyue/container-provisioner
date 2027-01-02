package agent_test

import (
	"context"
	"encoding/binary"
	"fmt"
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

func queryDNSUDPWithEDNS(t *testing.T, addr, name string, qtype dnsmessage.Type, udpPayloadSize uint16) dnsmessage.Message {
	t.Helper()
	b := dnsmessage.NewBuilder(nil, dnsmessage.Header{
		ID:               0x2468,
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
		t.Fatalf("Question: %v", err)
	}
	if err := b.StartAdditionals(); err != nil {
		t.Fatalf("StartAdditionals: %v", err)
	}
	if err := b.OPTResource(dnsmessage.ResourceHeader{
		Name:  dnsmessage.MustNewName("."),
		Type:  dnsmessage.TypeOPT,
		Class: dnsmessage.Class(udpPayloadSize),
	}, dnsmessage.OPTResource{}); err != nil {
		t.Fatalf("OPTResource: %v", err)
	}
	raw, err := b.Finish()
	if err != nil {
		t.Fatalf("Finish: %v", err)
	}

	conn, err := net.DialTimeout("udp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial udp %s: %v", addr, err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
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
		t.Fatalf("unpack response: %v", err)
	}
	return msg
}

func TestDNSServerHonorsEDNS0UDPPayloadSize(t *testing.T) {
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

	// 未启用压缩时 50 条 A 记录的 wire 大小约 2400 字节（> 1232 且 < 4096），精确区分 OPT=1232 与 OPT=4096 边界。
	addrs := make([]domain.EndpointAddress, 0, 50)
	for i := 1; i <= 50; i++ {
		addrs = append(addrs, domain.EndpointAddress{
			ContainerID: fmt.Sprintf("p-%d", i),
			NodeID:      "n1",
			PodIP:       fmt.Sprintf("10.88.1.%d", i),
		})
	}
	srv.UpdateSnapshot(1, []apiv1.ServiceEndpointsSnapshot{
		{
			Service: domain.ServiceRecord{
				ID:        "svc-many",
				Namespace: "default",
				Name:      "many",
				ClusterIP: domain.ClusterIPNone,
				Ports:     []domain.ServicePort{{Name: "http", Protocol: "tcp", Port: 80, TargetPort: 80}},
			},
			ReadyAddresses: addrs,
		},
		{
			Service: domain.ServiceRecord{
				ID:        "svc-one",
				Namespace: "default",
				Name:      "one",
				ClusterIP: "10.96.0.12",
				Ports:     []domain.ServicePort{{Name: "http", Protocol: "tcp", Port: 80, TargetPort: 80}},
			},
		},
	})

	trunc := queryDNSUDPWithEDNS(t, srv.Addr(), "many.default.svc.cluster.local.", dnsmessage.TypeA, 1232)
	if !trunc.Header.Truncated || len(trunc.Answers) != 0 {
		t.Fatalf("expected TC=1 empty answer for OPT=1232, got tc=%v answers=%d", trunc.Header.Truncated, len(trunc.Answers))
	}

	fullUDP := queryDNSUDPWithEDNS(t, srv.Addr(), "many.default.svc.cluster.local.", dnsmessage.TypeA, 4096)
	if fullUDP.Header.Truncated || len(fullUDP.Answers) != 50 {
		t.Fatalf("expected full 50 answers for OPT=4096, got tc=%v answers=%d", fullUDP.Header.Truncated, len(fullUDP.Answers))
	}

	// 声明小于 512 的值必须夹紧为 512，避免正常单条 A 记录被误截断。
	small := queryDNSUDPWithEDNS(t, srv.Addr(), "one.default.svc.cluster.local.", dnsmessage.TypeA, 256)
	if small.Header.Truncated || !reflect.DeepEqual(extractARecords(small), []string{"10.96.0.12"}) {
		t.Fatalf("expected OPT=256 clamped to 512 without truncation, got tc=%v ips=%v", small.Header.Truncated, extractARecords(small))
	}
}

func TestDNSServerStopInterruptsBlockedUpstream(t *testing.T) {
	t.Run("udp", func(t *testing.T) {
		pc, err := net.ListenPacket("udp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen silent udp upstream: %v", err)
		}
		defer pc.Close()

		gotQuery := make(chan struct{}, 1)
		go func() {
			buf := make([]byte, 1024)
			if _, _, readErr := pc.ReadFrom(buf); readErr == nil {
				gotQuery <- struct{}{}
			}
		}()

		srv, err := agent.NewDNSServer(agent.DNSConfig{
			Enabled:         true,
			ListenAddr:      "127.0.0.1:0",
			UpstreamServers: []string{pc.LocalAddr().String()},
		})
		if err != nil {
			t.Fatalf("NewDNSServer failed: %v", err)
		}
		if err := srv.Start(context.Background()); err != nil {
			t.Fatalf("Start failed: %v", err)
		}

		conn, err := net.DialTimeout("udp", srv.Addr(), time.Second)
		if err != nil {
			_ = srv.Stop()
			t.Fatalf("dial dns udp: %v", err)
		}
		defer conn.Close()
		if _, err := conn.Write(buildDNSQuery(t, 0x9999, "slow.example.com.", dnsmessage.TypeA)); err != nil {
			_ = srv.Stop()
			t.Fatalf("write dns udp query: %v", err)
		}

		select {
		case <-gotQuery:
		case <-time.After(time.Second):
			_ = srv.Stop()
			t.Fatal("timed out waiting for silent udp upstream to receive query")
		}

		start := time.Now()
		if err := srv.Stop(); err != nil {
			t.Fatalf("Stop failed: %v", err)
		}
		if elapsed := time.Since(start); elapsed >= 500*time.Millisecond {
			t.Fatalf("expected Stop() to interrupt blocked udp upstream read promptly, took %s", elapsed)
		}
	})

	t.Run("tcp", func(t *testing.T) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen silent tcp upstream: %v", err)
		}
		defer lis.Close()

		gotQuery := make(chan struct{}, 1)
		hold := make(chan struct{})
		defer close(hold)
		go func() {
			conn, acceptErr := lis.Accept()
			if acceptErr != nil {
				return
			}
			defer conn.Close()
			var lenBuf [2]byte
			if _, readErr := io.ReadFull(conn, lenBuf[:]); readErr != nil {
				return
			}
			payload := make([]byte, binary.BigEndian.Uint16(lenBuf[:]))
			if _, readErr := io.ReadFull(conn, payload); readErr != nil {
				return
			}
			gotQuery <- struct{}{}
			<-hold
		}()

		srv, err := agent.NewDNSServer(agent.DNSConfig{
			Enabled:         true,
			ListenAddr:      "127.0.0.1:0",
			UpstreamServers: []string{lis.Addr().String()},
		})
		if err != nil {
			t.Fatalf("NewDNSServer failed: %v", err)
		}
		if err := srv.Start(context.Background()); err != nil {
			t.Fatalf("Start failed: %v", err)
		}

		conn, err := net.DialTimeout("tcp", srv.Addr(), time.Second)
		if err != nil {
			_ = srv.Stop()
			t.Fatalf("dial dns tcp: %v", err)
		}
		defer conn.Close()
		raw := buildDNSQuery(t, 0xaaaa, "slow-tcp.example.com.", dnsmessage.TypeA)
		var lenBuf [2]byte
		binary.BigEndian.PutUint16(lenBuf[:], uint16(len(raw)))
		if _, err := conn.Write(lenBuf[:]); err != nil {
			_ = srv.Stop()
			t.Fatalf("write tcp len: %v", err)
		}
		if _, err := conn.Write(raw); err != nil {
			_ = srv.Stop()
			t.Fatalf("write tcp query: %v", err)
		}

		select {
		case <-gotQuery:
		case <-time.After(time.Second):
			_ = srv.Stop()
			t.Fatal("timed out waiting for silent tcp upstream to receive query")
		}

		start := time.Now()
		if err := srv.Stop(); err != nil {
			t.Fatalf("Stop failed: %v", err)
		}
		if elapsed := time.Since(start); elapsed >= 500*time.Millisecond {
			t.Fatalf("expected Stop() to interrupt blocked tcp upstream read promptly, took %s", elapsed)
		}
	})
}

func TestDNSServerConfigValidationFailClosed(t *testing.T) {
	invalidUpstreams := []string{
		"127.0.0.1:0",
		"127.0.0.1:99999",
		"127.0.0.1:abc",
		"127.0.0.1:+53",
		":53",
		" :53",
		"bad host:53",
		"127.0.0.1\n:53",
	}
	for _, up := range invalidUpstreams {
		t.Run("upstream_"+up, func(t *testing.T) {
			if _, err := agent.NewDNSServer(agent.DNSConfig{
				Enabled:         true,
				ListenAddr:      "127.0.0.1:0",
				UpstreamServers: []string{up},
			}); err == nil {
				t.Fatalf("expected NewDNSServer to reject invalid upstream %q", up)
			}
		})
	}

	invalidDomains := []string{
		"bad..domain",
		".cluster.local",
		"cluster.local..",
		"bad domain",
		"cluster.local\n",
		"   ",
		"mesh_local",
		"Cluster.Local",
	}
	for _, dom := range invalidDomains {
		t.Run("domain_"+dom, func(t *testing.T) {
			if _, err := agent.NewDNSServer(agent.DNSConfig{
				Enabled:       true,
				ListenAddr:    "127.0.0.1:0",
				ClusterDomain: dom,
			}); err == nil {
				t.Fatalf("expected NewDNSServer to reject invalid cluster_domain %q", dom)
			}
		})
	}

	// 允许带单个可选尾点的合法小写域名。
	if _, err := agent.NewDNSServer(agent.DNSConfig{
		Enabled:       true,
		ListenAddr:    "127.0.0.1:0",
		ClusterDomain: "mesh.local.",
	}); err != nil {
		t.Fatalf("expected valid trailing-dot cluster_domain accepted, got: %v", err)
	}
}

func TestDNSServerDropsResponseReflectionAndValidatesUpstreamReply(t *testing.T) {
	// 1. 收到 QR=1 的响应报文必须静默丢弃，不得反射回复。
	t.Run("drops incoming QR=1 response packet", func(t *testing.T) {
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

		b := dnsmessage.NewBuilder(nil, dnsmessage.Header{
			ID:       0x7777,
			Response: true,
		})
		_ = b.StartQuestions()
		_ = b.Question(dnsmessage.Question{
			Name:  dnsmessage.MustNewName("web.default.svc.cluster.local."),
			Type:  dnsmessage.TypeA,
			Class: dnsmessage.ClassINET,
		})
		wire, err := b.Finish()
		if err != nil {
			t.Fatalf("build QR=1 packet: %v", err)
		}

		conn, err := net.DialTimeout("udp", srv.Addr(), time.Second)
		if err != nil {
			t.Fatalf("dial udp: %v", err)
		}
		defer conn.Close()
		if _, err := conn.Write(wire); err != nil {
			t.Fatalf("write QR=1 packet: %v", err)
		}
		_ = conn.SetReadDeadline(time.Now().Add(80 * time.Millisecond))
		buf := make([]byte, 1024)
		if n, err := conn.Read(buf); err == nil {
			t.Fatalf("expected QR=1 packet dropped silently, got %d bytes reply", n)
		}
	})

	// 2. UDP 上游返回错误 ID / QR=0 / 畸形报文时必须跳过并重试下一健康上游。
	t.Run("udp upstream skips spoofed and malformed replies", func(t *testing.T) {
		badPC, err := net.ListenPacket("udp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen bad udp upstream: %v", err)
		}
		defer badPC.Close()
		var badMode atomic.Int32
		go func() {
			buf := make([]byte, 4096)
			for {
				n, addr, readErr := badPC.ReadFrom(buf)
				if readErr != nil {
					return
				}
				var req dnsmessage.Message
				_ = req.Unpack(buf[:n])
				switch badMode.Load() {
				case 0:
					// 错误事务 ID
					b := dnsmessage.NewBuilder(nil, dnsmessage.Header{ID: req.Header.ID ^ 0x00ff, Response: true})
					if w, wErr := b.Finish(); wErr == nil {
						_, _ = badPC.WriteTo(w, addr)
					}
				case 1:
					// 缺少 QR=1 标志位
					b := dnsmessage.NewBuilder(nil, dnsmessage.Header{ID: req.Header.ID, Response: false})
					if w, wErr := b.Finish(); wErr == nil {
						_, _ = badPC.WriteTo(w, addr)
					}
				default:
					// 畸形字节
					_, _ = badPC.WriteTo([]byte{0x01, 0x02}, addr)
				}
			}
		}()

		goodAddr, goodHits, stopGood := startMockUpstreamDNS(t, map[string][4]byte{
			"verified.example.": {203, 0, 113, 10},
		})
		defer stopGood()

		srv, err := agent.NewDNSServer(agent.DNSConfig{
			Enabled:         true,
			ListenAddr:      "127.0.0.1:0",
			UpstreamServers: []string{badPC.LocalAddr().String(), goodAddr},
		})
		if err != nil {
			t.Fatalf("NewDNSServer failed: %v", err)
		}
		if err := srv.Start(context.Background()); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		defer srv.Stop()

		for _, mode := range []int32{0, 1, 2} {
			badMode.Store(mode)
			resp := queryDNSUDP(t, srv.Addr(), "verified.example.", dnsmessage.TypeA)
			if resp.Header.RCode != dnsmessage.RCodeSuccess {
				t.Fatalf("mode %d: expected fallback to good upstream, got rcode=%v", mode, resp.Header.RCode)
			}
			if got := extractARecords(resp); !reflect.DeepEqual(got, []string{"203.0.113.10"}) {
				t.Fatalf("mode %d: got A=%v, want [203.0.113.10]", mode, got)
			}
		}
		if goodHits.Load() != 3 {
			t.Fatalf("expected good upstream hit 3 times, got %d", goodHits.Load())
		}
	})

	// 3. TCP 上游返回错误 ID 时也必须跳过并重试下一健康上游。
	t.Run("tcp upstream skips mismatched reply ID", func(t *testing.T) {
		badLis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen bad tcp upstream: %v", err)
		}
		defer badLis.Close()
		go func() {
			for {
				conn, acceptErr := badLis.Accept()
				if acceptErr != nil {
					return
				}
				go func(c net.Conn) {
					defer c.Close()
					var lenBuf [2]byte
					if _, rErr := io.ReadFull(c, lenBuf[:]); rErr != nil {
						return
					}
					payload := make([]byte, binary.BigEndian.Uint16(lenBuf[:]))
					if _, rErr := io.ReadFull(c, payload); rErr != nil {
						return
					}
					var req dnsmessage.Message
					_ = req.Unpack(payload)
					b := dnsmessage.NewBuilder(nil, dnsmessage.Header{ID: req.Header.ID ^ 0x0f0f, Response: true})
					if w, wErr := b.Finish(); wErr == nil {
						binary.BigEndian.PutUint16(lenBuf[:], uint16(len(w)))
						_, _ = c.Write(lenBuf[:])
						_, _ = c.Write(w)
					}
				}(conn)
			}
		}()

		goodLis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen good tcp upstream: %v", err)
		}
		defer goodLis.Close()
		go func() {
			for {
				conn, acceptErr := goodLis.Accept()
				if acceptErr != nil {
					return
				}
				go func(c net.Conn) {
					defer c.Close()
					var lenBuf [2]byte
					if _, rErr := io.ReadFull(c, lenBuf[:]); rErr != nil {
						return
					}
					payload := make([]byte, binary.BigEndian.Uint16(lenBuf[:]))
					if _, rErr := io.ReadFull(c, payload); rErr != nil {
						return
					}
					var req dnsmessage.Message
					if uErr := req.Unpack(payload); uErr != nil || len(req.Questions) == 0 {
						return
					}
					q := req.Questions[0]
					b := dnsmessage.NewBuilder(nil, dnsmessage.Header{ID: req.Header.ID, Response: true, RecursionAvailable: true})
					_ = b.StartQuestions()
					_ = b.Question(q)
					_ = b.StartAnswers()
					_ = b.AResource(dnsmessage.ResourceHeader{Name: q.Name, Type: dnsmessage.TypeA, Class: dnsmessage.ClassINET, TTL: 60}, dnsmessage.AResource{A: [4]byte{203, 0, 113, 20}})
					if w, wErr := b.Finish(); wErr == nil {
						binary.BigEndian.PutUint16(lenBuf[:], uint16(len(w)))
						_, _ = c.Write(lenBuf[:])
						_, _ = c.Write(w)
					}
				}(conn)
			}
		}()

		srv, err := agent.NewDNSServer(agent.DNSConfig{
			Enabled:         true,
			ListenAddr:      "127.0.0.1:0",
			UpstreamServers: []string{badLis.Addr().String(), goodLis.Addr().String()},
		})
		if err != nil {
			t.Fatalf("NewDNSServer failed: %v", err)
		}
		if err := srv.Start(context.Background()); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		defer srv.Stop()

		resp := queryDNSTCP(t, srv.Addr(), "verified-tcp.example.", dnsmessage.TypeA)
		if resp.Header.RCode != dnsmessage.RCodeSuccess {
			t.Fatalf("expected tcp fallback to good upstream, got rcode=%v", resp.Header.RCode)
		}
		if got := extractARecords(resp); !reflect.DeepEqual(got, []string{"203.0.113.20"}) {
			t.Fatalf("got tcp A=%v, want [203.0.113.20]", got)
		}
	})
}

func extractSRVTargets(msg dnsmessage.Message) []string {
	var targets []string
	for _, ans := range msg.Answers {
		if res, ok := ans.Body.(*dnsmessage.SRVResource); ok {
			targets = append(targets, fmt.Sprintf("%s:%d", res.Target.String(), res.Port))
		}
	}
	return targets
}

func extractAdditionalARecords(msg dnsmessage.Message) map[string][]string {
	out := make(map[string][]string)
	for _, add := range msg.Additionals {
		if res, ok := add.Body.(*dnsmessage.AResource); ok {
			name := add.Header.Name.String()
			out[name] = append(out[name], net.IP(res.A[:]).String())
		}
	}
	return out
}

func TestDNSServerHeadlessPerPodAndSRV(t *testing.T) {
	upstreamAddr, upstreamHits, stopUpstream := startMockUpstreamDNS(t, nil)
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
		t.Fatalf("Start failed: %v", err)
	}
	defer srv.Stop()

	srv.UpdateSnapshot(1, []apiv1.ServiceEndpointsSnapshot{
		{
			Service: domain.ServiceRecord{
				ID:        "svc-web-hs",
				Namespace: "default",
				Name:      "web-hs",
				ClusterIP: domain.ClusterIPNone,
				Ports: []domain.ServicePort{
					{Name: "http", Protocol: "tcp", Port: 80, TargetPort: 8080},
				},
			},
			ReadyAddresses: []domain.EndpointAddress{
				// 混排大小写、空白、重复 IP 与同 hostname 多 IP，验证归一化、去重与排序。
				{ContainerID: "c1", NodeID: "n1", PodIP: "10.88.0.21", Hostname: "  Web-1 "},
				{ContainerID: "c0", NodeID: "n1", PodIP: "10.88.0.20", Hostname: "web-0"},
				{ContainerID: "c0-dup", NodeID: "n1", PodIP: "10.88.0.20", Hostname: "WEB-0"},
				{ContainerID: "c0-extra", NodeID: "n1", PodIP: "10.88.0.19", Hostname: "web-0"},
				// 空 Hostname 与非法 DNS 名称不得破坏有效目标。
				{ContainerID: "c-empty", NodeID: "n2", PodIP: "10.88.0.30", Hostname: "   "},
				{ContainerID: "c-bad", NodeID: "n2", PodIP: "10.88.0.31", Hostname: "bad..host"},
				{ContainerID: "c-dot", NodeID: "n2", PodIP: "10.88.0.32", Hostname: "bad.dot"},
			},
		},
		{
			Service: domain.ServiceRecord{
				ID:        "svc-hs-nohost",
				Namespace: "default",
				Name:      "legacy-hs",
				ClusterIP: domain.ClusterIPNone,
				Ports: []domain.ServicePort{
					{Name: "pg", Protocol: "tcp", Port: 5432, TargetPort: 5432},
				},
			},
			ReadyAddresses: []domain.EndpointAddress{
				{ContainerID: "p0", NodeID: "n1", PodIP: "10.88.1.10"},
			},
		},
		{
			Service: domain.ServiceRecord{
				ID:        "svc-hs-badonly",
				Namespace: "default",
				Name:      "badonly-hs",
				ClusterIP: domain.ClusterIPNone,
				Ports: []domain.ServicePort{
					{Name: "pg", Protocol: "tcp", Port: 5432, TargetPort: 5432},
				},
			},
			ReadyAddresses: []domain.EndpointAddress{
				{ContainerID: "b0", NodeID: "n1", PodIP: "10.88.1.20", Hostname: "bad..name"},
				{ContainerID: "b1", NodeID: "n1", PodIP: "10.88.1.21", Hostname: "bad.dot"},
			},
		},
		{
			Service: domain.ServiceRecord{
				ID:        "svc-cip",
				Namespace: "default",
				Name:      "api",
				ClusterIP: "10.96.0.20",
				Ports: []domain.ServicePort{
					{Name: "http", Protocol: "tcp", Port: 80, TargetPort: 8080},
				},
			},
			ReadyAddresses: []domain.EndpointAddress{
				{ContainerID: "a0", NodeID: "n1", PodIP: "10.88.2.10", Hostname: "api-0"},
			},
		},
	})

	// 1. 4 标签 Headless A 记录命中（含大小写混排），且去重排序返回。
	hit0 := queryDNSUDP(t, srv.Addr(), "Web-0.Web-Hs.Default.Svc.Cluster.Local.", dnsmessage.TypeA)
	if hit0.Header.RCode != dnsmessage.RCodeSuccess {
		t.Fatalf("expected NOERROR for web-0, got %v", hit0.Header.RCode)
	}
	if got := extractARecords(hit0); !reflect.DeepEqual(got, []string{"10.88.0.19", "10.88.0.20"}) {
		t.Fatalf("web-0 A records = %v, want [10.88.0.19 10.88.0.20]", got)
	}
	hit1 := queryDNSUDP(t, srv.Addr(), "web-1.web-hs.default.svc.cluster.local.", dnsmessage.TypeA)
	if got := extractARecords(hit1); hit1.Header.RCode != dnsmessage.RCodeSuccess || !reflect.DeepEqual(got, []string{"10.88.0.21"}) {
		t.Fatalf("web-1 A = (%v, %v), want (NOERROR, [10.88.0.21])", hit1.Header.RCode, got)
	}

	// 2. 4 标签不存在 pod hostname 返回 NXDOMAIN；非 Headless Service 返回 NXDOMAIN；未知服务返回 NXDOMAIN。
	for _, q := range []string{
		"web-99.web-hs.default.svc.cluster.local.",
		"api-0.api.default.svc.cluster.local.",
		"pod-0.ghost.default.svc.cluster.local.",
	} {
		msg := queryDNSUDP(t, srv.Addr(), q, dnsmessage.TypeA)
		if msg.Header.RCode != dnsmessage.RCodeNameError {
			t.Fatalf("query %s expected NXDOMAIN, got %v", q, msg.Header.RCode)
		}
	}
	if upstreamHits.Load() != 0 {
		t.Fatalf("4-label cluster queries must not hit upstream, got %d", upstreamHits.Load())
	}

	// 3. 4 标签存在的 pod hostname 查询 AAAA 或 SRV 均返回 NODATA（NOERROR + 0 Answers）。
	for _, qt := range []dnsmessage.Type{dnsmessage.TypeAAAA, dnsmessage.TypeSRV} {
		nodata := queryDNSUDP(t, srv.Addr(), "web-0.web-hs.default.svc.cluster.local.", qt)
		if nodata.Header.RCode != dnsmessage.RCodeSuccess || len(nodata.Answers) != 0 {
			t.Fatalf("4-label %v expected NOERROR empty NODATA, got rcode=%v answers=%d", qt, nodata.Header.RCode, len(nodata.Answers))
		}
	}

	// 4. Headless SRV（5 标签精确端口与 3 标签全端口）：按唯一有效 Hostname 输出 per-pod 目标并附加 Additional A 记录。
	srvExact := queryDNSUDP(t, srv.Addr(), "_http._tcp.web-hs.default.svc.cluster.local.", dnsmessage.TypeSRV)
	if srvExact.Header.RCode != dnsmessage.RCodeSuccess {
		t.Fatalf("expected NOERROR for headless SRV, got %v", srvExact.Header.RCode)
	}
	wantSRV := []string{
		"web-0.web-hs.default.svc.cluster.local.:80",
		"web-1.web-hs.default.svc.cluster.local.:80",
	}
	if got := extractSRVTargets(srvExact); !reflect.DeepEqual(got, wantSRV) {
		t.Fatalf("headless SRV targets = %v, want %v", got, wantSRV)
	}
	addA := extractAdditionalARecords(srvExact)
	if !reflect.DeepEqual(addA["web-0.web-hs.default.svc.cluster.local."], []string{"10.88.0.19", "10.88.0.20"}) ||
		!reflect.DeepEqual(addA["web-1.web-hs.default.svc.cluster.local."], []string{"10.88.0.21"}) {
		t.Fatalf("unexpected headless SRV Additional A records: %+v", addA)
	}
	srvAll := queryDNSUDP(t, srv.Addr(), "web-hs.default.svc.cluster.local.", dnsmessage.TypeSRV)
	if srvAll.Header.RCode != dnsmessage.RCodeSuccess || !reflect.DeepEqual(extractSRVTargets(srvAll), wantSRV) {
		t.Fatalf("3-label headless SRV = (%v, %v), want (NOERROR, %v)", srvAll.Header.RCode, extractSRVTargets(srvAll), wantSRV)
	}

	// 5. 无 Hostname 或仅含非法 Hostname 的 Headless Service 与非 Headless Service 均回退到 3 标签目标。
	srvLegacy := queryDNSUDP(t, srv.Addr(), "_pg._tcp.legacy-hs.default.svc.cluster.local.", dnsmessage.TypeSRV)
	if got := extractSRVTargets(srvLegacy); !reflect.DeepEqual(got, []string{"legacy-hs.default.svc.cluster.local.:5432"}) {
		t.Fatalf("legacy headless SRV fallback = %v", got)
	}
	srvBadOnly := queryDNSUDP(t, srv.Addr(), "_pg._tcp.badonly-hs.default.svc.cluster.local.", dnsmessage.TypeSRV)
	if got := extractSRVTargets(srvBadOnly); !reflect.DeepEqual(got, []string{"badonly-hs.default.svc.cluster.local.:5432"}) {
		t.Fatalf("invalid-only headless SRV fallback = %v", got)
	}
	srvCIP := queryDNSUDP(t, srv.Addr(), "_http._tcp.api.default.svc.cluster.local.", dnsmessage.TypeSRV)
	if got := extractSRVTargets(srvCIP); !reflect.DeepEqual(got, []string{"api.default.svc.cluster.local.:80"}) {
		t.Fatalf("ClusterIP SRV must keep 3-label target, got %v", got)
	}

	// 6. 快照更新替换 hostname 后，旧 4 标签记录返回 NXDOMAIN，新记录立即生效。
	srv.UpdateSnapshot(2, []apiv1.ServiceEndpointsSnapshot{
		{
			Service: domain.ServiceRecord{
				ID:        "svc-web-hs",
				Namespace: "default",
				Name:      "web-hs",
				ClusterIP: domain.ClusterIPNone,
				Ports:     []domain.ServicePort{{Name: "http", Protocol: "tcp", Port: 80, TargetPort: 8080}},
			},
			ReadyAddresses: []domain.EndpointAddress{
				{ContainerID: "c2", NodeID: "n1", PodIP: "10.88.0.50", Hostname: "web-2"},
			},
		},
	})
	if old := queryDNSUDP(t, srv.Addr(), "web-0.web-hs.default.svc.cluster.local.", dnsmessage.TypeA); old.Header.RCode != dnsmessage.RCodeNameError {
		t.Fatalf("expected old web-0 NXDOMAIN after snapshot update, got %v", old.Header.RCode)
	}
	if cur := queryDNSUDP(t, srv.Addr(), "web-2.web-hs.default.svc.cluster.local.", dnsmessage.TypeA); cur.Header.RCode != dnsmessage.RCodeSuccess || !reflect.DeepEqual(extractARecords(cur), []string{"10.88.0.50"}) {
		t.Fatalf("expected web-2 -> 10.88.0.50 after snapshot update, got rcode=%v ips=%v", cur.Header.RCode, extractARecords(cur))
	}
}
