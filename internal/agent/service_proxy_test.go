package agent_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/agent"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

func startTCPEchoBackend(t *testing.T, label string) (port int32, addr string, closeFn func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen echo backend %s: %v", label, err)
	}
	var wg sync.WaitGroup
	var closed atomic.Bool
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			c, acceptErr := ln.Accept()
			if acceptErr != nil {
				if closed.Load() {
					return
				}
				return
			}
			wg.Add(1)
			go func(conn net.Conn) {
				defer wg.Done()
				defer conn.Close()
				_, _ = io.WriteString(conn, label)
			}(c)
		}
	}()
	_, portStr, _ := net.SplitHostPort(ln.Addr().String())
	p, _ := strconv.Atoi(portStr)
	return int32(p), ln.Addr().String(), func() {
		closed.Store(true)
		_ = ln.Close()
		wg.Wait()
	}
}

func startUDPEchoBackend(t *testing.T, label string) (port int32, closeFn func()) {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen udp echo backend %s: %v", label, err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		buf := make([]byte, 2048)
		for {
			n, addr, readErr := pc.ReadFrom(buf)
			if readErr != nil {
				return
			}
			reply := fmt.Sprintf("%s:%s", label, string(buf[:n]))
			_, _ = pc.WriteTo([]byte(reply), addr)
		}
	}()
	_, portStr, _ := net.SplitHostPort(pc.LocalAddr().String())
	p, _ := strconv.Atoi(portStr)
	return int32(p), func() {
		_ = pc.Close()
		<-done
	}
}

func readProxyResponse(addr string) (string, error) {
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		return "", err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	data, err := io.ReadAll(conn)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(data)), nil
}

type fakeVIPManager struct {
	mu      sync.Mutex
	ensured []string
	removed []string
}

func (f *fakeVIPManager) EnsureVIP(clusterIP string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.ensured = append(f.ensured, clusterIP)
	return nil
}

func (f *fakeVIPManager) RemoveVIP(clusterIP string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.removed = append(f.removed, clusterIP)
	return nil
}

func TestServiceProxyRoundRobinAndClientIPAffinity(t *testing.T) {
	portA, _, closeA := startTCPEchoBackend(t, "A")
	defer closeA()
	portB, _, closeB := startTCPEchoBackend(t, "B")
	defer closeB()

	proxy, err := agent.NewServiceProxy(agent.ServiceProxyConfig{
		Enabled:              true,
		NodeID:               "node-1",
		BindLocalhostForTest: true,
		DialTimeout:          300 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewServiceProxy failed: %v", err)
	}
	if err := proxy.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer proxy.Stop()

	// 1. Round-robin 均衡分布在 A 与 B 之间。
	proxy.UpdateSnapshot(1, []apiv1.ServiceEndpointsSnapshot{
		{
			Service: domain.ServiceRecord{
				ID:              "svc-rr",
				Namespace:       "default",
				Name:            "rr",
				ClusterIP:       "10.96.0.20",
				SessionAffinity: domain.SessionAffinityNone,
				Ports:           []domain.ServicePort{{Name: "http", Protocol: "tcp", Port: 80, TargetPort: 8080}},
			},
			ReadyAddresses: []domain.EndpointAddress{
				{ContainerID: "c-a", NodeID: "node-1", HostIP: "127.0.0.1", HostPort: portA, TargetPort: 8080},
				{ContainerID: "c-b", NodeID: "node-2", HostIP: "127.0.0.1", HostPort: portB, TargetPort: 8080},
			},
		},
	})
	rrAddr, ok := proxy.ProxyEndpoint("svc-rr", 80)
	if !ok {
		t.Fatal("expected ProxyEndpoint for svc-rr:80")
	}
	seen := make(map[string]int)
	for i := 0; i < 6; i++ {
		body, reqErr := readProxyResponse(rrAddr)
		if reqErr != nil {
			t.Fatalf("RR request #%d failed: %v", i, reqErr)
		}
		seen[body]++
	}
	if seen["A"] != 3 || seen["B"] != 3 {
		t.Fatalf("expected balanced 3/3 RR split, got %v", seen)
	}

	// 2. ClientIP 亲和性使来自同一源 IP 的请求稳定命中同一后端。
	proxy.UpdateSnapshot(2, []apiv1.ServiceEndpointsSnapshot{
		{
			Service: domain.ServiceRecord{
				ID:              "svc-sticky",
				Namespace:       "default",
				Name:            "sticky",
				ClusterIP:       "10.96.0.21",
				SessionAffinity: domain.SessionAffinityClientIP,
				Ports:           []domain.ServicePort{{Name: "http", Protocol: "tcp", Port: 80, TargetPort: 8080}},
			},
			ReadyAddresses: []domain.EndpointAddress{
				{ContainerID: "c-a", NodeID: "node-1", HostIP: "127.0.0.1", HostPort: portA, TargetPort: 8080},
				{ContainerID: "c-b", NodeID: "node-2", HostIP: "127.0.0.1", HostPort: portB, TargetPort: 8080},
			},
		},
	})
	stickyAddr, ok := proxy.ProxyEndpoint("default/sticky", 80)
	if !ok {
		t.Fatal("expected ProxyEndpoint via ns/name alias for default/sticky:80")
	}
	first, err := readProxyResponse(stickyAddr)
	if err != nil {
		t.Fatalf("sticky first request failed: %v", err)
	}
	for i := 0; i < 8; i++ {
		got, reqErr := readProxyResponse(stickyAddr)
		if reqErr != nil {
			t.Fatalf("sticky request #%d failed: %v", i, reqErr)
		}
		if got != first {
			t.Fatalf("expected ClientIP affinity to stay on %q, got %q on req #%d", first, got, i)
		}
	}
}

func TestServiceProxyZeroPacketLossDuringRollingUpdate(t *testing.T) {
	portA, _, closeA := startTCPEchoBackend(t, "old-A")
	portB, _, closeB := startTCPEchoBackend(t, "new-B")
	defer closeB()

	proxy, err := agent.NewServiceProxy(agent.ServiceProxyConfig{
		Enabled:              true,
		NodeID:               "node-1",
		BindLocalhostForTest: true,
		DialTimeout:          300 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewServiceProxy failed: %v", err)
	}
	if err := proxy.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer proxy.Stop()

	svc := domain.ServiceRecord{
		ID:        "svc-roll",
		Namespace: "default",
		Name:      "roll",
		ClusterIP: "10.96.0.30",
		Ports:     []domain.ServicePort{{Name: "http", Protocol: "tcp", Port: 80, TargetPort: 8080}},
	}
	// 初始快照同时包含 A 与 B（模拟滚动升级双副本并存窗口），随后杀掉 A 模拟旧副本退场时的陈旧端点拒绝连接。
	proxy.UpdateSnapshot(1, []apiv1.ServiceEndpointsSnapshot{
		{
			Service: svc,
			ReadyAddresses: []domain.EndpointAddress{
				{ContainerID: "c-a", NodeID: "node-1", HostIP: "127.0.0.1", HostPort: portA, TargetPort: 8080},
				{ContainerID: "c-b", NodeID: "node-1", HostIP: "127.0.0.1", HostPort: portB, TargetPort: 8080},
			},
		},
	})
	addr, ok := proxy.ProxyEndpoint("svc-roll", 80)
	if !ok {
		t.Fatal("expected ProxyEndpoint for svc-roll:80")
	}

	var failed atomic.Int64
	var servedByB atomic.Int64
	var wg sync.WaitGroup
	const workers = 6
	const reqPerWorker = 25

	startCh := make(chan struct{})
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-startCh
			for i := 0; i < reqPerWorker; i++ {
				body, reqErr := readProxyResponse(addr)
				if reqErr != nil || body == "" {
					failed.Add(1)
					continue
				}
				if body == "new-B" {
					servedByB.Add(1)
				}
				time.Sleep(time.Millisecond)
			}
		}()
	}

	close(startCh)
	// 先制造 A 失效但快照尚未摘除的窗口，再推送新快照 A -> B。
	closeA()
	time.Sleep(15 * time.Millisecond)
	proxy.UpdateSnapshot(2, []apiv1.ServiceEndpointsSnapshot{
		{
			Service: svc,
			ReadyAddresses: []domain.EndpointAddress{
				{ContainerID: "c-b", NodeID: "node-1", HostIP: "127.0.0.1", HostPort: portB, TargetPort: 8080},
			},
		},
	})
	wg.Wait()

	if failed.Load() != 0 {
		t.Fatalf("expected 0 failed requests during rolling update failover, got %d", failed.Load())
	}
	if servedByB.Load() == 0 {
		t.Fatal("expected backend B to serve requests after A shutdown")
	}
	// 确认快照更新过程中监听器地址保持不变（未重建断流）。
	addrAfter, ok := proxy.ProxyEndpoint("svc-roll", 80)
	if !ok || addrAfter != addr {
		t.Fatalf("expected listener preserved at %s, got ok=%v addr=%s", addr, ok, addrAfter)
	}
}

func TestServiceProxyUDPForwardingAndFailover(t *testing.T) {
	portDead, closeDead := startUDPEchoBackend(t, "dead")
	closeDead() // 立即关闭以占用过端口并产生不可达/重置场景
	portLive, closeLive := startUDPEchoBackend(t, "live")
	defer closeLive()

	proxy, err := agent.NewServiceProxy(agent.ServiceProxyConfig{
		Enabled:              true,
		NodeID:               "node-1",
		BindLocalhostForTest: true,
		UDPIdleTimeout:       200 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewServiceProxy failed: %v", err)
	}
	if err := proxy.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer proxy.Stop()

	proxy.UpdateSnapshot(1, []apiv1.ServiceEndpointsSnapshot{
		{
			Service: domain.ServiceRecord{
				ID:        "svc-udp",
				Namespace: "default",
				Name:      "udp",
				ClusterIP: "10.96.0.40",
				Ports:     []domain.ServicePort{{Name: "dns", Protocol: "udp", Port: 5353, TargetPort: 5353}},
			},
			ReadyAddresses: []domain.EndpointAddress{
				{ContainerID: "c-dead", NodeID: "node-1", HostIP: "127.0.0.1", HostPort: portDead, TargetPort: 5353},
				{ContainerID: "c-live", NodeID: "node-1", HostIP: "127.0.0.1", HostPort: portLive, TargetPort: 5353},
			},
		},
	})
	udpAddr, ok := proxy.ProxyEndpoint("svc-udp", 5353)
	if !ok {
		t.Fatal("expected UDP ProxyEndpoint for svc-udp:5353")
	}

	conn, err := net.DialTimeout("udp", udpAddr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial udp proxy: %v", err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := conn.Write([]byte("ping")); err != nil {
		t.Fatalf("write udp ping: %v", err)
	}
	buf := make([]byte, 128)
	n, err := conn.Read(buf)
	if err != nil {
		t.Fatalf("read udp reply: %v", err)
	}
	if got := string(buf[:n]); got != "live:ping" {
		t.Fatalf("unexpected udp reply: %q, want %q", got, "live:ping")
	}
}

func TestServiceProxyHeadlessSkippedAndVIPRefCount(t *testing.T) {
	vip := &fakeVIPManager{}
	proxy, err := agent.NewServiceProxy(agent.ServiceProxyConfig{
		Enabled:    true,
		NodeID:     "node-1",
		VIPManager: vip,
		BindAddrFn: func(clusterIP string, port int32, proto string) (string, func(), error) {
			return "127.0.0.1:0", nil, nil
		},
	})
	if err != nil {
		t.Fatalf("NewServiceProxy failed: %v", err)
	}
	if err := proxy.Start(context.Background()); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer proxy.Stop()

	// Headless Service 不得分配监听器或调用 VIPManager；多端口普通 Service 共享 VIP 引用计数。
	proxy.UpdateSnapshot(1, []apiv1.ServiceEndpointsSnapshot{
		{
			Service: domain.ServiceRecord{
				ID:        "svc-hl",
				Namespace: "default",
				Name:      "hl",
				ClusterIP: domain.ClusterIPNone,
				Ports:     []domain.ServicePort{{Name: "tcp", Protocol: "tcp", Port: 80, TargetPort: 80}},
			},
		},
		{
			Service: domain.ServiceRecord{
				ID:        "svc-multi",
				Namespace: "default",
				Name:      "multi",
				ClusterIP: "10.96.0.50",
				Ports: []domain.ServicePort{
					{Name: "http", Protocol: "tcp", Port: 80, TargetPort: 8080},
					{Name: "grpc", Protocol: "tcp", Port: 9090, TargetPort: 9090},
				},
			},
		},
	})
	if _, ok := proxy.ProxyEndpoint("svc-hl", 80); ok {
		t.Fatal("headless service must not have a proxy listener")
	}
	if _, ok := proxy.ProxyEndpoint("svc-multi", 80); !ok {
		t.Fatal("expected listener for svc-multi:80")
	}
	if _, ok := proxy.ProxyEndpoint("svc-multi", 9090); !ok {
		t.Fatal("expected listener for svc-multi:9090")
	}

	// 删除一个端口时 VIP 仍被另一个端口引用，不得提前摘除。
	proxy.UpdateSnapshot(2, []apiv1.ServiceEndpointsSnapshot{
		{
			Service: domain.ServiceRecord{
				ID:        "svc-multi",
				Namespace: "default",
				Name:      "multi",
				ClusterIP: "10.96.0.50",
				Ports: []domain.ServicePort{
					{Name: "http", Protocol: "tcp", Port: 80, TargetPort: 8080},
				},
			},
		},
	})
	vip.mu.Lock()
	removedAfterOne := len(vip.removed)
	vip.mu.Unlock()
	if removedAfterOne != 0 {
		t.Fatalf("VIP must stay until last port closes, removed=%v", vip.removed)
	}

	// 删除全部 Service 后引用计数归零并摘除 VIP。
	proxy.UpdateSnapshot(3, nil)
	if _, ok := proxy.ProxyEndpoint("svc-multi", 80); ok {
		t.Fatal("expected svc-multi:80 listener removed")
	}
	vip.mu.Lock()
	defer vip.mu.Unlock()
	if len(vip.ensured) != 1 || vip.ensured[0] != "10.96.0.50" {
		t.Fatalf("expected single EnsureVIP(10.96.0.50), got %v", vip.ensured)
	}
	if len(vip.removed) != 1 || vip.removed[0] != "10.96.0.50" {
		t.Fatalf("expected single RemoveVIP(10.96.0.50), got %v", vip.removed)
	}
}
