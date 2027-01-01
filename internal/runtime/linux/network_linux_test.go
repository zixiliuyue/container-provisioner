//go:build linux

package linux

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/vishvananda/netlink"
	"github.com/vishvananda/netns"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	appruntime "github.com/zixiliuyue/container-provisioner/internal/runtime"
)

func TestIPAMAllocateReleaseAndExhaustion(t *testing.T) {
	t.Run("default subnet skips network and gateway", func(t *testing.T) {
		ipam, err := NewIPAM("")
		if err != nil {
			t.Fatalf("NewIPAM default failed: %v", err)
		}
		if got := ipam.Gateway().String(); got != "10.88.0.1" {
			t.Fatalf("unexpected default gateway: got %q want %q", got, "10.88.0.1")
		}
		if got := ipam.PrefixLen(); got != 16 {
			t.Fatalf("unexpected default prefix len: got %d want 16", got)
		}

		seen := make(map[string]struct{})
		for i := 0; i < 10; i++ {
			id := fmt.Sprintf("ctr-%d", i)
			ip, err := ipam.Allocate(id)
			if err != nil {
				t.Fatalf("Allocate(%s) failed: %v", id, err)
			}
			s := ip.String()
			if s == "10.88.0.0" || s == "10.88.0.1" {
				t.Fatalf("allocated reserved address %s", s)
			}
			if _, dup := seen[s]; dup {
				t.Fatalf("duplicate IP allocated: %s", s)
			}
			seen[s] = struct{}{}
			want := fmt.Sprintf("10.88.0.%d", i+2)
			if s != want {
				t.Fatalf("unexpected sequential IP for %s: got %s want %s", id, s, want)
			}
		}

		// 同一容器重复分配必须显式拒绝，避免泄漏 IP 槽位。
		if _, err := ipam.Allocate("ctr-0"); err == nil {
			t.Fatal("expected error for duplicate active allocation")
		}
	})

	t.Run("slash 29 exhaustion release and reuse", func(t *testing.T) {
		ipam, err := NewIPAM("10.99.0.0/29")
		if err != nil {
			t.Fatalf("NewIPAM(/29) failed: %v", err)
		}
		if got := ipam.Gateway().String(); got != "10.99.0.1" {
			t.Fatalf("unexpected gateway: got %q want %q", got, "10.99.0.1")
		}
		if got := ipam.PrefixLen(); got != 29 {
			t.Fatalf("unexpected prefix len: got %d want 29", got)
		}
		if got := net.IP(ipam.Mask()).String(); got != "255.255.255.248" {
			t.Fatalf("unexpected mask: got %q want %q", got, "255.255.255.248")
		}

		// /29 共 8 个地址，保留网络 .0、网关 .1、广播 .7 后可用容器 IP 为 5 个（.2~.6）。
		allocated := make(map[string]string)
		for i := 0; i < 5; i++ {
			id := fmt.Sprintf("c%d", i)
			ip, err := ipam.Allocate(id)
			if err != nil {
				t.Fatalf("Allocate(%s) failed: %v", id, err)
			}
			s := ip.String()
			if s == "10.99.0.0" || s == "10.99.0.1" || s == "10.99.0.7" {
				t.Fatalf("allocated reserved /29 address %s", s)
			}
			if prev, exists := allocated[s]; exists {
				t.Fatalf("duplicate IP %s assigned to %s and %s", s, prev, id)
			}
			allocated[s] = id
		}

		// 第 6 次分配必须因地址池耗尽显式失败。
		if _, err := ipam.Allocate("overflow"); err == nil {
			t.Fatal("expected exhaustion error on 6th allocation in /29")
		}

		// 释放一个容器并验证幂等二次释放不会破坏其他租约，且新容器可回收该 IP。
		releasedID := "c2"
		var releasedIP string
		for ip, id := range allocated {
			if id == releasedID {
				releasedIP = ip
				break
			}
		}
		ipam.Release(releasedID)
		ipam.Release(releasedID)
		ipam.Release("nonexistent")

		reusedIP, err := ipam.Allocate("c-reuse")
		if err != nil {
			t.Fatalf("Allocate after release failed: %v", err)
		}
		if reusedIP.String() != releasedIP {
			t.Fatalf("expected released IP %s to be reused, got %s", releasedIP, reusedIP.String())
		}
	})

	t.Run("rejects invalid cidrs", func(t *testing.T) {
		badCIDRs := []string{
			"not-a-cidr",
			"fd00::/64",
			"10.88.0.0/31",
			"10.88.0.0/32",
			"10.0.0.0/4",
		}
		for _, cidr := range badCIDRs {
			if _, err := NewIPAM(cidr); err == nil {
				t.Errorf("expected NewIPAM(%q) to fail", cidr)
			}
		}
	})

	t.Run("concurrent allocate and release are unique", func(t *testing.T) {
		ipam, err := NewIPAM("10.90.0.0/24")
		if err != nil {
			t.Fatalf("NewIPAM(/24) failed: %v", err)
		}
		const workers = 32
		var (
			wg   sync.WaitGroup
			mu   sync.Mutex
			seen = make(map[string]string, workers)
			errs = make(chan error, workers)
		)
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				id := fmt.Sprintf("worker-%d", idx)
				ip, err := ipam.Allocate(id)
				if err != nil {
					errs <- err
					return
				}
				mu.Lock()
				if prev, dup := seen[ip.String()]; dup {
					errs <- fmt.Errorf("duplicate IP %s for %s and %s", ip, prev, id)
				} else {
					seen[ip.String()] = id
				}
				mu.Unlock()
			}(i)
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}
		for i := 0; i < workers; i++ {
			ipam.Release(fmt.Sprintf("worker-%d", i))
		}
	})
}

func TestVethInterfaceNamesWithinIFNAMSIZ(t *testing.T) {
	ids := []string{
		"a",
		"ctr-1",
		"ctr-1234567890abcdef",
		"container-very-long-identifier-exceeding-linux-ifnamsiz-limit-9876543210",
	}
	seenHost := make(map[string]string)
	for _, id := range ids {
		hostName, peerName := vethPairNames("rail0", id)
		if len(hostName) == 0 || len(hostName) > 15 {
			t.Fatalf("host veth name %q for %q exceeds IFNAMSIZ-1 (len=%d)", hostName, id, len(hostName))
		}
		if len(peerName) == 0 || len(peerName) > 15 {
			t.Fatalf("peer veth name %q for %q exceeds IFNAMSIZ-1 (len=%d)", peerName, id, len(peerName))
		}
		if hostName == peerName {
			t.Fatalf("host and peer veth names must differ for %q: %q", id, hostName)
		}
		// 同网桥同 ID 必须生成确定性名称，便于异常重启后清理残留宿主机 veth。
		h2, p2 := vethPairNames("rail0", id)
		if hostName != h2 || peerName != p2 {
			t.Fatalf("vethPairNames not deterministic for %q: (%q,%q) vs (%q,%q)", id, hostName, peerName, h2, p2)
		}
		if prevID, dup := seenHost[hostName]; dup {
			t.Fatalf("host veth name collision %q between %q and %q", hostName, prevID, id)
		}
		seenHost[hostName] = id
	}

	// 相同 containerID 在不同网桥下必须生成互异的 vh/vc 名称，防止单机多网桥迁移窗口碰撞或误删。
	const sharedID = "e2e-web-1"
	hBr1, pBr1 := vethPairNames("raile2e1", sharedID)
	hBr2, pBr2 := vethPairNames("raile2e2", sharedID)
	if hBr1 == hBr2 || pBr1 == pBr2 {
		t.Fatalf("expected distinct veth names across bridges for %q: br1=(%q,%q) br2=(%q,%q)",
			sharedID, hBr1, pBr1, hBr2, pBr2)
	}
	// 使用 NUL 分隔符应消除简单拼接歧义（"ab"+"c" vs "a"+"bc"）。
	hAmb1, pAmb1 := vethPairNames("ab", "c")
	hAmb2, pAmb2 := vethPairNames("a", "bc")
	if hAmb1 == hAmb2 || pAmb1 == pAmb2 {
		t.Fatalf("expected separator to prevent ambiguity: (%q,%q) vs (%q,%q)", hAmb1, pAmb1, hAmb2, pAmb2)
	}
}

func startTCPEchoServer(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("start echo server: %v", err)
	}
	var wg sync.WaitGroup
	var mu sync.Mutex
	conns := make(map[net.Conn]struct{})

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns[c] = struct{}{}
			mu.Unlock()
			wg.Add(1)
			go func(conn net.Conn) {
				defer func() {
					mu.Lock()
					delete(conns, conn)
					mu.Unlock()
					_ = conn.Close()
					wg.Done()
				}()
				_, _ = io.Copy(conn, conn)
			}(c)
		}
	}()

	t.Cleanup(func() {
		_ = ln.Close()
		mu.Lock()
		for c := range conns {
			_ = c.Close()
		}
		mu.Unlock()
		wg.Wait()
	})
	return ln.Addr().String()
}

func TestPortProxyForwarding(t *testing.T) {
	backendAddr := startTCPEchoServer(t)
	baseGoroutines := runtime.NumGoroutine()

	proxy, err := newTCPProxy("127.0.0.1:0", backendAddr)
	if err != nil {
		t.Fatalf("newTCPProxy failed: %v", err)
	}
	proxyAddr := proxy.Addr().String()

	// 1. 验证完整双向数据回显及 TCP 半关闭（CloseWrite）语义。
	conn, err := net.DialTimeout("tcp", proxyAddr, time.Second)
	if err != nil {
		t.Fatalf("dial proxy failed: %v", err)
	}
	payload := bytes.Repeat([]byte("rail-netlink-proxy-payload-"), 1024)
	if err := conn.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	writeErrCh := make(chan error, 1)
	go func() {
		_, wErr := conn.Write(payload)
		if wErr == nil {
			if tcpConn, ok := conn.(*net.TCPConn); ok {
				wErr = tcpConn.CloseWrite()
			}
		}
		writeErrCh <- wErr
	}()
	echoed, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("read echoed payload failed: %v", err)
	}
	if wErr := <-writeErrCh; wErr != nil {
		t.Fatalf("write payload failed: %v", wErr)
	}
	if !bytes.Equal(echoed, payload) {
		t.Fatalf("echo payload mismatch: got %d bytes want %d bytes", len(echoed), len(payload))
	}
	_ = conn.Close()

	// 2. 保持一条活跃空闲连接时调用 Close，确认监听器与活跃连接立即断开且无泄漏。
	idleConn, err := net.DialTimeout("tcp", proxyAddr, time.Second)
	if err != nil {
		t.Fatalf("dial idle conn failed: %v", err)
	}
	defer idleConn.Close()
	if _, err := idleConn.Write([]byte("ping")); err != nil {
		t.Fatalf("write idle ping failed: %v", err)
	}
	buf := make([]byte, 4)
	if err := idleConn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(idleConn, buf); err != nil || string(buf) != "ping" {
		t.Fatalf("expected ping echo before close, got %q err=%v", string(buf), err)
	}

	if err := proxy.Close(); err != nil {
		t.Fatalf("proxy.Close failed: %v", err)
	}
	// 二次 Close 必须幂等。
	if err := proxy.Close(); err != nil {
		t.Fatalf("second proxy.Close should be idempotent, got: %v", err)
	}

	// 活跃空闲连接必须在短时间内收到 EOF 或错误。
	if err := idleConn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	one := make([]byte, 1)
	if _, err := idleConn.Read(one); err == nil {
		t.Fatal("expected active connection to close after proxy.Close")
	}

	// 新连接必须失败。
	if badConn, err := net.DialTimeout("tcp", proxyAddr, 300*time.Millisecond); err == nil {
		_ = badConn.Close()
		t.Fatal("expected dialing closed proxy to fail")
	}

	// 等待调度收敛后确认代理未泄漏协程。
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baseGoroutines+1 {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("goroutine leak after proxy.Close: baseline=%d current=%d", baseGoroutines, runtime.NumGoroutine())
}

func TestNetworkManagerRejectsUnsupportedProtocolAndBadArgs(t *testing.T) {
	nm, err := NewNetworkManager("", "", appruntime.NewPortAllocator(0, 0, false))
	if err != nil {
		t.Fatalf("NewNetworkManager default failed: %v", err)
	}

	if _, _, err := nm.Setup(context.Background(), "ctr-udp", os.Getpid(), []domain.PortMapping{
		{ContainerPort: 5353, HostPort: 0, Protocol: "udp"},
	}); err == nil {
		t.Fatal("expected explicit error for unsupported udp proxy protocol")
	}
	if _, _, err := nm.Setup(context.Background(), "ctr-badpid", 0, nil); err == nil {
		t.Fatal("expected error for non-positive pid")
	}
	if _, err := NewNetworkManager("this-bridge-name-is-too-long", "", nil); err == nil {
		t.Fatal("expected error for bridge name exceeding IFNAMSIZ")
	}
}

type faultInjectListener struct {
	net.Listener
	mu       sync.Mutex
	errs     []error
	calls    atomic.Int32
	closed   atomic.Bool
	closedCh chan struct{}
	once     sync.Once
}

func newFaultInjectListener(t *testing.T, errs ...error) *faultInjectListener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp for fault injector: %v", err)
	}
	return &faultInjectListener{
		Listener: ln,
		errs:     errs,
		closedCh: make(chan struct{}),
	}
}

func (l *faultInjectListener) Accept() (net.Conn, error) {
	l.calls.Add(1)
	l.mu.Lock()
	if len(l.errs) > 0 {
		err := l.errs[0]
		l.errs = l.errs[1:]
		l.mu.Unlock()
		return nil, err
	}
	l.mu.Unlock()
	return l.Listener.Accept()
}

func (l *faultInjectListener) Close() error {
	l.closed.Store(true)
	l.once.Do(func() { close(l.closedCh) })
	return l.Listener.Close()
}

func TestPortProxyAcceptErrorHandling(t *testing.T) {
	t.Run("recovers from transient EMFILE ENFILE and ECONNABORTED", func(t *testing.T) {
		backendAddr := startTCPEchoServer(t)
		ln := newFaultInjectListener(t, syscall.EMFILE, syscall.ENFILE, syscall.ECONNABORTED)
		proxy, err := newTCPProxyWithListener(ln, backendAddr)
		if err != nil {
			t.Fatalf("newTCPProxyWithListener failed: %v", err)
		}
		defer func() { _ = proxy.Close() }()

		conn, err := net.DialTimeout("tcp", proxy.Addr().String(), 2*time.Second)
		if err != nil {
			t.Fatalf("dial proxy after transient errors failed: %v", err)
		}
		defer conn.Close()
		if err := conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		msg := []byte("recovered-after-emfile")
		if _, err := conn.Write(msg); err != nil {
			t.Fatalf("write after recovery failed: %v", err)
		}
		buf := make([]byte, len(msg))
		if _, err := io.ReadFull(conn, buf); err != nil {
			t.Fatalf("read after recovery failed: %v", err)
		}
		if !bytes.Equal(buf, msg) {
			t.Fatalf("echo mismatch: got %q want %q", buf, msg)
		}
		if ln.calls.Load() < 4 {
			t.Fatalf("expected at least 4 Accept calls (3 transient errors + 1 conn), got %d", ln.calls.Load())
		}
		if ln.closed.Load() {
			t.Fatal("listener must remain open after transient accept errors")
		}
	})

	t.Run("fatal accept error closes listener without deadlock", func(t *testing.T) {
		ln := newFaultInjectListener(t, fmt.Errorf("simulated fatal accept error"))
		proxy, err := newTCPProxyWithListener(ln, "127.0.0.1:1")
		if err != nil {
			t.Fatalf("newTCPProxyWithListener failed: %v", err)
		}

		select {
		case <-ln.closedCh:
		case <-time.After(time.Second):
			t.Fatal("expected listener to be closed on fatal accept error")
		}
		if !ln.closed.Load() {
			t.Fatal("expected listener closed flag to be true")
		}
		// Close 必须能立即返回而不会与 acceptLoop 死锁。
		if err := proxy.Close(); err != nil {
			t.Fatalf("proxy.Close after fatal accept error failed: %v", err)
		}
	})
}

func TestValidateDistinctNetNSRejectsHostNamespace(t *testing.T) {
	origNS, err := netns.Get()
	if err != nil {
		t.Fatalf("netns.Get failed: %v", err)
	}
	defer func() { _ = origNS.Close() }()

	selfNS, err := netns.GetFromPid(os.Getpid())
	if err != nil {
		t.Fatalf("netns.GetFromPid(self) failed: %v", err)
	}
	defer func() { _ = selfNS.Close() }()

	if err := validateDistinctNetNS(origNS, selfNS, os.Getpid()); err == nil {
		t.Fatal("expected validateDistinctNetNS to reject host network namespace")
	} else if !strings.Contains(err.Error(), "host network namespace") {
		t.Fatalf("unexpected error message: %v", err)
	}

	if err := validateDistinctNetNS(netns.None(), selfNS, os.Getpid()); err == nil {
		t.Fatal("expected error for closed origNS")
	}
	if err := validateDistinctNetNS(origNS, netns.None(), os.Getpid()); err == nil {
		t.Fatal("expected error for closed targetNS")
	}

	// configureContainerNetNS 入口必须再次校验并拒绝与宿主相同的 netns。
	ipNet := &net.IPNet{IP: net.ParseIP("10.88.0.2"), Mask: net.CIDRMask(16, 32)}
	if err := configureContainerNetNS(selfNS, "lo", ipNet, net.ParseIP("10.88.0.1")); err == nil {
		t.Fatal("expected configureContainerNetNS to reject host network namespace")
	} else if !strings.Contains(err.Error(), "host network namespace") {
		t.Fatalf("unexpected configureContainerNetNS error: %v", err)
	}
}

func TestNetworkManagerSetupTeardownConcurrency(t *testing.T) {
	t.Run("teardown cancels blocked setup and waits for rollback", func(t *testing.T) {
		// 使用 /30（仅 1 个可用 IP）验证回滚完全结束后 IPAM 槽位可立即复用。
		nm, err := NewNetworkManager("rltconc", "10.91.0.0/30", appruntime.NewPortAllocator(29400, 29410, true))
		if err != nil {
			t.Fatalf("NewNetworkManager failed: %v", err)
		}
		entered := make(chan struct{})
		allowReturn := make(chan struct{})
		var setupFinished atomic.Bool
		nm.provisionNetFn = func(ctx context.Context, containerID string, pid int, hostName, peerName string, containerIPNet *net.IPNet) (bool, error) {
			close(entered)
			<-ctx.Done()
			<-allowReturn
			return false, ctx.Err()
		}

		setupErrCh := make(chan error, 1)
		go func() {
			_, _, err := nm.Setup(context.Background(), "ctr-block", 12345, nil)
			setupFinished.Store(true)
			setupErrCh <- err
		}()
		<-entered

		teardownDone := make(chan error, 1)
		go func() {
			teardownDone <- nm.Teardown("ctr-block")
		}()

		// Teardown 必须等待仍在回滚中的 Setup 收敛，不能提前返回。
		select {
		case err := <-teardownDone:
			t.Fatalf("Teardown returned before pending Setup finished (err=%v)", err)
		case <-time.After(40 * time.Millisecond):
		}

		close(allowReturn)
		if err := <-teardownDone; err != nil {
			t.Fatalf("Teardown failed: %v", err)
		}
		if !setupFinished.Load() {
			t.Fatal("expected Setup to finish before Teardown returned")
		}
		if err := <-setupErrCh; err == nil {
			t.Fatal("expected canceled Setup to return an error")
		}

		nm.mu.Lock()
		pendingLen, containersLen := len(nm.pending), len(nm.containers)
		nm.mu.Unlock()
		if pendingLen != 0 || containersLen != 0 {
			t.Fatalf("expected clean maps after teardown, pending=%d containers=%d", pendingLen, containersLen)
		}
		reusedIP, err := nm.ipam.Allocate("ctr-after")
		if err != nil {
			t.Fatalf("expected /30 IP to be released after rollback, got: %v", err)
		}
		nm.ipam.Release("ctr-after")
		if reusedIP.String() != "10.91.0.2" {
			t.Fatalf("unexpected reused IP: %s", reusedIP.String())
		}
	})

	t.Run("racing setup with real proxy and teardown leaves no orphan", func(t *testing.T) {
		for iter := 0; iter < 20; iter++ {
			portStart := int32(29600 + iter)
			portAlloc := appruntime.NewPortAllocator(portStart, portStart, true)
			nm, err := NewNetworkManager("rltrace", "10.92.0.0/30", portAlloc)
			if err != nil {
				t.Fatalf("NewNetworkManager failed: %v", err)
			}
			nm.listenHost = "127.0.0.1"
			nm.provisionNetFn = func(ctx context.Context, containerID string, pid int, hostName, peerName string, containerIPNet *net.IPNet) (bool, error) {
				return false, ctx.Err()
			}

			var (
				setupAssigned []domain.PortMapping
				wg            sync.WaitGroup
			)
			start := make(chan struct{})
			wg.Add(2)
			go func() {
				defer wg.Done()
				<-start
				_, assigned, _ := nm.Setup(context.Background(), "ctr-race", 12345, []domain.PortMapping{
					{ContainerPort: 8080, HostPort: 0, Protocol: "tcp"},
				})
				setupAssigned = assigned
			}()
			go func() {
				defer wg.Done()
				<-start
				if err := nm.Teardown("ctr-race"); err != nil {
					t.Errorf("iter %d Teardown failed: %v", iter, err)
				}
			}()
			close(start)
			wg.Wait()

			// 无论竞争先后，最终执行一次幂等 Teardown 后绝不允许残留代理、端口或 IP。
			if err := nm.Teardown("ctr-race"); err != nil {
				t.Fatalf("iter %d final Teardown failed: %v", iter, err)
			}

			nm.mu.Lock()
			pendingLen, containersLen := len(nm.pending), len(nm.containers)
			nm.mu.Unlock()
			if pendingLen != 0 || containersLen != 0 {
				t.Fatalf("iter %d state leak: pending=%d containers=%d", iter, pendingLen, containersLen)
			}

			if len(setupAssigned) == 1 {
				addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(int(setupAssigned[0].HostPort)))
				if c, err := net.DialTimeout("tcp", addr, 100*time.Millisecond); err == nil {
					_ = c.Close()
					t.Fatalf("iter %d orphan tcp proxy still listening on %s", iter, addr)
				}
			}

			if _, err := nm.ipam.Allocate("verify-ip"); err != nil {
				t.Fatalf("iter %d IP leaked after race: %v", iter, err)
			}
			nm.ipam.Release("verify-ip")
			if _, err := portAlloc.Allocate("verify-port", []domain.PortMapping{{ContainerPort: 8080, HostPort: 0, Protocol: "tcp"}}); err != nil {
				t.Fatalf("iter %d port leaked after race: %v", iter, err)
			}
			portAlloc.Release("verify-port")
		}
	})

	t.Run("concurrent teardown waits for first teardown to complete", func(t *testing.T) {
		nm, err := NewNetworkManager("rltdw", "10.93.0.0/30", appruntime.NewPortAllocator(29500, 29510, true))
		if err != nil {
			t.Fatalf("NewNetworkManager failed: %v", err)
		}
		const id = "ctr-td-wait"
		if _, err := nm.ipam.Allocate(id); err != nil {
			t.Fatalf("seed ipam failed: %v", err)
		}
		ln := newBlockingCloseListener(t)
		proxy, err := newTCPProxyWithListener(ln, "127.0.0.1:1")
		if err != nil {
			t.Fatalf("newTCPProxyWithListener failed: %v", err)
		}
		nm.mu.Lock()
		nm.containers[id] = &containerNetState{
			hostVeth: "",
			ip:       "10.93.0.2",
			proxies:  []*tcpProxy{proxy},
		}
		nm.mu.Unlock()

		td1Done := make(chan error, 1)
		go func() {
			td1Done <- nm.Teardown(id)
		}()
		select {
		case <-ln.enteredClose:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for first Teardown to start closing proxy")
		}

		td2Done := make(chan error, 1)
		go func() {
			td2Done <- nm.Teardown(id)
		}()
		// 首个 Teardown 尚未完成资源释放，第二个并发 Teardown 必须阻塞等待而不能提前返回 nil。
		select {
		case err := <-td2Done:
			t.Fatalf("second Teardown returned before first finished (err=%v)", err)
		case <-time.After(60 * time.Millisecond):
		}

		close(ln.releaseClose)
		if err := <-td1Done; err != nil {
			t.Fatalf("first Teardown failed: %v", err)
		}
		if err := <-td2Done; err != nil {
			t.Fatalf("second Teardown failed: %v", err)
		}

		nm.mu.Lock()
		tdLen := len(nm.tearingDown)
		nm.mu.Unlock()
		if tdLen != 0 {
			t.Fatalf("expected empty tearingDown map, got %d", tdLen)
		}
		reusedIP, err := nm.ipam.Allocate("ctr-after-td")
		if err != nil {
			t.Fatalf("expected /30 IP released after teardowns completed, got: %v", err)
		}
		nm.ipam.Release("ctr-after-td")
		if reusedIP.String() != "10.93.0.2" {
			t.Fatalf("unexpected reused IP: %s", reusedIP.String())
		}
	})

	t.Run("concurrent setup waits for in-flight teardown before allocating", func(t *testing.T) {
		nm, err := NewNetworkManager("rltsutd", "10.94.0.0/30", appruntime.NewPortAllocator(29520, 29530, true))
		if err != nil {
			t.Fatalf("NewNetworkManager failed: %v", err)
		}
		const id = "ctr-su-td"
		if _, err := nm.ipam.Allocate(id); err != nil {
			t.Fatalf("seed ipam failed: %v", err)
		}
		ln := newBlockingCloseListener(t)
		proxy, err := newTCPProxyWithListener(ln, "127.0.0.1:1")
		if err != nil {
			t.Fatalf("newTCPProxyWithListener failed: %v", err)
		}
		nm.mu.Lock()
		nm.containers[id] = &containerNetState{
			hostVeth: "",
			ip:       "10.94.0.2",
			proxies:  []*tcpProxy{proxy},
		}
		nm.mu.Unlock()

		var enteredProvision atomic.Bool
		nm.provisionNetFn = func(ctx context.Context, containerID string, pid int, hostName, peerName string, containerIPNet *net.IPNet) (bool, error) {
			enteredProvision.Store(true)
			return false, nil
		}

		tdDone := make(chan error, 1)
		go func() {
			tdDone <- nm.Teardown(id)
		}()
		select {
		case <-ln.enteredClose:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for Teardown to enter proxy close")
		}

		// 等待中的 Setup 若 ctx 超时，应立即返回 ctx.Err() 而不会阻塞到 Teardown 结束。
		cancelCtx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancel()
		if _, _, err := nm.Setup(cancelCtx, id, 12345, nil); err == nil {
			t.Fatal("expected canceled Setup waiting on tearingDown to return error")
		}

		setupResCh := make(chan struct {
			ip  string
			err error
		}, 1)
		go func() {
			ip, _, err := nm.Setup(context.Background(), id, 12345, nil)
			setupResCh <- struct {
				ip  string
				err error
			}{ip: ip, err: err}
		}()

		select {
		case res := <-setupResCh:
			t.Fatalf("Setup completed before Teardown finished (ip=%s err=%v)", res.ip, res.err)
		case <-time.After(60 * time.Millisecond):
		}
		if enteredProvision.Load() {
			t.Fatal("Setup entered provisionNetFn while Teardown was still in progress")
		}

		close(ln.releaseClose)
		if err := <-tdDone; err != nil {
			t.Fatalf("Teardown failed: %v", err)
		}
		res := <-setupResCh
		if res.err != nil {
			t.Fatalf("Setup after Teardown failed: %v", res.err)
		}
		if res.ip != "10.94.0.2" {
			t.Fatalf("unexpected IP assigned after Teardown: got %q want %q", res.ip, "10.94.0.2")
		}
		if !enteredProvision.Load() {
			t.Fatal("expected Setup to execute provisionNetFn after Teardown completed")
		}

		nm.mu.Lock()
		_, exists := nm.containers[id]
		tdLen := len(nm.tearingDown)
		nm.mu.Unlock()
		if !exists || tdLen != 0 {
			t.Fatalf("unexpected state after Setup following Teardown: exists=%v tearingDown=%d", exists, tdLen)
		}
		// 新 Setup 分配的 /30 IP 不得被旧 Teardown 尾部释放破坏。
		if _, err := nm.ipam.Allocate("should-exhaust"); err == nil {
			t.Fatal("expected /30 pool to stay exhausted because new Setup owns 10.94.0.2")
		}
	})
}

type blockingCloseListener struct {
	net.Listener
	enteredClose chan struct{}
	releaseClose chan struct{}
	once         sync.Once
}

func newBlockingCloseListener(t *testing.T) *blockingCloseListener {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp for blocking closer: %v", err)
	}
	return &blockingCloseListener{
		Listener:     ln,
		enteredClose: make(chan struct{}),
		releaseClose: make(chan struct{}),
	}
}

func (l *blockingCloseListener) Close() error {
	l.once.Do(func() { close(l.enteredClose) })
	<-l.releaseClose
	return l.Listener.Close()
}

func hasRequiredNetCapsForTest() bool {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return false
	}
	for _, line := range strings.Split(string(data), "\n") {
		if !strings.HasPrefix(line, "CapEff:") {
			continue
		}
		hexVal := strings.TrimSpace(strings.TrimPrefix(line, "CapEff:"))
		mask, err := strconv.ParseUint(hexVal, 16, 64)
		if err != nil {
			return false
		}
		// CAP_SYS_ADMIN 对应 bit 21，CAP_NET_ADMIN 对应 bit 12。
		return (mask&(1<<21)) != 0 && (mask&(1<<12)) != 0
	}
	return false
}

func TestNetworkSetupPrivileged(t *testing.T) {
	// 子进程仅占位并持有独立 CLONE_NEWNET，直到父进程关闭 stdin 后退出。
	if os.Getenv("TEST_NETNS_CHILD") == "1" {
		_, _ = io.Copy(io.Discard, os.Stdin)
		return
	}

	if !hasRequiredNetCapsForTest() {
		t.Skip("requires CAP_SYS_ADMIN")
	}

	bridgeName := fmt.Sprintf("rlt%d", os.Getpid()%100000)
	containerID := fmt.Sprintf("net-test-%d", os.Getpid())
	nm, err := NewNetworkManager(bridgeName, "10.199.0.0/24", appruntime.NewPortAllocator(28000, 28100, true))
	if err != nil {
		t.Fatalf("NewNetworkManager failed: %v", err)
	}
	t.Cleanup(func() {
		_ = nm.Teardown(containerID)
		if br, err := netlink.LinkByName(bridgeName); err == nil {
			_ = netlink.LinkDel(br)
		}
	})

	cmd := exec.Command(os.Args[0], "-test.run=^TestNetworkSetupPrivileged$")
	cmd.Env = append(os.Environ(), "TEST_NETNS_CHILD=1")
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags: syscall.CLONE_NEWNET,
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start netns child failed: %v", err)
	}
	t.Cleanup(func() {
		_ = stdin.Close()
		_ = cmd.Wait()
	})

	ip, assigned, err := nm.Setup(context.Background(), containerID, cmd.Process.Pid, []domain.PortMapping{
		{ContainerPort: 8080, HostPort: 0, Protocol: "tcp"},
	})
	if err != nil {
		t.Fatalf("NetworkManager.Setup failed: %v", err)
	}
	if !strings.HasPrefix(ip, "10.199.0.") || ip == "10.199.0.0" || ip == "10.199.0.1" {
		t.Fatalf("unexpected container IP %q", ip)
	}
	if len(assigned) != 1 || assigned[0].HostPort == 0 {
		t.Fatalf("unexpected assigned ports: %+v", assigned)
	}

	// 进入子进程 netns 验证 eth0 与 IP 配置已生效。
	runtime.LockOSThread()
	origNS, err := netns.Get()
	if err != nil {
		runtime.UnlockOSThread()
		t.Fatal(err)
	}
	targetNS, err := netns.GetFromPid(cmd.Process.Pid)
	if err != nil {
		_ = origNS.Close()
		runtime.UnlockOSThread()
		t.Fatal(err)
	}
	if err := netns.Set(targetNS); err != nil {
		_ = targetNS.Close()
		_ = origNS.Close()
		runtime.UnlockOSThread()
		t.Fatal(err)
	}
	eth0, linkErr := netlink.LinkByName("eth0")
	var (
		addrs  []netlink.Addr
		routes []netlink.Route
		ethUp  bool
	)
	if linkErr == nil {
		ethUp = eth0.Attrs().Flags&net.FlagUp != 0
		addrs, linkErr = netlink.AddrList(eth0, netlink.FAMILY_V4)
	}
	if linkErr == nil {
		routes, linkErr = netlink.RouteList(eth0, netlink.FAMILY_V4)
	}
	restoreErr := netns.Set(origNS)
	_ = targetNS.Close()
	_ = origNS.Close()
	if restoreErr == nil {
		runtime.UnlockOSThread()
	} else {
		t.Fatalf("failed to restore host netns: %v", restoreErr)
	}
	if linkErr != nil {
		t.Fatalf("verify eth0 inside container netns failed: %v", linkErr)
	}
	if !ethUp {
		t.Fatalf("expected container eth0 to be UP")
	}
	foundIP := false
	for _, a := range addrs {
		if a.IP.String() == ip {
			foundIP = true
			break
		}
	}
	if !foundIP {
		t.Fatalf("container eth0 missing assigned IP %s, got %+v", ip, addrs)
	}
	foundDefaultRoute := false
	for _, r := range routes {
		if (r.Dst == nil || r.Dst.IP.Equal(net.IPv4zero)) && r.Gw.Equal(net.ParseIP("10.199.0.1")) {
			foundDefaultRoute = true
			break
		}
	}
	if !foundDefaultRoute {
		t.Fatalf("container eth0 missing default route via 10.199.0.1, got %+v", routes)
	}

	if err := nm.Teardown(containerID); err != nil {
		t.Fatalf("Teardown failed: %v", err)
	}
	if err := nm.Teardown(containerID); err != nil {
		t.Fatalf("second Teardown should be idempotent, got: %v", err)
	}
	hostVeth, _ := vethPairNames(bridgeName, containerID)
	if _, err := netlink.LinkByName(hostVeth); err == nil {
		t.Fatalf("expected host veth %s to be deleted after Teardown", hostVeth)
	} else if !isLinkNotFound(err) {
		t.Fatalf("unexpected error checking host veth %s: %v", hostVeth, err)
	}
}
