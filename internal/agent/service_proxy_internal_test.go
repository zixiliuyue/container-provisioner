package agent

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"
)

type fakeUDPConn struct {
	mu        sync.Mutex
	writes    []string
	closed    bool
	writeHook func(p []byte) (int, error)
}

func (c *fakeUDPConn) Read(_ []byte) (int, error) { return 0, net.ErrClosed }
func (c *fakeUDPConn) LocalAddr() net.Addr {
	return &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 40000}
}
func (c *fakeUDPConn) RemoteAddr() net.Addr {
	return &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 40001}
}
func (c *fakeUDPConn) SetDeadline(_ time.Time) error      { return nil }
func (c *fakeUDPConn) SetReadDeadline(_ time.Time) error  { return nil }
func (c *fakeUDPConn) SetWriteDeadline(_ time.Time) error { return nil }

func (c *fakeUDPConn) Write(p []byte) (int, error) {
	if c.writeHook != nil {
		return c.writeHook(p)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return 0, net.ErrClosed
	}
	c.writes = append(c.writes, string(p))
	return len(p), nil
}

func (c *fakeUDPConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	return nil
}

func TestServiceProxyUDPFailoverSkipsStaleSnapshotCandidate(t *testing.T) {
	stalePC, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen stale udp backend: %v", err)
	}
	defer stalePC.Close()

	livePC, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen live udp backend: %v", err)
	}
	defer livePC.Close()

	staleHit := make(chan string, 1)
	go func() {
		buf := make([]byte, 128)
		if n, _, readErr := stalePC.ReadFrom(buf); readErr == nil {
			staleHit <- string(buf[:n])
		}
	}()

	liveHit := make(chan string, 1)
	go func() {
		buf := make([]byte, 128)
		if n, _, readErr := livePC.ReadFrom(buf); readErr == nil {
			liveHit <- string(buf[:n])
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	l := &proxyListener{
		ctx:         ctx,
		cancel:      cancel,
		dialTimeout: 200 * time.Millisecond,
		udpIdle:     200 * time.Millisecond,
		tcpConns:    make(map[net.Conn]struct{}),
		udpSess:     make(map[string]*udpSession),
	}
	// 快照已移除 stalePC，仅保留 livePC。
	l.endpoints.Store(&endpointSet{targets: []string{livePC.LocalAddr().String()}})

	oldConn := &fakeUDPConn{}
	sessKey := "127.0.0.1:50000"
	sess := &udpSession{
		clientAddr:      &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 50000},
		backendAddr:     "127.0.0.1:1",
		backendConn:     oldConn,
		firstPayload:    []byte("replay-me"),
		fallbackTargets: []string{stalePC.LocalAddr().String(), livePC.LocalAddr().String()},
	}
	l.udpSess[sessKey] = sess

	nextConn, ok := l.failoverUDPSession(sessKey, sess, oldConn)
	if !ok || nextConn == nil {
		t.Fatalf("expected failoverUDPSession to succeed via live backend, got ok=%v conn=%v", ok, nextConn)
	}
	defer nextConn.Close()

	if sess.backendAddr != livePC.LocalAddr().String() {
		t.Fatalf("sess.backendAddr = %q, want %q", sess.backendAddr, livePC.LocalAddr().String())
	}
	select {
	case msg := <-liveHit:
		if msg != "replay-me" {
			t.Fatalf("live backend got %q, want replay-me", msg)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for live backend to receive replayed payload")
	}
	select {
	case msg := <-staleHit:
		t.Fatalf("stale removed backend must not receive failover packet, got %q", msg)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestServiceProxyUDPForwardRetriesSwappedFailoverConn(t *testing.T) {
	liveAddr := "127.0.0.1:49999"
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	l := &proxyListener{
		ctx:         ctx,
		cancel:      cancel,
		dialTimeout: 200 * time.Millisecond,
		udpIdle:     200 * time.Millisecond,
		tcpConns:    make(map[net.Conn]struct{}),
		udpSess:     make(map[string]*udpSession),
	}
	l.endpoints.Store(&endpointSet{targets: []string{liveAddr}})

	clientAddr := &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 50001}
	sessKey := clientAddr.String()
	newConn := &fakeUDPConn{}
	var sess *udpSession
	oldConn := &fakeUDPConn{}
	oldConn.writeHook = func(_ []byte) (int, error) {
		// 精确模拟并发 failoverUDPSession 在 oldConn.Write 返回失败前已切换到 newConn。
		l.mu.Lock()
		sess.backendConn = newConn
		sess.backendAddr = liveAddr
		l.mu.Unlock()
		_ = oldConn.Close()
		return 0, net.ErrClosed
	}
	sess = &udpSession{
		clientAddr:  clientAddr,
		backendAddr: liveAddr,
		backendConn: oldConn,
	}
	l.udpSess[sessKey] = sess

	l.forwardUDPDatagram(clientAddr, []byte("pkt-after-swap"))

	newConn.mu.Lock()
	gotWrites := append([]string(nil), newConn.writes...)
	newClosed := newConn.closed
	newConn.mu.Unlock()

	if newClosed {
		t.Fatal("failed-over backendConn must not be closed by concurrent packet hitting old socket")
	}
	if len(gotWrites) != 1 || gotWrites[0] != "pkt-after-swap" {
		t.Fatalf("newConn.writes = %v, want [pkt-after-swap]", gotWrites)
	}
	l.mu.Lock()
	curSess := l.udpSess[sessKey]
	curConn := curSess.backendConn
	l.mu.Unlock()
	if curSess != sess || curConn != newConn {
		t.Fatalf("expected session to keep failed-over newConn, got sameSess=%v sameConn=%v", curSess == sess, curConn == newConn)
	}
}
