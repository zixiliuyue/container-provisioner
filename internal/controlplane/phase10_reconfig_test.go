package controlplane

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"github.com/zixiliuyue/container-provisioner/internal/store"
	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

func boolPtr(v bool) *bool { return &v }

// TestControlPlaneCertReloaderOwnedAndExternal 验证：
// 1) New 内部创建的 CertReloader 在未调用 Start 时直接 Stop 不泄露后台 goroutine；
// 2) ServeListener 期间内部 reloader 会自动监听并热轮换服务端证书，且 TLS.ServerName 不误覆盖 Agent 目标 SAN；
// 3) 外部传入 cfg.TLS.Reloader 时 Stop() 仅注销控制面回调而绝不关闭调用方持有的 reloader。
func TestControlPlaneCertReloaderOwnedAndExternal(t *testing.T) {
	pki1 := tlsx.GenerateTestPKI(t, []string{"m1"}, []string{"node-1"}, []string{"127.0.0.1"})
	m1 := pki1.MasterCerts["m1"]

	// 子场景 A：仅 New+Stop（不启动 ServeListener），验证不会误启 watch 或报错。
	solo, err := New(Config{
		ListenAddr: "127.0.0.1:0",
		DataDir:    t.TempDir(),
		TLS: &tlsx.Config{
			CAFile:            pki1.CACertPath,
			CertFile:          m1.CertPath,
			KeyFile:           m1.KeyPath,
			ServerName:        "master-peer.local",
			RequireClientCert: true,
		},
		TLSReloadInterval: 20 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("New(owned reloader): %v", err)
	}
	if !solo.tlsReloaderOwned || solo.tlsReloader == nil {
		t.Fatalf("expected owned tlsReloader initialized, got owned=%v reloader=%v", solo.tlsReloaderOwned, solo.tlsReloader)
	}
	// AgentServerName 为空时即便 TLS.ServerName 设为 master-peer.local，回连 Agent 仍须按 targetAddr 校验 SAN。
	agentCert, err := tls.LoadX509KeyPair(m1.CertPath, m1.KeyPath)
	if err != nil {
		t.Fatalf("load agent cert: %v", err)
	}
	agentLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen agent: %v", err)
	}
	agentGS := apiv1.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{agentCert},
		NextProtos:   []string{"h2"},
	})))
	go func() { _ = agentGS.Serve(agentLis) }()
	t.Cleanup(func() {
		agentGS.Stop()
		_ = agentLis.Close()
	})

	opts, err := solo.agentDialOpts(agentLis.Addr().String())
	if err != nil {
		t.Fatalf("agentDialOpts: %v", err)
	}
	probeCtx, probeCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer probeCancel()
	agentConn, err := apiv1.Dial(probeCtx, agentLis.Addr().String(), opts...)
	if err != nil {
		t.Fatalf("apiv1.Dial(agent): %v", err)
	}
	t.Cleanup(func() { _ = agentConn.Close() })
	// 通过真实 gRPC 调用触发 TLS 握手：若 TLS.ServerName=master-peer.local 泄漏到 Agent 拨号，这里会因 SAN 不匹配失败。
	// 握手成功后未注册方法会返回 codes.Unimplemented。
	err = agentConn.Invoke(probeCtx, "/probe/Ping", &apiv1.ClusterStatusReq{}, &apiv1.ClusterStatusResp{})
	if status.Code(err) != codes.Unimplemented {
		t.Fatalf("expected Agent TLS handshake to succeed against 127.0.0.1 SAN (got Unimplemented), got %v", err)
	}
	solo.Stop()

	// 子场景 B：运行中的 gRPC 服务端通过内部 reloader 自动感知磁盘证书替换并完成握手热轮换。
	dir := t.TempDir()
	caFile := filepath.Join(dir, "ca.crt")
	certFile := filepath.Join(dir, "server.crt")
	keyFile := filepath.Join(dir, "server.key")
	copyTestFile(t, pki1.CACertPath, caFile)
	copyTestFile(t, m1.CertPath, certFile)
	copyTestFile(t, m1.KeyPath, keyFile)

	// 预先用同一 CA 签发第二张不同序列号的服务端证书用于原地轮换。
	pki2 := tlsx.GenerateTestPKI(t, []string{"m1"}, nil, []string{"127.0.0.1"})
	serial1 := readCertSerial(t, certFile)
	serial2 := readCertSerial(t, pki2.MasterCerts["m1"].CertPath)
	if serial1 == serial2 {
		t.Fatal("expected distinct cert serials for rotation test")
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv, err := New(Config{
		ListenAddr: lis.Addr().String(),
		DataDir:    t.TempDir(),
		TLS: &tlsx.Config{
			CAFile:            caFile,
			CertFile:          certFile,
			KeyFile:           keyFile,
			RequireClientCert: true,
		},
		TLSReloadInterval: 30 * time.Millisecond,
	})
	if err != nil {
		_ = lis.Close()
		t.Fatalf("New(live reload): %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- srv.ServeListener(ctx, lis)
	}()
	t.Cleanup(func() {
		cancel()
		srv.Stop()
		_ = lis.Close()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
		}
	})

	cliCert1, err := tls.LoadX509KeyPair(pki1.CLICert.CertPath, pki1.CLICert.KeyPath)
	if err != nil {
		t.Fatalf("load cli cert1: %v", err)
	}
	pool1 := loadTestPool(t, pki1.CACertPath)
	gotSerial1 := dialPeerCertSerial(t, lis.Addr().String(), &tls.Config{
		Certificates: []tls.Certificate{cliCert1},
		RootCAs:      pool1,
		ServerName:   "127.0.0.1",
	})
	if gotSerial1 != serial1 {
		t.Fatalf("initial server cert serial = %s, want %s", gotSerial1, serial1)
	}

	// 同时轮换 CA/Cert/Key，验证服务端通过后台 ticker 自动重载新凭据。
	copyTestFile(t, pki2.CACertPath, caFile)
	copyTestFile(t, pki2.MasterCerts["m1"].CertPath, certFile)
	copyTestFile(t, pki2.MasterCerts["m1"].KeyPath, keyFile)

	cliCert2, err := tls.LoadX509KeyPair(pki2.CLICert.CertPath, pki2.CLICert.KeyPath)
	if err != nil {
		t.Fatalf("load cli cert2: %v", err)
	}
	pool2 := loadTestPool(t, pki2.CACertPath)
	waitUntilHA(t, 3*time.Second, "server serves rotated cert", func() bool {
		conn, dialErr := tls.DialWithDialer(&net.Dialer{Timeout: 300 * time.Millisecond}, "tcp", lis.Addr().String(), &tls.Config{
			Certificates: []tls.Certificate{cliCert2},
			RootCAs:      pool2,
			ServerName:   "127.0.0.1",
		})
		if dialErr != nil {
			return false
		}
		defer conn.Close()
		state := conn.ConnectionState()
		return len(state.PeerCertificates) > 0 && state.PeerCertificates[0].SerialNumber.String() == serial2
	})

	// 子场景 C：外部传入 Reloader 时 Stop() 绝不能关闭调用方的 reloader。
	extDir := t.TempDir()
	extCA := filepath.Join(extDir, "ca.crt")
	extCert := filepath.Join(extDir, "server.crt")
	extKey := filepath.Join(extDir, "server.key")
	copyTestFile(t, pki1.CACertPath, extCA)
	copyTestFile(t, m1.CertPath, extCert)
	copyTestFile(t, m1.KeyPath, extKey)

	extReloader, err := tlsx.NewCertReloader(tlsx.Config{
		CAFile:            extCA,
		CertFile:          extCert,
		KeyFile:           extKey,
		RequireClientCert: true,
	})
	if err != nil {
		t.Fatalf("NewCertReloader(ext): %v", err)
	}
	t.Cleanup(func() { _ = extReloader.Close() })

	var extChanges atomic.Int32
	unregExt := extReloader.AddOnChange(func() { extChanges.Add(1) })
	defer unregExt()

	extSrv, err := New(Config{
		ListenAddr: "127.0.0.1:0",
		DataDir:    t.TempDir(),
		TLS: &tlsx.Config{
			CAFile:            extCA,
			CertFile:          extCert,
			KeyFile:           extKey,
			RequireClientCert: true,
			Reloader:          extReloader,
		},
	})
	if err != nil {
		t.Fatalf("New(ext reloader): %v", err)
	}
	if extSrv.tlsReloaderOwned {
		t.Fatal("expected external reloader NOT owned by Server")
	}
	extSrv.Stop()

	// Server.Stop() 后外部 reloader 必须仍可正常 Reload 并触发外部回调。
	copyTestFile(t, pki2.CACertPath, extCA)
	copyTestFile(t, pki2.MasterCerts["m1"].CertPath, extCert)
	copyTestFile(t, pki2.MasterCerts["m1"].KeyPath, extKey)
	changed, err := extReloader.Reload()
	if err != nil || !changed {
		t.Fatalf("expected external reloader to stay alive after Server.Stop, changed=%v err=%v", changed, err)
	}
	if extChanges.Load() != 1 {
		t.Fatalf("expected external callback called once, got %d", extChanges.Load())
	}
}

// TestControlPlaneServeListenerScopesCertReloaderWatch 验证内部 CertReloader 监听严格绑定单次 ServeListener 生命周期：
// 1) listener 关闭导致 ServeListener 退出后，即使调用方 ctx 未取消且未调用 Stop()，后台 watcher 也已停止（磁盘轮换触发 0 次回调）；
// 2) 同一 Server 再次调用 ServeListener 时可重新启动 watcher 并自动感知新凭据。
func TestControlPlaneServeListenerScopesCertReloaderWatch(t *testing.T) {
	pki1 := tlsx.GenerateTestPKI(t, []string{"m1"}, nil, []string{"127.0.0.1"})
	pki2 := tlsx.GenerateTestPKI(t, []string{"m1"}, nil, []string{"127.0.0.1"})
	m1 := pki1.MasterCerts["m1"]

	dir := t.TempDir()
	caFile := filepath.Join(dir, "ca.crt")
	certFile := filepath.Join(dir, "server.crt")
	keyFile := filepath.Join(dir, "server.key")
	copyTestFile(t, pki1.CACertPath, caFile)
	copyTestFile(t, m1.CertPath, certFile)
	copyTestFile(t, m1.KeyPath, keyFile)

	serial1 := readCertSerial(t, certFile)
	serial2 := readCertSerial(t, pki2.MasterCerts["m1"].CertPath)
	if serial1 == serial2 {
		t.Fatal("expected distinct cert serials for rotation test")
	}

	lis1, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen 1: %v", err)
	}
	srv, err := New(Config{
		ListenAddr: lis1.Addr().String(),
		DataDir:    t.TempDir(),
		TLS: &tlsx.Config{
			CAFile:            caFile,
			CertFile:          certFile,
			KeyFile:           keyFile,
			RequireClientCert: true,
		},
		TLSReloadInterval: 20 * time.Millisecond,
	})
	if err != nil {
		_ = lis1.Close()
		t.Fatalf("New: %v", err)
	}
	var changes atomic.Int32
	unreg := srv.tlsReloader.AddOnChange(func() { changes.Add(1) })
	defer unreg()

	ctx, cancel := context.WithCancel(context.Background())
	var lis2 net.Listener
	done1 := make(chan error, 1)
	done2 := make(chan error, 1)
	var started2 atomic.Bool
	t.Cleanup(func() {
		cancel()
		srv.Stop()
		_ = lis1.Close()
		if lis2 != nil {
			_ = lis2.Close()
		}
		select {
		case <-done1:
		case <-time.After(3 * time.Second):
		}
		if started2.Load() {
			select {
			case <-done2:
			case <-time.After(3 * time.Second):
			}
		}
	})

	go func() {
		done1 <- srv.ServeListener(ctx, lis1)
	}()

	cliCert1, err := tls.LoadX509KeyPair(pki1.CLICert.CertPath, pki1.CLICert.KeyPath)
	if err != nil {
		t.Fatalf("load cli cert1: %v", err)
	}
	pool1 := loadTestPool(t, pki1.CACertPath)
	if got := dialPeerCertSerial(t, lis1.Addr().String(), &tls.Config{
		Certificates: []tls.Certificate{cliCert1},
		RootCAs:      pool1,
		ServerName:   "127.0.0.1",
	}); got != serial1 {
		t.Fatalf("initial server cert serial = %s, want %s", got, serial1)
	}

	// 仅关闭 listener 使 ServeListener 返回，保持 ctx 存活且不调用 srv.Stop()。
	_ = lis1.Close()
	select {
	case <-done1:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for first ServeListener to exit")
	}
	if ctx.Err() != nil {
		t.Fatalf("expected caller ctx still alive, got %v", ctx.Err())
	}

	// 等待已取消的 watcher 协程收敛后再原地轮换凭据，验证退出后不再触发后台重载。
	time.Sleep(50 * time.Millisecond)
	copyTestFile(t, pki2.CACertPath, caFile)
	copyTestFile(t, pki2.MasterCerts["m1"].CertPath, certFile)
	copyTestFile(t, pki2.MasterCerts["m1"].KeyPath, keyFile)

	time.Sleep(150 * time.Millisecond)
	if got := changes.Load(); got != 0 {
		t.Fatalf("expected 0 reloads after ServeListener returned (before ctx cancel/Stop), got %d", got)
	}

	// 再次调用 ServeListener 必须可重新启动 watcher 并自动加载新凭据。
	lis2, err = net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen 2: %v", err)
	}
	started2.Store(true)
	go func() {
		done2 <- srv.ServeListener(ctx, lis2)
	}()

	cliCert2, err := tls.LoadX509KeyPair(pki2.CLICert.CertPath, pki2.CLICert.KeyPath)
	if err != nil {
		t.Fatalf("load cli cert2: %v", err)
	}
	pool2 := loadTestPool(t, pki2.CACertPath)
	waitUntilHA(t, 3*time.Second, "restarted ServeListener resumes CertReloader watch and serves rotated cert", func() bool {
		if changes.Load() != 1 {
			return false
		}
		conn, dialErr := tls.DialWithDialer(&net.Dialer{Timeout: 300 * time.Millisecond}, "tcp", lis2.Addr().String(), &tls.Config{
			Certificates: []tls.Certificate{cliCert2},
			RootCAs:      pool2,
			ServerName:   "127.0.0.1",
		})
		if dialErr != nil {
			return false
		}
		defer conn.Close()
		state := conn.ConnectionState()
		return len(state.PeerCertificates) > 0 && state.PeerCertificates[0].SerialNumber.String() == serial2
	})
}

// TestControlPlaneClusterReconfigRPCsAndRBAC 验证：
// 1) 单机模式调用 AddClusterMember/RemoveClusterMember fail-closed 返回 FailedPrecondition；
// 2) 3 节点 mTLS Raft 集群在线扩容至 4 节点再缩回 3 节点，参数校验、重复添加、未找到、Follower 重定向与审计事件完整；
// 3) 启用 RBAC 后严格按 ResourceCluster (create/delete) 授权，且不额外要求 ResourceNodes get 权限。
func TestControlPlaneClusterReconfigRPCsAndRBAC(t *testing.T) {
	// 1. 单机模式拒绝成员变更。
	solo, err := New(Config{
		ListenAddr: "127.0.0.1:0",
		DataDir:    t.TempDir(),
	})
	if err != nil {
		t.Fatalf("New(solo): %v", err)
	}
	defer solo.Stop()
	if _, err := solo.AddClusterMember(context.Background(), &apiv1.AddClusterMemberReq{NodeID: "m2", Address: "127.0.0.1:2"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("standalone AddClusterMember code = %v, want FailedPrecondition", status.Code(err))
	}
	if _, err := solo.RemoveClusterMember(context.Background(), &apiv1.RemoveClusterMemberReq{NodeID: "m2"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("standalone RemoveClusterMember code = %v, want FailedPrecondition", status.Code(err))
	}

	// 2. 3->4->3 真实 mTLS Raft 集群成员变更与 RBAC 校验。
	ids := []string{"m1", "m2", "m3"}
	pki := tlsx.GenerateTestPKI(t, []string{"m1", "m2", "m3", "m4"}, nil, []string{"127.0.0.1"})
	// 额外签发具备不同 RBAC 授权的 CLI 证书。
	adminCert := issueTestClientCert(t, pki, "cluster-admin-cn", tlsx.RoleCLI)
	addOnlyCert := issueTestClientCert(t, pki, "cluster-adder", tlsx.RoleCLI)
	noPermCert := issueTestClientCert(t, pki, "cluster-viewer", tlsx.RoleCLI)

	listeners := make([]net.Listener, len(ids))
	peers := make([]raft.Peer, len(ids))
	for i, id := range ids {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen %s: %v", id, err)
		}
		listeners[i] = lis
		peers[i] = raft.Peer{ID: id, Address: lis.Addr().String()}
	}

	nodes := make([]*raftHANode, len(ids))
	for i, id := range ids {
		pair := pki.MasterCerts[id]
		tlsCfg := &tlsx.Config{
			CAFile:            pki.CACertPath,
			CertFile:          pair.CertPath,
			KeyFile:           pair.KeyPath,
			RequireClientCert: true,
			AllowedClientOUs:  []string{tlsx.RoleMaster, tlsx.RoleAgent, tlsx.RoleCLI},
		}
		srv, err := New(Config{
			NodeID:                id,
			Peers:                 peers,
			ListenAddr:            listeners[i].Addr().String(),
			DataDir:               t.TempDir(),
			Strategy:              domain.StrategyBinPack,
			HeartbeatInterval:     100 * time.Millisecond,
			LeaseTTL:              3 * time.Second,
			ReconcileInterval:     100 * time.Millisecond,
			SnapshotThreshold:     64,
			RaftElectionTimeout:   300 * time.Millisecond,
			RaftHeartbeatInterval: 75 * time.Millisecond,
			TLS:                   tlsCfg,
			RBAC: RBACConfig{
				Enabled:                true,
				BootstrapClusterAdmins: []string{"cluster-admin-cn"},
			},
		})
		if err != nil {
			t.Fatalf("New(%s): %v", id, err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func(s *Server, l net.Listener) { done <- s.ServeListener(ctx, l) }(srv, listeners[i])
		nodes[i] = &raftHANode{id: id, addr: listeners[i].Addr().String(), lis: listeners[i], srv: srv, cancel: cancel, done: done, tlsCfg: tlsCfg}
	}
	var node4 *raftHANode
	t.Cleanup(func() {
		if node4 != nil {
			node4.stop()
		}
		for _, n := range nodes {
			if n != nil {
				n.stop()
			}
		}
	})

	cluster := &raftHACluster{t: t, pki: pki, nodes: nodes}
	leader := cluster.waitLeader("", 5*time.Second)
	var follower *raftHANode
	for _, n := range nodes {
		if n.id != leader.id {
			follower = n
			break
		}
	}

	dialAs := func(addr string, cert tlsx.CertKeyPair) apiv1.ControlPlaneServiceClient {
		t.Helper()
		opt, err := tlsx.NewGRPCDialOption(tlsx.Config{
			CAFile:   pki.CACertPath,
			CertFile: cert.CertPath,
			KeyFile:  cert.KeyPath,
		}, addr)
		if err != nil {
			t.Fatalf("dial opt: %v", err)
		}
		dialCtx, dialCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer dialCancel()
		conn, err := apiv1.Dial(dialCtx, addr, opt)
		if err != nil {
			t.Fatalf("apiv1.Dial: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		return apiv1.NewControlPlaneServiceClient(conn)
	}

	adminLeader := dialAs(leader.addr, adminCert)
	adminFollower := dialAs(follower.addr, adminCert)
	adderLeader := dialAs(leader.addr, addOnlyCert)
	viewerLeader := dialAs(leader.addr, noPermCert)

	// 赋予 cluster-adder 仅 cluster create 权限（刻意不授予 nodes get 或 cluster delete）。
	roleResp, err := adminLeader.ApplyRole(context.Background(), &apiv1.ApplyRoleReq{
		Role: domain.RoleRecord{
			Name:          "cluster-adder-role",
			IsClusterRole: true,
			Rules: []domain.PolicyRule{{
				Resources: []string{domain.ResourceCluster},
				Verbs:     []string{domain.VerbCreate},
			}},
		},
	})
	if err != nil {
		t.Fatalf("ApplyRole: %v", err)
	}
	if _, err := adminLeader.ApplyRoleBinding(context.Background(), &apiv1.ApplyRoleBindingReq{
		RoleBinding: domain.RoleBindingRecord{
			Name:             "cluster-adder-binding",
			RoleRef:          roleResp.Role.ID,
			RoleIsCluster:    true,
			IsClusterBinding: true,
			Subjects:         []domain.SubjectRef{{Kind: domain.SubjectUser, Name: "cluster-adder"}},
		},
	}); err != nil {
		t.Fatalf("ApplyRoleBinding: %v", err)
	}

	// Follower 调用必须返回 FailedPrecondition（携带 LeaderHint）。
	if _, err := adminFollower.AddClusterMember(context.Background(), &apiv1.AddClusterMemberReq{NodeID: "m4", Address: "127.0.0.1:1"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("follower AddClusterMember code = %v, want FailedPrecondition", status.Code(err))
	}
	// 无权限调用方必须返回 PermissionDenied。
	if _, err := viewerLeader.AddClusterMember(context.Background(), &apiv1.AddClusterMemberReq{NodeID: "m4", Address: "127.0.0.1:1"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("viewer AddClusterMember code = %v, want PermissionDenied", status.Code(err))
	}
	// 参数校验。
	if _, err := adminLeader.AddClusterMember(context.Background(), &apiv1.AddClusterMemberReq{NodeID: "", Address: "127.0.0.1:1"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty node_id AddClusterMember code = %v, want InvalidArgument", status.Code(err))
	}
	if _, err := adminLeader.AddClusterMember(context.Background(), &apiv1.AddClusterMemberReq{NodeID: "m4", Address: ""}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty addr AddClusterMember code = %v, want InvalidArgument", status.Code(err))
	}
	if _, err := adminLeader.RemoveClusterMember(context.Background(), &apiv1.RemoveClusterMemberReq{NodeID: ""}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("empty node_id RemoveClusterMember code = %v, want InvalidArgument", status.Code(err))
	}
	if _, err := adminLeader.RemoveClusterMember(context.Background(), &apiv1.RemoveClusterMemberReq{NodeID: "m99"}); status.Code(err) != codes.NotFound {
		t.Fatalf("missing node RemoveClusterMember code = %v, want NotFound", status.Code(err))
	}

	// 启动 m4（join 语义：m4 不在初始 seed peers 中）。
	lis4, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen m4: %v", err)
	}
	pair4 := pki.MasterCerts["m4"]
	srv4, err := New(Config{
		NodeID:     "m4",
		Peers:      peers,
		ListenAddr: lis4.Addr().String(),
		DataDir:    t.TempDir(),
		TLS: &tlsx.Config{
			CAFile:            pki.CACertPath,
			CertFile:          pair4.CertPath,
			KeyFile:           pair4.KeyPath,
			RequireClientCert: true,
			AllowedClientOUs:  []string{tlsx.RoleMaster, tlsx.RoleAgent, tlsx.RoleCLI},
		},
		RaftElectionTimeout:   300 * time.Millisecond,
		RaftHeartbeatInterval: 75 * time.Millisecond,
		SnapshotThreshold:     64,
	})
	if err != nil {
		_ = lis4.Close()
		t.Fatalf("New(m4): %v", err)
	}
	ctx4, cancel4 := context.WithCancel(context.Background())
	done4 := make(chan error, 1)
	go func() { done4 <- srv4.ServeListener(ctx4, lis4) }()
	node4 = &raftHANode{id: "m4", addr: lis4.Addr().String(), lis: lis4, srv: srv4, cancel: cancel4, done: done4}

	// 仅持有 ResourceCluster create 权限的调用方必须可以扩容并收到完整 ClusterStatusResp。
	addResp, err := adderLeader.AddClusterMember(context.Background(), &apiv1.AddClusterMemberReq{
		NodeID:  "m4",
		Address: node4.addr,
	})
	if err != nil {
		t.Fatalf("adder AddClusterMember(m4): %v", err)
	}
	if len(addResp.Peers) != 3 { // RaftStatus.Peers 仅包含除自身外的 3 个远端成员
		t.Fatalf("expected 3 remote peers (total 4 members), got %+v", addResp.Peers)
	}
	// 重复添加必须返回 AlreadyExists。
	if _, err := adminLeader.AddClusterMember(context.Background(), &apiv1.AddClusterMemberReq{NodeID: "m4", Address: node4.addr}); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("duplicate AddClusterMember code = %v, want AlreadyExists", status.Code(err))
	}
	// 确认 m4 真正加入并复制了已有角色状态。
	waitUntilHA(t, 5*time.Second, "m4 replicated cluster-adder-role", func() bool {
		_, gErr := srv4.store.GetRole(roleResp.Role.ID)
		return gErr == nil
	})
	// 仅持有 create 的调用方不得执行 RemoveClusterMember（需要 delete）。
	if _, err := adderLeader.RemoveClusterMember(context.Background(), &apiv1.RemoveClusterMemberReq{NodeID: "m4"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("adder RemoveClusterMember code = %v, want PermissionDenied", status.Code(err))
	}

	// 管理员移除 m4 应恢复 3 节点并记录 ClusterMemberAdded/ClusterMemberRemoved 审计事件。
	rmResp, err := adminLeader.RemoveClusterMember(context.Background(), &apiv1.RemoveClusterMemberReq{NodeID: "m4"})
	if err != nil {
		t.Fatalf("admin RemoveClusterMember(m4): %v", err)
	}
	if len(rmResp.Peers) != 2 {
		t.Fatalf("expected 2 remote peers (total 3 members), got %+v", rmResp.Peers)
	}

	evResp, err := adminLeader.ListEvents(context.Background(), &apiv1.ListEventsReq{ResourceKind: "Cluster"})
	if err != nil {
		t.Fatalf("ListEvents(Cluster): %v", err)
	}
	var sawAdded, sawRemoved bool
	for _, ev := range evResp.Events {
		if ev.Reason == "ClusterMemberAdded" && ev.ResourceID == "m4" {
			sawAdded = true
		}
		if ev.Reason == "ClusterMemberRemoved" && ev.ResourceID == "m4" {
			sawRemoved = true
		}
	}
	if !sawAdded || !sawRemoved {
		t.Fatalf("expected ClusterMemberAdded and ClusterMemberRemoved events, got %+v", evResp.Events)
	}
}

// TestControlPlaneHeartbeatDiskPressureTaintCAS 验证 Heartbeat 三态 DiskPressure 污点 CAS 语义：
// 1) nil 不修改污点且不递增 Version；
// 2) true 施加 NoSchedule（可选 NoExecute）并保留运维污点；
// 3) 稳态重复上报短路跳过 updateNodeCAS（零 Version 递增与零重复事件）；
// 4) 降级与 false 解除分别按语义收敛；
// 5) 节点重新 RegisterNode 时保留全部污点。
func TestControlPlaneHeartbeatDiskPressureTaintCAS(t *testing.T) {
	srv, err := New(Config{
		ListenAddr: "127.0.0.1:0",
		DataDir:    t.TempDir(),
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer srv.Stop()

	ctx := context.Background()
	if _, err := srv.RegisterNode(ctx, &apiv1.RegisterNodeReq{
		NodeID:         "n1",
		Address:        "127.0.0.1:10001",
		Capacity:       domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 8192, DiskMB: 102400},
		PortRangeStart: 20000,
		PortRangeEnd:   20100,
	}); err != nil {
		t.Fatalf("RegisterNode: %v", err)
	}
	opTaint := domain.Taint{Key: "dedicated", Value: "gpu", Effect: domain.TaintEffectNoSchedule}
	taintResp, err := srv.SetNodeTaints(ctx, &apiv1.SetNodeTaintsReq{
		NodeID: "n1",
		Upsert: []domain.Taint{opTaint},
	})
	if err != nil {
		t.Fatalf("SetNodeTaints: %v", err)
	}
	baseVer := taintResp.Node.Version

	// 1. DiskPressure=nil（旧版 Agent）不改动污点也不递增 Version。
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: "n1"}); err != nil {
		t.Fatalf("Heartbeat(nil): %v", err)
	}
	n, _ := srv.store.GetNode("n1")
	if n.Version != baseVer || !domain.TaintsEqual(n.Taints, []domain.Taint{opTaint}) {
		t.Fatalf("nil pressure mutated node: ver=%d want=%d taints=%+v", n.Version, baseVer, n.Taints)
	}

	// 2. DiskPressure=true (NoSchedule) 施加压力污点且保留运维污点。
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: "n1", DiskPressure: boolPtr(true)}); err != nil {
		t.Fatalf("Heartbeat(true): %v", err)
	}
	n, _ = srv.store.GetNode("n1")
	dpNoSched := domain.Taint{Key: domain.TaintKeyDiskPressure, Value: domain.TaintValueDiskPressure, Effect: domain.TaintEffectNoSchedule}
	dpNoExec := domain.Taint{Key: domain.TaintKeyDiskPressure, Value: domain.TaintValueDiskPressure, Effect: domain.TaintEffectNoExecute}
	if n.Version != baseVer+1 || !domain.TaintsEqual(n.Taints, []domain.Taint{opTaint, dpNoSched}) {
		t.Fatalf("pressure=true mismatch: ver=%d want=%d taints=%+v", n.Version, baseVer+1, n.Taints)
	}

	// 3. 稳态重复上报必须被 TaintsEqual 短路：Version 不递增且不重复发事件。
	eventsBefore := len(srv.store.ListEvents(storeEventFilter("NodeDiskPressure")))
	for i := 0; i < 3; i++ {
		if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: "n1", DiskPressure: boolPtr(true)}); err != nil {
			t.Fatalf("steady Heartbeat(true) #%d: %v", i, err)
		}
	}
	n, _ = srv.store.GetNode("n1")
	if n.Version != baseVer+1 {
		t.Fatalf("steady-state heartbeat bumped node version: got=%d want=%d", n.Version, baseVer+1)
	}
	if got := len(srv.store.ListEvents(storeEventFilter("NodeDiskPressure"))); got != eventsBefore {
		t.Fatalf("steady-state heartbeat emitted duplicate events: got=%d want=%d", got, eventsBefore)
	}

	// 4. 升级至 NoExecute。
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: "n1", DiskPressure: boolPtr(true), DiskPressureNoExecute: true}); err != nil {
		t.Fatalf("Heartbeat(true, NoExecute): %v", err)
	}
	n, _ = srv.store.GetNode("n1")
	if n.Version != baseVer+2 || !domain.TaintsEqual(n.Taints, []domain.Taint{opTaint, dpNoSched, dpNoExec}) {
		t.Fatalf("pressure+NoExecute mismatch: ver=%d want=%d taints=%+v", n.Version, baseVer+2, n.Taints)
	}

	// 5. 降级回仅 NoSchedule。
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: "n1", DiskPressure: boolPtr(true), DiskPressureNoExecute: false}); err != nil {
		t.Fatalf("Heartbeat(true, downgrade): %v", err)
	}
	n, _ = srv.store.GetNode("n1")
	if n.Version != baseVer+3 || !domain.TaintsEqual(n.Taints, []domain.Taint{opTaint, dpNoSched}) {
		t.Fatalf("pressure downgrade mismatch: ver=%d want=%d taints=%+v", n.Version, baseVer+3, n.Taints)
	}

	// 6. 重连 RegisterNode 保留运维与磁盘压力污点。
	if _, err := srv.RegisterNode(ctx, &apiv1.RegisterNodeReq{
		NodeID:         "n1",
		Address:        "127.0.0.1:10001",
		Capacity:       domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 8192, DiskMB: 102400},
		PortRangeStart: 20000,
		PortRangeEnd:   20100,
	}); err != nil {
		t.Fatalf("re-RegisterNode: %v", err)
	}
	n, _ = srv.store.GetNode("n1")
	if !domain.TaintsEqual(n.Taints, []domain.Taint{opTaint, dpNoSched}) {
		t.Fatalf("RegisterNode dropped taints: %+v", n.Taints)
	}
	afterRegVer := n.Version

	// 7. DiskPressure=false 清除全部磁盘压力污点并保留运维污点，再次上报 false 为 no-op。
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: "n1", DiskPressure: boolPtr(false)}); err != nil {
		t.Fatalf("Heartbeat(false): %v", err)
	}
	n, _ = srv.store.GetNode("n1")
	if n.Version != afterRegVer+1 || !domain.TaintsEqual(n.Taints, []domain.Taint{opTaint}) {
		t.Fatalf("pressure=false mismatch: ver=%d want=%d taints=%+v", n.Version, afterRegVer+1, n.Taints)
	}
	if got := len(srv.store.ListEvents(storeEventFilter("NodeDiskPressureCleared"))); got != 1 {
		t.Fatalf("expected 1 NodeDiskPressureCleared event, got %d", got)
	}
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{NodeID: "n1", DiskPressure: boolPtr(false)}); err != nil {
		t.Fatalf("repeat Heartbeat(false): %v", err)
	}
	n, _ = srv.store.GetNode("n1")
	if n.Version != afterRegVer+1 {
		t.Fatalf("repeat pressure=false bumped version: got=%d want=%d", n.Version, afterRegVer+1)
	}
}

func storeEventFilter(reason string) store.EventFilter {
	return store.EventFilter{Reason: reason}
}

func copyTestFile(t *testing.T, src, dst string) {
	t.Helper()
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatalf("read %s: %v", src, err)
	}
	tmp := dst + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		t.Fatalf("write %s: %v", tmp, err)
	}
	if err := os.Rename(tmp, dst); err != nil {
		t.Fatalf("rename %s -> %s: %v", tmp, dst, err)
	}
}

func readCertSerial(t *testing.T, certPath string) string {
	t.Helper()
	data, err := os.ReadFile(certPath)
	if err != nil {
		t.Fatalf("read cert %s: %v", certPath, err)
	}
	blk, _ := pem.Decode(data)
	if blk == nil {
		t.Fatalf("invalid pem in %s", certPath)
	}
	cert, err := x509.ParseCertificate(blk.Bytes)
	if err != nil {
		t.Fatalf("parse cert %s: %v", certPath, err)
	}
	return cert.SerialNumber.String()
}

func loadTestPool(t *testing.T, caPath string) *x509.CertPool {
	t.Helper()
	data, err := os.ReadFile(caPath)
	if err != nil {
		t.Fatalf("read ca %s: %v", caPath, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(data) {
		t.Fatalf("append ca pem %s failed", caPath)
	}
	return pool
}

func dialPeerCertSerial(t *testing.T, addr string, cfg *tls.Config) string {
	t.Helper()
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", addr, cfg)
	if err != nil {
		t.Fatalf("tls dial %s: %v", addr, err)
	}
	defer conn.Close()
	st := conn.ConnectionState()
	if len(st.PeerCertificates) == 0 {
		t.Fatalf("no peer certificates from %s", addr)
	}
	return st.PeerCertificates[0].SerialNumber.String()
}

func issueTestClientCert(t *testing.T, pki *tlsx.TestPKI, cn, ou string) tlsx.CertKeyPair {
	t.Helper()
	certPath, keyPath := tlsx.IssueTenantTestCert(t, pki, cn, nil, []string{ou})
	return tlsx.CertKeyPair{CertPath: certPath, KeyPath: keyPath}
}
