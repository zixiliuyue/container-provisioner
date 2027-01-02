package tlsx

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// testJSONCodec 是仅用于单元测试的轻量编解码器，避免 internal/tlsx 反向依赖 api/v1。
type testJSONCodec struct{}

func (testJSONCodec) Marshal(v any) ([]byte, error)   { return json.Marshal(v) }
func (testJSONCodec) Unmarshal(b []byte, v any) error { return json.Unmarshal(b, v) }
func (testJSONCodec) Name() string                    { return "json" }

type testNodeReq struct {
	NodeID string `json:"node_id"`
}

type testResp struct {
	OK bool `json:"ok"`
}

// issueCustomTestCert 使用 TestPKI 内部 CA 签发自定义 OU 的测试证书，用于验证异常角色边界（如 admin OU）。
func issueCustomTestCert(t *testing.T, pki *TestPKI, id string, ous []string) CertKeyPair {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("生成私钥失败: %v", err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		t.Fatalf("生成序列号失败: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:         id,
			OrganizationalUnit: ous,
		},
		NotBefore:   time.Now().Add(-time.Hour),
		NotAfter:    time.Now().Add(24 * time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
		DNSNames:    []string{"localhost", id},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, pki.caCert, &priv.PublicKey, pki.caKey)
	if err != nil {
		t.Fatalf("签发测试证书失败: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		t.Fatalf("编码测试私钥失败: %v", err)
	}
	dir := t.TempDir()
	certPath := filepath.Join(dir, id+".crt")
	keyPath := filepath.Join(dir, id+".key")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644); err != nil {
		t.Fatalf("写入测试证书失败: %v", err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatalf("写入测试私钥失败: %v", err)
	}
	return CertKeyPair{CertPath: certPath, KeyPath: keyPath}
}

func TestConfigValidationFailClosed(t *testing.T) {
	pki := GenerateTestPKI(t, []string{"master-1"}, []string{"node-1"}, nil)
	master := pki.MasterCerts["master-1"]

	// 1. 全空配置应允许明文模式并返回 (nil, nil)。
	var empty Config
	if empty.Enabled() {
		t.Fatalf("空配置 Enabled() 应为 false")
	}
	if err := empty.Validate(); err != nil {
		t.Fatalf("空配置 Validate() 应返回 nil，实际: %v", err)
	}
	if sCfg, err := NewServerTLSConfig(empty); err != nil || sCfg != nil {
		t.Fatalf("空配置 NewServerTLSConfig 应返回 (nil, nil)，实际: (%v, %v)", sCfg, err)
	}
	if cCfg, err := NewClientTLSConfig(empty, "127.0.0.1:9000"); err != nil || cCfg != nil {
		t.Fatalf("空配置 NewClientTLSConfig 应返回 (nil, nil)，实际: (%v, %v)", cCfg, err)
	}
	if opt, err := NewGRPCServerOption(empty); err != nil || opt != nil {
		t.Fatalf("空配置 NewGRPCServerOption 应返回 (nil, nil)，实际: (%v, %v)", opt, err)
	}
	if opt, err := NewGRPCDialOption(empty, "127.0.0.1:9000"); err != nil || opt != nil {
		t.Fatalf("空配置 NewGRPCDialOption 应返回 (nil, nil)，实际: (%v, %v)", opt, err)
	}

	// 2. 非法/半配置均须 fail-closed 报错。
	badPEMDir := t.TempDir()
	badCAPath := filepath.Join(badPEMDir, "bad-ca.pem")
	badCertPath := filepath.Join(badPEMDir, "bad.crt")
	badKeyPath := filepath.Join(badPEMDir, "bad.key")
	if err := os.WriteFile(badCAPath, []byte("not-a-pem"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(badCertPath, []byte("not-a-cert"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(badKeyPath, []byte("not-a-key"), 0o600); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		cfg  Config
	}{
		{name: "only-cert", cfg: Config{CertFile: master.CertPath}},
		{name: "only-key", cfg: Config{KeyFile: master.KeyPath}},
		{name: "require-client-without-ca", cfg: Config{CertFile: master.CertPath, KeyFile: master.KeyPath, RequireClientCert: true}},
		{name: "require-client-only-flag", cfg: Config{RequireClientCert: true}},
		{name: "missing-ca-file", cfg: Config{CAFile: filepath.Join(badPEMDir, "missing-ca.crt")}},
		{name: "missing-cert-file", cfg: Config{CertFile: filepath.Join(badPEMDir, "missing.crt"), KeyFile: master.KeyPath}},
		{name: "invalid-ca-pem", cfg: Config{CAFile: badCAPath}},
		{name: "invalid-cert-key-pem", cfg: Config{CertFile: badCertPath, KeyFile: badKeyPath}},
		{name: "allowed-ous-without-require-client", cfg: Config{CAFile: pki.CACertPath, CertFile: master.CertPath, KeyFile: master.KeyPath, AllowedClientOUs: []string{RoleMaster}}},
		{name: "allowed-ous-with-ca-only", cfg: Config{CAFile: pki.CACertPath, AllowedClientOUs: []string{RoleMaster}}},
		{name: "allowed-ous-blank-entry", cfg: Config{CAFile: pki.CACertPath, CertFile: master.CertPath, KeyFile: master.KeyPath, RequireClientCert: true, AllowedClientOUs: []string{" "}}},
		{name: "server-name-only", cfg: Config{ServerName: "foo.local"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if !tc.cfg.Enabled() {
				t.Fatalf("预期 Enabled() 为 true")
			}
			if err := tc.cfg.Validate(); err == nil {
				t.Fatalf("预期 Validate() 返回错误，实际为 nil")
			}
			if _, err := NewGRPCServerOption(tc.cfg); err == nil {
				t.Fatalf("预期 NewGRPCServerOption 返回错误，实际为 nil")
			}
			if _, err := NewGRPCDialOption(tc.cfg, "127.0.0.1:9000"); err == nil {
				t.Fatalf("预期 NewGRPCDialOption 返回错误，实际为 nil")
			}
		})
	}

	// 3. 服务端仅配 CAFile（缺少证书私钥）或配置了 AllowedClientOUs 却未启用 RequireClientCert，必须拒绝。
	if _, err := NewServerTLSConfig(Config{CAFile: pki.CACertPath}); err == nil {
		t.Fatalf("服务端缺少 CertFile/KeyFile 时应返回错误")
	}
	if _, err := NewServerTLSConfig(Config{
		CAFile:           pki.CACertPath,
		CertFile:         master.CertPath,
		KeyFile:          master.KeyPath,
		AllowedClientOUs: []string{RoleMaster},
	}); err == nil {
		t.Fatalf("配置了 AllowedClientOUs 但 RequireClientCert=false 时应返回错误")
	}

	// 4. 客户端 ServerName 解析：显式配置优先，否则取 targetAddr 的 host。
	clientCfg, err := NewClientTLSConfig(Config{CAFile: pki.CACertPath}, "127.0.0.1:8443")
	if err != nil {
		t.Fatalf("NewClientTLSConfig 失败: %v", err)
	}
	if clientCfg.MinVersion != tls.VersionTLS12 {
		t.Fatalf("MinVersion 预期 TLS 1.2，实际 %x", clientCfg.MinVersion)
	}
	if clientCfg.ServerName != "127.0.0.1" {
		t.Fatalf("ServerName 预期 127.0.0.1，实际 %q", clientCfg.ServerName)
	}
	clientCfgHost, err := NewClientTLSConfig(Config{CAFile: pki.CACertPath}, "controlplane.local")
	if err != nil {
		t.Fatalf("NewClientTLSConfig raw host 失败: %v", err)
	}
	if clientCfgHost.ServerName != "controlplane.local" {
		t.Fatalf("ServerName 预期 controlplane.local，实际 %q", clientCfgHost.ServerName)
	}
	clientCfgOverride, err := NewClientTLSConfig(Config{CAFile: pki.CACertPath, ServerName: "custom.san"}, "127.0.0.1:8443")
	if err != nil {
		t.Fatalf("NewClientTLSConfig override 失败: %v", err)
	}
	if clientCfgOverride.ServerName != "custom.san" {
		t.Fatalf("ServerName 预期 custom.san，实际 %q", clientCfgOverride.ServerName)
	}
}

func startTestAuthServer(t *testing.T, serverOpts []grpc.ServerOption) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("监听测试端口失败: %v", err)
	}
	opts := append([]grpc.ServerOption{grpc.ForceServerCodec(testJSONCodec{})}, serverOpts...)
	srv := grpc.NewServer(opts...)

	makeUnary := func(fullMethod string) func(any, context.Context, func(any) error, grpc.UnaryServerInterceptor) (any, error) {
		return func(s any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
			req := new(testNodeReq)
			if err := dec(req); err != nil {
				return nil, err
			}
			handler := func(ctx context.Context, r any) (any, error) {
				return &testResp{OK: true}, nil
			}
			if interceptor == nil {
				return handler(ctx, req)
			}
			return interceptor(ctx, req, &grpc.UnaryServerInfo{Server: s, FullMethod: fullMethod}, handler)
		}
	}

	makeStream := func() grpc.StreamHandler {
		return func(_ any, stream grpc.ServerStream) error {
			var req testNodeReq
			if err := stream.RecvMsg(&req); err != nil && err != io.EOF {
				return err
			}
			return stream.SendMsg(&testResp{OK: true})
		}
	}

	srv.RegisterService(&grpc.ServiceDesc{
		ServiceName: "provisioner.v1.RaftService",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{
			{MethodName: "AppendEntries", Handler: makeUnary("/provisioner.v1.RaftService/AppendEntries")},
		},
		Streams: []grpc.StreamDesc{
			{StreamName: "InstallSnapshot", Handler: makeStream(), ClientStreams: true, ServerStreams: true},
		},
	}, struct{}{})

	srv.RegisterService(&grpc.ServiceDesc{
		ServiceName: "provisioner.v1.ControlPlaneService",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{
			{MethodName: "Ping", Handler: makeUnary("/provisioner.v1.ControlPlaneService/Ping")},
		},
		Streams: []grpc.StreamDesc{
			{StreamName: "Watch", Handler: makeStream(), ClientStreams: true, ServerStreams: true},
		},
	}, struct{}{})

	srv.RegisterService(&grpc.ServiceDesc{
		ServiceName: "provisioner.v1.AgentControlService",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{
			{MethodName: "Heartbeat", Handler: makeUnary("/provisioner.v1.AgentControlService/Heartbeat")},
		},
		Streams: []grpc.StreamDesc{
			{StreamName: "StreamHeartbeat", Handler: makeStream(), ClientStreams: true, ServerStreams: true},
		},
	}, struct{}{})

	go func() {
		_ = srv.Serve(lis)
	}()
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
	})
	return lis.Addr().String()
}

func dialTestGRPC(t *testing.T, addr string, dialOpt grpc.DialOption) *grpc.ClientConn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := grpc.DialContext(ctx, addr,
		grpc.WithBlock(),
		dialOpt,
		grpc.WithDefaultCallOptions(grpc.ForceCodec(testJSONCodec{})),
	)
	if err != nil {
		t.Fatalf("拨号 %s 失败: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func invokeTestStream(ctx context.Context, conn *grpc.ClientConn, fullMethod string, req *testNodeReq) error {
	stream, err := conn.NewStream(ctx, &grpc.StreamDesc{ClientStreams: true, ServerStreams: true}, fullMethod)
	if err != nil {
		return err
	}
	if err := stream.SendMsg(req); err != nil {
		return err
	}
	if err := stream.CloseSend(); err != nil {
		return err
	}
	var resp testResp
	return stream.RecvMsg(&resp)
}

func TestGRPCAuthInterceptorsRoleAndNodeIDBinding(t *testing.T) {
	pki := GenerateTestPKI(t, []string{"master-1"}, []string{"node-1", "node-2"}, nil)
	adminOnlyCert := issueCustomTestCert(t, pki, "admin-user", []string{"admin"})
	adminAgentCert := issueCustomTestCert(t, pki, "node-1", []string{"admin", RoleAgent})
	untrustedPKI := GenerateTestPKI(t, []string{"master-evil"}, nil, nil)

	rules := []MethodAuthRule{
		{
			Prefix:     "/provisioner.v1.RaftService/",
			AllowedOUs: []string{RoleMaster},
		},
		{
			Prefix:     "/provisioner.v1.ControlPlaneService/",
			AllowedOUs: []string{RoleMaster, RoleCLI},
		},
		{
			Prefix:     "/provisioner.v1.AgentControlService/",
			AllowedOUs: []string{RoleMaster, RoleAgent},
			VerifyNodeID: func(_ context.Context, req any) (string, bool) {
				if r, ok := req.(*testNodeReq); ok {
					return r.NodeID, true
				}
				return "", false
			},
		},
	}

	serverCred, err := NewGRPCServerOption(Config{
		CAFile:            pki.CACertPath,
		CertFile:          pki.MasterCerts["master-1"].CertPath,
		KeyFile:           pki.MasterCerts["master-1"].KeyPath,
		RequireClientCert: true,
	})
	if err != nil {
		t.Fatalf("NewGRPCServerOption 失败: %v", err)
	}
	unaryInt, streamInt := NewAuthInterceptors(rules)
	// 篡改传入切片，验证拦截器内部已做防御性拷贝。
	rules[0].AllowedOUs[0] = "tampered"

	addr := startTestAuthServer(t, []grpc.ServerOption{
		serverCred,
		grpc.UnaryInterceptor(unaryInt),
		grpc.StreamInterceptor(streamInt),
	})

	dialAs := func(pair CertKeyPair) *grpc.ClientConn {
		t.Helper()
		opt, err := NewGRPCDialOption(Config{
			CAFile:   pki.CACertPath,
			CertFile: pair.CertPath,
			KeyFile:  pair.KeyPath,
		}, addr)
		if err != nil {
			t.Fatalf("NewGRPCDialOption 失败: %v", err)
		}
		return dialTestGRPC(t, addr, opt)
	}

	cliConn := dialAs(pki.CLICert)
	agent1Conn := dialAs(pki.AgentCerts["node-1"])
	masterConn := dialAs(pki.MasterCerts["master-1"])
	adminConn := dialAs(adminOnlyCert)
	adminAgentConn := dialAs(adminAgentCert)

	ctx := context.Background()
	assertCode := func(desc string, err error, want codes.Code) {
		t.Helper()
		if got := status.Code(err); got != want {
			t.Errorf("%s: 预期状态码 %v，实际 %v (err=%v)", desc, want, got, err)
		}
	}

	// CLI 权限边界
	assertCode("cli unary RaftService", cliConn.Invoke(ctx, "/provisioner.v1.RaftService/AppendEntries", &testNodeReq{}, &testResp{}), codes.PermissionDenied)
	assertCode("cli stream RaftService", invokeTestStream(ctx, cliConn, "/provisioner.v1.RaftService/InstallSnapshot", &testNodeReq{}), codes.PermissionDenied)
	assertCode("cli unary ControlPlaneService", cliConn.Invoke(ctx, "/provisioner.v1.ControlPlaneService/Ping", &testNodeReq{}, &testResp{}), codes.OK)
	assertCode("cli stream ControlPlaneService", invokeTestStream(ctx, cliConn, "/provisioner.v1.ControlPlaneService/Watch", &testNodeReq{}), codes.OK)
	assertCode("cli unary AgentControlService", cliConn.Invoke(ctx, "/provisioner.v1.AgentControlService/Heartbeat", &testNodeReq{NodeID: "cli"}, &testResp{}), codes.PermissionDenied)

	// Agent 权限与 NodeID 绑定边界（Unary + Stream）
	assertCode("agent unary ControlPlaneService", agent1Conn.Invoke(ctx, "/provisioner.v1.ControlPlaneService/Ping", &testNodeReq{}, &testResp{}), codes.PermissionDenied)
	assertCode("agent stream ControlPlaneService", invokeTestStream(ctx, agent1Conn, "/provisioner.v1.ControlPlaneService/Watch", &testNodeReq{}), codes.PermissionDenied)
	assertCode("agent unary RaftService", agent1Conn.Invoke(ctx, "/provisioner.v1.RaftService/AppendEntries", &testNodeReq{}, &testResp{}), codes.PermissionDenied)
	assertCode("agent1 unary spoof node-2", agent1Conn.Invoke(ctx, "/provisioner.v1.AgentControlService/Heartbeat", &testNodeReq{NodeID: "node-2"}, &testResp{}), codes.PermissionDenied)
	assertCode("agent1 unary empty nodeID", agent1Conn.Invoke(ctx, "/provisioner.v1.AgentControlService/Heartbeat", &testNodeReq{NodeID: ""}, &testResp{}), codes.PermissionDenied)
	assertCode("agent1 unary own node-1", agent1Conn.Invoke(ctx, "/provisioner.v1.AgentControlService/Heartbeat", &testNodeReq{NodeID: "node-1"}, &testResp{}), codes.OK)
	assertCode("agent1 stream spoof node-2", invokeTestStream(ctx, agent1Conn, "/provisioner.v1.AgentControlService/StreamHeartbeat", &testNodeReq{NodeID: "node-2"}), codes.PermissionDenied)
	assertCode("agent1 stream own node-1", invokeTestStream(ctx, agent1Conn, "/provisioner.v1.AgentControlService/StreamHeartbeat", &testNodeReq{NodeID: "node-1"}), codes.OK)

	// Master 全放行且不受 NodeID 绑定限制
	assertCode("master unary RaftService", masterConn.Invoke(ctx, "/provisioner.v1.RaftService/AppendEntries", &testNodeReq{}, &testResp{}), codes.OK)
	assertCode("master stream RaftService", invokeTestStream(ctx, masterConn, "/provisioner.v1.RaftService/InstallSnapshot", &testNodeReq{}), codes.OK)
	assertCode("master unary ControlPlaneService", masterConn.Invoke(ctx, "/provisioner.v1.ControlPlaneService/Ping", &testNodeReq{}, &testResp{}), codes.OK)
	assertCode("master stream ControlPlaneService", invokeTestStream(ctx, masterConn, "/provisioner.v1.ControlPlaneService/Watch", &testNodeReq{}), codes.OK)
	assertCode("master unary AgentControlService node-2", masterConn.Invoke(ctx, "/provisioner.v1.AgentControlService/Heartbeat", &testNodeReq{NodeID: "node-2"}, &testResp{}), codes.OK)
	assertCode("master stream AgentControlService node-2", invokeTestStream(ctx, masterConn, "/provisioner.v1.AgentControlService/StreamHeartbeat", &testNodeReq{NodeID: "node-2"}), codes.OK)

	// admin OU 不得被隐式信任，也不得绕过 master/cli 限制
	assertCode("admin unary RaftService", adminConn.Invoke(ctx, "/provisioner.v1.RaftService/AppendEntries", &testNodeReq{}, &testResp{}), codes.PermissionDenied)
	assertCode("admin unary ControlPlaneService", adminConn.Invoke(ctx, "/provisioner.v1.ControlPlaneService/Ping", &testNodeReq{}, &testResp{}), codes.PermissionDenied)
	assertCode("admin unary AgentControlService", adminConn.Invoke(ctx, "/provisioner.v1.AgentControlService/Heartbeat", &testNodeReq{NodeID: "admin-user"}, &testResp{}), codes.PermissionDenied)
	assertCode("admin+agent unary AgentControlService", adminAgentConn.Invoke(ctx, "/provisioner.v1.AgentControlService/Heartbeat", &testNodeReq{NodeID: "node-1"}, &testResp{}), codes.PermissionDenied)

	// 即使规则中误配置了 admin OU，缺少 master/cli 的 admin 证书仍须被显式拒绝。
	adminRuleUnary, adminRuleStream := NewAuthInterceptors([]MethodAuthRule{
		{Prefix: "/provisioner.v1.ControlPlaneService/", AllowedOUs: []string{"admin", RoleMaster, RoleCLI}},
	})
	adminRuleAddr := startTestAuthServer(t, []grpc.ServerOption{
		serverCred,
		grpc.UnaryInterceptor(adminRuleUnary),
		grpc.StreamInterceptor(adminRuleStream),
	})
	adminOpt, err := NewGRPCDialOption(Config{
		CAFile:   pki.CACertPath,
		CertFile: adminOnlyCert.CertPath,
		KeyFile:  adminOnlyCert.KeyPath,
	}, adminRuleAddr)
	if err != nil {
		t.Fatal(err)
	}
	adminRuleConn := dialTestGRPC(t, adminRuleAddr, adminOpt)
	assertCode("admin explicit rule unary denied", adminRuleConn.Invoke(ctx, "/provisioner.v1.ControlPlaneService/Ping", &testNodeReq{}, &testResp{}), codes.PermissionDenied)
	assertCode("admin explicit rule stream denied", invokeTestStream(ctx, adminRuleConn, "/provisioner.v1.ControlPlaneService/Watch", &testNodeReq{}), codes.PermissionDenied)

	// 未受信任 CA 签发的客户端证书在 TLS 握手或 RPC 阶段必须失败。
	evilOpt, err := NewGRPCDialOption(Config{
		CAFile:   pki.CACertPath,
		CertFile: untrustedPKI.MasterCerts["master-evil"].CertPath,
		KeyFile:  untrustedPKI.MasterCerts["master-evil"].KeyPath,
	}, addr)
	if err != nil {
		t.Fatal(err)
	}
	evilConn, err := grpc.DialContext(ctx, addr, evilOpt, grpc.WithDefaultCallOptions(grpc.ForceCodec(testJSONCodec{})))
	if err != nil {
		t.Fatalf("创建测试连接失败: %v", err)
	}
	t.Cleanup(func() { _ = evilConn.Close() })
	callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := evilConn.Invoke(callCtx, "/provisioner.v1.RaftService/AppendEntries", &testNodeReq{}, &testResp{}); err == nil {
		t.Fatalf("未受信任 CA 证书调用必须失败")
	}

	// 单向 TLS 服务端（TLSInfo 存在但无 VerifiedChains）挂载拦截器时必须 fail-closed 拒绝。
	oneWayCred, err := NewGRPCServerOption(Config{
		CertFile: pki.MasterCerts["master-1"].CertPath,
		KeyFile:  pki.MasterCerts["master-1"].KeyPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	oneWayAddr := startTestAuthServer(t, []grpc.ServerOption{
		oneWayCred,
		grpc.UnaryInterceptor(unaryInt),
		grpc.StreamInterceptor(streamInt),
	})
	oneWayDialOpt, err := NewGRPCDialOption(Config{CAFile: pki.CACertPath}, oneWayAddr)
	if err != nil {
		t.Fatal(err)
	}
	oneWayConn := dialTestGRPC(t, oneWayAddr, oneWayDialOpt)
	assertCode("one-way TLS missing client cert", oneWayConn.Invoke(ctx, "/provisioner.v1.ControlPlaneService/Ping", &testNodeReq{}, &testResp{}), codes.Unauthenticated)
	assertCode("one-way TLS stream missing client cert", invokeTestStream(ctx, oneWayConn, "/provisioner.v1.ControlPlaneService/Watch", &testNodeReq{}), codes.Unauthenticated)

	// 明文非 TLS 传输（无 credentials.TLSInfo）应跳过证书检查以便未启用 mTLS 的本地测试复用。
	plainAddr := startTestAuthServer(t, []grpc.ServerOption{
		grpc.UnaryInterceptor(unaryInt),
		grpc.StreamInterceptor(streamInt),
	})
	plainConn := dialTestGRPC(t, plainAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	assertCode("plaintext bypass unary", plainConn.Invoke(ctx, "/provisioner.v1.ControlPlaneService/Ping", &testNodeReq{}, &testResp{}), codes.OK)
	assertCode("plaintext bypass stream", invokeTestStream(ctx, plainConn, "/provisioner.v1.ControlPlaneService/Watch", &testNodeReq{}), codes.OK)
}

func TestHTTPServerTLSConfigAndClientOUEnforcement(t *testing.T) {
	pki := GenerateTestPKI(t, []string{"master-1"}, []string{"node-1"}, nil)
	master := pki.MasterCerts["master-1"]
	agent := pki.AgentCerts["node-1"]

	// 参数缺失 fail-closed
	if _, err := NewHTTPServerTLSConfig("", master.KeyPath, ""); err == nil {
		t.Fatalf("缺少 certFile 应返回错误")
	}
	if _, err := NewHTTPServerTLSConfig(master.CertPath, "", ""); err == nil {
		t.Fatalf("缺少 keyFile 应返回错误")
	}
	if _, err := NewHTTPServerTLSConfig(master.CertPath, master.KeyPath, "", RoleCLI); err == nil {
		t.Fatalf("指定 allowedOUs 但缺少 clientCAFile 应返回错误")
	}

	// 1. 仅 HTTPS（不校验客户端证书）
	tlsCfgNoCA, err := NewHTTPServerTLSConfig(master.CertPath, master.KeyPath, "")
	if err != nil {
		t.Fatalf("NewHTTPServerTLSConfig 无 clientCA 失败: %v", err)
	}
	if tlsCfgNoCA.MinVersion != tls.VersionTLS12 {
		t.Fatalf("HTTPS MinVersion 预期 TLS 1.2，实际 %x", tlsCfgNoCA.MinVersion)
	}
	srvNoCA := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srvNoCA.TLS = tlsCfgNoCA
	srvNoCA.StartTLS()
	defer srvNoCA.Close()

	clientNoCertCfg, err := NewClientTLSConfig(Config{CAFile: pki.CACertPath}, "")
	if err != nil {
		t.Fatal(err)
	}
	clientNoCert := &http.Client{Transport: &http.Transport{TLSClientConfig: clientNoCertCfg}}
	resp, err := clientNoCert.Get(srvNoCA.URL)
	if err != nil {
		t.Fatalf("HTTPS 无 clientCA 请求失败: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("预期 HTTP 200，实际 %d", resp.StatusCode)
	}

	// 2. HTTPS + mTLS + OU 白名单（仅放行 cli/master，拒绝 agent 与无证书）
	tlsCfgMTLS, err := NewHTTPServerTLSConfig(master.CertPath, master.KeyPath, pki.CACertPath, RoleCLI, RoleMaster)
	if err != nil {
		t.Fatalf("NewHTTPServerTLSConfig mTLS 失败: %v", err)
	}
	if tlsCfgMTLS.ClientAuth != tls.RequireAndVerifyClientCert {
		t.Fatalf("预期 RequireAndVerifyClientCert，实际 %v", tlsCfgMTLS.ClientAuth)
	}
	if tlsCfgMTLS.MinVersion != tls.VersionTLS12 {
		t.Fatalf("HTTPS mTLS MinVersion 预期 TLS 1.2，实际 %x", tlsCfgMTLS.MinVersion)
	}
	srvMTLS := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srvMTLS.TLS = tlsCfgMTLS
	srvMTLS.StartTLS()
	defer srvMTLS.Close()

	makeHTTPClient := func(pair CertKeyPair) *http.Client {
		cfg, err := NewClientTLSConfig(Config{
			CAFile:   pki.CACertPath,
			CertFile: pair.CertPath,
			KeyFile:  pair.KeyPath,
		}, "")
		if err != nil {
			t.Fatal(err)
		}
		return &http.Client{Transport: &http.Transport{TLSClientConfig: cfg}}
	}

	for _, tc := range []struct {
		name string
		pair CertKeyPair
		ok   bool
	}{
		{name: "cli", pair: pki.CLICert, ok: true},
		{name: "master", pair: master, ok: true},
		{name: "agent", pair: agent, ok: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := makeHTTPClient(tc.pair)
			r, err := client.Get(srvMTLS.URL)
			if tc.ok {
				if err != nil {
					t.Fatalf("预期请求成功，实际错误: %v", err)
				}
				_ = r.Body.Close()
				if r.StatusCode != http.StatusOK {
					t.Fatalf("预期 HTTP 200，实际 %d", r.StatusCode)
				}
			} else if err == nil {
				_ = r.Body.Close()
				t.Fatalf("预期 %s 被 mTLS OU 校验拒绝，实际返回 HTTP %d", tc.name, r.StatusCode)
			}
		})
	}

	// 无客户端证书也必须被拒绝。
	if r, err := clientNoCert.Get(srvMTLS.URL); err == nil {
		_ = r.Body.Close()
		t.Fatalf("预期无客户端证书被拒绝，实际返回 HTTP %d", r.StatusCode)
	}
}

func TestIdentityHelpersAndGenerateTestPKI(t *testing.T) {
	// node-1 同时出现在 masterIDs 和 agentIDs，验证产物文件名不互相覆盖。
	pki := GenerateTestPKI(t, []string{"node-1"}, []string{"node-1"}, []string{"cp.internal", "10.0.0.5"})

	readCert := func(path string) *x509.Certificate {
		t.Helper()
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		block, _ := pem.Decode(raw)
		if block == nil {
			t.Fatalf("无法解码 PEM: %s", path)
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			t.Fatal(err)
		}
		return cert
	}

	mCert := readCert(pki.MasterCerts["node-1"].CertPath)
	aCert := readCert(pki.AgentCerts["node-1"].CertPath)
	cCert := readCert(pki.CLICert.CertPath)

	if !CertHasAnyOU(mCert, RoleMaster) || CertHasAnyOU(mCert, RoleAgent) {
		t.Fatalf("master 证书 OU 错误: %v", mCert.Subject.OrganizationalUnit)
	}
	if !CertHasAnyOU(aCert, RoleAgent) || CertHasAnyOU(aCert, RoleMaster) {
		t.Fatalf("agent 证书 OU 错误: %v", aCert.Subject.OrganizationalUnit)
	}
	if !CertHasAnyOU(cCert, RoleCLI) {
		t.Fatalf("cli 证书 OU 错误: %v", cCert.Subject.OrganizationalUnit)
	}
	if CertHasAnyOU(nil, RoleMaster) || CertHasAnyOU(mCert) {
		t.Fatalf("CertHasAnyOU 空边界应返回 false")
	}

	// 验证 SAN 包含 127.0.0.1、localhost 及自定义 hosts，且具备双端 ExtKeyUsage。
	if !CertMatchesIdentity(mCert, "127.0.0.1") || !CertMatchesIdentity(mCert, "localhost") ||
		!CertMatchesIdentity(mCert, "CP.INTERNAL") || !CertMatchesIdentity(mCert, "10.0.0.5") ||
		!CertMatchesIdentity(mCert, "node-1") {
		t.Fatalf("master 证书身份匹配失败: CN=%s DNS=%v IPs=%v", mCert.Subject.CommonName, mCert.DNSNames, mCert.IPAddresses)
	}
	if CertMatchesIdentity(mCert, "node-10") || CertMatchesIdentity(mCert, "") || CertMatchesIdentity(nil, "node-1") {
		t.Fatalf("CertMatchesIdentity 不应允许前缀或空值匹配")
	}
	for _, wsID := range []string{" node-1 ", "node-1\n", "\tnode-1", "   "} {
		if CertMatchesIdentity(mCert, wsID) {
			t.Fatalf("CertMatchesIdentity 应对含首尾空白的身份 fail-closed 拒绝: %q", wsID)
		}
	}

	// 验证 URI SAN 精确匹配（含 nil 条目防御、禁止路径后缀/前缀/跨命名空间模糊匹配）。
	spiffeURI, err := url.Parse("spiffe://cluster.local/ns/prod/node/agent-7")
	if err != nil {
		t.Fatal(err)
	}
	uriCert := &x509.Certificate{
		Subject: pkix.Name{OrganizationalUnit: []string{RoleAgent}},
		URIs:    []*url.URL{nil, spiffeURI},
	}
	if !CertMatchesIdentity(uriCert, "spiffe://cluster.local/ns/prod/node/agent-7") {
		t.Fatalf("CertMatchesIdentity 应精确匹配 URI SAN")
	}
	for _, badID := range []string{
		"agent-7",
		"spiffe://cluster.local/ns/prod",
		"spiffe://cluster.local/ns/dev/node/agent-7",
		"spiffe://cluster.local/ns/prod/node/agent-70",
		"SPIFFE://cluster.local/ns/prod/node/agent-7",
	} {
		if CertMatchesIdentity(uriCert, badID) {
			t.Fatalf("CertMatchesIdentity 不应模糊匹配 URI SAN: %q", badID)
		}
	}
	hasServer, hasClient := false, false
	for _, u := range mCert.ExtKeyUsage {
		if u == x509.ExtKeyUsageServerAuth {
			hasServer = true
		}
		if u == x509.ExtKeyUsageClientAuth {
			hasClient = true
		}
	}
	if !hasServer || !hasClient {
		t.Fatalf("master 证书缺少 ExtKeyUsageServerAuth 或 ExtKeyUsageClientAuth: %v", mCert.ExtKeyUsage)
	}

	// PeerCert 边界校验
	if _, err := PeerCert(context.Background()); err == nil {
		t.Fatalf("空 context PeerCert 应报错")
	}
	noChainCtx := peer.NewContext(context.Background(), &peer.Peer{AuthInfo: credentials.TLSInfo{}})
	if _, err := PeerCert(noChainCtx); err == nil {
		t.Fatalf("空 VerifiedChains PeerCert 应报错")
	}
}

func readTestCertFile(t *testing.T, path string) *x509.Certificate {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("读取测试证书 %s 失败: %v", path, err)
	}
	block, _ := pem.Decode(raw)
	if block == nil {
		t.Fatalf("解码测试证书 PEM 失败: %s", path)
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("解析测试证书 %s 失败: %v", path, err)
	}
	return cert
}

type fakeInsecureAuthInfo struct{}

func (fakeInsecureAuthInfo) AuthType() string { return "insecure" }

func TestPrincipalFromCertAndExtractPrincipal(t *testing.T) {
	// 1. nil 与空/纯空白主题证书必须返回 false，避免构造出空主体。
	if p, ok := PrincipalFromCert(nil); ok || p.Name != "" || len(p.OUs) != 0 || len(p.Groups) != 0 {
		t.Fatalf("nil 证书预期 (零值, false)，实际 (%+v, %v)", p, ok)
	}
	if p, ok := PrincipalFromCert(&x509.Certificate{}); ok {
		t.Fatalf("空 Subject 证书预期 false，实际 (%+v, %v)", p, ok)
	}
	blankCert := &x509.Certificate{
		Subject: pkix.Name{
			CommonName:         "  \t ",
			Organization:       []string{"", "   "},
			OrganizationalUnit: []string{"\n", " "},
		},
	}
	if p, ok := PrincipalFromCert(blankCert); ok {
		t.Fatalf("纯空白 Subject 证书预期 false，实际 (%+v, %v)", p, ok)
	}

	// 2. 提取时需裁剪首尾空白、剔除空项、保序去重，并保持大小写敏感。
	richCert := &x509.Certificate{
		Subject: pkix.Name{
			CommonName:         "  alice  ",
			Organization:       []string{" team-a ", "", "team-a", "platform", "Team-A"},
			OrganizationalUnit: []string{" cli ", "cli", "reader", " "},
		},
	}
	gotRich, ok := PrincipalFromCert(richCert)
	wantRich := domain.Principal{
		Name:   "alice",
		Groups: []string{"team-a", "platform", "Team-A"},
		OUs:    []string{"cli", "reader"},
	}
	if !ok || !reflect.DeepEqual(gotRich, wantRich) {
		t.Fatalf("richCert 提取结果不符: got=(%+v, %v), want=(%+v, true)", gotRich, ok, wantRich)
	}

	// 3. 仅有 Group 或仅有 OU 的证书仍视为有效主体。
	groupOnly, ok := PrincipalFromCert(&x509.Certificate{
		Subject: pkix.Name{Organization: []string{"team-a"}},
	})
	if !ok || groupOnly.Name != "" || !reflect.DeepEqual(groupOnly.Groups, []string{"team-a"}) || len(groupOnly.OUs) != 0 {
		t.Fatalf("groupOnly 证书提取结果不符: (%+v, %v)", groupOnly, ok)
	}

	// 4. 历史证书无 O 字段时，Groups 应保持为 nil，Name 与 OUs 正常提取。
	pki := GenerateTestPKI(t, []string{"master-1"}, nil, nil)
	legacyCert := readTestCertFile(t, pki.CLICert.CertPath)
	gotLegacy, ok := PrincipalFromCert(legacyCert)
	if !ok || gotLegacy.Name != "cli" || !reflect.DeepEqual(gotLegacy.OUs, []string{RoleCLI}) || gotLegacy.Groups != nil {
		t.Fatalf("legacy cli 证书提取结果不符: (%+v, %v)", gotLegacy, ok)
	}

	// 5. ExtractPrincipal 在明文/无 peer/仅 PeerCertificates 无 VerifiedChains 时必须返回 false。
	if _, ok := ExtractPrincipal(context.Background()); ok {
		t.Fatalf("空 context ExtractPrincipal 应返回 false")
	}
	insecureCtx := peer.NewContext(context.Background(), &peer.Peer{
		AuthInfo: fakeInsecureAuthInfo{},
	})
	if _, ok := ExtractPrincipal(insecureCtx); ok {
		t.Fatalf("insecure peer ExtractPrincipal 应返回 false")
	}
	unverifiedCtx := peer.NewContext(context.Background(), &peer.Peer{
		AuthInfo: credentials.TLSInfo{
			State: tls.ConnectionState{
				PeerCertificates: []*x509.Certificate{richCert},
			},
		},
	})
	if _, ok := ExtractPrincipal(unverifiedCtx); ok {
		t.Fatalf("仅含未校验 PeerCertificates 时 ExtractPrincipal 必须返回 false")
	}

	// 6. VerifiedChains[0][0] 有效时正常提取 Principal。
	verifiedCtx := peer.NewContext(context.Background(), &peer.Peer{
		AuthInfo: credentials.TLSInfo{
			State: tls.ConnectionState{
				VerifiedChains: [][]*x509.Certificate{{richCert}},
			},
		},
	})
	gotCtx, ok := ExtractPrincipal(verifiedCtx)
	if !ok || !reflect.DeepEqual(gotCtx, wantRich) {
		t.Fatalf("已验证 mTLS context 提取结果不符: got=(%+v, %v), want=(%+v, true)", gotCtx, ok, wantRich)
	}
}

func TestIssueTenantTestCertWithGRPCAuthInterceptors(t *testing.T) {
	pki := GenerateTestPKI(t, []string{"master-1"}, nil, nil)
	aliceCertFile, aliceKeyFile := IssueTenantTestCert(
		t, pki, "alice", []string{"team-a", "platform"}, []string{RoleCLI}, "alice.local", "10.0.0.9",
	)
	aliceCert := readTestCertFile(t, aliceCertFile)
	if !CertMatchesIdentity(aliceCert, "alice") ||
		!CertMatchesIdentity(aliceCert, "alice.local") ||
		!CertMatchesIdentity(aliceCert, "10.0.0.9") ||
		!CertMatchesIdentity(aliceCert, "127.0.0.1") ||
		!CertMatchesIdentity(aliceCert, "localhost") {
		t.Fatalf("租户证书 SAN 匹配失败: CN=%s DNS=%v IPs=%v", aliceCert.Subject.CommonName, aliceCert.DNSNames, aliceCert.IPAddresses)
	}
	keyInfo, err := os.Stat(aliceKeyFile)
	if err != nil {
		t.Fatalf("读取私钥文件状态失败: %v", err)
	}
	if keyInfo.Mode().Perm() != 0o600 {
		t.Fatalf("租户私钥权限预期 0600，实际 %o", keyInfo.Mode().Perm())
	}

	// 同名主体再次签发必须相互隔离，不得覆盖先前证书。
	aliceBFile, _ := IssueTenantTestCert(t, pki, "alice", []string{"team-b"}, []string{RoleCLI})
	if p, ok := PrincipalFromCert(readTestCertFile(t, aliceCertFile)); !ok || !reflect.DeepEqual(p.Groups, []string{"team-a", "platform"}) {
		t.Fatalf("原 alice 证书被覆盖: (%+v, %v)", p, ok)
	}
	if p, ok := PrincipalFromCert(readTestCertFile(t, aliceBFile)); !ok || !reflect.DeepEqual(p.Groups, []string{"team-b"}) {
		t.Fatalf("新 alice 证书组错误: (%+v, %v)", p, ok)
	}

	// 空 Subject 租户证书可安全落盘且 PrincipalFromCert 返回 false。
	emptyCertFile, _ := IssueTenantTestCert(t, pki, "", nil, nil)
	if p, ok := PrincipalFromCert(readTestCertFile(t, emptyCertFile)); ok {
		t.Fatalf("空 Subject 租户证书预期 false，实际 (%+v, %v)", p, ok)
	}

	type principalResp struct {
		OK        bool             `json:"ok"`
		Principal domain.Principal `json:"principal"`
	}

	startPrincipalServer := func(serverOpts ...grpc.ServerOption) string {
		t.Helper()
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("监听端口失败: %v", err)
		}
		opts := append([]grpc.ServerOption{grpc.ForceServerCodec(testJSONCodec{})}, serverOpts...)
		srv := grpc.NewServer(opts...)
		makeHandler := func(fullMethod string) func(any, context.Context, func(any) error, grpc.UnaryServerInterceptor) (any, error) {
			return func(s any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
				req := new(testNodeReq)
				if err := dec(req); err != nil {
					return nil, err
				}
				handler := func(ctx context.Context, _ any) (any, error) {
					p, ok := ExtractPrincipal(ctx)
					return &principalResp{OK: ok, Principal: p}, nil
				}
				if interceptor == nil {
					return handler(ctx, req)
				}
				return interceptor(ctx, req, &grpc.UnaryServerInfo{Server: s, FullMethod: fullMethod}, handler)
			}
		}
		srv.RegisterService(&grpc.ServiceDesc{
			ServiceName: "provisioner.v1.ControlPlaneService",
			HandlerType: (*any)(nil),
			Methods: []grpc.MethodDesc{
				{MethodName: "Ping", Handler: makeHandler("/provisioner.v1.ControlPlaneService/Ping")},
			},
		}, struct{}{})
		srv.RegisterService(&grpc.ServiceDesc{
			ServiceName: "provisioner.v1.RaftService",
			HandlerType: (*any)(nil),
			Methods: []grpc.MethodDesc{
				{MethodName: "AppendEntries", Handler: makeHandler("/provisioner.v1.RaftService/AppendEntries")},
			},
		}, struct{}{})
		go func() { _ = srv.Serve(lis) }()
		t.Cleanup(func() {
			srv.Stop()
			_ = lis.Close()
		})
		return lis.Addr().String()
	}

	serverCred, err := NewGRPCServerOption(Config{
		CAFile:            pki.CACertPath,
		CertFile:          pki.MasterCerts["master-1"].CertPath,
		KeyFile:           pki.MasterCerts["master-1"].KeyPath,
		RequireClientCert: true,
	})
	if err != nil {
		t.Fatalf("NewGRPCServerOption 失败: %v", err)
	}
	unaryInt, streamInt := NewAuthInterceptors([]MethodAuthRule{
		{Prefix: "/provisioner.v1.RaftService/", AllowedOUs: []string{RoleMaster}},
		{Prefix: "/provisioner.v1.ControlPlaneService/", AllowedOUs: []string{RoleMaster, RoleCLI}},
	})
	addr := startPrincipalServer(serverCred, grpc.UnaryInterceptor(unaryInt), grpc.StreamInterceptor(streamInt))

	dialAs := func(certFile, keyFile string) *grpc.ClientConn {
		t.Helper()
		opt, err := NewGRPCDialOption(Config{
			CAFile:   pki.CACertPath,
			CertFile: certFile,
			KeyFile:  keyFile,
		}, addr)
		if err != nil {
			t.Fatalf("NewGRPCDialOption 失败: %v", err)
		}
		return dialTestGRPC(t, addr, opt)
	}

	ctx := context.Background()
	aliceConn := dialAs(aliceCertFile, aliceKeyFile)
	var aliceResp principalResp
	if err := aliceConn.Invoke(ctx, "/provisioner.v1.ControlPlaneService/Ping", &testNodeReq{}, &aliceResp); err != nil {
		t.Fatalf("alice 调用 ControlPlaneService 预期成功，实际: %v", err)
	}
	wantAlice := domain.Principal{
		Name:   "alice",
		Groups: []string{"team-a", "platform"},
		OUs:    []string{RoleCLI},
	}
	if !aliceResp.OK || !reflect.DeepEqual(aliceResp.Principal, wantAlice) {
		t.Fatalf("handler 内 ExtractPrincipal 结果不符: got=(%+v, %v), want=(%+v, true)", aliceResp.Principal, aliceResp.OK, wantAlice)
	}
	if err := aliceConn.Invoke(ctx, "/provisioner.v1.RaftService/AppendEntries", &testNodeReq{}, &aliceResp); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("alice(cli) 调用 RaftService 预期 PermissionDenied，实际: %v", err)
	}

	// 仅持有 agent OU 的租户证书不得访问 ControlPlaneService。
	agentTenantCert, agentTenantKey := IssueTenantTestCert(t, pki, "bob", []string{"team-a"}, []string{RoleAgent})
	agentConn := dialAs(agentTenantCert, agentTenantKey)
	if err := agentConn.Invoke(ctx, "/provisioner.v1.ControlPlaneService/Ping", &testNodeReq{}, &aliceResp); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("bob(agent) 调用 ControlPlaneService 预期 PermissionDenied，实际: %v", err)
	}

	// 历史 cli 证书（无 O）仍正常通过且 Groups 为空。
	cliConn := dialAs(pki.CLICert.CertPath, pki.CLICert.KeyPath)
	var cliResp principalResp
	if err := cliConn.Invoke(ctx, "/provisioner.v1.ControlPlaneService/Ping", &testNodeReq{}, &cliResp); err != nil {
		t.Fatalf("legacy cli 调用 ControlPlaneService 失败: %v", err)
	}
	if !cliResp.OK || cliResp.Principal.Name != "cli" || !reflect.DeepEqual(cliResp.Principal.OUs, []string{RoleCLI}) || len(cliResp.Principal.Groups) != 0 {
		t.Fatalf("legacy cli ExtractPrincipal 结果不符: (%+v, %v)", cliResp.Principal, cliResp.OK)
	}

	// 明文连接下 ExtractPrincipal 必须返回 false。
	plainAddr := startPrincipalServer(grpc.UnaryInterceptor(unaryInt), grpc.StreamInterceptor(streamInt))
	plainConn := dialTestGRPC(t, plainAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	var plainResp principalResp
	if err := plainConn.Invoke(ctx, "/provisioner.v1.ControlPlaneService/Ping", &testNodeReq{}, &plainResp); err != nil {
		t.Fatalf("plaintext 调用 ControlPlaneService 失败: %v", err)
	}
	if plainResp.OK {
		t.Fatalf("明文连接 ExtractPrincipal 预期 false，实际 %+v", plainResp)
	}
}
