package tlsx

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"
)

// copyFileAtomic 通过同目录临时文件 + rename 模拟生产环境证书原子替换，避免测试读取到半截写入。
func copyFileAtomic(t *testing.T, src, dst string, mode os.FileMode) {
	t.Helper()
	data, err := os.ReadFile(src)
	if err != nil {
		t.Fatalf("读取源文件 %s 失败: %v", src, err)
	}
	writeFileAtomic(t, dst, data, mode)
}

func writeFileAtomic(t *testing.T, dst string, data []byte, mode os.FileMode) {
	t.Helper()
	tmp := dst + ".tmp"
	if err := os.WriteFile(tmp, data, mode); err != nil {
		t.Fatalf("写入临时文件 %s 失败: %v", tmp, err)
	}
	if err := os.Rename(tmp, dst); err != nil {
		t.Fatalf("原子替换 %s 失败: %v", dst, err)
	}
}

func startReloaderPrincipalServer(t *testing.T, serverOpts ...grpc.ServerOption) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("监听测试端口失败: %v", err)
	}
	opts := append([]grpc.ServerOption{grpc.ForceServerCodec(testJSONCodec{})}, serverOpts...)
	srv := grpc.NewServer(opts...)

	type principalResp struct {
		OK        bool             `json:"ok"`
		Principal domain.Principal `json:"principal"`
	}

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

	go func() {
		_ = srv.Serve(lis)
	}()
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
	})
	return lis.Addr().String()
}

func TestNewCertReloaderValidation(t *testing.T) {
	pki := GenerateTestPKI(t, []string{"master-1", "master-2"}, nil, nil)
	m1 := pki.MasterCerts["master-1"]
	m2 := pki.MasterCerts["master-2"]

	badDir := t.TempDir()
	badPEM := filepath.Join(badDir, "bad.pem")
	if err := os.WriteFile(badPEM, []byte("not-a-valid-pem"), 0o600); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		cfg  Config
	}{
		{name: "empty-cert-and-key", cfg: Config{CAFile: pki.CACertPath}},
		{name: "empty-cert", cfg: Config{CAFile: pki.CACertPath, KeyFile: m1.KeyPath}},
		{name: "empty-key", cfg: Config{CAFile: pki.CACertPath, CertFile: m1.CertPath}},
		{name: "require-client-without-ca", cfg: Config{CertFile: m1.CertPath, KeyFile: m1.KeyPath, RequireClientCert: true}},
		{name: "allowed-ous-without-require-client", cfg: Config{CAFile: pki.CACertPath, CertFile: m1.CertPath, KeyFile: m1.KeyPath, AllowedClientOUs: []string{RoleMaster}}},
		{name: "allowed-ous-blank", cfg: Config{CAFile: pki.CACertPath, CertFile: m1.CertPath, KeyFile: m1.KeyPath, RequireClientCert: true, AllowedClientOUs: []string{"  "}}},
		{name: "missing-cert-file", cfg: Config{CAFile: pki.CACertPath, CertFile: filepath.Join(badDir, "missing.crt"), KeyFile: m1.KeyPath}},
		{name: "missing-ca-file", cfg: Config{CAFile: filepath.Join(badDir, "missing-ca.crt"), CertFile: m1.CertPath, KeyFile: m1.KeyPath}},
		{name: "corrupt-ca-pem", cfg: Config{CAFile: badPEM, CertFile: m1.CertPath, KeyFile: m1.KeyPath}},
		{name: "corrupt-cert-pem", cfg: Config{CAFile: pki.CACertPath, CertFile: badPEM, KeyFile: m1.KeyPath}},
		{name: "mismatched-cert-and-key", cfg: Config{CAFile: pki.CACertPath, CertFile: m1.CertPath, KeyFile: m2.KeyPath}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewCertReloader(tc.cfg); err == nil {
				t.Fatalf("预期 NewCertReloader(%s) 失败，实际成功", tc.name)
			}
		})
	}

	// 关闭客户端 mTLS 校验时允许 CAFile 为空（供纯服务端 HTTPS 使用）。
	r, err := NewCertReloader(Config{CertFile: m1.CertPath, KeyFile: m1.KeyPath})
	if err != nil {
		t.Fatalf("仅配置 CertFile/KeyFile 的 HTTPS reloader 应允许初始化，实际: %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })

	// 零值 nil reloader 传入 NewHTTPServerTLSConfigWithReloader 必须 fail-closed。
	if _, err := NewHTTPServerTLSConfigWithReloader(nil); err == nil {
		t.Fatalf("nil reloader 预期报错")
	}
}

func TestCertReloaderLiveGRPCMtlsRotationAndFailSafe(t *testing.T) {
	pki1 := GenerateTestPKI(t, []string{"master-1"}, []string{"node-1"}, nil)
	dir := t.TempDir()

	// 将活跃 CA/服务端/客户端凭据拷贝到固定路径，后续热轮换直接原地原子覆盖这些路径。
	caPath := filepath.Join(dir, "ca.crt")
	srvCertPath := filepath.Join(dir, "server.crt")
	srvKeyPath := filepath.Join(dir, "server.key")
	cliCertPath := filepath.Join(dir, "client.crt")
	cliKeyPath := filepath.Join(dir, "client.key")

	copyFileAtomic(t, pki1.CACertPath, caPath, 0o644)
	copyFileAtomic(t, pki1.MasterCerts["master-1"].CertPath, srvCertPath, 0o644)
	copyFileAtomic(t, pki1.MasterCerts["master-1"].KeyPath, srvKeyPath, 0o600)
	copyFileAtomic(t, pki1.CLICert.CertPath, cliCertPath, 0o644)
	copyFileAtomic(t, pki1.CLICert.KeyPath, cliKeyPath, 0o600)

	srvReloader, err := NewCertReloader(Config{
		CAFile:            caPath,
		CertFile:          srvCertPath,
		KeyFile:           srvKeyPath,
		RequireClientCert: true,
		AllowedClientOUs:  []string{RoleCLI, RoleAgent, RoleMaster},
	})
	if err != nil {
		t.Fatalf("初始化服务端 CertReloader 失败: %v", err)
	}
	t.Cleanup(func() { _ = srvReloader.Close() })

	cliReloader, err := NewCertReloader(Config{
		CAFile:   caPath,
		CertFile: cliCertPath,
		KeyFile:  cliKeyPath,
	})
	if err != nil {
		t.Fatalf("初始化客户端 CertReloader 失败: %v", err)
	}
	t.Cleanup(func() { _ = cliReloader.Close() })

	// 动态 ClientCA / AllowedClientOUs 轮换必须禁用 TLS session ticket，防止已撤销凭据通过票据恢复连接。
	srvTLSCfg := srvReloader.ServerTLSConfig()
	if !srvTLSCfg.SessionTicketsDisabled {
		t.Fatalf("启用 mTLS 动态轮换时必须设置 SessionTicketsDisabled=true")
	}
	if srvTLSCfg.MinVersion != tls.VersionTLS12 || srvTLSCfg.ClientAuth != tls.RequireAndVerifyClientCert {
		t.Fatalf("基础 ServerTLSConfig 字段异常: MinVersion=%x ClientAuth=%v", srvTLSCfg.MinVersion, srvTLSCfg.ClientAuth)
	}

	var changeCount atomic.Int32
	var seenCNInCallback atomic.Value
	unregister := srvReloader.AddOnChange(func() {
		changeCount.Add(1)
		// 回调执行时 atomic.Pointer 必须已切换到新证书。
		cfg, err := srvReloader.ServerTLSConfig().GetConfigForClient(nil)
		if err == nil && len(cfg.Certificates) > 0 && len(cfg.Certificates[0].Certificate) > 0 {
			if leaf, parseErr := x509.ParseCertificate(cfg.Certificates[0].Certificate[0]); parseErr == nil {
				seenCNInCallback.Store(leaf.Subject.CommonName)
			}
		}
	})
	var removedCount atomic.Int32
	unregRemoved := srvReloader.AddOnChange(func() {
		removedCount.Add(1)
	})
	unregRemoved()
	unregRemoved() // 幂等重复注销不得 panic

	// 验证 Config{Reloader: ...} 向后兼容接线。
	srvCfg := Config{Reloader: srvReloader}
	if !srvCfg.Enabled() {
		t.Fatalf("仅设置 Reloader 的 Config.Enabled() 应为 true")
	}
	if err := srvCfg.Validate(); err != nil {
		t.Fatalf("仅设置 Reloader 的 Config.Validate() 应为 nil，实际: %v", err)
	}
	if err := (Config{Reloader: srvReloader, CertFile: srvCertPath}).Validate(); err == nil {
		t.Fatalf("Reloader 与半配置 CertFile 并存时应 fail-closed 报错")
	}
	if err := (Config{Reloader: srvReloader, ServerName: "master-1"}).Validate(); err != nil {
		t.Fatalf("Reloader 与 ServerName 并存应合法，实际: %v", err)
	}

	srvOpt, err := NewGRPCServerOption(srvCfg)
	if err != nil {
		t.Fatalf("NewGRPCServerOption(Reloader) 失败: %v", err)
	}
	addr := startReloaderPrincipalServer(t, srvOpt)

	type principalResp struct {
		OK        bool             `json:"ok"`
		Principal domain.Principal `json:"principal"`
	}

	callOnce := func(opt grpc.DialOption) (principalResp, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		conn, err := grpc.DialContext(ctx, addr,
			grpc.WithBlock(),
			opt,
			grpc.WithDefaultCallOptions(grpc.ForceCodec(testJSONCodec{})),
		)
		if err != nil {
			return principalResp{}, err
		}
		defer conn.Close()
		var resp principalResp
		err = conn.Invoke(ctx, "/provisioner.v1.ControlPlaneService/Ping", &testNodeReq{}, &resp)
		return resp, err
	}

	// 1. 初始凭据下 CLI/Agent/Master 均可通过 mTLS 并正确提取 Principal。
	for _, tc := range []struct {
		name string
		pair CertKeyPair
		want domain.Principal
	}{
		{name: "cli", pair: pki1.CLICert, want: domain.Principal{Name: "cli", OUs: []string{RoleCLI}}},
		{name: "agent", pair: pki1.AgentCerts["node-1"], want: domain.Principal{Name: "node-1", OUs: []string{RoleAgent}}},
		{name: "master", pair: pki1.MasterCerts["master-1"], want: domain.Principal{Name: "master-1", OUs: []string{RoleMaster}}},
	} {
		opt, err := NewGRPCDialOption(Config{
			CAFile:   pki1.CACertPath,
			CertFile: tc.pair.CertPath,
			KeyFile:  tc.pair.KeyPath,
		}, addr)
		if err != nil {
			t.Fatalf("构造 %s dial option 失败: %v", tc.name, err)
		}
		resp, err := callOnce(opt)
		if err != nil {
			t.Fatalf("初始 %s RPC 失败: %v", tc.name, err)
		}
		if !resp.OK || !reflect.DeepEqual(resp.Principal, tc.want) {
			t.Fatalf("初始 %s Principal 不符: got=(%+v, %v) want=(%+v, true)", tc.name, resp.Principal, resp.OK, tc.want)
		}
	}

	// 验证 ClientTransportCredentials 的 Info / Clone / OverrideServerName / NewGRPCDialOption 接线。
	dynCreds := cliReloader.ClientTransportCredentials(addr)
	if dynCreds.Info().SecurityProtocol != "tls" {
		t.Fatalf("预期 SecurityProtocol=tls，实际 %q", dynCreds.Info().SecurityProtocol)
	}
	cloned := dynCreds.Clone()
	if err := cloned.OverrideServerName("master-1"); err != nil {
		t.Fatalf("OverrideServerName 失败: %v", err)
	}
	if cloned.Info().ServerName != "master-1" {
		t.Fatalf("Clone 后 OverrideServerName 预期 master-1，实际 %q", cloned.Info().ServerName)
	}
	if dynCreds.Info().ServerName == "master-1" {
		t.Fatalf("OverrideServerName 不得污染原 credentials 实例")
	}

	// 2. 内容未变化时 Reload 必须返回 (false, nil) 且不触发 onChange。
	changed, err := srvReloader.Reload()
	if err != nil || changed {
		t.Fatalf("文件未变化时 Reload 预期 (false, nil)，实际 (%v, %v)", changed, err)
	}
	if changeCount.Load() != 0 {
		t.Fatalf("未变化时不得触发 onChange，实际 %d", changeCount.Load())
	}

	// 3. 同 CA 叶子轮换（携带新 CN/O），验证不重启服务端即可生效。
	leafV2 := pki1.ReissueLeaf(t, "cli-v2", []string{"127.0.0.1", "localhost"}, []string{RoleCLI}, []string{"team-ops"})
	copyFileAtomic(t, leafV2.CertPath, cliCertPath, 0o644)
	copyFileAtomic(t, leafV2.KeyPath, cliKeyPath, 0o600)
	if changed, err := cliReloader.Reload(); err != nil || !changed {
		t.Fatalf("同 CA 叶子轮换 Reload 预期 (true, nil)，实际 (%v, %v)", changed, err)
	}
	cliDynOpt, err := NewGRPCDialOption(Config{Reloader: cliReloader}, addr)
	if err != nil {
		t.Fatalf("NewGRPCDialOption(Reloader) 失败: %v", err)
	}
	respV2, err := callOnce(cliDynOpt)
	wantV2 := domain.Principal{Name: "cli-v2", OUs: []string{RoleCLI}, Groups: []string{"team-ops"}}
	if err != nil || !respV2.OK || !reflect.DeepEqual(respV2.Principal, wantV2) {
		t.Fatalf("同 CA 叶子轮换后 RPC 结果不符: resp=(%+v, %v) err=%v", respV2.Principal, respV2.OK, err)
	}

	// 4. 完整根 CA 热替换（全新 CA 签发服务端+客户端证书），不重启 gRPC 服务立即切换信任根。
	pki2 := GenerateRotatedTestPKI(t, "provisioner-test-ca-v2", []string{"master-v2"}, nil, nil)
	cliV3 := pki2.ReissueLeaf(t, "cli-v3", []string{"127.0.0.1", "localhost"}, []string{RoleCLI}, []string{"team-sec"})
	copyFileAtomic(t, pki2.CACertPath, caPath, 0o644)
	copyFileAtomic(t, pki2.MasterCerts["master-v2"].CertPath, srvCertPath, 0o644)
	copyFileAtomic(t, pki2.MasterCerts["master-v2"].KeyPath, srvKeyPath, 0o600)
	copyFileAtomic(t, cliV3.CertPath, cliCertPath, 0o644)
	copyFileAtomic(t, cliV3.KeyPath, cliKeyPath, 0o600)

	if changed, err := srvReloader.Reload(); err != nil || !changed {
		t.Fatalf("服务端根 CA 轮换 Reload 预期 (true, nil)，实际 (%v, %v)", changed, err)
	}
	if changed, err := cliReloader.Reload(); err != nil || !changed {
		t.Fatalf("客户端根 CA 轮换 Reload 预期 (true, nil)，实际 (%v, %v)", changed, err)
	}
	if changeCount.Load() != 1 || removedCount.Load() != 0 {
		t.Fatalf("onChange 触发次数异常: active=%d removed=%d", changeCount.Load(), removedCount.Load())
	}
	if gotCN, _ := seenCNInCallback.Load().(string); gotCN != "master-v2" {
		t.Fatalf("onChange 回调内应读取到新证书 CN=master-v2，实际 %q", gotCN)
	}

	// 新 CA 凭据通过既有 gRPC 监听地址成功握手，且 Principal 为新 CN/O。
	respV3, err := callOnce(cliDynOpt)
	wantV3 := domain.Principal{Name: "cli-v3", OUs: []string{RoleCLI}, Groups: []string{"team-sec"}}
	if err != nil || !respV3.OK || !reflect.DeepEqual(respV3.Principal, wantV3) {
		t.Fatalf("新根 CA 轮换后 RPC 失败: resp=(%+v, %v) err=%v", respV3.Principal, respV3.OK, err)
	}

	// 旧 CA 客户端必须被拒绝。
	oldCLIOpt, err := NewGRPCDialOption(Config{
		CAFile:   pki1.CACertPath,
		CertFile: pki1.CLICert.CertPath,
		KeyFile:  pki1.CLICert.KeyPath,
	}, addr)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := callOnce(oldCLIOpt); err == nil {
		t.Fatalf("根 CA 轮换后旧 CA 客户端必须被拒绝")
	}

	// 验证 AllowedClientOUs 拒绝未授权 OU。
	badOUCert := pki2.ReissueLeaf(t, "guest", []string{"127.0.0.1", "localhost"}, []string{"guest"}, nil)
	badOUOpt, err := NewGRPCDialOption(Config{
		CAFile:   pki2.CACertPath,
		CertFile: badOUCert.CertPath,
		KeyFile:  badOUCert.KeyPath,
	}, addr)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := callOnce(badOUOpt); err == nil || status.Code(err) == codes.OK {
		t.Fatalf("非 AllowedClientOUs 客户端必须被拒绝")
	}

	// 5. Fail-Safe Keep-Last-Good：破坏证书/私钥/CA 文件后 Reload 报错且保持上一份有效凭据。
	origCertBytes, _ := os.ReadFile(srvCertPath)
	origKeyBytes, _ := os.ReadFile(srvKeyPath)
	origCABytes, _ := os.ReadFile(caPath)

	// 5a. 证书与私钥不匹配
	copyFileAtomic(t, pki1.MasterCerts["master-1"].KeyPath, srvKeyPath, 0o600)
	if changed, err := srvReloader.Reload(); err == nil || changed {
		t.Fatalf("证书私钥不匹配时 Reload 应返回 (false, err)，实际 (%v, %v)", changed, err)
	}
	// 5b. 截断 PEM
	writeFileAtomic(t, srvCertPath, origCertBytes[:len(origCertBytes)/2], 0o644)
	if changed, err := srvReloader.Reload(); err == nil || changed {
		t.Fatalf("截断证书 PEM 时 Reload 应返回 (false, err)，实际 (%v, %v)", changed, err)
	}
	// 5c. 损坏 CA PEM
	writeFileAtomic(t, srvCertPath, origCertBytes, 0o644)
	writeFileAtomic(t, srvKeyPath, origKeyBytes, 0o600)
	writeFileAtomic(t, caPath, []byte("corrupt-ca"), 0o644)
	if changed, err := srvReloader.Reload(); err == nil || changed {
		t.Fatalf("损坏 CA PEM 时 Reload 应返回 (false, err)，实际 (%v, %v)", changed, err)
	}
	// 5d. 文件缺失
	if err := os.Remove(caPath); err != nil {
		t.Fatal(err)
	}
	if changed, err := srvReloader.Reload(); err == nil || changed {
		t.Fatalf("缺失 CA 文件时 Reload 应返回 (false, err)，实际 (%v, %v)", changed, err)
	}
	// 恢复文件后校验摘要与 last-good 一致，不应触发虚假 onChange。
	writeFileAtomic(t, caPath, origCABytes, 0o644)

	if changeCount.Load() != 1 {
		t.Fatalf("失败的 Reload 不得触发 onChange，实际 %d", changeCount.Load())
	}
	// Fail-Safe 验证：新 CA 客户端依然能无中断完成握手与 RPC。
	respAfterFail, err := callOnce(cliDynOpt)
	if err != nil || !respAfterFail.OK || !reflect.DeepEqual(respAfterFail.Principal, wantV3) {
		t.Fatalf("Fail-Safe 期间合法客户端 RPC 不得受影响: resp=(%+v, %v) err=%v", respAfterFail.Principal, respAfterFail.OK, err)
	}
	if changed, err := srvReloader.Reload(); err != nil || changed {
		t.Fatalf("恢复与 last-good 相同文件后 Reload 预期 (false, nil)，实际 (%v, %v)", changed, err)
	}

	unregister()

	// 验证 NewClientTLSConfig 快照接线。
	snapClientCfg, err := NewClientTLSConfig(Config{Reloader: cliReloader, ServerName: "master-v2"}, addr)
	if err != nil {
		t.Fatalf("NewClientTLSConfig(Reloader) 失败: %v", err)
	}
	if snapClientCfg.ServerName != "master-v2" || snapClientCfg.RootCAs == nil || len(snapClientCfg.Certificates) != 1 {
		t.Fatalf("NewClientTLSConfig(Reloader) 快照字段异常: %+v", snapClientCfg)
	}
}

func TestCertReloaderHTTPServerRotation(t *testing.T) {
	pki1 := GenerateTestPKI(t, []string{"master-1"}, nil, nil)
	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.crt")
	certPath := filepath.Join(dir, "srv.crt")
	keyPath := filepath.Join(dir, "srv.key")
	copyFileAtomic(t, pki1.CACertPath, caPath, 0o644)
	copyFileAtomic(t, pki1.MasterCerts["master-1"].CertPath, certPath, 0o644)
	copyFileAtomic(t, pki1.MasterCerts["master-1"].KeyPath, keyPath, 0o600)

	reloader, err := NewCertReloader(Config{
		CAFile:            caPath,
		CertFile:          certPath,
		KeyFile:           keyPath,
		RequireClientCert: true,
		AllowedClientOUs:  []string{RoleCLI},
	})
	if err != nil {
		t.Fatalf("NewCertReloader 失败: %v", err)
	}
	t.Cleanup(func() { _ = reloader.Close() })

	tlsCfg, err := NewHTTPServerTLSConfigWithReloader(reloader)
	if err != nil {
		t.Fatalf("NewHTTPServerTLSConfigWithReloader 失败: %v", err)
	}
	if len(tlsCfg.NextProtos) != 0 {
		t.Fatalf("HTTPServerTLSConfig 不应强制设置 NextProtos，实际: %v", tlsCfg.NextProtos)
	}
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv.TLS = tlsCfg
	srv.StartTLS()
	defer srv.Close()

	makeClient := func(ca string, pair CertKeyPair) *http.Client {
		cfg, err := NewClientTLSConfig(Config{CAFile: ca, CertFile: pair.CertPath, KeyFile: pair.KeyPath}, "")
		if err != nil {
			t.Fatal(err)
		}
		return &http.Client{Transport: &http.Transport{TLSClientConfig: cfg}}
	}

	c1 := makeClient(pki1.CACertPath, pki1.CLICert)
	r1, err := c1.Get(srv.URL)
	if err != nil {
		t.Fatalf("初始 HTTPS 请求失败: %v", err)
	}
	_ = r1.Body.Close()

	// 热替换为新根 CA。
	pki2 := GenerateRotatedTestPKI(t, "http-ca-v2", []string{"master-2"}, nil, nil)
	copyFileAtomic(t, pki2.CACertPath, caPath, 0o644)
	copyFileAtomic(t, pki2.MasterCerts["master-2"].CertPath, certPath, 0o644)
	copyFileAtomic(t, pki2.MasterCerts["master-2"].KeyPath, keyPath, 0o600)
	if changed, err := reloader.Reload(); err != nil || !changed {
		t.Fatalf("HTTP reloader 轮换失败: changed=%v err=%v", changed, err)
	}

	c2 := makeClient(pki2.CACertPath, pki2.CLICert)
	r2, err := c2.Get(srv.URL)
	if err != nil {
		t.Fatalf("新 CA HTTPS 请求失败: %v", err)
	}
	_ = r2.Body.Close()

	// 关闭 HTTP/1.1 keep-alive 空闲连接，强制旧 CA 客户端重新执行 TLS 握手以验证新根 CA 生效；
	// 既有已建立连接不会因证书热轮换被强制打断，而新建连接/重连必须立即被新根 CA 拒绝。
	c1.CloseIdleConnections()
	if rOld, err := c1.Get(srv.URL); err == nil {
		_ = rOld.Body.Close()
		t.Fatalf("旧 CA HTTPS 客户端重连必须被拒绝")
	}
	c1Fresh := makeClient(pki1.CACertPath, pki1.CLICert)
	if rOld, err := c1Fresh.Get(srv.URL); err == nil {
		_ = rOld.Body.Close()
		t.Fatalf("新建旧 CA HTTPS 客户端必须被拒绝")
	}
}

func TestCertReloaderWatchSIGHUPTickerAndClose(t *testing.T) {
	pki1 := GenerateTestPKI(t, []string{"master-1"}, nil, nil)
	pki2 := GenerateRotatedTestPKI(t, "watch-ca-v2", []string{"master-2"}, nil, nil)
	pki3 := GenerateRotatedTestPKI(t, "watch-ca-v3", []string{"master-3"}, nil, nil)
	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.crt")
	certPath := filepath.Join(dir, "srv.crt")
	keyPath := filepath.Join(dir, "srv.key")
	copyFileAtomic(t, pki1.CACertPath, caPath, 0o644)
	copyFileAtomic(t, pki1.MasterCerts["master-1"].CertPath, certPath, 0o644)
	copyFileAtomic(t, pki1.MasterCerts["master-1"].KeyPath, keyPath, 0o600)

	// 预热 os/signal 运行时单实例信号分派 goroutine，避免首次 signal.Notify 干扰 goroutine 泄漏基线。
	warmReloader, err := NewCertReloader(Config{CAFile: caPath, CertFile: certPath, KeyFile: keyPath})
	if err != nil {
		t.Fatal(err)
	}
	warmCtx, warmCancel := context.WithCancel(context.Background())
	warmReloader.StartWatch(warmCtx, 0, true)
	warmCancel()
	if err := warmReloader.Close(); err != nil {
		t.Fatal(err)
	}

	waitGoroutines := func(wantMax int) {
		t.Helper()
		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			if runtime.NumGoroutine() <= wantMax {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("检测到 goroutine 泄漏: current=%d baseline=%d", runtime.NumGoroutine(), wantMax)
	}

	waitCount := func(ch <-chan struct{}, label string) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(2 * time.Second):
			t.Fatalf("等待 %s 超时", label)
		}
	}

	baseline := runtime.NumGoroutine()

	reloader, err := NewCertReloader(Config{CAFile: caPath, CertFile: certPath, KeyFile: keyPath})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reloader.Close() })

	var count atomic.Int32
	changedCh := make(chan struct{}, 8)
	reloader.AddOnChange(func() {
		count.Add(1)
		changedCh <- struct{}{}
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reloader.StartWatch(ctx, 20*time.Millisecond, true)
	// 重复调用 StartWatch 应被幂等忽略，不得启动多余 goroutine。
	reloader.StartWatch(ctx, 20*time.Millisecond, true)

	// 1. 通过轮询 ticker 触发变更。
	copyFileAtomic(t, pki2.CACertPath, caPath, 0o644)
	copyFileAtomic(t, pki2.MasterCerts["master-2"].CertPath, certPath, 0o644)
	copyFileAtomic(t, pki2.MasterCerts["master-2"].KeyPath, keyPath, 0o600)
	waitCount(changedCh, "ticker 轮换通知")

	// 再等待多个 tick，字节未变更时不得重复触发 onChange。
	time.Sleep(80 * time.Millisecond)
	if got := count.Load(); got != 1 {
		t.Fatalf("相同字节重复 tick 不得触发 onChange，实际 %d", got)
	}

	// 2. 单独验证 SIGHUP（禁用 ticker）可独立触发 reload。
	sighupReloader, err := NewCertReloader(Config{CAFile: caPath, CertFile: certPath, KeyFile: keyPath})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sighupReloader.Close() })
	sighupCh := make(chan struct{}, 4)
	sighupReloader.AddOnChange(func() {
		sighupCh <- struct{}{}
	})
	sighupReloader.StartWatch(ctx, 0, true)

	copyFileAtomic(t, pki3.CACertPath, caPath, 0o644)
	copyFileAtomic(t, pki3.MasterCerts["master-3"].CertPath, certPath, 0o644)
	copyFileAtomic(t, pki3.MasterCerts["master-3"].KeyPath, keyPath, 0o600)
	if err := syscall.Kill(os.Getpid(), syscall.SIGHUP); err != nil {
		t.Fatalf("发送 SIGHUP 失败: %v", err)
	}
	waitCount(sighupCh, "SIGHUP 轮换通知")
	// 共享同一目录的 ticker reloader 也会检测到变化。
	waitCount(changedCh, "共享文件 ticker 通知")

	// 3. 并发压测 Reload + AddOnChange/unregister + GetConfigForClient（配合 -race）。
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				_, _ = reloader.Reload()
				unreg := reloader.AddOnChange(func() {})
				_, _ = reloader.ServerTLSConfig().GetConfigForClient(nil)
				unreg()
			}
		}()
	}
	wg.Wait()

	if err := sighupReloader.Close(); err != nil {
		t.Fatalf("关闭 sighupReloader 失败: %v", err)
	}
	if err := reloader.Close(); err != nil {
		t.Fatalf("关闭 reloader 失败: %v", err)
	}
	// 幂等重复 Close 不得报错或阻塞。
	if err := reloader.Close(); err != nil {
		t.Fatalf("重复关闭 reloader 失败: %v", err)
	}
	waitGoroutines(baseline)

	// 4. 仅通过 ctx 取消（不显式调用 Close）也应优雅回收 watcher goroutine。
	cancelOnlyReloader, err := NewCertReloader(Config{CAFile: caPath, CertFile: certPath, KeyFile: keyPath})
	if err != nil {
		t.Fatal(err)
	}
	coCtx, coCancel := context.WithCancel(context.Background())
	cancelOnlyReloader.StartWatch(coCtx, 20*time.Millisecond, true)
	coCancel()
	waitGoroutines(baseline)
	if err := cancelOnlyReloader.Close(); err != nil {
		t.Fatalf("ctx 取消后调用 Close 失败: %v", err)
	}
}

func TestConfigReloaderPolicyConsistencyAndCorruptDiskFailSafe(t *testing.T) {
	pki1 := GenerateTestPKI(t, []string{"master-1"}, []string{"node-1"}, nil)
	pki2 := GenerateRotatedTestPKI(t, "other-ca", []string{"master-2"}, nil, nil)
	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.crt")
	certPath := filepath.Join(dir, "srv.crt")
	keyPath := filepath.Join(dir, "srv.key")
	copyFileAtomic(t, pki1.CACertPath, caPath, 0o644)
	copyFileAtomic(t, pki1.MasterCerts["master-1"].CertPath, certPath, 0o644)
	copyFileAtomic(t, pki1.MasterCerts["master-1"].KeyPath, keyPath, 0o600)

	mtlsReloader, err := NewCertReloader(Config{
		CAFile:            caPath,
		CertFile:          certPath,
		KeyFile:           keyPath,
		RequireClientCert: true,
		AllowedClientOUs:  []string{RoleCLI, RoleMaster},
	})
	if err != nil {
		t.Fatalf("初始化 mTLS reloader 失败: %v", err)
	}
	t.Cleanup(func() { _ = mtlsReloader.Close() })

	tlsOnlyReloader, err := NewCertReloader(Config{
		CertFile: certPath,
		KeyFile:  keyPath,
	})
	if err != nil {
		t.Fatalf("初始化单向 TLS reloader 失败: %v", err)
	}
	t.Cleanup(func() { _ = tlsOnlyReloader.Close() })

	// 1. 一致的配置（含 OU 乱序与仅附加 ServerName）必须放行。
	for _, tc := range []struct {
		name string
		cfg  Config
	}{
		{name: "reloader-only", cfg: Config{Reloader: mtlsReloader}},
		{name: "reloader-with-servername", cfg: Config{Reloader: mtlsReloader, ServerName: "master-1"}},
		{name: "matching-policy-reversed-ous", cfg: Config{
			Reloader:          mtlsReloader,
			RequireClientCert: true,
			AllowedClientOUs:  []string{RoleMaster, RoleCLI},
		}},
		{name: "matching-paths-and-policy", cfg: Config{
			Reloader:          mtlsReloader,
			CAFile:            caPath,
			CertFile:          certPath,
			KeyFile:           keyPath,
			RequireClientCert: true,
			AllowedClientOUs:  []string{RoleMaster, RoleCLI},
		}},
		{name: "clean-equivalent-path", cfg: Config{
			Reloader: mtlsReloader,
			CAFile:   filepath.Join(dir, ".", "ca.crt"),
		}},
	} {
		t.Run("ok-"+tc.name, func(t *testing.T) {
			if err := tc.cfg.Validate(); err != nil {
				t.Fatalf("预期 %s Validate 成功，实际: %v", tc.name, err)
			}
			if _, err := NewGRPCServerOption(tc.cfg); err != nil {
				t.Fatalf("预期 %s NewGRPCServerOption 成功，实际: %v", tc.name, err)
			}
			if _, err := NewGRPCDialOption(tc.cfg, "127.0.0.1:443"); err != nil {
				t.Fatalf("预期 %s NewGRPCDialOption 成功，实际: %v", tc.name, err)
			}
		})
	}

	// 2. 路径或策略与 Reloader 不一致时必须 fail-closed，拦截静默 mTLS/OU 降级。
	for _, tc := range []struct {
		name string
		cfg  Config
	}{
		{name: "zero-value-reloader", cfg: Config{Reloader: &CertReloader{}}},
		{name: "silent-mtls-downgrade", cfg: Config{Reloader: tlsOnlyReloader, RequireClientCert: true}},
		{name: "ous-without-require-client", cfg: Config{Reloader: mtlsReloader, AllowedClientOUs: []string{RoleCLI}}},
		{name: "narrower-ous-mismatch", cfg: Config{Reloader: mtlsReloader, RequireClientCert: true, AllowedClientOUs: []string{RoleCLI}}},
		{name: "wider-ous-mismatch", cfg: Config{Reloader: mtlsReloader, RequireClientCert: true, AllowedClientOUs: []string{RoleCLI, RoleMaster, RoleAgent}}},
		{name: "blank-ou-entry", cfg: Config{Reloader: mtlsReloader, RequireClientCert: true, AllowedClientOUs: []string{" "}}},
		{name: "ca-path-mismatch", cfg: Config{Reloader: mtlsReloader, CAFile: pki2.CACertPath}},
		{name: "ca-path-on-no-ca-reloader", cfg: Config{Reloader: tlsOnlyReloader, CAFile: caPath}},
		{name: "cert-key-path-mismatch", cfg: Config{
			Reloader: mtlsReloader,
			CertFile: pki2.MasterCerts["master-2"].CertPath,
			KeyFile:  pki2.MasterCerts["master-2"].KeyPath,
		}},
		{name: "half-cert-without-key", cfg: Config{Reloader: mtlsReloader, CertFile: certPath}},
	} {
		t.Run("reject-"+tc.name, func(t *testing.T) {
			if err := tc.cfg.Validate(); err == nil {
				t.Fatalf("预期 %s Validate 返回错误，实际 nil", tc.name)
			}
			if _, err := NewServerTLSConfig(tc.cfg); err == nil {
				t.Fatalf("预期 %s NewServerTLSConfig 返回错误，实际 nil", tc.name)
			}
			if _, err := NewGRPCDialOption(tc.cfg, "127.0.0.1:443"); err == nil {
				t.Fatalf("预期 %s NewGRPCDialOption 返回错误，实际 nil", tc.name)
			}
		})
	}

	// 3. 磁盘 PEM 临时损坏/缺失期间，通过既有 Reloader 构造新选项不得重读磁盘，保持 Fail-Safe Keep-Last-Good。
	writeFileAtomic(t, caPath, []byte("corrupt"), 0o644)
	if err := os.Remove(certPath); err != nil {
		t.Fatal(err)
	}
	cfgDuringCorrupt := Config{
		Reloader:          mtlsReloader,
		CAFile:            caPath,
		CertFile:          certPath,
		KeyFile:           keyPath,
		RequireClientCert: true,
		AllowedClientOUs:  []string{RoleCLI, RoleMaster},
	}
	if err := cfgDuringCorrupt.Validate(); err != nil {
		t.Fatalf("磁盘损坏期间 Reloader Validate 不应重读磁盘，实际报错: %v", err)
	}
	if _, err := NewGRPCServerOption(cfgDuringCorrupt); err != nil {
		t.Fatalf("磁盘损坏期间构造服务端选项失败: %v", err)
	}
	if _, err := NewGRPCDialOption(cfgDuringCorrupt, "127.0.0.1:443"); err != nil {
		t.Fatalf("磁盘损坏期间构造客户端选项失败: %v", err)
	}
}

func TestCertReloaderStartWatchOnErrorAndUnregister(t *testing.T) {
	pki1 := GenerateTestPKI(t, []string{"master-1"}, nil, nil)
	pki2 := GenerateRotatedTestPKI(t, "err-watch-ca-v2", []string{"master-2"}, nil, nil)
	dir := t.TempDir()
	caPath := filepath.Join(dir, "ca.crt")
	certPath := filepath.Join(dir, "srv.crt")
	keyPath := filepath.Join(dir, "srv.key")
	copyFileAtomic(t, pki1.CACertPath, caPath, 0o644)
	copyFileAtomic(t, pki1.MasterCerts["master-1"].CertPath, certPath, 0o644)
	copyFileAtomic(t, pki1.MasterCerts["master-1"].KeyPath, keyPath, 0o600)

	reloader, err := NewCertReloader(Config{CAFile: caPath, CertFile: certPath, KeyFile: keyPath})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reloader.Close() })

	// 预取消 ctx 启动 StartWatch 必须直接返回且不增加 goroutine。
	canceledCtx, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	goroutinesBefore := runtime.NumGoroutine()
	reloader.StartWatch(canceledCtx, 20*time.Millisecond, true)
	if got := runtime.NumGoroutine(); got > goroutinesBefore {
		t.Fatalf("预取消 ctx 不应启动 watcher goroutine: before=%d after=%d", goroutinesBefore, got)
	}

	var errCount atomic.Int32
	var removedErrCount atomic.Int32
	var changeCount atomic.Int32
	errCh := make(chan error, 8)
	changeCh := make(chan struct{}, 4)

	unregErr := reloader.AddOnError(func(e error) {
		errCount.Add(1)
		select {
		case errCh <- e:
		default:
		}
	})
	unregRemoved := reloader.AddOnError(func(error) {
		removedErrCount.Add(1)
	})
	// 验证空回调与重复注销均安全无副作用。
	reloader.AddOnError(nil)()
	unregRemoved()
	unregRemoved()

	reloader.AddOnChange(func() {
		changeCount.Add(1)
		select {
		case changeCh <- struct{}{}:
		default:
		}
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reloader.StartWatch(ctx, 20*time.Millisecond, false)

	// 文件未变化时不得触发 onError 或 onChange。
	time.Sleep(70 * time.Millisecond)
	if errCount.Load() != 0 || changeCount.Load() != 0 {
		t.Fatalf("无变更正常 tick 不得触发回调: err=%d change=%d", errCount.Load(), changeCount.Load())
	}

	// 破坏 CA 文件应触发 onError，且已注销的回调不得触发。
	writeFileAtomic(t, caPath, []byte("corrupt-ca-pem"), 0o644)
	select {
	case gotErr := <-errCh:
		if gotErr == nil {
			t.Fatalf("onError 收到的错误不应为 nil")
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("等待 watcher onError 回调超时")
	}
	if removedErrCount.Load() != 0 || changeCount.Load() != 0 {
		t.Fatalf("坏文件期间回调计数异常: removed=%d change=%d", removedErrCount.Load(), changeCount.Load())
	}

	// 恢复合法新凭据后应触发 onChange，且不再持续触发 onError。
	copyFileAtomic(t, pki2.CACertPath, caPath, 0o644)
	copyFileAtomic(t, pki2.MasterCerts["master-2"].CertPath, certPath, 0o644)
	copyFileAtomic(t, pki2.MasterCerts["master-2"].KeyPath, keyPath, 0o600)
	select {
	case <-changeCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("等待恢复后 onChange 回调超时")
	}
	// 清空恢复窗口内可能已排队的旧错误后，验证稳定期不再递增。
	time.Sleep(40 * time.Millisecond)
	settledErr := errCount.Load()
	time.Sleep(70 * time.Millisecond)
	if errCount.Load() != settledErr {
		t.Fatalf("恢复正常后不得继续触发 onError: before=%d after=%d", settledErr, errCount.Load())
	}

	// 注销 active onError 后再次破坏文件，回调计数不得再增长。
	unregErr()
	unregErr()
	writeFileAtomic(t, caPath, []byte("corrupt-again"), 0o644)
	time.Sleep(80 * time.Millisecond)
	if errCount.Load() != settledErr {
		t.Fatalf("注销 onError 后不应继续收到错误回调: before=%d after=%d", settledErr, errCount.Load())
	}
}

func TestReloadingTransportCredsConcurrentAndServerHandshake(t *testing.T) {
	pki := GenerateTestPKI(t, []string{"master-1"}, nil, nil)
	evilPKI := GenerateRotatedTestPKI(t, "evil-ca", []string{"master-evil"}, nil, nil)

	srvReloader, err := NewCertReloader(Config{
		CAFile:            pki.CACertPath,
		CertFile:          pki.MasterCerts["master-1"].CertPath,
		KeyFile:           pki.MasterCerts["master-1"].KeyPath,
		RequireClientCert: true,
		AllowedClientOUs:  []string{RoleMaster, RoleCLI},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srvReloader.Close() })

	cliReloader, err := NewCertReloader(Config{
		CAFile:   pki.CACertPath,
		CertFile: pki.CLICert.CertPath,
		KeyFile:  pki.CLICert.KeyPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cliReloader.Close() })

	evilReloader, err := NewCertReloader(Config{
		CAFile:   pki.CACertPath,
		CertFile: evilPKI.MasterCerts["master-evil"].CertPath,
		KeyFile:  evilPKI.MasterCerts["master-evil"].KeyPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = evilReloader.Close() })

	srvCreds := srvReloader.ClientTransportCredentials("master-1:443")
	cliCreds := cliReloader.ClientTransportCredentials("master-1:443")
	evilCreds := evilReloader.ClientTransportCredentials("master-1:443")

	// 1. 真实验证 reloadingTransportCreds.ServerHandshake 成功（含 VerifiedChains）与拒绝未受信 CA。
	// 使用 loopback TCP 代替无缓冲 net.Pipe，避免 TLS close_notify 在并发关闭时互相阻塞。
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lis.Close() })
	doPipe := func(cc, sc *reloadingTransportCreds, wantVerified bool) error {
		sConnCh := make(chan net.Conn, 1)
		acceptErrCh := make(chan error, 1)
		go func() {
			scConn, err := lis.Accept()
			if err != nil {
				acceptErrCh <- err
				return
			}
			sConnCh <- scConn
		}()
		cConn, err := net.DialTimeout("tcp", lis.Addr().String(), 2*time.Second)
		if err != nil {
			return err
		}
		var sConn net.Conn
		select {
		case sConn = <-sConnCh:
		case err := <-acceptErrCh:
			_ = cConn.Close()
			return err
		case <-time.After(2 * time.Second):
			_ = cConn.Close()
			return context.DeadlineExceeded
		}

		srvErrCh := make(chan error, 1)
		go func() {
			conn, authInfo, err := sc.ServerHandshake(sConn)
			if err == nil {
				if wantVerified {
					tlsInfo, ok := authInfo.(credentials.TLSInfo)
					if !ok || len(tlsInfo.State.VerifiedChains) == 0 {
						t.Errorf("ServerHandshake 缺少 VerifiedChains")
					}
				}
				_ = conn.Close()
			} else {
				_ = sConn.Close()
			}
			srvErrCh <- err
		}()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		conn, authInfo, cliErr := cc.ClientHandshake(ctx, "master-1:443", cConn)
		if cliErr == nil {
			if wantVerified {
				tlsInfo, ok := authInfo.(credentials.TLSInfo)
				if !ok || len(tlsInfo.State.VerifiedChains) == 0 {
					t.Errorf("ClientHandshake 缺少 VerifiedChains")
				}
			}
			_ = conn.Close()
		} else {
			_ = cConn.Close()
		}
		srvErr := <-srvErrCh
		if cliErr != nil {
			return cliErr
		}
		return srvErr
	}

	srvRC := srvCreds.(*reloadingTransportCreds)
	cliRC := cliCreds.(*reloadingTransportCreds)
	evilRC := evilCreds.(*reloadingTransportCreds)

	if err := doPipe(cliRC, srvRC, true); err != nil {
		t.Fatalf("合法 mTLS ServerHandshake/ClientHandshake 失败: %v", err)
	}
	if err := doPipe(evilRC, srvRC, false); err == nil {
		t.Fatalf("未受信 CA 客户端通过 ServerHandshake 必须被拒绝")
	}

	// 2. 并发压测同一实例的 OverrideServerName / Info / Clone / ClientHandshake（在 -race 下验证无数据竞争）。
	// 每次握手使用独立 listener，避免多 goroutine 争抢同一个 Accept 队列导致连接配对错位。
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			wLis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Errorf("worker %d listen 失败: %v", id, err)
				return
			}
			defer wLis.Close()
			for j := 0; j < 20; j++ {
				if j%2 == 0 {
					_ = cliCreds.OverrideServerName("master-1")
				} else {
					_ = cliCreds.OverrideServerName("127.0.0.1")
				}
				_ = cliCreds.Info()
				cl := cliCreds.Clone().(*reloadingTransportCreds)
				_ = cl.Info()

				srvErrCh := make(chan error, 1)
				go func() {
					sConn, err := wLis.Accept()
					if err != nil {
						srvErrCh <- err
						return
					}
					conn, _, err := srvRC.ServerHandshake(sConn)
					if err == nil {
						_ = conn.Close()
					} else {
						_ = sConn.Close()
					}
					srvErrCh <- err
				}()
				cConn, err := net.DialTimeout("tcp", wLis.Addr().String(), 2*time.Second)
				if err != nil {
					t.Errorf("worker %d iter %d dial 失败: %v", id, j, err)
					return
				}
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				conn, authInfo, cliErr := cliRC.ClientHandshake(ctx, "master-1:443", cConn)
				cancel()
				if cliErr == nil {
					if tlsInfo, ok := authInfo.(credentials.TLSInfo); !ok || len(tlsInfo.State.VerifiedChains) == 0 {
						t.Errorf("worker %d iter %d 缺少 VerifiedChains", id, j)
					}
					_ = conn.Close()
				} else {
					_ = cConn.Close()
				}
				if srvErr := <-srvErrCh; cliErr != nil || srvErr != nil {
					t.Errorf("worker %d iter %d 并发握手失败: cli=%v srv=%v", id, j, cliErr, srvErr)
					return
				}
			}
		}(i)
	}
	wg.Wait()
}
