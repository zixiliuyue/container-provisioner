package main

import (
	"context"
	"net"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
)

func TestParseMasterFlags(t *testing.T) {
	cfg, err := parseMasterFlags(nil)
	if err != nil {
		t.Fatalf("parseMasterFlags(default): %v", err)
	}
	if cfg.HTTPListenAddr != "" {
		t.Fatalf("default HTTPListenAddr = %q, want empty (disabled)", cfg.HTTPListenAddr)
	}
	if cfg.Strategy != domain.StrategyBinPack {
		t.Fatalf("default Strategy = %q, want BinPack", cfg.Strategy)
	}

	cfg, err = parseMasterFlags([]string{"-http-listen", "127.0.0.1:0", "-strategy", "Spread"})
	if err != nil {
		t.Fatalf("parseMasterFlags(custom): %v", err)
	}
	if cfg.HTTPListenAddr != "127.0.0.1:0" || cfg.Strategy != domain.StrategySpread {
		t.Fatalf("unexpected cfg: %+v", cfg)
	}

	if _, err := parseMasterFlags([]string{"-strategy", "unknown"}); err == nil {
		t.Fatalf("expected error for invalid strategy")
	}
}

func TestServeHTTPGracefulShutdown(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := lis.Addr().String()

	sseConnected := make(chan struct{})
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ok", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /sse", func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "no flusher", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher.Flush()
		close(sseConnected)
		<-r.Context().Done()
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- serveHTTP(ctx, lis, mux, 3*time.Second)
	}()

	resp, err := http.Get("http://" + addr + "/ok")
	if err != nil {
		t.Fatalf("GET /ok: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /ok status = %d, want 200", resp.StatusCode)
	}

	sseResp, err := http.Get("http://" + addr + "/sse")
	if err != nil {
		t.Fatalf("GET /sse: %v", err)
	}
	defer sseResp.Body.Close()

	select {
	case <-sseConnected:
	case <-time.After(2 * time.Second):
		t.Fatalf("SSE handler did not start in time")
	}

	// 取消父上下文时应经由 BaseContext 立即取消在途 SSE，而非死等到 shutdownTimeout 超时。
	shutdownStart := time.Now()
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("serveHTTP returned error on shutdown: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("serveHTTP did not shut down promptly with active SSE stream")
	}
	if elapsed := time.Since(shutdownStart); elapsed > time.Second {
		t.Fatalf("graceful shutdown took %s, expected < 1s", elapsed)
	}
}

func TestParseMasterClusterAndTLSFlags(t *testing.T) {
	pki := tlsx.GenerateTestPKI(t, []string{"m1"}, nil, []string{"127.0.0.1"})
	m1 := pki.MasterCerts["m1"]

	// 默认 Raft 参数应与计划契约一致。
	defCfg, err := parseMasterFlags(nil)
	if err != nil {
		t.Fatalf("parseMasterFlags(default): %v", err)
	}
	if defCfg.RaftSnapshotThreshold != 512 ||
		defCfg.RaftHeartbeatInterval != 100*time.Millisecond ||
		defCfg.RaftElectionTimeout != 1000*time.Millisecond {
		t.Fatalf("unexpected default raft config: %+v", defCfg)
	}
	if defCfg.TLS != nil || defCfg.HTTPTLSConfig != nil || defCfg.HTTPTLSClientCA != "" {
		t.Fatalf("expected plaintext defaults, got tls=%+v httpTLS=%v clientCA=%q",
			defCfg.TLS, defCfg.HTTPTLSConfig != nil, defCfg.HTTPTLSClientCA)
	}

	// 单机模式允许单独设置 -node-id 而不提供 -peers。
	standaloneCfg, err := parseMasterFlags([]string{"-node-id", "solo-1"})
	if err != nil {
		t.Fatalf("parseMasterFlags(standalone node-id): %v", err)
	}
	if standaloneCfg.NodeID != "solo-1" || len(standaloneCfg.Peers) != 0 {
		t.Fatalf("unexpected standalone config: %+v", standaloneCfg)
	}

	// 完整集群与双端 mTLS 参数解析。
	fullCfg, err := parseMasterFlags([]string{
		"-node-id", "m1",
		"-peers", "m1=127.0.0.1:19090, m2=127.0.0.1:19091, m3=127.0.0.1:19092",
		"-raft-snapshot-threshold", "256",
		"-raft-heartbeat-interval", "80ms",
		"-raft-election-timeout", "800ms",
		"-tls-ca", pki.CACertPath,
		"-tls-cert", m1.CertPath,
		"-tls-key", m1.KeyPath,
		"-tls-server-name", "master-peer.local",
		"-tls-agent-server-name", "agent-node.local",
		"-http-tls-cert", m1.CertPath,
		"-http-tls-key", m1.KeyPath,
		"-http-tls-client-ca", pki.CACertPath,
	})
	if err != nil {
		t.Fatalf("parseMasterFlags(full): %v", err)
	}
	if fullCfg.NodeID != "m1" || len(fullCfg.Peers) != 3 ||
		fullCfg.Peers[0].ID != "m1" || fullCfg.Peers[0].Address != "127.0.0.1:19090" ||
		fullCfg.Peers[2].ID != "m3" || fullCfg.Peers[2].Address != "127.0.0.1:19092" {
		t.Fatalf("unexpected parsed peers: node=%q peers=%+v", fullCfg.NodeID, fullCfg.Peers)
	}
	if fullCfg.RaftSnapshotThreshold != 256 ||
		fullCfg.RaftHeartbeatInterval != 80*time.Millisecond ||
		fullCfg.RaftElectionTimeout != 800*time.Millisecond {
		t.Fatalf("unexpected parsed raft params: %+v", fullCfg)
	}
	if fullCfg.TLS == nil || !fullCfg.TLS.RequireClientCert || len(fullCfg.TLS.AllowedClientOUs) != 0 ||
		fullCfg.TLS.ServerName != "master-peer.local" || fullCfg.AgentServerName != "agent-node.local" {
		t.Fatalf("unexpected gRPC TLS config: %+v agentServerName=%q", fullCfg.TLS, fullCfg.AgentServerName)
	}
	if fullCfg.HTTPTLSConfig == nil || fullCfg.HTTPTLSClientCA != pki.CACertPath {
		t.Fatalf("expected HTTP mTLS config populated, got cfg=%v clientCA=%q", fullCfg.HTTPTLSConfig != nil, fullCfg.HTTPTLSClientCA)
	}

	missingFile := filepath.Join(t.TempDir(), "missing.pem")
	invalidCases := []struct {
		name string
		args []string
	}{
		{name: "peers without node-id", args: []string{"-peers", "m1=127.0.0.1:9090"}},
		{name: "peers missing local node-id", args: []string{"-node-id", "m9", "-peers", "m1=127.0.0.1:9090,m2=127.0.0.1:9091"}},
		{name: "peers malformed entry", args: []string{"-node-id", "m1", "-peers", "m1-no-equals"}},
		{name: "peers empty id", args: []string{"-node-id", "m1", "-peers", "=127.0.0.1:9090"}},
		{name: "peers empty addr", args: []string{"-node-id", "m1", "-peers", "m1="}},
		{name: "peers duplicate id", args: []string{"-node-id", "m1", "-peers", "m1=127.0.0.1:9090,m1=127.0.0.1:9091"}},
		{name: "peers trailing comma empty item", args: []string{"-node-id", "m1", "-peers", "m1=127.0.0.1:9090,"}},
		{name: "raft snapshot threshold zero", args: []string{"-raft-snapshot-threshold", "0"}},
		{name: "raft snapshot threshold negative", args: []string{"-raft-snapshot-threshold", "-1"}},
		{name: "raft heartbeat zero", args: []string{"-raft-heartbeat-interval", "0s"}},
		{name: "raft election zero", args: []string{"-raft-election-timeout", "0s"}},
		{name: "raft election not greater than heartbeat", args: []string{"-raft-heartbeat-interval", "200ms", "-raft-election-timeout", "200ms"}},
		{name: "grpc tls only ca", args: []string{"-tls-ca", pki.CACertPath}},
		{name: "grpc tls cert key without ca", args: []string{"-tls-cert", m1.CertPath, "-tls-key", m1.KeyPath}},
		{name: "grpc tls only server name", args: []string{"-tls-server-name", "master.local"}},
		{name: "grpc tls only agent server name", args: []string{"-tls-agent-server-name", "agent.local"}},
		{name: "grpc tls missing file fail-closed", args: []string{"-tls-ca", missingFile, "-tls-cert", m1.CertPath, "-tls-key", m1.KeyPath}},
		{name: "http tls only cert", args: []string{"-http-tls-cert", m1.CertPath}},
		{name: "http tls only key", args: []string{"-http-tls-key", m1.KeyPath}},
		{name: "http tls only client ca", args: []string{"-http-tls-client-ca", pki.CACertPath}},
		{name: "http tls missing file fail-closed", args: []string{"-http-tls-cert", missingFile, "-http-tls-key", m1.KeyPath}},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseMasterFlags(tc.args); err == nil {
				t.Fatalf("expected error for args %v, got nil", tc.args)
			}
		})
	}
}

func TestParseMasterRBACFlags(t *testing.T) {
	pki := tlsx.GenerateTestPKI(t, []string{"m1"}, nil, []string{"127.0.0.1"})
	m1 := pki.MasterCerts["m1"]

	// 默认关闭 RBAC，兼容既有 Phase 1~7 部署与单测。
	defCfg, err := parseMasterFlags(nil)
	if err != nil {
		t.Fatalf("parseMasterFlags(default): %v", err)
	}
	if defCfg.RBACEnabled {
		t.Fatalf("default RBACEnabled = true, want false")
	}
	if len(defCfg.RBACAdmins) != 0 {
		t.Fatalf("default RBACAdmins = %v, want empty", defCfg.RBACAdmins)
	}

	// 启用 RBAC 但未配置 gRPC mTLS 必须 fail-closed，避免启动后所有 RPC 全部返回 Unauthenticated。
	_, err = parseMasterFlags([]string{"-rbac-enabled"})
	if err == nil {
		t.Fatalf("expected error when -rbac-enabled is set without TLS")
	}
	wantErr := "-rbac-enabled requires gRPC mTLS (-tls-ca, -tls-cert, -tls-key)"
	if err.Error() != wantErr {
		t.Fatalf("unexpected error = %q, want %q", err.Error(), wantErr)
	}

	// 启用 RBAC + gRPC mTLS + 多管理员 CN 白名单（含首尾空白）应精确解析并去重保序。
	cfg, err := parseMasterFlags([]string{
		"-tls-ca", pki.CACertPath,
		"-tls-cert", m1.CertPath,
		"-tls-key", m1.KeyPath,
		"-rbac-enabled",
		"-rbac-admins", " cluster-admin , ops-admin, cluster-admin ",
	})
	if err != nil {
		t.Fatalf("parseMasterFlags(rbac+tls): %v", err)
	}
	if !cfg.RBACEnabled {
		t.Fatalf("RBACEnabled = false, want true")
	}
	if len(cfg.RBACAdmins) != 2 || cfg.RBACAdmins[0] != "cluster-admin" || cfg.RBACAdmins[1] != "ops-admin" {
		t.Fatalf("unexpected RBACAdmins = %v, want [cluster-admin ops-admin]", cfg.RBACAdmins)
	}

	// 允许开启 RBAC 而不传 -rbac-admins（可仅依靠 OU=master 或已持久化的 RBAC 策略）。
	emptyAdminCfg, err := parseMasterFlags([]string{
		"-tls-ca", pki.CACertPath,
		"-tls-cert", m1.CertPath,
		"-tls-key", m1.KeyPath,
		"-rbac-enabled",
	})
	if err != nil {
		t.Fatalf("parseMasterFlags(rbac without admins): %v", err)
	}
	if !emptyAdminCfg.RBACEnabled || len(emptyAdminCfg.RBACAdmins) != 0 {
		t.Fatalf("unexpected emptyAdminCfg: enabled=%v admins=%v", emptyAdminCfg.RBACEnabled, emptyAdminCfg.RBACAdmins)
	}

	invalidCases := []struct {
		name string
		args []string
	}{
		{name: "empty item in middle", args: []string{"-rbac-admins", "alice,,bob"}},
		{name: "trailing comma empty item", args: []string{"-rbac-admins", "alice,"}},
		{name: "leading comma empty item", args: []string{"-rbac-admins", ",alice"}},
		{name: "only comma", args: []string{"-rbac-admins", ","}},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseMasterFlags(tc.args); err == nil {
				t.Fatalf("expected error for args %v, got nil", tc.args)
			}
		})
	}
}

func TestParseMasterServiceCIDRFlag(t *testing.T) {
	// 默认值必须与领域常量 DefaultServiceCIDR("10.96.0.0/16") 保持一致。
	defCfg, err := parseMasterFlags(nil)
	if err != nil {
		t.Fatalf("parseMasterFlags(default): %v", err)
	}
	if defCfg.ServiceCIDR != domain.DefaultServiceCIDR {
		t.Fatalf("default ServiceCIDR = %q, want %q", defCfg.ServiceCIDR, domain.DefaultServiceCIDR)
	}

	// 自定义合法 IPv4 CIDR 应原样裁剪并透传。
	customCfg, err := parseMasterFlags([]string{"-service-cidr", " 10.97.0.0/24 "})
	if err != nil {
		t.Fatalf("parseMasterFlags(custom service-cidr): %v", err)
	}
	if customCfg.ServiceCIDR != "10.97.0.0/24" {
		t.Fatalf("custom ServiceCIDR = %q, want %q", customCfg.ServiceCIDR, "10.97.0.0/24")
	}

	// 非法网段（过小前缀、IPv6、空串与格式错误）必须在参数解析阶段 fail-closed 拦截。
	invalidCases := []struct {
		name string
		val  string
	}{
		{name: "too small prefix /30", val: "10.96.0.0/30"},
		{name: "ipv6 cidr", val: "fd00::/112"},
		{name: "empty string", val: ""},
		{name: "malformed cidr", val: "not-a-cidr"},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseMasterFlags([]string{"-service-cidr", tc.val}); err == nil {
				t.Fatalf("expected parseMasterFlags to reject -service-cidr=%q", tc.val)
			}
		})
	}
}
