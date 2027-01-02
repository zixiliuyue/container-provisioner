package main

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/runtime"
	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
)

func TestBuildDriverLinux(t *testing.T) {
	stateDir := t.TempDir()
	drv, resolvedDir, err := buildDriver(agentFlags{
		DriverName: "linux",
		NodeID:     "node-linux",
		StateDir:   stateDir,
		PortStart:  20000,
		PortEnd:    20100,
	})
	if err != nil {
		t.Fatalf("buildDriver(linux) failed: %v", err)
	}
	if drv == nil {
		t.Fatalf("buildDriver(linux) returned nil driver")
	}
	if drv.Name() != "linux" {
		t.Fatalf("drv.Name() = %q, want linux", drv.Name())
	}
	if resolvedDir != stateDir {
		t.Fatalf("resolvedDir = %q, want %q", resolvedDir, stateDir)
	}

	wantDefault := fmt.Sprintf("/tmp/rail-agent-%s", "node-default-test")
	t.Cleanup(func() { _ = os.RemoveAll(wantDefault) })
	drvDefault, defaultDir, err := buildDriver(agentFlags{
		DriverName: "linux",
		NodeID:     "node-default-test",
		PortStart:  20000,
		PortEnd:    20100,
	})
	if err != nil {
		t.Fatalf("buildDriver(linux, empty stateDir) failed: %v", err)
	}
	if drvDefault.Name() != "linux" {
		t.Fatalf("drvDefault.Name() = %q, want linux", drvDefault.Name())
	}
	if defaultDir != wantDefault {
		t.Fatalf("defaultDir = %q, want %q", defaultDir, wantDefault)
	}

	_, _, err = buildDriver(agentFlags{
		DriverName: "unknown",
		NodeID:     "n1",
		StateDir:   stateDir,
		PortStart:  20000,
		PortEnd:    20100,
	})
	if err == nil || !strings.Contains(err.Error(), "linux") {
		t.Fatalf("expected invalid driver error mentioning linux, got %v", err)
	}
}

func TestParseAndBuildDriverOCIAndStorageFlags(t *testing.T) {
	pki := tlsx.GenerateTestPKI(t, []string{"m1"}, []string{"node-1"}, []string{"127.0.0.1"})
	tmpDir := t.TempDir()
	authFile := filepath.Join(tmpDir, "auth.json")
	if err := os.WriteFile(authFile, []byte(`{"auths":{"registry.local:5000":{"username":"u","password":"p"}}}`), 0o600); err != nil {
		t.Fatalf("write auth.json: %v", err)
	}
	allowA := filepath.Join(tmpDir, "allow-a")
	allowB := filepath.Join(tmpDir, "allow-b")

	// 默认参数必须保持 auto 与空列表，以兼容现有 proc/sim 启动路径。
	defCfg, err := parseAgentFlags([]string{"-node-id", "node-def"})
	if err != nil {
		t.Fatalf("parseAgentFlags defaults failed: %v", err)
	}
	if defCfg.StorageDriver != "auto" {
		t.Fatalf("default StorageDriver = %q, want auto", defCfg.StorageDriver)
	}
	if len(defCfg.VolumeAllowedPrefixes) != 0 || len(defCfg.OCIInsecureRegistries) != 0 ||
		defCfg.OCITLSCAFile != "" || defCfg.OCIAuthFile != "" {
		t.Fatalf("expected empty default volume/OCI flags, got %+v", defCfg)
	}

	// proc 与 sim 驱动使用默认空 volume prefixes 仍应正常构造。
	for _, drvName := range []string{"proc", "sim"} {
		cfg := defCfg
		cfg.DriverName = drvName
		cfg.StateDir = filepath.Join(tmpDir, "state-"+drvName)
		drv, _, err := buildDriver(cfg)
		if err != nil {
			t.Fatalf("buildDriver(%s) with default flags failed: %v", drvName, err)
		}
		if drv.Name() != drvName {
			t.Fatalf("drv.Name() = %q, want %s", drv.Name(), drvName)
		}
	}

	// 显式传入全部 5 个新参数时应精确解析并完整映射到 linux.Config。
	fullCfg, err := parseAgentFlags([]string{
		"-node-id", "node-oci",
		"-driver", "linux",
		"-storage-driver", " VFS ",
		"-volume-allowed-prefixes", fmt.Sprintf(" %s , , %s ", allowA, allowB),
		"-oci-insecure-registries", " localhost:5000 , registry.internal ",
		"-oci-tls-ca", pki.CACertPath,
		"-oci-auth-file", authFile,
	})
	if err != nil {
		t.Fatalf("parseAgentFlags full OCI/storage flags failed: %v", err)
	}
	if fullCfg.StorageDriver != "vfs" {
		t.Fatalf("StorageDriver = %q, want vfs", fullCfg.StorageDriver)
	}
	wantPrefixes := []string{allowA, allowB}
	if !reflect.DeepEqual(fullCfg.VolumeAllowedPrefixes, wantPrefixes) {
		t.Fatalf("VolumeAllowedPrefixes = %v, want %v", fullCfg.VolumeAllowedPrefixes, wantPrefixes)
	}
	wantInsecure := []string{"localhost:5000", "registry.internal"}
	if !reflect.DeepEqual(fullCfg.OCIInsecureRegistries, wantInsecure) {
		t.Fatalf("OCIInsecureRegistries = %v, want %v", fullCfg.OCIInsecureRegistries, wantInsecure)
	}
	if fullCfg.OCITLSCAFile != pki.CACertPath || fullCfg.OCIAuthFile != authFile {
		t.Fatalf("unexpected OCI file flags: ca=%q auth=%q", fullCfg.OCITLSCAFile, fullCfg.OCIAuthFile)
	}

	stateDir := filepath.Join(tmpDir, "linux-state")
	alloc := runtime.NewPortAllocator(20000, 20010, false)
	linuxCfg := buildLinuxConfig(fullCfg, stateDir, alloc)
	if linuxCfg.StateDir != stateDir || linuxCfg.PortAllocator != alloc ||
		linuxCfg.StorageDriver != "vfs" ||
		!reflect.DeepEqual(linuxCfg.VolumeAllowedPrefixes, wantPrefixes) ||
		!reflect.DeepEqual(linuxCfg.OCIInsecureRegistries, wantInsecure) ||
		linuxCfg.OCITLSCAFile != pki.CACertPath ||
		linuxCfg.OCIAuthFile != authFile {
		t.Fatalf("unexpected linux.Config: %+v", linuxCfg)
	}

	fullCfg.StateDir = stateDir
	if drv, _, err := buildDriver(fullCfg); err != nil || drv.Name() != "linux" {
		t.Fatalf("buildDriver(linux) with valid OCI/storage flags failed: drv=%v err=%v", drv, err)
	}

	// 验证 buildDriver 确实将 StorageDriver/OCITLSCAFile/OCIAuthFile 透传至 linux.NewDriver。
	for _, tc := range []struct {
		name string
		cfg  agentFlags
	}{
		{"invalid_storage_in_buildDriver", agentFlags{DriverName: "linux", NodeID: "n1", StateDir: stateDir, PortStart: 20000, PortEnd: 20010, StorageDriver: "zfs"}},
		{"missing_ca_in_buildDriver", agentFlags{DriverName: "linux", NodeID: "n1", StateDir: stateDir, PortStart: 20000, PortEnd: 20010, OCITLSCAFile: filepath.Join(tmpDir, "missing.pem")}},
		{"missing_auth_in_buildDriver", agentFlags{DriverName: "linux", NodeID: "n1", StateDir: stateDir, PortStart: 20000, PortEnd: 20010, OCIAuthFile: filepath.Join(tmpDir, "missing-auth.json")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := buildDriver(tc.cfg); err == nil {
				t.Fatalf("expected buildDriver error for %s", tc.name)
			}
		})
	}

	// Fail-Closed 启动校验：拒绝非法存储驱动、相对挂载前缀、无效 CA 与损坏 auth.json，且不得泄露凭据原文。
	badCA := filepath.Join(tmpDir, "bad-oci-ca.pem")
	if err := os.WriteFile(badCA, []byte("not-a-valid-pem"), 0o600); err != nil {
		t.Fatalf("write bad-oci-ca.pem: %v", err)
	}
	const dummySecret = "SUPER_SECRET_TOKEN_SHOULD_NOT_LEAK"
	badAuthJSON := filepath.Join(tmpDir, "bad-auth.json")
	if err := os.WriteFile(badAuthJSON, []byte(`{"auths":{"reg":{"password":"`+dummySecret+`"`), 0o600); err != nil {
		t.Fatalf("write bad-auth.json: %v", err)
	}
	badAuthBase64 := filepath.Join(tmpDir, "bad-b64-auth.json")
	if err := os.WriteFile(badAuthBase64, []byte(`{"auths":{"reg":{"auth":"!!!`+dummySecret+`!!!"}}}`), 0o600); err != nil {
		t.Fatalf("write bad-b64-auth.json: %v", err)
	}

	failCases := []struct {
		name      string
		args      []string
		noContain string
	}{
		{"invalid_storage_driver", []string{"-node-id", "n1", "-storage-driver", "zfs"}, ""},
		{"relative_volume_prefix", []string{"-node-id", "n1", "-volume-allowed-prefixes", "relative/dir"}, ""},
		{"root_volume_prefix", []string{"-node-id", "n1", "-volume-allowed-prefixes", "/"}, ""},
		{"multi_slash_root_volume_prefix", []string{"-node-id", "n1", "-volume-allowed-prefixes", "///"}, ""},
		{"list_with_root_volume_prefix", []string{"-node-id", "n1", "-volume-allowed-prefixes", allowA + ", /"}, ""},
		{"missing_oci_tls_ca", []string{"-node-id", "n1", "-oci-tls-ca", filepath.Join(tmpDir, "missing-ca.pem")}, ""},
		{"invalid_oci_tls_ca_pem", []string{"-node-id", "n1", "-oci-tls-ca", badCA}, ""},
		{"missing_oci_auth_file", []string{"-node-id", "n1", "-oci-auth-file", filepath.Join(tmpDir, "missing-auth.json")}, ""},
		{"malformed_oci_auth_json", []string{"-node-id", "n1", "-oci-auth-file", badAuthJSON}, dummySecret},
		{"malformed_oci_auth_base64", []string{"-node-id", "n1", "-oci-auth-file", badAuthBase64}, dummySecret},
	}
	for _, tc := range failCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := parseAgentFlags(tc.args)
			if err == nil {
				t.Fatalf("expected parseAgentFlags to fail closed for %s", tc.name)
			}
			if tc.noContain != "" && strings.Contains(err.Error(), tc.noContain) {
				t.Fatalf("error message leaked secret material for %s: %v", tc.name, err)
			}
		})
	}
}

func TestParseAgentFlagsMultiMaster(t *testing.T) {
	cfg, err := parseAgentFlags([]string{
		"-node-id", "node-1",
		"-master", " 127.0.0.1:9091 , 127.0.0.1:9092,127.0.0.1:9091, ,127.0.0.1:9093 ",
	})
	if err != nil {
		t.Fatalf("parseAgentFlags multi-master failed: %v", err)
	}
	want := []string{"127.0.0.1:9091", "127.0.0.1:9092", "127.0.0.1:9093"}
	if !reflect.DeepEqual(cfg.MasterAddrs, want) {
		t.Fatalf("MasterAddrs = %v, want %v", cfg.MasterAddrs, want)
	}
	if cfg.ServerTLS != nil || cfg.ClientTLS != nil {
		t.Fatalf("expected nil TLS configs when no TLS flags set, got server=%+v client=%+v", cfg.ServerTLS, cfg.ClientTLS)
	}

	if _, err := parseAgentFlags([]string{"-node-id", "node-1", "-master", " , "}); err == nil {
		t.Fatal("expected error for empty -master list")
	}
}

func TestParseAgentFlagsTLSFailClosed(t *testing.T) {
	pki := tlsx.GenerateTestPKI(t, []string{"m1"}, []string{"node-1"}, []string{"127.0.0.1"})
	pair := pki.AgentCerts["node-1"]

	// 全量 TLS 参数成功构建双向 mTLS 服务端（限定 OU=master）与客户端配置。
	cfg, err := parseAgentFlags([]string{
		"-node-id", "node-1",
		"-master", "127.0.0.1:9091,127.0.0.1:9092",
		"-tls-ca", pki.CACertPath,
		"-tls-cert", pair.CertPath,
		"-tls-key", pair.KeyPath,
		"-tls-server-name", "master.internal",
	})
	if err != nil {
		t.Fatalf("parseAgentFlags with full TLS flags failed: %v", err)
	}
	if cfg.ServerTLS == nil || !cfg.ServerTLS.RequireClientCert || !reflect.DeepEqual(cfg.ServerTLS.AllowedClientOUs, []string{tlsx.RoleMaster}) {
		t.Fatalf("unexpected ServerTLS: %+v", cfg.ServerTLS)
	}
	if cfg.ClientTLS == nil || cfg.ClientTLS.ServerName != "master.internal" || cfg.ClientTLS.CAFile != pki.CACertPath {
		t.Fatalf("unexpected ClientTLS: %+v", cfg.ClientTLS)
	}

	// 不带 -tls-server-name 也应合法（由 LeaderPool 按各 Master 地址校验 SAN）。
	cfgNoSN, err := parseAgentFlags([]string{
		"-node-id", "node-1",
		"-tls-ca", pki.CACertPath,
		"-tls-cert", pair.CertPath,
		"-tls-key", pair.KeyPath,
	})
	if err != nil {
		t.Fatalf("parseAgentFlags with CA/cert/key and empty server name failed: %v", err)
	}
	if cfgNoSN.ClientTLS == nil || cfgNoSN.ClientTLS.ServerName != "" {
		t.Fatalf("unexpected ClientTLS when server name omitted: %+v", cfgNoSN.ClientTLS)
	}

	badCA := filepath.Join(t.TempDir(), "bad-ca.crt")
	if err := os.WriteFile(badCA, []byte("not-a-pem"), 0o644); err != nil {
		t.Fatalf("write bad CA: %v", err)
	}

	cases := []struct {
		name string
		args []string
	}{
		{"ca_only", []string{"-node-id", "n1", "-tls-ca", pki.CACertPath}},
		{"cert_only", []string{"-node-id", "n1", "-tls-cert", pair.CertPath}},
		{"key_only", []string{"-node-id", "n1", "-tls-key", pair.KeyPath}},
		{"server_name_only", []string{"-node-id", "n1", "-tls-server-name", "master.internal"}},
		{"ca_and_cert_only", []string{"-node-id", "n1", "-tls-ca", pki.CACertPath, "-tls-cert", pair.CertPath}},
		{"ca_and_key_only", []string{"-node-id", "n1", "-tls-ca", pki.CACertPath, "-tls-key", pair.KeyPath}},
		{"cert_and_key_without_ca", []string{"-node-id", "n1", "-tls-cert", pair.CertPath, "-tls-key", pair.KeyPath}},
		{"ca_and_server_name_only", []string{"-node-id", "n1", "-tls-ca", pki.CACertPath, "-tls-server-name", "master.internal"}},
		{"invalid_ca_pem", []string{"-node-id", "n1", "-tls-ca", badCA, "-tls-cert", pair.CertPath, "-tls-key", pair.KeyPath}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseAgentFlags(tc.args); err == nil {
				t.Fatalf("expected parseAgentFlags to fail closed for %s", tc.name)
			}
		})
	}
}

func TestParseAgentFlagsDNSAndServiceProxy(t *testing.T) {
	// 默认关闭 DNS 与 ServiceProxy，兼容现有部署路径。
	defCfg, err := parseAgentFlags([]string{"-node-id", "node-def"})
	if err != nil {
		t.Fatalf("parseAgentFlags(default) failed: %v", err)
	}
	if defCfg.DNSEnabled || defCfg.DNSListen != "" || len(defCfg.DNSUpstreams) != 0 ||
		defCfg.DNSClusterDomain != "cluster.local" || defCfg.ServiceProxyEnabled || defCfg.ServiceProxyListenHost != "" {
		t.Fatalf("unexpected default DNS/ServiceProxy flags: %+v", defCfg)
	}
	defAgentCfg := buildAgentConfig(defCfg)
	if defAgentCfg.DNS != nil || defAgentCfg.ServiceProxy != nil {
		t.Fatalf("expected nil DNS/ServiceProxy agent configs when disabled, got dns=%+v proxy=%+v", defAgentCfg.DNS, defAgentCfg.ServiceProxy)
	}
	defLinuxCfg := buildLinuxConfig(defCfg, t.TempDir(), runtime.NewPortAllocator(20000, 20010, false))
	if defLinuxCfg.DNSServerIP != "" || len(defLinuxCfg.DNSUpstream) != 0 {
		t.Fatalf("expected empty linux DNS fields when disabled, got ip=%q upstreams=%v", defLinuxCfg.DNSServerIP, defLinuxCfg.DNSUpstream)
	}

	// 启用 DNS 但未指定 -dns-listen 时应默认回填 10.88.0.1:53，并映射到 linux.Config.DNSServerIP。
	defaultListenCfg, err := parseAgentFlags([]string{"-node-id", "node-dns", "-dns-enabled"})
	if err != nil {
		t.Fatalf("parseAgentFlags(-dns-enabled) failed: %v", err)
	}
	if defaultListenCfg.DNSListen != "10.88.0.1:53" {
		t.Fatalf("default DNSListen = %q, want 10.88.0.1:53", defaultListenCfg.DNSListen)
	}
	defaultListenLinux := buildLinuxConfig(defaultListenCfg, t.TempDir(), runtime.NewPortAllocator(20000, 20010, false))
	if defaultListenLinux.DNSServerIP != "10.88.0.1" {
		t.Fatalf("default linux DNSServerIP = %q, want 10.88.0.1", defaultListenLinux.DNSServerIP)
	}

	// 全量启用 DNS 与 ServiceProxy 并自定义上游、根域和监听地址。
	fullCfg, err := parseAgentFlags([]string{
		"-node-id", "node-full",
		"-dns-enabled",
		"-dns-listen", "10.88.0.53:5353",
		"-dns-upstreams", " 8.8.8.8 , 1.1.1.1:5353 , ",
		"-dns-cluster-domain", "mesh.local",
		"-service-proxy-enabled",
		"-service-proxy-listen-host", "10.88.0.1",
	})
	if err != nil {
		t.Fatalf("parseAgentFlags(full dns+proxy) failed: %v", err)
	}
	wantUpstreams := []string{"8.8.8.8", "1.1.1.1:5353"}
	if !fullCfg.DNSEnabled || fullCfg.DNSListen != "10.88.0.53:5353" ||
		!reflect.DeepEqual(fullCfg.DNSUpstreams, wantUpstreams) ||
		fullCfg.DNSClusterDomain != "mesh.local" ||
		!fullCfg.ServiceProxyEnabled || fullCfg.ServiceProxyListenHost != "10.88.0.1" {
		t.Fatalf("unexpected full DNS/ServiceProxy cfg: %+v", fullCfg)
	}
	agCfg := buildAgentConfig(fullCfg)
	if agCfg.DNS == nil || !agCfg.DNS.Enabled || agCfg.DNS.ListenAddr != "10.88.0.53:5353" ||
		!reflect.DeepEqual(agCfg.DNS.UpstreamServers, wantUpstreams) || agCfg.DNS.ClusterDomain != "mesh.local" {
		t.Fatalf("unexpected agent.Config.DNS: %+v", agCfg.DNS)
	}
	if agCfg.ServiceProxy == nil || !agCfg.ServiceProxy.Enabled || agCfg.ServiceProxy.NodeID != "node-full" ||
		agCfg.ServiceProxy.ListenHost != "10.88.0.1" {
		t.Fatalf("unexpected agent.Config.ServiceProxy: %+v", agCfg.ServiceProxy)
	}
	linuxCfg := buildLinuxConfig(fullCfg, t.TempDir(), runtime.NewPortAllocator(20000, 20010, false))
	if linuxCfg.DNSServerIP != "10.88.0.53" || !reflect.DeepEqual(linuxCfg.DNSUpstream, wantUpstreams) || linuxCfg.DNSClusterDomain != "mesh.local" {
		t.Fatalf("unexpected linuxCfg DNS fields: ip=%q upstreams=%v domain=%q", linuxCfg.DNSServerIP, linuxCfg.DNSUpstream, linuxCfg.DNSClusterDomain)
	}

	// 未启用 -dns-enabled 但显式传了 -dns-upstreams 时，linux.Config.DNSUpstream 必须保持为空。
	disabledUpCfg, err := parseAgentFlags([]string{"-node-id", "node-off", "-dns-upstreams", "8.8.8.8"})
	if err != nil {
		t.Fatalf("parseAgentFlags(disabled dns with upstreams) failed: %v", err)
	}
	disabledUpLinux := buildLinuxConfig(disabledUpCfg, t.TempDir(), runtime.NewPortAllocator(20000, 20010, false))
	if len(disabledUpLinux.DNSUpstream) != 0 {
		t.Fatalf("expected empty linux DNSUpstream when DNSEnabled=false, got %v", disabledUpLinux.DNSUpstream)
	}

	// ServiceProxy VIPManager 接线：仅在 -driver=linux 且未覆盖 -service-proxy-listen-host 时自动挂载 NetlinkVIPManager("lo")。
	linuxProxyCfg := agentFlags{NodeID: "n-vip", DriverName: "linux", ServiceProxyEnabled: true}
	if got := buildAgentConfig(linuxProxyCfg); got.ServiceProxy == nil || got.ServiceProxy.VIPManager == nil {
		t.Fatalf("expected NetlinkVIPManager attached for linux driver without listen host, got %+v", got.ServiceProxy)
	}
	linuxOverrideCfg := agentFlags{NodeID: "n-vip", DriverName: "linux", ServiceProxyEnabled: true, ServiceProxyListenHost: "10.88.0.1"}
	if got := buildAgentConfig(linuxOverrideCfg); got.ServiceProxy == nil || got.ServiceProxy.VIPManager != nil {
		t.Fatalf("expected nil VIPManager when ServiceProxyListenHost is explicitly set, got %+v", got.ServiceProxy)
	}
	for _, nonLinux := range []string{"proc", "sim"} {
		cfg := agentFlags{NodeID: "n-nonlinux", DriverName: nonLinux, ServiceProxyEnabled: true}
		if got := buildAgentConfig(cfg); got.ServiceProxy == nil || got.ServiceProxy.VIPManager != nil {
			t.Fatalf("expected nil VIPManager for driver=%s, got %+v", nonLinux, got.ServiceProxy)
		}
	}

	// 监听 0.0.0.0:53 或 :53 时 linux.Config.DNSServerIP 必须留空以回退网桥网关 IP。
	for _, listenAddr := range []string{"0.0.0.0:53", ":53"} {
		wildCfg, err := parseAgentFlags([]string{"-node-id", "node-wild", "-dns-enabled", "-dns-listen", listenAddr})
		if err != nil {
			t.Fatalf("parseAgentFlags(%s) failed: %v", listenAddr, err)
		}
		wildLinux := buildLinuxConfig(wildCfg, t.TempDir(), runtime.NewPortAllocator(20000, 20010, false))
		if wildLinux.DNSServerIP != "" {
			t.Fatalf("listen=%s: expected empty linux DNSServerIP fallback, got %q", listenAddr, wildLinux.DNSServerIP)
		}
	}

	// Fail-Closed：无论是否显式开启 -dns-enabled，非空非法监听地址、端口、上游 DNS、根域或代理监听 IP 都必须拒绝。
	invalidCases := []struct {
		name string
		args []string
	}{
		{"invalid_dns_listen_no_port", []string{"-node-id", "n1", "-dns-enabled", "-dns-listen", "10.88.0.1"}},
		{"invalid_dns_listen_bad_port", []string{"-node-id", "n1", "-dns-enabled", "-dns-listen", "10.88.0.1:99999"}},
		{"invalid_dns_listen_non_numeric_port", []string{"-node-id", "n1", "-dns-listen", "10.88.0.1:dns"}},
		{"invalid_dns_upstream_enabled", []string{"-node-id", "n1", "-dns-enabled", "-dns-upstreams", "not-an-ip"}},
		{"invalid_dns_upstream_disabled_explicit", []string{"-node-id", "n1", "-dns-upstreams", "8.8.8.8,bad-upstream"}},
		{"invalid_dns_upstream_port_zero", []string{"-node-id", "n1", "-dns-upstreams", "8.8.8.8:0"}},
		{"invalid_dns_cluster_domain_disabled", []string{"-node-id", "n1", "-dns-cluster-domain", "bad..domain"}},
		{"invalid_dns_cluster_domain_enabled", []string{"-node-id", "n1", "-dns-enabled", "-dns-cluster-domain", "Bad.Local"}},
		{"invalid_service_proxy_listen_host", []string{"-node-id", "n1", "-service-proxy-listen-host", "not-an-ip"}},
		{"invalid_service_proxy_listen_host_enabled", []string{"-node-id", "n1", "-service-proxy-enabled", "-service-proxy-listen-host", "10.88.0.1:80"}},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseAgentFlags(tc.args); err == nil {
				t.Fatalf("expected parseAgentFlags to fail closed for %s", tc.name)
			}
		})
	}
}

func TestParseAgentFlagsGCAndTLSReload(t *testing.T) {
	// 默认值检查：TLS 热轮换周期默认 5s，GC 默认关闭且阈值为 85/75/30s/0/false。
	defCfg, err := parseAgentFlags([]string{"-node-id", "node-def"})
	if err != nil {
		t.Fatalf("parseAgentFlags(default) failed: %v", err)
	}
	if defCfg.TLSReloadInterval != 5*time.Second ||
		defCfg.GCEnabled ||
		defCfg.GCHighPercent != 85 ||
		defCfg.GCLowPercent != 75 ||
		defCfg.GCInterval != 30*time.Second ||
		defCfg.GCMaxUnusedBytes != 0 ||
		defCfg.GCEvictNoExecute {
		t.Fatalf("unexpected default GC/TLS reload flags: %+v", defCfg)
	}
	defAgCfg := buildAgentConfig(defCfg)
	if defAgCfg.TLSReloadInterval != 5*time.Second || defAgCfg.DiskPressure.Enabled {
		t.Fatalf("unexpected default agent.Config GC/TLS fields: reload=%s gc=%+v", defAgCfg.TLSReloadInterval, defAgCfg.DiskPressure)
	}

	// 全量启用参数应准确映射至 agent.Config（含 linux/proc 默认 StateDir 与显式 StateDir）。
	stateDir := t.TempDir()
	fullCfg, err := parseAgentFlags([]string{
		"-node-id", "node-gc",
		"-driver", "linux",
		"-state-dir", stateDir,
		"-tls-reload-interval", "2s",
		"-gc-enabled",
		"-gc-high-percent", "90",
		"-gc-low-percent", "70",
		"-gc-interval", "15s",
		"-gc-max-unused-bytes", "1048576",
		"-gc-evict-noexecute",
	})
	if err != nil {
		t.Fatalf("parseAgentFlags(full GC/TLS) failed: %v", err)
	}
	agCfg := buildAgentConfig(fullCfg)
	if agCfg.TLSReloadInterval != 2*time.Second {
		t.Fatalf("TLSReloadInterval = %s, want 2s", agCfg.TLSReloadInterval)
	}
	if !agCfg.DiskPressure.Enabled ||
		agCfg.DiskPressure.HighThresholdPercent != 90 ||
		agCfg.DiskPressure.LowThresholdPercent != 70 ||
		agCfg.DiskPressure.CheckInterval != 15*time.Second ||
		agCfg.DiskPressure.MaxUnusedImageBytes != 1048576 ||
		!agCfg.DiskPressure.EvictNoExecute ||
		agCfg.DiskPressure.StateDir != stateDir {
		t.Fatalf("unexpected agent.Config.DiskPressure: %+v", agCfg.DiskPressure)
	}

	// 显式启用 GC 且未传 -state-dir 时，proc/linux 应自动回填 /tmp/rail-agent-<node-id>。
	defaultDirCfg, err := parseAgentFlags([]string{"-node-id", "node-autodir", "-driver", "linux", "-gc-enabled"})
	if err != nil {
		t.Fatalf("parseAgentFlags(linux default state dir with gc) failed: %v", err)
	}
	if got := buildAgentConfig(defaultDirCfg).DiskPressure.StateDir; got != "/tmp/rail-agent-node-autodir" {
		t.Fatalf("DiskPressure.StateDir = %q, want /tmp/rail-agent-node-autodir", got)
	}

	// Fail-Closed 校验：拦截非法周期、越界阈值、负字节预算以及无落盘目录的 sim 驱动启用 GC。
	failCases := []struct {
		name string
		args []string
	}{
		{"negative_tls_reload_interval", []string{"-node-id", "n1", "-tls-reload-interval", "-1s"}},
		{"gc_low_zero", []string{"-node-id", "n1", "-gc-low-percent", "0"}},
		{"gc_high_100", []string{"-node-id", "n1", "-gc-high-percent", "100"}},
		{"gc_low_eq_high", []string{"-node-id", "n1", "-gc-low-percent", "85", "-gc-high-percent", "85"}},
		{"gc_low_gt_high", []string{"-node-id", "n1", "-gc-low-percent", "90", "-gc-high-percent", "80"}},
		{"gc_interval_zero_enabled", []string{"-node-id", "n1", "-gc-enabled", "-gc-interval", "0"}},
		{"gc_interval_negative_enabled", []string{"-node-id", "n1", "-gc-enabled", "-gc-interval", "-5s"}},
		{"gc_interval_negative_disabled", []string{"-node-id", "n1", "-gc-interval", "-1s"}},
		{"gc_max_unused_negative", []string{"-node-id", "n1", "-gc-max-unused-bytes", "-1"}},
		{"gc_enabled_with_sim_no_state_dir", []string{"-node-id", "n1", "-driver", "sim", "-gc-enabled"}},
	}
	for _, tc := range failCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseAgentFlags(tc.args); err == nil {
				t.Fatalf("expected parseAgentFlags to fail closed for %s", tc.name)
			}
		})
	}
}
