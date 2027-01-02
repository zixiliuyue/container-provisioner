package main

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
)

func TestBuildDriverLinux(t *testing.T) {
	stateDir := t.TempDir()
	drv, resolvedDir, err := buildDriver("linux", "node-linux", stateDir, 20000, 20100)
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
	drvDefault, defaultDir, err := buildDriver("linux", "node-default-test", "", 20000, 20100)
	if err != nil {
		t.Fatalf("buildDriver(linux, empty stateDir) failed: %v", err)
	}
	if drvDefault.Name() != "linux" {
		t.Fatalf("drvDefault.Name() = %q, want linux", drvDefault.Name())
	}
	if defaultDir != wantDefault {
		t.Fatalf("defaultDir = %q, want %q", defaultDir, wantDefault)
	}

	_, _, err = buildDriver("unknown", "n1", stateDir, 20000, 20100)
	if err == nil || !strings.Contains(err.Error(), "linux") {
		t.Fatalf("expected invalid driver error mentioning linux, got %v", err)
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
