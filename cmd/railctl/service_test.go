package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/controlplane"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestSvcPreDialValidation 确认全部本地预校验失败均在构造 LeaderPool（拨号/读 TLS）之前立即返回。
func TestSvcPreDialValidation(t *testing.T) {
	tests := []struct {
		name       string
		args       []string
		wantErrIs  error
		wantErrSub string
		wantStderr string
	}{
		{
			name:       "missing svc subcommand",
			args:       nil,
			wantErrSub: "missing svc subcommand",
			wantStderr: "usage: railctl svc",
		},
		{
			name:       "svc root help",
			args:       []string{"-h"},
			wantErrIs:  flag.ErrHelp,
			wantStderr: "usage: railctl svc",
		},
		{
			name:       "unknown svc subcommand",
			args:       []string{"bogus"},
			wantErrSub: `unknown svc subcommand "bogus"`,
			wantStderr: "usage: railctl svc",
		},
		{
			name:      "create help",
			args:      []string{"create", "-h"},
			wantErrIs: flag.ErrHelp,
		},
		{
			name:       "create missing name",
			args:       []string{"create", "-port", "80"},
			wantErrSub: "-name is required",
		},
		{
			name:       "create invalid name uppercase",
			args:       []string{"create", "-name", "Web_API", "-port", "80"},
			wantErrSub: "service.name",
		},
		{
			name:       "create invalid name whitespace",
			args:       []string{"create", "-name", " web ", "-port", "80"},
			wantErrSub: "service.name",
		},
		{
			name:       "create invalid namespace uppercase",
			args:       []string{"create", "-n", "TeamA", "-name", "web", "-port", "80"},
			wantErrSub: "namespace",
		},
		{
			name:       "create invalid namespace whitespace only",
			args:       []string{"create", "-n", "   ", "-name", "web", "-port", "80"},
			wantErrSub: "namespace",
		},
		{
			name:       "create invalid namespace slash",
			args:       []string{"create", "-n", "team/a", "-name", "web", "-port", "80"},
			wantErrSub: "namespace",
		},
		{
			name:       "create missing port",
			args:       []string{"create", "-name", "web"},
			wantErrSub: "-port is required",
		},
		{
			name:       "create empty port",
			args:       []string{"create", "-name", "web", "-port", ""},
			wantErrSub: "port",
		},
		{
			name:       "create trailing comma empty port",
			args:       []string{"create", "-name", "web", "-port", "80,"},
			wantErrSub: "port",
		},
		{
			name:       "create leading comma empty port",
			args:       []string{"create", "-name", "web", "-port", ",80"},
			wantErrSub: "port",
		},
		{
			name:       "create empty protocol after slash",
			args:       []string{"create", "-name", "web", "-port", "80/"},
			wantErrSub: "protocol",
		},
		{
			name:       "create unsupported protocol",
			args:       []string{"create", "-name", "web", "-port", "80/sctp"},
			wantErrSub: "protocol",
		},
		{
			name:       "create multiple slashes",
			args:       []string{"create", "-name", "web", "-port", "80/tcp/udp"},
			wantErrSub: "port",
		},
		{
			name:       "create zero port",
			args:       []string{"create", "-name", "web", "-port", "0"},
			wantErrSub: "out of range",
		},
		{
			name:       "create negative port",
			args:       []string{"create", "-name", "web", "-port", "-1"},
			wantErrSub: "out of range",
		},
		{
			name:       "create port above 65535",
			args:       []string{"create", "-name", "web", "-port", "65536"},
			wantErrSub: "out of range",
		},
		{
			name:       "create negative port with target port",
			args:       []string{"create", "-name", "web", "-port", "-1:80"},
			wantErrSub: "out of range",
		},
		{
			name:       "create target port zero",
			args:       []string{"create", "-name", "web", "-port", "80:0"},
			wantErrSub: "out of range",
		},
		{
			name:       "create target port overflow",
			args:       []string{"create", "-name", "web", "-port", "80:70000"},
			wantErrSub: "out of range",
		},
		{
			name:       "create missing name before colon",
			args:       []string{"create", "-name", "web", "-port", ":80"},
			wantErrSub: "port",
		},
		{
			name:       "create missing target port after colon",
			args:       []string{"create", "-name", "web", "-port", "80:"},
			wantErrSub: "port",
		},
		{
			name:       "create empty name in 3-part port",
			args:       []string{"create", "-name", "web", "-port", ":80:8080"},
			wantErrSub: "port",
		},
		{
			name:       "create too many colons",
			args:       []string{"create", "-name", "web", "-port", "a:b:c:d"},
			wantErrSub: "port",
		},
		{
			name:       "create invalid port name",
			args:       []string{"create", "-name", "web", "-port", "BAD_NAME:80:8080/tcp"},
			wantErrSub: "service.ports[0].name",
		},
		{
			name:       "create duplicate port and protocol",
			args:       []string{"create", "-name", "web", "-port", "80:8080,80:9090"},
			wantErrSub: "duplicate port",
		},
		{
			name:       "create duplicate port name",
			args:       []string{"create", "-name", "web", "-port", "http:80:8080,http:81:8081"},
			wantErrSub: "duplicated",
		},
		{
			name:       "create reserved idempotency key svc:",
			args:       []string{"create", "-name", "web", "-port", "80", "-idempotency-key", "svc:foo"},
			wantErrSub: "reserved prefix",
		},
		{
			name:       "create reserved idempotency key dep:",
			args:       []string{"create", "-name", "web", "-port", "80", "-idempotency-key", "dep:foo"},
			wantErrSub: "reserved prefix",
		},
		{
			name:       "create reserved idempotency key ns:",
			args:       []string{"create", "-name", "web", "-port", "80", "-idempotency-key", "ns:foo"},
			wantErrSub: "reserved prefix",
		},
		{
			name:       "create invalid selector missing equals",
			args:       []string{"create", "-name", "web", "-port", "80", "-selector", "broken"},
			wantErrSub: "invalid key=value",
		},
		{
			name:       "create invalid selector empty key",
			args:       []string{"create", "-name", "web", "-port", "80", "-selector", "=web"},
			wantErrSub: "invalid key=value",
		},
		{
			name:       "create invalid selector whitespace key",
			args:       []string{"create", "-name", "web", "-port", "80", "-selector", "bad key=web"},
			wantErrSub: "invalid character",
		},
		{
			name:       "create invalid cluster ip reserved loopback",
			args:       []string{"create", "-name", "web", "-port", "80", "-cluster-ip", "127.0.0.1"},
			wantErrSub: "reserved",
		},
		{
			name:       "create invalid cluster ip syntax",
			args:       []string{"create", "-name", "web", "-port", "80", "-cluster-ip", "not-an-ip"},
			wantErrSub: "cluster_ip",
		},
		{
			name:       "create invalid cluster ip padded spaces",
			args:       []string{"create", "-name", "web", "-port", "80", "-cluster-ip", " 10.96.0.10 "},
			wantErrSub: "whitespace",
		},
		{
			name:       "create invalid session affinity",
			args:       []string{"create", "-name", "web", "-port", "80", "-session-affinity", "Sticky"},
			wantErrSub: "session_affinity",
		},
		{
			name:       "create invalid output",
			args:       []string{"create", "-name", "web", "-port", "80", "-output", "yaml"},
			wantErrSub: "invalid -output",
		},
		{
			name:       "create unexpected positional arg",
			args:       []string{"create", "-name", "web", "-port", "80", "extra"},
			wantErrSub: "usage: railctl svc create",
		},
		{
			name:       "get missing positional arg",
			args:       []string{"get"},
			wantErrSub: "usage: railctl svc get",
		},
		{
			name:       "get blank positional arg",
			args:       []string{"get", "   "},
			wantErrSub: "must not be empty",
		},
		{
			name:       "get extra positional arg",
			args:       []string{"get", "a", "b"},
			wantErrSub: "usage: railctl svc get",
		},
		{
			name:       "get invalid namespace",
			args:       []string{"get", "-n", "BAD_NS", "web"},
			wantErrSub: "namespace",
		},
		{
			name:       "get invalid output",
			args:       []string{"get", "-output", "yaml", "web"},
			wantErrSub: "invalid -output",
		},
		{
			name:       "list extra positional arg",
			args:       []string{"list", "extra"},
			wantErrSub: "usage: railctl svc list",
		},
		{
			name:       "list invalid namespace",
			args:       []string{"list", "-n", "Team_A"},
			wantErrSub: "namespace",
		},
		{
			name:       "list invalid output",
			args:       []string{"list", "-output", "xml"},
			wantErrSub: "invalid -output",
		},
		{
			name:       "update missing positional arg",
			args:       []string{"update", "-port", "80"},
			wantErrSub: "usage: railctl svc update",
		},
		{
			name:       "update blank positional arg",
			args:       []string{"update", "  ", "-port", "80"},
			wantErrSub: "must not be empty",
		},
		{
			name:       "update empty flags",
			args:       []string{"update", "web"},
			wantErrSub: "at least one of -port, -selector, or -session-affinity",
		},
		{
			name:       "update invalid port",
			args:       []string{"update", "web", "-port", "80/icmp"},
			wantErrSub: "protocol",
		},
		{
			name:       "update duplicate port",
			args:       []string{"update", "web", "-port", "80:8080,80:9090"},
			wantErrSub: "duplicate port",
		},
		{
			name:       "update invalid selector",
			args:       []string{"update", "web", "-selector", "bad"},
			wantErrSub: "invalid key=value",
		},
		{
			name:       "update invalid selector key",
			args:       []string{"update", "web", "-selector", "bad key=1"},
			wantErrSub: "invalid character",
		},
		{
			name:       "update empty session affinity",
			args:       []string{"update", "web", "-session-affinity", ""},
			wantErrSub: "session_affinity",
		},
		{
			name:       "update invalid session affinity",
			args:       []string{"update", "web", "-session-affinity", "Cookie"},
			wantErrSub: "session_affinity",
		},
		{
			name:       "update invalid namespace",
			args:       []string{"update", "-n", "BAD", "web", "-port", "80"},
			wantErrSub: "namespace",
		},
		{
			name:       "update invalid output",
			args:       []string{"update", "-output", "toml", "web", "-port", "80"},
			wantErrSub: "invalid -output",
		},
		{
			name:       "delete missing positional arg",
			args:       []string{"delete"},
			wantErrSub: "usage: railctl svc delete",
		},
		{
			name:       "delete blank positional arg",
			args:       []string{"delete", " "},
			wantErrSub: "must not be empty",
		},
		{
			name:       "delete invalid namespace",
			args:       []string{"delete", "-n", "BAD", "web"},
			wantErrSub: "namespace",
		},
		{
			name:       "delete invalid output",
			args:       []string{"delete", "-output", "yaml", "web"},
			wantErrSub: "invalid -output",
		},
		{
			name:       "endpoints missing positional arg",
			args:       []string{"endpoints"},
			wantErrSub: "usage: railctl svc endpoints",
		},
		{
			name:       "endpoints blank positional arg",
			args:       []string{"endpoints", "   "},
			wantErrSub: "must not be empty",
		},
		{
			name:       "endpoints invalid namespace",
			args:       []string{"endpoints", "-n", "BAD", "web"},
			wantErrSub: "namespace",
		},
		{
			name:       "endpoints invalid output",
			args:       []string{"endpoints", "-output", "yaml", "web"},
			wantErrSub: "invalid -output",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var dialed atomic.Int32
			failDial := func() (*apiv1.LeaderPool, error) {
				dialed.Add(1)
				return nil, errors.New("unexpected dial attempt")
			}
			var stdout, stderr bytes.Buffer
			err := cmdSvc(context.Background(), failDial, tc.args, &stdout, &stderr)
			if dialed.Load() != 0 {
				t.Fatalf("expected zero dial attempts, got %d (err=%v)", dialed.Load(), err)
			}
			if tc.wantErrIs != nil {
				if !errors.Is(err, tc.wantErrIs) {
					t.Fatalf("expected error %v, got %v", tc.wantErrIs, err)
				}
			} else {
				if err == nil || !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(tc.wantErrSub)) {
					t.Fatalf("expected error containing %q, got %v (stderr=%s)", tc.wantErrSub, err, stderr.String())
				}
			}
			if tc.wantStderr != "" && !strings.Contains(stderr.String(), tc.wantStderr) {
				t.Fatalf("expected stderr containing %q, got %q", tc.wantStderr, stderr.String())
			}
		})
	}
}

// TestRunSvcUsageAndHelp 验证 main.go 已注册 svc/service 入口并在根用法中列出 svc。
func TestRunSvcUsageAndHelp(t *testing.T) {
	var stdout, stderr bytes.Buffer
	err := run([]string{"-master", "127.0.0.1:1", "typo-cmd"}, &stdout, &stderr)
	if err == nil {
		t.Fatal("expected error for unknown subcommand")
	}
	if !strings.Contains(stderr.String(), "svc") {
		t.Fatalf("expected root usage to list svc, got: %s", stderr.String())
	}

	stderr.Reset()
	err = run([]string{"-master", "127.0.0.1:1", "service", "-h"}, &stdout, &stderr)
	if !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("expected flag.ErrHelp for service alias, got %v", err)
	}
	if !strings.Contains(stderr.String(), "usage: railctl svc") {
		t.Fatalf("expected svc usage for service alias, got: %s", stderr.String())
	}
}

// startRealControlPlaneServer 启动绑定回环随机端口的真实 controlplane.Server，
// 并启用短周期对账以便 end-to-end 测试通过真实 gRPC 验证 Endpoints 状态流转。
func startRealControlPlaneServer(t *testing.T) (*controlplane.Server, string) {
	t.Helper()
	srv, err := controlplane.New(controlplane.Config{
		DataDir:           t.TempDir(),
		Strategy:          domain.StrategyBinPack,
		HeartbeatInterval: time.Second,
		LeaseTTL:          15 * time.Second,
		ReconcileInterval: 30 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("controlplane.New failed: %v", err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		srv.Stop()
		t.Fatalf("net.Listen failed: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- srv.ServeListener(ctx, lis)
	}()
	t.Cleanup(func() {
		cancel()
		srv.Stop()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Errorf("controlplane ServeListener did not exit in time")
		}
	})
	return srv, lis.Addr().String()
}

// TestSvcRoundTripWithControlPlane 通过真实 controlplane.Server 验证 svc 全子命令闭环。
func TestSvcRoundTripWithControlPlane(t *testing.T) {
	ctx := context.Background()
	srv, addr := startRealControlPlaneServer(t)

	// 注册节点并创建 team-a 命名空间，供跨租户隔离与 Endpoints 解析测试复用。
	if _, err := srv.RegisterNode(ctx, &apiv1.RegisterNodeReq{
		NodeID:         "n1",
		Address:        "10.0.0.11:19091",
		Capacity:       domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4096},
		PortRangeStart: 30000,
		PortRangeEnd:   30100,
	}); err != nil {
		t.Fatalf("RegisterNode failed: %v", err)
	}
	if _, err := srv.CreateNamespace(ctx, &apiv1.CreateNamespaceReq{
		IdempotencyKey: "cli-test-ns-team-a",
		Name:           "team-a",
	}); err != nil {
		t.Fatalf("CreateNamespace failed: %v", err)
	}

	// 1) create: 自动分配 ClusterIP + 重复/逗号 -port + 命名多端口 + 幂等键重放。
	var stdout, stderr bytes.Buffer
	err := run([]string{
		"-master", addr, "svc", "create",
		"-name", "api",
		"-port", "80:8080/tcp,8443",
		"-port", "http:9090:9091/tcp",
		"-port", "dns:53:5353/udp",
		"-selector", "app=api,tier=fe",
		"-selector", "env=prod",
		"-session-affinity", "ClientIP",
		"-idempotency-key", "cli-api-idem-1",
		"-output", "json",
	}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("svc create api failed: %v (stderr=%s)", err, stderr.String())
	}
	var apiSvc domain.ServiceRecord
	if err := json.Unmarshal(stdout.Bytes(), &apiSvc); err != nil {
		t.Fatalf("unmarshal apiSvc failed: %v (raw=%s)", err, stdout.String())
	}
	if apiSvc.ID == "" || apiSvc.Name != "api" || apiSvc.Namespace != "default" {
		t.Fatalf("unexpected apiSvc identity: %+v", apiSvc)
	}
	if apiSvc.ClusterIP == "" || apiSvc.ClusterIP == domain.ClusterIPNone {
		t.Fatalf("expected auto-allocated ClusterIP, got %q", apiSvc.ClusterIP)
	}
	if apiSvc.SessionAffinity != domain.SessionAffinityClientIP {
		t.Fatalf("expected ClientIP affinity, got %q", apiSvc.SessionAffinity)
	}
	if len(apiSvc.Ports) != 4 {
		t.Fatalf("expected 4 ports, got %+v", apiSvc.Ports)
	}
	if apiSvc.Ports[0].Port != 80 || apiSvc.Ports[0].TargetPort != 8080 || apiSvc.Ports[0].Protocol != "tcp" ||
		apiSvc.Ports[1].Port != 8443 || apiSvc.Ports[1].TargetPort != 8443 || apiSvc.Ports[1].Protocol != "tcp" ||
		apiSvc.Ports[2].Name != "http" || apiSvc.Ports[2].Port != 9090 || apiSvc.Ports[2].TargetPort != 9091 ||
		apiSvc.Ports[3].Name != "dns" || apiSvc.Ports[3].Port != 53 || apiSvc.Ports[3].TargetPort != 5353 || apiSvc.Ports[3].Protocol != "udp" {
		t.Fatalf("unexpected apiSvc ports: %+v", apiSvc.Ports)
	}
	if apiSvc.Selector["app"] != "api" || apiSvc.Selector["tier"] != "fe" || apiSvc.Selector["env"] != "prod" {
		t.Fatalf("unexpected apiSvc selector: %+v", apiSvc.Selector)
	}

	// 2) create: 相同幂等键重放应返回相同 ID 与 ClusterIP。
	stdout.Reset()
	err = run([]string{
		"-master", addr, "svc", "create",
		"-name", "api",
		"-port", "80:8080/tcp,8443",
		"-port", "http:9090:9091/tcp",
		"-port", "dns:53:5353/udp",
		"-selector", "app=api,tier=fe,env=prod",
		"-session-affinity", "ClientIP",
		"-idempotency-key", "cli-api-idem-1",
		"-output", "json",
	}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("svc create replay failed: %v", err)
	}
	var replaySvc domain.ServiceRecord
	if err := json.Unmarshal(stdout.Bytes(), &replaySvc); err != nil {
		t.Fatalf("unmarshal replaySvc failed: %v", err)
	}
	if replaySvc.ID != apiSvc.ID || replaySvc.ClusterIP != apiSvc.ClusterIP {
		t.Fatalf("idempotent replay mismatch: first=%+v replay=%+v", apiSvc, replaySvc)
	}

	// 3) create: Headless Service（ClusterIP="None"）与 team-a 命名空间隔离。
	stdout.Reset()
	err = run([]string{
		"-master", addr, "svc", "create",
		"-n", "team-a",
		"-name", "db",
		"-port", "5432/tcp",
		"-cluster-ip", "None",
		"-output", "table",
	}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("svc create headless team-a failed: %v (stderr=%s)", err, stderr.String())
	}
	for _, want := range []string{"ID", "NAMESPACE", "NAME", "CLUSTER_IP", "PORTS", "AFFINITY", "SELECTOR", "STATE", "VERSION", "team-a", "db", "None", "Active"} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("svc create table missing %q:\n%s", want, stdout.String())
		}
	}

	// 4) list: table + json + namespace 隔离校验。
	stdout.Reset()
	if err := run([]string{"-master", addr, "svc", "list", "-n", "team-a", "-output", "json"}, &stdout, &stderr); err != nil {
		t.Fatalf("svc list team-a json failed: %v", err)
	}
	var teamASvcs []domain.ServiceRecord
	if err := json.Unmarshal(stdout.Bytes(), &teamASvcs); err != nil {
		t.Fatalf("unmarshal teamASvcs failed: %v", err)
	}
	if len(teamASvcs) != 1 || teamASvcs[0].Name != "db" || teamASvcs[0].ClusterIP != domain.ClusterIPNone {
		t.Fatalf("unexpected team-a services: %+v", teamASvcs)
	}

	stdout.Reset()
	if err := run([]string{"-master", addr, "svc", "list", "-n", "default", "-output", "table"}, &stdout, &stderr); err != nil {
		t.Fatalf("svc list default table failed: %v", err)
	}
	listOut := stdout.String()
	for _, want := range []string{"ID", "NAMESPACE", "NAME", "CLUSTER_IP", "PORTS", "AFFINITY", "SELECTOR", "STATE", "VERSION", "default", "api", apiSvc.ClusterIP, "ClientIP", "app=api,env=prod,tier=fe", "Active"} {
		if !strings.Contains(listOut, want) {
			t.Fatalf("svc list default table missing %q:\n%s", want, listOut)
		}
	}
	if strings.Contains(listOut, "db") {
		t.Fatalf("default namespace list leaked team-a service:\n%s", listOut)
	}

	// 5) get: 分别按 Name 与 ID 查询。
	stdout.Reset()
	if err := run([]string{"-master", addr, "svc", "get", "api", "-output", "json"}, &stdout, &stderr); err != nil {
		t.Fatalf("svc get by name failed: %v", err)
	}
	var gotByName domain.ServiceRecord
	if err := json.Unmarshal(stdout.Bytes(), &gotByName); err != nil || gotByName.ID != apiSvc.ID {
		t.Fatalf("svc get by name mismatch: got=%+v err=%v", gotByName, err)
	}

	stdout.Reset()
	if err := run([]string{"-master", addr, "svc", "get", "-n", "team-a", teamASvcs[0].ID, "-output", "table"}, &stdout, &stderr); err != nil {
		t.Fatalf("svc get by ID failed: %v", err)
	}
	if !strings.Contains(stdout.String(), "db") || !strings.Contains(stdout.String(), "team-a") {
		t.Fatalf("svc get by ID table unexpected:\n%s", stdout.String())
	}

	// 6) update: 使用正确 -expected-version 更新端口、选择器与亲和性，并验证过期版本报冲突。
	stdout.Reset()
	err = run([]string{
		"-master", addr, "svc", "update",
		"api",
		"-port", "http:80:8080/tcp",
		"-selector", "app=api",
		"-session-affinity", "None",
		"-expected-version", "1",
		"-output", "json",
	}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("svc update failed: %v (stderr=%s)", err, stderr.String())
	}
	var updatedSvc domain.ServiceRecord
	if err := json.Unmarshal(stdout.Bytes(), &updatedSvc); err != nil {
		t.Fatalf("unmarshal updatedSvc failed: %v", err)
	}
	if updatedSvc.Version <= apiSvc.Version || len(updatedSvc.Ports) != 1 || updatedSvc.SessionAffinity != domain.SessionAffinityNone || len(updatedSvc.Selector) != 1 {
		t.Fatalf("unexpected updatedSvc: %+v (prev version=%d)", updatedSvc, apiSvc.Version)
	}

	stdout.Reset()
	err = run([]string{
		"-master", addr, "svc", "update",
		"api",
		"-session-affinity", "ClientIP",
		"-expected-version", "1",
	}, &stdout, &stderr)
	if err == nil || status.Code(err) != codes.Aborted {
		t.Fatalf("expected Aborted on stale expected-version, got %v", err)
	}

	// 7) endpoints: 创建匹配容器 -> Running+Ready 展示 Ready 端点 -> Stop/NotReady 后 Ready 为空。
	ctrResp, err := srv.CreateContainer(ctx, &apiv1.CreateContainerReq{
		IdempotencyKey: "cli-test-ctr-api-1",
		Name:           "api-ctr-1",
		Spec: domain.ContainerSpec{
			Image:     "app:v1",
			Labels:    map[string]string{"app": "api"},
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64, DiskMB: 32},
			Ports:     []domain.PortMapping{{ContainerPort: 8080, Protocol: "tcp"}},
		},
	})
	if err != nil {
		t.Fatalf("CreateContainer failed: %v", err)
	}
	var hostPort int32
	if len(ctrResp.Container.AssignedPorts) > 0 {
		hostPort = ctrResp.Container.AssignedPorts[0].HostPort
	}
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "n1",
		Containers: []apiv1.ContainerStatusReport{{
			ContainerID:   ctrResp.Container.ID,
			Epoch:         ctrResp.Container.PlacementEpoch,
			ActualState:   domain.ActualRunning,
			Ready:         true,
			IPAddress:     "10.244.1.9",
			AssignedPorts: ctrResp.Container.AssignedPorts,
		}},
	}); err != nil {
		t.Fatalf("Heartbeat ready failed: %v", err)
	}

	waitForCondition(t, 3*time.Second, func() bool {
		stdout.Reset()
		if err := run([]string{"-master", addr, "svc", "endpoints", "api", "-output", "json"}, &stdout, &stderr); err != nil {
			return false
		}
		var ep domain.EndpointsRecord
		if err := json.Unmarshal(stdout.Bytes(), &ep); err != nil {
			return false
		}
		return len(ep.ReadyAddresses) == 1 && ep.ReadyAddresses[0].PodIP == "10.244.1.9"
	})

	stdout.Reset()
	if err := run([]string{"-master", addr, "svc", "endpoints", "api", "-output", "table"}, &stdout, &stderr); err != nil {
		t.Fatalf("svc endpoints ready table failed: %v", err)
	}
	epTable := stdout.String()
	for _, want := range []string{"STATE", "CONTAINER_ID", "NODE_ID", "POD_IP", "HOST_ENDPOINT", "TARGET_PORT", "Ready", ctrResp.Container.ID, "n1", "10.244.1.9", "8080"} {
		if !strings.Contains(epTable, want) {
			t.Fatalf("svc endpoints ready table missing %q:\n%s", want, epTable)
		}
	}
	if hostPort > 0 && !strings.Contains(epTable, "10.0.0.11:") {
		t.Fatalf("expected HOST_ENDPOINT with node host IP, got:\n%s", epTable)
	}

	// 上报 Ready=false，确认端点从 Ready 移入 NotReady。
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "n1",
		Containers: []apiv1.ContainerStatusReport{{
			ContainerID:   ctrResp.Container.ID,
			Epoch:         ctrResp.Container.PlacementEpoch,
			ActualState:   domain.ActualRunning,
			Ready:         false,
			IPAddress:     "10.244.1.9",
			AssignedPorts: ctrResp.Container.AssignedPorts,
		}},
	}); err != nil {
		t.Fatalf("Heartbeat unready failed: %v", err)
	}
	waitForCondition(t, 3*time.Second, func() bool {
		stdout.Reset()
		if err := run([]string{"-master", addr, "svc", "endpoints", "api", "-output", "json"}, &stdout, &stderr); err != nil {
			return false
		}
		var ep domain.EndpointsRecord
		if err := json.Unmarshal(stdout.Bytes(), &ep); err != nil {
			return false
		}
		return len(ep.ReadyAddresses) == 0 && len(ep.NotReadyAddresses) == 1
	})

	stdout.Reset()
	if err := run([]string{"-master", addr, "svc", "endpoints", "api", "-output", "table"}, &stdout, &stderr); err != nil {
		t.Fatalf("svc endpoints unready table failed: %v", err)
	}
	if !strings.Contains(stdout.String(), "NotReady") || !strings.Contains(stdout.String(), "READY: 0") {
		t.Fatalf("expected NotReady and READY: 0 in endpoints table:\n%s", stdout.String())
	}

	// 8) update -selector app=api-v2 替换选择器，确认服务端 Endpoints 立即不再匹配旧容器（app=api）。
	stdout.Reset()
	if err := run([]string{"-master", addr, "svc", "update", "api", "-selector", "app=api-v2", "-output", "json"}, &stdout, &stderr); err != nil {
		t.Fatalf("svc update selector failed: %v", err)
	}
	var updatedSelSvc domain.ServiceRecord
	if err := json.Unmarshal(stdout.Bytes(), &updatedSelSvc); err != nil {
		t.Fatalf("unmarshal updatedSelSvc failed: %v", err)
	}
	if len(updatedSelSvc.Selector) != 1 || updatedSelSvc.Selector["app"] != "api-v2" {
		t.Fatalf("expected selector map[app:api-v2], got %+v", updatedSelSvc.Selector)
	}
	waitForCondition(t, 3*time.Second, func() bool {
		stdout.Reset()
		if err := run([]string{"-master", addr, "svc", "endpoints", "api", "-output", "json"}, &stdout, &stderr); err != nil {
			return false
		}
		var ep domain.EndpointsRecord
		if err := json.Unmarshal(stdout.Bytes(), &ep); err != nil {
			return false
		}
		return len(ep.ReadyAddresses) == 0 && len(ep.NotReadyAddresses) == 0
	})

	// 8b) 先将容器与 Service 重新对齐并确认 Ready=1，再验证 svc update -selector "" 通过 JSON {} 真正清空选择器。
	if _, err := srv.Heartbeat(ctx, &apiv1.HeartbeatReq{
		NodeID: "n1",
		Containers: []apiv1.ContainerStatusReport{{
			ContainerID:   ctrResp.Container.ID,
			Epoch:         ctrResp.Container.PlacementEpoch,
			ActualState:   domain.ActualRunning,
			Ready:         true,
			IPAddress:     "10.244.1.9",
			AssignedPorts: ctrResp.Container.AssignedPorts,
		}},
	}); err != nil {
		t.Fatalf("Heartbeat ready before clear selector failed: %v", err)
	}
	stdout.Reset()
	if err := run([]string{"-master", addr, "svc", "update", "api", "-selector", "app=api", "-output", "json"}, &stdout, &stderr); err != nil {
		t.Fatalf("svc update selector back to app=api failed: %v", err)
	}
	waitForCondition(t, 3*time.Second, func() bool {
		stdout.Reset()
		if err := run([]string{"-master", addr, "svc", "endpoints", "api", "-output", "json"}, &stdout, &stderr); err != nil {
			return false
		}
		var ep domain.EndpointsRecord
		if err := json.Unmarshal(stdout.Bytes(), &ep); err != nil {
			return false
		}
		return len(ep.ReadyAddresses) == 1
	})

	// 仅更新 session-affinity 时（不传 -selector），JSON 必须序列化为 null 而不清空既有 selector。
	stdout.Reset()
	if err := run([]string{"-master", addr, "svc", "update", "api", "-session-affinity", "ClientIP", "-output", "json"}, &stdout, &stderr); err != nil {
		t.Fatalf("svc update affinity only failed: %v", err)
	}
	var keptSelSvc domain.ServiceRecord
	if err := json.Unmarshal(stdout.Bytes(), &keptSelSvc); err != nil {
		t.Fatalf("unmarshal keptSelSvc failed: %v", err)
	}
	if len(keptSelSvc.Selector) != 1 || keptSelSvc.Selector["app"] != "api" {
		t.Fatalf("expected selector preserved when -selector omitted, got %+v", keptSelSvc.Selector)
	}

	// 显式传入 -selector "" 必须通过 gRPC JSON {} 清空 svc.Selector 并排空 ReadyAddresses。
	stdout.Reset()
	if err := run([]string{"-master", addr, "svc", "update", "api", "-selector", "", "-output", "json"}, &stdout, &stderr); err != nil {
		t.Fatalf("svc update clear selector failed: %v (stderr=%s)", err, stderr.String())
	}
	var clearedSelSvc domain.ServiceRecord
	if err := json.Unmarshal(stdout.Bytes(), &clearedSelSvc); err != nil {
		t.Fatalf("unmarshal clearedSelSvc failed: %v", err)
	}
	if len(clearedSelSvc.Selector) != 0 {
		t.Fatalf("expected cleared empty selector, got %+v", clearedSelSvc.Selector)
	}
	waitForCondition(t, 3*time.Second, func() bool {
		stdout.Reset()
		if err := run([]string{"-master", addr, "svc", "endpoints", "api", "-output", "json"}, &stdout, &stderr); err != nil {
			return false
		}
		var ep domain.EndpointsRecord
		if err := json.Unmarshal(stdout.Bytes(), &ep); err != nil {
			return false
		}
		return len(ep.ReadyAddresses) == 0 && len(ep.NotReadyAddresses) == 0
	})

	// 9) delete: 标记进入 Deleting 态并验证 table/json 输出（随后可能被后台对账回收）。
	stdout.Reset()
	if err := run([]string{"-master", addr, "svc", "delete", "api", "-output", "table"}, &stdout, &stderr); err != nil {
		t.Fatalf("svc delete failed: %v (stderr=%s)", err, stderr.String())
	}
	if !strings.Contains(stdout.String(), "Deleting") || !strings.Contains(stdout.String(), "api") {
		t.Fatalf("expected Deleting state in delete table output:\n%s", stdout.String())
	}
}

// fakeServiceServer 嵌入 nil ControlPlaneServiceServer，仅覆写 Service/Endpoints 六个 RPC，
// 用于在不修改 main_test.go 的前提下断言 CLI 自动幂等键与重试行为。
type fakeServiceServer struct {
	apiv1.ControlPlaneServiceServer
	createFn func(context.Context, *apiv1.CreateServiceReq) (*apiv1.ServiceResp, error)
	updateFn func(context.Context, *apiv1.UpdateServiceReq) (*apiv1.ServiceResp, error)
}

func (f *fakeServiceServer) CreateService(ctx context.Context, req *apiv1.CreateServiceReq) (*apiv1.ServiceResp, error) {
	return f.createFn(ctx, req)
}

func (f *fakeServiceServer) UpdateService(ctx context.Context, req *apiv1.UpdateServiceReq) (*apiv1.ServiceResp, error) {
	return f.updateFn(ctx, req)
}

func startFakeServiceServer(t *testing.T, srv apiv1.ControlPlaneServiceServer) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen failed: %v", err)
	}
	gs := apiv1.NewServer()
	apiv1.RegisterControlPlaneServiceServer(gs, srv)
	go func() {
		_ = gs.Serve(lis)
	}()
	t.Cleanup(func() {
		gs.Stop()
		_ = lis.Close()
	})
	return lis.Addr().String()
}

// TestSvcCreateAutoIdempotencyAndRetrySemantics 验证未显式传幂等键时 CLI 自动生成非空 UUIDv4 并可安全重试，
// 且 svc update 在未传 -expected-version 时不重试 Unavailable，在显式传入时按 CAS 语义允许重试。
func TestSvcCreateAutoIdempotencyAndRetrySemantics(t *testing.T) {
	var (
		mu          sync.Mutex
		createKeys  []string
		updateHits  int
		failUpdate  = true
		gotUpdateEV uint64
	)
	addr := startFakeServiceServer(t, &fakeServiceServer{
		createFn: func(_ context.Context, req *apiv1.CreateServiceReq) (*apiv1.ServiceResp, error) {
			mu.Lock()
			createKeys = append(createKeys, req.IdempotencyKey)
			hit := len(createKeys)
			mu.Unlock()
			if hit == 1 {
				return nil, status.Error(codes.Unavailable, "transient leader switch")
			}
			return &apiv1.ServiceResp{
				Service: domain.ServiceRecord{
					ID:        "svc-auto",
					Namespace: "default",
					Name:      req.Name,
					ClusterIP: "10.96.0.42",
					Ports:     req.Ports,
					Version:   1,
				},
			}, nil
		},
		updateFn: func(_ context.Context, req *apiv1.UpdateServiceReq) (*apiv1.ServiceResp, error) {
			mu.Lock()
			updateHits++
			hit := updateHits
			gotUpdateEV = req.ExpectedVersion
			shouldFail := failUpdate
			mu.Unlock()
			if shouldFail && hit == 1 {
				return nil, status.Error(codes.Unavailable, "transient leader switch")
			}
			return &apiv1.ServiceResp{
				Service: domain.ServiceRecord{
					ID:              "svc-auto",
					Namespace:       "default",
					Name:            req.ID,
					Ports:           []domain.ServicePort{{Name: "http", Protocol: "tcp", Port: 80, TargetPort: 80}},
					SessionAffinity: req.SessionAffinity,
					Version:         req.ExpectedVersion + 1,
				},
			}, nil
		},
	})

	// 1) create 未显式传 -idempotency-key 时自动生成 UUIDv4 并在首次 Unavailable 后携同一键重试成功。
	var stdout, stderr bytes.Buffer
	err := run([]string{
		"-master", addr, "svc", "create",
		"-name", "web",
		"-port", "http:80",
	}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("svc create auto-idem retry failed: %v (stderr=%s)", err, stderr.String())
	}
	mu.Lock()
	keys := append([]string(nil), createKeys...)
	mu.Unlock()
	if len(keys) != 2 || keys[0] == "" || keys[0] != keys[1] || len(keys[0]) != 36 {
		t.Fatalf("expected 2 create attempts with identical UUIDv4 idempotency key, got %v", keys)
	}

	// 2) update 未传 -expected-version 时遇到 Unavailable 不得盲目重试。
	mu.Lock()
	updateHits = 0
	failUpdate = true
	mu.Unlock()
	err = run([]string{
		"-master", addr, "svc", "update", "web",
		"-session-affinity", "ClientIP",
	}, &stdout, &stderr)
	if err == nil || status.Code(err) != codes.Unavailable {
		t.Fatalf("expected Unavailable without retry when expected-version=0, got %v", err)
	}
	mu.Lock()
	hitsNoEV := updateHits
	mu.Unlock()
	if hitsNoEV != 1 {
		t.Fatalf("expected exactly 1 update attempt without expected-version, got %d", hitsNoEV)
	}

	// 3) update 显式传 -expected-version > 0 时允许在 Unavailable 后安全重试成功。
	mu.Lock()
	updateHits = 0
	failUpdate = true
	mu.Unlock()
	stdout.Reset()
	err = run([]string{
		"-master", addr, "svc", "update", "web",
		"-session-affinity", "ClientIP",
		"-expected-version", "2",
	}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("expected update with expected-version=2 to retry and succeed, got %v", err)
	}
	mu.Lock()
	hitsWithEV := updateHits
	ev := gotUpdateEV
	mu.Unlock()
	if hitsWithEV != 2 || ev != 2 {
		t.Fatalf("expected 2 update attempts with expected-version=2, got hits=%d ev=%d", hitsWithEV, ev)
	}
	// 4) 拨号前确认 -selector "" 不会被预校验拒绝，并实际构造空 map 发起 RPC。
	var gotClearReq *apiv1.UpdateServiceReq
	var clearDialed atomic.Int32
	clearAddr := startFakeServiceServer(t, &fakeServiceServer{
		updateFn: func(_ context.Context, req *apiv1.UpdateServiceReq) (*apiv1.ServiceResp, error) {
			clearDialed.Add(1)
			gotClearReq = req
			return &apiv1.ServiceResp{
				Service: domain.ServiceRecord{
					ID:        "svc-auto",
					Namespace: "default",
					Name:      req.ID,
					Ports:     []domain.ServicePort{{Name: "http", Protocol: "tcp", Port: 80, TargetPort: 80}},
					Selector:  req.Selector,
					Version:   3,
				},
			}, nil
		},
	})
	stdout.Reset()
	if err := run([]string{"-master", clearAddr, "svc", "update", "web", "-selector", ""}, &stdout, &stderr); err != nil {
		t.Fatalf("expected svc update -selector \"\" to pass pre-dial check and succeed, got %v", err)
	}
	if clearDialed.Load() != 1 || gotClearReq == nil || gotClearReq.Selector == nil || len(gotClearReq.Selector) != 0 {
		t.Fatalf("expected RPC with non-nil empty selector map, got dialed=%d req=%+v", clearDialed.Load(), gotClearReq)
	}
}

func waitForCondition(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("condition not satisfied within %v", timeout)
}
