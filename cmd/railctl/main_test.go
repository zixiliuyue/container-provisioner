package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// TestRunFailsFastWithoutDialingMaster 验证在控制面不可达（-master 127.0.0.1:1）时，
// 无效子命令、-h 帮助查询以及缺参/错参校验会在解析阶段立即返回（< 500ms），不会卡满 5s 拨号超时。
func TestRunFailsFastWithoutDialingMaster(t *testing.T) {
	tests := []struct {
		name       string
		args       []string
		wantErrIs  error
		wantErrSub string
		wantStderr string
	}{
		{
			name:       "missing subcommand",
			args:       []string{"-master", "127.0.0.1:1"},
			wantErrSub: "missing subcommand",
			wantStderr: "用法:",
		},
		{
			name:      "root help",
			args:      []string{"-master", "127.0.0.1:1", "-h"},
			wantErrIs: flag.ErrHelp,
		},
		{
			name:       "unknown subcommand",
			args:       []string{"-master", "127.0.0.1:1", "typo"},
			wantErrSub: `unknown subcommand "typo"`,
			wantStderr: "用法:",
		},
		{
			name:      "create help",
			args:      []string{"-master", "127.0.0.1:1", "create", "-h"},
			wantErrIs: flag.ErrHelp,
		},
		{
			name:       "create missing image",
			args:       []string{"-master", "127.0.0.1:1", "create"},
			wantErrSub: "-image is required",
		},
		{
			name:       "create invalid port",
			args:       []string{"-master", "127.0.0.1:1", "create", "-image", "busybox", "-port", "70000"},
			wantErrSub: "out of range",
		},
		{
			name:       "create invalid restart policy",
			args:       []string{"-master", "127.0.0.1:1", "create", "-image", "busybox", "-restart", "invalid"},
			wantErrSub: "invalid restart policy",
		},
		{
			name:       "create invalid selector",
			args:       []string{"-master", "127.0.0.1:1", "create", "-image", "busybox", "-selector", "broken"},
			wantErrSub: "invalid key=value",
		},
		{
			name:       "create invalid cmd",
			args:       []string{"-master", "127.0.0.1:1", "create", "-image", "busybox", "-cmd", "'unterminated"},
			wantErrSub: "unterminated quote",
		},
		{
			name:       "get missing id",
			args:       []string{"-master", "127.0.0.1:1", "get"},
			wantErrSub: "usage: railctl get <container-id>",
		},
		{
			name:      "get help",
			args:      []string{"-master", "127.0.0.1:1", "get", "-h"},
			wantErrIs: flag.ErrHelp,
		},
		{
			name:      "list help",
			args:      []string{"-master", "127.0.0.1:1", "list", "-h"},
			wantErrIs: flag.ErrHelp,
		},
		{
			name:       "stop missing id",
			args:       []string{"-master", "127.0.0.1:1", "stop"},
			wantErrSub: "usage: railctl stop <container-id>",
		},
		{
			name:      "stop help",
			args:      []string{"-master", "127.0.0.1:1", "stop", "-h"},
			wantErrIs: flag.ErrHelp,
		},
		{
			name:       "start missing id",
			args:       []string{"-master", "127.0.0.1:1", "start"},
			wantErrSub: "usage: railctl start <container-id>",
		},
		{
			name:      "start help",
			args:      []string{"-master", "127.0.0.1:1", "start", "-h"},
			wantErrIs: flag.ErrHelp,
		},
		{
			name:       "delete missing id",
			args:       []string{"-master", "127.0.0.1:1", "delete"},
			wantErrSub: "usage: railctl delete <container-id>",
		},
		{
			name:      "delete help",
			args:      []string{"-master", "127.0.0.1:1", "delete", "-h"},
			wantErrIs: flag.ErrHelp,
		},
		{
			name:       "logs missing id",
			args:       []string{"-master", "127.0.0.1:1", "logs"},
			wantErrSub: "usage: railctl logs <container-id>",
		},
		{
			name:      "logs help",
			args:      []string{"-master", "127.0.0.1:1", "logs", "-h"},
			wantErrIs: flag.ErrHelp,
		},
		{
			name:      "nodes help",
			args:      []string{"-master", "127.0.0.1:1", "nodes", "-h"},
			wantErrIs: flag.ErrHelp,
		},
		{
			name:       "drain missing id",
			args:       []string{"-master", "127.0.0.1:1", "drain"},
			wantErrSub: "usage: railctl drain <node-id>",
		},
		{
			name:      "drain help",
			args:      []string{"-master", "127.0.0.1:1", "drain", "-h"},
			wantErrIs: flag.ErrHelp,
		},
		{
			name:       "uncordon missing id",
			args:       []string{"-master", "127.0.0.1:1", "uncordon"},
			wantErrSub: "usage: railctl uncordon <node-id>",
		},
		{
			name:      "uncordon help",
			args:      []string{"-master", "127.0.0.1:1", "uncordon", "-h"},
			wantErrIs: flag.ErrHelp,
		},
		{
			name:      "events help",
			args:      []string{"-master", "127.0.0.1:1", "events", "-h"},
			wantErrIs: flag.ErrHelp,
		},
		{
			name:       "events negative limit",
			args:       []string{"-master", "127.0.0.1:1", "events", "-limit", "-1"},
			wantErrSub: "limit",
		},
		{
			name:      "exec help",
			args:      []string{"-master", "127.0.0.1:1", "exec", "-h"},
			wantErrIs: flag.ErrHelp,
		},
		{
			name:       "exec missing args",
			args:       []string{"-master", "127.0.0.1:1", "exec"},
			wantErrSub: "usage: railctl exec",
		},
		{
			name:       "exec missing command separator",
			args:       []string{"-master", "127.0.0.1:1", "exec", "ctr-1"},
			wantErrSub: "usage: railctl exec",
		},
		{
			name:       "exec empty command after separator",
			args:       []string{"-master", "127.0.0.1:1", "exec", "ctr-1", "--"},
			wantErrSub: "usage: railctl exec",
		},
		{
			name:       "exec invalid env",
			args:       []string{"-master", "127.0.0.1:1", "exec", "-env", "BROKEN", "ctr-1", "--", "/bin/sh"},
			wantErrSub: "invalid key=value",
		},
		{
			name:      "top help",
			args:      []string{"-master", "127.0.0.1:1", "top", "-h"},
			wantErrIs: flag.ErrHelp,
		},
		{
			name:       "top invalid interval",
			args:       []string{"-master", "127.0.0.1:1", "top", "-interval", "0s"},
			wantErrSub: "interval",
		},
		{
			name:       "list invalid output",
			args:       []string{"-master", "127.0.0.1:1", "list", "-output", "yaml"},
			wantErrSub: "invalid -output",
		},
		{
			name:       "get invalid output",
			args:       []string{"-master", "127.0.0.1:1", "get", "ctr-1", "-output", "yaml"},
			wantErrSub: "invalid -output",
		},
		{
			name:       "create conflicting liveness probes",
			args:       []string{"-master", "127.0.0.1:1", "create", "-image", "busybox", "-liveness-http", ":8080/healthz", "-liveness-tcp", ":8080"},
			wantErrSub: "mutually exclusive",
		},
		{
			name:       "create invalid readiness http probe",
			args:       []string{"-master", "127.0.0.1:1", "create", "-image", "busybox", "-readiness-http", "http://127.0.0.1:8080/healthz"},
			wantErrSub: "scheme",
		},
		{
			name:       "create negative probe period",
			args:       []string{"-master", "127.0.0.1:1", "create", "-image", "busybox", "-liveness-tcp", ":8080", "-probe-period", "-1s"},
			wantErrSub: "period",
		},
		{
			name:       "create probe modifier flag without probe target",
			args:       []string{"-master", "127.0.0.1:1", "create", "-image", "busybox", "-probe-period", "2s"},
			wantErrSub: "-probe-*",
		},
		{
			name:       "create zero probe modifier flag without probe target",
			args:       []string{"-master", "127.0.0.1:1", "create", "-image", "busybox", "-probe-timeout", "0s"},
			wantErrSub: "-probe-*",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			start := time.Now()
			err := run(tc.args, &stdout, &stderr)
			elapsed := time.Since(start)

			if elapsed >= 500*time.Millisecond {
				t.Fatalf("expected fail-fast < 500ms, took %v (err=%v)", elapsed, err)
			}
			if err == nil {
				t.Fatalf("expected non-nil error, got nil (stdout=%q stderr=%q)", stdout.String(), stderr.String())
			}
			if strings.Contains(err.Error(), "dial master") {
				t.Fatalf("unexpected dial attempt before validation: err=%v", err)
			}
			if tc.wantErrIs != nil && !errors.Is(err, tc.wantErrIs) {
				t.Fatalf("expected errors.Is(%v), got %v", tc.wantErrIs, err)
			}
			if tc.wantErrSub != "" && !strings.Contains(err.Error(), tc.wantErrSub) {
				t.Fatalf("expected error containing %q, got %q", tc.wantErrSub, err.Error())
			}
			if tc.wantStderr != "" && !strings.Contains(stderr.String(), tc.wantStderr) {
				t.Fatalf("expected stderr containing %q, got %q", tc.wantStderr, stderr.String())
			}
		})
	}
}

// TestParseProbeArgs 验证 HTTP/TCP 探针参数解析支持带/不带前导冒号与默认根路径，并拒绝非法端口与 URL scheme。
func TestParseProbeArgs(t *testing.T) {
	httpCases := []struct {
		name     string
		raw      string
		wantPort int32
		wantPath string
		wantErr  bool
	}{
		{name: "colon port and path", raw: ":8080/healthz", wantPort: 8080, wantPath: "/healthz"},
		{name: "port and path", raw: "8080/ready/v1", wantPort: 8080, wantPath: "/ready/v1"},
		{name: "colon port only", raw: ":8080", wantPort: 8080, wantPath: "/"},
		{name: "port only", raw: "80", wantPort: 80, wantPath: "/"},
		{name: "reject http scheme", raw: "http://8080/healthz", wantErr: true},
		{name: "reject https scheme", raw: "https://:8080/healthz", wantErr: true},
		{name: "reject port zero", raw: ":0/healthz", wantErr: true},
		{name: "reject port overflow", raw: ":70000/healthz", wantErr: true},
		{name: "reject non numeric port", raw: ":abc/healthz", wantErr: true},
		{name: "reject host prefix", raw: "127.0.0.1:8080/healthz", wantErr: true},
		{name: "reject empty", raw: "   ", wantErr: true},
	}
	for _, tc := range httpCases {
		t.Run("http/"+tc.name, func(t *testing.T) {
			port, path, err := parseHTTPProbeArg(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error for %q, got port=%d path=%q", tc.raw, port, path)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error for %q: %v", tc.raw, err)
			}
			if port != tc.wantPort || path != tc.wantPath {
				t.Fatalf("parseHTTPProbeArg(%q) = (%d, %q), want (%d, %q)", tc.raw, port, path, tc.wantPort, tc.wantPath)
			}
		})
	}

	tcpCases := []struct {
		name     string
		raw      string
		wantPort int32
		wantErr  bool
	}{
		{name: "colon port", raw: ":6379", wantPort: 6379},
		{name: "plain port", raw: "5432", wantPort: 5432},
		{name: "reject scheme", raw: "tcp://6379", wantErr: true},
		{name: "reject path", raw: ":6379/ping", wantErr: true},
		{name: "reject port zero", raw: "0", wantErr: true},
		{name: "reject port overflow", raw: "65536", wantErr: true},
		{name: "reject non numeric", raw: ":redis", wantErr: true},
		{name: "reject empty", raw: "", wantErr: true},
	}
	for _, tc := range tcpCases {
		t.Run("tcp/"+tc.name, func(t *testing.T) {
			port, err := parseTCPProbeArg(tc.raw)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error for %q, got port=%d", tc.raw, port)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error for %q: %v", tc.raw, err)
			}
			if port != tc.wantPort {
				t.Fatalf("parseTCPProbeArg(%q) = %d, want %d", tc.raw, port, tc.wantPort)
			}
		})
	}
}

// TestBuildProbeSpec 验证同槽位互斥检查、命令切分及负值拒绝。
func TestBuildProbeSpec(t *testing.T) {
	p, err := buildProbeSpec("readiness", ":8080/ready", "", "", time.Second, 2*time.Second, 500*time.Millisecond, 3, 2)
	if err != nil {
		t.Fatalf("buildProbeSpec http: %v", err)
	}
	if p == nil || p.Type != domain.ProbeHTTP || p.Port != 8080 || p.Path != "/ready" || p.FailureThreshold != 3 || p.SuccessThreshold != 2 {
		t.Fatalf("unexpected http probe: %+v", p)
	}

	cp, err := buildProbeSpec("liveness", "", "", "/bin/sh -c 'test -f /tmp/ok'", 0, 0, 0, 0, 0)
	if err != nil {
		t.Fatalf("buildProbeSpec cmd: %v", err)
	}
	if cp == nil || cp.Type != domain.ProbeExec || len(cp.Command) != 3 || cp.Command[2] != "test -f /tmp/ok" {
		t.Fatalf("unexpected exec probe: %+v", cp)
	}

	none, err := buildProbeSpec("liveness", "", "", "", 0, 0, 0, 0, 0)
	if err != nil || none != nil {
		t.Fatalf("expected (nil, nil) when unset, got (%+v, %v)", none, err)
	}

	if _, err := buildProbeSpec("liveness", ":80/h", ":80", "", 0, 0, 0, 0, 0); err == nil {
		t.Fatal("expected error for mutually exclusive http+tcp")
	}
	if _, err := buildProbeSpec("liveness", "", ":80", "", -time.Second, 0, 0, 0, 0); err == nil {
		t.Fatal("expected error for negative initial delay")
	}
	if _, err := buildProbeSpec("liveness", "", ":80", "", 0, 0, 0, -1, 0); err == nil {
		t.Fatal("expected error for negative failure threshold")
	}
	if strconv.IntSize == 64 {
		overMaxInt32 := int(int64(math.MaxInt32) + 1)
		if _, err := buildProbeSpec("liveness", "", ":80", "", 0, 0, 0, overMaxInt32, 0); err == nil {
			t.Fatal("expected error for failure threshold exceeding math.MaxInt32")
		}
		if _, err := buildProbeSpec("readiness", "", ":80", "", 0, 0, 0, 0, overMaxInt32); err == nil {
			t.Fatal("expected error for success threshold exceeding math.MaxInt32")
		}
	}
}

// TestParseExecArgs 验证 exec 参数切分（含 flag 在 ID 前后、env 值包含逗号/-- 以及缺失分隔符/命令拦截）。
func TestParseExecArgs(t *testing.T) {
	got, err := parseExecArgs([]string{"-i", "-t", "-workdir", "/app", "-env", "FOO=a,b", "-env", "BAR=--x", "ctr-1", "--", "/bin/sh", "-c", "echo hi"})
	if err != nil {
		t.Fatalf("parseExecArgs flags-before-id: %v", err)
	}
	if !got.stdin || !got.tty || got.workDir != "/app" || got.containerID != "ctr-1" {
		t.Fatalf("unexpected execArgs: %+v", got)
	}
	if got.env["FOO"] != "a,b" || got.env["BAR"] != "--x" {
		t.Fatalf("unexpected env map: %+v", got.env)
	}
	if len(got.command) != 3 || got.command[0] != "/bin/sh" || got.command[2] != "echo hi" {
		t.Fatalf("unexpected command: %+v", got.command)
	}

	gotAfter, err := parseExecArgs([]string{"ctr-2", "-i", "--", "ls", "-la"})
	if err != nil {
		t.Fatalf("parseExecArgs id-before-flags: %v", err)
	}
	if gotAfter.containerID != "ctr-2" || !gotAfter.stdin || gotAfter.tty || len(gotAfter.command) != 2 || gotAfter.command[1] != "-la" {
		t.Fatalf("unexpected execArgs id-before-flags: %+v", gotAfter)
	}

	if _, err := parseExecArgs([]string{"-env", "A=1", "ctr-1", "--", "   "}); err == nil {
		t.Fatal("expected error for blank command")
	}
	if _, err := parseExecArgs([]string{"ctr-1", "echo", "hi"}); err == nil {
		t.Fatal("expected error when '--' delimiter is missing")
	}
}

// TestRenderContainersTable 验证 -output table 渲染 READY 与 RESTARTS 列及缺失名称/节点兜底。
func TestRenderContainersTable(t *testing.T) {
	var buf bytes.Buffer
	items := []domain.ContainerRecord{
		{
			ID:            "ctr-1",
			Name:          "web",
			NodeID:        "node-1",
			DesiredState:  domain.DesiredRunning,
			ActualState:   domain.ActualRunning,
			Ready:         true,
			RestartCount:  2,
			AssignedPorts: []domain.PortMapping{{HostPort: 20001, ContainerPort: 8080, Protocol: "tcp"}},
		},
		{
			ID:           "ctr-2",
			DesiredState: domain.DesiredRunning,
			ActualState:  domain.ActualPending,
			Ready:        false,
			RestartCount: 0,
		},
	}
	if err := renderContainersTable(&buf, items); err != nil {
		t.Fatalf("renderContainersTable: %v", err)
	}
	out := buf.String()
	for _, want := range []string{"ID", "NAME", "NODE", "DESIRED", "ACTUAL", "READY", "RESTARTS", "PORTS", "ctr-1", "web", "node-1", "true", "2", "20001->8080/tcp", "ctr-2", "false"} {
		if !strings.Contains(out, want) {
			t.Fatalf("table output missing %q:\n%s", want, out)
		}
	}
}

// fakeExecControlPlane 提供内存态 gRPC ExecContainer 服务，用于测试非零退出码透传与双向流关闭语义。
type fakeExecControlPlane struct {
	mu           sync.Mutex
	lastInit     *apiv1.ExecInit
	lastStdin    []byte
	closeStdinAt bool
	replyErr     string
	replyCode    int32
}

func (f *fakeExecControlPlane) CreateContainer(context.Context, *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) GetContainer(context.Context, *apiv1.GetContainerReq) (*apiv1.ContainerResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) ListContainers(context.Context, *apiv1.ListContainersReq) (*apiv1.ListContainersResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) StopContainer(context.Context, *apiv1.StopContainerReq) (*apiv1.ContainerResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) StartContainer(context.Context, *apiv1.StartContainerReq) (*apiv1.ContainerResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) DeleteContainer(context.Context, *apiv1.DeleteContainerReq) (*apiv1.ContainerResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) StreamContainerLogs(*apiv1.StreamLogsReq, apiv1.ControlPlaneService_StreamContainerLogsServer) error {
	return errors.New("unused")
}
func (f *fakeExecControlPlane) ListNodes(context.Context, *apiv1.ListNodesReq) (*apiv1.ListNodesResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) DrainNode(context.Context, *apiv1.DrainNodeReq) (*apiv1.NodeResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) UncordonNode(context.Context, *apiv1.UncordonNodeReq) (*apiv1.NodeResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) ListEvents(context.Context, *apiv1.ListEventsReq) (*apiv1.ListEventsResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) StreamEvents(*apiv1.ListEventsReq, apiv1.ControlPlaneService_StreamEventsServer) error {
	return errors.New("unused")
}
func (f *fakeExecControlPlane) GetContainerStats(context.Context, *apiv1.GetContainerStatsReq) (*apiv1.GetContainerStatsResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) GetClusterStatus(context.Context, *apiv1.ClusterStatusReq) (*apiv1.ClusterStatusResp, error) {
	return nil, errors.New("unused")
}

// Phase 6 新增 ControlPlaneService 方法占位桩；待后续任务扩展 railctl deploy/taint 后由专项测试覆盖。
func (f *fakeExecControlPlane) SetNodeTaints(context.Context, *apiv1.SetNodeTaintsReq) (*apiv1.NodeResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) CreateDeployment(context.Context, *apiv1.CreateDeploymentReq) (*apiv1.DeploymentResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) GetDeployment(context.Context, *apiv1.GetDeploymentReq) (*apiv1.DeploymentResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) ListDeployments(context.Context, *apiv1.ListDeploymentsReq) (*apiv1.ListDeploymentsResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) UpdateDeployment(context.Context, *apiv1.UpdateDeploymentReq) (*apiv1.DeploymentResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) ScaleDeployment(context.Context, *apiv1.ScaleDeploymentReq) (*apiv1.DeploymentResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) RollbackDeployment(context.Context, *apiv1.RollbackDeploymentReq) (*apiv1.DeploymentResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) PauseDeployment(context.Context, *apiv1.PauseDeploymentReq) (*apiv1.DeploymentResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) ResumeDeployment(context.Context, *apiv1.ResumeDeploymentReq) (*apiv1.DeploymentResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) DeleteDeployment(context.Context, *apiv1.DeleteDeploymentReq) (*apiv1.DeploymentResp, error) {
	return nil, errors.New("unused")
}

// Phase 8 新增 ControlPlaneService 方法占位桩；待后续任务接入 railctl ns/rbac 子命令后由专项测试覆盖。
func (f *fakeExecControlPlane) CreateNamespace(context.Context, *apiv1.CreateNamespaceReq) (*apiv1.NamespaceResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) GetNamespace(context.Context, *apiv1.GetNamespaceReq) (*apiv1.NamespaceResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) ListNamespaces(context.Context, *apiv1.ListNamespacesReq) (*apiv1.ListNamespacesResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) UpdateNamespaceQuota(context.Context, *apiv1.UpdateNamespaceQuotaReq) (*apiv1.NamespaceResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) DeleteNamespace(context.Context, *apiv1.DeleteNamespaceReq) (*apiv1.NamespaceResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) ApplyRole(context.Context, *apiv1.ApplyRoleReq) (*apiv1.RoleResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) GetRole(context.Context, *apiv1.GetRoleReq) (*apiv1.RoleResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) ListRoles(context.Context, *apiv1.ListRolesReq) (*apiv1.ListRolesResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) DeleteRole(context.Context, *apiv1.DeleteRoleReq) (*apiv1.AckResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) ApplyRoleBinding(context.Context, *apiv1.ApplyRoleBindingReq) (*apiv1.RoleBindingResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) GetRoleBinding(context.Context, *apiv1.GetRoleBindingReq) (*apiv1.RoleBindingResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) ListRoleBindings(context.Context, *apiv1.ListRoleBindingsReq) (*apiv1.ListRoleBindingsResp, error) {
	return nil, errors.New("unused")
}
func (f *fakeExecControlPlane) DeleteRoleBinding(context.Context, *apiv1.DeleteRoleBindingReq) (*apiv1.AckResp, error) {
	return nil, errors.New("unused")
}

// Phase 9.2a Service/Endpoints 编译占位桩，待后续 railctl service 子命令接入后补齐专项测试。
func (f *fakeExecControlPlane) CreateService(context.Context, *apiv1.CreateServiceReq) (*apiv1.ServiceResp, error) {
	return nil, status.Error(codes.Unimplemented, "CreateService unimplemented")
}
func (f *fakeExecControlPlane) GetService(context.Context, *apiv1.GetServiceReq) (*apiv1.ServiceResp, error) {
	return nil, status.Error(codes.Unimplemented, "GetService unimplemented")
}
func (f *fakeExecControlPlane) ListServices(context.Context, *apiv1.ListServicesReq) (*apiv1.ListServicesResp, error) {
	return nil, status.Error(codes.Unimplemented, "ListServices unimplemented")
}
func (f *fakeExecControlPlane) UpdateService(context.Context, *apiv1.UpdateServiceReq) (*apiv1.ServiceResp, error) {
	return nil, status.Error(codes.Unimplemented, "UpdateService unimplemented")
}
func (f *fakeExecControlPlane) DeleteService(context.Context, *apiv1.DeleteServiceReq) (*apiv1.ServiceResp, error) {
	return nil, status.Error(codes.Unimplemented, "DeleteService unimplemented")
}
func (f *fakeExecControlPlane) GetEndpoints(context.Context, *apiv1.GetEndpointsReq) (*apiv1.EndpointsResp, error) {
	return nil, status.Error(codes.Unimplemented, "GetEndpoints unimplemented")
}

// Phase 10.0 Raft 成员变更编译占位桩，待后续 railctl cluster 子命令接入后补齐专项测试。
func (f *fakeExecControlPlane) AddClusterMember(context.Context, *apiv1.AddClusterMemberReq) (*apiv1.ClusterStatusResp, error) {
	return nil, status.Error(codes.Unimplemented, "AddClusterMember unimplemented")
}
func (f *fakeExecControlPlane) RemoveClusterMember(context.Context, *apiv1.RemoveClusterMemberReq) (*apiv1.ClusterStatusResp, error) {
	return nil, status.Error(codes.Unimplemented, "RemoveClusterMember unimplemented")
}

// Phase 11 工作负载 RPC 编译占位桩，待 Wave 2 CLI 子命令接入后补齐专项测试。
func (f *fakeExecControlPlane) CreateHPA(context.Context, *apiv1.CreateHPAReq) (*apiv1.HPAResp, error) {
	return nil, status.Error(codes.Unimplemented, "CreateHPA unimplemented")
}
func (f *fakeExecControlPlane) GetHPA(context.Context, *apiv1.GetHPAReq) (*apiv1.HPAResp, error) {
	return nil, status.Error(codes.Unimplemented, "GetHPA unimplemented")
}
func (f *fakeExecControlPlane) ListHPAs(context.Context, *apiv1.ListHPAsReq) (*apiv1.ListHPAsResp, error) {
	return nil, status.Error(codes.Unimplemented, "ListHPAs unimplemented")
}
func (f *fakeExecControlPlane) UpdateHPA(context.Context, *apiv1.UpdateHPAReq) (*apiv1.HPAResp, error) {
	return nil, status.Error(codes.Unimplemented, "UpdateHPA unimplemented")
}
func (f *fakeExecControlPlane) DeleteHPA(context.Context, *apiv1.DeleteHPAReq) (*apiv1.HPAResp, error) {
	return nil, status.Error(codes.Unimplemented, "DeleteHPA unimplemented")
}
func (f *fakeExecControlPlane) CreateDaemonSet(context.Context, *apiv1.CreateDaemonSetReq) (*apiv1.DaemonSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "CreateDaemonSet unimplemented")
}
func (f *fakeExecControlPlane) GetDaemonSet(context.Context, *apiv1.GetDaemonSetReq) (*apiv1.DaemonSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "GetDaemonSet unimplemented")
}
func (f *fakeExecControlPlane) ListDaemonSets(context.Context, *apiv1.ListDaemonSetsReq) (*apiv1.ListDaemonSetsResp, error) {
	return nil, status.Error(codes.Unimplemented, "ListDaemonSets unimplemented")
}
func (f *fakeExecControlPlane) UpdateDaemonSet(context.Context, *apiv1.UpdateDaemonSetReq) (*apiv1.DaemonSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "UpdateDaemonSet unimplemented")
}
func (f *fakeExecControlPlane) DeleteDaemonSet(context.Context, *apiv1.DeleteDaemonSetReq) (*apiv1.DaemonSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "DeleteDaemonSet unimplemented")
}
func (f *fakeExecControlPlane) CreateJob(context.Context, *apiv1.CreateJobReq) (*apiv1.JobResp, error) {
	return nil, status.Error(codes.Unimplemented, "CreateJob unimplemented")
}
func (f *fakeExecControlPlane) GetJob(context.Context, *apiv1.GetJobReq) (*apiv1.JobResp, error) {
	return nil, status.Error(codes.Unimplemented, "GetJob unimplemented")
}
func (f *fakeExecControlPlane) ListJobs(context.Context, *apiv1.ListJobsReq) (*apiv1.ListJobsResp, error) {
	return nil, status.Error(codes.Unimplemented, "ListJobs unimplemented")
}
func (f *fakeExecControlPlane) DeleteJob(context.Context, *apiv1.DeleteJobReq) (*apiv1.JobResp, error) {
	return nil, status.Error(codes.Unimplemented, "DeleteJob unimplemented")
}
func (f *fakeExecControlPlane) CreateCronJob(context.Context, *apiv1.CreateCronJobReq) (*apiv1.CronJobResp, error) {
	return nil, status.Error(codes.Unimplemented, "CreateCronJob unimplemented")
}
func (f *fakeExecControlPlane) GetCronJob(context.Context, *apiv1.GetCronJobReq) (*apiv1.CronJobResp, error) {
	return nil, status.Error(codes.Unimplemented, "GetCronJob unimplemented")
}
func (f *fakeExecControlPlane) ListCronJobs(context.Context, *apiv1.ListCronJobsReq) (*apiv1.ListCronJobsResp, error) {
	return nil, status.Error(codes.Unimplemented, "ListCronJobs unimplemented")
}
func (f *fakeExecControlPlane) UpdateCronJob(context.Context, *apiv1.UpdateCronJobReq) (*apiv1.CronJobResp, error) {
	return nil, status.Error(codes.Unimplemented, "UpdateCronJob unimplemented")
}
func (f *fakeExecControlPlane) SuspendCronJob(context.Context, *apiv1.SuspendCronJobReq) (*apiv1.CronJobResp, error) {
	return nil, status.Error(codes.Unimplemented, "SuspendCronJob unimplemented")
}
func (f *fakeExecControlPlane) TriggerCronJob(context.Context, *apiv1.TriggerCronJobReq) (*apiv1.JobResp, error) {
	return nil, status.Error(codes.Unimplemented, "TriggerCronJob unimplemented")
}
func (f *fakeExecControlPlane) DeleteCronJob(context.Context, *apiv1.DeleteCronJobReq) (*apiv1.CronJobResp, error) {
	return nil, status.Error(codes.Unimplemented, "DeleteCronJob unimplemented")
}
func (f *fakeExecControlPlane) CreateStatefulSet(context.Context, *apiv1.CreateStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "CreateStatefulSet unimplemented")
}
func (f *fakeExecControlPlane) GetStatefulSet(context.Context, *apiv1.GetStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "GetStatefulSet unimplemented")
}
func (f *fakeExecControlPlane) ListStatefulSets(context.Context, *apiv1.ListStatefulSetsReq) (*apiv1.ListStatefulSetsResp, error) {
	return nil, status.Error(codes.Unimplemented, "ListStatefulSets unimplemented")
}
func (f *fakeExecControlPlane) UpdateStatefulSet(context.Context, *apiv1.UpdateStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "UpdateStatefulSet unimplemented")
}
func (f *fakeExecControlPlane) ScaleStatefulSet(context.Context, *apiv1.ScaleStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "ScaleStatefulSet unimplemented")
}
func (f *fakeExecControlPlane) ForceDeleteStatefulSetPod(context.Context, *apiv1.ForceDeleteStatefulSetPodReq) (*apiv1.ContainerResp, error) {
	return nil, status.Error(codes.Unimplemented, "ForceDeleteStatefulSetPod unimplemented")
}
func (f *fakeExecControlPlane) DeleteStatefulSet(context.Context, *apiv1.DeleteStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "DeleteStatefulSet unimplemented")
}

func (f *fakeExecControlPlane) ExecContainer(stream apiv1.ControlPlaneService_ExecContainerServer) error {
	first, err := stream.Recv()
	if err != nil {
		return err
	}
	f.mu.Lock()
	f.lastInit = first.Init
	f.closeStdinAt = first.CloseStdin
	f.mu.Unlock()

	if !first.CloseStdin {
		for {
			fr, recvErr := stream.Recv()
			if errors.Is(recvErr, io.EOF) {
				break
			}
			if recvErr != nil {
				return recvErr
			}
			if len(fr.Data) > 0 {
				f.mu.Lock()
				f.lastStdin = append(f.lastStdin, fr.Data...)
				f.mu.Unlock()
			}
			if fr.CloseStdin {
				f.mu.Lock()
				f.closeStdinAt = true
				f.mu.Unlock()
				break
			}
		}
	}

	if err := stream.Send(&apiv1.ExecFrame{Stream: "stdout", Data: []byte("out-ok\n")}); err != nil {
		return err
	}
	if err := stream.Send(&apiv1.ExecFrame{Stream: "stderr", Data: []byte("err-ok\n")}); err != nil {
		return err
	}
	return stream.Send(&apiv1.ExecFrame{Exited: true, ExitCode: f.replyCode, Error: f.replyErr})
}

// TestRunExecSessionPropagatesExitCodeAndCloseStdin 验证未传 -i/-t 时立即发送 CloseStdin，
// 交互输入可正常回传，远端非零退出码经 exitError{code} 透传且不退出测试进程。
func TestRunExecSessionPropagatesExitCodeAndCloseStdin(t *testing.T) {
	fake := &fakeExecControlPlane{replyCode: 7}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	gs := grpc.NewServer()
	apiv1.RegisterControlPlaneServiceServer(gs, fake)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cc, err := apiv1.Dial(ctx, lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
	if err != nil {
		t.Fatalf("dial fake server: %v", err)
	}
	t.Cleanup(func() { _ = cc.Close() })
	client := apiv1.NewControlPlaneServiceClient(cc)

	// 无 -i 且无 -t：首帧应携带 CloseStdin=true。
	var stdout, stderr bytes.Buffer
	err = runExecSession(ctx, client, execArgs{
		containerID: "ctr-1",
		command:     []string{"/bin/echo", "hi"},
	}, strings.NewReader("should-not-send"), &stdout, &stderr)
	var ee exitError
	if !errors.As(err, &ee) || ee.code != 7 {
		t.Fatalf("expected exitError{code:7}, got %v", err)
	}
	if stdout.String() != "out-ok\n" || stderr.String() != "err-ok\n" {
		t.Fatalf("unexpected outputs stdout=%q stderr=%q", stdout.String(), stderr.String())
	}
	fake.mu.Lock()
	if !fake.closeStdinAt || len(fake.lastStdin) != 0 {
		t.Fatalf("expected CloseStdin=true with empty stdin, got close=%v stdin=%q", fake.closeStdinAt, string(fake.lastStdin))
	}
	fake.mu.Unlock()

	// 带 -i：应发送 stdin 内容并在 EOF 后置位 CloseStdin。
	fake.mu.Lock()
	fake.lastStdin = nil
	fake.closeStdinAt = false
	fake.replyCode = 0
	fake.mu.Unlock()
	stdout.Reset()
	stderr.Reset()
	if err := runExecSession(ctx, client, execArgs{
		containerID: "ctr-1",
		command:     []string{"/bin/cat"},
		stdin:       true,
	}, strings.NewReader("hello-pipe\n"), &stdout, &stderr); err != nil {
		t.Fatalf("expected nil error on exit code 0, got %v", err)
	}
	fake.mu.Lock()
	if !fake.closeStdinAt || string(fake.lastStdin) != "hello-pipe\n" {
		t.Fatalf("expected stdin=%q close=true, got stdin=%q close=%v", "hello-pipe\n", string(fake.lastStdin), fake.closeStdinAt)
	}
	fake.mu.Unlock()
}

type failingWriter struct {
	err error
}

func (w failingWriter) Write([]byte) (int, error) {
	return 0, w.err
}

type blockingWinchClient struct {
	apiv1.ControlPlaneServiceClient
	stream *blockingWinchStream
}

func (c *blockingWinchClient) ExecContainer(ctx context.Context, _ ...grpc.CallOption) (apiv1.ControlPlaneService_ExecContainerClient, error) {
	c.stream.ctx = ctx
	return c.stream, nil
}

// blockingWinchStream 模拟 HTTP/2 流控窗口满或对端停读导致 Resize 帧 Send/SendMsg 阻塞的场景，
// 仅在 execCtx 取消（或测试安全兜底 unblock 关闭）时解除阻塞。
type blockingWinchStream struct {
	grpc.ClientStream
	ctx                     context.Context
	slave                   *os.File
	resizeEntered           chan struct{}
	resizeOnce              sync.Once
	recvOnce                sync.Once
	unblock                 chan struct{}
	resizeCanceled          atomic.Bool
	rawWhileResizeUnblocked atomic.Bool
}

func (s *blockingWinchStream) Context() context.Context {
	return s.ctx
}

func (s *blockingWinchStream) CloseSend() error {
	return nil
}

func (s *blockingWinchStream) Send(frame *apiv1.ExecFrame) error {
	return s.SendMsg(frame)
}

func (s *blockingWinchStream) SendMsg(m any) error {
	frame, ok := m.(*apiv1.ExecFrame)
	if !ok {
		return fmt.Errorf("unexpected frame type %T", m)
	}
	if frame.Resize == nil {
		return nil
	}
	s.resizeOnce.Do(func() {
		close(s.resizeEntered)
	})
	select {
	case <-s.ctx.Done():
		s.resizeCanceled.Store(true)
		// 在 resize send 刚被取消且协程尚未退出时读取 termios，
		// 验证 restore() 严格等待 winchWG.Wait() 之后才执行。
		if term, err := getTermios(s.slave); err == nil && term.Lflag&unix.ECHO == 0 {
			s.rawWhileResizeUnblocked.Store(true)
		}
		return s.ctx.Err()
	case <-s.unblock:
		return errors.New("test safety unblock")
	}
}

func (s *blockingWinchStream) Recv() (*apiv1.ExecFrame, error) {
	var sendErr error
	s.recvOnce.Do(func() {
		// 首次 Recv 执行时 runExecSession 已完成 signal.Notify(winchCh, SIGWINCH)，
		// 此时向当前进程发送 SIGWINCH 可确定性触发 resize send 阻塞。
		if err := syscall.Kill(syscall.Getpid(), syscall.SIGWINCH); err != nil {
			sendErr = err
			return
		}
		select {
		case <-s.resizeEntered:
		case <-s.unblock:
			sendErr = errors.New("unblocked before resize send entered")
		case <-time.After(2 * time.Second):
			sendErr = errors.New("timed out waiting for SIGWINCH resize send")
		}
	})
	if sendErr != nil {
		return nil, sendErr
	}
	return &apiv1.ExecFrame{Stream: "stdout", Data: []byte("boom")}, nil
}

func openTestPTY(t *testing.T) (master, slave *os.File) {
	t.Helper()
	mfd, err := unix.Open("/dev/ptmx", unix.O_RDWR|unix.O_NOCTTY|unix.O_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("open /dev/ptmx: %v", err)
	}
	master = os.NewFile(uintptr(mfd), "/dev/ptmx")
	t.Cleanup(func() { _ = master.Close() })

	if err := unix.IoctlSetPointerInt(mfd, unix.TIOCSPTLCK, 0); err != nil {
		t.Fatalf("unlock ptmx: %v", err)
	}
	ptyNum, err := unix.IoctlGetInt(mfd, unix.TIOCGPTN)
	if err != nil {
		t.Fatalf("get pty number: %v", err)
	}
	ptsPath := fmt.Sprintf("/dev/pts/%d", ptyNum)
	// 为 slave 启用 O_NONBLOCK，确保测试结束关闭 slave 时后台 stdin 读取协程可立即退出而不泄漏。
	sfd, err := unix.Open(ptsPath, unix.O_RDWR|unix.O_NOCTTY|unix.O_CLOEXEC|unix.O_NONBLOCK, 0)
	if err != nil {
		t.Fatalf("open %s: %v", ptsPath, err)
	}
	slave = os.NewFile(uintptr(sfd), ptsPath)
	t.Cleanup(func() { _ = slave.Close() })

	ws := &unix.Winsize{Row: 24, Col: 80}
	if err := unix.IoctlSetWinsize(sfd, unix.TIOCSWINSZ, ws); err != nil {
		t.Fatalf("set winsize on %s: %v", ptsPath, err)
	}
	return master, slave
}

func getTermios(f *os.File) (*unix.Termios, error) {
	rawConn, err := f.SyscallConn()
	if err != nil {
		return nil, err
	}
	var (
		term    *unix.Termios
		termErr error
	)
	if ctrlErr := rawConn.Control(func(fd uintptr) {
		term, termErr = unix.IoctlGetTermios(int(fd), unix.TCGETS)
	}); ctrlErr != nil {
		return nil, ctrlErr
	}
	return term, termErr
}

// TestRunExecSessionCancelsBlockedWinchSendBeforeWait 回归验证：
// 当 SIGWINCH 协程阻塞在 resize send 且 stdout.Write 失败导致 runExecSession 提前退出时，
// 清理流程必须先 cancelExec() 打断阻塞 send 再 winchWG.Wait()，并在协程全部退出后再 restore() termios。
func TestRunExecSessionCancelsBlockedWinchSendBeforeWait(t *testing.T) {
	_, slave := openTestPTY(t)
	origTerm, err := getTermios(slave)
	if err != nil {
		t.Fatalf("get initial termios: %v", err)
	}
	if origTerm.Lflag&unix.ECHO == 0 || origTerm.Lflag&unix.ICANON == 0 {
		t.Fatalf("expected default PTY slave with ECHO and ICANON enabled, got Lflag=%#x", origTerm.Lflag)
	}

	unblock := make(chan struct{})
	var unblockOnce sync.Once
	release := func() {
		unblockOnce.Do(func() {
			close(unblock)
		})
	}

	stream := &blockingWinchStream{
		slave:         slave,
		resizeEntered: make(chan struct{}),
		unblock:       unblock,
	}
	client := &blockingWinchClient{stream: stream}

	wantWriteErr := errors.New("stdout broken pipe")
	done := make(chan error, 1)
	// 使用独立 finished 通道配合 t.Cleanup 等待，避免主流程消费 done 后 cleanup 二次读取白等 1s。
	finished := make(chan struct{})
	t.Cleanup(func() {
		release()
		select {
		case <-finished:
		case <-time.After(time.Second):
		}
	})

	go func() {
		defer close(finished)
		done <- runExecSession(
			context.Background(),
			client,
			execArgs{containerID: "ctr-winch", command: []string{"/bin/sh"}, tty: true},
			slave,
			failingWriter{err: wantWriteErr},
			&bytes.Buffer{},
		)
	}()

	start := time.Now()
	select {
	case err = <-done:
	case <-time.After(500 * time.Millisecond):
		release()
		t.Fatalf("runExecSession blocked > 500ms after stdout write failure; winchWG.Wait() likely ran before cancelExec()")
	}
	elapsed := time.Since(start)
	if elapsed >= 500*time.Millisecond {
		t.Fatalf("expected runExecSession to exit < 500ms, took %v", elapsed)
	}
	if !errors.Is(err, wantWriteErr) {
		t.Fatalf("expected write error %v, got %v", wantWriteErr, err)
	}
	if !stream.resizeCanceled.Load() {
		t.Fatal("expected blocked resize send to be interrupted by execCtx cancellation")
	}
	if !stream.rawWhileResizeUnblocked.Load() {
		t.Fatal("expected TTY to remain in raw mode until winchWG.Wait() completed")
	}

	restoredTerm, err := getTermios(slave)
	if err != nil {
		t.Fatalf("get restored termios: %v", err)
	}
	if restoredTerm.Lflag&unix.ECHO == 0 || restoredTerm.Lflag&unix.ICANON == 0 {
		t.Fatalf("expected termios ECHO|ICANON restored after exit, got Lflag=%#x", restoredTerm.Lflag)
	}
}

// fakeClusterNode 模拟多 Master 场景下的单个控制面节点，支持按需脚本化 CreateContainer、
// 容器生命周期/查询、StreamContainerLogs、StreamEvents、ExecContainer、GetClusterStatus、
// Phase 6 Deployment/Taint 与 Phase 8 Namespace/RBAC 响应，以验证 railctl 寻主、续传、CAS 更新与命令输出行为。
type fakeClusterNode struct {
	fakeExecControlPlane
	createFn              func(ctx context.Context, req *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error)
	getFn                 func(ctx context.Context, req *apiv1.GetContainerReq) (*apiv1.ContainerResp, error)
	listFn                func(ctx context.Context, req *apiv1.ListContainersReq) (*apiv1.ListContainersResp, error)
	stopFn                func(ctx context.Context, req *apiv1.StopContainerReq) (*apiv1.ContainerResp, error)
	startFn               func(ctx context.Context, req *apiv1.StartContainerReq) (*apiv1.ContainerResp, error)
	deleteFn              func(ctx context.Context, req *apiv1.DeleteContainerReq) (*apiv1.ContainerResp, error)
	logsFn                func(req *apiv1.StreamLogsReq, stream apiv1.ControlPlaneService_StreamContainerLogsServer) error
	listEventsFn          func(ctx context.Context, req *apiv1.ListEventsReq) (*apiv1.ListEventsResp, error)
	streamFn              func(req *apiv1.ListEventsReq, stream apiv1.ControlPlaneService_StreamEventsServer) error
	statsFn               func(ctx context.Context, req *apiv1.GetContainerStatsReq) (*apiv1.GetContainerStatsResp, error)
	execFn                func(stream apiv1.ControlPlaneService_ExecContainerServer) error
	clusterFn             func(ctx context.Context, req *apiv1.ClusterStatusReq) (*apiv1.ClusterStatusResp, error)
	setTaintsFn           func(ctx context.Context, req *apiv1.SetNodeTaintsReq) (*apiv1.NodeResp, error)
	createDepFn           func(ctx context.Context, req *apiv1.CreateDeploymentReq) (*apiv1.DeploymentResp, error)
	getDepFn              func(ctx context.Context, req *apiv1.GetDeploymentReq) (*apiv1.DeploymentResp, error)
	listDepsFn            func(ctx context.Context, req *apiv1.ListDeploymentsReq) (*apiv1.ListDeploymentsResp, error)
	updateDepFn           func(ctx context.Context, req *apiv1.UpdateDeploymentReq) (*apiv1.DeploymentResp, error)
	scaleDepFn            func(ctx context.Context, req *apiv1.ScaleDeploymentReq) (*apiv1.DeploymentResp, error)
	rollbackDepFn         func(ctx context.Context, req *apiv1.RollbackDeploymentReq) (*apiv1.DeploymentResp, error)
	pauseDepFn            func(ctx context.Context, req *apiv1.PauseDeploymentReq) (*apiv1.DeploymentResp, error)
	resumeDepFn           func(ctx context.Context, req *apiv1.ResumeDeploymentReq) (*apiv1.DeploymentResp, error)
	deleteDepFn           func(ctx context.Context, req *apiv1.DeleteDeploymentReq) (*apiv1.DeploymentResp, error)
	createNSFn            func(ctx context.Context, req *apiv1.CreateNamespaceReq) (*apiv1.NamespaceResp, error)
	getNSFn               func(ctx context.Context, req *apiv1.GetNamespaceReq) (*apiv1.NamespaceResp, error)
	listNSFn              func(ctx context.Context, req *apiv1.ListNamespacesReq) (*apiv1.ListNamespacesResp, error)
	updateNSQuotaFn       func(ctx context.Context, req *apiv1.UpdateNamespaceQuotaReq) (*apiv1.NamespaceResp, error)
	deleteNSFn            func(ctx context.Context, req *apiv1.DeleteNamespaceReq) (*apiv1.NamespaceResp, error)
	applyRoleFn           func(ctx context.Context, req *apiv1.ApplyRoleReq) (*apiv1.RoleResp, error)
	getRoleFn             func(ctx context.Context, req *apiv1.GetRoleReq) (*apiv1.RoleResp, error)
	listRolesFn           func(ctx context.Context, req *apiv1.ListRolesReq) (*apiv1.ListRolesResp, error)
	deleteRoleFn          func(ctx context.Context, req *apiv1.DeleteRoleReq) (*apiv1.AckResp, error)
	applyRoleBindingFn    func(ctx context.Context, req *apiv1.ApplyRoleBindingReq) (*apiv1.RoleBindingResp, error)
	getRoleBindingFn      func(ctx context.Context, req *apiv1.GetRoleBindingReq) (*apiv1.RoleBindingResp, error)
	listRoleBindingsFn    func(ctx context.Context, req *apiv1.ListRoleBindingsReq) (*apiv1.ListRoleBindingsResp, error)
	deleteRoleBindingFn   func(ctx context.Context, req *apiv1.DeleteRoleBindingReq) (*apiv1.AckResp, error)
	createServiceFn       func(ctx context.Context, req *apiv1.CreateServiceReq) (*apiv1.ServiceResp, error)
	getServiceFn          func(ctx context.Context, req *apiv1.GetServiceReq) (*apiv1.ServiceResp, error)
	listServicesFn        func(ctx context.Context, req *apiv1.ListServicesReq) (*apiv1.ListServicesResp, error)
	updateServiceFn       func(ctx context.Context, req *apiv1.UpdateServiceReq) (*apiv1.ServiceResp, error)
	deleteServiceFn       func(ctx context.Context, req *apiv1.DeleteServiceReq) (*apiv1.ServiceResp, error)
	getEndpointsFn        func(ctx context.Context, req *apiv1.GetEndpointsReq) (*apiv1.EndpointsResp, error)
	addClusterMemberFn    func(ctx context.Context, req *apiv1.AddClusterMemberReq) (*apiv1.ClusterStatusResp, error)
	removeClusterMemberFn func(ctx context.Context, req *apiv1.RemoveClusterMemberReq) (*apiv1.ClusterStatusResp, error)
}

func (n *fakeClusterNode) GetContainer(ctx context.Context, req *apiv1.GetContainerReq) (*apiv1.ContainerResp, error) {
	if n.getFn != nil {
		return n.getFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "GetContainer unimplemented")
}

func (n *fakeClusterNode) ListContainers(ctx context.Context, req *apiv1.ListContainersReq) (*apiv1.ListContainersResp, error) {
	if n.listFn != nil {
		return n.listFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "ListContainers unimplemented")
}

func (n *fakeClusterNode) StopContainer(ctx context.Context, req *apiv1.StopContainerReq) (*apiv1.ContainerResp, error) {
	if n.stopFn != nil {
		return n.stopFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "StopContainer unimplemented")
}

func (n *fakeClusterNode) StartContainer(ctx context.Context, req *apiv1.StartContainerReq) (*apiv1.ContainerResp, error) {
	if n.startFn != nil {
		return n.startFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "StartContainer unimplemented")
}

func (n *fakeClusterNode) DeleteContainer(ctx context.Context, req *apiv1.DeleteContainerReq) (*apiv1.ContainerResp, error) {
	if n.deleteFn != nil {
		return n.deleteFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "DeleteContainer unimplemented")
}

func (n *fakeClusterNode) ListEvents(ctx context.Context, req *apiv1.ListEventsReq) (*apiv1.ListEventsResp, error) {
	if n.listEventsFn != nil {
		return n.listEventsFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "ListEvents unimplemented")
}

func (n *fakeClusterNode) GetContainerStats(ctx context.Context, req *apiv1.GetContainerStatsReq) (*apiv1.GetContainerStatsResp, error) {
	if n.statsFn != nil {
		return n.statsFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "GetContainerStats unimplemented")
}

func (n *fakeClusterNode) StreamContainerLogs(req *apiv1.StreamLogsReq, stream apiv1.ControlPlaneService_StreamContainerLogsServer) error {
	if n.logsFn != nil {
		return n.logsFn(req, stream)
	}
	return status.Error(codes.Unimplemented, "StreamContainerLogs unimplemented")
}

func (n *fakeClusterNode) CreateContainer(ctx context.Context, req *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error) {
	if n.createFn != nil {
		return n.createFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "CreateContainer unimplemented")
}

func (n *fakeClusterNode) StreamEvents(req *apiv1.ListEventsReq, stream apiv1.ControlPlaneService_StreamEventsServer) error {
	if n.streamFn != nil {
		return n.streamFn(req, stream)
	}
	return status.Error(codes.Unimplemented, "StreamEvents unimplemented")
}

func (n *fakeClusterNode) ExecContainer(stream apiv1.ControlPlaneService_ExecContainerServer) error {
	if n.execFn != nil {
		return n.execFn(stream)
	}
	return status.Error(codes.Unimplemented, "ExecContainer unimplemented")
}

func (n *fakeClusterNode) GetClusterStatus(ctx context.Context, req *apiv1.ClusterStatusReq) (*apiv1.ClusterStatusResp, error) {
	if n.clusterFn != nil {
		return n.clusterFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "GetClusterStatus unimplemented")
}

func (n *fakeClusterNode) SetNodeTaints(ctx context.Context, req *apiv1.SetNodeTaintsReq) (*apiv1.NodeResp, error) {
	if n.setTaintsFn != nil {
		return n.setTaintsFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "SetNodeTaints unimplemented")
}

func (n *fakeClusterNode) CreateDeployment(ctx context.Context, req *apiv1.CreateDeploymentReq) (*apiv1.DeploymentResp, error) {
	if n.createDepFn != nil {
		return n.createDepFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "CreateDeployment unimplemented")
}

func (n *fakeClusterNode) GetDeployment(ctx context.Context, req *apiv1.GetDeploymentReq) (*apiv1.DeploymentResp, error) {
	if n.getDepFn != nil {
		return n.getDepFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "GetDeployment unimplemented")
}

func (n *fakeClusterNode) ListDeployments(ctx context.Context, req *apiv1.ListDeploymentsReq) (*apiv1.ListDeploymentsResp, error) {
	if n.listDepsFn != nil {
		return n.listDepsFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "ListDeployments unimplemented")
}

func (n *fakeClusterNode) UpdateDeployment(ctx context.Context, req *apiv1.UpdateDeploymentReq) (*apiv1.DeploymentResp, error) {
	if n.updateDepFn != nil {
		return n.updateDepFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "UpdateDeployment unimplemented")
}

func (n *fakeClusterNode) ScaleDeployment(ctx context.Context, req *apiv1.ScaleDeploymentReq) (*apiv1.DeploymentResp, error) {
	if n.scaleDepFn != nil {
		return n.scaleDepFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "ScaleDeployment unimplemented")
}

func (n *fakeClusterNode) RollbackDeployment(ctx context.Context, req *apiv1.RollbackDeploymentReq) (*apiv1.DeploymentResp, error) {
	if n.rollbackDepFn != nil {
		return n.rollbackDepFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "RollbackDeployment unimplemented")
}

func (n *fakeClusterNode) PauseDeployment(ctx context.Context, req *apiv1.PauseDeploymentReq) (*apiv1.DeploymentResp, error) {
	if n.pauseDepFn != nil {
		return n.pauseDepFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "PauseDeployment unimplemented")
}

func (n *fakeClusterNode) ResumeDeployment(ctx context.Context, req *apiv1.ResumeDeploymentReq) (*apiv1.DeploymentResp, error) {
	if n.resumeDepFn != nil {
		return n.resumeDepFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "ResumeDeployment unimplemented")
}

func (n *fakeClusterNode) DeleteDeployment(ctx context.Context, req *apiv1.DeleteDeploymentReq) (*apiv1.DeploymentResp, error) {
	if n.deleteDepFn != nil {
		return n.deleteDepFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "DeleteDeployment unimplemented")
}

func (n *fakeClusterNode) CreateNamespace(ctx context.Context, req *apiv1.CreateNamespaceReq) (*apiv1.NamespaceResp, error) {
	if n.createNSFn != nil {
		return n.createNSFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "CreateNamespace unimplemented")
}

func (n *fakeClusterNode) GetNamespace(ctx context.Context, req *apiv1.GetNamespaceReq) (*apiv1.NamespaceResp, error) {
	if n.getNSFn != nil {
		return n.getNSFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "GetNamespace unimplemented")
}

func (n *fakeClusterNode) ListNamespaces(ctx context.Context, req *apiv1.ListNamespacesReq) (*apiv1.ListNamespacesResp, error) {
	if n.listNSFn != nil {
		return n.listNSFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "ListNamespaces unimplemented")
}

func (n *fakeClusterNode) UpdateNamespaceQuota(ctx context.Context, req *apiv1.UpdateNamespaceQuotaReq) (*apiv1.NamespaceResp, error) {
	if n.updateNSQuotaFn != nil {
		return n.updateNSQuotaFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "UpdateNamespaceQuota unimplemented")
}

func (n *fakeClusterNode) DeleteNamespace(ctx context.Context, req *apiv1.DeleteNamespaceReq) (*apiv1.NamespaceResp, error) {
	if n.deleteNSFn != nil {
		return n.deleteNSFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "DeleteNamespace unimplemented")
}

func (n *fakeClusterNode) ApplyRole(ctx context.Context, req *apiv1.ApplyRoleReq) (*apiv1.RoleResp, error) {
	if n.applyRoleFn != nil {
		return n.applyRoleFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "ApplyRole unimplemented")
}

func (n *fakeClusterNode) GetRole(ctx context.Context, req *apiv1.GetRoleReq) (*apiv1.RoleResp, error) {
	if n.getRoleFn != nil {
		return n.getRoleFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "GetRole unimplemented")
}

func (n *fakeClusterNode) ListRoles(ctx context.Context, req *apiv1.ListRolesReq) (*apiv1.ListRolesResp, error) {
	if n.listRolesFn != nil {
		return n.listRolesFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "ListRoles unimplemented")
}

func (n *fakeClusterNode) DeleteRole(ctx context.Context, req *apiv1.DeleteRoleReq) (*apiv1.AckResp, error) {
	if n.deleteRoleFn != nil {
		return n.deleteRoleFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "DeleteRole unimplemented")
}

func (n *fakeClusterNode) ApplyRoleBinding(ctx context.Context, req *apiv1.ApplyRoleBindingReq) (*apiv1.RoleBindingResp, error) {
	if n.applyRoleBindingFn != nil {
		return n.applyRoleBindingFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "ApplyRoleBinding unimplemented")
}

func (n *fakeClusterNode) GetRoleBinding(ctx context.Context, req *apiv1.GetRoleBindingReq) (*apiv1.RoleBindingResp, error) {
	if n.getRoleBindingFn != nil {
		return n.getRoleBindingFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "GetRoleBinding unimplemented")
}

func (n *fakeClusterNode) ListRoleBindings(ctx context.Context, req *apiv1.ListRoleBindingsReq) (*apiv1.ListRoleBindingsResp, error) {
	if n.listRoleBindingsFn != nil {
		return n.listRoleBindingsFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "ListRoleBindings unimplemented")
}

func (n *fakeClusterNode) DeleteRoleBinding(ctx context.Context, req *apiv1.DeleteRoleBindingReq) (*apiv1.AckResp, error) {
	if n.deleteRoleBindingFn != nil {
		return n.deleteRoleBindingFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "DeleteRoleBinding unimplemented")
}

func (n *fakeClusterNode) CreateService(ctx context.Context, req *apiv1.CreateServiceReq) (*apiv1.ServiceResp, error) {
	if n.createServiceFn != nil {
		return n.createServiceFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "CreateService unimplemented")
}

func (n *fakeClusterNode) GetService(ctx context.Context, req *apiv1.GetServiceReq) (*apiv1.ServiceResp, error) {
	if n.getServiceFn != nil {
		return n.getServiceFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "GetService unimplemented")
}

func (n *fakeClusterNode) ListServices(ctx context.Context, req *apiv1.ListServicesReq) (*apiv1.ListServicesResp, error) {
	if n.listServicesFn != nil {
		return n.listServicesFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "ListServices unimplemented")
}

func (n *fakeClusterNode) UpdateService(ctx context.Context, req *apiv1.UpdateServiceReq) (*apiv1.ServiceResp, error) {
	if n.updateServiceFn != nil {
		return n.updateServiceFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "UpdateService unimplemented")
}

func (n *fakeClusterNode) DeleteService(ctx context.Context, req *apiv1.DeleteServiceReq) (*apiv1.ServiceResp, error) {
	if n.deleteServiceFn != nil {
		return n.deleteServiceFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "DeleteService unimplemented")
}

func (n *fakeClusterNode) GetEndpoints(ctx context.Context, req *apiv1.GetEndpointsReq) (*apiv1.EndpointsResp, error) {
	if n.getEndpointsFn != nil {
		return n.getEndpointsFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "GetEndpoints unimplemented")
}

func (n *fakeClusterNode) AddClusterMember(ctx context.Context, req *apiv1.AddClusterMemberReq) (*apiv1.ClusterStatusResp, error) {
	if n.addClusterMemberFn != nil {
		return n.addClusterMemberFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "AddClusterMember unimplemented")
}

func (n *fakeClusterNode) RemoveClusterMember(ctx context.Context, req *apiv1.RemoveClusterMemberReq) (*apiv1.ClusterStatusResp, error) {
	if n.removeClusterMemberFn != nil {
		return n.removeClusterMemberFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "RemoveClusterMember unimplemented")
}

// Phase 11 工作负载 RPC 编译占位桩。
func (n *fakeClusterNode) CreateHPA(context.Context, *apiv1.CreateHPAReq) (*apiv1.HPAResp, error) {
	return nil, status.Error(codes.Unimplemented, "CreateHPA unimplemented")
}
func (n *fakeClusterNode) GetHPA(context.Context, *apiv1.GetHPAReq) (*apiv1.HPAResp, error) {
	return nil, status.Error(codes.Unimplemented, "GetHPA unimplemented")
}
func (n *fakeClusterNode) ListHPAs(context.Context, *apiv1.ListHPAsReq) (*apiv1.ListHPAsResp, error) {
	return nil, status.Error(codes.Unimplemented, "ListHPAs unimplemented")
}
func (n *fakeClusterNode) UpdateHPA(context.Context, *apiv1.UpdateHPAReq) (*apiv1.HPAResp, error) {
	return nil, status.Error(codes.Unimplemented, "UpdateHPA unimplemented")
}
func (n *fakeClusterNode) DeleteHPA(context.Context, *apiv1.DeleteHPAReq) (*apiv1.HPAResp, error) {
	return nil, status.Error(codes.Unimplemented, "DeleteHPA unimplemented")
}
func (n *fakeClusterNode) CreateDaemonSet(context.Context, *apiv1.CreateDaemonSetReq) (*apiv1.DaemonSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "CreateDaemonSet unimplemented")
}
func (n *fakeClusterNode) GetDaemonSet(context.Context, *apiv1.GetDaemonSetReq) (*apiv1.DaemonSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "GetDaemonSet unimplemented")
}
func (n *fakeClusterNode) ListDaemonSets(context.Context, *apiv1.ListDaemonSetsReq) (*apiv1.ListDaemonSetsResp, error) {
	return nil, status.Error(codes.Unimplemented, "ListDaemonSets unimplemented")
}
func (n *fakeClusterNode) UpdateDaemonSet(context.Context, *apiv1.UpdateDaemonSetReq) (*apiv1.DaemonSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "UpdateDaemonSet unimplemented")
}
func (n *fakeClusterNode) DeleteDaemonSet(context.Context, *apiv1.DeleteDaemonSetReq) (*apiv1.DaemonSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "DeleteDaemonSet unimplemented")
}
func (n *fakeClusterNode) CreateJob(context.Context, *apiv1.CreateJobReq) (*apiv1.JobResp, error) {
	return nil, status.Error(codes.Unimplemented, "CreateJob unimplemented")
}
func (n *fakeClusterNode) GetJob(context.Context, *apiv1.GetJobReq) (*apiv1.JobResp, error) {
	return nil, status.Error(codes.Unimplemented, "GetJob unimplemented")
}
func (n *fakeClusterNode) ListJobs(context.Context, *apiv1.ListJobsReq) (*apiv1.ListJobsResp, error) {
	return nil, status.Error(codes.Unimplemented, "ListJobs unimplemented")
}
func (n *fakeClusterNode) DeleteJob(context.Context, *apiv1.DeleteJobReq) (*apiv1.JobResp, error) {
	return nil, status.Error(codes.Unimplemented, "DeleteJob unimplemented")
}
func (n *fakeClusterNode) CreateCronJob(context.Context, *apiv1.CreateCronJobReq) (*apiv1.CronJobResp, error) {
	return nil, status.Error(codes.Unimplemented, "CreateCronJob unimplemented")
}
func (n *fakeClusterNode) GetCronJob(context.Context, *apiv1.GetCronJobReq) (*apiv1.CronJobResp, error) {
	return nil, status.Error(codes.Unimplemented, "GetCronJob unimplemented")
}
func (n *fakeClusterNode) ListCronJobs(context.Context, *apiv1.ListCronJobsReq) (*apiv1.ListCronJobsResp, error) {
	return nil, status.Error(codes.Unimplemented, "ListCronJobs unimplemented")
}
func (n *fakeClusterNode) UpdateCronJob(context.Context, *apiv1.UpdateCronJobReq) (*apiv1.CronJobResp, error) {
	return nil, status.Error(codes.Unimplemented, "UpdateCronJob unimplemented")
}
func (n *fakeClusterNode) SuspendCronJob(context.Context, *apiv1.SuspendCronJobReq) (*apiv1.CronJobResp, error) {
	return nil, status.Error(codes.Unimplemented, "SuspendCronJob unimplemented")
}
func (n *fakeClusterNode) TriggerCronJob(context.Context, *apiv1.TriggerCronJobReq) (*apiv1.JobResp, error) {
	return nil, status.Error(codes.Unimplemented, "TriggerCronJob unimplemented")
}
func (n *fakeClusterNode) DeleteCronJob(context.Context, *apiv1.DeleteCronJobReq) (*apiv1.CronJobResp, error) {
	return nil, status.Error(codes.Unimplemented, "DeleteCronJob unimplemented")
}
func (n *fakeClusterNode) CreateStatefulSet(context.Context, *apiv1.CreateStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "CreateStatefulSet unimplemented")
}
func (n *fakeClusterNode) GetStatefulSet(context.Context, *apiv1.GetStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "GetStatefulSet unimplemented")
}
func (n *fakeClusterNode) ListStatefulSets(context.Context, *apiv1.ListStatefulSetsReq) (*apiv1.ListStatefulSetsResp, error) {
	return nil, status.Error(codes.Unimplemented, "ListStatefulSets unimplemented")
}
func (n *fakeClusterNode) UpdateStatefulSet(context.Context, *apiv1.UpdateStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "UpdateStatefulSet unimplemented")
}
func (n *fakeClusterNode) ScaleStatefulSet(context.Context, *apiv1.ScaleStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "ScaleStatefulSet unimplemented")
}
func (n *fakeClusterNode) ForceDeleteStatefulSetPod(context.Context, *apiv1.ForceDeleteStatefulSetPodReq) (*apiv1.ContainerResp, error) {
	return nil, status.Error(codes.Unimplemented, "ForceDeleteStatefulSetPod unimplemented")
}
func (n *fakeClusterNode) DeleteStatefulSet(context.Context, *apiv1.DeleteStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "DeleteStatefulSet unimplemented")
}

func startFakeClusterNode(t *testing.T, node *fakeClusterNode) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen fake cluster node: %v", err)
	}
	gs := apiv1.NewServer()
	apiv1.RegisterControlPlaneServiceServer(gs, node)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(func() {
		gs.Stop()
		_ = lis.Close()
	})
	return lis.Addr().String()
}

var uuidv4Re = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

// TestRailctlCreateAutoIdempotencyKeyAcrossFailover 验证：
// 1) 未显式传 -idempotency-key 时，railctl 会生成单次 UUIDv4 并在 NotLeader 重定向与 Unavailable 故障重试间复用完全相同的幂等键；
// 2) 显式传 -idempotency-key 时原样透传；
// 3) 底层 LeaderPool 在 retryOnUnavailable=false 时遇 Unavailable 绝不重试。
func TestRailctlCreateAutoIdempotencyKeyAcrossFailover(t *testing.T) {
	var (
		mu       sync.Mutex
		keys     []string
		m2Calls  int
		m2Addr   string
		rawCalls atomic.Int32
	)

	m1 := &fakeClusterNode{
		createFn: func(ctx context.Context, req *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error) {
			mu.Lock()
			keys = append(keys, req.IdempotencyKey)
			mu.Unlock()
			apiv1.AttachLeaderHint(ctx, "m2", m2Addr)
			return nil, apiv1.NewNotLeaderError("m2", m2Addr)
		},
	}
	m2 := &fakeClusterNode{
		createFn: func(_ context.Context, req *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error) {
			mu.Lock()
			keys = append(keys, req.IdempotencyKey)
			m2Calls++
			call := m2Calls
			mu.Unlock()
			if call == 1 {
				return nil, status.Error(codes.Unavailable, "transient leader loss")
			}
			return &apiv1.CreateContainerResp{
				Container: domain.ContainerRecord{
					ID:           "ctr-auto-uuid",
					DesiredState: domain.DesiredRunning,
					ActualState:  domain.ActualPending,
				},
			}, nil
		},
	}
	m1Addr := startFakeClusterNode(t, m1)
	m2Addr = startFakeClusterNode(t, m2)

	var stdout, stderr bytes.Buffer
	err := run([]string{"-master", m1Addr + "," + m2Addr, "create", "-image", "busybox"}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("expected auto-UUID create failover to succeed, got err=%v stderr=%s", err, stderr.String())
	}

	mu.Lock()
	gotKeys := append([]string(nil), keys...)
	mu.Unlock()
	// 预期链路：m1(NotLeader->m2) -> m2(Unavailable，无提示清空偏好并切回候选 m1) -> m1(NotLeader->m2) -> m2(成功)。
	if len(gotKeys) != 4 {
		t.Fatalf("expected 4 CreateContainer attempts (m1 redirect -> m2 unavailable -> m1 redirect -> m2 success), got %d (%v)", len(gotKeys), gotKeys)
	}
	for i, k := range gotKeys {
		if !uuidv4Re.MatchString(k) {
			t.Fatalf("attempt %d key %q is not a valid UUIDv4", i, k)
		}
		if k != gotKeys[0] {
			t.Fatalf("attempt %d key %q differs from initial key %q", i, k, gotKeys[0])
		}
	}

	// 验证显式传入 -idempotency-key 时保持原值透传。
	mu.Lock()
	keys = nil
	mu.Unlock()
	stdout.Reset()
	stderr.Reset()
	err = run([]string{"-master", m1Addr + "," + m2Addr, "create", "-image", "busybox", "-idempotency-key", "custom-key-42"}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("expected explicit idempotency-key create to succeed, got err=%v", err)
	}
	mu.Lock()
	if len(keys) == 0 || keys[len(keys)-1] != "custom-key-42" {
		mu.Unlock()
		t.Fatalf("expected explicit key custom-key-42, got %v", keys)
	}
	mu.Unlock()

	// 验证底层 LeaderPool 在 retryOnUnavailable=false 时遇到 Unavailable 绝不重试。
	rawNode1 := &fakeClusterNode{
		createFn: func(context.Context, *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error) {
			rawCalls.Add(1)
			return nil, status.Error(codes.Unavailable, "leader dropped mid-flight")
		},
	}
	rawNode2 := &fakeClusterNode{
		createFn: func(context.Context, *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error) {
			rawCalls.Add(1)
			return &apiv1.CreateContainerResp{}, nil
		},
	}
	rawAddr1 := startFakeClusterNode(t, rawNode1)
	rawAddr2 := startFakeClusterNode(t, rawNode2)
	pool, err := apiv1.NewLeaderPool([]string{rawAddr1, rawAddr2}, nil, nil, nil)
	if err != nil {
		t.Fatalf("NewLeaderPool: %v", err)
	}
	t.Cleanup(func() { _ = pool.Close() })

	callErr := pool.CallControlPlane(context.Background(), false, func(ctx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		_, e := client.CreateContainer(ctx, &apiv1.CreateContainerReq{Spec: domain.ContainerSpec{Image: "busybox"}}, opts...)
		return e
	})
	if status.Code(callErr) != codes.Unavailable {
		t.Fatalf("expected Unavailable from raw LeaderPool with retryOnUnavailable=false, got %v", callErr)
	}
	if got := rawCalls.Load(); got != 1 {
		t.Fatalf("expected exactly 1 call with retryOnUnavailable=false, got %d", got)
	}
}

// TestRailctlEventsFollowReconnectsOnLeaderChange 验证 events -follow 在流中途因
// FailedPrecondition（带 Leader 提示）或 Unavailable 中断时，会携 SinceSeq=lastSeq 无缝重连且不丢不重。
func TestRailctlEventsFollowReconnectsOnLeaderChange(t *testing.T) {
	t.Run("redirect on FailedPrecondition with leader hint", func(t *testing.T) {
		var (
			mu     sync.Mutex
			m2Reqs []*apiv1.ListEventsReq
			m2Addr string
		)
		baseTime := time.Date(2027, 1, 2, 3, 0, 0, 0, time.UTC)
		m1 := &fakeClusterNode{
			streamFn: func(_ *apiv1.ListEventsReq, stream apiv1.ControlPlaneService_StreamEventsServer) error {
				for _, seq := range []uint64{1, 2} {
					if err := stream.Send(&domain.EventRecord{
						Seq:          seq,
						Timestamp:    baseTime,
						Type:         domain.EventNormal,
						Reason:       "Ev",
						ResourceKind: "Container",
						ResourceID:   "ctr-1",
						Message:      fmt.Sprintf("msg-%d", seq),
					}); err != nil {
						return err
					}
				}
				apiv1.AttachLeaderHint(stream.Context(), "m2", m2Addr)
				return apiv1.NewNotLeaderError("m2", m2Addr)
			},
		}
		m2 := &fakeClusterNode{
			streamFn: func(req *apiv1.ListEventsReq, stream apiv1.ControlPlaneService_StreamEventsServer) error {
				mu.Lock()
				copied := *req
				m2Reqs = append(m2Reqs, &copied)
				mu.Unlock()
				// 故意重复下发 seq=2 以同时验证客户端游标去重防御。
				for _, seq := range []uint64{2, 3, 4} {
					if err := stream.Send(&domain.EventRecord{
						Seq:          seq,
						Timestamp:    baseTime,
						Type:         domain.EventNormal,
						Reason:       "Ev",
						ResourceKind: "Container",
						ResourceID:   "ctr-1",
						Message:      fmt.Sprintf("msg-%d", seq),
					}); err != nil {
						return err
					}
				}
				return nil
			},
		}
		m1Addr := startFakeClusterNode(t, m1)
		m2Addr = startFakeClusterNode(t, m2)

		var stdout, stderr bytes.Buffer
		err := run([]string{"-master", m1Addr + "," + m2Addr, "events", "-follow"}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("events -follow failed: %v (stderr=%s)", err, stderr.String())
		}
		mu.Lock()
		if len(m2Reqs) != 1 || m2Reqs[0].SinceSeq != 2 || m2Reqs[0].Limit != 0 {
			mu.Unlock()
			t.Fatalf("expected m2 reconnect with SinceSeq=2 Limit=0, got %+v", m2Reqs)
		}
		mu.Unlock()

		lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
		if len(lines) != 4 {
			t.Fatalf("expected exactly 4 deduplicated event lines, got %d:\n%s", len(lines), stdout.String())
		}
		for i, wantSeq := range []string{"seq=1", "seq=2", "seq=3", "seq=4"} {
			if !strings.Contains(lines[i], wantSeq) {
				t.Fatalf("line %d = %q, want containing %q", i, lines[i], wantSeq)
			}
		}
	})

	t.Run("failover on Unavailable without leader hint", func(t *testing.T) {
		var (
			mu     sync.Mutex
			m2Reqs []*apiv1.ListEventsReq
		)
		baseTime := time.Date(2027, 1, 2, 3, 5, 0, 0, time.UTC)
		m1 := &fakeClusterNode{
			streamFn: func(_ *apiv1.ListEventsReq, stream apiv1.ControlPlaneService_StreamEventsServer) error {
				if err := stream.Send(&domain.EventRecord{
					Seq:          10,
					Timestamp:    baseTime,
					Type:         domain.EventNormal,
					Reason:       "Ev",
					ResourceKind: "Container",
					ResourceID:   "ctr-2",
					Message:      "msg-10",
				}); err != nil {
					return err
				}
				return status.Error(codes.Unavailable, "leader connection lost")
			},
		}
		m2 := &fakeClusterNode{
			streamFn: func(req *apiv1.ListEventsReq, stream apiv1.ControlPlaneService_StreamEventsServer) error {
				mu.Lock()
				copied := *req
				m2Reqs = append(m2Reqs, &copied)
				mu.Unlock()
				for _, seq := range []uint64{11, 12} {
					if err := stream.Send(&domain.EventRecord{
						Seq:          seq,
						Timestamp:    baseTime,
						Type:         domain.EventNormal,
						Reason:       "Ev",
						ResourceKind: "Container",
						ResourceID:   "ctr-2",
						Message:      fmt.Sprintf("msg-%d", seq),
					}); err != nil {
						return err
					}
				}
				return nil
			},
		}
		m1Addr := startFakeClusterNode(t, m1)
		m2Addr := startFakeClusterNode(t, m2)

		var stdout, stderr bytes.Buffer
		err := run([]string{"-master", m1Addr + "," + m2Addr, "events", "-follow"}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("events -follow failed on Unavailable failover: %v (stderr=%s)", err, stderr.String())
		}
		mu.Lock()
		if len(m2Reqs) != 1 || m2Reqs[0].SinceSeq != 10 {
			mu.Unlock()
			t.Fatalf("expected m2 reconnect with SinceSeq=10, got %+v", m2Reqs)
		}
		mu.Unlock()

		lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
		if len(lines) != 3 {
			t.Fatalf("expected 3 event lines, got %d:\n%s", len(lines), stdout.String())
		}
		for i, wantSeq := range []string{"seq=10", "seq=11", "seq=12"} {
			if !strings.Contains(lines[i], wantSeq) {
				t.Fatalf("line %d = %q, want containing %q", i, lines[i], wantSeq)
			}
		}
	})
}

// TestRailctlExecDisconnectOnLeaderLossNoReplay 验证 exec 流中途因 Leader 切换或失联断开时，
// railctl 输出明确的断开提示（包含新 Leader 提示）且绝不静默向新 Leader 重放命令。
func TestRailctlExecDisconnectOnLeaderLossNoReplay(t *testing.T) {
	var (
		m1Addr    string
		m2Addr    string
		m2ExecCnt atomic.Int32
	)
	m1 := &fakeClusterNode{
		clusterFn: func(context.Context, *apiv1.ClusterStatusReq) (*apiv1.ClusterStatusResp, error) {
			return &apiv1.ClusterStatusResp{NodeID: "m1", Role: "leader", LeaderID: "m1", LeaderAddr: m1Addr}, nil
		},
		execFn: func(stream apiv1.ControlPlaneService_ExecContainerServer) error {
			if _, err := stream.Recv(); err != nil {
				return err
			}
			_ = stream.Send(&apiv1.ExecFrame{Stream: "stdout", Data: []byte("partial\n")})
			apiv1.AttachLeaderHint(stream.Context(), "m2", m2Addr)
			return apiv1.NewNotLeaderError("m2", m2Addr)
		},
	}
	m2 := &fakeClusterNode{
		clusterFn: func(context.Context, *apiv1.ClusterStatusReq) (*apiv1.ClusterStatusResp, error) {
			return &apiv1.ClusterStatusResp{NodeID: "m2", Role: "leader", LeaderID: "m2", LeaderAddr: m2Addr}, nil
		},
		execFn: func(apiv1.ControlPlaneService_ExecContainerServer) error {
			m2ExecCnt.Add(1)
			return status.Error(codes.Internal, "should never be replayed")
		},
	}
	m1Addr = startFakeClusterNode(t, m1)
	m2Addr = startFakeClusterNode(t, m2)

	var stdout, stderr bytes.Buffer
	err := run([]string{"-master", m1Addr + "," + m2Addr, "exec", "ctr-1", "--", "/bin/echo", "hi"}, &stdout, &stderr)
	if err == nil {
		t.Fatal("expected exec disconnect error on leader loss, got nil")
	}
	if !strings.Contains(err.Error(), "disconnected") || !strings.Contains(err.Error(), m2Addr) || !strings.Contains(err.Error(), "NOT re-executed") {
		t.Fatalf("unexpected disconnect message: %v", err)
	}
	if got := m2ExecCnt.Load(); got != 0 {
		t.Fatalf("expected 0 replayed exec calls on m2, got %d", got)
	}
	// 验证已直连小写 "leader" 时复用原 LeaderPool，不触发多余 dialSingle。
	t.Run("reuse pool when already connected to lowercase leader", func(t *testing.T) {
		var leaderAddr string
		leader := &fakeClusterNode{
			clusterFn: func(context.Context, *apiv1.ClusterStatusReq) (*apiv1.ClusterStatusResp, error) {
				return &apiv1.ClusterStatusResp{NodeID: "m1", Role: "leader", LeaderID: "m1", LeaderAddr: leaderAddr}, nil
			},
			execFn: func(stream apiv1.ControlPlaneService_ExecContainerServer) error {
				if _, err := stream.Recv(); err != nil {
					return err
				}
				return stream.Send(&apiv1.ExecFrame{Exited: true, ExitCode: 0})
			},
		}
		leaderAddr = startFakeClusterNode(t, leader)
		var dialSingleCalls atomic.Int32
		var outBuf, errBuf bytes.Buffer
		err := cmdExec(context.Background(), func() (*apiv1.LeaderPool, error) {
			return apiv1.NewLeaderPool([]string{leaderAddr}, nil, nil, nil)
		}, func(addr string) (*apiv1.LeaderPool, error) {
			dialSingleCalls.Add(1)
			return apiv1.NewLeaderPool([]string{addr}, nil, nil, nil)
		}, []string{"ctr-1", "--", "/bin/true"}, nil, &outBuf, &errBuf)
		if err != nil {
			t.Fatalf("cmdExec on lowercase leader failed: %v", err)
		}
		if got := dialSingleCalls.Load(); got != 0 {
			t.Fatalf("expected 0 dialSingle calls when already connected to leader, got %d", got)
		}
	})
}

// TestRailctlLogsDoesNotReplayAfterPartialOutput 回归验证：
// 日志流一旦向 stdout 输出过内容后中断，无论是 follow=false 遇 Unavailable 还是 follow=true 遇 FailedPrecondition+leader hint，
// 都不得触发 LeaderPool 重试或从头回放重复日志，同时仍向调用方透传原始 gRPC 错误。
func TestRailctlLogsDoesNotReplayAfterPartialOutput(t *testing.T) {
	baseTime := time.Date(2027, 1, 2, 3, 15, 0, 0, time.UTC)

	t.Run("follow=false Unavailable after partial output", func(t *testing.T) {
		var m1Calls, m2Calls atomic.Int32
		m1 := &fakeClusterNode{
			logsFn: func(_ *apiv1.StreamLogsReq, stream apiv1.ControlPlaneService_StreamContainerLogsServer) error {
				m1Calls.Add(1)
				if err := stream.Send(&apiv1.LogEntry{Timestamp: baseTime, Stream: "stdout", Line: "line-1"}); err != nil {
					return err
				}
				return status.Error(codes.Unavailable, "stream broken mid-flight")
			},
		}
		m2 := &fakeClusterNode{
			logsFn: func(_ *apiv1.StreamLogsReq, stream apiv1.ControlPlaneService_StreamContainerLogsServer) error {
				m2Calls.Add(1)
				return stream.Send(&apiv1.LogEntry{Timestamp: baseTime, Stream: "stdout", Line: "line-1"})
			},
		}
		m1Addr := startFakeClusterNode(t, m1)
		m2Addr := startFakeClusterNode(t, m2)

		var stdout, stderr bytes.Buffer
		err := run([]string{"-master", m1Addr + "," + m2Addr, "logs", "ctr-1"}, &stdout, &stderr)
		if status.Code(err) != codes.Unavailable {
			t.Fatalf("expected original Unavailable error, got %v", err)
		}
		if m1Calls.Load() != 1 || m2Calls.Load() != 0 {
			t.Fatalf("expected exactly 1 call on m1 and 0 on m2, got m1=%d m2=%d (stdout=%q)", m1Calls.Load(), m2Calls.Load(), stdout.String())
		}
		if got := strings.Count(stdout.String(), "line-1"); got != 1 {
			t.Fatalf("expected line-1 emitted exactly once, got %d:\n%s", got, stdout.String())
		}
	})

	t.Run("follow=true FailedPrecondition with leader hint after partial output", func(t *testing.T) {
		var (
			m1Calls atomic.Int32
			m2Calls atomic.Int32
			m2Addr  string
		)
		m1 := &fakeClusterNode{
			logsFn: func(_ *apiv1.StreamLogsReq, stream apiv1.ControlPlaneService_StreamContainerLogsServer) error {
				m1Calls.Add(1)
				if err := stream.Send(&apiv1.LogEntry{Timestamp: baseTime, Stream: "stdout", Line: "follow-line-1"}); err != nil {
					return err
				}
				apiv1.AttachLeaderHint(stream.Context(), "m2", m2Addr)
				return apiv1.NewNotLeaderError("m2", m2Addr)
			},
		}
		m2 := &fakeClusterNode{
			logsFn: func(_ *apiv1.StreamLogsReq, stream apiv1.ControlPlaneService_StreamContainerLogsServer) error {
				m2Calls.Add(1)
				return stream.Send(&apiv1.LogEntry{Timestamp: baseTime, Stream: "stdout", Line: "follow-line-1"})
			},
		}
		m1Addr := startFakeClusterNode(t, m1)
		m2Addr = startFakeClusterNode(t, m2)

		var stdout, stderr bytes.Buffer
		err := run([]string{"-master", m1Addr + "," + m2Addr, "logs", "-f", "ctr-1"}, &stdout, &stderr)
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("expected original FailedPrecondition error, got %v", err)
		}
		if m1Calls.Load() != 1 || m2Calls.Load() != 0 {
			t.Fatalf("expected exactly 1 call on m1 and 0 on m2, got m1=%d m2=%d (stdout=%q)", m1Calls.Load(), m2Calls.Load(), stdout.String())
		}
		if got := strings.Count(stdout.String(), "follow-line-1"); got != 1 {
			t.Fatalf("expected follow-line-1 emitted exactly once, got %d:\n%s", got, stdout.String())
		}
	})
}

// TestRailctlClusterCommandAndTLSValidation 验证 cluster 子命令的 table/json 输出，
// 以及半配置/非法 -tls-* 参数在任何拨号前被 fail-closed 立即拒绝。
func TestRailctlClusterCommandAndTLSValidation(t *testing.T) {
	node := &fakeClusterNode{
		clusterFn: func(context.Context, *apiv1.ClusterStatusReq) (*apiv1.ClusterStatusResp, error) {
			return &apiv1.ClusterStatusResp{
				NodeID:        "master-1",
				Role:          "leader",
				Term:          4,
				LeaderID:      "master-1",
				LeaderAddr:    "127.0.0.1:9090",
				CommitIndex:   42,
				AppliedIndex:  42,
				LastLogIndex:  43,
				SnapshotIndex: 16,
				Peers: []apiv1.RaftPeerStatus{
					{ID: "master-2", Address: "127.0.0.1:9091", MatchIndex: 42, NextIndex: 43, Healthy: true},
					{ID: "master-3", Address: "127.0.0.1:9092", MatchIndex: 38, NextIndex: 39, Healthy: false},
				},
			}, nil
		},
	}
	addr := startFakeClusterNode(t, node)

	// 验证 cluster -output table。
	var stdout, stderr bytes.Buffer
	if err := run([]string{"-master", addr, "cluster", "-output", "table"}, &stdout, &stderr); err != nil {
		t.Fatalf("cluster table failed: %v (stderr=%s)", err, stderr.String())
	}
	tableOut := stdout.String()
	for _, want := range []string{"master-1", "leader", "4", "42", "43", "16", "master-2", "true", "master-3", "false"} {
		if !strings.Contains(tableOut, want) {
			t.Fatalf("cluster table output missing %q:\n%s", want, tableOut)
		}
	}

	// 验证 cluster -output json。
	stdout.Reset()
	stderr.Reset()
	if err := run([]string{"-master", addr, "cluster", "-output", "json"}, &stdout, &stderr); err != nil {
		t.Fatalf("cluster json failed: %v (stderr=%s)", err, stderr.String())
	}
	jsonOut := stdout.String()
	for _, want := range []string{`"node_id": "master-1"`, `"role": "leader"`, `"term": 4`, `"commit_index": 42`, `"snapshot_index": 16`, `"master-2"`} {
		if !strings.Contains(jsonOut, want) {
			t.Fatalf("cluster json output missing %q:\n%s", want, jsonOut)
		}
	}

	// 验证无效输出格式在拨号前立即失败。
	stdout.Reset()
	stderr.Reset()
	start := time.Now()
	err := run([]string{"-master", "127.0.0.1:1", "cluster", "-output", "yaml"}, &stdout, &stderr)
	if err == nil || !strings.Contains(err.Error(), "invalid -output") || time.Since(start) >= 500*time.Millisecond {
		t.Fatalf("expected fast invalid -output error, got err=%v elapsed=%v", err, time.Since(start))
	}

	// 验证任意半配置或无效 TLS 参数均在拨号前立即 fail-closed 拒绝。
	badTLSCases := []struct {
		name string
		args []string
		want string
	}{
		{"only ca", []string{"-master", "127.0.0.1:1", "-tls-ca", "/tmp/ca.crt", "cluster"}, "must all be provided"},
		{"only cert", []string{"-master", "127.0.0.1:1", "-tls-cert", "/tmp/c.crt", "cluster"}, "must all be provided"},
		{"only key", []string{"-master", "127.0.0.1:1", "-tls-key", "/tmp/c.key", "cluster"}, "must all be provided"},
		{"only server name", []string{"-master", "127.0.0.1:1", "-tls-server-name", "master-1", "cluster"}, "must all be provided"},
		{"missing key", []string{"-master", "127.0.0.1:1", "-tls-ca", "/tmp/ca.crt", "-tls-cert", "/tmp/c.crt", "list"}, "must all be provided"},
		{"missing cert", []string{"-master", "127.0.0.1:1", "-tls-ca", "/tmp/ca.crt", "-tls-key", "/tmp/c.key", "nodes"}, "must all be provided"},
		{"nonexistent ca file", []string{"-master", "127.0.0.1:1", "-tls-ca", "/nonexistent/ca.crt", "-tls-cert", "/nonexistent/c.crt", "-tls-key", "/nonexistent/c.key", "cluster"}, "invalid tls config"},
		{"empty master list", []string{"-master", " , ", "cluster"}, "master address list"},
	}
	for _, tc := range badTLSCases {
		t.Run(tc.name, func(t *testing.T) {
			stdout.Reset()
			stderr.Reset()
			st := time.Now()
			gotErr := run(tc.args, &stdout, &stderr)
			if time.Since(st) >= 500*time.Millisecond {
				t.Fatalf("expected fail-fast TLS/master validation <500ms, took %v (err=%v)", time.Since(st), gotErr)
			}
			if gotErr == nil || strings.Contains(gotErr.Error(), "dial master") || !strings.Contains(gotErr.Error(), tc.want) {
				t.Fatalf("expected error containing %q without dialing, got %v", tc.want, gotErr)
			}
		})
	}
}

func TestParseVolumeFlag(t *testing.T) {
	valid := []struct {
		raw  string
		want domain.VolumeMount
	}{
		{
			raw:  "data:/var/data",
			want: domain.VolumeMount{Type: domain.VolumeTypeVolume, Name: "data", Target: "/var/data", ReadOnly: false},
		},
		{
			raw:  "data:/var/data:ro",
			want: domain.VolumeMount{Type: domain.VolumeTypeVolume, Name: "data", Target: "/var/data", ReadOnly: true},
		},
		{
			raw:  "data:/var/data:RW",
			want: domain.VolumeMount{Type: domain.VolumeTypeVolume, Name: "data", Target: "/var/data", ReadOnly: false},
		},
		{
			raw:  "/host/a:/mnt/rw:bind",
			want: domain.VolumeMount{Type: domain.VolumeTypeBind, Source: "/host/a", Target: "/mnt/rw", ReadOnly: false},
		},
		{
			raw:  "/host/a:/mnt/ro:bind:ro",
			want: domain.VolumeMount{Type: domain.VolumeTypeBind, Source: "/host/a", Target: "/mnt/ro", ReadOnly: true},
		},
		{
			raw:  "/host/a:/mnt/rw:BIND:rw",
			want: domain.VolumeMount{Type: domain.VolumeTypeBind, Source: "/host/a", Target: "/mnt/rw", ReadOnly: false},
		},
	}
	for _, tc := range valid {
		t.Run(tc.raw, func(t *testing.T) {
			got, err := parseVolumeFlag(tc.raw)
			if err != nil {
				t.Fatalf("parseVolumeFlag(%q) unexpected error: %v", tc.raw, err)
			}
			if got != tc.want {
				t.Fatalf("parseVolumeFlag(%q) = %+v, want %+v", tc.raw, got, tc.want)
			}
		})
	}

	invalid := []string{
		"",
		"data",
		"data:",
		":/var/data",
		"a:b:unknown",
		"a:b:bind",
		"host/a:/mnt/ro:bind:ro",
		"/host/a:/mnt/a",
		"/host/a:/mnt/a:ro",
		"/host/a:/mnt/a:unknown",
		"/host/a:/mnt/a:bind:unknown",
		"/host/a:/mnt/a:bind:ro:extra",
		"data:/var/data:ro:extra",
	}
	for _, raw := range invalid {
		t.Run("invalid/"+raw, func(t *testing.T) {
			if got, err := parseVolumeFlag(raw); err == nil {
				t.Fatalf("expected parseVolumeFlag(%q) error, got %+v", raw, got)
			}
		})
	}
}

func TestRailctlCreateVolumesSecurityAndBackwardCompat(t *testing.T) {
	var mu sync.Mutex
	var captured *apiv1.CreateContainerReq
	node := &fakeClusterNode{
		createFn: func(ctx context.Context, req *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error) {
			mu.Lock()
			copied := *req
			captured = &copied
			mu.Unlock()
			return &apiv1.CreateContainerResp{
				Container: domain.ContainerRecord{ID: "ctr-cli-test", Spec: req.Spec},
			}, nil
		},
	}
	addr := startFakeClusterNode(t, node)

	// 1) 向后兼容：未传任何安全或卷参数时，Spec.Security 必须为 nil 且 Spec.Volumes 为空，JSON 不得含对应键。
	t.Run("legacy create keeps security nil and volumes empty", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		err := run([]string{"-master", addr, "create", "-image", "busybox", "-cmd", "/bin/sleep 10"}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("legacy create failed: %v (stderr=%s)", err, stderr.String())
		}
		mu.Lock()
		req := captured
		mu.Unlock()
		if req == nil {
			t.Fatal("expected captured CreateContainerReq")
		}
		if req.Spec.Security != nil || len(req.Spec.Volumes) != 0 {
			t.Fatalf("legacy create must keep Security=nil and Volumes empty, got security=%+v volumes=%+v", req.Spec.Security, req.Spec.Volumes)
		}
		raw, err := json.Marshal(req.Spec)
		if err != nil {
			t.Fatalf("marshal spec: %v", err)
		}
		if strings.Contains(string(raw), `"security"`) || strings.Contains(string(raw), `"volumes"`) {
			t.Fatalf("legacy spec JSON must omit security/volumes, got: %s", raw)
		}
	})

	// 2) OCI 镜像允许省略 -cmd。
	t.Run("create without cmd passes for oci image", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		err := run([]string{"-master", addr, "create", "-image", "nginx:alpine"}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("create without -cmd failed: %v (stderr=%s)", err, stderr.String())
		}
		mu.Lock()
		req := captured
		mu.Unlock()
		if req.Spec.Image != "nginx:alpine" || len(req.Spec.Command) != 0 || req.Spec.Security != nil {
			t.Fatalf("unexpected spec for create without -cmd: %+v", req.Spec)
		}
	})

	// 3) 完整卷挂载与安全参数准确映射进 CreateContainerReq.Spec。
	t.Run("create parses volumes and security flags", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		err := run([]string{
			"-master", addr,
			"create",
			"-image", "nginx:alpine",
			"-volume", "data:/var/data",
			"-volume", "/host/a:/mnt/ro:bind:ro",
			"-seccomp", "default",
			"-read-only-rootfs",
			"-user", "1000:1000",
			"-cap-drop", "ALL",
			"-cap-add", "NET_BIND_SERVICE",
		}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("create with volumes/security failed: %v (stderr=%s)", err, stderr.String())
		}
		mu.Lock()
		req := captured
		mu.Unlock()
		wantVols := []domain.VolumeMount{
			{Type: domain.VolumeTypeVolume, Name: "data", Target: "/var/data"},
			{Type: domain.VolumeTypeBind, Source: "/host/a", Target: "/mnt/ro", ReadOnly: true},
		}
		if !reflect.DeepEqual(req.Spec.Volumes, wantVols) {
			t.Fatalf("Volumes = %+v, want %+v", req.Spec.Volumes, wantVols)
		}
		sec := req.Spec.Security
		if sec == nil {
			t.Fatal("expected non-nil SecuritySpec")
		}
		if sec.SeccompProfile != domain.SeccompDefault || !sec.ReadOnlyRootfs ||
			sec.NoNewPrivs == nil || !*sec.NoNewPrivs ||
			sec.User != "1000:1000" ||
			!reflect.DeepEqual(sec.CapDrop, []string{"ALL"}) ||
			!reflect.DeepEqual(sec.CapAdd, []string{"NET_BIND_SERVICE"}) {
			t.Fatalf("unexpected SecuritySpec: %+v", sec)
		}
	})

	// 4) 仅传 -read-only-rootfs 时默认补齐 seccomp=default 与 no_new_privs=true。
	t.Run("read-only-rootfs alone populates default security baseline", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		err := run([]string{"-master", addr, "create", "-image", "nginx:alpine", "-read-only-rootfs"}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("create with -read-only-rootfs failed: %v", err)
		}
		mu.Lock()
		sec := captured.Spec.Security
		mu.Unlock()
		if sec == nil || !sec.ReadOnlyRootfs || sec.SeccompProfile != domain.SeccompDefault || sec.NoNewPrivs == nil || !*sec.NoNewPrivs {
			t.Fatalf("unexpected SecuritySpec for -read-only-rootfs: %+v", sec)
		}
	})

	// 5) unconfined 允许显式关闭 no-new-privs。
	t.Run("unconfined allows no-new-privs=false", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		err := run([]string{"-master", addr, "create", "-image", "nginx:alpine", "-seccomp", "unconfined", "-no-new-privs=false"}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("create with unconfined and no-new-privs=false failed: %v", err)
		}
		mu.Lock()
		sec := captured.Spec.Security
		mu.Unlock()
		if sec == nil || sec.SeccompProfile != domain.SeccompUnconfined || sec.NoNewPrivs == nil || *sec.NoNewPrivs {
			t.Fatalf("unexpected SecuritySpec for unconfined: %+v", sec)
		}
	})

	// 6) 本地预校验 fail-fast：非法卷挂载、非法安全参数与非法资源在拨号不可达地址前立即报错。
	failCases := []struct {
		name string
		args []string
	}{
		{"invalid volume mode", []string{"-master", "127.0.0.1:1", "create", "-image", "nginx:alpine", "-volume", "a:b:unknown"}},
		{"relative bind host path", []string{"-master", "127.0.0.1:1", "create", "-image", "nginx:alpine", "-volume", "host/a:/mnt/ro:bind:ro"}},
		{"bind missing bind keyword", []string{"-master", "127.0.0.1:1", "create", "-image", "nginx:alpine", "-volume", "/host/a:/mnt/ro:ro"}},
		{"volume dotdot target", []string{"-master", "127.0.0.1:1", "create", "-image", "nginx:alpine", "-volume", "data:/var/../etc"}},
		{"bind dotdot source", []string{"-master", "127.0.0.1:1", "create", "-image", "nginx:alpine", "-volume", "/host/../etc:/mnt/ro:bind"}},
		{"duplicate volume target", []string{"-master", "127.0.0.1:1", "create", "-image", "nginx:alpine", "-volume", "v1:/data", "-volume", "v2:/data/"}},
		{"no-new-privs false with implicit default seccomp", []string{"-master", "127.0.0.1:1", "create", "-image", "nginx:alpine", "-no-new-privs=false"}},
		{"forbidden cap add", []string{"-master", "127.0.0.1:1", "create", "-image", "nginx:alpine", "-cap-add", "SYS_ADMIN"}},
		{"non-numeric user", []string{"-master", "127.0.0.1:1", "create", "-image", "nginx:alpine", "-user", "root"}},
		{"unknown seccomp profile", []string{"-master", "127.0.0.1:1", "create", "-image", "nginx:alpine", "-seccomp", "strict"}},
		{"zero cpu rejected locally", []string{"-master", "127.0.0.1:1", "create", "-image", "nginx:alpine", "-cpu", "0"}},
	}
	for _, tc := range failCases {
		t.Run("fail-fast/"+tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			start := time.Now()
			err := run(tc.args, &stdout, &stderr)
			if time.Since(start) >= 500*time.Millisecond {
				t.Fatalf("expected fail-fast <500ms, took %v (err=%v)", time.Since(start), err)
			}
			if err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
			if strings.Contains(err.Error(), "dial master") {
				t.Fatalf("unexpected dial attempt before local validation: %v", err)
			}
		})
	}
}

func int64Ptr(v int64) *int64 { return &v }
func int32Ptr(v int32) *int32 { return &v }

// TestParseTaintExprsAndValidation 验证污点增删表达式解析与同命令冲突拦截。
func TestParseTaintExprsAndValidation(t *testing.T) {
	upserts, removes, err := parseTaintExprs([]string{
		"env=prod:NoSchedule",
		"gpu:PreferNoSchedule",
		"maintenance:NoExecute",
		"team=:NoSchedule",
		"old-",
		"env:NoExecute-",
	})
	if err != nil {
		t.Fatalf("parseTaintExprs valid mixed failed: %v", err)
	}
	wantUpserts := []domain.Taint{
		{Key: "env", Value: "prod", Effect: domain.TaintEffectNoSchedule},
		{Key: "gpu", Value: "", Effect: domain.TaintEffectPreferNoSchedule},
		{Key: "maintenance", Value: "", Effect: domain.TaintEffectNoExecute},
		{Key: "team", Value: "", Effect: domain.TaintEffectNoSchedule},
	}
	wantRemoves := []domain.Taint{
		{Key: "old", Effect: ""},
		{Key: "env", Effect: domain.TaintEffectNoExecute},
	}
	if !reflect.DeepEqual(upserts, wantUpserts) {
		t.Fatalf("upserts = %+v, want %+v", upserts, wantUpserts)
	}
	if !reflect.DeepEqual(removes, wantRemoves) {
		t.Fatalf("removes = %+v, want %+v", removes, wantRemoves)
	}

	invalidCases := []struct {
		name  string
		exprs []string
	}{
		{"empty slice", nil},
		{"blank expr", []string{"   "}},
		{"missing effect", []string{"env=prod"}},
		{"invalid effect", []string{"env=prod:BlockAll"}},
		{"empty key upsert", []string{"=prod:NoSchedule"}},
		{"empty key colon upsert", []string{":NoSchedule"}},
		{"empty key remove", []string{"-"}},
		{"empty effect remove", []string{"env:-"}},
		{"invalid effect remove", []string{"env:Unknown-"}},
		{"value in remove", []string{"env=prod:NoSchedule-"}},
		{"value in bare remove", []string{"env=prod-"}},
		{"colon in key", []string{"a:b:NoSchedule"}},
		{"conflict exact upsert and remove", []string{"env=prod:NoSchedule", "env:NoSchedule-"}},
		{"conflict upsert and remove all key", []string{"env=prod:NoSchedule", "env-"}},
		{"conflict remove all key then upsert", []string{"env-", "env:PreferNoSchedule"}},
		{"duplicate upsert same key effect", []string{"env=prod:NoSchedule", "env=dev:NoSchedule"}},
		{"duplicate identical upsert", []string{"env=prod:NoSchedule", "env=prod:NoSchedule"}},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			u, r, gotErr := parseTaintExprs(tc.exprs)
			if gotErr == nil {
				t.Fatalf("expected error for %v, got upserts=%+v removes=%+v", tc.exprs, u, r)
			}
		})
	}
}

// TestParseAffinityAndTolerationExprs 验证 Spec §3.5(2) 定义的全部节点亲和、容器亲和/反亲和及容忍度表达式语法。
func TestParseAffinityAndTolerationExprs(t *testing.T) {
	t.Run("node affinity valid and merge", func(t *testing.T) {
		na, err := parseNodeAffinityExprs([]string{
			"required:zone In ap-1,ap-2",
			"zone NotIn us-1",
			"zone Exists",
			"deprecated DoesNotExist",
			"preferred:80:disk In ssd,nvme",
			"preferred:25:gpu Exists",
		})
		if err != nil {
			t.Fatalf("parseNodeAffinityExprs failed: %v", err)
		}
		want := &domain.NodeAffinitySpec{
			RequiredDuringScheduling: []domain.NodeSelectorTerm{
				{
					MatchExpressions: []domain.LabelSelectorRequirement{
						{Key: "zone", Operator: domain.LabelOpIn, Values: []string{"ap-1", "ap-2"}},
						{Key: "zone", Operator: domain.LabelOpNotIn, Values: []string{"us-1"}},
						{Key: "zone", Operator: domain.LabelOpExists},
						{Key: "deprecated", Operator: domain.LabelOpDoesNotExist},
					},
				},
			},
			PreferredDuringScheduling: []domain.PreferredSchedulingTerm{
				{
					Weight: 80,
					Preference: domain.NodeSelectorTerm{
						MatchExpressions: []domain.LabelSelectorRequirement{
							{Key: "disk", Operator: domain.LabelOpIn, Values: []string{"ssd", "nvme"}},
						},
					},
				},
				{
					Weight: 25,
					Preference: domain.NodeSelectorTerm{
						MatchExpressions: []domain.LabelSelectorRequirement{
							{Key: "gpu", Operator: domain.LabelOpExists},
						},
					},
				},
			},
		}
		if !reflect.DeepEqual(na, want) {
			t.Fatalf("nodeAffinity = %+v, want %+v", na, want)
		}

		empty, err := parseNodeAffinityExprs(nil)
		if err != nil || empty != nil {
			t.Fatalf("expected (nil, nil) for empty node affinity, got (%+v, %v)", empty, err)
		}
	})

	t.Run("node affinity invalid", func(t *testing.T) {
		bad := []string{
			"",
			"zone In",
			"zone NotIn",
			"zone In ap-1,",
			"zone Exists extra",
			"zone DoesNotExist extra",
			"zone Equal ap-1",
			"preferred:0:zone Exists",
			"preferred:101:zone Exists",
			"preferred:abc:zone Exists",
			"preferred:50",
			"required:",
			"zone=1 Exists",
			"zone In ap-1, ap-2",
		}
		for _, expr := range bad {
			if got, err := parseNodeAffinityExprs([]string{expr}); err == nil {
				t.Fatalf("expected error for node-affinity %q, got %+v", expr, got)
			}
		}
	})

	t.Run("container affinity valid and invalid", func(t *testing.T) {
		rule, err := parseContainerAffinityExprs([]string{
			"node:app=web",
			"required:zone:app=web,tier=api",
			"preferred:60:rack:team=core",
		})
		if err != nil {
			t.Fatalf("parseContainerAffinityExprs failed: %v", err)
		}
		want := &domain.ContainerAffinityRule{
			RequiredDuringScheduling: []domain.ContainerAffinityTerm{
				{TopologyKey: "node", LabelSelector: domain.LabelSelector{MatchLabels: map[string]string{"app": "web"}}},
				{TopologyKey: "zone", LabelSelector: domain.LabelSelector{MatchLabels: map[string]string{"app": "web", "tier": "api"}}},
			},
			PreferredDuringScheduling: []domain.WeightedContainerAffinityTerm{
				{
					Weight: 60,
					Term:   domain.ContainerAffinityTerm{TopologyKey: "rack", LabelSelector: domain.LabelSelector{MatchLabels: map[string]string{"team": "core"}}},
				},
			},
		}
		if !reflect.DeepEqual(rule, want) {
			t.Fatalf("containerAffinity = %+v, want %+v", rule, want)
		}

		bad := []string{
			"",
			"node",
			":app=web",
			"node:",
			"node:broken",
			"node:app=web,",
			"required:app=web",
			"preferred:0:rack:team=core",
			"preferred:101:rack:team=core",
			"preferred:x:rack:team=core",
			"preferred:50:rack",
			"bad=topo:app=web",
		}
		for _, expr := range bad {
			if got, err := parseContainerAffinityExprs([]string{expr}); err == nil {
				t.Fatalf("expected error for container-affinity %q, got %+v", expr, got)
			}
		}
	})

	t.Run("toleration valid and invalid", func(t *testing.T) {
		tols, err := parseTolerationExprs([]string{
			"*:NoSchedule",
			"*::30",
			"*:NoExecute:30",
			"env=prod:NoSchedule",
			"env=prod::30",
			"env=:NoSchedule",
			"maintenance:NoExecute",
			"dedicated::15",
			"gpu:PreferNoSchedule",
			"env=canary:NoExecute:0",
		})
		if err != nil {
			t.Fatalf("parseTolerationExprs failed: %v", err)
		}
		want := []domain.Toleration{
			{Key: "", Operator: domain.TolerationOpExists, Effect: domain.TaintEffectNoSchedule},
			{Key: "", Operator: domain.TolerationOpExists, Effect: "", TolerationSeconds: int64Ptr(30)},
			{Key: "", Operator: domain.TolerationOpExists, Effect: domain.TaintEffectNoExecute, TolerationSeconds: int64Ptr(30)},
			{Key: "env", Operator: domain.TolerationOpEqual, Value: "prod", Effect: domain.TaintEffectNoSchedule},
			{Key: "env", Operator: domain.TolerationOpEqual, Value: "prod", Effect: "", TolerationSeconds: int64Ptr(30)},
			{Key: "env", Operator: domain.TolerationOpEqual, Value: "", Effect: domain.TaintEffectNoSchedule},
			{Key: "maintenance", Operator: domain.TolerationOpExists, Effect: domain.TaintEffectNoExecute},
			{Key: "dedicated", Operator: domain.TolerationOpExists, Effect: "", TolerationSeconds: int64Ptr(15)},
			{Key: "gpu", Operator: domain.TolerationOpExists, Effect: domain.TaintEffectPreferNoSchedule},
			{Key: "env", Operator: domain.TolerationOpEqual, Value: "canary", Effect: domain.TaintEffectNoExecute, TolerationSeconds: int64Ptr(0)},
		}
		if !reflect.DeepEqual(tols, want) {
			t.Fatalf("tolerations = %+v, want %+v", tols, want)
		}

		bad := []string{
			"",
			":NoSchedule",
			"=prod:NoSchedule",
			"env=prod:Unknown",
			"env=prod:NoSchedule:30",
			"env=prod:PreferNoSchedule:10",
			"env=prod:NoExecute:-1",
			"env=prod:NoExecute:abc",
			"env=prod:NoExecute:",
			"env=prod:",
			"env=prod:NoExecute:10:extra",
		}
		for _, expr := range bad {
			if got, err := parseTolerationExprs([]string{expr}); err == nil {
				t.Fatalf("expected error for toleration %q, got %+v", expr, got)
			}
		}
	})
}

// TestDeployCommandsEndToEndMockPool 验证 railctl deploy 全生命周期子命令与 railctl taint
// 在模拟 gRPC LeaderPool 上的请求契约、CAS 更新合并、Failover 幂等键及 table/json 输出格式。
func TestDeployCommandsEndToEndMockPool(t *testing.T) {
	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	existingDep := domain.DeploymentRecord{
		ID:       "dep-1",
		Name:     "web",
		Replicas: 3,
		Strategy: domain.DeploymentStrategy{
			Type: domain.StrategyRollingUpdate,
			RollingUpdate: &domain.RollingUpdateStrategy{
				MaxUnavailable: int32Ptr(1),
				MaxSurge:       int32Ptr(1),
			},
		},
		RevisionHistoryLimit: 10,
		CurrentRevision:      2,
		SpecHash:             "abcdef1234567890",
		Version:              7,
		Template: domain.ContainerSpec{
			Image:         "nginx:1.25",
			Command:       []string{"nginx", "-g", "daemon off;"},
			Resources:     domain.ResourceSpec{CPUMillis: 500, MemoryMB: 256, DiskMB: 512},
			Ports:         []domain.PortMapping{{ContainerPort: 80, HostPort: 0, Protocol: "tcp"}},
			Volumes:       []domain.VolumeMount{{Type: domain.VolumeTypeVolume, Name: "cfg", Target: "/etc/nginx"}},
			Labels:        map[string]string{"app": "web", "tier": "frontend"},
			NodeSelector:  map[string]string{"zone": "ap-1"},
			RestartPolicy: domain.RestartAlways,
			MaxRestarts:   0,
			ReadinessProbe: &domain.ProbeSpec{
				Type:   domain.ProbeHTTP,
				Port:   80,
				Path:   "/healthz",
				Period: 5 * time.Second,
			},
			Security: &domain.SecuritySpec{
				User:           "1000:1000",
				SeccompProfile: domain.SeccompDefault,
				NoNewPrivs:     func() *bool { b := true; return &b }(),
			},
			Affinity: &domain.AffinitySpec{
				NodeAffinity: &domain.NodeAffinitySpec{
					RequiredDuringScheduling: []domain.NodeSelectorTerm{
						{MatchExpressions: []domain.LabelSelectorRequirement{{Key: "zone", Operator: domain.LabelOpIn, Values: []string{"ap-1"}}}},
					},
				},
				ContainerAntiAffinity: &domain.ContainerAffinityRule{
					RequiredDuringScheduling: []domain.ContainerAffinityTerm{
						{TopologyKey: "node", LabelSelector: domain.LabelSelector{MatchLabels: map[string]string{"app": "web"}}},
					},
				},
			},
			Tolerations: []domain.Toleration{
				{Key: "env", Operator: domain.TolerationOpEqual, Value: "prod", Effect: domain.TaintEffectNoSchedule},
			},
		},
		Revisions: []domain.DeploymentRevision{
			{Revision: 1, SpecHash: "111111111111aaaa", Template: domain.ContainerSpec{Image: "nginx:1.24"}, ChangeReason: "initial create", CreatedAt: now.Add(-time.Hour)},
			{Revision: 2, SpecHash: "abcdef1234567890", Template: domain.ContainerSpec{Image: "nginx:1.25"}, ChangeReason: "upgrade 1.25", CreatedAt: now},
		},
		Status: domain.DeploymentStatus{
			ObservedRevision:    2,
			Replicas:            3,
			UpdatedReplicas:     3,
			ReadyReplicas:       3,
			AvailableReplicas:   3,
			UnavailableReplicas: 0,
		},
		CreatedAt: now.Add(-time.Hour),
		UpdatedAt: now,
	}

	var (
		mu             sync.Mutex
		callOrder      []string
		gotTaintReq    *apiv1.SetNodeTaintsReq
		gotCreateReq   *apiv1.CreateDeploymentReq
		gotUpdateReq   *apiv1.UpdateDeploymentReq
		gotScaleReq    *apiv1.ScaleDeploymentReq
		gotRollbackReq *apiv1.RollbackDeploymentReq
		gotPauseReq    *apiv1.PauseDeploymentReq
		gotResumeReq   *apiv1.ResumeDeploymentReq
		gotDeleteReq   *apiv1.DeleteDeploymentReq
	)

	node := &fakeClusterNode{
		setTaintsFn: func(_ context.Context, req *apiv1.SetNodeTaintsReq) (*apiv1.NodeResp, error) {
			mu.Lock()
			copied := *req
			gotTaintReq = &copied
			mu.Unlock()
			return &apiv1.NodeResp{
				Node: domain.NodeRecord{
					ID:           req.NodeID,
					Connectivity: domain.NodeReady,
					Taints:       req.Upsert,
				},
			}, nil
		},
		createDepFn: func(_ context.Context, req *apiv1.CreateDeploymentReq) (*apiv1.DeploymentResp, error) {
			mu.Lock()
			copied := *req
			gotCreateReq = &copied
			mu.Unlock()
			dep := existingDep
			dep.Name = req.Name
			dep.Replicas = req.Replicas
			dep.Template = req.Template
			return &apiv1.DeploymentResp{Deployment: dep}, nil
		},
		getDepFn: func(_ context.Context, req *apiv1.GetDeploymentReq) (*apiv1.DeploymentResp, error) {
			mu.Lock()
			callOrder = append(callOrder, "get:"+req.ID)
			mu.Unlock()
			return &apiv1.DeploymentResp{Deployment: domain.CloneDeploymentRecord(existingDep)}, nil
		},
		listDepsFn: func(context.Context, *apiv1.ListDeploymentsReq) (*apiv1.ListDeploymentsResp, error) {
			return &apiv1.ListDeploymentsResp{Deployments: []domain.DeploymentRecord{existingDep}}, nil
		},
		updateDepFn: func(_ context.Context, req *apiv1.UpdateDeploymentReq) (*apiv1.DeploymentResp, error) {
			mu.Lock()
			callOrder = append(callOrder, "update:"+req.ID)
			copied := *req
			gotUpdateReq = &copied
			mu.Unlock()
			updated := domain.CloneDeploymentRecord(existingDep)
			updated.Version++
			updated.CurrentRevision++
			updated.Template = req.Template
			return &apiv1.DeploymentResp{Deployment: updated}, nil
		},
		scaleDepFn: func(_ context.Context, req *apiv1.ScaleDeploymentReq) (*apiv1.DeploymentResp, error) {
			mu.Lock()
			copied := *req
			gotScaleReq = &copied
			mu.Unlock()
			dep := domain.CloneDeploymentRecord(existingDep)
			dep.Replicas = req.Replicas
			return &apiv1.DeploymentResp{Deployment: dep}, nil
		},
		rollbackDepFn: func(_ context.Context, req *apiv1.RollbackDeploymentReq) (*apiv1.DeploymentResp, error) {
			mu.Lock()
			callOrder = append(callOrder, "rollback:"+req.ID)
			copied := *req
			gotRollbackReq = &copied
			mu.Unlock()
			dep := domain.CloneDeploymentRecord(existingDep)
			dep.CurrentRevision++
			dep.Version++
			return &apiv1.DeploymentResp{Deployment: dep}, nil
		},
		pauseDepFn: func(_ context.Context, req *apiv1.PauseDeploymentReq) (*apiv1.DeploymentResp, error) {
			mu.Lock()
			copied := *req
			gotPauseReq = &copied
			mu.Unlock()
			dep := domain.CloneDeploymentRecord(existingDep)
			dep.Paused = true
			return &apiv1.DeploymentResp{Deployment: dep}, nil
		},
		resumeDepFn: func(_ context.Context, req *apiv1.ResumeDeploymentReq) (*apiv1.DeploymentResp, error) {
			mu.Lock()
			copied := *req
			gotResumeReq = &copied
			mu.Unlock()
			dep := domain.CloneDeploymentRecord(existingDep)
			dep.Paused = false
			return &apiv1.DeploymentResp{Deployment: dep}, nil
		},
		deleteDepFn: func(_ context.Context, req *apiv1.DeleteDeploymentReq) (*apiv1.DeploymentResp, error) {
			mu.Lock()
			copied := *req
			gotDeleteReq = &copied
			mu.Unlock()
			dep := domain.CloneDeploymentRecord(existingDep)
			dep.Deleting = true
			return &apiv1.DeploymentResp{Deployment: dep}, nil
		},
	}
	addr := startFakeClusterNode(t, node)

	// 1) deploy create: 校验自动 UUIDv4 幂等键、默认 RestartPolicy=""（不覆盖为 OnFailure）、全量模板字段。
	t.Run("deploy create", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		err := run([]string{
			"-master", addr, "deploy", "create",
			"-name", "web",
			"-image", "nginx:1.25",
			"-replicas", "3",
			"-max-unavailable", "0",
			"-max-surge", "2",
			"-revision-history-limit", "12",
			"-port", "8080/tcp",
			"-volume", "data:/var/data:ro",
			"-label", "app=web,tier=api",
			"-selector", "env=prod",
			"-readiness-http", ":8080/healthz",
			"-liveness-tcp", ":8080",
			"-node-affinity", "required:zone In ap-1,ap-2",
			"-node-affinity", "zone Exists",
			"-node-affinity", "preferred:80:disk In ssd",
			"-affinity", "zone:tier=cache",
			"-anti-affinity", "required:node:app=web",
			"-toleration", "env=prod:NoSchedule",
			"-toleration", "*:NoExecute:30",
		}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("deploy create failed: %v (stderr=%s)", err, stderr.String())
		}
		mu.Lock()
		req := gotCreateReq
		mu.Unlock()
		if req == nil {
			t.Fatal("missing CreateDeploymentReq")
		}
		if !uuidv4Re.MatchString(req.IdempotencyKey) {
			t.Fatalf("expected auto UUIDv4 idempotency key, got %q", req.IdempotencyKey)
		}
		if req.Name != "web" || req.Replicas != 3 || req.RevisionHistoryLimit != 12 {
			t.Fatalf("unexpected create header: %+v", req)
		}
		if req.Strategy.Type != domain.StrategyRollingUpdate || req.Strategy.RollingUpdate == nil ||
			*req.Strategy.RollingUpdate.MaxUnavailable != 0 || *req.Strategy.RollingUpdate.MaxSurge != 2 {
			t.Fatalf("unexpected strategy: %+v", req.Strategy)
		}
		if req.Template.RestartPolicy != "" || req.Template.MaxRestarts != 0 {
			t.Fatalf("expected deploy create default restart='' max=0 so server fills Always, got %q/%d", req.Template.RestartPolicy, req.Template.MaxRestarts)
		}
		if len(req.Template.Ports) != 1 || len(req.Template.Volumes) != 1 ||
			req.Template.Labels["tier"] != "api" || req.Template.NodeSelector["env"] != "prod" ||
			req.Template.ReadinessProbe == nil || req.Template.LivenessProbe == nil ||
			req.Template.Affinity == nil || req.Template.Affinity.NodeAffinity == nil ||
			len(req.Template.Affinity.NodeAffinity.RequiredDuringScheduling) != 1 ||
			len(req.Template.Affinity.NodeAffinity.RequiredDuringScheduling[0].MatchExpressions) != 2 ||
			req.Template.Affinity.ContainerAffinity == nil || req.Template.Affinity.ContainerAntiAffinity == nil ||
			len(req.Template.Tolerations) != 2 {
			t.Fatalf("unexpected deploy template: %+v", req.Template)
		}
	})

	// 2) deploy update: 先 GetDeployment 再携 ExpectedVersion=dep.Version 仅覆盖 visited 字段，未传字段原样保留。
	t.Run("deploy update merges only visited flags with CAS", func(t *testing.T) {
		mu.Lock()
		callOrder = nil
		gotUpdateReq = nil
		mu.Unlock()
		var stdout, stderr bytes.Buffer
		err := run([]string{
			"-master", addr, "deploy", "update", "web",
			"-image", "nginx:1.26",
			"-label", "version=1.26",
			"-max-unavailable", "0",
			"-change-reason", "bump to 1.26",
		}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("deploy update failed: %v (stderr=%s)", err, stderr.String())
		}
		mu.Lock()
		order := append([]string(nil), callOrder...)
		req := gotUpdateReq
		mu.Unlock()
		if !reflect.DeepEqual(order, []string{"get:web", "update:dep-1"}) {
			t.Fatalf("callOrder = %v, want [get:web update:dep-1]", order)
		}
		if req.ExpectedVersion != existingDep.Version {
			t.Fatalf("ExpectedVersion = %d, want %d", req.ExpectedVersion, existingDep.Version)
		}
		if req.ChangeReason != "bump to 1.26" {
			t.Fatalf("ChangeReason = %q, want bump to 1.26", req.ChangeReason)
		}
		if req.Strategy == nil || req.Strategy.RollingUpdate == nil ||
			*req.Strategy.RollingUpdate.MaxUnavailable != 0 || *req.Strategy.RollingUpdate.MaxSurge != 1 {
			t.Fatalf("expected strategy patched to 0/1 preserving surge=1, got %+v", req.Strategy)
		}
		if req.Template.Image != "nginx:1.26" {
			t.Fatalf("Image = %q, want nginx:1.26", req.Template.Image)
		}
		// 确认未传字段完整保留。
		if !reflect.DeepEqual(req.Template.Ports, existingDep.Template.Ports) ||
			!reflect.DeepEqual(req.Template.Volumes, existingDep.Template.Volumes) ||
			!reflect.DeepEqual(req.Template.Tolerations, existingDep.Template.Tolerations) ||
			!reflect.DeepEqual(req.Template.Affinity, existingDep.Template.Affinity) ||
			!reflect.DeepEqual(req.Template.ReadinessProbe, existingDep.Template.ReadinessProbe) ||
			!reflect.DeepEqual(req.Template.Security, existingDep.Template.Security) ||
			!reflect.DeepEqual(req.Template.Command, existingDep.Template.Command) ||
			req.Template.Labels["app"] != "web" || req.Template.Labels["tier"] != "frontend" || req.Template.Labels["version"] != "1.26" {
			t.Fatalf("untouched template fields were not preserved: %+v", req.Template)
		}
	})

	// 2b) deploy update 支持 -clear-affinity / -clear-tolerations。
	t.Run("deploy update clears affinity and tolerations explicitly", func(t *testing.T) {
		mu.Lock()
		gotUpdateReq = nil
		mu.Unlock()
		var stdout, stderr bytes.Buffer
		err := run([]string{"-master", addr, "deploy", "update", "dep-1", "-clear-affinity", "-clear-tolerations"}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("deploy update clear flags failed: %v", err)
		}
		mu.Lock()
		req := gotUpdateReq
		mu.Unlock()
		if req.Template.Affinity != nil || len(req.Template.Tolerations) != 0 || req.Strategy != nil {
			t.Fatalf("expected affinity/tolerations cleared and strategy nil, got aff=%+v tols=%+v strat=%+v", req.Template.Affinity, req.Template.Tolerations, req.Strategy)
		}
	})

	// 3) deploy rollback: 先 GetDeployment 再携 ExpectedVersion=dep.Version。
	t.Run("deploy rollback uses CAS", func(t *testing.T) {
		mu.Lock()
		callOrder = nil
		gotRollbackReq = nil
		mu.Unlock()
		var stdout, stderr bytes.Buffer
		err := run([]string{"-master", addr, "deploy", "rollback", "web", "-revision", "1"}, &stdout, &stderr)
		if err != nil {
			t.Fatalf("deploy rollback failed: %v (stderr=%s)", err, stderr.String())
		}
		mu.Lock()
		order := append([]string(nil), callOrder...)
		req := gotRollbackReq
		mu.Unlock()
		if !reflect.DeepEqual(order, []string{"get:web", "rollback:dep-1"}) {
			t.Fatalf("callOrder = %v, want [get:web rollback:dep-1]", order)
		}
		if req.Revision != 1 || req.ExpectedVersion != existingDep.Version {
			t.Fatalf("unexpected rollback req: %+v", req)
		}
	})

	// 4) scale / pause / resume / delete / get / list / history / taint table & json 格式化。
	t.Run("lifecycle commands and formatting", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		if err := run([]string{"-master", addr, "deploy", "scale", "web", "-replicas", "5"}, &stdout, &stderr); err != nil {
			t.Fatalf("deploy scale failed: %v", err)
		}
		if gotScaleReq == nil || gotScaleReq.ID != "web" || gotScaleReq.Replicas != 5 {
			t.Fatalf("unexpected scale req: %+v", gotScaleReq)
		}

		stdout.Reset()
		if err := run([]string{"-master", addr, "deploy", "pause", "web"}, &stdout, &stderr); err != nil {
			t.Fatalf("deploy pause failed: %v", err)
		}
		if gotPauseReq == nil || gotPauseReq.ID != "web" {
			t.Fatalf("unexpected pause req: %+v", gotPauseReq)
		}

		stdout.Reset()
		if err := run([]string{"-master", addr, "deploy", "resume", "web"}, &stdout, &stderr); err != nil {
			t.Fatalf("deploy resume failed: %v", err)
		}
		if gotResumeReq == nil || gotResumeReq.ID != "web" {
			t.Fatalf("unexpected resume req: %+v", gotResumeReq)
		}

		stdout.Reset()
		if err := run([]string{"-master", addr, "deploy", "delete", "web"}, &stdout, &stderr); err != nil {
			t.Fatalf("deploy delete failed: %v", err)
		}
		if gotDeleteReq == nil || gotDeleteReq.ID != "web" {
			t.Fatalf("unexpected delete req: %+v", gotDeleteReq)
		}

		stdout.Reset()
		if err := run([]string{"-master", addr, "deploy", "get", "web", "-output", "table"}, &stdout, &stderr); err != nil {
			t.Fatalf("deploy get table failed: %v", err)
		}
		for _, want := range []string{"ID", "NAME", "DESIRED", "UPDATED", "READY", "AVAILABLE", "UNAVAILABLE", "dep-1", "web", "RollingUpdate(1/1)", "nginx:1.25"} {
			if !strings.Contains(stdout.String(), want) {
				t.Fatalf("deploy get table missing %q:\n%s", want, stdout.String())
			}
		}

		stdout.Reset()
		if err := run([]string{"-master", addr, "deploy", "list", "-output", "table"}, &stdout, &stderr); err != nil {
			t.Fatalf("deploy list table failed: %v", err)
		}
		if !strings.Contains(stdout.String(), "dep-1") {
			t.Fatalf("deploy list table missing dep-1:\n%s", stdout.String())
		}

		stdout.Reset()
		if err := run([]string{"-master", addr, "deploy", "list", "-output", "json"}, &stdout, &stderr); err != nil {
			t.Fatalf("deploy list json failed: %v", err)
		}
		var listItems []domain.DeploymentRecord
		if err := json.Unmarshal(stdout.Bytes(), &listItems); err != nil || len(listItems) != 1 || listItems[0].ID != "dep-1" {
			t.Fatalf("deploy list json unexpected: err=%v items=%+v raw=%s", err, listItems, stdout.String())
		}

		stdout.Reset()
		if err := run([]string{"-master", addr, "deploy", "history", "web", "-output", "table"}, &stdout, &stderr); err != nil {
			t.Fatalf("deploy history table failed: %v", err)
		}
		for _, want := range []string{"REVISION", "SPEC_HASH", "IMAGE", "CHANGE_REASON", "initial create", "upgrade 1.25", "nginx:1.24", "nginx:1.25"} {
			if !strings.Contains(stdout.String(), want) {
				t.Fatalf("deploy history table missing %q:\n%s", want, stdout.String())
			}
		}

		stdout.Reset()
		if err := run([]string{"-master", addr, "deploy", "history", "web", "-output", "json"}, &stdout, &stderr); err != nil {
			t.Fatalf("deploy history json failed: %v", err)
		}
		var revs []domain.DeploymentRevision
		if err := json.Unmarshal(stdout.Bytes(), &revs); err != nil || len(revs) != 2 {
			t.Fatalf("deploy history json unexpected: err=%v revs=%+v", err, revs)
		}

		stdout.Reset()
		if err := run([]string{"-master", addr, "taint", "node-1", "env=prod:NoSchedule", "old-", "-output", "table"}, &stdout, &stderr); err != nil {
			t.Fatalf("taint table failed: %v (stderr=%s)", err, stderr.String())
		}
		if gotTaintReq == nil || gotTaintReq.NodeID != "node-1" || len(gotTaintReq.Upsert) != 1 || len(gotTaintReq.Remove) != 1 {
			t.Fatalf("unexpected taint req: %+v", gotTaintReq)
		}
		for _, want := range []string{"NODE_ID", "TAINTS", "node-1", "env=prod:NoSchedule"} {
			if !strings.Contains(stdout.String(), want) {
				t.Fatalf("taint table missing %q:\n%s", want, stdout.String())
			}
		}

		stdout.Reset()
		if err := run([]string{"-master", addr, "taint", "-output", "json", "node-1", "gpu:PreferNoSchedule"}, &stdout, &stderr); err != nil {
			t.Fatalf("taint json failed: %v", err)
		}
		var nodeResp domain.NodeRecord
		if err := json.Unmarshal(stdout.Bytes(), &nodeResp); err != nil || nodeResp.ID != "node-1" || len(nodeResp.Taints) != 1 {
			t.Fatalf("taint json unexpected: err=%v node=%+v raw=%s", err, nodeResp, stdout.String())
		}
	})

	// 5) fail-fast 校验：非法参数与 update -replicas 在拨号不可达地址前立即失败。
	t.Run("fail-fast without dialing", func(t *testing.T) {
		failCases := []struct {
			name    string
			args    []string
			wantSub string
		}{
			{"deploy missing subcommand", []string{"-master", "127.0.0.1:1", "deploy"}, "missing deploy subcommand"},
			{"deploy unknown subcommand", []string{"-master", "127.0.0.1:1", "deploy", "bogus"}, "unknown deploy subcommand"},
			{"deploy create missing name", []string{"-master", "127.0.0.1:1", "deploy", "create", "-image", "nginx"}, "-name is required"},
			{"deploy create missing image", []string{"-master", "127.0.0.1:1", "deploy", "create", "-name", "web"}, "-image is required"},
			{"deploy create surge and unavail zero", []string{"-master", "127.0.0.1:1", "deploy", "create", "-name", "web", "-image", "nginx", "-max-surge", "0", "-max-unavailable", "0"}, "cannot both be 0"},
			{"deploy create recreate rejects max-surge", []string{"-master", "127.0.0.1:1", "deploy", "create", "-name", "web", "-image", "nginx", "-strategy", "Recreate", "-max-surge", "1"}, "-max-surge and -max-unavailable are only valid for RollingUpdate strategy"},
			{"deploy create recreate rejects max-unavailable", []string{"-master", "127.0.0.1:1", "deploy", "create", "-name", "web", "-image", "nginx", "-strategy", "Recreate", "-max-unavailable", "1"}, "-max-surge and -max-unavailable are only valid for RollingUpdate strategy"},
			{"deploy update rejects replicas", []string{"-master", "127.0.0.1:1", "deploy", "update", "web", "-replicas", "4"}, "scale"},
			{"deploy update rejects explicit zero revision-history-limit", []string{"-master", "127.0.0.1:1", "deploy", "update", "web", "-revision-history-limit", "0"}, "invalid -revision-history-limit 0 (must be in [2, 50])"},
			{"deploy update recreate rejects max-surge", []string{"-master", "127.0.0.1:1", "deploy", "update", "web", "-strategy", "Recreate", "-max-surge", "1"}, "-max-surge and -max-unavailable are only valid for RollingUpdate strategy"},
			{"deploy update recreate rejects max-unavailable", []string{"-master", "127.0.0.1:1", "deploy", "update", "web", "-strategy", "Recreate", "-max-unavailable", "1"}, "-max-surge and -max-unavailable are only valid for RollingUpdate strategy"},
			{"deploy scale requires replicas", []string{"-master", "127.0.0.1:1", "deploy", "scale", "web"}, "-replicas"},
			{"deploy scale negative replicas", []string{"-master", "127.0.0.1:1", "deploy", "scale", "web", "-replicas", "-1"}, "replicas"},
			{"taint missing args", []string{"-master", "127.0.0.1:1", "taint", "node-1"}, "usage: railctl taint"},
			{"taint empty node id", []string{"-master", "127.0.0.1:1", "taint", "", "env=prod:NoSchedule"}, "node id must not be empty"},
			{"taint flag before empty node id", []string{"-master", "127.0.0.1:1", "taint", "-output", "table", "", "env=prod:NoSchedule"}, "node id must not be empty"},
			{"taint conflicting exprs", []string{"-master", "127.0.0.1:1", "taint", "node-1", "env=prod:NoSchedule", "env:NoSchedule-"}, "conflict"},
		}
		for _, tc := range failCases {
			t.Run(tc.name, func(t *testing.T) {
				var stdout, stderr bytes.Buffer
				start := time.Now()
				err := run(tc.args, &stdout, &stderr)
				if time.Since(start) >= 500*time.Millisecond {
					t.Fatalf("expected fail-fast <500ms, took %v (err=%v)", time.Since(start), err)
				}
				if err == nil || strings.Contains(err.Error(), "dial master") || !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(tc.wantSub)) {
					t.Fatalf("expected error containing %q without dialing, got %v", tc.wantSub, err)
				}
			})
		}
	})
}

// TestRailctlNamespaceFlagPropagation 验证 -n / -namespace 完整透传至所有容器、可观测性与 Deployment RPC，
// 并重点覆盖 exec 的 "--" 扫描器跳过命名空间参数、start/delete 两种参数顺序以及表格 NAMESPACE 列归一化渲染。
func TestRailctlNamespaceFlagPropagation(t *testing.T) {
	now := time.Date(2027, 1, 2, 15, 0, 0, 0, time.UTC)
	var (
		mu              sync.Mutex
		gotCreateNS     string
		gotGetNS        string
		gotListNS       string
		gotStopNS       string
		gotStartReqs    []apiv1.StartContainerReq
		gotDeleteReqs   []apiv1.DeleteContainerReq
		gotLogsNS       string
		gotExecInit     *apiv1.ExecInit
		gotListEventsNS string
		gotStreamEvNS   string
		gotStatsNS      string
		gotDepCreateNS  string
		gotDepGetReqs   []apiv1.GetDeploymentReq
		gotDepListNS    string
		gotDepUpdateNS  string
		gotDepScaleNS   string
		gotDepPauseNS   string
		gotDepResumeNS  string
		gotDepRollNS    string
		gotDepDeleteNS  string
	)
	baseDep := domain.DeploymentRecord{
		ID:              "dep-ns",
		Namespace:       "team-a",
		Name:            "api",
		Replicas:        2,
		Version:         3,
		CurrentRevision: 1,
		Strategy:        domain.DeploymentStrategy{Type: domain.StrategyRollingUpdate},
		Template:        domain.ContainerSpec{Image: "nginx:alpine", Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 128, DiskMB: 256}},
		Revisions:       []domain.DeploymentRevision{{Revision: 1, Template: domain.ContainerSpec{Image: "nginx:alpine"}, CreatedAt: now}},
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	var addr string
	node := &fakeClusterNode{
		createFn: func(_ context.Context, req *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error) {
			mu.Lock()
			gotCreateNS = req.Namespace
			mu.Unlock()
			return &apiv1.CreateContainerResp{Container: domain.ContainerRecord{ID: "ctr-1", Namespace: req.Namespace}}, nil
		},
		getFn: func(_ context.Context, req *apiv1.GetContainerReq) (*apiv1.ContainerResp, error) {
			mu.Lock()
			gotGetNS = req.Namespace
			mu.Unlock()
			return &apiv1.ContainerResp{Container: domain.ContainerRecord{ID: req.ID, Namespace: req.Namespace}}, nil
		},
		listFn: func(_ context.Context, req *apiv1.ListContainersReq) (*apiv1.ListContainersResp, error) {
			mu.Lock()
			gotListNS = req.Namespace
			mu.Unlock()
			return &apiv1.ListContainersResp{Containers: []domain.ContainerRecord{{ID: "ctr-1", Namespace: req.Namespace}}}, nil
		},
		stopFn: func(_ context.Context, req *apiv1.StopContainerReq) (*apiv1.ContainerResp, error) {
			mu.Lock()
			gotStopNS = req.Namespace
			mu.Unlock()
			return &apiv1.ContainerResp{Container: domain.ContainerRecord{ID: req.ID, Namespace: req.Namespace}}, nil
		},
		startFn: func(_ context.Context, req *apiv1.StartContainerReq) (*apiv1.ContainerResp, error) {
			mu.Lock()
			gotStartReqs = append(gotStartReqs, *req)
			mu.Unlock()
			return &apiv1.ContainerResp{Container: domain.ContainerRecord{ID: req.ID, Namespace: req.Namespace}}, nil
		},
		deleteFn: func(_ context.Context, req *apiv1.DeleteContainerReq) (*apiv1.ContainerResp, error) {
			mu.Lock()
			gotDeleteReqs = append(gotDeleteReqs, *req)
			mu.Unlock()
			return &apiv1.ContainerResp{Container: domain.ContainerRecord{ID: req.ID, Namespace: req.Namespace}}, nil
		},
		logsFn: func(req *apiv1.StreamLogsReq, _ apiv1.ControlPlaneService_StreamContainerLogsServer) error {
			mu.Lock()
			gotLogsNS = req.Namespace
			mu.Unlock()
			return nil
		},
		clusterFn: func(context.Context, *apiv1.ClusterStatusReq) (*apiv1.ClusterStatusResp, error) {
			return &apiv1.ClusterStatusResp{NodeID: "m1", Role: "leader", LeaderID: "m1", LeaderAddr: addr}, nil
		},
		execFn: func(stream apiv1.ControlPlaneService_ExecContainerServer) error {
			first, err := stream.Recv()
			if err != nil {
				return err
			}
			mu.Lock()
			copied := *first.Init
			copied.Command = append([]string(nil), first.Init.Command...)
			gotExecInit = &copied
			mu.Unlock()
			return stream.Send(&apiv1.ExecFrame{Exited: true, ExitCode: 0})
		},
		listEventsFn: func(_ context.Context, req *apiv1.ListEventsReq) (*apiv1.ListEventsResp, error) {
			mu.Lock()
			gotListEventsNS = req.Namespace
			mu.Unlock()
			return &apiv1.ListEventsResp{}, nil
		},
		streamFn: func(req *apiv1.ListEventsReq, _ apiv1.ControlPlaneService_StreamEventsServer) error {
			mu.Lock()
			gotStreamEvNS = req.Namespace
			mu.Unlock()
			return nil
		},
		statsFn: func(_ context.Context, req *apiv1.GetContainerStatsReq) (*apiv1.GetContainerStatsResp, error) {
			mu.Lock()
			gotStatsNS = req.Namespace
			mu.Unlock()
			return &apiv1.GetContainerStatsResp{}, nil
		},
		createDepFn: func(_ context.Context, req *apiv1.CreateDeploymentReq) (*apiv1.DeploymentResp, error) {
			mu.Lock()
			gotDepCreateNS = req.Namespace
			mu.Unlock()
			return &apiv1.DeploymentResp{Deployment: baseDep}, nil
		},
		getDepFn: func(_ context.Context, req *apiv1.GetDeploymentReq) (*apiv1.DeploymentResp, error) {
			mu.Lock()
			gotDepGetReqs = append(gotDepGetReqs, *req)
			mu.Unlock()
			return &apiv1.DeploymentResp{Deployment: domain.CloneDeploymentRecord(baseDep)}, nil
		},
		listDepsFn: func(_ context.Context, req *apiv1.ListDeploymentsReq) (*apiv1.ListDeploymentsResp, error) {
			mu.Lock()
			gotDepListNS = req.Namespace
			mu.Unlock()
			return &apiv1.ListDeploymentsResp{Deployments: []domain.DeploymentRecord{baseDep}}, nil
		},
		updateDepFn: func(_ context.Context, req *apiv1.UpdateDeploymentReq) (*apiv1.DeploymentResp, error) {
			mu.Lock()
			gotDepUpdateNS = req.Namespace
			mu.Unlock()
			return &apiv1.DeploymentResp{Deployment: domain.CloneDeploymentRecord(baseDep)}, nil
		},
		scaleDepFn: func(_ context.Context, req *apiv1.ScaleDeploymentReq) (*apiv1.DeploymentResp, error) {
			mu.Lock()
			gotDepScaleNS = req.Namespace
			mu.Unlock()
			return &apiv1.DeploymentResp{Deployment: domain.CloneDeploymentRecord(baseDep)}, nil
		},
		pauseDepFn: func(_ context.Context, req *apiv1.PauseDeploymentReq) (*apiv1.DeploymentResp, error) {
			mu.Lock()
			gotDepPauseNS = req.Namespace
			mu.Unlock()
			return &apiv1.DeploymentResp{Deployment: domain.CloneDeploymentRecord(baseDep)}, nil
		},
		resumeDepFn: func(_ context.Context, req *apiv1.ResumeDeploymentReq) (*apiv1.DeploymentResp, error) {
			mu.Lock()
			gotDepResumeNS = req.Namespace
			mu.Unlock()
			return &apiv1.DeploymentResp{Deployment: domain.CloneDeploymentRecord(baseDep)}, nil
		},
		rollbackDepFn: func(_ context.Context, req *apiv1.RollbackDeploymentReq) (*apiv1.DeploymentResp, error) {
			mu.Lock()
			gotDepRollNS = req.Namespace
			mu.Unlock()
			return &apiv1.DeploymentResp{Deployment: domain.CloneDeploymentRecord(baseDep)}, nil
		},
		deleteDepFn: func(_ context.Context, req *apiv1.DeleteDeploymentReq) (*apiv1.DeploymentResp, error) {
			mu.Lock()
			gotDepDeleteNS = req.Namespace
			mu.Unlock()
			return &apiv1.DeploymentResp{Deployment: domain.CloneDeploymentRecord(baseDep)}, nil
		},
	}
	addr = startFakeClusterNode(t, node)

	mustRun := func(args ...string) string {
		t.Helper()
		var stdout, stderr bytes.Buffer
		full := append([]string{"-master", addr}, args...)
		if err := run(full, &stdout, &stderr); err != nil {
			t.Fatalf("run(%v) failed: %v (stderr=%s)", args, err, stderr.String())
		}
		return stdout.String()
	}

	mustRun("create", "-n", " team-a ", "-image", "busybox")
	mustRun("get", "-namespace", "team-a", "ctr-1", "-output", "table")
	mustRun("list", "-n", "team-a")
	mustRun("stop", "ctr-1", "-n", "team-a")
	mustRun("start", "-n", "team-a", "ctr-1")
	mustRun("start", "ctr-2", "-namespace", "team-b")
	mustRun("delete", "-n", "team-a", "ctr-1")
	mustRun("delete", "ctr-2", "-namespace", "team-b")
	mustRun("logs", "-n", "team-a", "ctr-1")
	mustRun("exec", "-n", "team-a", "ctr-1", "--", "sh", "-c", "id")
	if gotExecInit == nil || gotExecInit.Namespace != "team-a" || gotExecInit.ContainerID != "ctr-1" || !reflect.DeepEqual(gotExecInit.Command, []string{"sh", "-c", "id"}) {
		t.Fatalf("exec flag-before-id mismatch: %+v", gotExecInit)
	}
	mustRun("exec", "ctr-1", "-n", "team-a", "--", "sh", "-c", "--")
	if gotExecInit == nil || gotExecInit.Namespace != "team-a" || !reflect.DeepEqual(gotExecInit.Command, []string{"sh", "-c", "--"}) {
		t.Fatalf("exec id-before-flag mismatch: %+v", gotExecInit)
	}
	mustRun("events", "-n", "team-a")
	mustRun("events", "-namespace", "team-b", "-follow")
	mustRun("top", "-n", "team-a", "-once")

	if gotCreateNS != "team-a" || gotGetNS != "team-a" || gotListNS != "team-a" || gotStopNS != "team-a" ||
		gotLogsNS != "team-a" || gotListEventsNS != "team-a" || gotStreamEvNS != "team-b" || gotStatsNS != "team-a" {
		t.Fatalf("container/obs namespace mismatch: create=%q get=%q list=%q stop=%q logs=%q events=%q stream=%q stats=%q",
			gotCreateNS, gotGetNS, gotListNS, gotStopNS, gotLogsNS, gotListEventsNS, gotStreamEvNS, gotStatsNS)
	}
	wantStarts := []apiv1.StartContainerReq{{ID: "ctr-1", Namespace: "team-a"}, {ID: "ctr-2", Namespace: "team-b"}}
	wantDeletes := []apiv1.DeleteContainerReq{{ID: "ctr-1", Namespace: "team-a"}, {ID: "ctr-2", Namespace: "team-b"}}
	if !reflect.DeepEqual(gotStartReqs, wantStarts) || !reflect.DeepEqual(gotDeleteReqs, wantDeletes) {
		t.Fatalf("start/delete reqs mismatch: starts=%+v deletes=%+v", gotStartReqs, gotDeleteReqs)
	}

	// 验证 exec 的 "--" 扫描器跳过 -n / -namespace 的值位置，避免误把 --help 当作容器命令。
	if _, err := parseExecArgs([]string{"ctr-1", "-n", "--", "--help"}); err == nil {
		t.Fatal("expected parseExecArgs to reject 'ctr-1 -n -- --help' without misparsing '--' separator")
	}

	// Deployment 全子命令命名空间透传。
	mustRun("deploy", "create", "-n", "team-a", "-name", "api", "-image", "nginx:alpine")
	mustRun("deploy", "get", "-namespace", "team-a", "api")
	mustRun("deploy", "list", "-n", "team-a")
	mustRun("deploy", "history", "-n", "team-a", "api")
	mustRun("deploy", "update", "-n", "team-a", "api", "-image", "nginx:1.26")
	mustRun("deploy", "scale", "-n", "team-a", "api", "-replicas", "4")
	mustRun("deploy", "pause", "-n", "team-a", "api")
	mustRun("deploy", "resume", "-n", "team-a", "api")
	mustRun("deploy", "rollback", "-n", "team-a", "api", "-revision", "1")
	mustRun("deploy", "delete", "-n", "team-a", "api")

	if gotDepCreateNS != "team-a" || gotDepListNS != "team-a" || gotDepUpdateNS != "team-a" ||
		gotDepScaleNS != "team-a" || gotDepPauseNS != "team-a" || gotDepResumeNS != "team-a" ||
		gotDepRollNS != "team-a" || gotDepDeleteNS != "team-a" {
		t.Fatalf("deploy namespace mismatch: create=%q list=%q update=%q scale=%q pause=%q resume=%q rollback=%q delete=%q",
			gotDepCreateNS, gotDepListNS, gotDepUpdateNS, gotDepScaleNS, gotDepPauseNS, gotDepResumeNS, gotDepRollNS, gotDepDeleteNS)
	}
	if len(gotDepGetReqs) != 4 {
		t.Fatalf("expected 4 GetDeployment calls (get/history/update/rollback), got %d: %+v", len(gotDepGetReqs), gotDepGetReqs)
	}
	for i, r := range gotDepGetReqs {
		if r.Namespace != "team-a" {
			t.Fatalf("GetDeployment[%d].Namespace = %q, want team-a", i, r.Namespace)
		}
	}

	// 验证表格渲染均输出 NAMESPACE 列且空值归一化为 default。
	var ctrTbl, depTbl bytes.Buffer
	if err := renderContainersTable(&ctrTbl, []domain.ContainerRecord{
		{ID: "ctr-empty"},
		{ID: "ctr-a", Namespace: "team-a"},
	}); err != nil {
		t.Fatalf("renderContainersTable: %v", err)
	}
	for _, want := range []string{"NAMESPACE", "default", "team-a", "ctr-empty", "ctr-a"} {
		if !strings.Contains(ctrTbl.String(), want) {
			t.Fatalf("containers table missing %q:\n%s", want, ctrTbl.String())
		}
	}
	if err := renderDeploymentsTable(&depTbl, []domain.DeploymentRecord{
		{ID: "dep-empty", Name: "d0"},
		baseDep,
	}); err != nil {
		t.Fatalf("renderDeploymentsTable: %v", err)
	}
	for _, want := range []string{"NAMESPACE", "default", "team-a", "dep-empty", "dep-ns"} {
		if !strings.Contains(depTbl.String(), want) {
			t.Fatalf("deployments table missing %q:\n%s", want, depTbl.String())
		}
	}

	// 验证 printUsage 包含 ns/role/rolebinding 与 Phase 11 工作负载子命令及 -n/-namespace。
	var usageBuf bytes.Buffer
	printUsage(&usageBuf)
	for _, want := range []string{"ns", "role", "rolebinding", "hpa", "ds", "job", "cronjob", "sts", "-n", "-namespace"} {
		if !strings.Contains(usageBuf.String(), want) {
			t.Fatalf("printUsage missing %q:\n%s", want, usageBuf.String())
		}
	}
}

// TestRailctlNamespaceCommands 验证 railctl ns 全子命令、HardQuota 仅在 visited 时分配、
// update-quota 合并现有配额并保留标签的 CAS 语义、-clear-quota 冲突拦截与 table/json 输出。
func TestRailctlNamespaceCommands(t *testing.T) {
	now := time.Date(2027, 1, 2, 16, 0, 0, 0, time.UTC)
	existing := domain.NamespaceRecord{
		Name:   "team-a",
		Labels: map[string]string{"owner": "platform", "env": "staging"},
		HardQuota: &domain.ResourceQuotaSpec{
			CPUMillis:      4000,
			MemoryMB:       8192,
			DiskMB:         20480,
			MaxContainers:  10,
			MaxDeployments: 4,
		},
		Version:   5,
		CreatedAt: now,
		UpdatedAt: now,
	}
	var (
		mu            sync.Mutex
		gotCreateReqs []apiv1.CreateNamespaceReq
		gotUpdateReqs []apiv1.UpdateNamespaceQuotaReq
		gotDeleteName string
		callOrder     []string
	)
	node := &fakeClusterNode{
		createNSFn: func(_ context.Context, req *apiv1.CreateNamespaceReq) (*apiv1.NamespaceResp, error) {
			mu.Lock()
			gotCreateReqs = append(gotCreateReqs, *req)
			mu.Unlock()
			return &apiv1.NamespaceResp{Namespace: domain.NamespaceRecord{Name: req.Name, Labels: req.Labels, HardQuota: req.HardQuota, Version: 1}}, nil
		},
		getNSFn: func(_ context.Context, req *apiv1.GetNamespaceReq) (*apiv1.NamespaceResp, error) {
			mu.Lock()
			callOrder = append(callOrder, "get:"+req.Name)
			mu.Unlock()
			return &apiv1.NamespaceResp{Namespace: domain.CloneNamespaceRecord(existing)}, nil
		},
		listNSFn: func(context.Context, *apiv1.ListNamespacesReq) (*apiv1.ListNamespacesResp, error) {
			return &apiv1.ListNamespacesResp{Namespaces: []domain.NamespaceRecord{domain.CloneNamespaceRecord(existing)}}, nil
		},
		updateNSQuotaFn: func(_ context.Context, req *apiv1.UpdateNamespaceQuotaReq) (*apiv1.NamespaceResp, error) {
			mu.Lock()
			callOrder = append(callOrder, "update:"+req.Name)
			gotUpdateReqs = append(gotUpdateReqs, *req)
			mu.Unlock()
			out := domain.CloneNamespaceRecord(existing)
			out.Labels = req.Labels
			out.HardQuota = req.HardQuota
			out.Version++
			return &apiv1.NamespaceResp{Namespace: out}, nil
		},
		deleteNSFn: func(_ context.Context, req *apiv1.DeleteNamespaceReq) (*apiv1.NamespaceResp, error) {
			mu.Lock()
			gotDeleteName = req.Name
			mu.Unlock()
			out := domain.CloneNamespaceRecord(existing)
			out.Deleting = true
			return &apiv1.NamespaceResp{Namespace: out}, nil
		},
	}
	addr := startFakeClusterNode(t, node)

	// 1) create 无配额参数时 HardQuota 必须保持 nil，且自动生成 UUIDv4 幂等键。
	var stdout, stderr bytes.Buffer
	if err := run([]string{"-master", addr, "ns", "create", "team-empty", "-label", "tier=dev"}, &stdout, &stderr); err != nil {
		t.Fatalf("ns create without quota failed: %v (stderr=%s)", err, stderr.String())
	}
	if len(gotCreateReqs) != 1 || gotCreateReqs[0].HardQuota != nil || !uuidv4Re.MatchString(gotCreateReqs[0].IdempotencyKey) || gotCreateReqs[0].Labels["tier"] != "dev" {
		t.Fatalf("unexpected ns create req without quota: %+v", gotCreateReqs)
	}

	// 2) create 带配额与显式幂等键 + table 输出。
	stdout.Reset()
	if err := run([]string{"-master", addr, "ns", "create", "team-q", "-cpu-millis", "2000", "-mem-mb", "4096", "-max-containers", "5", "-idempotency-key", "ns-key-1", "-output", "table"}, &stdout, &stderr); err != nil {
		t.Fatalf("ns create with quota failed: %v (stderr=%s)", err, stderr.String())
	}
	req2 := gotCreateReqs[1]
	if req2.IdempotencyKey != "ns-key-1" || req2.HardQuota == nil || req2.HardQuota.CPUMillis != 2000 || req2.HardQuota.MemoryMB != 4096 || req2.HardQuota.MaxContainers != 5 {
		t.Fatalf("unexpected ns create req with quota: %+v", req2)
	}
	for _, want := range []string{"NAME", "team-q", "2000", "4096"} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("ns create table missing %q:\n%s", want, stdout.String())
		}
	}

	// 3) get / list table & json。
	stdout.Reset()
	if err := run([]string{"-master", addr, "ns", "get", "team-a", "-output", "table"}, &stdout, &stderr); err != nil {
		t.Fatalf("ns get table failed: %v", err)
	}
	for _, want := range []string{"team-a", "4000", "8192", "owner=platform"} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("ns get table missing %q:\n%s", want, stdout.String())
		}
	}
	stdout.Reset()
	if err := run([]string{"-master", addr, "ns", "list", "-output", "json"}, &stdout, &stderr); err != nil {
		t.Fatalf("ns list json failed: %v", err)
	}
	var nsList []domain.NamespaceRecord
	if err := json.Unmarshal(stdout.Bytes(), &nsList); err != nil || len(nsList) != 1 || nsList[0].Name != "team-a" {
		t.Fatalf("ns list json unexpected: err=%v list=%+v raw=%s", err, nsList, stdout.String())
	}

	// 4) update-quota 仅修改 -cpu-millis，应保留其他配额维度与 Labels 并自动带 ExpectedVersion=cur.Version。
	mu.Lock()
	callOrder = nil
	mu.Unlock()
	stdout.Reset()
	if err := run([]string{"-master", addr, "ns", "update-quota", "team-a", "-cpu-millis", "6000"}, &stdout, &stderr); err != nil {
		t.Fatalf("ns update-quota merge failed: %v (stderr=%s)", err, stderr.String())
	}
	if !reflect.DeepEqual(callOrder, []string{"get:team-a", "update:team-a"}) {
		t.Fatalf("update-quota callOrder = %v, want [get:team-a update:team-a]", callOrder)
	}
	u1 := gotUpdateReqs[0]
	if u1.ExpectedVersion != 5 || !reflect.DeepEqual(u1.Labels, existing.Labels) || u1.HardQuota == nil ||
		u1.HardQuota.CPUMillis != 6000 || u1.HardQuota.MemoryMB != 8192 || u1.HardQuota.DiskMB != 20480 ||
		u1.HardQuota.MaxContainers != 10 || u1.HardQuota.MaxDeployments != 4 {
		t.Fatalf("unexpected merged update-quota req: %+v quota=%+v", u1, u1.HardQuota)
	}

	// 5) update-quota -clear-quota + 显式 -expected-version。
	stdout.Reset()
	if err := run([]string{"-master", addr, "ns", "update-quota", "team-a", "-clear-quota", "-expected-version", "9"}, &stdout, &stderr); err != nil {
		t.Fatalf("ns update-quota clear failed: %v", err)
	}
	u2 := gotUpdateReqs[1]
	if u2.ExpectedVersion != 9 || u2.HardQuota != nil || !reflect.DeepEqual(u2.Labels, existing.Labels) {
		t.Fatalf("unexpected clear update-quota req: %+v", u2)
	}

	// 6) delete。
	stdout.Reset()
	if err := run([]string{"-master", addr, "ns", "delete", "team-a"}, &stdout, &stderr); err != nil {
		t.Fatalf("ns delete failed: %v", err)
	}
	if gotDeleteName != "team-a" {
		t.Fatalf("delete name = %q, want team-a", gotDeleteName)
	}

	// 7) 本地 fail-fast 校验不拨号。
	failCases := []struct {
		name    string
		args    []string
		wantSub string
	}{
		{"missing ns subcommand", []string{"-master", "127.0.0.1:1", "ns"}, "missing ns subcommand"},
		{"invalid ns name", []string{"-master", "127.0.0.1:1", "ns", "create", "Bad/Name"}, "namespace"},
		{"negative cpu quota", []string{"-master", "127.0.0.1:1", "ns", "create", "team-x", "-cpu-millis", "-1"}, "cpu-millis"},
		{"update-quota missing flags", []string{"-master", "127.0.0.1:1", "ns", "update-quota", "team-a"}, "quota"},
		{"update-quota clear conflict", []string{"-master", "127.0.0.1:1", "ns", "update-quota", "team-a", "-clear-quota", "-cpu-millis", "100"}, "clear-quota"},
		{"update-quota clear false alone", []string{"-master", "127.0.0.1:1", "ns", "update-quota", "team-a", "-clear-quota=false"}, "quota"},
	}
	for _, tc := range failCases {
		t.Run("fail-fast/"+tc.name, func(t *testing.T) {
			var out, errBuf bytes.Buffer
			start := time.Now()
			err := run(tc.args, &out, &errBuf)
			if time.Since(start) >= 500*time.Millisecond {
				t.Fatalf("expected fail-fast <500ms, took %v (err=%v)", time.Since(start), err)
			}
			if err == nil || strings.Contains(err.Error(), "dial master") || !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(tc.wantSub)) {
				t.Fatalf("expected error containing %q without dialing, got %v", tc.wantSub, err)
			}
		})
	}
}

// TestRailctlRoleAndBindingCommands 验证 role/rolebinding apply/get/list/delete、table/json 渲染、
// 主体名冒号保留以及非法 -rule / -subject / 作用域冲突在拨号前的 fail-fast 拦截。
func TestRailctlRoleAndBindingCommands(t *testing.T) {
	var (
		mu              sync.Mutex
		gotApplyRole    *apiv1.ApplyRoleReq
		gotGetRole      *apiv1.GetRoleReq
		gotListRoles    *apiv1.ListRolesReq
		gotDeleteRole   *apiv1.DeleteRoleReq
		gotApplyBinding *apiv1.ApplyRoleBindingReq
		gotGetBinding   *apiv1.GetRoleBindingReq
		gotListBindings *apiv1.ListRoleBindingsReq
		gotDelBinding   *apiv1.DeleteRoleBindingReq
	)
	node := &fakeClusterNode{
		applyRoleFn: func(_ context.Context, req *apiv1.ApplyRoleReq) (*apiv1.RoleResp, error) {
			mu.Lock()
			copied := *req
			gotApplyRole = &copied
			mu.Unlock()
			out := domain.CloneRoleRecord(req.Role)
			if out.ID == "" {
				out.ID = "role-gen"
			}
			out.Version = 2
			return &apiv1.RoleResp{Role: out}, nil
		},
		getRoleFn: func(_ context.Context, req *apiv1.GetRoleReq) (*apiv1.RoleResp, error) {
			mu.Lock()
			copied := *req
			gotGetRole = &copied
			mu.Unlock()
			return &apiv1.RoleResp{Role: domain.RoleRecord{
				ID: req.ID, Namespace: req.Namespace, IsClusterRole: req.IsClusterRole, Name: "dev", Version: 2,
				Rules: []domain.PolicyRule{{Verbs: []string{"get", "list"}, Resources: []string{"containers"}, ResourceNames: []string{"foo"}}},
			}}, nil
		},
		listRolesFn: func(_ context.Context, req *apiv1.ListRolesReq) (*apiv1.ListRolesResp, error) {
			mu.Lock()
			copied := *req
			gotListRoles = &copied
			mu.Unlock()
			return &apiv1.ListRolesResp{Roles: []domain.RoleRecord{
				{ID: "r1", Namespace: "team-a", Name: "dev", Version: 1, Rules: []domain.PolicyRule{{Verbs: []string{"get"}, Resources: []string{"containers"}}}},
				{ID: "cr1", IsClusterRole: true, Name: "admin", Version: 3, Rules: []domain.PolicyRule{{Verbs: []string{"*"}, Resources: []string{"*"}}}},
			}}, nil
		},
		deleteRoleFn: func(_ context.Context, req *apiv1.DeleteRoleReq) (*apiv1.AckResp, error) {
			mu.Lock()
			copied := *req
			gotDeleteRole = &copied
			mu.Unlock()
			return &apiv1.AckResp{Accepted: true, Message: "deleted"}, nil
		},
		applyRoleBindingFn: func(_ context.Context, req *apiv1.ApplyRoleBindingReq) (*apiv1.RoleBindingResp, error) {
			mu.Lock()
			copied := *req
			gotApplyBinding = &copied
			mu.Unlock()
			out := domain.CloneRoleBindingRecord(req.RoleBinding)
			if out.ID == "" {
				out.ID = "rb-gen"
			}
			out.Version = 4
			return &apiv1.RoleBindingResp{RoleBinding: out}, nil
		},
		getRoleBindingFn: func(_ context.Context, req *apiv1.GetRoleBindingReq) (*apiv1.RoleBindingResp, error) {
			mu.Lock()
			copied := *req
			gotGetBinding = &copied
			mu.Unlock()
			return &apiv1.RoleBindingResp{RoleBinding: domain.RoleBindingRecord{
				ID: req.ID, Namespace: req.Namespace, IsClusterBinding: req.IsClusterBinding,
				Name: "dev-bind", RoleRef: "dev", RoleIsCluster: req.IsClusterBinding,
				Subjects: []domain.SubjectRef{{Kind: domain.SubjectUser, Name: "alice"}, {Kind: domain.SubjectGroup, Name: "team:ops"}},
				Version:  4,
			}}, nil
		},
		listRoleBindingsFn: func(_ context.Context, req *apiv1.ListRoleBindingsReq) (*apiv1.ListRoleBindingsResp, error) {
			mu.Lock()
			copied := *req
			gotListBindings = &copied
			mu.Unlock()
			return &apiv1.ListRoleBindingsResp{RoleBindings: []domain.RoleBindingRecord{
				{ID: "rb1", Namespace: "team-a", Name: "dev-bind", RoleRef: "dev", Subjects: []domain.SubjectRef{{Kind: domain.SubjectUser, Name: "alice"}}, Version: 1},
				{ID: "crb1", IsClusterBinding: true, RoleIsCluster: true, Name: "admin-bind", RoleRef: "admin", Subjects: []domain.SubjectRef{{Kind: domain.SubjectOU, Name: "ops"}}, Version: 2},
			}}, nil
		},
		deleteRoleBindingFn: func(_ context.Context, req *apiv1.DeleteRoleBindingReq) (*apiv1.AckResp, error) {
			mu.Lock()
			copied := *req
			gotDelBinding = &copied
			mu.Unlock()
			return &apiv1.AckResp{Accepted: true, Message: "deleted"}, nil
		},
	}
	addr := startFakeClusterNode(t, node)

	// 1) role apply/get/list/delete。
	var stdout, stderr bytes.Buffer
	err := run([]string{
		"-master", addr, "role", "apply",
		"-name", "dev", "-id", "r-dev", "-n", "team-a", "-expected-version", "1",
		"-rule", "verbs=get,list;resources=containers;resourceNames=foo",
		"-rule", "verbs=logs;resources=containers/logs;apiGroups=v1",
		"-output", "table",
	}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("role apply failed: %v (stderr=%s)", err, stderr.String())
	}
	if gotApplyRole == nil || gotApplyRole.ExpectedVersion != 1 || gotApplyRole.Role.ID != "r-dev" ||
		gotApplyRole.Role.Namespace != "team-a" || gotApplyRole.Role.IsClusterRole || len(gotApplyRole.Role.Rules) != 2 {
		t.Fatalf("unexpected ApplyRoleReq: %+v", gotApplyRole)
	}
	for _, want := range []string{"SCOPE", "Role", "team-a", "dev", "verbs=get,list;resources=containers;resourceNames=foo"} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("role apply table missing %q:\n%s", want, stdout.String())
		}
	}

	stdout.Reset()
	if err := run([]string{"-master", addr, "role", "get", "cr-admin", "-cluster", "-output", "table"}, &stdout, &stderr); err != nil {
		t.Fatalf("role get cluster failed: %v", err)
	}
	if gotGetRole == nil || !gotGetRole.IsClusterRole || gotGetRole.Namespace != "" || gotGetRole.ID != "cr-admin" {
		t.Fatalf("unexpected GetRoleReq: %+v", gotGetRole)
	}
	if !strings.Contains(stdout.String(), "ClusterRole") {
		t.Fatalf("role get table missing ClusterRole:\n%s", stdout.String())
	}

	stdout.Reset()
	if err := run([]string{"-master", addr, "role", "list", "-n", "team-a", "-include-cluster", "-output", "table"}, &stdout, &stderr); err != nil {
		t.Fatalf("role list failed: %v", err)
	}
	if gotListRoles == nil || gotListRoles.Namespace != "team-a" || !gotListRoles.IncludeCluster {
		t.Fatalf("unexpected ListRolesReq: %+v", gotListRoles)
	}
	for _, want := range []string{"r1", "cr1", "ClusterRole", "admin"} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("role list table missing %q:\n%s", want, stdout.String())
		}
	}

	stdout.Reset()
	if err := run([]string{"-master", addr, "role", "delete", "cr-admin", "-cluster"}, &stdout, &stderr); err != nil {
		t.Fatalf("role delete failed: %v", err)
	}
	if gotDeleteRole == nil || gotDeleteRole.ID != "cr-admin" || !gotDeleteRole.IsClusterRole {
		t.Fatalf("unexpected DeleteRoleReq: %+v", gotDeleteRole)
	}

	// 2) rolebinding apply/get/list/delete（含 Subject 冒号保留与 ClusterRoleBinding）。
	stdout.Reset()
	err = run([]string{
		"-master", addr, "rolebinding", "apply",
		"-name", "admin-cb", "-cluster", "-role", "admin", "-role-cluster",
		"-subject", "User:alice", "-subject", "Group:team:ops", "-subject", "OU:platform",
		"-expected-version", "3", "-output", "table",
	}, &stdout, &stderr)
	if err != nil {
		t.Fatalf("rolebinding apply cluster failed: %v (stderr=%s)", err, stderr.String())
	}
	if gotApplyBinding == nil || gotApplyBinding.ExpectedVersion != 3 || !gotApplyBinding.RoleBinding.IsClusterBinding ||
		!gotApplyBinding.RoleBinding.RoleIsCluster || gotApplyBinding.RoleBinding.Namespace != "" ||
		len(gotApplyBinding.RoleBinding.Subjects) != 3 || gotApplyBinding.RoleBinding.Subjects[1].Name != "team:ops" {
		t.Fatalf("unexpected ApplyRoleBindingReq: %+v", gotApplyBinding)
	}
	for _, want := range []string{"ClusterRoleBinding", "ClusterRole/admin", "Group:team:ops"} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("rolebinding apply table missing %q:\n%s", want, stdout.String())
		}
	}

	stdout.Reset()
	if err := run([]string{"-master", addr, "rolebinding", "get", "rb1", "-n", "team-a", "-output", "json"}, &stdout, &stderr); err != nil {
		t.Fatalf("rolebinding get failed: %v", err)
	}
	if gotGetBinding == nil || gotGetBinding.ID != "rb1" || gotGetBinding.Namespace != "team-a" || gotGetBinding.IsClusterBinding {
		t.Fatalf("unexpected GetRoleBindingReq: %+v", gotGetBinding)
	}

	stdout.Reset()
	if err := run([]string{"-master", addr, "rolebinding", "list", "-n", "team-a", "-include-cluster", "-output", "table"}, &stdout, &stderr); err != nil {
		t.Fatalf("rolebinding list failed: %v", err)
	}
	if gotListBindings == nil || gotListBindings.Namespace != "team-a" || !gotListBindings.IncludeCluster {
		t.Fatalf("unexpected ListRoleBindingsReq: %+v", gotListBindings)
	}
	for _, want := range []string{"rb1", "crb1", "Role/dev", "ClusterRole/admin"} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("rolebinding list table missing %q:\n%s", want, stdout.String())
		}
	}

	stdout.Reset()
	if err := run([]string{"-master", addr, "rolebinding", "delete", "rb1", "-n", "team-a"}, &stdout, &stderr); err != nil {
		t.Fatalf("rolebinding delete failed: %v", err)
	}
	if gotDelBinding == nil || gotDelBinding.ID != "rb1" || gotDelBinding.Namespace != "team-a" || gotDelBinding.IsClusterBinding {
		t.Fatalf("unexpected DeleteRoleBindingReq: %+v", gotDelBinding)
	}

	// 3) 本地 fail-fast 校验不拨号。
	failCases := []struct {
		name    string
		args    []string
		wantSub string
	}{
		{"role cluster with ns", []string{"-master", "127.0.0.1:1", "role", "apply", "-name", "x", "-cluster", "-n", "team-a"}, "-cluster"},
		{"role empty verbs", []string{"-master", "127.0.0.1:1", "role", "apply", "-name", "x", "-rule", "verbs=;resources=containers"}, "verbs"},
		{"role empty resources", []string{"-master", "127.0.0.1:1", "role", "apply", "-name", "x", "-rule", "verbs=get;resources="}, "resources"},
		{"role unknown rule field", []string{"-master", "127.0.0.1:1", "role", "apply", "-name", "x", "-rule", "verbs=get;resources=containers;foo=bar"}, "unknown"},
		{"role missing rule separator", []string{"-master", "127.0.0.1:1", "role", "apply", "-name", "x", "-rule", "verbs:get"}, "="},
		{"role unknown verb enum", []string{"-master", "127.0.0.1:1", "role", "apply", "-name", "x", "-rule", "verbs=drop;resources=containers"}, "unknown verb"},
		{"role get cluster with ns", []string{"-master", "127.0.0.1:1", "role", "get", "r1", "-cluster", "-n", "team-a"}, "-cluster"},
		{"rolebinding cluster with ns", []string{"-master", "127.0.0.1:1", "rolebinding", "apply", "-name", "x", "-cluster", "-n", "team-a", "-role", "admin", "-role-cluster", "-subject", "User:alice"}, "-cluster"},
		{"rolebinding cluster missing role-cluster", []string{"-master", "127.0.0.1:1", "rolebinding", "apply", "-name", "x", "-cluster", "-role", "admin", "-subject", "User:alice"}, "role_is_cluster"},
		{"rolebinding invalid subject missing colon", []string{"-master", "127.0.0.1:1", "rolebinding", "apply", "-name", "x", "-role", "dev", "-subject", "alice"}, "kind:name"},
		{"rolebinding invalid subject kind", []string{"-master", "127.0.0.1:1", "rolebinding", "apply", "-name", "x", "-role", "dev", "-subject", "ServiceAccount:bot"}, "user, group, or ou"},
		{"rolebinding empty subject name", []string{"-master", "127.0.0.1:1", "rolebinding", "apply", "-name", "x", "-role", "dev", "-subject", "User:  "}, "must not be empty"},
		{"rolebinding missing subject", []string{"-master", "127.0.0.1:1", "rolebinding", "apply", "-name", "x", "-role", "dev"}, "subjects"},
	}
	for _, tc := range failCases {
		t.Run("fail-fast/"+tc.name, func(t *testing.T) {
			var out, errBuf bytes.Buffer
			start := time.Now()
			err := run(tc.args, &out, &errBuf)
			if time.Since(start) >= 500*time.Millisecond {
				t.Fatalf("expected fail-fast <500ms, took %v (err=%v)", time.Since(start), err)
			}
			if err == nil || strings.Contains(err.Error(), "dial master") || !strings.Contains(strings.ToLower(err.Error()), strings.ToLower(tc.wantSub)) {
				t.Fatalf("expected error containing %q without dialing, got %v", tc.wantSub, err)
			}
		})
	}
}

func TestRailctlClusterSubcommands(t *testing.T) {
	var (
		mu       sync.Mutex
		added    []apiv1.AddClusterMemberReq
		removed  []apiv1.RemoveClusterMemberReq
		statusOp int
		m2Addr   string
	)
	m1 := &fakeClusterNode{
		clusterFn: func(_ context.Context, _ *apiv1.ClusterStatusReq) (*apiv1.ClusterStatusResp, error) {
			mu.Lock()
			statusOp++
			mu.Unlock()
			return &apiv1.ClusterStatusResp{
				NodeID:   "m1",
				Role:     "follower",
				Term:     2,
				LeaderID: "m2",
			}, nil
		},
		addClusterMemberFn: func(ctx context.Context, _ *apiv1.AddClusterMemberReq) (*apiv1.ClusterStatusResp, error) {
			apiv1.AttachLeaderHint(ctx, "m2", m2Addr)
			return nil, apiv1.NewNotLeaderError("m2", m2Addr)
		},
		removeClusterMemberFn: func(ctx context.Context, _ *apiv1.RemoveClusterMemberReq) (*apiv1.ClusterStatusResp, error) {
			apiv1.AttachLeaderHint(ctx, "m2", m2Addr)
			return nil, apiv1.NewNotLeaderError("m2", m2Addr)
		},
	}
	m2 := &fakeClusterNode{
		addClusterMemberFn: func(_ context.Context, req *apiv1.AddClusterMemberReq) (*apiv1.ClusterStatusResp, error) {
			mu.Lock()
			added = append(added, *req)
			mu.Unlock()
			return &apiv1.ClusterStatusResp{
				NodeID:     "m2",
				Role:       "leader",
				Term:       2,
				LeaderID:   "m2",
				LeaderAddr: m2Addr,
				Peers: []apiv1.RaftPeerStatus{
					{ID: "m1", Address: "127.0.0.1:19091", Healthy: true},
					{ID: "m3", Address: "127.0.0.1:19093", Healthy: true},
					{ID: req.NodeID, Address: req.Address, Healthy: true},
				},
			}, nil
		},
		removeClusterMemberFn: func(_ context.Context, req *apiv1.RemoveClusterMemberReq) (*apiv1.ClusterStatusResp, error) {
			mu.Lock()
			removed = append(removed, *req)
			mu.Unlock()
			return &apiv1.ClusterStatusResp{
				NodeID:     "m2",
				Role:       "leader",
				Term:       2,
				LeaderID:   "m2",
				LeaderAddr: m2Addr,
				Peers: []apiv1.RaftPeerStatus{
					{ID: "m1", Address: "127.0.0.1:19091", Healthy: true},
					{ID: "m3", Address: "127.0.0.1:19093", Healthy: true},
				},
			}, nil
		},
	}
	m1Addr := startFakeClusterNode(t, m1)
	m2Addr = startFakeClusterNode(t, m2)
	masterList := m1Addr + "," + m2Addr

	// 1. 保持 railctl cluster 零位置参数向后兼容，且 railctl cluster status 等价。
	for _, tc := range []struct {
		name string
		args []string
	}{
		{"bare cluster table", []string{"-master", m1Addr, "cluster"}},
		{"bare cluster json", []string{"-master", m1Addr, "cluster", "-output", "json"}},
		{"status subcommand table", []string{"-master", m1Addr, "cluster", "status", "-output", "table"}},
		{"status subcommand json", []string{"-master", m1Addr, "cluster", "status", "-output", "json"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out, errBuf bytes.Buffer
			if err := run(tc.args, &out, &errBuf); err != nil {
				t.Fatalf("run(%v): %v stderr=%s", tc.args, err, errBuf.String())
			}
			if !strings.Contains(out.String(), "m1") {
				t.Fatalf("expected output containing m1, got:\n%s", out.String())
			}
		})
	}
	if statusOp != 4 {
		t.Fatalf("expected 4 status RPCs, got %d", statusOp)
	}

	// 2. add-member 经过 NotLeader 重定向至 m2，支持 table 与 json 输出。
	var out, errBuf bytes.Buffer
	if err := run([]string{"-master", masterList, "cluster", "add-member", "-id", "m4", "-addr", "127.0.0.1:19094", "-output", "table"}, &out, &errBuf); err != nil {
		t.Fatalf("cluster add-member table: %v stderr=%s", err, errBuf.String())
	}
	if !strings.Contains(out.String(), "m4") || !strings.Contains(out.String(), "PEER_ID") {
		t.Fatalf("unexpected add-member table output:\n%s", out.String())
	}

	out.Reset()
	errBuf.Reset()
	if err := run([]string{"-master", masterList, "cluster", "add-member", "-id", "m5", "-addr", "127.0.0.1:19095", "-output", "json"}, &out, &errBuf); err != nil {
		t.Fatalf("cluster add-member json: %v stderr=%s", err, errBuf.String())
	}
	var addResp apiv1.ClusterStatusResp
	if err := json.Unmarshal(out.Bytes(), &addResp); err != nil {
		t.Fatalf("decode add-member json: %v body=%s", err, out.String())
	}
	if addResp.NodeID != "m2" || len(addResp.Peers) != 3 {
		t.Fatalf("unexpected addResp: %+v", addResp)
	}

	// 3. remove-member 同时支持 -id 与位置参数（含尾部 -output）。
	out.Reset()
	errBuf.Reset()
	if err := run([]string{"-master", masterList, "cluster", "remove-member", "-id", "m4"}, &out, &errBuf); err != nil {
		t.Fatalf("cluster remove-member -id: %v stderr=%s", err, errBuf.String())
	}
	out.Reset()
	errBuf.Reset()
	if err := run([]string{"-master", masterList, "cluster", "remove-member", "m5", "-output", "json"}, &out, &errBuf); err != nil {
		t.Fatalf("cluster remove-member positional: %v stderr=%s", err, errBuf.String())
	}
	var rmResp apiv1.ClusterStatusResp
	if err := json.Unmarshal(out.Bytes(), &rmResp); err != nil {
		t.Fatalf("decode remove-member json: %v body=%s", err, out.String())
	}
	if rmResp.NodeID != "m2" || len(rmResp.Peers) != 2 {
		t.Fatalf("unexpected rmResp: %+v", rmResp)
	}

	mu.Lock()
	if len(added) != 2 || added[0].NodeID != "m4" || added[0].Address != "127.0.0.1:19094" || added[1].NodeID != "m5" {
		mu.Unlock()
		t.Fatalf("unexpected added requests: %+v", added)
	}
	if len(removed) != 2 || removed[0].NodeID != "m4" || removed[1].NodeID != "m5" {
		mu.Unlock()
		t.Fatalf("unexpected removed requests: %+v", removed)
	}
	mu.Unlock()

	// 4. 参数校验必须在拨号与读取 TLS 文件前 fail-closed。
	badTLS := []string{"-master", "127.0.0.1:1", "-tls-ca", "/no/such/ca.pem", "-tls-cert", "/no/such/c.pem", "-tls-key", "/no/such/k.pem"}
	failCases := []struct {
		name string
		args []string
	}{
		{"add-member missing id", append(append([]string{}, badTLS...), "cluster", "add-member", "-addr", "127.0.0.1:19094")},
		{"add-member missing addr", append(append([]string{}, badTLS...), "cluster", "add-member", "-id", "m4")},
		{"add-member extra positional", append(append([]string{}, badTLS...), "cluster", "add-member", "-id", "m4", "-addr", "127.0.0.1:19094", "extra")},
		{"add-member bad output", append(append([]string{}, badTLS...), "cluster", "add-member", "-id", "m4", "-addr", "127.0.0.1:19094", "-output", "yaml")},
		{"remove-member missing id", append(append([]string{}, badTLS...), "cluster", "remove-member")},
		{"remove-member conflicting id and positional", append(append([]string{}, badTLS...), "cluster", "remove-member", "-id", "m4", "m5")},
		{"remove-member extra positional", append(append([]string{}, badTLS...), "cluster", "remove-member", "m4", "m5")},
		{"remove-member bad output", append(append([]string{}, badTLS...), "cluster", "remove-member", "m4", "-output", "xml")},
		{"status extra positional", append(append([]string{}, badTLS...), "cluster", "status", "extra")},
		{"unknown cluster subcommand", append(append([]string{}, badTLS...), "cluster", "rebalance")},
	}
	for _, tc := range failCases {
		t.Run("fail-closed/"+tc.name, func(t *testing.T) {
			var o, e bytes.Buffer
			err := run(tc.args, &o, &e)
			if err == nil {
				t.Fatalf("expected error for %v, got nil", tc.args)
			}
			if strings.Contains(err.Error(), "no/such") || strings.Contains(err.Error(), "tls") {
				t.Fatalf("expected pre-dial argument error before TLS load, got %v", err)
			}
		})
	}
}
