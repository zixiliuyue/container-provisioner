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
// StreamContainerLogs、StreamEvents、ExecContainer 与 GetClusterStatus 响应以验证 railctl 寻主与续传行为。
type fakeClusterNode struct {
	fakeExecControlPlane
	createFn  func(ctx context.Context, req *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error)
	logsFn    func(req *apiv1.StreamLogsReq, stream apiv1.ControlPlaneService_StreamContainerLogsServer) error
	streamFn  func(req *apiv1.ListEventsReq, stream apiv1.ControlPlaneService_StreamEventsServer) error
	execFn    func(stream apiv1.ControlPlaneService_ExecContainerServer) error
	clusterFn func(ctx context.Context, req *apiv1.ClusterStatusReq) (*apiv1.ClusterStatusResp, error)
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
