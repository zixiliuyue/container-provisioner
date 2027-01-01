package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"os"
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
	"google.golang.org/grpc/credentials/insecure"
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
