package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestBuildInfoLine(t *testing.T) {
	line := buildInfoLine(1, "ctr-01", []string{"tmp", "bin", "etc"}, []string{"FOO=bar", "A=1"})
	want := "PID=1 HOSTNAME=ctr-01 ROOT=bin,etc,tmp ENV=A=1,FOO=bar"
	if line != want {
		t.Fatalf("unexpected info line:\n got: %q\nwant: %q", line, want)
	}
}

func TestNewServeHandler(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()

	handler := newServeHandler("ctr-web", 42, "10.88.0.2")
	handler.ServeHTTP(rec, req)

	resp := rec.Result()
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", resp.StatusCode)
	}
	want := "hostname=ctr-web pid=42 ip=10.88.0.2\n"
	if string(body) != want {
		t.Fatalf("unexpected body: got %q want %q", string(body), want)
	}
}

func TestSelectPrimaryIP(t *testing.T) {
	addrs := []net.Addr{
		&net.IPNet{IP: net.ParseIP("127.0.0.1"), Mask: net.CIDRMask(8, 32)},
		&net.IPNet{IP: net.ParseIP("::1"), Mask: net.CIDRMask(128, 128)},
		&net.IPNet{IP: net.ParseIP("fe80::1"), Mask: net.CIDRMask(64, 128)},
		&net.IPNet{IP: net.ParseIP("10.88.0.5"), Mask: net.CIDRMask(16, 32)},
	}
	if got := selectPrimaryIP(addrs); got != "10.88.0.5" {
		t.Fatalf("expected 10.88.0.5, got %q", got)
	}

	onlyLoopback := []net.Addr{
		&net.IPNet{IP: net.ParseIP("127.0.0.1"), Mask: net.CIDRMask(8, 32)},
	}
	if got := selectPrimaryIP(onlyLoopback); got != "127.0.0.1" {
		t.Fatalf("expected loopback fallback 127.0.0.1, got %q", got)
	}
	if got := selectPrimaryIP(nil); got != "127.0.0.1" {
		t.Fatalf("expected empty fallback 127.0.0.1, got %q", got)
	}
}

func TestAllocateAndTouch(t *testing.T) {
	if _, err := allocateAndTouch(0); err == nil {
		t.Fatal("expected error for zero MB allocation")
	}
	if _, err := allocateAndTouch(-5); err == nil {
		t.Fatal("expected error for negative MB allocation")
	}

	buf, err := allocateAndTouch(1)
	if err != nil {
		t.Fatalf("allocateAndTouch(1) failed: %v", err)
	}
	if len(buf) != 1024*1024 {
		t.Fatalf("expected 1 MiB slice, got %d bytes", len(buf))
	}
	if buf[0] != 1 || buf[4096] != 1 || buf[len(buf)-1] != 1 {
		t.Fatalf("expected touched pages to contain non-zero marker")
	}
	if !strings.HasPrefix(buildInfoLine(1, "h", nil, nil), "PID=1 HOSTNAME=h ROOT= ENV=") {
		t.Fatalf("empty slices should format cleanly")
	}
}

func TestRunEcho(t *testing.T) {
	t.Setenv("ECHO_TEST_KEY", "echo-value")

	var out bytes.Buffer
	code, err := runEcho(strings.NewReader("ping-exec\nlast-line"), &out, []string{"ECHO_TEST_KEY", "  "}, 5)
	if err != nil {
		t.Fatalf("runEcho failed: %v", err)
	}
	if code != 5 {
		t.Fatalf("runEcho code = %d, want 5", code)
	}
	want := "ECHO:ping-exec\nECHO:last-line\nENV:ECHO_TEST_KEY=echo-value\n"
	if out.String() != want {
		t.Fatalf("runEcho output:\n got: %q\nwant: %q", out.String(), want)
	}
}

func TestRunProbe(t *testing.T) {
	files := map[string]string{
		"/app/keep.txt":     "from-base",
		"/app/upper.txt":    "from-upper",
		"/ro-bind/base.txt": "ro-data",
	}

	ops := probeOps{
		getpid:  func() int { return 1 },
		getuid:  func() int { return 1000 },
		getgid:  func() int { return 1000 },
		geteuid: func() int { return 1000 },
		getegid: func() int { return 1000 },
		writeFile: func(path string, data []byte, _ os.FileMode) error {
			switch path {
			case "/probe-ro-test", "/ro-bind/deny.txt":
				return &os.PathError{Op: "open", Path: path, Err: syscall.EROFS}
			default:
				files[path] = string(data)
				return nil
			}
		},
		readFile: func(path string) ([]byte, error) {
			if path == "/proc/self/status" {
				return []byte("Name:\ttestworkload\nSeccomp:\t2\n"), nil
			}
			v, ok := files[path]
			if !ok {
				return nil, &os.PathError{Op: "open", Path: path, Err: syscall.ENOENT}
			}
			return []byte(v), nil
		},
		stat: func(path string) (os.FileInfo, error) {
			if _, ok := files[path]; !ok {
				return nil, &os.PathError{Op: "stat", Path: path, Err: syscall.ENOENT}
			}
			return nil, nil
		},
		unshare: func(flags int) error {
			if flags != syscall.CLONE_NEWNS {
				t.Fatalf("unexpected unshare flags: %d", flags)
			}
			return syscall.EPERM
		},
	}

	report := runProbe(probeConfig{
		roPath:       "/probe-ro-test",
		tmpPath:      "/tmp/tmpfs-probe.txt",
		roVolPath:    "/ro-bind/deny.txt",
		rwVolPath:    "/data/persist.txt",
		writeData:    "persisted-123",
		checkAbsent:  []string{"/app/removed.txt", "/app/opaque/old.txt"},
		checkPresent: []string{"/app/keep.txt", "/app/upper.txt", "/ro-bind/base.txt"},
		checkSeccomp: true,
	}, ops)

	if report.PID != 1 || report.UID != 1000 || report.GID != 1000 || report.EUID != 1000 || report.EGID != 1000 {
		t.Fatalf("unexpected identity fields: %+v", report)
	}
	if report.ROWrite == nil || report.ROWrite.OK || !report.ROWrite.IsEROFS || report.ROWrite.Errno != "EROFS" {
		t.Fatalf("expected EROFS for RO rootfs write, got %+v", report.ROWrite)
	}
	if !report.TmpWriteOK || report.TmpData == "" {
		t.Fatalf("expected writable /tmp probe, got ok=%v data=%q err=%q", report.TmpWriteOK, report.TmpData, report.TmpError)
	}
	if report.ROVolWrite == nil || report.ROVolWrite.OK || !report.ROVolWrite.IsEROFS || report.ROVolWrite.Errno != "EROFS" {
		t.Fatalf("expected EROFS for RO bind write, got %+v", report.ROVolWrite)
	}
	if report.RWVolWrite == nil || !report.RWVolWrite.OK {
		t.Fatalf("expected writable named volume, got %+v", report.RWVolWrite)
	}
	if report.RWVolRead == nil || !report.RWVolRead.Exists || report.RWVolRead.Data != "persisted-123" {
		t.Fatalf("expected persisted data readback, got %+v", report.RWVolRead)
	}
	if len(report.Absent) != 2 || report.Absent[0].Exists || report.Absent[1].Exists {
		t.Fatalf("expected absent entries to not exist, got %+v", report.Absent)
	}
	if len(report.Present) != 3 || !report.Present[0].Exists || report.Present[0].Data != "from-base" {
		t.Fatalf("expected present entries with contents, got %+v", report.Present)
	}
	if !report.UnshareEPERM || report.UnshareErrno != "EPERM" {
		t.Fatalf("expected unshare EPERM, got %+v", report)
	}
	if report.SeccompMode != 2 || report.SeccompError != "" {
		t.Fatalf("expected seccomp mode 2 without error, got mode=%d err=%q", report.SeccompMode, report.SeccompError)
	}

	raw, err := json.Marshal(report)
	if err != nil {
		t.Fatalf("marshal ProbeReport failed: %v", err)
	}
	var roundtrip ProbeReport
	if err := json.Unmarshal(raw, &roundtrip); err != nil {
		t.Fatalf("unmarshal ProbeReport failed: %v", err)
	}
	if !roundtrip.UnshareEPERM || roundtrip.UID != 1000 || roundtrip.SeccompMode != 2 {
		t.Fatalf("roundtrip mismatch: %+v", roundtrip)
	}
}

func TestParseSeccompMode(t *testing.T) {
	cases := []struct {
		name    string
		status  string
		want    int
		wantErr bool
	}{
		{name: "filter mode 2", status: "Name:\tapp\nSeccomp:\t2\nNoNewPrivs:\t1\n", want: 2},
		{name: "disabled mode 0", status: "Name:\tapp\nSeccomp:\t0\n", want: 0},
		{name: "strict mode 1", status: "Seccomp: 1\n", want: 1},
		{name: "missing field", status: "Name:\tapp\nPid:\t1\n", want: -1, wantErr: true},
		{name: "malformed value", status: "Seccomp:\tabc\n", want: -1, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseSeccompMode(tc.status)
			if tc.wantErr {
				if err == nil || got != tc.want {
					t.Fatalf("parseSeccompMode(%q) = (%d, %v), want (%d, err)", tc.status, got, err, tc.want)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("parseSeccompMode(%q) = (%d, %v), want (%d, nil)", tc.status, got, err, tc.want)
			}
		})
	}
}

func TestRunProbeSeccompDisabledAndMissingRead(t *testing.T) {
	calledUnshare := false
	ops := probeOps{
		getpid:    func() int { return 2 },
		getuid:    func() int { return 0 },
		getgid:    func() int { return 0 },
		geteuid:   func() int { return 0 },
		getegid:   func() int { return 0 },
		writeFile: func(string, []byte, os.FileMode) error { return nil },
		readFile: func(path string) ([]byte, error) {
			if path == "/proc/self/status" {
				return []byte("Name:\ttestworkload\nSeccomp:\t0\n"), nil
			}
			if path == "/tmp/ok" {
				return []byte("tmp-probe-ok"), nil
			}
			return nil, os.ErrNotExist
		},
		stat:    func(string) (os.FileInfo, error) { return nil, os.ErrNotExist },
		unshare: func(int) error { calledUnshare = true; return nil },
	}
	report := runProbe(probeConfig{
		tmpPath:      "/tmp/ok",
		rwVolPath:    "/data/missing.txt",
		checkSeccomp: false,
	}, ops)
	if calledUnshare {
		t.Fatal("unshare must not be called when checkSeccomp=false")
	}
	if report.SeccompMode != 0 || report.SeccompError != "" {
		t.Fatalf("expected seccomp mode 0, got mode=%d err=%q", report.SeccompMode, report.SeccompError)
	}
	if report.RWVolWrite != nil {
		t.Fatalf("RWVolWrite must be nil when writeData is empty, got %+v", report.RWVolWrite)
	}
	if report.RWVolRead == nil || report.RWVolRead.Exists {
		t.Fatalf("expected missing RWVolRead, got %+v", report.RWVolRead)
	}
}

func TestServeWithContextNegativeDrainDelay(t *testing.T) {
	err := serveWithContext(context.Background(), "127.0.0.1:0", -10*time.Millisecond, nil)
	if err == nil {
		t.Fatal("expected error for negative drain-delay")
	}
	if !strings.Contains(err.Error(), "drain-delay") {
		t.Fatalf("expected drain-delay error message, got %v", err)
	}
}

func TestServeWithContextDrainDelay(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	listenCh := make(chan string, 1)
	doneCh := make(chan error, 1)
	const drain = 150 * time.Millisecond
	go func() {
		doneCh <- serveWithContext(ctx, "127.0.0.1:0", drain, func(bound string) {
			listenCh <- bound
		})
	}()

	var boundAddr string
	select {
	case boundAddr = <-listenCh:
	case err := <-doneCh:
		t.Fatalf("serveWithContext exited early before listening: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for serveWithContext listener")
	}

	client := &http.Client{
		Timeout:   time.Second,
		Transport: &http.Transport{DisableKeepAlives: true},
	}
	defer client.CloseIdleConnections()
	url := fmt.Sprintf("http://%s/", boundAddr)

	checkOK := func(stage string) {
		t.Helper()
		resp, err := client.Get(url)
		if err != nil {
			t.Fatalf("%s GET %s failed: %v", stage, url, err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "pid=") {
			t.Fatalf("%s unexpected response: status=%d body=%q", stage, resp.StatusCode, strings.TrimSpace(string(body)))
		}
	}

	checkOK("before-cancel")

	// 取消上下文模拟 SIGTERM/SIGINT；在 drain 窗口内仍应持续监听并返回 200 OK，以便上游完成摘流。
	cancelAt := time.Now()
	cancel()
	checkOK("during-drain")

	select {
	case err := <-doneCh:
		if err != nil {
			t.Fatalf("serveWithContext returned error after drain: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for serveWithContext shutdown after drain")
	}
	if elapsed := time.Since(cancelAt); elapsed < drain-30*time.Millisecond {
		t.Fatalf("serveWithContext exited too early: elapsed=%s want~=%s", elapsed, drain)
	}

	if resp, err := client.Get(url); err == nil {
		_ = resp.Body.Close()
		t.Fatalf("expected connection failure after drain shutdown, got status %d", resp.StatusCode)
	}
}
