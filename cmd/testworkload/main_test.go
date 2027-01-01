package main

import (
	"bytes"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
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
