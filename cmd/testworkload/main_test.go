package main

import (
	"io"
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

	handler := newServeHandler("ctr-web", 42)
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
	want := "hostname=ctr-web pid=42\n"
	if string(body) != want {
		t.Fatalf("unexpected body: got %q want %q", string(body), want)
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
