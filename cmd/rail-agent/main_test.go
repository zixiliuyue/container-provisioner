package main

import (
	"fmt"
	"os"
	"strings"
	"testing"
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
