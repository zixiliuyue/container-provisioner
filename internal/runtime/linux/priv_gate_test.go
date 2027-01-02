//go:build linux

package linux

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// fakeTestingFatalSkipper 记录 RequirePrivilegedOrSkip 的调用轨迹，
// 用于在单元测试中验证严格门禁失败语义而不中断当前测试进程。
type fakeTestingFatalSkipper struct {
	helperCalled int
	skipped      bool
	skipMsg      string
	fataled      bool
	fatalMsg     string
}

func (f *fakeTestingFatalSkipper) Helper() {
	f.helperCalled++
}

func (f *fakeTestingFatalSkipper) Skip(args ...any) {
	f.skipped = true
	f.skipMsg = fmt.Sprint(args...)
}

func (f *fakeTestingFatalSkipper) Fatalf(format string, args ...any) {
	f.fataled = true
	f.fatalMsg = fmt.Sprintf(format, args...)
}

func TestHasCapSysAdminAndParseCapEffMask(t *testing.T) {
	raw, err := os.ReadFile("/proc/self/status")
	if err != nil {
		t.Fatalf("read /proc/self/status: %v", err)
	}
	var wantSysAdmin bool
	found := false
	for _, line := range strings.Split(string(raw), "\n") {
		if !strings.HasPrefix(line, "CapEff:") {
			continue
		}
		hexVal := strings.TrimSpace(strings.TrimPrefix(line, "CapEff:"))
		mask, parseErr := strconv.ParseUint(hexVal, 16, 64)
		if parseErr != nil {
			t.Fatalf("parse CapEff %q: %v", hexVal, parseErr)
		}
		wantSysAdmin = (mask & (uint64(1) << 21)) != 0
		found = true
		break
	}
	if !found {
		t.Fatalf("CapEff line not found in /proc/self/status")
	}
	if got := HasCapSysAdmin(); got != wantSysAdmin {
		t.Fatalf("HasCapSysAdmin() = %v, want %v", got, wantSysAdmin)
	}

	cases := []struct {
		name         string
		status       string
		wantOK       bool
		wantMask     uint64
		wantSysAdmin bool
	}{
		{
			name:         "both caps",
			status:       "Name:\ttest\nCapEff:\t0000000000201000\n",
			wantOK:       true,
			wantMask:     0x201000,
			wantSysAdmin: true,
		},
		{
			name:         "only CAP_SYS_ADMIN",
			status:       "CapEff:   0000000000200000\n",
			wantOK:       true,
			wantMask:     0x200000,
			wantSysAdmin: true,
		},
		{
			name:         "only CAP_NET_ADMIN",
			status:       "CapEff:\t0000000000001000\n",
			wantOK:       true,
			wantMask:     0x1000,
			wantSysAdmin: false,
		},
		{
			name:         "zero caps",
			status:       "CapEff:\t0000000000000000\n",
			wantOK:       true,
			wantMask:     0,
			wantSysAdmin: false,
		},
		{
			name:         "missing CapEff",
			status:       "Name:\ttest\nPid:\t1\n",
			wantOK:       false,
			wantSysAdmin: false,
		},
		{
			name:         "malformed hex",
			status:       "CapEff:\tnothex\n",
			wantOK:       false,
			wantSysAdmin: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mask, ok := parseCapEffMask(tc.status)
			if ok != tc.wantOK || mask != tc.wantMask {
				t.Fatalf("parseCapEffMask() = (%#x, %v), want (%#x, %v)", mask, ok, tc.wantMask, tc.wantOK)
			}
			if got := parseCapEffHasCapSysAdmin(tc.status); got != tc.wantSysAdmin {
				t.Fatalf("parseCapEffHasCapSysAdmin() = %v, want %v", got, tc.wantSysAdmin)
			}
		})
	}
}

func TestRequirePrivilegedTestsEnabled(t *testing.T) {
	cases := []struct {
		envVal string
		want   bool
	}{
		{"", false},
		{"   ", false},
		{"0", false},
		{"false", false},
		{"FALSE", false},
		{"no", false},
		{"1", true},
		{" 1 ", true},
		{"true", true},
		{"True", true},
		{"yes", true},
		{" YES ", true},
		// 非法取值必须按 fail-closed 策略处理，防止 CI 拼写错误造成静默 SKIP 假绿灯。
		{"bad", true},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("val=%q", tc.envVal), func(t *testing.T) {
			t.Setenv(RequirePrivilegedEnv, tc.envVal)
			if got := RequirePrivilegedTestsEnabled(); got != tc.want {
				t.Fatalf("RequirePrivilegedTestsEnabled(%q) = %v, want %v", tc.envVal, got, tc.want)
			}
		})
	}
}

func TestRequirePrivilegedOrSkip(t *testing.T) {
	cases := []struct {
		name      string
		envVal    string
		hasPriv   bool
		wantSkip  bool
		wantFatal bool
		wantSub   string
	}{
		{name: "priv true unset env", envVal: "", hasPriv: true},
		{name: "priv true strict 1", envVal: "1", hasPriv: true},
		{name: "priv true strict true", envVal: "true", hasPriv: true},
		{name: "priv true invalid env fails closed", envVal: "bad", hasPriv: true, wantFatal: true, wantSub: RequirePrivilegedEnv},
		{name: "priv false unset env skips", envVal: "", hasPriv: false, wantSkip: true, wantSub: "needs caps"},
		{name: "priv false zero skips", envVal: "0", hasPriv: false, wantSkip: true, wantSub: "needs caps"},
		{name: "priv false false skips", envVal: "false", hasPriv: false, wantSkip: true, wantSub: "needs caps"},
		{name: "priv false strict 1 fatals", envVal: "1", hasPriv: false, wantFatal: true, wantSub: RequirePrivilegedEnv + "=1"},
		{name: "priv false strict true fatals", envVal: "true", hasPriv: false, wantFatal: true, wantSub: RequirePrivilegedEnv + "=1"},
		{name: "priv false strict yes fatals", envVal: " yes ", hasPriv: false, wantFatal: true, wantSub: RequirePrivilegedEnv + "=1"},
		{name: "priv false invalid env fatals", envVal: "bad", hasPriv: false, wantFatal: true, wantSub: RequirePrivilegedEnv},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(RequirePrivilegedEnv, tc.envVal)
			fake := &fakeTestingFatalSkipper{}
			RequirePrivilegedOrSkip(fake, tc.hasPriv, "needs caps")
			if fake.helperCalled == 0 {
				t.Fatalf("expected Helper() to be called")
			}
			if fake.skipped != tc.wantSkip {
				t.Fatalf("skipped = %v (msg=%q), want %v", fake.skipped, fake.skipMsg, tc.wantSkip)
			}
			if fake.fataled != tc.wantFatal {
				t.Fatalf("fataled = %v (msg=%q), want %v", fake.fataled, fake.fatalMsg, tc.wantFatal)
			}
			if tc.wantSkip && !strings.Contains(fake.skipMsg, tc.wantSub) {
				t.Fatalf("skipMsg %q missing substring %q", fake.skipMsg, tc.wantSub)
			}
			if tc.wantFatal && !strings.Contains(fake.fatalMsg, tc.wantSub) {
				t.Fatalf("fatalMsg %q missing substring %q", fake.fatalMsg, tc.wantSub)
			}
		})
	}
}

func TestResolveTestWorkloadBinary(t *testing.T) {
	writeExec := func(t *testing.T, path string, mode os.FileMode) string {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", path, err)
		}
		if err := os.WriteFile(path, []byte("#!/bin/sh\nexit 0\n"), mode); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
		return path
	}

	t.Run("explicit env valid executable", func(t *testing.T) {
		dir := t.TempDir()
		bin := writeExec(t, filepath.Join(dir, "custom-workload"), 0o755)
		t.Setenv(TestWorkloadBinEnv, bin)
		got, err := ResolveTestWorkloadBinary("", t.TempDir())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != bin {
			t.Fatalf("got %q, want %q", got, bin)
		}
	})

	t.Run("explicit env missing fails closed", func(t *testing.T) {
		repoDir := t.TempDir()
		writeExec(t, filepath.Join(repoDir, "bin", "testworkload"), 0o755)
		t.Setenv(TestWorkloadBinEnv, filepath.Join(t.TempDir(), "does-not-exist"))
		if _, err := ResolveTestWorkloadBinary(repoDir, t.TempDir()); err == nil {
			t.Fatalf("expected error for missing %s", TestWorkloadBinEnv)
		}
	})

	t.Run("explicit env non-executable fails closed", func(t *testing.T) {
		bin := writeExec(t, filepath.Join(t.TempDir(), "not-exec"), 0o644)
		t.Setenv(TestWorkloadBinEnv, bin)
		if _, err := ResolveTestWorkloadBinary("", t.TempDir()); err == nil {
			t.Fatalf("expected error for non-executable %s", TestWorkloadBinEnv)
		}
	})

	t.Run("explicit env directory fails closed", func(t *testing.T) {
		t.Setenv(TestWorkloadBinEnv, t.TempDir())
		if _, err := ResolveTestWorkloadBinary("", t.TempDir()); err == nil {
			t.Fatalf("expected error for directory %s", TestWorkloadBinEnv)
		}
	})

	t.Run("explicit env whitespace fails closed", func(t *testing.T) {
		t.Setenv(TestWorkloadBinEnv, "   ")
		if _, err := ResolveTestWorkloadBinary("", t.TempDir()); err == nil {
			t.Fatalf("expected error for blank %s", TestWorkloadBinEnv)
		}
	})

	t.Run("falls back to repo bin/testworkload", func(t *testing.T) {
		repoDir := t.TempDir()
		prebuilt := writeExec(t, filepath.Join(repoDir, "bin", "testworkload"), 0o755)
		t.Setenv(TestWorkloadBinEnv, "")
		got, err := ResolveTestWorkloadBinary(repoDir, t.TempDir())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got != prebuilt {
			t.Fatalf("got %q, want %q", got, prebuilt)
		}
	})

	t.Run("falls back to go build when repo bin/testworkload is stale", func(t *testing.T) {
		// 构造临时 Go 模块与旧版 bin/testworkload，用显式 mtime（避免 time.Sleep）模拟源码更新但未重编场景，
		// 验证未设置 RAIL_TESTWORKLOAD_BIN 且提供 fallbackDir 时跳过过期产物并重编出最新源码。
		fakeRepo := t.TempDir()
		if err := os.WriteFile(filepath.Join(fakeRepo, "go.mod"), []byte("module example.com/fakeworkload\n\ngo 1.22\n"), 0o644); err != nil {
			t.Fatalf("write fake go.mod: %v", err)
		}
		staleBin := filepath.Join(fakeRepo, "bin", "testworkload")
		if err := os.MkdirAll(filepath.Dir(staleBin), 0o755); err != nil {
			t.Fatalf("mkdir fake bin: %v", err)
		}
		if err := os.WriteFile(staleBin, []byte("#!/bin/sh\necho stale-workload\n"), 0o755); err != nil {
			t.Fatalf("write stale bin: %v", err)
		}
		mainDir := filepath.Join(fakeRepo, "cmd", "testworkload")
		if err := os.MkdirAll(mainDir, 0o755); err != nil {
			t.Fatalf("mkdir fake cmd/testworkload: %v", err)
		}
		mainSrc := filepath.Join(mainDir, "main.go")
		if err := os.WriteFile(mainSrc, []byte("package main\nimport \"fmt\"\nfunc main() { fmt.Println(\"fresh-workload\") }\n"), 0o644); err != nil {
			t.Fatalf("write fake main.go: %v", err)
		}
		staleTime := time.Now().Add(-2 * time.Minute)
		freshTime := time.Now().Add(-1 * time.Minute)
		if err := os.Chtimes(staleBin, staleTime, staleTime); err != nil {
			t.Fatalf("chtimes stale bin: %v", err)
		}
		if err := os.Chtimes(mainSrc, freshTime, freshTime); err != nil {
			t.Fatalf("chtimes fresh main.go: %v", err)
		}

		t.Setenv(TestWorkloadBinEnv, "")
		// fallbackDir 为空时仍保留离线复用语义，不因源码较新而失败。
		if gotOffline, err := ResolveTestWorkloadBinary(fakeRepo, ""); err != nil || gotOffline != staleBin {
			t.Fatalf("empty fallbackDir: got (%q, %v), want (%q, nil)", gotOffline, err, staleBin)
		}

		fallbackDir := t.TempDir()
		got, err := ResolveTestWorkloadBinary(fakeRepo, fallbackDir)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := filepath.Join(fallbackDir, "testworkload")
		if got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
		out, runErr := exec.Command(got).CombinedOutput()
		if runErr != nil {
			t.Fatalf("run rebuilt workload %q: %v (%s)", got, runErr, string(out))
		}
		if strings.TrimSpace(string(out)) != "fresh-workload" {
			t.Fatalf("rebuilt workload output = %q, want %q", strings.TrimSpace(string(out)), "fresh-workload")
		}
	})

	t.Run("falls back to go build when prebuilt missing", func(t *testing.T) {
		// 使用无 bin/testworkload 的独立临时模块，确保无论仓库根目录是否已构建产物都能真正覆盖 go build 回退分支。
		fakeRepo := t.TempDir()
		if err := os.WriteFile(filepath.Join(fakeRepo, "go.mod"), []byte("module example.com/fakeworkload\n\ngo 1.22\n"), 0o644); err != nil {
			t.Fatalf("write fake go.mod: %v", err)
		}
		mainDir := filepath.Join(fakeRepo, "cmd", "testworkload")
		if err := os.MkdirAll(mainDir, 0o755); err != nil {
			t.Fatalf("mkdir fake cmd/testworkload: %v", err)
		}
		if err := os.WriteFile(filepath.Join(mainDir, "main.go"), []byte("package main\nfunc main() {}\n"), 0o644); err != nil {
			t.Fatalf("write fake main.go: %v", err)
		}
		t.Setenv(TestWorkloadBinEnv, "")
		fallbackDir := t.TempDir()
		got, err := ResolveTestWorkloadBinary(fakeRepo, fallbackDir)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := filepath.Join(fallbackDir, "testworkload")
		if got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
		info, statErr := os.Stat(got)
		if statErr != nil || !info.Mode().IsRegular() || info.Mode()&0o111 == 0 {
			t.Fatalf("built binary %q is not an executable regular file (err=%v)", got, statErr)
		}
	})

	t.Run("falls back to go build with relative fallbackDir", func(t *testing.T) {
		fakeRepo := t.TempDir()
		if err := os.WriteFile(filepath.Join(fakeRepo, "go.mod"), []byte("module example.com/fakeworkload\n\ngo 1.22\n"), 0o644); err != nil {
			t.Fatalf("write fake go.mod: %v", err)
		}
		mainDir := filepath.Join(fakeRepo, "cmd", "testworkload")
		if err := os.MkdirAll(mainDir, 0o755); err != nil {
			t.Fatalf("mkdir fake cmd/testworkload: %v", err)
		}
		if err := os.WriteFile(filepath.Join(mainDir, "main.go"), []byte("package main\nfunc main() {}\n"), 0o644); err != nil {
			t.Fatalf("write fake main.go: %v", err)
		}
		// 切换至与 fakeRepo 不同的调用目录并传入相对 fallbackDir，确保 go build -o 基于调用方 cwd 而非 cmd.Dir(repoRoot) 解析。
		oldWD, err := os.Getwd()
		if err != nil {
			t.Fatalf("getwd: %v", err)
		}
		callerDir := t.TempDir()
		if err := os.Chdir(callerDir); err != nil {
			t.Fatalf("chdir callerDir: %v", err)
		}
		t.Cleanup(func() { _ = os.Chdir(oldWD) })
		t.Setenv(TestWorkloadBinEnv, "")
		got, err := ResolveTestWorkloadBinary(fakeRepo, "rel-out")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := filepath.Join(callerDir, "rel-out", "testworkload")
		if got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
		if _, statErr := os.Stat(want); statErr != nil {
			t.Fatalf("expected built binary at caller cwd %q: %v", want, statErr)
		}
	})
}
