//go:build linux

package linux

import (
	"bytes"
	"errors"
	"log"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

func readTrimmedFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s failed: %v", path, err)
	}
	return strings.TrimSpace(string(data))
}

func assertNotExist(t *testing.T, path string) {
	t.Helper()
	_, err := os.Stat(path)
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected %s not to exist, got err=%v", path, err)
	}
}

func TestCgroupV2ApplyAndDestroy(t *testing.T) {
	baseRoot := t.TempDir()
	// 创建 cgroup.controllers 常规文件以模拟 cgroup v2 统一层级。
	if err := os.WriteFile(filepath.Join(baseRoot, "cgroup.controllers"), []byte("cpu memory pids\n"), 0o644); err != nil {
		t.Fatalf("create cgroup.controllers: %v", err)
	}

	mgr, err := NewCgroupManager(baseRoot, "rail")
	if err != nil {
		t.Fatalf("NewCgroupManager: %v", err)
	}
	if got := mgr.DetectVersion(); got != CgroupV2 {
		t.Fatalf("expected version %q, got %q", CgroupV2, got)
	}

	const id = "ctr-v2-01"
	limits := domain.ResourceSpec{CPUMillis: 500, MemoryMB: 128}
	if err := mgr.Apply(id, 12345, limits, 64); err != nil {
		t.Fatalf("Apply v2: %v", err)
	}

	groupDir := filepath.Join(baseRoot, "rail", id)
	if got := readTrimmedFile(t, filepath.Join(groupDir, "cpu.max")); got != "50000 100000" {
		t.Fatalf("cpu.max = %q, want %q", got, "50000 100000")
	}
	if got := readTrimmedFile(t, filepath.Join(groupDir, "memory.max")); got != "134217728" {
		t.Fatalf("memory.max = %q, want %q", got, "134217728")
	}
	if got := readTrimmedFile(t, filepath.Join(groupDir, "pids.max")); got != "64" {
		t.Fatalf("pids.max = %q, want %q", got, "64")
	}
	if got := readTrimmedFile(t, filepath.Join(groupDir, "cgroup.procs")); got != "12345" {
		t.Fatalf("cgroup.procs = %q, want %q", got, "12345")
	}

	// 模拟内核暴露的 memory.current，验证内存用量读取。
	if err := os.WriteFile(filepath.Join(groupDir, "memory.current"), []byte("4096000\n"), 0o644); err != nil {
		t.Fatalf("write memory.current: %v", err)
	}
	usage, err := mgr.ReadMemoryUsage(id)
	if err != nil {
		t.Fatalf("ReadMemoryUsage v2: %v", err)
	}
	if usage != 4096000 {
		t.Fatalf("ReadMemoryUsage = %d, want 4096000", usage)
	}

	// 首次销毁删除容器目录，但必须保留公共父级 rail/；二次调用需幂等。
	if err := mgr.Destroy(id); err != nil {
		t.Fatalf("first Destroy v2: %v", err)
	}
	assertNotExist(t, groupDir)
	if info, err := os.Stat(filepath.Join(baseRoot, "rail")); err != nil || !info.IsDir() {
		t.Fatalf("expected parent group dir rail to remain, err=%v", err)
	}
	if err := mgr.Destroy(id); err != nil {
		t.Fatalf("second Destroy v2 should be idempotent, got: %v", err)
	}
}

func TestCgroupV2SubtreeControlAndDetection(t *testing.T) {
	t.Run("writes subtree_control when files exist", func(t *testing.T) {
		baseRoot := t.TempDir()
		if err := os.WriteFile(filepath.Join(baseRoot, "cgroup.controllers"), []byte("cpu memory pids\n"), 0o644); err != nil {
			t.Fatalf("write cgroup.controllers: %v", err)
		}
		if err := os.WriteFile(filepath.Join(baseRoot, "cgroup.subtree_control"), []byte(""), 0o644); err != nil {
			t.Fatalf("write root subtree_control: %v", err)
		}
		parentDir := filepath.Join(baseRoot, "rail")
		if err := os.MkdirAll(parentDir, 0o755); err != nil {
			t.Fatalf("mkdir rail: %v", err)
		}
		if err := os.WriteFile(filepath.Join(parentDir, "cgroup.subtree_control"), []byte(""), 0o644); err != nil {
			t.Fatalf("write parent subtree_control: %v", err)
		}

		mgr, err := NewCgroupManager(baseRoot, "")
		if err != nil {
			t.Fatalf("NewCgroupManager: %v", err)
		}
		if err := mgr.Apply("ctr-sub", 0, domain.ResourceSpec{MemoryMB: 64}, 0); err != nil {
			t.Fatalf("Apply: %v", err)
		}
		if got := readTrimmedFile(t, filepath.Join(baseRoot, "cgroup.subtree_control")); got != "+cpu +memory +pids" {
			t.Fatalf("root subtree_control = %q, want %q", got, "+cpu +memory +pids")
		}
		if got := readTrimmedFile(t, filepath.Join(parentDir, "cgroup.subtree_control")); got != "+cpu +memory +pids" {
			t.Fatalf("parent subtree_control = %q, want %q", got, "+cpu +memory +pids")
		}
		// 仅设置 MemoryMB 且 pid=0 时，不应写入 cpu.max、pids.max 或 cgroup.procs。
		groupDir := filepath.Join(parentDir, "ctr-sub")
		if got := readTrimmedFile(t, filepath.Join(groupDir, "memory.max")); got != "67108864" {
			t.Fatalf("memory.max = %q, want %q", got, "67108864")
		}
		assertNotExist(t, filepath.Join(groupDir, "cpu.max"))
		assertNotExist(t, filepath.Join(groupDir, "pids.max"))
		assertNotExist(t, filepath.Join(groupDir, "cgroup.procs"))
	})

	t.Run("does not create subtree_control when absent", func(t *testing.T) {
		baseRoot := t.TempDir()
		if err := os.WriteFile(filepath.Join(baseRoot, "cgroup.controllers"), []byte("cpu memory pids\n"), 0o644); err != nil {
			t.Fatalf("write cgroup.controllers: %v", err)
		}
		mgr, err := NewCgroupManager(baseRoot, "rail")
		if err != nil {
			t.Fatalf("NewCgroupManager: %v", err)
		}
		if err := mgr.Apply("ctr-nosub", 111, domain.ResourceSpec{CPUMillis: 100}, 0); err != nil {
			t.Fatalf("Apply: %v", err)
		}
		assertNotExist(t, filepath.Join(baseRoot, "cgroup.subtree_control"))
		assertNotExist(t, filepath.Join(baseRoot, "rail", "cgroup.subtree_control"))
	})

	t.Run("directory named cgroup.controllers is not detected as v2", func(t *testing.T) {
		baseRoot := t.TempDir()
		if err := os.Mkdir(filepath.Join(baseRoot, "cgroup.controllers"), 0o755); err != nil {
			t.Fatalf("mkdir fake cgroup.controllers: %v", err)
		}
		mgr, err := NewCgroupManager(baseRoot, "rail")
		if err != nil {
			t.Fatalf("NewCgroupManager: %v", err)
		}
		if got := mgr.DetectVersion(); got != CgroupV1 {
			t.Fatalf("expected version %q, got %q", CgroupV1, got)
		}
	})
}

func TestCgroupV1ApplyWithMergedCPUAndMissingPids(t *testing.T) {
	baseRoot := t.TempDir()
	// 故意仅创建 cpu,cpuacct、cpuset 与 memory，不建 pids，用于验证 Linux 3.10 合并目录与 pids 降级。
	for _, sub := range []string{"cpuset", "cpu,cpuacct", "memory"} {
		if err := os.Mkdir(filepath.Join(baseRoot, sub), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", sub, err)
		}
	}

	var logBuf bytes.Buffer
	origOut := log.Writer()
	log.SetOutput(&logBuf)
	t.Cleanup(func() { log.SetOutput(origOut) })

	mgr, err := NewCgroupManager(baseRoot, "rail")
	if err != nil {
		t.Fatalf("NewCgroupManager: %v", err)
	}
	if got := mgr.DetectVersion(); got != CgroupV1 {
		t.Fatalf("expected version %q, got %q", CgroupV1, got)
	}

	const id = "ctr-v1-01"
	if err := mgr.Apply(id, 23456, domain.ResourceSpec{CPUMillis: 500, MemoryMB: 128}, 64); err != nil {
		t.Fatalf("Apply v1 without pids should degrade gracefully, got: %v", err)
	}

	cpuDir := filepath.Join(baseRoot, "cpu,cpuacct", "rail", id)
	memDir := filepath.Join(baseRoot, "memory", "rail", id)
	assertNotExist(t, filepath.Join(baseRoot, "cpuset", "rail", id))

	if got := readTrimmedFile(t, filepath.Join(cpuDir, "cpu.cfs_period_us")); got != "100000" {
		t.Fatalf("cpu.cfs_period_us = %q, want %q", got, "100000")
	}
	if got := readTrimmedFile(t, filepath.Join(cpuDir, "cpu.cfs_quota_us")); got != "50000" {
		t.Fatalf("cpu.cfs_quota_us = %q, want %q", got, "50000")
	}
	if got := readTrimmedFile(t, filepath.Join(cpuDir, "cgroup.procs")); got != "23456" {
		t.Fatalf("cpu cgroup.procs = %q, want %q", got, "23456")
	}
	if got := readTrimmedFile(t, filepath.Join(memDir, "memory.limit_in_bytes")); got != "134217728" {
		t.Fatalf("memory.limit_in_bytes = %q, want %q", got, "134217728")
	}
	if got := readTrimmedFile(t, filepath.Join(memDir, "cgroup.procs")); got != "23456" {
		t.Fatalf("memory cgroup.procs = %q, want %q", got, "23456")
	}
	if !strings.Contains(strings.ToLower(logBuf.String()), "pids") {
		t.Fatalf("expected warning log mentioning missing pids controller, got: %q", logBuf.String())
	}

	if err := os.WriteFile(filepath.Join(memDir, "memory.usage_in_bytes"), []byte("8192000\n"), 0o644); err != nil {
		t.Fatalf("write memory.usage_in_bytes: %v", err)
	}
	usage, err := mgr.ReadMemoryUsage(id)
	if err != nil {
		t.Fatalf("ReadMemoryUsage v1: %v", err)
	}
	if usage != 8192000 {
		t.Fatalf("ReadMemoryUsage = %d, want 8192000", usage)
	}

	if err := mgr.Destroy(id); err != nil {
		t.Fatalf("first Destroy v1: %v", err)
	}
	assertNotExist(t, cpuDir)
	assertNotExist(t, memDir)
	if err := mgr.Destroy(id); err != nil {
		t.Fatalf("second Destroy v1 should be idempotent, got: %v", err)
	}
}

func TestCgroupV1WithPidsAndSymlinkTargets(t *testing.T) {
	t.Run("centos7 layout with cpu symlink and pids controller", func(t *testing.T) {
		baseRoot := t.TempDir()
		for _, sub := range []string{"cpu,cpuacct", "memory", "pids"} {
			if err := os.Mkdir(filepath.Join(baseRoot, sub), 0o755); err != nil {
				t.Fatalf("mkdir %s: %v", sub, err)
			}
		}
		if err := os.Symlink("cpu,cpuacct", filepath.Join(baseRoot, "cpu")); err != nil {
			t.Fatalf("symlink cpu: %v", err)
		}

		mgr, err := NewCgroupManager(baseRoot, "rail")
		if err != nil {
			t.Fatalf("NewCgroupManager: %v", err)
		}
		const id = "ctr-v1-pids"
		if err := mgr.Apply(id, 34567, domain.ResourceSpec{CPUMillis: 250, MemoryMB: 64}, 32); err != nil {
			t.Fatalf("Apply v1 with pids: %v", err)
		}
		if got := readTrimmedFile(t, filepath.Join(baseRoot, "cpu,cpuacct", "rail", id, "cpu.cfs_quota_us")); got != "25000" {
			t.Fatalf("cpu.cfs_quota_us = %q, want %q", got, "25000")
		}
		if got := readTrimmedFile(t, filepath.Join(baseRoot, "pids", "rail", id, "pids.max")); got != "32" {
			t.Fatalf("pids.max = %q, want %q", got, "32")
		}
		if got := readTrimmedFile(t, filepath.Join(baseRoot, "pids", "rail", id, "cgroup.procs")); got != "34567" {
			t.Fatalf("pids cgroup.procs = %q, want %q", got, "34567")
		}
		if err := mgr.Destroy(id); err != nil {
			t.Fatalf("Destroy v1: %v", err)
		}
		assertNotExist(t, filepath.Join(baseRoot, "cpu,cpuacct", "rail", id))
		assertNotExist(t, filepath.Join(baseRoot, "memory", "rail", id))
		assertNotExist(t, filepath.Join(baseRoot, "pids", "rail", id))
	})

	t.Run("matches symlink whose target contains comma-separated controller", func(t *testing.T) {
		baseRoot := t.TempDir()
		targetDir := filepath.Join(t.TempDir(), "cpu,cpuacct")
		if err := os.Mkdir(targetDir, 0o755); err != nil {
			t.Fatalf("mkdir targetDir: %v", err)
		}
		if err := os.Symlink(targetDir, filepath.Join(baseRoot, "custom_link")); err != nil {
			t.Fatalf("symlink custom_link: %v", err)
		}
		mgr, err := NewCgroupManager(baseRoot, "rail")
		if err != nil {
			t.Fatalf("NewCgroupManager: %v", err)
		}
		if err := mgr.Apply("ctr-link", 99, domain.ResourceSpec{CPUMillis: 100}, 0); err != nil {
			t.Fatalf("Apply via symlink target: %v", err)
		}
		if got := readTrimmedFile(t, filepath.Join(targetDir, "rail", "ctr-link", "cpu.cfs_quota_us")); got != "10000" {
			t.Fatalf("cpu.cfs_quota_us = %q, want %q", got, "10000")
		}
	})

	t.Run("falls back to tasks when cgroup.procs is unavailable", func(t *testing.T) {
		baseRoot := t.TempDir()
		groupDir := filepath.Join(baseRoot, "cpu", "rail", "ctr-tasks")
		// 将 cgroup.procs 预置为目录模拟极老内核不可写，并预建 tasks 验证回退写入路径。
		if err := os.MkdirAll(filepath.Join(groupDir, "cgroup.procs"), 0o755); err != nil {
			t.Fatalf("mkdir cgroup.procs obstacle: %v", err)
		}
		if err := os.WriteFile(filepath.Join(groupDir, "tasks"), []byte(""), 0o644); err != nil {
			t.Fatalf("write tasks placeholder: %v", err)
		}
		mgr, err := NewCgroupManager(baseRoot, "rail")
		if err != nil {
			t.Fatalf("NewCgroupManager: %v", err)
		}
		if err := mgr.Apply("ctr-tasks", 4567, domain.ResourceSpec{CPUMillis: 100}, 0); err != nil {
			t.Fatalf("Apply should fall back to tasks, got: %v", err)
		}
		if got := readTrimmedFile(t, filepath.Join(groupDir, "tasks")); got != "4567" {
			t.Fatalf("tasks = %q, want %q", got, "4567")
		}
	})
}

func TestCgroupV1MissingRequiredControllersAndRollback(t *testing.T) {
	t.Run("missing cpu controller fails", func(t *testing.T) {
		baseRoot := t.TempDir()
		if err := os.Mkdir(filepath.Join(baseRoot, "memory"), 0o755); err != nil {
			t.Fatalf("mkdir memory: %v", err)
		}
		mgr, err := NewCgroupManager(baseRoot, "rail")
		if err != nil {
			t.Fatalf("NewCgroupManager: %v", err)
		}
		if err := mgr.Apply("ctr-nocpu", 123, domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64}, 0); err == nil {
			t.Fatalf("expected error when cpu controller is missing")
		}
		assertNotExist(t, filepath.Join(baseRoot, "memory", "rail", "ctr-nocpu"))
	})

	t.Run("missing memory controller fails without leaving cpu dir", func(t *testing.T) {
		baseRoot := t.TempDir()
		if err := os.Mkdir(filepath.Join(baseRoot, "cpu,cpuacct"), 0o755); err != nil {
			t.Fatalf("mkdir cpu,cpuacct: %v", err)
		}
		mgr, err := NewCgroupManager(baseRoot, "rail")
		if err != nil {
			t.Fatalf("NewCgroupManager: %v", err)
		}
		if err := mgr.Apply("ctr-nomem", 123, domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64}, 0); err == nil {
			t.Fatalf("expected error when memory controller is missing")
		}
		assertNotExist(t, filepath.Join(baseRoot, "cpu,cpuacct", "rail", "ctr-nomem"))
	})

	t.Run("write failure rolls back previously created controller dir", func(t *testing.T) {
		baseRoot := t.TempDir()
		if err := os.Mkdir(filepath.Join(baseRoot, "cpu,cpuacct"), 0o755); err != nil {
			t.Fatalf("mkdir cpu,cpuacct: %v", err)
		}
		memGroup := filepath.Join(baseRoot, "memory", "rail", "ctr-rb")
		// 将 memory.limit_in_bytes 预置为目录，确保即使以 root 运行也会在写入时触发 EISDIR 失败。
		if err := os.MkdirAll(filepath.Join(memGroup, "memory.limit_in_bytes"), 0o755); err != nil {
			t.Fatalf("mkdir obstacle: %v", err)
		}
		sentinel := filepath.Join(memGroup, "existing.marker")
		if err := os.WriteFile(sentinel, []byte("keep"), 0o644); err != nil {
			t.Fatalf("write sentinel: %v", err)
		}
		mgr, err := NewCgroupManager(baseRoot, "rail")
		if err != nil {
			t.Fatalf("NewCgroupManager: %v", err)
		}
		if err := mgr.Apply("ctr-rb", 123, domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64}, 0); err == nil {
			t.Fatalf("expected error when writing memory.limit_in_bytes fails")
		}
		assertNotExist(t, filepath.Join(baseRoot, "cpu,cpuacct", "rail", "ctr-rb"))
		// 预先存在的 memory 目录及其文件不得被回滚误删。
		if got := readTrimmedFile(t, sentinel); got != "keep" {
			t.Fatalf("pre-existing sentinel = %q, want %q", got, "keep")
		}
	})

	t.Run("v1 does not bind pid early or remove pre-existing cpu dir on later failure", func(t *testing.T) {
		baseRoot := t.TempDir()
		cpuGroup := filepath.Join(baseRoot, "cpu,cpuacct", "rail", "ctr-pre")
		memGroup := filepath.Join(baseRoot, "memory", "rail", "ctr-pre")
		pidsDir := filepath.Join(baseRoot, "pids")
		if err := os.MkdirAll(cpuGroup, 0o755); err != nil {
			t.Fatalf("mkdir cpuGroup: %v", err)
		}
		cpuSentinel := filepath.Join(cpuGroup, "preexisting.marker")
		if err := os.WriteFile(cpuSentinel, []byte("cpu-keep"), 0o644); err != nil {
			t.Fatalf("write cpuSentinel: %v", err)
		}
		if err := os.MkdirAll(pidsDir, 0o755); err != nil {
			t.Fatalf("mkdir pidsDir: %v", err)
		}
		// 预置 memory.limit_in_bytes 为目录触发第二控制器写入失败。
		if err := os.MkdirAll(filepath.Join(memGroup, "memory.limit_in_bytes"), 0o755); err != nil {
			t.Fatalf("mkdir mem obstacle: %v", err)
		}
		mgr, err := NewCgroupManager(baseRoot, "rail")
		if err != nil {
			t.Fatalf("NewCgroupManager: %v", err)
		}
		if err := mgr.Apply("ctr-pre", 123, domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64}, 16); err == nil {
			t.Fatalf("expected error when writing memory.limit_in_bytes fails")
		}
		// 两阶段写入下，memory 失败时 cpu/cgroup.procs 必须尚未创建；预先存在的 cpu 目录与文件也不得被删除。
		assertNotExist(t, filepath.Join(cpuGroup, "cgroup.procs"))
		if got := readTrimmedFile(t, cpuSentinel); got != "cpu-keep" {
			t.Fatalf("pre-existing cpu sentinel = %q, want %q", got, "cpu-keep")
		}
		assertNotExist(t, filepath.Join(pidsDir, "rail", "ctr-pre"))
	})

	t.Run("v1 preserves pre-existing cpu dir while rolling back newly created memory dir", func(t *testing.T) {
		baseRoot := t.TempDir()
		cpuGroup := filepath.Join(baseRoot, "cpu,cpuacct", "rail", "ctr-mix")
		if err := os.MkdirAll(cpuGroup, 0o755); err != nil {
			t.Fatalf("mkdir cpuGroup: %v", err)
		}
		cpuSentinel := filepath.Join(cpuGroup, "preexisting.marker")
		if err := os.WriteFile(cpuSentinel, []byte("cpu-keep"), 0o644); err != nil {
			t.Fatalf("write cpuSentinel: %v", err)
		}
		if err := os.Mkdir(filepath.Join(baseRoot, "memory"), 0o755); err != nil {
			t.Fatalf("mkdir memory: %v", err)
		}
		pidsGroup := filepath.Join(baseRoot, "pids", "rail", "ctr-mix")
		if err := os.MkdirAll(filepath.Join(pidsGroup, "pids.max"), 0o755); err != nil {
			t.Fatalf("mkdir pids obstacle: %v", err)
		}
		mgr, err := NewCgroupManager(baseRoot, "rail")
		if err != nil {
			t.Fatalf("NewCgroupManager: %v", err)
		}
		if err := mgr.Apply("ctr-mix", 123, domain.ResourceSpec{CPUMillis: 100, MemoryMB: 64}, 16); err == nil {
			t.Fatalf("expected error when writing pids.max fails")
		}
		// 既有 cpu 目录必须保留且未绑定 pid；本次新建的 memory 目录必须被精确回滚删除。
		if got := readTrimmedFile(t, cpuSentinel); got != "cpu-keep" {
			t.Fatalf("pre-existing cpu sentinel = %q, want %q", got, "cpu-keep")
		}
		assertNotExist(t, filepath.Join(cpuGroup, "cgroup.procs"))
		assertNotExist(t, filepath.Join(baseRoot, "memory", "rail", "ctr-mix"))
	})

	t.Run("v2 write failure preserves pre-existing group dir and files", func(t *testing.T) {
		baseRoot := t.TempDir()
		if err := os.WriteFile(filepath.Join(baseRoot, "cgroup.controllers"), []byte("cpu memory pids\n"), 0o644); err != nil {
			t.Fatalf("write cgroup.controllers: %v", err)
		}
		groupDir := filepath.Join(baseRoot, "rail", "ctr-v2-pre")
		if err := os.MkdirAll(filepath.Join(groupDir, "cpu.max"), 0o755); err != nil {
			t.Fatalf("mkdir cpu.max obstacle: %v", err)
		}
		sentinel := filepath.Join(groupDir, "preexisting.marker")
		if err := os.WriteFile(sentinel, []byte("v2-keep"), 0o644); err != nil {
			t.Fatalf("write sentinel: %v", err)
		}
		mgr, err := NewCgroupManager(baseRoot, "rail")
		if err != nil {
			t.Fatalf("NewCgroupManager: %v", err)
		}
		if err := mgr.Apply("ctr-v2-pre", 123, domain.ResourceSpec{CPUMillis: 100}, 0); err == nil {
			t.Fatalf("expected error when writing v2 cpu.max fails")
		}
		if got := readTrimmedFile(t, sentinel); got != "v2-keep" {
			t.Fatalf("pre-existing v2 sentinel = %q, want %q", got, "v2-keep")
		}
		assertNotExist(t, filepath.Join(groupDir, "cgroup.procs"))
	})
}

func TestCgroupDefaultsAndValidation(t *testing.T) {
	if _, err := NewCgroupManager("", ""); err != nil {
		t.Fatalf("expected default constructor args to succeed, got: %v", err)
	}
	for _, badPrefix := range []string{"../escape", "/abs", "a\\b", ".", "a/../b", "rail/", "a//b", "bad\x00prefix"} {
		if _, err := NewCgroupManager(t.TempDir(), badPrefix); err == nil {
			t.Fatalf("expected groupPrefix %q to be rejected", badPrefix)
		}
	}

	baseRoot := t.TempDir()
	if err := os.WriteFile(filepath.Join(baseRoot, "cgroup.controllers"), []byte("cpu memory pids\n"), 0o644); err != nil {
		t.Fatalf("write cgroup.controllers: %v", err)
	}
	mgr, err := NewCgroupManager(baseRoot, "rail")
	if err != nil {
		t.Fatalf("NewCgroupManager: %v", err)
	}

	badIDs := []string{"", "   ", ".", "..", "a/b", "a\\b", "foo..bar", "bad\x00id", " lead "}
	for _, id := range badIDs {
		if err := mgr.Apply(id, 1, domain.ResourceSpec{CPUMillis: 100}, 0); err == nil {
			t.Fatalf("Apply should reject containerID %q", id)
		}
		if err := mgr.Destroy(id); err == nil {
			t.Fatalf("Destroy should reject containerID %q", id)
		}
		if _, err := mgr.ReadMemoryUsage(id); err == nil {
			t.Fatalf("ReadMemoryUsage should reject containerID %q", id)
		}
	}

	badCases := []struct {
		name   string
		pid    int
		limits domain.ResourceSpec
		pids   int64
	}{
		{name: "negative pid", pid: -1},
		{name: "negative cpu", limits: domain.ResourceSpec{CPUMillis: -1}},
		{name: "negative memory", limits: domain.ResourceSpec{MemoryMB: -1}},
		{name: "negative disk", limits: domain.ResourceSpec{DiskMB: -1}},
		{name: "negative pidsMax", pids: -1},
		{name: "cpu overflow", limits: domain.ResourceSpec{CPUMillis: math.MaxInt64/100 + 1}},
		{name: "memory overflow", limits: domain.ResourceSpec{MemoryMB: math.MaxInt64/(1024*1024) + 1}},
	}
	for _, tc := range badCases {
		if err := mgr.Apply("valid-id", tc.pid, tc.limits, tc.pids); err == nil {
			t.Fatalf("Apply should reject %s", tc.name)
		}
	}
}

func TestCgroupReadMemoryUsageErrors(t *testing.T) {
	t.Run("v2 invalid and missing memory.current", func(t *testing.T) {
		baseRoot := t.TempDir()
		if err := os.WriteFile(filepath.Join(baseRoot, "cgroup.controllers"), []byte("memory\n"), 0o644); err != nil {
			t.Fatalf("write cgroup.controllers: %v", err)
		}
		mgr, err := NewCgroupManager(baseRoot, "rail")
		if err != nil {
			t.Fatalf("NewCgroupManager: %v", err)
		}
		if _, err := mgr.ReadMemoryUsage("missing"); err == nil {
			t.Fatalf("expected error for missing memory.current")
		}
		groupDir := filepath.Join(baseRoot, "rail", "bad")
		if err := os.MkdirAll(groupDir, 0o755); err != nil {
			t.Fatalf("mkdir groupDir: %v", err)
		}
		for _, content := range []string{"not-a-number\n", "-10\n"} {
			if err := os.WriteFile(filepath.Join(groupDir, "memory.current"), []byte(content), 0o644); err != nil {
				t.Fatalf("write memory.current: %v", err)
			}
			if _, err := mgr.ReadMemoryUsage("bad"); err == nil {
				t.Fatalf("expected error for memory.current=%q", content)
			}
		}
	})

	t.Run("v1 missing memory controller", func(t *testing.T) {
		baseRoot := t.TempDir()
		mgr, err := NewCgroupManager(baseRoot, "rail")
		if err != nil {
			t.Fatalf("NewCgroupManager: %v", err)
		}
		if _, err := mgr.ReadMemoryUsage("ctr-1"); err == nil {
			t.Fatalf("expected error when v1 memory controller is absent")
		}
	})
}

func TestCgroupReadStatsV1V2AndBoundaryStrings(t *testing.T) {
	t.Run("v2 reads cpu/memory/pids and treats max limits as 0", func(t *testing.T) {
		baseRoot := t.TempDir()
		if err := os.WriteFile(filepath.Join(baseRoot, "cgroup.controllers"), []byte("cpu memory pids\n"), 0o644); err != nil {
			t.Fatalf("write cgroup.controllers: %v", err)
		}
		const id = "ctr-stats-v2"
		groupDir := filepath.Join(baseRoot, "rail", id)
		if err := os.MkdirAll(groupDir, 0o755); err != nil {
			t.Fatalf("mkdir groupDir: %v", err)
		}
		files := map[string]string{
			"cpu.stat":       "usage_usec 250000\nuser_usec 150000\nsystem_usec 100000\n",
			"memory.current": "67108864\n",
			"memory.max":     "max\n",
			"pids.current":   "3\n",
			"pids.max":       "max\n",
			"cgroup.procs":   "",
		}
		for name, content := range files {
			if err := os.WriteFile(filepath.Join(groupDir, name), []byte(content), 0o644); err != nil {
				t.Fatalf("write %s: %v", name, err)
			}
		}

		mgr, err := NewCgroupManager(baseRoot, "rail")
		if err != nil {
			t.Fatalf("NewCgroupManager: %v", err)
		}
		got, err := mgr.ReadStats(id)
		if err != nil {
			t.Fatalf("ReadStats v2: %v", err)
		}
		want := CgroupStats{
			CPUUsageNanos:    250_000_000,
			MemoryBytes:      67108864,
			MemoryLimitBytes: 0,
			PidsCurrent:      3,
			PidsLimit:        0,
		}
		if got != want {
			t.Fatalf("ReadStats v2 = %+v, want %+v", got, want)
		}

		if err := mgr.AttachPID(id, 4321); err != nil {
			t.Fatalf("AttachPID v2: %v", err)
		}
		if pidStr := readTrimmedFile(t, filepath.Join(groupDir, "cgroup.procs")); pidStr != "4321" {
			t.Fatalf("v2 cgroup.procs = %q, want %q", pidStr, "4321")
		}
	})

	t.Run("v1 reads merged cpu,cpuacct, handles huge memory sentinel and missing pids", func(t *testing.T) {
		baseRoot := t.TempDir()
		const id = "ctr-stats-v1"
		cpuDir := filepath.Join(baseRoot, "cpu,cpuacct", "rail", id)
		memDir := filepath.Join(baseRoot, "memory", "rail", id)
		if err := os.MkdirAll(cpuDir, 0o755); err != nil {
			t.Fatalf("mkdir cpuDir: %v", err)
		}
		if err := os.MkdirAll(memDir, 0o755); err != nil {
			t.Fatalf("mkdir memDir: %v", err)
		}
		if err := os.WriteFile(filepath.Join(cpuDir, "cpuacct.usage"), []byte("500000000\n"), 0o644); err != nil {
			t.Fatalf("write cpuacct.usage: %v", err)
		}
		if err := os.WriteFile(filepath.Join(memDir, "memory.usage_in_bytes"), []byte("33554432\n"), 0o644); err != nil {
			t.Fatalf("write memory.usage_in_bytes: %v", err)
		}
		// Linux 内核未限制 memory.limit_in_bytes 时常见超大哨兵值（>= 1<<60，甚至 uint64 范围），不应溢出报错。
		if err := os.WriteFile(filepath.Join(memDir, "memory.limit_in_bytes"), []byte("9223372036854771712\n"), 0o644); err != nil {
			t.Fatalf("write memory.limit_in_bytes: %v", err)
		}

		mgr, err := NewCgroupManager(baseRoot, "rail")
		if err != nil {
			t.Fatalf("NewCgroupManager: %v", err)
		}
		got, err := mgr.ReadStats(id)
		if err != nil {
			t.Fatalf("ReadStats v1: %v", err)
		}
		want := CgroupStats{
			CPUUsageNanos:    500_000_000,
			MemoryBytes:      33554432,
			MemoryLimitBytes: 0,
			PidsCurrent:      0,
			PidsLimit:        0,
		}
		if got != want {
			t.Fatalf("ReadStats v1 = %+v, want %+v", got, want)
		}

		// 验证高于 MaxInt64 的 uint64 内存上限同样安全归一化为 0 而非 ParseInt 溢出错误。
		if err := os.WriteFile(filepath.Join(memDir, "memory.limit_in_bytes"), []byte("18446744073709551615\n"), 0o644); err != nil {
			t.Fatalf("write uint64 max memory.limit_in_bytes: %v", err)
		}
		gotUintMax, err := mgr.ReadStats(id)
		if err != nil {
			t.Fatalf("ReadStats v1 uint64 max: %v", err)
		}
		if gotUintMax.MemoryLimitBytes != 0 {
			t.Fatalf("expected uint64 max memory limit normalized to 0, got %d", gotUintMax.MemoryLimitBytes)
		}

		if err := mgr.AttachPID(id, 5678); err != nil {
			t.Fatalf("AttachPID v1: %v", err)
		}
		if pidStr := readTrimmedFile(t, filepath.Join(cpuDir, "cgroup.procs")); pidStr != "5678" {
			t.Fatalf("v1 cpu cgroup.procs = %q, want %q", pidStr, "5678")
		}
		if pidStr := readTrimmedFile(t, filepath.Join(memDir, "cgroup.procs")); pidStr != "5678" {
			t.Fatalf("v1 memory cgroup.procs = %q, want %q", pidStr, "5678")
		}
	})

	t.Run("missing container returns ErrNotExist and AttachPID validates args", func(t *testing.T) {
		baseRoot := t.TempDir()
		if err := os.WriteFile(filepath.Join(baseRoot, "cgroup.controllers"), []byte("cpu memory pids\n"), 0o644); err != nil {
			t.Fatalf("write cgroup.controllers: %v", err)
		}
		mgr, err := NewCgroupManager(baseRoot, "rail")
		if err != nil {
			t.Fatalf("NewCgroupManager: %v", err)
		}
		if _, err := mgr.ReadStats("does-not-exist"); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("ReadStats missing err = %v, want os.ErrNotExist", err)
		}
		for _, badID := range []string{"", "../escape", "a/b", "foo..bar"} {
			if err := mgr.AttachPID(badID, 123); err == nil {
				t.Fatalf("AttachPID should reject containerID %q", badID)
			}
			if _, err := mgr.ReadStats(badID); err == nil {
				t.Fatalf("ReadStats should reject containerID %q", badID)
			}
		}
		for _, badPID := range []int{0, -1, -99} {
			if err := mgr.AttachPID("valid-ctr", badPID); err == nil {
				t.Fatalf("AttachPID should reject pid=%d", badPID)
			}
		}
	})
}
