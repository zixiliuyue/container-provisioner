//go:build linux

package linux

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestBuildMinimalRootfsLayout(t *testing.T) {
	tmpRoot := t.TempDir()
	dstDir := filepath.Join(tmpRoot, "minroot")
	srcBin := filepath.Join(tmpRoot, "testworkload")
	payload := []byte("#!/bin/sh\necho ok\n")
	if err := os.WriteFile(srcBin, payload, 0o644); err != nil {
		t.Fatalf("write fake workload: %v", err)
	}

	if err := BuildMinimalRootfs(dstDir, srcBin); err != nil {
		t.Fatalf("BuildMinimalRootfs failed: %v", err)
	}

	for _, sub := range []string{"bin", "proc", "sys", "dev", "tmp", "etc"} {
		info, err := os.Stat(filepath.Join(dstDir, sub))
		if err != nil {
			t.Fatalf("expected directory %s to exist: %v", sub, err)
		}
		if !info.IsDir() {
			t.Fatalf("expected %s to be a directory", sub)
		}
	}

	tmpInfo, err := os.Stat(filepath.Join(dstDir, "tmp"))
	if err != nil {
		t.Fatalf("stat /tmp: %v", err)
	}
	if tmpInfo.Mode()&os.ModeSticky == 0 || tmpInfo.Mode().Perm() != 0o777 {
		t.Fatalf("expected /tmp mode 1777, got %v", tmpInfo.Mode())
	}

	appPath := filepath.Join(dstDir, "bin", "app")
	appInfo, err := os.Stat(appPath)
	if err != nil {
		t.Fatalf("stat /bin/app: %v", err)
	}
	if appInfo.Mode().Perm() != 0o755 {
		t.Fatalf("expected /bin/app mode 0755, got %o", appInfo.Mode().Perm())
	}
	gotPayload, err := os.ReadFile(appPath)
	if err != nil {
		t.Fatalf("read /bin/app: %v", err)
	}
	if !bytes.Equal(gotPayload, payload) {
		t.Fatalf("unexpected /bin/app content: got %q want %q", gotPayload, payload)
	}

	hosts, err := os.ReadFile(filepath.Join(dstDir, "etc", "hosts"))
	if err != nil {
		t.Fatalf("read /etc/hosts: %v", err)
	}
	if !strings.Contains(string(hosts), "127.0.0.1 localhost") {
		t.Fatalf("unexpected /etc/hosts: %q", string(hosts))
	}

	hostname, err := os.ReadFile(filepath.Join(dstDir, "etc", "hostname"))
	if err != nil {
		t.Fatalf("read /etc/hostname: %v", err)
	}
	if strings.TrimSpace(string(hostname)) == "" {
		t.Fatalf("expected non-empty /etc/hostname")
	}

	// 验证非法参数（不存在的源二进制或目录）必须显式失败。
	if err := BuildMinimalRootfs(filepath.Join(tmpRoot, "bad1"), filepath.Join(tmpRoot, "missing")); err == nil {
		t.Fatal("expected error for missing workload binary")
	}
	if err := BuildMinimalRootfs(filepath.Join(tmpRoot, "bad2"), tmpRoot); err == nil {
		t.Fatal("expected error when workload binary is a directory")
	}
}

type tarTestEntry struct {
	name     string
	typeflag byte
	mode     int64
	body     string
	linkname string
}

func writeTarArchive(t *testing.T, path string, entries []tarTestEntry, useGzip bool) {
	t.Helper()
	var buf bytes.Buffer
	var tw *tar.Writer
	var gw *gzip.Writer
	if useGzip {
		gw = gzip.NewWriter(&buf)
		tw = tar.NewWriter(gw)
	} else {
		tw = tar.NewWriter(&buf)
	}

	for _, e := range entries {
		hdr := &tar.Header{
			Name:     e.name,
			Typeflag: e.typeflag,
			Mode:     e.mode,
			Size:     int64(len(e.body)),
			Linkname: e.linkname,
		}
		if e.typeflag == tar.TypeDir || e.typeflag == tar.TypeSymlink || e.typeflag == tar.TypeLink {
			hdr.Size = 0
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatalf("write tar header %s: %v", e.name, err)
		}
		if e.typeflag == tar.TypeReg && len(e.body) > 0 {
			if _, err := tw.Write([]byte(e.body)); err != nil {
				t.Fatalf("write tar body %s: %v", e.name, err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("close tar writer: %v", err)
	}
	if gw != nil {
		if err := gw.Close(); err != nil {
			t.Fatalf("close gzip writer: %v", err)
		}
	}
	if err := os.WriteFile(path, buf.Bytes(), 0o644); err != nil {
		t.Fatalf("write archive %s: %v", path, err)
	}
}

func TestPrepareContainerRootfsFromDirAndTar(t *testing.T) {
	t.Run("from directory preserves layout mode and safe relative symlink", func(t *testing.T) {
		tmpRoot := t.TempDir()
		srcDir := filepath.Join(tmpRoot, "src-image")
		if err := os.MkdirAll(filepath.Join(srcDir, "bin"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(srcDir, "etc"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(srcDir, "bin", "app"), []byte("binary"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(srcDir, "etc", "hosts"), []byte("127.0.0.1 localhost\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("app", filepath.Join(srcDir, "bin", "app-link")); err != nil {
			t.Fatal(err)
		}

		containerDir := filepath.Join(tmpRoot, "c1")
		rootfsDir, err := PrepareContainerRootfs(containerDir, srcDir)
		if err != nil {
			t.Fatalf("PrepareContainerRootfs from dir failed: %v", err)
		}
		wantRootfs := filepath.Join(containerDir, "rootfs")
		if rootfsDir != wantRootfs {
			t.Fatalf("unexpected rootfsDir: got %q want %q", rootfsDir, wantRootfs)
		}

		appInfo, err := os.Stat(filepath.Join(rootfsDir, "bin", "app"))
		if err != nil {
			t.Fatalf("stat copied app: %v", err)
		}
		if appInfo.Mode().Perm() != 0o755 {
			t.Fatalf("expected mode 0755, got %o", appInfo.Mode().Perm())
		}
		linkTarget, err := os.Readlink(filepath.Join(rootfsDir, "bin", "app-link"))
		if err != nil {
			t.Fatalf("readlink app-link: %v", err)
		}
		if linkTarget != "app" {
			t.Fatalf("unexpected symlink target: got %q want %q", linkTarget, "app")
		}
	})

	t.Run("from directory rejects escaping symlink", func(t *testing.T) {
		tmpRoot := t.TempDir()
		srcDir := filepath.Join(tmpRoot, "src-bad")
		if err := os.MkdirAll(filepath.Join(srcDir, "bin"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("../../etc/passwd", filepath.Join(srcDir, "bin", "evil")); err != nil {
			t.Fatal(err)
		}

		containerDir := filepath.Join(tmpRoot, "c-bad-dir")
		if _, err := PrepareContainerRootfs(containerDir, srcDir); err == nil {
			t.Fatal("expected error for escaping symlink in directory source")
		}
		if _, err := os.Stat(filepath.Join(containerDir, "rootfs")); !os.IsNotExist(err) {
			t.Fatalf("expected partial rootfs to be cleaned up, stat err=%v", err)
		}
	})

	t.Run("from directory rejects multi-hop symlink chain and loop", func(t *testing.T) {
		cases := []struct {
			name  string
			links []struct{ rel, target string }
		}{
			{
				name: "chained symlink escape",
				links: []struct{ rel, target string }{
					{rel: "a/sub", target: ".."},
					{rel: "esc", target: "a/sub/.."},
				},
			},
			{
				name: "nested chained symlink escape",
				links: []struct{ rel, target string }{
					{rel: "a/sub", target: ".."},
					{rel: "b/c", target: "../a/sub"},
					{rel: "esc", target: "b/c/.."},
				},
			},
			{
				name: "symlink loop",
				links: []struct{ rel, target string }{
					{rel: "loop1", target: "loop2"},
					{rel: "loop2", target: "loop1"},
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				tmpRoot := t.TempDir()
				srcDir := filepath.Join(tmpRoot, "src-chain")
				if err := os.MkdirAll(srcDir, 0o755); err != nil {
					t.Fatal(err)
				}
				for _, l := range tc.links {
					full := filepath.Join(srcDir, l.rel)
					if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
						t.Fatal(err)
					}
					if err := os.Symlink(l.target, full); err != nil {
						t.Fatal(err)
					}
				}

				containerDir := filepath.Join(tmpRoot, "c-chain-dir")
				if _, err := PrepareContainerRootfs(containerDir, srcDir); err == nil {
					t.Fatalf("expected error for directory symlink case %q", tc.name)
				}
				if _, err := os.Stat(filepath.Join(containerDir, "rootfs")); !os.IsNotExist(err) {
					t.Fatalf("expected failed rootfs to be cleaned up, stat err=%v", err)
				}
			})
		}
	})

	t.Run("from tar and tar.gz archives", func(t *testing.T) {
		entries := []tarTestEntry{
			{name: "./", typeflag: tar.TypeDir, mode: 0o755},
			{name: "bin/", typeflag: tar.TypeDir, mode: 0o755},
			{name: "bin/app", typeflag: tar.TypeReg, mode: 0o755, body: "tar-binary"},
			{name: "bin/app-link", typeflag: tar.TypeSymlink, mode: 0o777, linkname: "app"},
			{name: "etc/hosts", typeflag: tar.TypeReg, mode: 0o644, body: "127.0.0.1 localhost\n"},
			{name: "tmp/", typeflag: tar.TypeDir, mode: 0o1777},
		}

		for _, tc := range []struct {
			name    string
			ext     string
			useGzip bool
		}{
			{name: "plain tar", ext: ".tar", useGzip: false},
			{name: "gzip tar", ext: ".tar.gz", useGzip: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				tmpRoot := t.TempDir()
				archivePath := filepath.Join(tmpRoot, "image"+tc.ext)
				writeTarArchive(t, archivePath, entries, tc.useGzip)

				containerDir := filepath.Join(tmpRoot, "c-tar")
				rootfsDir, err := PrepareContainerRootfs(containerDir, archivePath)
				if err != nil {
					t.Fatalf("PrepareContainerRootfs(%s) failed: %v", tc.ext, err)
				}
				appInfo, err := os.Stat(filepath.Join(rootfsDir, "bin", "app"))
				if err != nil {
					t.Fatalf("stat extracted app: %v", err)
				}
				if appInfo.Mode().Perm() != 0o755 {
					t.Fatalf("expected executable mode 0755, got %o", appInfo.Mode().Perm())
				}
				body, err := os.ReadFile(filepath.Join(rootfsDir, "bin", "app"))
				if err != nil {
					t.Fatal(err)
				}
				if string(body) != "tar-binary" {
					t.Fatalf("unexpected extracted content: %q", string(body))
				}
				linkTarget, err := os.Readlink(filepath.Join(rootfsDir, "bin", "app-link"))
				if err != nil {
					t.Fatal(err)
				}
				if linkTarget != "app" {
					t.Fatalf("unexpected symlink target: %q", linkTarget)
				}
				tmpInfo, err := os.Stat(filepath.Join(rootfsDir, "tmp"))
				if err != nil {
					t.Fatal(err)
				}
				if tmpInfo.Mode()&os.ModeSticky == 0 {
					t.Fatalf("expected sticky bit preserved on /tmp, got %v", tmpInfo.Mode())
				}
			})
		}
	})

	t.Run("tar rejects path traversal and symlink escape", func(t *testing.T) {
		cases := []struct {
			name    string
			entries []tarTestEntry
		}{
			{
				name: "dotdot prefix",
				entries: []tarTestEntry{
					{name: "../escape.txt", typeflag: tar.TypeReg, mode: 0o644, body: "pwn"},
				},
			},
			{
				name: "nested dotdot escape",
				entries: []tarTestEntry{
					{name: "dir/../../escape.txt", typeflag: tar.TypeReg, mode: 0o644, body: "pwn"},
				},
			},
			{
				name: "inner dotdot segment",
				entries: []tarTestEntry{
					{name: "dir/../ok.txt", typeflag: tar.TypeReg, mode: 0o644, body: "pwn"},
				},
			},
			{
				name: "absolute path",
				entries: []tarTestEntry{
					{name: "/etc/passwd", typeflag: tar.TypeReg, mode: 0o644, body: "pwn"},
				},
			},
			{
				name: "relative symlink escape",
				entries: []tarTestEntry{
					{name: "bin/bad", typeflag: tar.TypeSymlink, mode: 0o777, linkname: "../../etc/passwd"},
				},
			},
			{
				name: "absolute symlink escape",
				entries: []tarTestEntry{
					{name: "bin/absbad", typeflag: tar.TypeSymlink, mode: 0o777, linkname: "/etc/passwd"},
				},
			},
			{
				name: "write through symlink parent",
				entries: []tarTestEntry{
					{name: "sub", typeflag: tar.TypeSymlink, mode: 0o777, linkname: "other"},
					{name: "sub/pwn.txt", typeflag: tar.TypeReg, mode: 0o644, body: "pwn"},
				},
			},
			{
				name: "multi-hop symlink chain escape in order",
				entries: []tarTestEntry{
					{name: "a/sub", typeflag: tar.TypeSymlink, mode: 0o777, linkname: ".."},
					{name: "esc", typeflag: tar.TypeSymlink, mode: 0o777, linkname: "a/sub/.."},
				},
			},
			{
				name: "multi-hop symlink chain escape out of order",
				entries: []tarTestEntry{
					{name: "esc", typeflag: tar.TypeSymlink, mode: 0o777, linkname: "a/sub/.."},
					{name: "a/sub", typeflag: tar.TypeSymlink, mode: 0o777, linkname: ".."},
				},
			},
			{
				name: "multi-hop symlink chain escape with dangling suffix",
				entries: []tarTestEntry{
					{name: "a/sub", typeflag: tar.TypeSymlink, mode: 0o777, linkname: ".."},
					{name: "esc", typeflag: tar.TypeSymlink, mode: 0o777, linkname: "a/sub/../missing"},
				},
			},
			{
				name: "symlink cycle",
				entries: []tarTestEntry{
					{name: "loop1", typeflag: tar.TypeSymlink, mode: 0o777, linkname: "loop2"},
					{name: "loop2", typeflag: tar.TypeSymlink, mode: 0o777, linkname: "loop1"},
				},
			},
			{
				name: "self symlink loop",
				entries: []tarTestEntry{
					{name: "self", typeflag: tar.TypeSymlink, mode: 0o777, linkname: "self"},
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				tmpRoot := t.TempDir()
				archivePath := filepath.Join(tmpRoot, "malicious.tar")
				writeTarArchive(t, archivePath, tc.entries, false)

				containerDir := filepath.Join(tmpRoot, "c-mal")
				if _, err := PrepareContainerRootfs(containerDir, archivePath); err == nil {
					t.Fatalf("expected error for malicious tar case %q", tc.name)
				}
				if _, err := os.Stat(filepath.Join(containerDir, "escape.txt")); !os.IsNotExist(err) {
					t.Fatalf("escape file should not exist in containerDir")
				}
				if _, err := os.Stat(filepath.Join(tmpRoot, "escape.txt")); !os.IsNotExist(err) {
					t.Fatalf("escape file should not exist in tmpRoot")
				}
				if _, err := os.Stat(filepath.Join(containerDir, "rootfs")); !os.IsNotExist(err) {
					t.Fatalf("expected failed rootfs to be removed, stat err=%v", err)
				}
			})
		}
	})

	t.Run("missing source does not delete existing rootfs", func(t *testing.T) {
		tmpRoot := t.TempDir()
		containerDir := filepath.Join(tmpRoot, "c-keep")
		marker := filepath.Join(containerDir, "rootfs", "keep.txt")
		if err := os.MkdirAll(filepath.Dir(marker), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(marker, []byte("keep"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := PrepareContainerRootfs(containerDir, filepath.Join(tmpRoot, "nonexistent.tar")); err == nil {
			t.Fatal("expected error for nonexistent image source")
		}
		if _, err := os.Stat(marker); err != nil {
			t.Fatalf("expected existing rootfs marker to remain intact: %v", err)
		}
	})
}

func TestCleanupRootfsIdempotent(t *testing.T) {
	containerDir := t.TempDir()
	rootfsDir := filepath.Join(containerDir, "rootfs")
	if err := os.MkdirAll(filepath.Join(rootfsDir, "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	metaPath := filepath.Join(containerDir, "meta.json")
	if err := os.WriteFile(metaPath, []byte(`{}`), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := CleanupRootfs(containerDir); err != nil {
		t.Fatalf("first CleanupRootfs failed: %v", err)
	}
	if _, err := os.Stat(rootfsDir); !os.IsNotExist(err) {
		t.Fatalf("expected rootfs removed, stat err=%v", err)
	}
	if _, err := os.Stat(metaPath); err != nil {
		t.Fatalf("expected sibling metadata file to remain: %v", err)
	}

	// 二次清理必须幂等返回 nil。
	if err := CleanupRootfs(containerDir); err != nil {
		t.Fatalf("second CleanupRootfs should be idempotent, got: %v", err)
	}
}

func hasCapSysAdminForTest() bool {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return false
	}
	for _, line := range strings.Split(string(data), "\n") {
		if !strings.HasPrefix(line, "CapEff:") {
			continue
		}
		hexVal := strings.TrimSpace(strings.TrimPrefix(line, "CapEff:"))
		mask, err := strconv.ParseUint(hexVal, 16, 64)
		if err != nil {
			return false
		}
		// CAP_SYS_ADMIN 对应 Linux capability bit 21。
		return (mask & (1 << 21)) != 0
	}
	return false
}

func TestPivotRootAndMountPrivileged(t *testing.T) {
	if !hasCapSysAdminForTest() {
		t.Skip("requires CAP_SYS_ADMIN")
	}

	// 特权环境下通过独立 mount namespace 子进程验证，避免 pivot_root 切换测试进程自身根目录。
	if os.Getenv("TEST_PIVOT_CHILD") == "1" {
		rootfsDir := os.Getenv("TEST_PIVOT_ROOTFS")
		if err := PivotRootAndMount(rootfsDir, 8, nil, nil, false, ""); err != nil {
			t.Fatalf("PivotRootAndMount failed: %v", err)
		}
		entries, err := os.ReadDir("/")
		if err != nil {
			t.Fatalf("read pivoted /: %v", err)
		}
		foundApp := false
		for _, e := range entries {
			if e.Name() == "bin" {
				if _, err := os.Stat("/bin/app"); err == nil {
					foundApp = true
				}
			}
		}
		if !foundApp {
			t.Fatalf("expected /bin/app inside pivoted root")
		}
		return
	}

	tmpRoot := t.TempDir()
	srcBin := filepath.Join(tmpRoot, "workload")
	if err := os.WriteFile(srcBin, []byte("ok"), 0o755); err != nil {
		t.Fatal(err)
	}
	rootfsDir := filepath.Join(tmpRoot, "rootfs")
	if err := BuildMinimalRootfs(rootfsDir, srcBin); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestPivotRootAndMountPrivileged$")
	cmd.Env = append(os.Environ(), "TEST_PIVOT_CHILD=1", "TEST_PIVOT_ROOTFS="+rootfsDir)
	cmd.SysProcAttr = &syscall.SysProcAttr{
		Cloneflags: syscall.CLONE_NEWNS | syscall.CLONE_NEWPID,
	}
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("pivot_root child failed: %v, output=%s", err, string(out))
	}
}

func TestWriteContainerResolvConf(t *testing.T) {
	t.Run("empty content is no-op", func(t *testing.T) {
		root := t.TempDir()
		if err := writeContainerResolvConf(root, "   \n\t "); err != nil {
			t.Fatalf("expected nil for blank content, got: %v", err)
		}
		if _, err := os.Lstat(filepath.Join(root, "etc", "resolv.conf")); !os.IsNotExist(err) {
			t.Fatalf("expected no /etc/resolv.conf created, got err=%v", err)
		}
	})

	t.Run("creates etc and writes 0644 regular file", func(t *testing.T) {
		root := t.TempDir()
		want := "nameserver 10.88.0.1\nsearch default.svc.cluster.local svc.cluster.local cluster.local\noptions ndots:5\n"
		if err := writeContainerResolvConf(root, want); err != nil {
			t.Fatalf("writeContainerResolvConf failed: %v", err)
		}
		p := filepath.Join(root, "etc", "resolv.conf")
		info, err := os.Lstat(p)
		if err != nil {
			t.Fatalf("lstat resolv.conf: %v", err)
		}
		if !info.Mode().IsRegular() {
			t.Fatalf("expected regular file, got mode %v", info.Mode())
		}
		if info.Mode().Perm() != 0o644 {
			t.Fatalf("expected mode 0644, got %o", info.Mode().Perm())
		}
		got, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("read resolv.conf: %v", err)
		}
		if string(got) != want {
			t.Fatalf("content mismatch: got %q want %q", string(got), want)
		}
	})

	t.Run("removes dangling systemd-resolved symlink without writing outside root", func(t *testing.T) {
		root := t.TempDir()
		outside := filepath.Join(t.TempDir(), "outside-resolv.conf")
		etcDir := filepath.Join(root, "etc")
		if err := os.MkdirAll(etcDir, 0o755); err != nil {
			t.Fatal(err)
		}
		p := filepath.Join(etcDir, "resolv.conf")
		if err := os.Symlink(outside, p); err != nil {
			t.Fatal(err)
		}

		want := "nameserver 10.88.0.1\nsearch team-a.svc.cluster.local svc.cluster.local cluster.local\noptions ndots:5\n"
		if err := writeContainerResolvConf(root, want); err != nil {
			t.Fatalf("writeContainerResolvConf over symlink failed: %v", err)
		}
		info, err := os.Lstat(p)
		if err != nil {
			t.Fatalf("lstat resolv.conf: %v", err)
		}
		if !info.Mode().IsRegular() {
			t.Fatalf("expected symlink replaced by regular file, got %v", info.Mode())
		}
		if _, err := os.Stat(outside); !os.IsNotExist(err) {
			t.Fatalf("must not follow dangling symlink outside rootfs, got err=%v", err)
		}
		got, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != want {
			t.Fatalf("content mismatch: got %q want %q", string(got), want)
		}
	})

	t.Run("rejects etc symlink escaping rootfs", func(t *testing.T) {
		root := t.TempDir()
		outsideEtc := t.TempDir()
		if err := os.Symlink(outsideEtc, filepath.Join(root, "etc")); err != nil {
			t.Fatal(err)
		}
		if err := writeContainerResolvConf(root, "nameserver 10.88.0.1\n"); err == nil {
			t.Fatal("expected error when /etc is a symlink")
		}
		if _, err := os.Lstat(filepath.Join(outsideEtc, "resolv.conf")); !os.IsNotExist(err) {
			t.Fatalf("must not write into symlinked /etc target, got err=%v", err)
		}
	})

	t.Run("rejects directory at resolv.conf path", func(t *testing.T) {
		root := t.TempDir()
		if err := os.MkdirAll(filepath.Join(root, "etc", "resolv.conf"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := writeContainerResolvConf(root, "nameserver 10.88.0.1\n"); err == nil {
			t.Fatal("expected error when /etc/resolv.conf is a directory")
		}
	})

	t.Run("rejects FIFO at resolv.conf path without blocking", func(t *testing.T) {
		root := t.TempDir()
		etcDir := filepath.Join(root, "etc")
		if err := os.MkdirAll(etcDir, 0o755); err != nil {
			t.Fatal(err)
		}
		fifoPath := filepath.Join(etcDir, "resolv.conf")
		if err := syscall.Mkfifo(fifoPath, 0o644); err != nil {
			t.Fatalf("mkfifo: %v", err)
		}
		done := make(chan error, 1)
		go func() {
			done <- writeContainerResolvConf(root, "nameserver 10.88.0.1\n")
		}()
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("expected error when /etc/resolv.conf is a FIFO")
			}
		case <-time.After(time.Second):
			t.Fatal("writeContainerResolvConf blocked on FIFO")
		}
	})

	t.Run("overwrites longer existing content with shorter content without trailing bytes", func(t *testing.T) {
		root := t.TempDir()
		etcDir := filepath.Join(root, "etc")
		if err := os.MkdirAll(etcDir, 0o755); err != nil {
			t.Fatal(err)
		}
		p := filepath.Join(etcDir, "resolv.conf")
		longOrig := "nameserver 9.9.9.9\nsearch very-long-previous-namespace.svc.cluster.local svc.cluster.local cluster.local\noptions ndots:5 timeout:2 attempts:3\n"
		if err := os.WriteFile(p, []byte(longOrig), 0o600); err != nil {
			t.Fatal(err)
		}
		want := "nameserver 10.88.0.1\n"
		if err := writeContainerResolvConf(root, want); err != nil {
			t.Fatalf("writeContainerResolvConf shorter overwrite failed: %v", err)
		}
		info, err := os.Lstat(p)
		if err != nil {
			t.Fatalf("lstat resolv.conf: %v", err)
		}
		if info.Mode().Perm() != 0o644 {
			t.Fatalf("expected mode 0644, got %o", info.Mode().Perm())
		}
		got, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != want {
			t.Fatalf("content mismatch after shorter overwrite: got %q want %q", string(got), want)
		}
	})

	t.Run("rejects multi-hardlink resolv.conf without truncating shared inode", func(t *testing.T) {
		root := t.TempDir()
		etcDir := filepath.Join(root, "etc")
		if err := os.MkdirAll(etcDir, 0o755); err != nil {
			t.Fatal(err)
		}
		shared := filepath.Join(t.TempDir(), "host-resolv.conf")
		const origContent = "nameserver 9.9.9.9\n"
		if err := os.WriteFile(shared, []byte(origContent), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Link(shared, filepath.Join(etcDir, "resolv.conf")); err != nil {
			t.Fatalf("link shared inode: %v", err)
		}
		if err := writeContainerResolvConf(root, "nameserver 10.88.0.1\n"); err == nil {
			t.Fatal("expected error when /etc/resolv.conf has multiple hardlinks")
		}
		got, err := os.ReadFile(shared)
		if err != nil {
			t.Fatal(err)
		}
		if string(got) != origContent {
			t.Fatalf("shared inode was mutated: got %q want %q", string(got), origContent)
		}
	})
}
