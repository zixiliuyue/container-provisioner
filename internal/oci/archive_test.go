package oci

import (
	"archive/tar"
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

type tarEntrySpec struct {
	name     string
	typeflag byte
	mode     int64
	body     string
	linkname string
}

func buildTarBytes(t *testing.T, entries []tarEntrySpec) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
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
		if (e.typeflag == tar.TypeReg || e.typeflag == tar.TypeRegA) && len(e.body) > 0 {
			if _, err := tw.Write([]byte(e.body)); err != nil {
				t.Fatalf("write tar body %s: %v", e.name, err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("close tar writer: %v", err)
	}
	return buf.Bytes()
}

func TestValidateArchivePath(t *testing.T) {
	cases := []struct {
		raw     string
		want    string
		skip    bool
		wantErr bool
	}{
		{raw: "", want: ".", skip: true},
		{raw: ".", want: ".", skip: true},
		{raw: "./", want: ".", skip: true},
		{raw: "bin/", want: "bin"},
		{raw: "./bin/app", want: filepath.Join("bin", "app")},
		{raw: "../escape", wantErr: true},
		{raw: "a/../../escape", wantErr: true},
		{raw: "a/../b", wantErr: true},
		{raw: "/etc/passwd", wantErr: true},
		{raw: "bad\x00name", wantErr: true},
	}
	for _, tc := range cases {
		got, skip, err := ValidateArchivePath(tc.raw)
		if tc.wantErr {
			if err == nil {
				t.Errorf("ValidateArchivePath(%q): expected error", tc.raw)
			}
			continue
		}
		if err != nil {
			t.Errorf("ValidateArchivePath(%q): unexpected error: %v", tc.raw, err)
			continue
		}
		if got != tc.want || skip != tc.skip {
			t.Errorf("ValidateArchivePath(%q): got (%q, %v), want (%q, %v)", tc.raw, got, skip, tc.want, tc.skip)
		}
	}
}

func TestExtractTarSafeSecurityRejections(t *testing.T) {
	cases := []struct {
		name    string
		entries []tarEntrySpec
		limits  ArchiveLimits
	}{
		{
			name: "tar-slip dotdot escape",
			entries: []tarEntrySpec{
				{name: "../escape", typeflag: tar.TypeReg, mode: 0o644, body: "pwn"},
			},
		},
		{
			name: "hardlink escape",
			entries: []tarEntrySpec{
				{name: "link", typeflag: tar.TypeLink, mode: 0o644, linkname: "../escape"},
			},
		},
		{
			name: "hardlink absolute target",
			entries: []tarEntrySpec{
				{name: "link", typeflag: tar.TypeLink, mode: 0o644, linkname: "/etc/passwd"},
			},
		},
		{
			name: "hardlink to symlink",
			entries: []tarEntrySpec{
				{name: "s", typeflag: tar.TypeSymlink, mode: 0o777, linkname: "real"},
				{name: "h", typeflag: tar.TypeLink, mode: 0o644, linkname: "s"},
			},
		},
		{
			name: "multi-hop absolute symlink chain",
			entries: []tarEntrySpec{
				{name: "a", typeflag: tar.TypeSymlink, mode: 0o777, linkname: "/etc"},
				{name: "b", typeflag: tar.TypeSymlink, mode: 0o777, linkname: "a"},
			},
		},
		{
			name: "multi-hop relative symlink chain out of order",
			entries: []tarEntrySpec{
				{name: "esc", typeflag: tar.TypeSymlink, mode: 0o777, linkname: "a/sub/.."},
				{name: "a/sub", typeflag: tar.TypeSymlink, mode: 0o777, linkname: ".."},
			},
		},
		{
			name: "decompress byte bomb exceeds MaxTotalBytes",
			entries: []tarEntrySpec{
				{name: "big.bin", typeflag: tar.TypeReg, mode: 0o644, body: string(bytes.Repeat([]byte("A"), 2048))},
			},
			limits: ArchiveLimits{MaxTotalBytes: 1024},
		},
		{
			name: "cumulative multi-file bytes exceed MaxTotalBytes",
			entries: []tarEntrySpec{
				{name: "a.bin", typeflag: tar.TypeReg, mode: 0o644, body: string(bytes.Repeat([]byte("A"), 400))},
				{name: "b.bin", typeflag: tar.TypeReg, mode: 0o644, body: string(bytes.Repeat([]byte("B"), 400))},
				{name: "c.bin", typeflag: tar.TypeReg, mode: 0o644, body: string(bytes.Repeat([]byte("C"), 400))},
			},
			limits: ArchiveLimits{MaxTotalBytes: 1024},
		},
		{
			name: "too many entries exceeds MaxEntries",
			entries: []tarEntrySpec{
				{name: "f1", typeflag: tar.TypeReg, mode: 0o644, body: "1"},
				{name: "f2", typeflag: tar.TypeReg, mode: 0o644, body: "2"},
				{name: "f3", typeflag: tar.TypeReg, mode: 0o644, body: "3"},
			},
			limits: ArchiveLimits{MaxEntries: 2},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dst := t.TempDir()
			data := buildTarBytes(t, tc.entries)
			_, err := ExtractTarSafe(bytes.NewReader(data), dst, tc.limits)
			if err == nil {
				t.Fatalf("expected error for %q, got nil", tc.name)
			}
			if !domain.IsPermanent(err) {
				t.Fatalf("expected permanent error for %q, got: %v", tc.name, err)
			}
			if _, statErr := os.Stat(filepath.Join(filepath.Dir(dst), "escape")); !os.IsNotExist(statErr) {
				t.Fatalf("escape file should not exist outside dst")
			}
		})
	}
}

func TestVerifySymlinksWithinRootMultiHopAbsolute(t *testing.T) {
	// 即使绕过解压直接落盘 a -> /etc, b -> a，VerifySymlinksWithinRoot 也必须拦截多级绝对跳转。
	root := t.TempDir()
	if err := os.Symlink("/etc", filepath.Join(root, "a")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("a", filepath.Join(root, "b")); err != nil {
		t.Fatal(err)
	}
	err := VerifySymlinksWithinRoot(root, []string{"b"})
	if err == nil {
		t.Fatal("expected VerifySymlinksWithinRoot to reject b -> a -> /etc")
	}
	if !domain.IsPermanent(err) {
		t.Fatalf("expected permanent error, got: %v", err)
	}
}

func TestExtractTarSafeStripsSetuidSetgidAndPreservesSticky(t *testing.T) {
	dst := t.TempDir()
	data := buildTarBytes(t, []tarEntrySpec{
		{name: "bin/", typeflag: tar.TypeDir, mode: 0o2755},
		{name: "bin/suid", typeflag: tar.TypeReg, mode: 0o6755, body: "bin"},
		{name: "tmp/", typeflag: tar.TypeDir, mode: 0o1777},
	})
	if _, err := ExtractTarSafe(bytes.NewReader(data), dst, ArchiveLimits{}); err != nil {
		t.Fatalf("ExtractTarSafe failed: %v", err)
	}

	fileInfo, err := os.Stat(filepath.Join(dst, "bin", "suid"))
	if err != nil {
		t.Fatal(err)
	}
	if fileInfo.Mode()&os.ModeSetuid != 0 || fileInfo.Mode()&os.ModeSetgid != 0 {
		t.Fatalf("expected setuid/setgid stripped on file, got mode %v", fileInfo.Mode())
	}
	if fileInfo.Mode().Perm() != 0o755 {
		t.Fatalf("expected perm 0755, got %o", fileInfo.Mode().Perm())
	}

	binInfo, err := os.Stat(filepath.Join(dst, "bin"))
	if err != nil {
		t.Fatal(err)
	}
	if binInfo.Mode()&os.ModeSetgid != 0 {
		t.Fatalf("expected setgid stripped on dir, got mode %v", binInfo.Mode())
	}

	tmpInfo, err := os.Stat(filepath.Join(dst, "tmp"))
	if err != nil {
		t.Fatal(err)
	}
	if tmpInfo.Mode()&os.ModeSticky == 0 {
		t.Fatalf("expected sticky bit preserved on /tmp, got mode %v", tmpInfo.Mode())
	}
}

func TestExtractTarSafeWhiteouts(t *testing.T) {
	dst := t.TempDir()
	data := buildTarBytes(t, []tarEntrySpec{
		{name: ".wh..wh..opq", typeflag: tar.TypeReg, mode: 0o644},
		{name: "etc/", typeflag: tar.TypeDir, mode: 0o755},
		{name: "etc/.wh.foo", typeflag: tar.TypeReg, mode: 0o644},
		{name: "etc/.wh..wh..opq", typeflag: tar.TypeReg, mode: 0o644},
		{name: "etc/.wh..wh.aufs", typeflag: tar.TypeReg, mode: 0o644},
		{name: "etc/keep.txt", typeflag: tar.TypeReg, mode: 0o644, body: "ok"},
	})

	res, err := ExtractTarSafe(bytes.NewReader(data), dst, ArchiveLimits{HandleWhiteouts: true})
	if err != nil {
		t.Fatalf("ExtractTarSafe with HandleWhiteouts failed: %v", err)
	}

	wantWhiteouts := []string{filepath.Join("etc", "foo")}
	wantOpaque := []string{".", "etc"}
	if !reflect.DeepEqual(res.Whiteouts, wantWhiteouts) {
		t.Fatalf("Whiteouts mismatch: got %v want %v", res.Whiteouts, wantWhiteouts)
	}
	if !reflect.DeepEqual(res.OpaqueDirs, wantOpaque) {
		t.Fatalf("OpaqueDirs mismatch: got %v want %v", res.OpaqueDirs, wantOpaque)
	}

	// 磁盘上不得遗留任何真实 .wh.* 标记文件。
	for _, p := range []string{
		filepath.Join(dst, ".wh..wh..opq"),
		filepath.Join(dst, "etc", ".wh.foo"),
		filepath.Join(dst, "etc", ".wh..wh..opq"),
		filepath.Join(dst, "etc", ".wh..wh.aufs"),
	} {
		if _, err := os.Lstat(p); !os.IsNotExist(err) {
			t.Fatalf("expected whiteout marker %s not to exist on disk, err=%v", p, err)
		}
	}
	got, err := os.ReadFile(filepath.Join(dst, "etc", "keep.txt"))
	if err != nil || string(got) != "ok" {
		t.Fatalf("expected keep.txt intact, got=%q err=%v", string(got), err)
	}

	// HandleWhiteouts=false 时应保持 Phase 2 普通解压语义，原样落盘。
	dstPlain := t.TempDir()
	resPlain, err := ExtractTarSafe(bytes.NewReader(data), dstPlain, ArchiveLimits{HandleWhiteouts: false})
	if err != nil {
		t.Fatalf("ExtractTarSafe plain failed: %v", err)
	}
	if len(resPlain.Whiteouts) != 0 || len(resPlain.OpaqueDirs) != 0 {
		t.Fatalf("expected empty whiteout results when HandleWhiteouts=false, got %+v", resPlain)
	}
	if _, err := os.Lstat(filepath.Join(dstPlain, "etc", ".wh.foo")); err != nil {
		t.Fatalf("expected .wh.foo to be extracted literally when HandleWhiteouts=false: %v", err)
	}
}

func TestComputeStreamLimitAndBoundedReader(t *testing.T) {
	// 1. defaultMaxEntries(200000) * 1024 (~195 MiB) 不得被旧 64 MiB 上限截断，超大条目数仍封顶 256 MiB。
	defLimits := ArchiveLimits{}.normalized()
	wantDefOverhead := int64(defaultMaxEntries) * 1024
	if got := computeStreamLimit(defLimits); got != defLimits.MaxTotalBytes+wantDefOverhead {
		t.Fatalf("computeStreamLimit(default) = %d, want %d", got, defLimits.MaxTotalBytes+wantDefOverhead)
	}
	hugeLimits := ArchiveLimits{MaxTotalBytes: 1024, MaxEntries: 500000}
	if got := computeStreamLimit(hugeLimits); got != 1024+(256<<20) {
		t.Fatalf("computeStreamLimit(huge) = %d, want %d", got, 1024+(256<<20))
	}

	// 2. boundedReader 恰好读完上限返回 io.EOF；超出哪怕 1 字节返回永久 errArchiveStreamLimitExceeded。
	exact := &boundedReader{r: bytes.NewReader([]byte("abcd")), remaining: 4}
	buf, err := io.ReadAll(exact)
	if err != nil || string(buf) != "abcd" {
		t.Fatalf("exact boundedReader got (%q, %v), want (\"abcd\", nil)", string(buf), err)
	}

	over := &boundedReader{r: bytes.NewReader([]byte("abcde")), remaining: 4}
	_, err = io.ReadAll(over)
	if !domain.IsPermanent(err) || !errors.Is(err, errArchiveStreamLimitExceeded) {
		t.Fatalf("over-limit boundedReader err = %v, want permanent errArchiveStreamLimitExceeded", err)
	}
}
