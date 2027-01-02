//go:build linux

package linux

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/oci"
	"github.com/zixiliuyue/container-provisioner/internal/runtime"
)

func TestValidateBindSourceRejectsSymlinkAndSiblingPrefixBypass(t *testing.T) {
	base := t.TempDir()
	allowDir := filepath.Join(base, "allow")
	okDir := filepath.Join(allowDir, "ok")
	siblingDir := filepath.Join(base, "allow-evil", "data")
	outsideDir := filepath.Join(base, "outside")
	regularFile := filepath.Join(allowDir, "file.txt")
	escapeLink := filepath.Join(allowDir, "link")
	prefixLink := filepath.Join(base, "allow-sym")
	rootLink := filepath.Join(base, "root-sym")

	for _, dir := range []string{okDir, siblingDir, outsideDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
	}
	if err := os.WriteFile(regularFile, []byte("x"), 0o644); err != nil {
		t.Fatalf("write file: %v", err)
	}
	if err := os.Symlink(outsideDir, escapeLink); err != nil {
		t.Fatalf("symlink escape: %v", err)
	}
	if err := os.Symlink(allowDir, prefixLink); err != nil {
		t.Fatalf("symlink prefix: %v", err)
	}
	if err := os.Symlink("/", rootLink); err != nil {
		t.Fatalf("symlink root prefix: %v", err)
	}

	// 空 allowedPrefixes 以及包含 "/"、"///" 或指向 "/" 符号链接的白名单均必须以 ErrPermanent 拒绝。
	if _, err := ValidateBindSource(okDir, nil); !domain.IsPermanent(err) {
		t.Fatalf("empty prefixes err = %v, want ErrPermanent", err)
	}
	if _, err := ValidateBindSource(okDir, []string{"  "}); !domain.IsPermanent(err) {
		t.Fatalf("blank prefixes err = %v, want ErrPermanent", err)
	}
	for _, tc := range []struct {
		name     string
		prefixes []string
	}{
		{name: "root prefix", prefixes: []string{"/"}},
		{name: "multi slash root prefix", prefixes: []string{"///"}},
		{name: "symlink to root prefix", prefixes: []string{rootLink}},
		{name: "symlink to root with valid prefix", prefixes: []string{allowDir, rootLink}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ValidateBindSource(okDir, tc.prefixes); !domain.IsPermanent(err) {
				t.Fatalf("ValidateBindSource(%q, %v) err = %v, want ErrPermanent", okDir, tc.prefixes, err)
			}
		})
	}

	// 兄弟前缀绕过、不存在路径、普通文件和符号链接逃逸均须以 ErrPermanent 拒绝。
	rejectCases := []struct {
		name string
		src  string
	}{
		{name: "sibling prefix bypass", src: siblingDir},
		{name: "nonexistent dir", src: filepath.Join(allowDir, "missing")},
		{name: "regular file", src: regularFile},
		{name: "symlink escape", src: escapeLink},
		{name: "relative path", src: "allow/ok"},
		{name: "dotdot segment", src: allowDir + "/ok/../ok"},
		{name: "root path", src: "/"},
	}
	for _, tc := range rejectCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ValidateBindSource(tc.src, []string{allowDir}); !domain.IsPermanent(err) {
				t.Fatalf("ValidateBindSource(%q) err = %v, want ErrPermanent", tc.src, err)
			}
		})
	}

	// 白名单内的真实目录以及经符号链接前缀规整后的合法目录均应放行并返回真实规范路径。
	wantResolved, err := filepath.EvalSymlinks(okDir)
	if err != nil {
		t.Fatalf("eval symlinks %s: %v", okDir, err)
	}
	got, err := ValidateBindSource(okDir, []string{allowDir})
	if err != nil {
		t.Fatalf("ValidateBindSource(okDir) failed: %v", err)
	}
	if got != wantResolved {
		t.Fatalf("got %q, want %q", got, wantResolved)
	}
	gotViaSymPrefix, err := ValidateBindSource(filepath.Join(prefixLink, "ok"), []string{prefixLink})
	if err != nil {
		t.Fatalf("ValidateBindSource via symlink prefix failed: %v", err)
	}
	if gotViaSymPrefix != wantResolved {
		t.Fatalf("got %q via symlink prefix, want %q", gotViaSymPrefix, wantResolved)
	}
}

func TestParseMountInfoTargetsUnder(t *testing.T) {
	raw := strings.Join([]string{
		"100 1 8:1 / / rw,relatime - ext4 /dev/sda1 rw",
		"101 100 8:2 / /mnt/data rw,nosuid,nodev,noexec,relatime - ext4 /dev/sda2 rw",
		"102 101 8:3 / /mnt/data/sub ro,nosuid,noatime,nodiratime - ext4 /dev/sda3 ro",
		"103 102 8:4 / /mnt/data/sub/deep rw,relatime - ext4 /dev/sda4 rw",
		// 重复挂载点（叠加挂载）应去重并保留顶层挂载（后出现行）的 VFS 标志。
		"104 102 8:5 / /mnt/data/sub/deep rw,strictatime,sync,dirsync,mand - ext4 /dev/sda5 rw",
		// 兄弟前缀不得误命中。
		"105 100 8:6 / /mnt/data-evil/sub rw,relatime - ext4 /dev/sda6 rw",
		// 八进制转义：\040 空格、\011 制表符、\012 换行、\134 反斜杠（\134040 应还原为字面 \040 而非空格），
		// 且首位大于 '3' 的 \400 越界序列必须保持原样不发生 uint8 回绕。
		`106 101 0:50 / /mnt/data/dir\040with\011tab\012nl\134back rw,nodev - tmpfs tmpfs rw`,
		`107 101 0:51 / /mnt/data/lit\134040esc rw - tmpfs tmpfs rw`,
		`108 101 0:52 / /mnt/data/bad\400oct rw - tmpfs tmpfs rw`,
		"malformed short line",
		"",
	}, "\n")

	parent, foundParent, got := parseMountInfoTargetsUnder(raw, "/mnt/data/")
	if !foundParent {
		t.Fatal("expected parent /mnt/data to be matched in mountinfo")
	}
	wantParentFlags := uintptr(syscall.MS_NOSUID | syscall.MS_NODEV | syscall.MS_NOEXEC | syscall.MS_RELATIME)
	if parent.target != "/mnt/data" || parent.flags != wantParentFlags {
		t.Fatalf("parent = %+v, want target=/mnt/data flags=%#x", parent, wantParentFlags)
	}

	want := []mountInfoEntry{
		{target: "/mnt/data/sub/deep", flags: syscall.MS_STRICTATIME | syscall.MS_SYNCHRONOUS | syscall.MS_DIRSYNC | syscall.MS_MANDLOCK},
		{target: "/mnt/data/dir with\ttab\nnl\\back", flags: syscall.MS_NODEV},
		{target: "/mnt/data/bad\\400oct", flags: 0},
		{target: "/mnt/data/lit\\040esc", flags: 0},
		{target: "/mnt/data/sub", flags: syscall.MS_NOSUID | syscall.MS_NOATIME | syscall.MS_NODIRATIME},
	}
	if len(got) != len(want) {
		t.Fatalf("parseMountInfoTargetsUnder len=%d got=%+v want=%+v", len(got), got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("parseMountInfoTargetsUnder[%d] = %+v, want %+v (all=%+v)", i, got[i], want[i], got)
		}
	}

	if _, found, none := parseMountInfoTargetsUnder(raw, "/mnt/nonexistent"); found || len(none) != 0 {
		t.Fatalf("expected no match under /mnt/nonexistent, got found=%v subs=%+v", found, none)
	}

	// 验证经符号链接指向目标挂载点时，先 EvalSymlinks 再匹配 mountinfo 不会漏掉父子项及其 flags。
	realBase := t.TempDir()
	realTarget := filepath.Join(realBase, "real-data")
	linkTarget := filepath.Join(realBase, "link-data")
	if err := os.MkdirAll(realTarget, 0o755); err != nil {
		t.Fatalf("mkdir realTarget: %v", err)
	}
	if err := os.Symlink(realTarget, linkTarget); err != nil {
		t.Fatalf("symlink linkTarget: %v", err)
	}
	canonicalTarget, err := filepath.EvalSymlinks(linkTarget)
	if err != nil {
		t.Fatalf("EvalSymlinks(linkTarget): %v", err)
	}
	symRaw := strings.Join([]string{
		"200 1 8:1 / " + canonicalTarget + " rw,nosuid,noexec - ext4 /dev/sda1 rw",
		"201 200 8:2 / " + canonicalTarget + "/child rw,nodev - ext4 /dev/sda2 rw",
	}, "\n")
	symParent, symFound, symSubs := parseMountInfoTargetsUnder(symRaw, canonicalTarget)
	if !symFound || symParent.flags != uintptr(syscall.MS_NOSUID|syscall.MS_NOEXEC) {
		t.Fatalf("symlink canonical parent mismatch: found=%v parent=%+v", symFound, symParent)
	}
	if len(symSubs) != 1 || symSubs[0].target != canonicalTarget+"/child" || symSubs[0].flags != syscall.MS_NODEV {
		t.Fatalf("symlink canonical subs mismatch: %+v", symSubs)
	}
}

func TestEnsureNamedVolumePersistsAndChownsOnlyBrandNewNonRoot(t *testing.T) {
	volRoot := filepath.Join(t.TempDir(), "volumes")
	var mu sync.Mutex

	type chownCall struct {
		path string
		uid  int
		gid  int
	}
	var calls []chownCall
	mockChown := func(path string, uid, gid int) error {
		calls = append(calls, chownCall{path: path, uid: uid, gid: gid})
		return nil
	}

	// 1. 新建非 root 可写卷应恰好调用一次 chown。
	p1, err := ensureNamedVolume(volRoot, "app-data", 1000, 1000, true, &mu, mockChown)
	if err != nil {
		t.Fatalf("first ensureNamedVolume failed: %v", err)
	}
	if p1 != filepath.Join(volRoot, "app-data") {
		t.Fatalf("volume path = %q, want %q", p1, filepath.Join(volRoot, "app-data"))
	}
	if len(calls) != 1 || calls[0].uid != 1000 || calls[0].gid != 1000 || calls[0].path != p1 {
		t.Fatalf("expected 1 chown(1000,1000) on brand-new writable dir, got %+v", calls)
	}

	// 2. 二次打开已存在卷绝不再次 chown，且已有数据保持完好。
	sentinel := filepath.Join(p1, "keep.txt")
	if err := os.WriteFile(sentinel, []byte("persisted"), 0o644); err != nil {
		t.Fatalf("write sentinel: %v", err)
	}
	p2, err := ensureNamedVolume(volRoot, "app-data", 2000, 2000, true, &mu, mockChown)
	if err != nil {
		t.Fatalf("second ensureNamedVolume failed: %v", err)
	}
	if p2 != p1 || len(calls) != 1 {
		t.Fatalf("expected no chown on existing dir, got p2=%q calls=%+v", p2, calls)
	}

	// 3. 新建只读非 root 卷不执行 chown。
	if _, err := ensureNamedVolume(volRoot, "ro-data", 1000, 1000, false, &mu, mockChown); err != nil {
		t.Fatalf("ro ensureNamedVolume failed: %v", err)
	}
	if len(calls) != 1 {
		t.Fatalf("expected no chown on read-only new volume, got %+v", calls)
	}

	// 4. 新建 root 可写卷不执行 chown。
	if _, err := ensureNamedVolume(volRoot, "root-data", 0, 0, true, &mu, mockChown); err != nil {
		t.Fatalf("root ensureNamedVolume failed: %v", err)
	}
	if len(calls) != 1 {
		t.Fatalf("expected no chown on uid=0 new volume, got %+v", calls)
	}

	// 5. chown 失败时应回滚删除半成品新目录，避免后续重试误将其视为已存在卷而跳过 chown。
	failChown := func(string, int, int) error {
		return errors.New("injected chown failure")
	}
	if _, err := ensureNamedVolume(volRoot, "fail-data", 1000, 1000, true, &mu, failChown); err == nil {
		t.Fatal("expected error when chown fails")
	}
	if _, statErr := os.Lstat(filepath.Join(volRoot, "fail-data")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected failed brand-new volume removed, stat err=%v", statErr)
	}

	// 6. 非法卷名与符号链接卷路径均以 ErrPermanent 拒绝。
	for _, badName := range []string{"", ".", "..", "../escape", "a/b", ".hidden"} {
		if _, err := EnsureNamedVolume(volRoot, badName, 0, 0, true, &mu); !domain.IsPermanent(err) {
			t.Fatalf("EnsureNamedVolume(%q) err = %v, want ErrPermanent", badName, err)
		}
	}
	symVol := filepath.Join(volRoot, "sym-vol")
	if err := os.Symlink(t.TempDir(), symVol); err != nil {
		t.Fatalf("symlink vol: %v", err)
	}
	if _, err := ensureNamedVolume(volRoot, "sym-vol", 1000, 1000, true, &mu, mockChown); !domain.IsPermanent(err) {
		t.Fatalf("symlink volume err = %v, want ErrPermanent", err)
	}

	// 7. 确认持久数据仍保留在 <volRoot>/app-data。
	raw, err := os.ReadFile(sentinel)
	if err != nil || string(raw) != "persisted" {
		t.Fatalf("sentinel read = %q err=%v, want persisted", string(raw), err)
	}
}

func TestResolveContainerMountTargetRejectsSymlinkEscape(t *testing.T) {
	rootfs := t.TempDir()
	escapeLink := filepath.Join(rootfs, "escape")
	if err := os.Symlink("/etc", escapeLink); err != nil {
		t.Fatalf("create escape symlink: %v", err)
	}

	if _, err := ResolveContainerMountTarget(rootfs, "/escape/sub"); !domain.IsPermanent(err) {
		t.Fatalf("ResolveContainerMountTarget(/escape/sub) err = %v, want ErrPermanent", err)
	}
	if _, err := ResolveContainerMountTarget(rootfs, "/escape"); !domain.IsPermanent(err) {
		t.Fatalf("ResolveContainerMountTarget(/escape) err = %v, want ErrPermanent", err)
	}

	// 拒绝越界及受保护系统挂载目标。
	for _, badTarget := range []string{"", "/", "/tmp", "/proc/self", "/sys/fs", "/dev/shm", "/../etc"} {
		if _, err := ResolveContainerMountTarget(rootfs, badTarget); !domain.IsPermanent(err) {
			t.Fatalf("ResolveContainerMountTarget(%q) err = %v, want ErrPermanent", badTarget, err)
		}
	}

	// 正常缺失子目录应在 rootfs 内安全创建真实目录。
	target, err := ResolveContainerMountTarget(rootfs, "/var/lib/data")
	if err != nil {
		t.Fatalf("ResolveContainerMountTarget(/var/lib/data) failed: %v", err)
	}
	wantTarget := filepath.Join(rootfs, "var", "lib", "data")
	if target != wantTarget {
		t.Fatalf("target = %q, want %q", target, wantTarget)
	}
	info, err := os.Lstat(target)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		t.Fatalf("expected real directory at %s, info=%v err=%v", target, info, err)
	}

	// /tmp 下子目录允许挂载（与精确 /tmp 根区分）。
	tmpSub, err := ResolveContainerMountTarget(rootfs, "/tmp/sub")
	if err != nil {
		t.Fatalf("ResolveContainerMountTarget(/tmp/sub) failed: %v", err)
	}
	if tmpSub != filepath.Join(rootfs, "tmp", "sub") {
		t.Fatalf("tmpSub = %q, want %q", tmpSub, filepath.Join(rootfs, "tmp", "sub"))
	}
}

func TestBuildOverlayMountDataAndStorageDriverValidation(t *testing.T) {
	// lowerdir 须从底向上反转为 top:mid:base。
	data, err := BuildOverlayMountData([]string{"/l/base", "/l/mid", "/l/top"}, "/ovl/upper", "/ovl/work")
	if err != nil {
		t.Fatalf("BuildOverlayMountData failed: %v", err)
	}
	want := "lowerdir=/l/top:/l/mid:/l/base,upperdir=/ovl/upper,workdir=/ovl/work"
	if data != want {
		t.Fatalf("overlay data = %q, want %q", data, want)
	}

	badPaths := []string{
		"/a,b",
		"/a:b",
		"/a\nb",
		`/a"b`,
		"",
		"   ",
	}
	for _, bad := range badPaths {
		if _, err := BuildOverlayMountData([]string{bad}, "/ovl/upper", "/ovl/work"); !domain.IsPermanent(err) {
			t.Fatalf("bad lower path %q err = %v, want ErrPermanent", bad, err)
		}
		if _, err := BuildOverlayMountData([]string{"/l/base"}, bad, "/ovl/work"); !domain.IsPermanent(err) {
			t.Fatalf("bad upper path %q err = %v, want ErrPermanent", bad, err)
		}
		if _, err := BuildOverlayMountData([]string{"/l/base"}, "/ovl/upper", bad); !domain.IsPermanent(err) {
			t.Fatalf("bad work path %q err = %v, want ErrPermanent", bad, err)
		}
	}
	if _, err := BuildOverlayMountData(nil, "/ovl/upper", "/ovl/work"); !domain.IsPermanent(err) {
		t.Fatalf("empty lowerDirs err = %v, want ErrPermanent", err)
	}

	// 拒绝非法存储驱动；auto 在 Linux 上解析为 overlay。
	if _, err := NewDriver(Config{StateDir: t.TempDir(), StorageDriver: "btrfs"}); !domain.IsPermanent(err) {
		t.Fatalf("invalid storage driver err = %v, want ErrPermanent", err)
	}
	for _, tc := range []struct {
		raw  string
		want string
	}{
		{raw: "", want: StorageDriverOverlay},
		{raw: "auto", want: StorageDriverOverlay},
		{raw: "overlay", want: StorageDriverOverlay},
		{raw: "vfs", want: StorageDriverVFS},
	} {
		drv, err := NewDriver(Config{StateDir: t.TempDir(), StorageDriver: tc.raw})
		if err != nil {
			t.Fatalf("NewDriver(storage=%q) failed: %v", tc.raw, err)
		}
		if drv.storageDriver != tc.want {
			t.Fatalf("storageDriver for %q = %q, want %q", tc.raw, drv.storageDriver, tc.want)
		}
		if drv.ociStore == nil {
			t.Fatalf("expected ociStore initialized for storage=%q", tc.raw)
		}
	}

	// 有效 CA PEM 与 auth.json 时应成功初始化 oci.Store；缺失或格式非法时 Fail-Closed。
	caPath := writeSelfSignedCA(t)
	authPath := filepath.Join(t.TempDir(), "auth.json")
	if err := os.WriteFile(authPath, []byte(`{"auths":{"registry.example.com":{"auth":"dXNlcjpwYXNz"}}}`), 0o600); err != nil {
		t.Fatalf("write auth.json: %v", err)
	}
	drv, err := NewDriver(Config{
		StateDir:     t.TempDir(),
		OCITLSCAFile: caPath,
		OCIAuthFile:  authPath,
	})
	if err != nil {
		t.Fatalf("NewDriver with valid CA/Auth failed: %v", err)
	}
	if drv.ociStore == nil {
		t.Fatal("expected ociStore initialized")
	}

	if _, err := NewDriver(Config{
		StateDir:     t.TempDir(),
		OCITLSCAFile: filepath.Join(t.TempDir(), "missing-ca.pem"),
	}); !domain.IsPermanent(err) {
		t.Fatalf("missing CA err = %v, want ErrPermanent", err)
	}
	badCAPath := filepath.Join(t.TempDir(), "bad-ca.pem")
	if err := os.WriteFile(badCAPath, []byte("not-a-pem"), 0o600); err != nil {
		t.Fatalf("write bad ca: %v", err)
	}
	if _, err := NewDriver(Config{
		StateDir:     t.TempDir(),
		OCITLSCAFile: badCAPath,
	}); !domain.IsPermanent(err) {
		t.Fatalf("invalid CA err = %v, want ErrPermanent", err)
	}
	badAuthPath := filepath.Join(t.TempDir(), "bad-auth.json")
	if err := os.WriteFile(badAuthPath, []byte("{bad-json"), 0o600); err != nil {
		t.Fatalf("write bad auth: %v", err)
	}
	if _, err := NewDriver(Config{
		StateDir:    t.TempDir(),
		OCIAuthFile: badAuthPath,
	}); !domain.IsPermanent(err) {
		t.Fatalf("invalid auth err = %v, want ErrPermanent", err)
	}
}

func TestMaterializeOverlayLayerWhiteoutsUnprivileged(t *testing.T) {
	base := t.TempDir()
	pureLayer := filepath.Join(base, "layers", "abcd1234")
	overlayRoot := filepath.Join(base, "overlay-layers")
	if err := os.MkdirAll(filepath.Join(pureLayer, "etc"), 0o555); err != nil {
		t.Fatalf("mkdir pure etc: %v", err)
	}
	if err := os.MkdirAll(filepath.Join(pureLayer, "recreated"), 0o755); err != nil {
		t.Fatalf("mkdir recreated: %v", err)
	}
	if err := os.WriteFile(filepath.Join(pureLayer, "newfile"), []byte("fresh"), 0o644); err != nil {
		t.Fatalf("write newfile: %v", err)
	}
	// 测试结束前恢复只读目录权限，确保 t.TempDir() 清理成功。
	t.Cleanup(func() { _ = os.Chmod(filepath.Join(pureLayer, "etc"), 0o755) })

	// 1. 无 whiteout 的层必须零拷贝直接复用原层目录。
	reused, err := materializeOverlayLayerWithOps(overlayRoot, pureLayer, oci.LayerWhiteouts{}, nil, overlayMaterializeOps{})
	if err != nil {
		t.Fatalf("zero-copy reuse failed: %v", err)
	}
	if reused != pureLayer {
		t.Fatalf("reused = %q, want original %q", reused, pureLayer)
	}

	// 2. 缺少所需能力时必须 Fail-Closed 返回 ErrPermanent。
	wo := oci.LayerWhiteouts{
		Deleted:    []string{"etc/gone", "newfile", "recreated"},
		OpaqueDirs: []string{".", "etc"},
	}
	if _, err := materializeOverlayLayerWithOps(overlayRoot, pureLayer, wo, &sync.Mutex{}, overlayMaterializeOps{
		checkCaps: func(bits ...uint) error {
			return domain.MarkPermanent(errors.New("missing CAP_MKNOD"))
		},
	}); !domain.IsPermanent(err) {
		t.Fatalf("missing caps err = %v, want ErrPermanent", err)
	}

	// 3. 含 whiteout 时应在副本层生成 char(0,0) 删除节点与 opaque xattr，且不覆写同层重建的普通文件。
	var mknodCalls []string
	var xattrCalls []string
	var mu sync.Mutex
	ops := overlayMaterializeOps{
		checkCaps: func(bits ...uint) error { return nil },
		mknod: func(path string, mode uint32, dev int) error {
			if mode != unix.S_IFCHR|0o000 || dev != 0 {
				t.Fatalf("unexpected mknod args for %s: mode=%#o dev=%d", path, mode, dev)
			}
			mknodCalls = append(mknodCalls, path)
			return nil
		},
		setxattr: func(path string, attr string, data []byte, flags int) error {
			if attr != overlayOpaqueXattr || string(data) != "y" {
				t.Fatalf("unexpected setxattr(%s, %q, %q)", path, attr, string(data))
			}
			xattrCalls = append(xattrCalls, path)
			return nil
		},
	}

	matDir, err := materializeOverlayLayerWithOps(overlayRoot, pureLayer, wo, &mu, ops)
	if err != nil {
		t.Fatalf("materializeOverlayLayerWithOps failed: %v", err)
	}
	wantMatDir := filepath.Join(overlayRoot, "abcd1234")
	if matDir != wantMatDir {
		t.Fatalf("matDir = %q, want %q", matDir, wantMatDir)
	}
	t.Cleanup(func() { _ = os.Chmod(filepath.Join(wantMatDir, "etc"), 0o755) })

	if len(mknodCalls) != 1 || mknodCalls[0] == "" || !strings.HasSuffix(mknodCalls[0], filepath.Join("etc", "gone")) {
		t.Fatalf("expected exactly 1 mknod for etc/gone, got %v", mknodCalls)
	}
	if len(xattrCalls) != 3 {
		t.Fatalf("expected 3 opaque xattr calls (., etc, recreated), got %v", xattrCalls)
	}
	// .ready 标记必须位于层目录之外，避免暴露到容器根文件系统内。
	if _, err := os.Stat(filepath.Join(matDir, ".ready")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("marker must not live inside layer rootfs, stat err=%v", err)
	}
	if _, err := os.Stat(matDir + overlayReadySuffix); err != nil {
		t.Fatalf("expected sibling ready marker %s: %v", matDir+overlayReadySuffix, err)
	}

	// 4. 命中 .ready 缓存时不得重复执行 mknod/setxattr。
	matDir2, err := materializeOverlayLayerWithOps(overlayRoot, pureLayer, wo, &mu, ops)
	if err != nil || matDir2 != matDir {
		t.Fatalf("cached materialize = %q err=%v, want %q", matDir2, err, matDir)
	}
	if len(mknodCalls) != 1 || len(xattrCalls) != 3 {
		t.Fatalf("expected cache hit without re-materializing, mknod=%v xattr=%v", mknodCalls, xattrCalls)
	}
}

func TestExecCGOConfigSerializesSecurityContext(t *testing.T) {
	sec := &ProcessSecurityConfig{
		SeccompProfile:  domain.SeccompDefault,
		ReadOnlyRootfs:  true,
		NoNewPrivs:      true,
		UID:             1000,
		GID:             1000,
		HasUser:         true,
		CapsMask:        1 << 10,
		AmbientCapsMask: 1 << 10,
	}
	cfg := buildExecConfig([]string{"/bin/id"}, map[string]string{"A": "1"}, "/app", sec)
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("marshal execConfig: %v", err)
	}
	var decoded execConfig
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal execConfig: %v", err)
	}
	if decoded.Security == nil {
		t.Fatal("expected Security preserved in execConfig JSON")
	}
	if *decoded.Security != *sec {
		t.Fatalf("decoded Security = %+v, want %+v", *decoded.Security, *sec)
	}
	if decoded.WorkDir != "/app" || decoded.Env["A"] != "1" || len(decoded.Command) != 1 || decoded.Command[0] != "/bin/id" {
		t.Fatalf("unexpected decoded execConfig: %+v", decoded)
	}
}

func TestLinuxDriverFailClosedOnMissingCommandOrNonNumericUser(t *testing.T) {
	stateDir := t.TempDir()
	localImg := t.TempDir()
	allowDir := t.TempDir()
	drv, err := NewDriver(Config{
		StateDir:              stateDir,
		StorageDriver:         StorageDriverVFS,
		VolumeAllowedPrefixes: []string{allowDir},
	})
	if err != nil {
		t.Fatalf("NewDriver failed: %v", err)
	}
	drv.hasPrivilegesFn = func() bool { return true }
	ctx := context.Background()

	// 本地 rootfs 缺失 Command 须以 ErrPermanent 拒绝。
	if _, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:    "local-no-cmd",
		Image: localImg,
	}); !domain.IsPermanent(err) {
		t.Fatalf("local missing cmd err = %v, want ErrPermanent", err)
	}

	// 显式非数值用户须以 ErrPermanent 拒绝。
	if _, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:       "bad-user",
		Image:    localImg,
		Command:  []string{"/bin/sh"},
		Security: &domain.SecuritySpec{User: "nobody"},
	}); !domain.IsPermanent(err) {
		t.Fatalf("non-numeric user err = %v, want ErrPermanent", err)
	}

	// 离线预置两份 OCI 缓存镜像：空命令镜像与非数值用户镜像。
	emptyCmdRef := "registry.local/test/empty-cmd:v1"
	seedCachedOCIImage(t, stateDir, emptyCmdRef, oci.ImageConfig{})
	if !drv.IsImageReady(emptyCmdRef) {
		t.Fatalf("expected %s cached", emptyCmdRef)
	}
	if err := drv.EnsureImage(ctx, emptyCmdRef); err != nil {
		t.Fatalf("EnsureImage cached failed: %v", err)
	}
	if _, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:    "oci-no-cmd",
		Image: emptyCmdRef,
	}); !domain.IsPermanent(err) {
		t.Fatalf("oci empty cmd err = %v, want ErrPermanent", err)
	}

	badUserRef := "registry.local/test/bad-user:v1"
	seedCachedOCIImage(t, stateDir, badUserRef, oci.ImageConfig{
		Cmd:  []string{"/bin/sh"},
		User: "appuser",
	})
	if _, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{
		ID:    "oci-bad-user",
		Image: badUserRef,
	}); !domain.IsPermanent(err) {
		t.Fatalf("oci non-numeric user err = %v, want ErrPermanent", err)
	}

	// 本地路径始终视为已就绪，未缓存 OCI 引用返回 false。
	if !drv.IsImageReady(localImg) {
		t.Fatalf("expected local rootfs %s ready", localImg)
	}
	if err := drv.EnsureImage(ctx, localImg); err != nil {
		t.Fatalf("EnsureImage local rootfs failed: %v", err)
	}
	if drv.IsImageReady("registry.local/test/uncached:v1") {
		t.Fatal("expected uncached OCI ref not ready")
	}

	// 容器 ID 不得与 StateDir 保留子目录同名，避免回滚/Remove 误删持久化卷或镜像缓存。
	for _, reserved := range []string{"volumes", "overlay-layers", "images"} {
		if _, err := drv.CreateAndStart(ctx, runtime.ContainerSpec{
			ID:      reserved,
			Image:   localImg,
			Command: []string{"/bin/sh"},
		}); !domain.IsPermanent(err) {
			t.Fatalf("reserved ID %q err = %v, want ErrPermanent", reserved, err)
		}
	}
}

func TestOCIStorageAndVolumeLifecyclePersistence(t *testing.T) {
	stateDir := t.TempDir()
	allowDir := t.TempDir()
	bindSub := filepath.Join(allowDir, "shared")
	if err := os.MkdirAll(bindSub, 0o755); err != nil {
		t.Fatalf("mkdir bindSub: %v", err)
	}

	drvOvl, err := NewDriver(Config{
		StateDir:              stateDir,
		StorageDriver:         StorageDriverOverlay,
		VolumeAllowedPrefixes: []string{allowDir},
	})
	if err != nil {
		t.Fatalf("NewDriver(overlay) failed: %v", err)
	}

	// 纯只读层（无 whiteout）在 overlay 模式下零拷贝复用原层目录，并创建 container/overlay/{upper,work,merged}。
	pureLayer := filepath.Join(stateDir, "images", "layers", strings.Repeat("c", 64))
	if err := os.MkdirAll(filepath.Join(pureLayer, "bin"), 0o755); err != nil {
		t.Fatalf("mkdir pureLayer: %v", err)
	}
	if err := os.WriteFile(filepath.Join(pureLayer, "bin", "hello"), []byte("ok"), 0o755); err != nil {
		t.Fatalf("write hello: %v", err)
	}
	cDir := filepath.Join(stateDir, "c-ovl")
	mergedDir, ovlOpts, err := drvOvl.prepareOCIStorage(cDir, oci.CachedImage{
		Ref:            "registry.local/app:v1",
		LayerDirs:      []string{pureLayer},
		LayerWhiteouts: []oci.LayerWhiteouts{{}},
	})
	if err != nil {
		t.Fatalf("prepareOCIStorage(overlay) failed: %v", err)
	}
	if ovlOpts == nil || mergedDir != filepath.Join(cDir, "overlay", "merged") {
		t.Fatalf("unexpected overlay opts=%+v mergedDir=%q", ovlOpts, mergedDir)
	}
	if len(ovlOpts.LowerDirs) != 1 || ovlOpts.LowerDirs[0] != pureLayer {
		t.Fatalf("expected zero-copy reuse of pure layer %q, got %v", pureLayer, ovlOpts.LowerDirs)
	}

	// vfs 模式将层合并到 <containerDir>/rootfs。
	drvVFS, err := NewDriver(Config{
		StateDir:      stateDir,
		StorageDriver: StorageDriverVFS,
	})
	if err != nil {
		t.Fatalf("NewDriver(vfs) failed: %v", err)
	}
	cVFSDir := filepath.Join(stateDir, "c-vfs")
	vfsRoot, vfsOpts, err := drvVFS.prepareOCIStorage(cVFSDir, oci.CachedImage{
		Ref:            "registry.local/app:v1",
		LayerDirs:      []string{pureLayer},
		LayerWhiteouts: []oci.LayerWhiteouts{{}},
	})
	if err != nil {
		t.Fatalf("prepareOCIStorage(vfs) failed: %v", err)
	}
	if vfsOpts != nil || vfsRoot != filepath.Join(cVFSDir, "rootfs") {
		t.Fatalf("unexpected vfs result opts=%+v root=%q", vfsOpts, vfsRoot)
	}
	if _, err := os.Stat(filepath.Join(vfsRoot, "bin", "hello")); err != nil {
		t.Fatalf("expected merged file in vfs rootfs: %v", err)
	}

	// prepareVolumes 在空前缀下拒绝 bind；有前缀时放行 bind 并持久化命名卷。
	if _, err := drvVFS.prepareVolumes([]domain.VolumeMount{
		{Type: domain.VolumeTypeBind, Source: bindSub, Target: "/mnt/shared"},
	}, ProcessSecurityConfig{}); !domain.IsPermanent(err) {
		t.Fatalf("bind without prefixes err = %v, want ErrPermanent", err)
	}
	prepared, err := drvOvl.prepareVolumes([]domain.VolumeMount{
		{Type: domain.VolumeTypeBind, Source: bindSub, Target: "/mnt/shared", ReadOnly: true},
		{Type: domain.VolumeTypeVolume, Name: "persist-vol", Target: "/data"},
	}, ProcessSecurityConfig{})
	if err != nil {
		t.Fatalf("prepareVolumes failed: %v", err)
	}
	if len(prepared) != 2 || !prepared[0].ReadOnly || prepared[1].ReadOnly {
		t.Fatalf("unexpected prepared mounts: %+v", prepared)
	}
	sentinel := filepath.Join(prepared[1].Source, "state.txt")
	if err := os.WriteFile(sentinel, []byte("keep-me"), 0o644); err != nil {
		t.Fatalf("write volume sentinel: %v", err)
	}

	// CleanupRootfs 删除 overlay 目录且幂等，但绝不删除 <StateDir>/volumes/<name>。
	if err := CleanupRootfs(cDir); err != nil {
		t.Fatalf("CleanupRootfs(overlay) failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(cDir, "overlay")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected overlay dir removed, stat err=%v", err)
	}
	if err := CleanupRootfs(cDir); err != nil {
		t.Fatalf("second CleanupRootfs should be idempotent, got: %v", err)
	}
	raw, err := os.ReadFile(sentinel)
	if err != nil || string(raw) != "keep-me" {
		t.Fatalf("expected named volume persisted after CleanupRootfs, raw=%q err=%v", string(raw), err)
	}
}

func seedCachedOCIImage(t *testing.T, stateDir, rawRef string, cfg oci.ImageConfig) {
	t.Helper()
	ref, err := oci.ParseReference(rawRef)
	if err != nil {
		t.Fatalf("ParseReference(%q): %v", rawRef, err)
	}
	layerHex := strings.Repeat("a", 64)
	layerDigest := "sha256:" + layerHex
	layerDir := filepath.Join(stateDir, "images", "layers", layerHex)
	if err := os.MkdirAll(filepath.Join(layerDir, "bin"), 0o755); err != nil {
		t.Fatalf("mkdir layer dir: %v", err)
	}
	if err := os.WriteFile(layerDir+".meta.json", []byte(`{}`), 0o644); err != nil {
		t.Fatalf("write layer meta: %v", err)
	}

	idx := struct {
		Ref            string          `json:"ref"`
		ManifestDigest string          `json:"manifest_digest"`
		Config         oci.ImageConfig `json:"config"`
		Layers         []string        `json:"layers"`
	}{
		Ref:            ref.String(),
		ManifestDigest: "sha256:" + strings.Repeat("b", 64),
		Config:         cfg,
		Layers:         []string{layerDigest},
	}
	idxBytes, err := json.Marshal(idx)
	if err != nil {
		t.Fatalf("marshal ref index: %v", err)
	}
	sum := sha256.Sum256([]byte(ref.String()))
	refPath := filepath.Join(stateDir, "images", "refs", hex.EncodeToString(sum[:])+".json")
	if err := os.MkdirAll(filepath.Dir(refPath), 0o755); err != nil {
		t.Fatalf("mkdir refs dir: %v", err)
	}
	if err := os.WriteFile(refPath, idxBytes, 0o644); err != nil {
		t.Fatalf("write ref index: %v", err)
	}
}

func writeSelfSignedCA(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-oci-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	pemBytes := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	caPath := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(caPath, pemBytes, 0o600); err != nil {
		t.Fatalf("write CA cert: %v", err)
	}
	return caPath
}
