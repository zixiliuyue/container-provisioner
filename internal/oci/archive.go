package oci

import (
	"archive/tar"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

const (
	// maxSymlinkHops 限制符号链接链最大展开层数，防止环状软链接或软链接炸弹耗尽 CPU。
	maxSymlinkHops = 40

	defaultMaxTotalBytes int64 = 1 << 30 // 1 GiB
	defaultMaxEntries          = 200000
	// 256 MiB 足以覆盖 defaultMaxEntries(200000) 条记录的 tar 头、填充块与 EOF 余量（200000 * 1024 ≈ 195 MiB）。
	maxStreamOverheadCap int64 = 256 << 20
)

var errArchiveStreamLimitExceeded = errors.New("archive stream exceeds maximum allowed bytes")

// ArchiveLimits 定义安全解包 tar 流的资源上限与 OCI whiteout 处理开关。
// 零值字段会自动回退到保守默认上限，防止调用方疏忽导致解压炸弹风险。
type ArchiveLimits struct {
	MaxTotalBytes   int64
	MaxFileBytes    int64
	MaxEntries      int
	HandleWhiteouts bool
}

func (l ArchiveLimits) normalized() ArchiveLimits {
	out := l
	if out.MaxTotalBytes <= 0 {
		out.MaxTotalBytes = defaultMaxTotalBytes
	}
	if out.MaxFileBytes <= 0 {
		out.MaxFileBytes = out.MaxTotalBytes
	}
	if out.MaxEntries <= 0 {
		out.MaxEntries = defaultMaxEntries
	}
	return out
}

// ExtractResult 返回解包过程中捕获到的 OCI whiteout 元数据（相对目标根目录的清理路径）。
// 仅在 ArchiveLimits.HandleWhiteouts 为 true 时填充。
type ExtractResult struct {
	Whiteouts  []string
	OpaqueDirs []string
}

// DirModeEntry 记录待在全部子项写入完成后逆序恢复的目录权限。
type DirModeEntry struct {
	Path string
	Mode os.FileMode
}

type boundedReader struct {
	r         io.Reader
	remaining int64
}

func (b *boundedReader) Read(p []byte) (int, error) {
	if b.remaining <= 0 {
		// 仅多探测 1 字节以区分“恰好读完上限”与“超出上限”。
		var probe [1]byte
		n, err := b.r.Read(probe[:])
		if n > 0 {
			return 0, domain.MarkPermanent(errArchiveStreamLimitExceeded)
		}
		return 0, err
	}
	if int64(len(p)) > b.remaining {
		p = p[:b.remaining]
	}
	n, err := b.r.Read(p)
	b.remaining -= int64(n)
	return n, err
}

func computeStreamLimit(limits ArchiveLimits) int64 {
	overhead := int64(limits.MaxEntries) * 1024
	if overhead <= 0 || overhead > maxStreamOverheadCap {
		overhead = maxStreamOverheadCap
	}
	if limits.MaxTotalBytes > math.MaxInt64-overhead {
		return math.MaxInt64
	}
	return limits.MaxTotalBytes + overhead
}

// ExtractTarSafe 将 tar 流安全解包至 dstDir，统一防御 tar-slip、绝对/多级软链接逃逸、
// 硬链接越界、setuid/setgid 提权位残留与解压炸弹；HandleWhiteouts 为 true 时拦截并记录
// OCI `.wh.<name>` / `.wh..wh..opq` 标记而不向层目录写入真实 `.wh.*` 文件。
func ExtractTarSafe(r io.Reader, dstDir string, limits ArchiveLimits) (ExtractResult, error) {
	var res ExtractResult
	if r == nil {
		return res, domain.MarkPermanent(errors.New("archive reader must not be nil"))
	}
	if strings.TrimSpace(dstDir) == "" {
		return res, domain.MarkPermanent(errors.New("destination directory must not be empty"))
	}
	lim := limits.normalized()

	br := &boundedReader{r: r, remaining: computeStreamLimit(lim)}
	tr := tar.NewReader(br)
	var dirModes []DirModeEntry
	var createdSymlinks []string
	var totalFileBytes int64
	entries := 0

	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			if errors.Is(err, tar.ErrHeader) {
				return res, domain.MarkPermanent(fmt.Errorf("read tar entry: %w", err))
			}
			return res, fmt.Errorf("read tar entry: %w", err)
		}
		// 跳过 PAX 扩展头（archive/tar 内部通常已消费，此处兜底）。
		if hdr.Typeflag == tar.TypeXHeader || hdr.Typeflag == tar.TypeXGlobalHeader {
			continue
		}

		entries++
		if entries > lim.MaxEntries {
			return res, domain.MarkPermanent(fmt.Errorf("archive exceeds max entry count (%d)", lim.MaxEntries))
		}

		cleanRel, skip, err := ValidateArchivePath(hdr.Name)
		if err != nil {
			return res, err
		}
		if skip {
			continue
		}

		if lim.HandleWhiteouts {
			handled, err := handleWhiteoutEntry(dstDir, cleanRel, hdr, &res)
			if err != nil {
				return res, err
			}
			if handled {
				continue
			}
		}

		dstPath := filepath.Join(dstDir, cleanRel)
		// 必须通过 hdr.FileInfo().Mode() 将 POSIX tar mode 位（如 sticky 0o1000）转换为 Go os.FileMode，
		// 直接对 hdr.Mode 做 os.ModeSticky 掩码会丢失 sticky 位；同时剥离 setuid/setgid 防止提权残留。
		mode := hdr.FileInfo().Mode() & (os.ModePerm | os.ModeSticky)

		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := EnsureSafeDir(dstDir, cleanRel); err != nil {
				return res, err
			}
			dirModes = append(dirModes, DirModeEntry{Path: dstPath, Mode: mode})
		case tar.TypeReg, tar.TypeRegA:
			if hdr.Size < 0 {
				return res, domain.MarkPermanent(fmt.Errorf("negative file size %d for %q", hdr.Size, hdr.Name))
			}
			if hdr.Size > lim.MaxFileBytes {
				return res, domain.MarkPermanent(fmt.Errorf("archive file %q exceeds max file bytes (%d > %d)", hdr.Name, hdr.Size, lim.MaxFileBytes))
			}
			remaining := lim.MaxTotalBytes - totalFileBytes
			if hdr.Size > remaining {
				return res, domain.MarkPermanent(fmt.Errorf("archive exceeds max total bytes (%d)", lim.MaxTotalBytes))
			}
			fileCap := lim.MaxFileBytes
			if remaining < fileCap {
				fileCap = remaining
			}
			if err := EnsureSafeDir(dstDir, filepath.Dir(cleanRel)); err != nil {
				return res, err
			}
			written, err := writeRegularFileLimited(dstPath, tr, mode, fileCap)
			if err != nil {
				return res, err
			}
			totalFileBytes += written
		case tar.TypeSymlink:
			if err := ValidateSymlinkTarget(cleanRel, hdr.Linkname); err != nil {
				return res, err
			}
			if err := EnsureSafeDir(dstDir, filepath.Dir(cleanRel)); err != nil {
				return res, err
			}
			if err := os.Symlink(hdr.Linkname, dstPath); err != nil {
				return res, fmt.Errorf("create symlink %s -> %s: %w", dstPath, hdr.Linkname, err)
			}
			createdSymlinks = append(createdSymlinks, cleanRel)
		case tar.TypeLink:
			linkRel, linkSkip, err := ValidateArchivePath(hdr.Linkname)
			if err != nil || linkSkip {
				return res, domain.MarkPermanent(fmt.Errorf("invalid hardlink target %q for %q", hdr.Linkname, hdr.Name))
			}
			if err := EnsureSafeNoSymlinkAncestors(dstDir, filepath.Dir(linkRel)); err != nil {
				return res, err
			}
			linkSrc := filepath.Join(dstDir, linkRel)
			srcInfo, err := os.Lstat(linkSrc)
			if err != nil {
				return res, fmt.Errorf("stat hardlink target %s: %w", linkRel, err)
			}
			if srcInfo.Mode()&os.ModeSymlink != 0 {
				return res, domain.MarkPermanent(fmt.Errorf("refusing hardlink to symlink %s", linkRel))
			}
			if !srcInfo.Mode().IsRegular() {
				return res, domain.MarkPermanent(fmt.Errorf("refusing hardlink to non-regular file %s", linkRel))
			}
			if err := EnsureSafeDir(dstDir, filepath.Dir(cleanRel)); err != nil {
				return res, err
			}
			if err := os.Link(linkSrc, dstPath); err != nil {
				return res, fmt.Errorf("create hardlink %s -> %s: %w", dstPath, linkSrc, err)
			}
		default:
			return res, domain.MarkPermanent(fmt.Errorf("unsupported tar entry type %q for %s", hdr.Typeflag, hdr.Name))
		}
	}

	// 所有条目落地后再沿虚拟根展开校验多级符号链接链（覆盖乱序条目，例如先 esc 后 a/sub）。
	if err := VerifySymlinksWithinRoot(dstDir, createdSymlinks); err != nil {
		return res, err
	}
	if err := ApplyDirModesReverse(dirModes); err != nil {
		return res, err
	}
	return res, nil
}

// handleWhiteoutEntry 识别并吞掉 OCI 层中的 whiteout 标记文件，避免在磁盘上残留 `.wh.*` 文件。
func handleWhiteoutEntry(dstDir, cleanRel string, hdr *tar.Header, res *ExtractResult) (bool, error) {
	base := filepath.Base(cleanRel)
	if !strings.HasPrefix(base, ".wh.") {
		return false, nil
	}
	if hdr.Typeflag != tar.TypeReg && hdr.Typeflag != tar.TypeRegA {
		return true, domain.MarkPermanent(fmt.Errorf("whiteout entry %q must be a regular file", hdr.Name))
	}
	parentRel := filepath.Dir(cleanRel)
	if err := checkNoExistingSymlinkAncestors(dstDir, parentRel); err != nil {
		return true, err
	}
	if base == ".wh..wh..opq" {
		res.OpaqueDirs = append(res.OpaqueDirs, filepath.Clean(parentRel))
		return true, nil
	}
	// AUFS 内部元数据（如 .wh..wh.aufs/.wh..wh.plnk）仅跳过不写入目标层，也不记作普通删除目标。
	if strings.HasPrefix(base, ".wh..wh.") {
		return true, nil
	}
	targetName := strings.TrimPrefix(base, ".wh.")
	if targetName == "" || targetName == "." || targetName == ".." {
		return true, domain.MarkPermanent(fmt.Errorf("invalid whiteout entry %q", hdr.Name))
	}
	res.Whiteouts = append(res.Whiteouts, filepath.Clean(filepath.Join(parentRel, targetName)))
	return true, nil
}

// ValidateArchivePath 严格拒绝绝对路径、NUL 字节与任何含 ".." 段的条目，防止 tar-slip 目录穿越覆盖宿主机文件。
func ValidateArchivePath(raw string) (cleanRel string, skip bool, err error) {
	if raw == "" || raw == "." || raw == "./" {
		return ".", true, nil
	}
	if strings.ContainsRune(raw, 0) {
		return "", false, domain.MarkPermanent(fmt.Errorf("archive path contains NUL byte: %q", raw))
	}
	if strings.HasPrefix(raw, "/") {
		return "", false, domain.MarkPermanent(fmt.Errorf("archive path must be relative: %q", raw))
	}
	trimmed := strings.TrimSuffix(raw, "/")
	for _, seg := range strings.Split(trimmed, "/") {
		if seg == ".." {
			return "", false, domain.MarkPermanent(fmt.Errorf("archive path traversal rejected: %q", raw))
		}
	}
	cleaned := filepath.Clean(trimmed)
	if cleaned == "." {
		return ".", true, nil
	}
	if filepath.IsAbs(cleaned) || cleaned == ".." || strings.HasPrefix(cleaned, ".."+string(filepath.Separator)) {
		return "", false, domain.MarkPermanent(fmt.Errorf("archive path escapes rootfs: %q", raw))
	}
	return cleaned, false, nil
}

// ValidateSymlinkTarget 拒绝绝对软链接及解析后超出 rootfs 根目录的相对软链接，避免解压阶段越界读写宿主机。
func ValidateSymlinkTarget(linkRelPath, target string) error {
	if target == "" {
		return domain.MarkPermanent(fmt.Errorf("empty symlink target for %q", linkRelPath))
	}
	if strings.ContainsRune(target, 0) {
		return domain.MarkPermanent(fmt.Errorf("symlink target contains NUL byte for %q", linkRelPath))
	}
	if strings.HasPrefix(target, "/") {
		return domain.MarkPermanent(fmt.Errorf("absolute symlink target rejected: %q -> %q", linkRelPath, target))
	}
	resolved := filepath.Clean(filepath.Join(filepath.Dir(linkRelPath), target))
	if filepath.IsAbs(resolved) || resolved == ".." || strings.HasPrefix(resolved, ".."+string(filepath.Separator)) {
		return domain.MarkPermanent(fmt.Errorf("symlink escapes rootfs: %q -> %q", linkRelPath, target))
	}
	return nil
}

// VerifySymlinksWithinRoot 在 rootfs 全部目录与软链接落地后，模拟内核逐路径组件展开每个软链接链：
// 单条词法检查无法识别多级跳转（例如 a/sub -> .. 与 esc -> a/sub/..，或 b -> a 与 a -> /etc）。
// 展开全程仅以 os.Lstat/os.Readlink 操作无软链接的 curParts 路径，并限制最大跳转数防环状死循环或软链接炸弹。
func VerifySymlinksWithinRoot(rootDir string, links []string) error {
	for _, linkRel := range links {
		if err := resolveSymlinkChainWithinRoot(rootDir, linkRel); err != nil {
			return err
		}
	}
	return nil
}

func resolveSymlinkChainWithinRoot(rootDir, linkRel string) error {
	var curParts []string
	pending := strings.Split(filepath.ToSlash(linkRel), "/")
	hops := 0

	for len(pending) > 0 {
		seg := pending[0]
		pending = pending[1:]
		if seg == "" || seg == "." {
			continue
		}
		if seg == ".." {
			// 在虚拟根目录再次遇到 ".." 表示任意中间步骤已越出 rootDir 边界，必须立即拦截。
			if len(curParts) == 0 {
				return domain.MarkPermanent(fmt.Errorf("symlink chain escapes rootfs: %q", linkRel))
			}
			curParts = curParts[:len(curParts)-1]
			continue
		}

		nextParts := make([]string, len(curParts)+1)
		copy(nextParts, curParts)
		nextParts[len(curParts)] = seg
		diskPath := filepath.Join(append([]string{rootDir}, nextParts...)...)

		info, err := os.Lstat(diskPath)
		if errors.Is(err, os.ErrNotExist) {
			// 目标暂不存在时继续检查后续路径段，避免 "a/sub/../missing" 这类悬空越界链漏检。
			curParts = nextParts
			continue
		}
		if err != nil {
			return fmt.Errorf("lstat symlink chain %q at %s: %w", linkRel, diskPath, err)
		}
		if info.Mode()&os.ModeSymlink == 0 {
			curParts = nextParts
			continue
		}

		hops++
		if hops > maxSymlinkHops {
			return domain.MarkPermanent(fmt.Errorf("symlink loop or too many hops (%d) resolving %q", maxSymlinkHops, linkRel))
		}
		target, err := os.Readlink(diskPath)
		if err != nil {
			return fmt.Errorf("readlink %s while verifying %q: %w", diskPath, linkRel, err)
		}
		if target == "" {
			return domain.MarkPermanent(fmt.Errorf("empty symlink target at %s while verifying %q", diskPath, linkRel))
		}
		if strings.HasPrefix(target, "/") {
			return domain.MarkPermanent(fmt.Errorf("absolute symlink target rejected in chain %q: %q", linkRel, target))
		}
		// 保持 curParts 指向软链接所在父目录，将展开后的目标段插到待解析队首，与 POSIX 逐段解析语义一致。
		expanded := strings.Split(filepath.ToSlash(target), "/")
		pending = append(expanded, pending...)
	}
	return nil
}

// EnsureSafeDir 逐级创建目录并拒绝穿过已存在的软链接父目录，防备“先建软链接再往其下写文件”的组合穿越攻击。
func EnsureSafeDir(rootDir, relDir string) error {
	if relDir == "" || relDir == "." {
		return nil
	}
	cur := rootDir
	for _, seg := range strings.Split(relDir, string(filepath.Separator)) {
		if seg == "" || seg == "." {
			continue
		}
		if seg == ".." {
			return domain.MarkPermanent(fmt.Errorf("invalid parent segment in %q", relDir))
		}
		cur = filepath.Join(cur, seg)
		info, err := os.Lstat(cur)
		if errors.Is(err, os.ErrNotExist) {
			if err := os.Mkdir(cur, 0o755); err != nil {
				return fmt.Errorf("mkdir %s: %w", cur, err)
			}
			continue
		}
		if err != nil {
			return fmt.Errorf("lstat %s: %w", cur, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return domain.MarkPermanent(fmt.Errorf("refusing to traverse symlink parent %s", cur))
		}
		if !info.IsDir() {
			return domain.MarkPermanent(fmt.Errorf("parent path is not a directory: %s", cur))
		}
	}
	return nil
}

// EnsureSafeNoSymlinkAncestors 要求 relDir 的每一级祖先均已存在且不是符号链接（用于硬链接源校验）。
func EnsureSafeNoSymlinkAncestors(rootDir, relDir string) error {
	if relDir == "" || relDir == "." {
		return nil
	}
	cur := rootDir
	for _, seg := range strings.Split(relDir, string(filepath.Separator)) {
		if seg == "" || seg == "." {
			continue
		}
		cur = filepath.Join(cur, seg)
		info, err := os.Lstat(cur)
		if err != nil {
			return fmt.Errorf("lstat ancestor %s: %w", cur, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return domain.MarkPermanent(fmt.Errorf("refusing symlink ancestor %s", cur))
		}
	}
	return nil
}

// checkNoExistingSymlinkAncestors 检查已存在的祖先路径不含符号链接，同时允许稀疏 OCI 层中父目录尚未显式创建。
func checkNoExistingSymlinkAncestors(rootDir, relDir string) error {
	if relDir == "" || relDir == "." {
		return nil
	}
	cur := rootDir
	for _, seg := range strings.Split(relDir, string(filepath.Separator)) {
		if seg == "" || seg == "." {
			continue
		}
		cur = filepath.Join(cur, seg)
		info, err := os.Lstat(cur)
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("lstat ancestor %s: %w", cur, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return domain.MarkPermanent(fmt.Errorf("refusing symlink ancestor %s", cur))
		}
		if !info.IsDir() {
			return domain.MarkPermanent(fmt.Errorf("parent path is not a directory: %s", cur))
		}
	}
	return nil
}

// ApplyDirModesReverse 在所有子项写入完成后逆序设置目录权限，避免只读目录阻断后续子文件创建，
// 同时绕开 umask 以准确保留 /tmp 的 sticky 位。
func ApplyDirModesReverse(entries []DirModeEntry) error {
	for i := len(entries) - 1; i >= 0; i-- {
		if err := os.Chmod(entries[i].Path, entries[i].Mode); err != nil {
			return fmt.Errorf("chmod dir %s: %w", entries[i].Path, err)
		}
	}
	return nil
}

// WriteRegularFileFromReader 使用 O_NOFOLLOW 写入普通文件并通过打开的 fd 显式设置权限，
// 防止覆盖已有软链接以及 umask 裁切或基于路径 chmod 的 TOCTOU 竞争。
func WriteRegularFileFromReader(dst string, r io.Reader, mode os.FileMode) error {
	_, err := writeRegularFileLimited(dst, r, mode, -1)
	return err
}

func writeRegularFileLimited(dst string, r io.Reader, mode os.FileMode, maxBytes int64) (int64, error) {
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC|syscall.O_NOFOLLOW, mode)
	if err != nil {
		return 0, fmt.Errorf("create file %s: %w", dst, err)
	}
	src := r
	if maxBytes >= 0 {
		src = io.LimitReader(r, maxBytes+1)
	}
	written, err := io.Copy(out, src)
	if err != nil {
		_ = out.Close()
		_ = os.Remove(dst)
		return 0, fmt.Errorf("write file %s: %w", dst, err)
	}
	if maxBytes >= 0 && written > maxBytes {
		_ = out.Close()
		_ = os.Remove(dst)
		return 0, domain.MarkPermanent(fmt.Errorf("archive exceeds max allowed bytes (%d)", maxBytes))
	}
	// 通过已打开的 fd 显式 chmod，既消除 umask 对可执行位的裁切，也避免基于路径的 TOCTOU 竞争。
	if err := out.Chmod(mode); err != nil {
		_ = out.Close()
		_ = os.Remove(dst)
		return 0, fmt.Errorf("chmod file %s: %w", dst, err)
	}
	if err := out.Close(); err != nil {
		_ = os.Remove(dst)
		return 0, fmt.Errorf("close file %s: %w", dst, err)
	}
	return written, nil
}
