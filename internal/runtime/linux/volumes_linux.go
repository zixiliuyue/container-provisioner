//go:build linux

package linux

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"

	"golang.org/x/sys/unix"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/oci"
)

const (
	// StorageDriverAuto 在 Linux 上默认解析为 OverlayFS；若内核不支持则直接 Fail-Closed，绝不静默降级至 vfs。
	StorageDriverAuto = "auto"
	// StorageDriverOverlay 使用 Linux 原生 OverlayFS 分层挂载容器根文件系统。
	StorageDriverOverlay = "overlay"
	// StorageDriverVFS 将 OCI 镜像层拷贝合并为独立目录（用于不支持 OverlayFS 的受限环境）。
	StorageDriverVFS = "vfs"

	volumesDirName         = "volumes"
	overlayLayersDirName   = "overlay-layers"
	overlayReadySuffix     = ".ready"
	overlayTmpDirPrefix    = ".ovl-tmp-"
	overlayMarkerTmpPrefix = ".ovl-marker-"
	overlayOpaqueXattr     = "trusted.overlay.opaque"
)

// volumeNamePattern 与 domain 层命名卷校验规则保持一致，防御直接调用 EnsureNamedVolume 时的路径穿越。
var volumeNamePattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$`)

// PreparedMount 描述已通过宿主机白名单或命名卷初始化校验、待在 PivotRootAndMount 中绑定的单条挂载项。
type PreparedMount struct {
	Source   string `json:"source"`
	Target   string `json:"target"`
	ReadOnly bool   `json:"read_only,omitempty"`
}

// OverlayMountConfig 保存容器 OverlayFS 挂载所需的目录配置；LowerDirs 按 OCI bottom-up 顺序存放。
type OverlayMountConfig struct {
	LowerDirs []string `json:"lower_dirs"`
	UpperDir  string   `json:"upper_dir"`
	WorkDir   string   `json:"work_dir"`
	MergedDir string   `json:"merged_dir"`
}

type overlayMaterializeOps struct {
	checkCaps func(bits ...uint) error
	mknod     func(path string, mode uint32, dev int) error
	setxattr  func(path string, attr string, data []byte, flags int) error
}

func defaultOverlayMaterializeOps() overlayMaterializeOps {
	return overlayMaterializeOps{
		checkCaps: CheckEffectiveCapabilities,
		mknod:     unix.Mknod,
		setxattr:  unix.Setxattr,
	}
}

// ValidateStorageDriver 校验并规整存储驱动配置，仅允许 auto（空值同义）、overlay 与 vfs。
func ValidateStorageDriver(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", StorageDriverAuto:
		return StorageDriverAuto, nil
	case StorageDriverOverlay:
		return StorageDriverOverlay, nil
	case StorageDriverVFS:
		return StorageDriverVFS, nil
	default:
		return "", domain.MarkPermanent(fmt.Errorf("unsupported storage driver %q (supported: auto, overlay, vfs)", raw))
	}
}

// BuildOverlayMountData 构造 Linux OverlayFS mount(2) options 字符串。
// 输入 lowerDirs 遵循 oci.CachedImage.LayerDirs 的 bottom-up 顺序（[base, ..., top]），
// 输出时反转为内核要求的 top-to-bottom 顺序（lowerdir=top:...:base），并拒绝可注入选项的特殊字符。
func BuildOverlayMountData(lowerDirs []string, upperDir, workDir string) (string, error) {
	if len(lowerDirs) == 0 {
		return "", domain.MarkPermanent(errors.New("overlay lowerDirs must not be empty"))
	}
	if err := validateOverlayOptionPath("upperdir", upperDir); err != nil {
		return "", err
	}
	if err := validateOverlayOptionPath("workdir", workDir); err != nil {
		return "", err
	}

	reversed := make([]string, len(lowerDirs))
	for i := range lowerDirs {
		p := lowerDirs[len(lowerDirs)-1-i]
		if err := validateOverlayOptionPath(fmt.Sprintf("lowerdir[%d]", i), p); err != nil {
			return "", err
		}
		reversed[i] = p
	}
	return fmt.Sprintf("lowerdir=%s,upperdir=%s,workdir=%s", strings.Join(reversed, ":"), upperDir, workDir), nil
}

func validateOverlayOptionPath(label, p string) error {
	if strings.TrimSpace(p) == "" {
		return domain.MarkPermanent(fmt.Errorf("overlay %s path must not be empty", label))
	}
	// ',' 分隔挂载选项、':' 分隔 lowerdir 层、换行/引号/NUL 可能破坏选项解析或诊断日志。
	if strings.ContainsAny(p, ",:\n\r\"\x00") {
		return domain.MarkPermanent(fmt.Errorf("overlay %s path %q contains forbidden character", label, p))
	}
	return nil
}

// ValidateBindSource 校验宿主机 Bind 挂载源路径：
//  1. 必须显式配置非空 allowedPrefixes（默认全拒）；
//  2. 拒绝相对路径、包含 ".." 段、根路径 "/"、不存在路径与非目录；
//  3. 对源路径与每个白名单前缀同时执行 EvalSymlinks 后用 filepath.Rel 判断包含关系，
//     阻断符号链接逃逸与兄弟前缀绕过（如 /allow-evil），同时兼容前缀自身含符号链接（如 /tmp）。
func ValidateBindSource(rawSrc string, allowedPrefixes []string) (string, error) {
	if strings.TrimSpace(rawSrc) == "" || strings.ContainsRune(rawSrc, 0) {
		return "", domain.MarkPermanent(fmt.Errorf("bind source %q must not be empty or contain NUL", rawSrc))
	}
	if !filepath.IsAbs(rawSrc) {
		return "", domain.MarkPermanent(fmt.Errorf("bind source %q must be an absolute path", rawSrc))
	}
	if hasDotDotSegmentRaw(rawSrc) {
		return "", domain.MarkPermanent(fmt.Errorf("bind source %q must not contain '..' segment", rawSrc))
	}
	if filepath.Clean(rawSrc) == "/" {
		return "", domain.MarkPermanent(errors.New("bind source must not be '/'"))
	}

	var prefixes []string
	for _, rawPrefix := range allowedPrefixes {
		p := strings.TrimSpace(rawPrefix)
		if p == "" {
			continue
		}
		if !filepath.IsAbs(p) || strings.ContainsRune(p, 0) {
			return "", domain.MarkPermanent(fmt.Errorf("invalid volume allowed prefix %q", rawPrefix))
		}
		// 拦截 "/" 与 "///" 等规整后为根路径的白名单项，防止宿主机根目录被意外放行。
		if filepath.Clean(p) == "/" {
			return "", domain.MarkPermanent(fmt.Errorf("volume allowed prefix %q must not be '/'", rawPrefix))
		}
		prefixes = append(prefixes, p)
	}
	if len(prefixes) == 0 {
		return "", domain.MarkPermanent(errors.New("bind mounts are disabled: no volume allowed prefixes configured"))
	}

	resolvedSrc, err := filepath.EvalSymlinks(filepath.Clean(rawSrc))
	if err != nil {
		return "", domain.MarkPermanent(fmt.Errorf("resolve bind source %q: %w", rawSrc, err))
	}
	srcInfo, err := os.Stat(resolvedSrc)
	if err != nil {
		return "", domain.MarkPermanent(fmt.Errorf("stat bind source %q: %w", resolvedSrc, err))
	}
	if !srcInfo.IsDir() {
		return "", domain.MarkPermanent(fmt.Errorf("bind source %q must be a directory", rawSrc))
	}
	if resolvedSrc == "/" {
		return "", domain.MarkPermanent(errors.New("resolved bind source must not be '/'"))
	}

	// 先全量解析并校验所有白名单前缀，确保即使列表前部已有合法前缀命中，后续指向 "/" 的符号链接前缀仍会永久拒绝。
	var resolvedPrefixes []string
	for _, prefix := range prefixes {
		resolvedPrefix, err := filepath.EvalSymlinks(filepath.Clean(prefix))
		if err != nil {
			continue
		}
		// 防止符号链接白名单前缀解析到 "/"（例如 /link-to-root -> /），直接永久失败阻断整宿主机暴露。
		if resolvedPrefix == "/" {
			return "", domain.MarkPermanent(fmt.Errorf("resolved volume allowed prefix %q must not be '/'", prefix))
		}
		prefixInfo, err := os.Stat(resolvedPrefix)
		if err != nil || !prefixInfo.IsDir() {
			continue
		}
		resolvedPrefixes = append(resolvedPrefixes, resolvedPrefix)
	}
	for _, resolvedPrefix := range resolvedPrefixes {
		rel, err := filepath.Rel(resolvedPrefix, resolvedSrc)
		if err != nil {
			continue
		}
		if rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel) {
			return resolvedSrc, nil
		}
	}

	return "", domain.MarkPermanent(fmt.Errorf("bind source %q (resolved %q) is outside allowed prefixes", rawSrc, resolvedSrc))
}

// EnsureNamedVolume 确保持久化命名卷目录 `<volRoot>/<name>` 存在并返回其绝对路径。
// 仅在目录首次全新创建且 `uid > 0 && writable` 时执行 Chown，严禁修改既有卷或只读卷属主。
func EnsureNamedVolume(volRoot, name string, uid, gid int, writable bool, mu *sync.Mutex) (string, error) {
	return ensureNamedVolume(volRoot, name, uid, gid, writable, mu, os.Chown)
}

func ensureNamedVolume(volRoot, name string, uid, gid int, writable bool, mu *sync.Mutex, chownFn func(path string, uid, gid int) error) (string, error) {
	if strings.TrimSpace(volRoot) == "" {
		return "", domain.MarkPermanent(errors.New("volume root directory must not be empty"))
	}
	if !volumeNamePattern.MatchString(name) {
		return "", domain.MarkPermanent(fmt.Errorf("invalid volume name %q", name))
	}
	absRoot, err := filepath.Abs(volRoot)
	if err != nil {
		return "", fmt.Errorf("resolve volume root %s: %w", volRoot, err)
	}

	if mu != nil {
		mu.Lock()
		defer mu.Unlock()
	}

	if err := os.MkdirAll(absRoot, 0o755); err != nil {
		return "", fmt.Errorf("create volume root %s: %w", absRoot, err)
	}
	rootInfo, err := os.Lstat(absRoot)
	if err != nil {
		return "", fmt.Errorf("lstat volume root %s: %w", absRoot, err)
	}
	if rootInfo.Mode()&os.ModeSymlink != 0 || !rootInfo.IsDir() {
		return "", domain.MarkPermanent(fmt.Errorf("volume root %s must be a real directory", absRoot))
	}

	volPath := filepath.Join(absRoot, name)
	info, err := os.Lstat(volPath)
	if err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return "", domain.MarkPermanent(fmt.Errorf("volume path %s is not a real directory", volPath))
		}
		// 既有卷直接复用且绝不重新 Chown，防止跨容器或重启时破坏已有文件属主。
		return volPath, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("lstat volume %s: %w", volPath, err)
	}

	if err := os.Mkdir(volPath, 0o755); err != nil {
		return "", fmt.Errorf("create volume %s: %w", volPath, err)
	}
	if uid > 0 && writable {
		if err := chownFn(volPath, uid, gid); err != nil {
			// 回滚删掉全新空目录，避免下次重试误将其视为已存在卷而跳过 chown。
			_ = os.Remove(volPath)
			return "", fmt.Errorf("chown new volume %s to %d:%d: %w", volPath, uid, gid, err)
		}
	}
	return volPath, nil
}

// ResolveContainerMountTarget 在容器根文件系统 absRoot 内逐段无符号链接地解析/创建挂载目标目录。
// 任意已存在的父级或叶节点为符号链接、非目录，或目标落在受保护内核路径（/、/tmp、/proc*、/sys*、/dev*）时，
// 均以 ErrPermanent 拒绝，防止挂载穿透至宿主机或覆盖容器核心伪文件系统。
func ResolveContainerMountTarget(rootfsDir, relTarget string) (string, error) {
	if strings.TrimSpace(rootfsDir) == "" {
		return "", domain.MarkPermanent(errors.New("rootfsDir must not be empty"))
	}
	if strings.TrimSpace(relTarget) == "" || strings.ContainsRune(relTarget, 0) {
		return "", domain.MarkPermanent(fmt.Errorf("mount target %q must not be empty or contain NUL", relTarget))
	}
	if hasDotDotSegmentRaw(relTarget) {
		return "", domain.MarkPermanent(fmt.Errorf("mount target %q must not contain '..' segment", relTarget))
	}

	cleanTarget := path.Clean("/" + strings.TrimPrefix(strings.TrimSpace(relTarget), "/"))
	if isForbiddenMountTargetPath(cleanTarget) {
		return "", domain.MarkPermanent(fmt.Errorf("mount target %q is forbidden", relTarget))
	}

	absRoot, err := filepath.Abs(rootfsDir)
	if err != nil {
		return "", fmt.Errorf("resolve rootfsDir %s: %w", rootfsDir, err)
	}
	rootInfo, err := os.Stat(absRoot)
	if err != nil {
		return "", fmt.Errorf("stat rootfsDir %s: %w", absRoot, err)
	}
	if !rootInfo.IsDir() {
		return "", domain.MarkPermanent(fmt.Errorf("rootfsDir %s is not a directory", absRoot))
	}

	cur := absRoot
	for _, seg := range strings.Split(strings.TrimPrefix(cleanTarget, "/"), "/") {
		if seg == "" || seg == "." {
			continue
		}
		if seg == ".." {
			return "", domain.MarkPermanent(fmt.Errorf("mount target %q traversal rejected", relTarget))
		}
		cur = filepath.Join(cur, seg)
		info, err := os.Lstat(cur)
		if errors.Is(err, os.ErrNotExist) {
			if err := os.Mkdir(cur, 0o755); err != nil {
				return "", fmt.Errorf("create mount target dir %s: %w", cur, err)
			}
			continue
		}
		if err != nil {
			return "", fmt.Errorf("lstat mount target %s: %w", cur, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return "", domain.MarkPermanent(fmt.Errorf("refusing symlink component %s while resolving mount target %q", cur, relTarget))
		}
		if !info.IsDir() {
			return "", domain.MarkPermanent(fmt.Errorf("mount target component %s is not a directory", cur))
		}
	}

	rel, err := filepath.Rel(absRoot, cur)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", domain.MarkPermanent(fmt.Errorf("resolved mount target %q escapes rootfs %q", cur, absRoot))
	}
	return cur, nil
}

// isForbiddenMountTargetPath 拦截根路径、精确 /tmp 及内核伪文件系统（允许 /tmp/<subdir>）。
func isForbiddenMountTargetPath(cleanTarget string) bool {
	if cleanTarget == "/" || cleanTarget == "." || cleanTarget == "/tmp" {
		return true
	}
	for _, prefix := range []string{"/proc", "/sys", "/dev"} {
		if cleanTarget == prefix || strings.HasPrefix(cleanTarget, prefix+"/") {
			return true
		}
	}
	return false
}

// hasDotDotSegmentRaw 在执行 Clean 前检查原始路径是否包含 ".." 段，兼容 '/' 与系统分隔符。
func hasDotDotSegmentRaw(raw string) bool {
	for _, seg := range strings.Split(strings.ReplaceAll(raw, `\`, "/"), "/") {
		if seg == ".." {
			return true
		}
	}
	return false
}

// materializeOverlayLayer 为含 whiteout 元数据的 OCI 只读层构建 OverlayFS 兼容副本；
// 不含任何 whiteout 的层直接零拷贝返回原层目录。
func materializeOverlayLayer(overlayRoot, pureLayerDir string, wo oci.LayerWhiteouts, mu *sync.Mutex) (string, error) {
	return materializeOverlayLayerWithOps(overlayRoot, pureLayerDir, wo, mu, defaultOverlayMaterializeOps())
}

func materializeOverlayLayerWithOps(overlayRoot, pureLayerDir string, wo oci.LayerWhiteouts, mu *sync.Mutex, ops overlayMaterializeOps) (string, error) {
	if len(wo.Deleted) == 0 && len(wo.OpaqueDirs) == 0 {
		return pureLayerDir, nil
	}
	if strings.TrimSpace(overlayRoot) == "" {
		return "", domain.MarkPermanent(errors.New("overlay layers root directory must not be empty"))
	}
	key := filepath.Base(filepath.Clean(pureLayerDir))
	if key == "" || key == "." || key == ".." || strings.ContainsAny(key, "/\\,:\n\r\"\x00") {
		return "", domain.MarkPermanent(fmt.Errorf("invalid overlay layer key derived from %q", pureLayerDir))
	}

	absOverlayRoot, err := filepath.Abs(overlayRoot)
	if err != nil {
		return "", fmt.Errorf("resolve overlay layers root %s: %w", overlayRoot, err)
	}
	finalDir := filepath.Join(absOverlayRoot, key)
	markerPath := finalDir + overlayReadySuffix
	digest, err := whiteoutsDigest(wo)
	if err != nil {
		return "", fmt.Errorf("compute whiteouts digest for %s: %w", key, err)
	}

	if mu != nil {
		mu.Lock()
		defer mu.Unlock()
	}

	if err := os.MkdirAll(absOverlayRoot, 0o755); err != nil {
		return "", fmt.Errorf("create overlay layers root %s: %w", absOverlayRoot, err)
	}
	if isOverlayLayerReady(finalDir, markerPath, digest) {
		return finalDir, nil
	}

	// 仅在实际需要物化 whiteout 节点或 opaque xattr 时校验内核能力：
	// Deleted 可能生成 char(0,0) 设备节点（CAP_MKNOD），若同层重建为目录或含 OpaqueDirs 则需 trusted.* xattr（CAP_SYS_ADMIN）。
	var reqCaps []uint
	if len(wo.Deleted) > 0 {
		reqCaps = append(reqCaps, unix.CAP_MKNOD, unix.CAP_SYS_ADMIN)
	} else {
		reqCaps = append(reqCaps, unix.CAP_SYS_ADMIN)
	}
	if ops.checkCaps == nil {
		ops.checkCaps = CheckEffectiveCapabilities
	}
	if err := ops.checkCaps(reqCaps...); err != nil {
		return "", err
	}

	tmpDir, err := os.MkdirTemp(absOverlayRoot, overlayTmpDirPrefix+"*")
	if err != nil {
		return "", fmt.Errorf("create temp overlay layer dir: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = os.RemoveAll(tmpDir)
		}
	}()

	dirModes := make(map[string]os.FileMode)
	if err := copyPureLayerForOverlay(pureLayerDir, tmpDir, "", dirModes); err != nil {
		return "", err
	}
	if err := applyOverlayWhiteouts(tmpDir, wo, ops); err != nil {
		return "", err
	}
	if err := restoreOverlayDirModes(tmpDir, dirModes); err != nil {
		return "", err
	}
	// MkdirTemp 默认权限为 0700，提交前设为 0755 以免容器内非 root 进程无法遍历层根目录。
	if err := os.Chmod(tmpDir, 0o755); err != nil {
		return "", fmt.Errorf("chmod overlay layer root %s: %w", key, err)
	}

	// 清理上次未完成提交的残余目录或旧标记（若存在）。
	if err := removeOverlayEntryNoFollow(finalDir); err != nil {
		return "", fmt.Errorf("clean stale overlay layer %s: %w", finalDir, err)
	}
	if err := os.Remove(markerPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("clean stale overlay marker %s: %w", markerPath, err)
	}
	// 标记文件放在层目录外部（兄弟 .ready 文件），避免在容器根文件系统中暴露元数据文件。
	if err := writeOverlayMarkerAtomic(markerPath, []byte(digest)); err != nil {
		return "", fmt.Errorf("write overlay marker %s: %w", markerPath, err)
	}
	if err := os.Rename(tmpDir, finalDir); err != nil {
		_ = os.Remove(markerPath)
		return "", fmt.Errorf("commit overlay layer %s: %w", finalDir, err)
	}
	committed = true
	return finalDir, nil
}

func whiteoutsDigest(wo oci.LayerWhiteouts) (string, error) {
	raw, err := json.Marshal(wo)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func isOverlayLayerReady(layerDir, markerPath, wantDigest string) bool {
	dirInfo, err := os.Lstat(layerDir)
	if err != nil || dirInfo.Mode()&os.ModeSymlink != 0 || !dirInfo.IsDir() {
		return false
	}
	markerInfo, err := os.Lstat(markerPath)
	if err != nil || !markerInfo.Mode().IsRegular() {
		return false
	}
	got, err := os.ReadFile(markerPath)
	if err != nil {
		return false
	}
	return string(got) == wantDigest
}

func copyPureLayerForOverlay(srcRoot, dstRoot, relDir string, dirModes map[string]os.FileMode) error {
	srcDir := srcRoot
	if relDir != "" {
		srcDir = filepath.Join(srcRoot, relDir)
	}
	entries, err := os.ReadDir(srcDir)
	if err != nil {
		return fmt.Errorf("read pure layer dir %s: %w", srcDir, err)
	}
	for _, entry := range entries {
		name := entry.Name()
		rel := name
		if relDir != "" {
			rel = filepath.Join(relDir, name)
		}
		srcPath := filepath.Join(srcRoot, rel)
		dstPath := filepath.Join(dstRoot, rel)

		info, err := os.Lstat(srcPath)
		if err != nil {
			return fmt.Errorf("lstat layer entry %s: %w", srcPath, err)
		}
		mode := info.Mode() & (os.ModePerm | os.ModeSticky)

		switch {
		case info.IsDir():
			// 复制与物化期间统一保留 0700，待 mknod/setxattr 全部完成后再按深度逆序恢复真实只读权限。
			if err := os.Mkdir(dstPath, mode|0o700); err != nil {
				return fmt.Errorf("mkdir overlay dir %s: %w", rel, err)
			}
			dirModes[rel] = mode
			if err := copyPureLayerForOverlay(srcRoot, dstRoot, rel, dirModes); err != nil {
				return err
			}
		case info.Mode()&os.ModeSymlink != 0:
			target, err := os.Readlink(srcPath)
			if err != nil {
				return fmt.Errorf("readlink %s: %w", srcPath, err)
			}
			if err := oci.ValidateSymlinkTarget(rel, target); err != nil {
				return err
			}
			if err := os.Symlink(target, dstPath); err != nil {
				return fmt.Errorf("create overlay symlink %s: %w", rel, err)
			}
		case info.Mode().IsRegular():
			if err := copyRegularFile(srcPath, dstPath, mode); err != nil {
				return err
			}
		default:
			return domain.MarkPermanent(fmt.Errorf("unsupported entry type %s in pure layer at %s", info.Mode().Type(), rel))
		}
	}
	return nil
}

func applyOverlayWhiteouts(dstRoot string, wo oci.LayerWhiteouts, ops overlayMaterializeOps) error {
	for _, rawOpaque := range wo.OpaqueDirs {
		cleanRel, err := validateOverlayWhiteoutRel(rawOpaque, true)
		if err != nil {
			return err
		}
		targetDir := dstRoot
		if cleanRel != "." {
			if err := oci.EnsureSafeDir(dstRoot, cleanRel); err != nil {
				return err
			}
			targetDir = filepath.Join(dstRoot, cleanRel)
		}
		if err := ops.setxattr(targetDir, overlayOpaqueXattr, []byte("y"), 0); err != nil {
			return fmt.Errorf("set overlay opaque xattr on %s: %w", cleanRel, err)
		}
	}

	for _, rawDel := range wo.Deleted {
		cleanRel, err := validateOverlayWhiteoutRel(rawDel, false)
		if err != nil {
			return err
		}
		parentRel := filepath.Dir(cleanRel)
		if err := oci.EnsureSafeDir(dstRoot, parentRel); err != nil {
			return err
		}
		targetPath := filepath.Join(dstRoot, cleanRel)
		info, err := os.Lstat(targetPath)
		if errors.Is(err, os.ErrNotExist) {
			// OverlayFS 约定 char(0,0) 设备节点表示遮蔽下层同名文件或目录。
			if err := ops.mknod(targetPath, unix.S_IFCHR|0o000, 0); err != nil {
				return fmt.Errorf("mknod overlay whiteout %s: %w", cleanRel, err)
			}
			continue
		}
		if err != nil {
			return fmt.Errorf("lstat overlay whiteout target %s: %w", cleanRel, err)
		}
		if info.Mode()&os.ModeSymlink == 0 && info.IsDir() {
			// 同层既删除又重建同名目录时，改用 opaque xattr 遮蔽下层旧目录内容。
			if err := ops.setxattr(targetPath, overlayOpaqueXattr, []byte("y"), 0); err != nil {
				return fmt.Errorf("set overlay opaque xattr on recreated dir %s: %w", cleanRel, err)
			}
		}
		// 若同层已重建为普通文件或符号链接，OverlayFS 上层条目会自然覆盖下层，不得用 whiteout 覆盖掉。
	}
	return nil
}

func validateOverlayWhiteoutRel(raw string, allowRoot bool) (string, error) {
	if raw == "" || strings.ContainsRune(raw, 0) {
		return "", domain.MarkPermanent(fmt.Errorf("invalid whiteout path %q", raw))
	}
	if strings.HasPrefix(raw, "/") || filepath.IsAbs(raw) {
		return "", domain.MarkPermanent(fmt.Errorf("whiteout path must be relative: %q", raw))
	}
	if hasDotDotSegmentRaw(raw) {
		return "", domain.MarkPermanent(fmt.Errorf("whiteout path traversal rejected: %q", raw))
	}
	cleaned := filepath.Clean(strings.TrimSuffix(raw, "/"))
	if cleaned == ".." || strings.HasPrefix(cleaned, ".."+string(filepath.Separator)) || filepath.IsAbs(cleaned) {
		return "", domain.MarkPermanent(fmt.Errorf("whiteout path escapes layer: %q", raw))
	}
	if cleaned == "." && !allowRoot {
		return "", domain.MarkPermanent(fmt.Errorf("whiteout target must not be layer root: %q", raw))
	}
	return cleaned, nil
}

func restoreOverlayDirModes(dstRoot string, dirModes map[string]os.FileMode) error {
	rels := make([]string, 0, len(dirModes))
	for rel := range dirModes {
		rels = append(rels, rel)
	}
	sort.Slice(rels, func(i, j int) bool {
		di := strings.Count(rels[i], string(filepath.Separator))
		dj := strings.Count(rels[j], string(filepath.Separator))
		if di != dj {
			return di > dj
		}
		return rels[i] > rels[j]
	})
	for _, rel := range rels {
		target := filepath.Join(dstRoot, rel)
		if err := os.Chmod(target, dirModes[rel]); err != nil {
			return fmt.Errorf("chmod overlay dir %s: %w", rel, err)
		}
	}
	return nil
}

func writeOverlayMarkerAtomic(dst string, data []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(dst), overlayMarkerTmpPrefix+"*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	committed := false
	defer func() {
		if !committed {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(0o644); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, dst); err != nil {
		return err
	}
	committed = true
	return nil
}

func removeOverlayEntryNoFollow(target string) error {
	info, err := os.Lstat(target)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return os.Remove(target)
	}
	return os.RemoveAll(target)
}
