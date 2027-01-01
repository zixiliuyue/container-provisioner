//go:build linux

package linux

import (
	"archive/tar"
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

type devNodeSpec struct {
	name  string
	major uint64
	minor uint64
}

const maxSymlinkHops = 40

type dirModeEntry struct {
	path string
	mode os.FileMode
}

// 容器最小运行环境所需的字符设备节点：Go 运行时及常规进程依赖 /dev/null 与 /dev/urandom。
var minimalDevNodes = []devNodeSpec{
	{name: "null", major: 1, minor: 3},
	{name: "zero", major: 1, minor: 5},
	{name: "random", major: 1, minor: 8},
	{name: "urandom", major: 1, minor: 9},
}

// BuildMinimalRootfs 在 dstDir 构建不依赖外部容器镜像的最小根文件系统：
// 创建标准顶层目录，复制静态编译的靶程序到 /bin/app，并写入最小 /etc/hosts 与 /etc/hostname。
func BuildMinimalRootfs(dstDir string, workloadBin string) error {
	if strings.TrimSpace(dstDir) == "" {
		return fmt.Errorf("dstDir must not be empty")
	}
	if strings.TrimSpace(workloadBin) == "" {
		return fmt.Errorf("workloadBin must not be empty")
	}

	srcInfo, err := os.Stat(workloadBin)
	if err != nil {
		return fmt.Errorf("stat workload binary %s: %w", workloadBin, err)
	}
	if !srcInfo.Mode().IsRegular() {
		return fmt.Errorf("workload binary %s must be a regular file", workloadBin)
	}

	absDst, err := filepath.Abs(dstDir)
	if err != nil {
		return fmt.Errorf("resolve dstDir: %w", err)
	}

	for _, sub := range []string{"bin", "proc", "sys", "dev", "tmp", "etc"} {
		if err := os.MkdirAll(filepath.Join(absDst, sub), 0o755); err != nil {
			return fmt.Errorf("create rootfs subdir %s: %w", sub, err)
		}
	}
	// os.MkdirAll 受进程 umask 影响，显式 chmod 保证 /tmp 具备 1777 sticky 位供容器内非 root 进程可写。
	if err := os.Chmod(filepath.Join(absDst, "tmp"), os.ModePerm|os.ModeSticky); err != nil {
		return fmt.Errorf("chmod rootfs /tmp: %w", err)
	}

	if err := copyRegularFile(workloadBin, filepath.Join(absDst, "bin", "app"), 0o755); err != nil {
		return fmt.Errorf("install /bin/app: %w", err)
	}
	if err := os.WriteFile(filepath.Join(absDst, "etc", "hosts"), []byte("127.0.0.1 localhost\n"), 0o644); err != nil {
		return fmt.Errorf("write /etc/hosts: %w", err)
	}
	if err := os.WriteFile(filepath.Join(absDst, "etc", "hostname"), []byte("container\n"), 0o644); err != nil {
		return fmt.Errorf("write /etc/hostname: %w", err)
	}
	return nil
}

// PrepareContainerRootfs 将本地目录或 .tar/.tar.gz 根文件系统包准备到 <containerDir>/rootfs。
// 先校验源存在性再清理目标目录，避免无效镜像源误删已有状态；若中途失败则回滚删除半成品 rootfs。
func PrepareContainerRootfs(containerDir, imageSource string) (string, error) {
	if strings.TrimSpace(containerDir) == "" {
		return "", fmt.Errorf("containerDir must not be empty")
	}
	if strings.TrimSpace(imageSource) == "" {
		return "", fmt.Errorf("imageSource must not be empty")
	}

	absContainerDir, err := filepath.Abs(containerDir)
	if err != nil {
		return "", fmt.Errorf("resolve containerDir: %w", err)
	}
	absSource, err := filepath.Abs(imageSource)
	if err != nil {
		return "", fmt.Errorf("resolve imageSource: %w", err)
	}
	srcInfo, err := os.Stat(absSource)
	if err != nil {
		return "", fmt.Errorf("stat imageSource %s: %w", absSource, err)
	}

	rootfsDir := filepath.Join(absContainerDir, "rootfs")
	if srcInfo.IsDir() {
		// 防止 imageSource 包含目标 rootfsDir 导致递归自复制撑满磁盘。
		if rel, relErr := filepath.Rel(absSource, rootfsDir); relErr == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return "", fmt.Errorf("target rootfs %s must not reside inside source directory %s", rootfsDir, absSource)
		}
	} else {
		lower := strings.ToLower(absSource)
		if !strings.HasSuffix(lower, ".tar") && !strings.HasSuffix(lower, ".tar.gz") && !strings.HasSuffix(lower, ".tgz") {
			return "", fmt.Errorf("unsupported imageSource archive format: %s", absSource)
		}
	}

	if err := os.RemoveAll(rootfsDir); err != nil {
		return "", fmt.Errorf("clean existing rootfs %s: %w", rootfsDir, err)
	}
	if err := os.MkdirAll(rootfsDir, 0o755); err != nil {
		return "", fmt.Errorf("create rootfs %s: %w", rootfsDir, err)
	}

	if srcInfo.IsDir() {
		err = copyDirTree(absSource, rootfsDir)
	} else {
		err = extractTarArchive(absSource, rootfsDir)
	}
	if err != nil {
		_ = os.RemoveAll(rootfsDir)
		return "", err
	}
	return rootfsDir, nil
}

// PivotRootAndMount 必须在子进程新建的 mount namespace 内调用：
// 1. 将 `/` 递归设为 MS_PRIVATE，阻断容器挂载事件向宿主机共享传播；
// 2. 对 rootfsDir 自绑定 MS_BIND|MS_REC，满足 pivot_root(2) 对 new_root 必须是独立挂载点的内核要求（否则报 EINVAL）；
// 3. 挂载独立 proc、只读 sysfs、干净 tmpfs /dev 及最小设备节点，并按需限制 /tmp 容量；
// 4. 调用 PivotRoot 切换根后 chdir("/") 再以 MNT_DETACH 卸载旧根，彻底剥离宿主机文件系统可见性。
func PivotRootAndMount(rootfsDir string, diskMB int64) error {
	if strings.TrimSpace(rootfsDir) == "" {
		return fmt.Errorf("rootfsDir must not be empty")
	}
	absRoot, err := filepath.Abs(rootfsDir)
	if err != nil {
		return fmt.Errorf("resolve rootfsDir: %w", err)
	}
	info, err := os.Stat(absRoot)
	if err != nil {
		return fmt.Errorf("stat rootfsDir %s: %w", absRoot, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("rootfsDir %s is not a directory", absRoot)
	}

	if err := syscall.Mount("", "/", "", syscall.MS_REC|syscall.MS_PRIVATE, ""); err != nil {
		return fmt.Errorf("remount / as private: %w", err)
	}
	if err := syscall.Mount(absRoot, absRoot, "", syscall.MS_BIND|syscall.MS_REC, ""); err != nil {
		return fmt.Errorf("bind mount rootfs %s: %w", absRoot, err)
	}

	for _, sub := range []string{"proc", "sys", "dev", "tmp"} {
		if err := os.MkdirAll(filepath.Join(absRoot, sub), 0o755); err != nil {
			return fmt.Errorf("ensure mountpoint %s: %w", sub, err)
		}
	}

	// 新建 PID namespace 后必须重新挂载 proc，否则容器内仍能看到宿主机进程视图。
	procTarget := filepath.Join(absRoot, "proc")
	if err := syscall.Mount("proc", procTarget, "proc", syscall.MS_NOSUID|syscall.MS_NOEXEC|syscall.MS_NODEV, ""); err != nil {
		return fmt.Errorf("mount proc: %w", err)
	}
	// 以只读方式挂载 sysfs，避免容器进程修改宿主机内核参数。
	sysTarget := filepath.Join(absRoot, "sys")
	if err := syscall.Mount("sysfs", sysTarget, "sysfs", syscall.MS_RDONLY|syscall.MS_NOSUID|syscall.MS_NOEXEC|syscall.MS_NODEV, ""); err != nil {
		return fmt.Errorf("mount sysfs: %w", err)
	}
	// /dev 使用独立小容量 tmpfs，隔离宿主机块设备与终端节点。
	devTarget := filepath.Join(absRoot, "dev")
	if err := syscall.Mount("tmpfs", devTarget, "tmpfs", syscall.MS_NOSUID|syscall.MS_STRICTATIME, "mode=755,size=65536k"); err != nil {
		return fmt.Errorf("mount dev tmpfs: %w", err)
	}
	if err := mountDevNodes(devTarget); err != nil {
		return err
	}

	if diskMB > 0 {
		// 按规格限制 /tmp 可写容量（无需 loop 设备或 XFS pquota）。
		tmpTarget := filepath.Join(absRoot, "tmp")
		tmpOpts := fmt.Sprintf("mode=1777,size=%dm", diskMB)
		if err := syscall.Mount("tmpfs", tmpTarget, "tmpfs", syscall.MS_NOSUID|syscall.MS_NODEV, tmpOpts); err != nil {
			return fmt.Errorf("mount limited tmpfs on /tmp (%s): %w", tmpOpts, err)
		}
	}

	putOld := filepath.Join(absRoot, ".pivot_old")
	if err := os.MkdirAll(putOld, 0o700); err != nil {
		return fmt.Errorf("create pivot old root dir: %w", err)
	}
	if err := syscall.PivotRoot(absRoot, putOld); err != nil {
		return fmt.Errorf("pivot_root(%s, %s): %w", absRoot, putOld, err)
	}
	// 必须在卸载旧根前切换当前工作目录到新 `/`，避免 cwd 继续钉住旧根挂载点。
	if err := os.Chdir("/"); err != nil {
		return fmt.Errorf("chdir new root /: %w", err)
	}
	if err := syscall.Unmount("/.pivot_old", syscall.MNT_DETACH); err != nil {
		return fmt.Errorf("unmount /.pivot_old: %w", err)
	}
	if err := os.Remove("/.pivot_old"); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove /.pivot_old: %w", err)
	}
	return nil
}

// CleanupRootfs 按叶子优先顺序尽力卸载残留挂载点后删除 <containerDir>/rootfs；
// 对未挂载、已删除或无权限场景幂等忽略，避免影响容器兄弟元数据文件。
func CleanupRootfs(containerDir string) error {
	if strings.TrimSpace(containerDir) == "" {
		return fmt.Errorf("containerDir must not be empty")
	}
	rootfsDir := filepath.Join(containerDir, "rootfs")

	unmountTargets := []string{
		filepath.Join(rootfsDir, ".pivot_old"),
		filepath.Join(rootfsDir, "dev", "null"),
		filepath.Join(rootfsDir, "dev", "zero"),
		filepath.Join(rootfsDir, "dev", "random"),
		filepath.Join(rootfsDir, "dev", "urandom"),
		filepath.Join(rootfsDir, "dev"),
		filepath.Join(rootfsDir, "proc"),
		filepath.Join(rootfsDir, "sys"),
		filepath.Join(rootfsDir, "tmp"),
		rootfsDir,
	}
	for _, target := range unmountTargets {
		err := syscall.Unmount(target, syscall.MNT_DETACH)
		if err != nil && !errors.Is(err, syscall.EINVAL) && !errors.Is(err, syscall.ENOENT) && !errors.Is(err, syscall.EPERM) {
			return fmt.Errorf("unmount %s: %w", target, err)
		}
	}

	if err := os.RemoveAll(rootfsDir); err != nil {
		return fmt.Errorf("remove rootfs %s: %w", rootfsDir, err)
	}
	return nil
}

func mountDevNodes(devDir string) error {
	for _, node := range minimalDevNodes {
		hostPath := filepath.Join("/dev", node.name)
		target := filepath.Join(devDir, node.name)

		// 优先 bind-mount 宿主机设备节点（在受限或 userns 环境中通常比 mknod 更容易获准）。
		f, err := os.OpenFile(target, os.O_CREATE|os.O_RDONLY, 0o666)
		if err != nil {
			return fmt.Errorf("create dev placeholder %s: %w", target, err)
		}
		_ = f.Close()

		if bindErr := syscall.Mount(hostPath, target, "", syscall.MS_BIND, ""); bindErr == nil {
			continue
		} else {
			// bind 失败时先删占位文件再回退 mknod，否则 mknod 会因 EEXIST 失败。
			_ = os.Remove(target)
			dev := int(makeLinuxDev(node.major, node.minor))
			if mknodErr := syscall.Mknod(target, syscall.S_IFCHR|0o666, dev); mknodErr != nil {
				return fmt.Errorf("create dev node %s failed (bind: %v, mknod: %v)", node.name, bindErr, mknodErr)
			}
			if err := os.Chmod(target, 0o666); err != nil {
				return fmt.Errorf("chmod dev node %s: %w", node.name, err)
			}
		}
	}
	return nil
}

// makeLinuxDev 按 Linux 内核 dev_t 编码规则组合主/次设备号（与 unix.Mkdev 一致，避免额外依赖）。
func makeLinuxDev(major, minor uint64) uint64 {
	return (minor & 0xff) |
		((major & 0xfff) << 8) |
		((minor &^ 0xff) << 12) |
		((major &^ 0xfff) << 32)
}

func copyDirTree(srcDir, dstDir string) error {
	var dirModes []dirModeEntry
	var createdSymlinks []string
	err := filepath.Walk(srcDir, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(srcDir, path)
		if err != nil {
			return err
		}
		cleanRel, skip, err := validateArchivePath(rel)
		if err != nil {
			return err
		}
		if skip {
			return nil
		}

		dstPath := filepath.Join(dstDir, cleanRel)
		// 剥离 setuid/setgid 位防止镜像源在宿主机目录中遗留提权位，同时保留可执行位与 sticky 位。
		mode := info.Mode() & (os.ModePerm | os.ModeSticky)

		switch info.Mode() & os.ModeType {
		case os.ModeDir:
			if err := ensureSafeDir(dstDir, cleanRel); err != nil {
				return err
			}
			dirModes = append(dirModes, dirModeEntry{path: dstPath, mode: mode})
		case os.ModeSymlink:
			target, err := os.Readlink(path)
			if err != nil {
				return fmt.Errorf("readlink %s: %w", path, err)
			}
			if err := validateSymlinkTarget(cleanRel, target); err != nil {
				return err
			}
			if err := ensureSafeDir(dstDir, filepath.Dir(cleanRel)); err != nil {
				return err
			}
			if err := os.Symlink(target, dstPath); err != nil {
				return fmt.Errorf("create symlink %s -> %s: %w", dstPath, target, err)
			}
			createdSymlinks = append(createdSymlinks, cleanRel)
		case 0:
			if err := ensureSafeDir(dstDir, filepath.Dir(cleanRel)); err != nil {
				return err
			}
			if err := copyRegularFile(path, dstPath, mode); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unsupported file type in source dir: %s (%v)", cleanRel, info.Mode())
		}
		return nil
	})
	if err != nil {
		return err
	}
	// 在恢复只读目录权限之前执行全量真实符号链接链校验，防止乱序或多级跳转绕过词法检查。
	if err := verifySymlinksWithinRoot(dstDir, createdSymlinks); err != nil {
		return err
	}
	return applyDirModesReverse(dirModes)
}

func extractTarArchive(archivePath, dstDir string) error {
	f, err := os.Open(archivePath)
	if err != nil {
		return fmt.Errorf("open archive %s: %w", archivePath, err)
	}
	defer f.Close()

	var reader io.Reader = f
	lower := strings.ToLower(archivePath)
	if strings.HasSuffix(lower, ".tar.gz") || strings.HasSuffix(lower, ".tgz") {
		gzr, err := gzip.NewReader(f)
		if err != nil {
			return fmt.Errorf("open gzip reader %s: %w", archivePath, err)
		}
		defer gzr.Close()
		reader = gzr
	}

	tr := tar.NewReader(reader)
	var dirModes []dirModeEntry
	var createdSymlinks []string
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("read tar entry: %w", err)
		}
		// 跳过 PAX 扩展头（archive/tar 内部通常已消费，此处兜底）。
		if hdr.Typeflag == tar.TypeXHeader || hdr.Typeflag == tar.TypeXGlobalHeader {
			continue
		}

		cleanRel, skip, err := validateArchivePath(hdr.Name)
		if err != nil {
			return err
		}
		if skip {
			continue
		}

		dstPath := filepath.Join(dstDir, cleanRel)
		// 必须通过 hdr.FileInfo().Mode() 将 POSIX tar mode 位（如 sticky 0o1000）转换为 Go os.FileMode，
		// 直接对 hdr.Mode 做 os.ModeSticky 掩码会丢失 sticky 位；同时剥离 setuid/setgid 防止提权残留。
		mode := hdr.FileInfo().Mode() & (os.ModePerm | os.ModeSticky)

		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := ensureSafeDir(dstDir, cleanRel); err != nil {
				return err
			}
			dirModes = append(dirModes, dirModeEntry{path: dstPath, mode: mode})
		case tar.TypeReg, tar.TypeRegA:
			if err := ensureSafeDir(dstDir, filepath.Dir(cleanRel)); err != nil {
				return err
			}
			if err := writeRegularFileFromReader(dstPath, tr, mode); err != nil {
				return err
			}
		case tar.TypeSymlink:
			if err := validateSymlinkTarget(cleanRel, hdr.Linkname); err != nil {
				return err
			}
			if err := ensureSafeDir(dstDir, filepath.Dir(cleanRel)); err != nil {
				return err
			}
			if err := os.Symlink(hdr.Linkname, dstPath); err != nil {
				return fmt.Errorf("create symlink %s -> %s: %w", dstPath, hdr.Linkname, err)
			}
			createdSymlinks = append(createdSymlinks, cleanRel)
		case tar.TypeLink:
			linkRel, linkSkip, err := validateArchivePath(hdr.Linkname)
			if err != nil || linkSkip {
				return fmt.Errorf("invalid hardlink target %q for %q", hdr.Linkname, hdr.Name)
			}
			if err := ensureSafeNoSymlinkAncestors(dstDir, filepath.Dir(linkRel)); err != nil {
				return err
			}
			linkSrc := filepath.Join(dstDir, linkRel)
			srcInfo, err := os.Lstat(linkSrc)
			if err != nil {
				return fmt.Errorf("stat hardlink target %s: %w", linkRel, err)
			}
			if srcInfo.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("refusing hardlink to symlink %s", linkRel)
			}
			if err := ensureSafeDir(dstDir, filepath.Dir(cleanRel)); err != nil {
				return err
			}
			if err := os.Link(linkSrc, dstPath); err != nil {
				return fmt.Errorf("create hardlink %s -> %s: %w", dstPath, linkSrc, err)
			}
		default:
			return fmt.Errorf("unsupported tar entry type %q for %s", hdr.Typeflag, hdr.Name)
		}
	}
	// 所有条目落地后再沿虚拟根展开校验多级符号链接链（覆盖乱序条目，例如先 esc 后 a/sub）。
	if err := verifySymlinksWithinRoot(dstDir, createdSymlinks); err != nil {
		return err
	}
	return applyDirModesReverse(dirModes)
}

// validateArchivePath 严格拒绝绝对路径与任何含 ".." 段的条目，防止 tar-slip 目录穿越覆盖宿主机文件。
func validateArchivePath(raw string) (cleanRel string, skip bool, err error) {
	if raw == "" || raw == "." || raw == "./" {
		return ".", true, nil
	}
	if strings.HasPrefix(raw, "/") {
		return "", false, fmt.Errorf("archive path must be relative: %q", raw)
	}
	trimmed := strings.TrimSuffix(raw, "/")
	for _, seg := range strings.Split(trimmed, "/") {
		if seg == ".." {
			return "", false, fmt.Errorf("archive path traversal rejected: %q", raw)
		}
	}
	cleaned := filepath.Clean(trimmed)
	if cleaned == "." {
		return ".", true, nil
	}
	if filepath.IsAbs(cleaned) || cleaned == ".." || strings.HasPrefix(cleaned, ".."+string(filepath.Separator)) {
		return "", false, fmt.Errorf("archive path escapes rootfs: %q", raw)
	}
	return cleaned, false, nil
}

// validateSymlinkTarget 拒绝绝对软链接及解析后超出 rootfs 根目录的相对软链接，避免解压阶段越界读写宿主机。
func validateSymlinkTarget(linkRelPath, target string) error {
	if target == "" {
		return fmt.Errorf("empty symlink target for %q", linkRelPath)
	}
	if strings.HasPrefix(target, "/") {
		return fmt.Errorf("absolute symlink target rejected: %q -> %q", linkRelPath, target)
	}
	resolved := filepath.Clean(filepath.Join(filepath.Dir(linkRelPath), target))
	if filepath.IsAbs(resolved) || resolved == ".." || strings.HasPrefix(resolved, ".."+string(filepath.Separator)) {
		return fmt.Errorf("symlink escapes rootfs: %q -> %q", linkRelPath, target)
	}
	return nil
}

// verifySymlinksWithinRoot 在 rootfs 全部目录与软链接落地后，模拟内核逐路径组件展开每个软链接链：
// 单条词法检查无法识别多级跳转（例如 a/sub -> .. 与 esc -> a/sub/.. 各自看似合法，实际组合后走出 rootfs）。
// 展开全程仅以 os.Lstat/os.Readlink 操作无软链接的 curParts 路径，并限制最大跳转数防环状死循环或软链接炸弹。
func verifySymlinksWithinRoot(rootfsDir string, links []string) error {
	for _, linkRel := range links {
		if err := resolveSymlinkChainWithinRoot(rootfsDir, linkRel); err != nil {
			return err
		}
	}
	return nil
}

func resolveSymlinkChainWithinRoot(rootfsDir, linkRel string) error {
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
			// 在虚拟根目录再次遇到 ".." 表示任意中间步骤已越出 rootfs 边界，必须立即拦截。
			if len(curParts) == 0 {
				return fmt.Errorf("symlink chain escapes rootfs: %q", linkRel)
			}
			curParts = curParts[:len(curParts)-1]
			continue
		}

		nextParts := make([]string, len(curParts)+1)
		copy(nextParts, curParts)
		nextParts[len(curParts)] = seg
		diskPath := filepath.Join(append([]string{rootfsDir}, nextParts...)...)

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
			return fmt.Errorf("symlink loop or too many hops (%d) resolving %q", maxSymlinkHops, linkRel)
		}
		target, err := os.Readlink(diskPath)
		if err != nil {
			return fmt.Errorf("readlink %s while verifying %q: %w", diskPath, linkRel, err)
		}
		if target == "" {
			return fmt.Errorf("empty symlink target at %s while verifying %q", diskPath, linkRel)
		}
		if strings.HasPrefix(target, "/") {
			return fmt.Errorf("absolute symlink target rejected in chain %q: %q", linkRel, target)
		}
		// 保持 curParts 指向软链接所在父目录，将展开后的目标段插到待解析队首，与 POSIX 逐段解析语义一致。
		expanded := strings.Split(filepath.ToSlash(target), "/")
		pending = append(expanded, pending...)
	}
	return nil
}

// ensureSafeDir 逐级创建目录并拒绝穿过已存在的软链接父目录，防备“先建软链接再往其下写文件”的组合穿越攻击。
func ensureSafeDir(rootfsDir, relDir string) error {
	if relDir == "" || relDir == "." {
		return nil
	}
	cur := rootfsDir
	for _, seg := range strings.Split(relDir, string(filepath.Separator)) {
		if seg == "" || seg == "." {
			continue
		}
		if seg == ".." {
			return fmt.Errorf("invalid parent segment in %q", relDir)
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
			return fmt.Errorf("refusing to traverse symlink parent %s", cur)
		}
		if !info.IsDir() {
			return fmt.Errorf("parent path is not a directory: %s", cur)
		}
	}
	return nil
}

func ensureSafeNoSymlinkAncestors(rootfsDir, relDir string) error {
	if relDir == "" || relDir == "." {
		return nil
	}
	cur := rootfsDir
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
			return fmt.Errorf("refusing symlink ancestor %s", cur)
		}
	}
	return nil
}

// applyDirModesReverse 在所有子项写入完成后逆序设置目录权限，避免只读目录阻断后续子文件创建，
// 同时绕开 umask 以准确保留 /tmp 的 sticky 位。
func applyDirModesReverse(entries []dirModeEntry) error {
	for i := len(entries) - 1; i >= 0; i-- {
		if err := os.Chmod(entries[i].path, entries[i].mode); err != nil {
			return fmt.Errorf("chmod dir %s: %w", entries[i].path, err)
		}
	}
	return nil
}

func copyRegularFile(src, dst string, mode os.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return fmt.Errorf("open source file %s: %w", src, err)
	}
	defer in.Close()
	return writeRegularFileFromReader(dst, in, mode)
}

func writeRegularFileFromReader(dst string, r io.Reader, mode os.FileMode) error {
	// O_NOFOLLOW 防止目标路径本身已是软链接时被追踪覆盖其他文件。
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC|syscall.O_NOFOLLOW, mode)
	if err != nil {
		return fmt.Errorf("create file %s: %w", dst, err)
	}
	if _, err := io.Copy(out, r); err != nil {
		_ = out.Close()
		return fmt.Errorf("write file %s: %w", dst, err)
	}
	// 通过已打开的 fd 显式 chmod，既消除 umask 对可执行位的裁切，也避免基于路径的 TOCTOU 竞争。
	if err := out.Chmod(mode); err != nil {
		_ = out.Close()
		return fmt.Errorf("chmod file %s: %w", dst, err)
	}
	if err := out.Close(); err != nil {
		return fmt.Errorf("close file %s: %w", dst, err)
	}
	return nil
}
