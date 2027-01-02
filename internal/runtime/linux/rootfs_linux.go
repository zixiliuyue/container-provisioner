//go:build linux

package linux

import (
	"compress/gzip"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"

	"github.com/zixiliuyue/container-provisioner/internal/oci"
)

type devNodeSpec struct {
	name  string
	major uint64
	minor uint64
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

// PivotRootAndMount 必须在子进程新建的 mount namespace 内调用，挂载顺序严格如下：
// 1. 将 `/` 递归设为 MS_PRIVATE，阻断容器挂载事件向宿主机共享传播；
// 2. 若启用 OverlayFS，先挂载 overlay 至 overlayOpts.MergedDir 并切换根路径至 MergedDir（失败直接报错，绝不静默降级）；
// 3. 对 rootfsDir 自绑定 MS_BIND|MS_REC，满足 pivot_root(2) 对 new_root 必须是独立挂载点的内核要求；
// 4. 挂载独立 proc、只读 sysfs、干净 tmpfs /dev 及最小设备节点，并按需限制 /tmp 容量；
// 5. 在 /tmp tmpfs 之后、pivot_root 之前，按无符号链接方式逐条 bind-mount 卷（只读卷追加 MS_REMOUNT|MS_RDONLY）；
// 6. 在 overlay 挂载完成且 pivot_root/readOnlyRootfs 冻结前直接写入 /etc/resolv.conf（绕开卷挂载的目录校验）；
// 7. 调用 PivotRoot 切换根后 chdir("/") 并以 MNT_DETACH 卸载移除 /.pivot_old；
// 8. 若 readOnlyRootfs 为 true，仅对 `/` 非递归 remount 只读，保留 /tmp tmpfs 与可写卷可写。
func PivotRootAndMount(rootfsDir string, diskMB int64, mounts []PreparedMount, overlayOpts *OverlayMountConfig, readOnlyRootfs bool, resolvConfContent string) error {
	if err := syscall.Mount("", "/", "", syscall.MS_REC|syscall.MS_PRIVATE, ""); err != nil {
		return fmt.Errorf("remount / as private: %w", err)
	}

	effectiveRoot := strings.TrimSpace(rootfsDir)
	if overlayOpts != nil {
		if strings.TrimSpace(overlayOpts.MergedDir) == "" {
			return fmt.Errorf("overlay merged_dir must not be empty")
		}
		absUpper, err := filepath.Abs(overlayOpts.UpperDir)
		if err != nil {
			return fmt.Errorf("resolve overlay upper_dir: %w", err)
		}
		absWork, err := filepath.Abs(overlayOpts.WorkDir)
		if err != nil {
			return fmt.Errorf("resolve overlay work_dir: %w", err)
		}
		absMerged, err := filepath.Abs(overlayOpts.MergedDir)
		if err != nil {
			return fmt.Errorf("resolve overlay merged_dir: %w", err)
		}
		for _, dir := range []string{absUpper, absWork, absMerged} {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return fmt.Errorf("ensure overlay dir %s: %w", dir, err)
			}
		}
		data, err := BuildOverlayMountData(overlayOpts.LowerDirs, absUpper, absWork)
		if err != nil {
			return fmt.Errorf("build overlay mount data: %w", err)
		}
		if err := syscall.Mount("overlay", absMerged, "overlay", 0, data); err != nil {
			return fmt.Errorf("mount overlay on %s: %w (specify -storage-driver=vfs if overlayfs is unavailable)", absMerged, err)
		}
		effectiveRoot = absMerged
	}

	if effectiveRoot == "" {
		return fmt.Errorf("rootfsDir must not be empty")
	}
	absRoot, err := filepath.Abs(effectiveRoot)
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

	// 卷挂载必须置于 /tmp tmpfs 之后（以免 /tmp/<subdir> 被覆盖）且置于 pivot_root 之前（此时仍可见宿主机源路径）。
	for _, m := range mounts {
		if strings.TrimSpace(m.Source) == "" {
			return fmt.Errorf("mount source for target %q must not be empty", m.Target)
		}
		target, err := ResolveContainerMountTarget(absRoot, m.Target)
		if err != nil {
			return fmt.Errorf("resolve mount target %q: %w", m.Target, err)
		}
		if err := syscall.Mount(m.Source, target, "", syscall.MS_BIND|syscall.MS_REC, ""); err != nil {
			return fmt.Errorf("bind mount %s -> %s: %w", m.Source, target, err)
		}
		if m.ReadOnly {
			// Linux mount(2) 对 MS_BIND|MS_REMOUNT|MS_RDONLY 会忽略 MS_REC，且会重置未显式传入的 per-mount VFS 标志
			// （如 nosuid/nodev/noexec/noatime 等，在 userns 中甚至会因剥离锁定标志触发 EPERM）。
			// 先对目标执行 EvalSymlinks 以对齐 /proc/self/mountinfo 中的规范路径（兼容 /var/run -> /run 等符号链接），
			// 再在 remount 前一次性解析 target 自身与全部子挂载点的既有 VFS 标志并逐一保留附加 MS_RDONLY。
			canonicalTarget, err := filepath.EvalSymlinks(target)
			if err != nil {
				return fmt.Errorf("resolve canonical mount target %s for read-only remount: %w", target, err)
			}
			mountInfoRaw, err := os.ReadFile("/proc/self/mountinfo")
			if err != nil {
				return fmt.Errorf("read /proc/self/mountinfo for read-only remount %s: %w", canonicalTarget, err)
			}
			parentEntry, foundParent, subEntries := parseMountInfoTargetsUnder(string(mountInfoRaw), canonicalTarget)
			if !foundParent {
				return fmt.Errorf("mount target %s missing from /proc/self/mountinfo", canonicalTarget)
			}
			const roRemountBase = syscall.MS_BIND | syscall.MS_REMOUNT | syscall.MS_RDONLY
			if err := syscall.Mount("", canonicalTarget, "", roRemountBase|parentEntry.flags, ""); err != nil {
				return fmt.Errorf("remount %s read-only: %w", canonicalTarget, err)
			}
			for _, sub := range subEntries {
				if err := syscall.Mount("", sub.target, "", roRemountBase|sub.flags, ""); err != nil {
					return fmt.Errorf("remount submount %s read-only: %w", sub.target, err)
				}
			}
		}
	}

	// /etc/resolv.conf 是普通文件，不能走 ResolveContainerMountTarget 的卷目录校验；
	// 必须在 overlay 挂载之后写入（避免污染只读 lowerdir），且必须在 pivot_root 与 readOnlyRootfs 只读 remount 之前写入，
	// 确保只读根文件系统容器也能拿到集群 DNS 配置。
	if err := writeContainerResolvConf(absRoot, resolvConfContent); err != nil {
		return fmt.Errorf("write container /etc/resolv.conf: %w", err)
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
	if readOnlyRootfs {
		// 非递归 remount 仅冻结根文件系统本身，确保 /tmp tmpfs 及可写卷子挂载仍保持可写。
		if err := syscall.Mount("", "/", "", syscall.MS_BIND|syscall.MS_REMOUNT|syscall.MS_RDONLY, ""); err != nil {
			return fmt.Errorf("remount root / read-only: %w", err)
		}
	}
	return nil
}

// writeContainerResolvConf 安全地在容器新根 absRoot 内写入 /etc/resolv.conf：
//  1. 若 /etc 为符号链接则直接拒绝，防止路径逃逸覆盖宿主机配置；
//  2. 若镜像自带的 /etc/resolv.conf 是悬空符号链接（常见于 systemd-resolved 基础镜像），
//     先用 os.Remove 删除该链接再以 O_NOFOLLOW 创建普通 0644 文件，确保不会穿透写入容器外且非 root 进程可读。
func writeContainerResolvConf(absRoot, content string) error {
	if strings.TrimSpace(content) == "" {
		return nil
	}
	etcDir := filepath.Join(absRoot, "etc")
	etcInfo, err := os.Lstat(etcDir)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("lstat %s: %w", etcDir, err)
		}
		if err := os.Mkdir(etcDir, 0o755); err != nil {
			return fmt.Errorf("create %s: %w", etcDir, err)
		}
	} else {
		if etcInfo.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing to write resolv.conf: %s must not be a symlink", etcDir)
		}
		if !etcInfo.IsDir() {
			return fmt.Errorf("refusing to write resolv.conf: %s is not a directory", etcDir)
		}
	}

	resolvPath := filepath.Join(etcDir, "resolv.conf")
	resolvInfo, err := os.Lstat(resolvPath)
	if err == nil {
		if resolvInfo.Mode()&os.ModeSymlink != 0 {
			if rmErr := os.Remove(resolvPath); rmErr != nil {
				return fmt.Errorf("remove symlink %s: %w", resolvPath, rmErr)
			}
		} else if resolvInfo.IsDir() {
			return fmt.Errorf("refusing to overwrite directory %s", resolvPath)
		} else if !resolvInfo.Mode().IsRegular() {
			// 拒绝 FIFO/设备节点/Unix socket，防止 OpenFile(O_WRONLY) 永久阻塞容器 init 或误写设备节点。
			return fmt.Errorf("refusing to overwrite non-regular file %s (mode=%v)", resolvPath, resolvInfo.Mode())
		} else if st, ok := resolvInfo.Sys().(*syscall.Stat_t); ok && st.Nlink > 1 {
			// 拒绝多硬链接文件，防止 VFS 等共享 inode 场景下 O_TRUNC 截断宿主或其他镜像层文件。
			return fmt.Errorf("refusing to overwrite hardlinked %s (nlink=%d)", resolvPath, st.Nlink)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("lstat %s: %w", resolvPath, err)
	}

	// 不在 OpenFile 传入 os.O_TRUNC，避免 TOCTOU 窗口内文件被替换为多硬链接时在 f.Stat() 校验前截断共享 inode；
	// 附加 O_NONBLOCK 防止 Lstat 与 OpenFile 之间被替换为 FIFO 后阻塞 init。
	f, err := os.OpenFile(resolvPath, os.O_WRONLY|os.O_CREATE|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0o644)
	if err != nil {
		return fmt.Errorf("open %s: %w", resolvPath, err)
	}
	if fi, err := f.Stat(); err != nil {
		_ = f.Close()
		return fmt.Errorf("stat opened %s: %w", resolvPath, err)
	} else if !fi.Mode().IsRegular() {
		_ = f.Close()
		return fmt.Errorf("refusing to write non-regular file %s (mode=%v)", resolvPath, fi.Mode())
	} else if st, ok := fi.Sys().(*syscall.Stat_t); ok && st.Nlink > 1 {
		_ = f.Close()
		return fmt.Errorf("refusing to write hardlinked %s (nlink=%d)", resolvPath, st.Nlink)
	}
	// 确认已打开 FD 为单链接普通文件后再截断至 0 字节，防止短内容覆盖长内容时残留旧尾字节。
	if err := f.Truncate(0); err != nil {
		_ = f.Close()
		return fmt.Errorf("truncate %s: %w", resolvPath, err)
	}
	if _, err := io.WriteString(f, content); err != nil {
		_ = f.Close()
		return fmt.Errorf("write %s: %w", resolvPath, err)
	}
	// 显式修正权限为 0644，防止进程 umask 收紧读权限导致容器内非 root 用户无法解析 DNS。
	if err := f.Chmod(0o644); err != nil {
		_ = f.Close()
		return fmt.Errorf("chmod %s: %w", resolvPath, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close %s: %w", resolvPath, err)
	}
	return nil
}

// mountInfoEntry 保存 /proc/self/mountinfo 中挂载点及其对应的 per-mount VFS 标志位掩码。
type mountInfoEntry struct {
	target string
	flags  uintptr
}

// parseMountInfoTargetsUnder 解析 /proc/self/mountinfo 文本，提取目标挂载点自身及位于其下的全部去重子挂载点
// （同时从 fields[5] 解析已有 per-mount VFS 标志位），子挂载点按路径深度由深到浅排序；
// 对叠加挂载的重复路径保留后出现行（当前生效的顶层挂载）。
func parseMountInfoTargetsUnder(mountinfoRaw, target string) (parent mountInfoEntry, foundParent bool, subs []mountInfoEntry) {
	targetClean := filepath.Clean(target)
	prefix := targetClean + "/"
	if targetClean == "/" {
		prefix = "/"
	}
	subByTarget := make(map[string]mountInfoEntry)
	for _, line := range strings.Split(mountinfoRaw, "\n") {
		if line == "" {
			continue
		}
		fields := strings.Split(line, " ")
		if len(fields) < 6 {
			continue
		}
		mp := filepath.Clean(unescapeMountInfoField(fields[4]))
		if mp != targetClean && !strings.HasPrefix(mp, prefix) {
			continue
		}
		entry := mountInfoEntry{
			target: mp,
			flags:  parseMountInfoVFSFlags(fields[5]),
		}
		if mp == targetClean {
			parent = entry
			foundParent = true
			continue
		}
		subByTarget[mp] = entry
	}
	subs = make([]mountInfoEntry, 0, len(subByTarget))
	for _, entry := range subByTarget {
		subs = append(subs, entry)
	}
	sort.Slice(subs, func(i, j int) bool {
		di := strings.Count(subs[i].target, "/")
		dj := strings.Count(subs[j].target, "/")
		if di != dj {
			return di > dj
		}
		if len(subs[i].target) != len(subs[j].target) {
			return len(subs[i].target) > len(subs[j].target)
		}
		return subs[i].target < subs[j].target
	})
	return parent, foundParent, subs
}

// parseMountInfoVFSFlags 将 /proc/self/mountinfo fields[5] 的逗号分隔选项映射为 MS_BIND|MS_REMOUNT 需保留的 VFS 标志位。
func parseMountInfoVFSFlags(opts string) uintptr {
	var flags uintptr
	for _, opt := range strings.Split(opts, ",") {
		switch opt {
		case "nosuid":
			flags |= syscall.MS_NOSUID
		case "nodev":
			flags |= syscall.MS_NODEV
		case "noexec":
			flags |= syscall.MS_NOEXEC
		case "noatime":
			flags |= syscall.MS_NOATIME
		case "nodiratime":
			flags |= syscall.MS_NODIRATIME
		case "relatime":
			flags |= syscall.MS_RELATIME
		case "strictatime":
			flags |= syscall.MS_STRICTATIME
		case "sync":
			flags |= syscall.MS_SYNCHRONOUS
		case "dirsync":
			flags |= syscall.MS_DIRSYNC
		case "mand":
			flags |= syscall.MS_MANDLOCK
		}
	}
	return flags
}

// unescapeMountInfoField 按单遍扫描还原 mountinfo 中的单字节八进制转义（如 \040 空格、\011 制表符、\012 换行、\134 反斜杠），
// 限定首位八进制数字在 '0'..'3' 以杜绝超过 255 的非法序列回绕 uint8，并避免将字面 \134040 错误二次展开为空格。
func unescapeMountInfoField(s string) string {
	if !strings.ContainsRune(s, '\\') {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) &&
			s[i+1] >= '0' && s[i+1] <= '3' &&
			isOctalDigit(s[i+2]) && isOctalDigit(s[i+3]) {
			val := ((s[i+1] - '0') << 6) | ((s[i+2] - '0') << 3) | (s[i+3] - '0')
			b.WriteByte(val)
			i += 3
			continue
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func isOctalDigit(c byte) bool {
	return c >= '0' && c <= '7'
}

// CleanupRootfs 按叶子优先顺序尽力卸载残留挂载点后删除 <containerDir>/rootfs 与 <containerDir>/overlay；
// 对未挂载、已删除或无权限场景幂等忽略，且绝不触碰持久化的 <StateDir>/volumes 或共享镜像层。
func CleanupRootfs(containerDir string) error {
	if strings.TrimSpace(containerDir) == "" {
		return fmt.Errorf("containerDir must not be empty")
	}
	rootfsDir := filepath.Join(containerDir, "rootfs")
	overlayDir := filepath.Join(containerDir, "overlay")
	mergedDir := filepath.Join(overlayDir, "merged")

	var unmountTargets []string
	for _, root := range []string{mergedDir, rootfsDir} {
		unmountTargets = append(unmountTargets,
			filepath.Join(root, ".pivot_old"),
			filepath.Join(root, "dev", "null"),
			filepath.Join(root, "dev", "zero"),
			filepath.Join(root, "dev", "random"),
			filepath.Join(root, "dev", "urandom"),
			filepath.Join(root, "dev"),
			filepath.Join(root, "proc"),
			filepath.Join(root, "sys"),
			filepath.Join(root, "tmp"),
			root,
		)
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
	if err := os.RemoveAll(overlayDir); err != nil {
		return fmt.Errorf("remove overlay dir %s: %w", overlayDir, err)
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
			// bind 失败回退 mknod 前显式核验 CAP_MKNOD，便于给出明确的权限不足根因。
			if capErr := CheckEffectiveCapabilities(unix.CAP_MKNOD); capErr != nil {
				return fmt.Errorf("create dev node %s failed (bind: %v, mknod cap check: %w)", node.name, bindErr, capErr)
			}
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
	var dirModes []oci.DirModeEntry
	var createdSymlinks []string
	err := filepath.Walk(srcDir, func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(srcDir, path)
		if err != nil {
			return err
		}
		cleanRel, skip, err := oci.ValidateArchivePath(rel)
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
			if err := oci.EnsureSafeDir(dstDir, cleanRel); err != nil {
				return err
			}
			dirModes = append(dirModes, oci.DirModeEntry{Path: dstPath, Mode: mode})
		case os.ModeSymlink:
			target, err := os.Readlink(path)
			if err != nil {
				return fmt.Errorf("readlink %s: %w", path, err)
			}
			if err := oci.ValidateSymlinkTarget(cleanRel, target); err != nil {
				return err
			}
			if err := oci.EnsureSafeDir(dstDir, filepath.Dir(cleanRel)); err != nil {
				return err
			}
			if err := os.Symlink(target, dstPath); err != nil {
				return fmt.Errorf("create symlink %s -> %s: %w", dstPath, target, err)
			}
			createdSymlinks = append(createdSymlinks, cleanRel)
		case 0:
			if err := oci.EnsureSafeDir(dstDir, filepath.Dir(cleanRel)); err != nil {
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
	if err := oci.VerifySymlinksWithinRoot(dstDir, createdSymlinks); err != nil {
		return err
	}
	return oci.ApplyDirModesReverse(dirModes)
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

	// 普通 Phase 2 rootfs 归档保持 HandleWhiteouts=false，确保既有行为逐位一致并复用统一安全解包校验。
	_, err = oci.ExtractTarSafe(reader, dstDir, oci.ArchiveLimits{HandleWhiteouts: false})
	return err
}

func copyRegularFile(src, dst string, mode os.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return fmt.Errorf("open source file %s: %w", src, err)
	}
	defer in.Close()
	return oci.WriteRegularFileFromReader(dst, in, mode)
}
