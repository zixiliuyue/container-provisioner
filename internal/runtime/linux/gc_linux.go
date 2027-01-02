//go:build linux

package linux

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"syscall"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/oci"
)

// PinImage 锁定指定 OCI 镜像引用以防其在拉取前或外部流程中被 GC 回收；
// 本地 rootfs 目录/归档源无需锁定，直接返回幂等空闭包。
func (d *Driver) PinImage(ref string) (func(), error) {
	if oci.IsLocalRootfs(ref) {
		return func() {}, nil
	}
	if d.ociStore == nil {
		return nil, domain.MarkPermanent(errors.New("oci image store is not initialized"))
	}
	return d.ociStore.PinRef(ref)
}

// ActiveImageRefs 返回当前内存中全部受管容器记录的去重 Image 字符串列表（按字典序排列）。
func (d *Driver) ActiveImageRefs() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.activeImageRefsLocked()
}

func (d *Driver) activeImageRefsLocked() []string {
	if len(d.containers) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(d.containers))
	out := make([]string, 0, len(d.containers))
	for _, entry := range d.containers {
		if entry.image == "" {
			continue
		}
		if _, dup := seen[entry.image]; dup {
			continue
		}
		seen[entry.image] = struct{}{}
		out = append(out, entry.image)
	}
	sort.Strings(out)
	return out
}

// CollectImageGarbage 将 keepRefs 与当前受管容器镜像引用取并集后执行 OCI 镜像库 GC，
// 再在 d.mu -> d.overlayMu 保护下重取可达层键集合并回收孤儿 overlay-layers 目录，消除两阶段之间的竞态窗口。
func (d *Driver) CollectImageGarbage(keepRefs []string, maxUnusedBytes int64) (oci.GCResult, error) {
	if d.ociStore == nil {
		return oci.GCResult{}, domain.MarkPermanent(errors.New("oci image store is not initialized"))
	}
	allKeep := mergeUniqueRefs(keepRefs, d.ActiveImageRefs())
	res, err := d.ociStore.CollectGarbage(allKeep, maxUnusedBytes)
	if err != nil {
		return res, err
	}

	// 严格保持锁序 d.mu -> d.overlayMu -> oci.Store.gcMu，保证计算 keepKeys 与清理 overlay-layers 原子衔接。
	d.mu.Lock()
	d.overlayMu.Lock()
	defer d.overlayMu.Unlock()
	defer d.mu.Unlock()

	latestKeep := mergeUniqueRefs(keepRefs, d.activeImageRefsLocked())
	keepKeys, err := d.ociStore.CachedLayerKeys(latestKeep)
	if err != nil {
		return res, err
	}
	_, reclaimedOvl, ovlErr := d.pruneOverlayLayersLocked(keepKeys)
	res.ReclaimedBytes += reclaimedOvl
	if ovlErr != nil {
		return res, ovlErr
	}
	return res, nil
}

// PruneOverlayLayers 清理 `<StateDir>/overlay-layers/` 中既不在 keepLayerKeys 也不被活跃容器引用的孤儿物化层与 `.ready` 标记。
// 忽略 `.ovl-tmp-*` / `.ovl-marker-*` 等点前缀在途临时项，且绝不触碰 `<StateDir>/volumes/`。
func (d *Driver) PruneOverlayLayers(keepLayerKeys map[string]bool) (int, int64, error) {
	d.mu.Lock()
	d.overlayMu.Lock()
	defer d.overlayMu.Unlock()
	defer d.mu.Unlock()
	return d.pruneOverlayLayersLocked(keepLayerKeys)
}

func (d *Driver) pruneOverlayLayersLocked(keepLayerKeys map[string]bool) (int, int64, error) {
	entries, err := os.ReadDir(d.overlayLayersDir)
	if errors.Is(err, os.ErrNotExist) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, fmt.Errorf("read overlay layers dir %s: %w", d.overlayLayersDir, err)
	}

	protected := make(map[string]bool, len(keepLayerKeys))
	for k, keep := range keepLayerKeys {
		if keep {
			protected[k] = true
		}
	}
	for _, entry := range d.containers {
		for _, k := range entry.overlayLayerKeys {
			protected[k] = true
		}
	}

	candidates := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, overlayTmpDirPrefix) || strings.HasPrefix(name, overlayMarkerTmpPrefix) || strings.HasPrefix(name, ".") {
			continue
		}
		key := strings.TrimSuffix(name, overlayReadySuffix)
		if key != "" {
			candidates[key] = struct{}{}
		}
	}
	keys := make([]string, 0, len(candidates))
	for k := range candidates {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var (
		removed   int
		reclaimed int64
	)
	for _, key := range keys {
		if protected[key] {
			continue
		}
		layerPath := filepath.Join(d.overlayLayersDir, key)
		readyPath := layerPath + overlayReadySuffix
		keyRemoved := false
		if _, err := os.Lstat(layerPath); err == nil {
			reclaimed += walkSizeSameDeviceNoFollow(layerPath)
			if rmErr := removeOverlayEntryNoFollow(layerPath); rmErr != nil {
				return removed, reclaimed, fmt.Errorf("remove unused overlay layer %s: %w", layerPath, rmErr)
			}
			keyRemoved = true
		}
		if info, err := os.Lstat(readyPath); err == nil {
			reclaimed += info.Size()
			if rmErr := os.Remove(readyPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
				return removed, reclaimed, fmt.Errorf("remove unused overlay marker %s: %w", readyPath, rmErr)
			}
			keyRemoved = true
		}
		if keyRemoved {
			removed++
		}
	}
	return removed, reclaimed, nil
}

// PruneUnusedContainerDirs 扫描 `<StateDir>` 并移除既非受管容器也不在 keepContainerIDs 中的遗留容器目录。
// 严格跳过保留目录（images/volumes/overlay-layers）、点前缀条目、符号链接与普通文件；删除前先经 CleanupRootfs 卸载残留挂载点。
func (d *Driver) PruneUnusedContainerDirs(keepContainerIDs map[string]bool) (int, int64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	entries, err := os.ReadDir(d.stateDir)
	if errors.Is(err, os.ErrNotExist) {
		return 0, 0, nil
	}
	if err != nil {
		return 0, 0, fmt.Errorf("read state dir %s: %w", d.stateDir, err)
	}

	var (
		removed   int
		reclaimed int64
	)
	for _, entry := range entries {
		name := entry.Name()
		if isReservedStateDirName(name) || strings.HasPrefix(name, ".") {
			continue
		}
		if _, active := d.containers[name]; active || keepContainerIDs[name] {
			continue
		}
		ctrDir := filepath.Join(d.stateDir, name)
		info, err := os.Lstat(ctrDir)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return removed, reclaimed, fmt.Errorf("lstat state dir entry %s: %w", ctrDir, err)
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			continue
		}

		// 先按同文件系统不跟随软链接口径统计体积，再卸载清理残留挂载点与容器目录。
		dirSize := walkSizeSameDeviceNoFollow(ctrDir)
		if err := CleanupRootfs(ctrDir); err != nil {
			return removed, reclaimed, fmt.Errorf("cleanup unused container rootfs %s: %w", name, err)
		}
		if err := os.RemoveAll(ctrDir); err != nil && !errors.Is(err, os.ErrNotExist) {
			return removed, reclaimed, fmt.Errorf("remove unused container dir %s: %w", ctrDir, err)
		}
		removed++
		reclaimed += dirSize
	}
	return removed, reclaimed, nil
}

func extractOverlayLayerKeys(overlayLayersDir string, lowerDirs []string) []string {
	if len(lowerDirs) == 0 {
		return nil
	}
	cleanRoot := filepath.Clean(overlayLayersDir)
	var keys []string
	for _, p := range lowerDirs {
		clean := filepath.Clean(p)
		if filepath.Dir(clean) == cleanRoot {
			keys = append(keys, filepath.Base(clean))
		}
	}
	return keys
}

func mergeUniqueRefs(a, b []string) []string {
	seen := make(map[string]struct{}, len(a)+len(b))
	out := make([]string, 0, len(a)+len(b))
	for _, list := range [][]string{a, b} {
		for _, item := range list {
			if strings.TrimSpace(item) == "" {
				continue
			}
			if _, dup := seen[item]; dup {
				continue
			}
			seen[item] = struct{}{}
			out = append(out, item)
		}
	}
	return out
}

// walkSizeSameDeviceNoFollow 统计 root 占用字节数，不跟随符号链接且不跨文件系统设备号，
// 防止残留挂载（如 /proc、/sys 或 bind mount）导致统计卡顿或虚增释放量。
func walkSizeSameDeviceNoFollow(root string) int64 {
	rootInfo, err := os.Lstat(root)
	if err != nil {
		return 0
	}
	if rootInfo.Mode()&os.ModeSymlink != 0 || !rootInfo.IsDir() {
		return rootInfo.Size()
	}
	rootStat, hasRootDev := rootInfo.Sys().(*syscall.Stat_t)
	var total int64
	_ = filepath.WalkDir(root, func(p string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return nil
		}
		fi, err := os.Lstat(p)
		if err != nil {
			return nil
		}
		if hasRootDev {
			if st, ok := fi.Sys().(*syscall.Stat_t); ok && st.Dev != rootStat.Dev {
				if fi.IsDir() {
					return filepath.SkipDir
				}
				return nil
			}
		}
		if fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
			total += fi.Size()
		}
		return nil
	})
	return total
}
