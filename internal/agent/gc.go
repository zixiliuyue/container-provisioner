package agent

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sort"
	"strings"
	"syscall"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/oci"
)

const (
	defaultGCHighThresholdPercent = 85
	defaultGCLowThresholdPercent  = 75
	defaultGCCheckInterval        = 30 * time.Second
)

// NodeDiskPressureConfig 定义节点本地磁盘水位检测、滞回防抖污点上报与 OCI/容器目录 GC 策略。
type NodeDiskPressureConfig struct {
	Enabled              bool
	HighThresholdPercent int
	LowThresholdPercent  int
	CheckInterval        time.Duration
	MaxUnusedImageBytes  int64
	EvictNoExecute       bool
	StatfsFn             func(path string) (usedBytes, totalBytes uint64, err error)
	StateDir             string
}

// ImagePinDriver 由支持引用级 Pin/Unpin 的运行时驱动可选实现，
// 确保异步镜像拉取及交接启动窗口内镜像不会被并发 GC 回收。
type ImagePinDriver interface {
	PinImage(ref string) (func(), error)
}

// DiskGCDriver 由支持 OCI 镜像/Overlay 层 GC 与遗留容器目录清理的运行时驱动可选实现。
type DiskGCDriver interface {
	CollectImageGarbage(keepRefs []string, maxUnusedBytes int64) (oci.GCResult, error)
	PruneUnusedContainerDirs(keepContainerIDs map[string]bool) (int, int64, error)
}

// normalizeDiskPressureConfig 校验并补全磁盘压力 GC 配置；
// 启用时执行 fail-closed 检查，拒绝越界阈值、负字节预算及缺失采样路径/注入函数。
func normalizeDiskPressureConfig(cfg NodeDiskPressureConfig) (NodeDiskPressureConfig, error) {
	if !cfg.Enabled {
		return cfg, nil
	}
	if cfg.HighThresholdPercent <= 0 {
		cfg.HighThresholdPercent = defaultGCHighThresholdPercent
	}
	if cfg.LowThresholdPercent <= 0 {
		cfg.LowThresholdPercent = defaultGCLowThresholdPercent
	}
	if cfg.CheckInterval <= 0 {
		cfg.CheckInterval = defaultGCCheckInterval
	}
	if cfg.LowThresholdPercent < 1 || cfg.HighThresholdPercent > 99 || cfg.LowThresholdPercent >= cfg.HighThresholdPercent {
		return NodeDiskPressureConfig{}, fmt.Errorf(
			"agent invalid disk_pressure thresholds: low=%d high=%d (must satisfy 1 <= low < high <= 99)",
			cfg.LowThresholdPercent, cfg.HighThresholdPercent,
		)
	}
	if cfg.MaxUnusedImageBytes < 0 {
		return NodeDiskPressureConfig{}, fmt.Errorf("agent invalid disk_pressure max_unused_image_bytes=%d (must be >= 0)", cfg.MaxUnusedImageBytes)
	}
	cfg.StateDir = strings.TrimSpace(cfg.StateDir)
	if cfg.StatfsFn == nil && cfg.StateDir == "" {
		return NodeDiskPressureConfig{}, errors.New("agent disk_pressure requires state_dir or statfs_fn when enabled")
	}
	return cfg, nil
}

// defaultStatfs 采集 path 所在文件系统的已用与总字节数。
// 以 Bavail（非特权可用块）计算剩余空间，避免 root 保留块掩盖真实低水位风险而错过 GC 时机。
func defaultStatfs(path string) (usedBytes, totalBytes uint64, err error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, 0, err
	}
	if st.Blocks == 0 || st.Bsize <= 0 {
		return 0, 0, fmt.Errorf("invalid statfs metrics for %s: blocks=%d bsize=%d", path, st.Blocks, st.Bsize)
	}
	bsize := uint64(st.Bsize)
	total := st.Blocks * bsize
	avail := st.Bavail * bsize
	if avail > total {
		avail = total
	}
	return total - avail, total, nil
}

// collectProtectedSet 短锁 a.mu 收集当前受保护的镜像引用与容器 ID 集合。
// 覆盖 managed 中的全部状态（含 pulling/Starting/Running/Stopping/Stopped/Failed），
// 防止正在拉取、退避重试或待上报终态的容器目录及镜像被误回收。
func (a *Agent) collectProtectedSet() (images []string, containerIDs map[string]bool) {
	a.mu.Lock()
	defer a.mu.Unlock()

	seenImages := make(map[string]struct{}, len(a.managed))
	containerIDs = make(map[string]bool, len(a.managed))
	for id, entry := range a.managed {
		containerIDs[id] = true
		if entry == nil || entry.Spec.Image == "" {
			continue
		}
		if _, dup := seenImages[entry.Spec.Image]; dup {
			continue
		}
		seenImages[entry.Spec.Image] = struct{}{}
		images = append(images, entry.Spec.Image)
	}
	sort.Strings(images)
	return images, containerIDs
}

func (a *Agent) sampleDiskUsagePercent() (float64, error) {
	fn := a.cfg.DiskPressure.StatfsFn
	if fn == nil {
		fn = defaultStatfs
	}
	used, total, err := fn(a.cfg.DiskPressure.StateDir)
	if err != nil {
		return 0, err
	}
	if total == 0 {
		return 0, fmt.Errorf("disk statfs returned zero total bytes for %q", a.cfg.DiskPressure.StateDir)
	}
	if used > total {
		used = total
	}
	// 使用浮点百分比与阈值比较，避免整数截断把 74.9% 提前归入 < 75% 造成滞回边界抖动。
	return (float64(used) / float64(total)) * 100.0, nil
}

// runGCLoop 启动即执行首轮水位采样，随后按 CheckInterval 周期巡检直至 ctx 取消。
func (a *Agent) runGCLoop(ctx context.Context) {
	cfg := a.cfg.DiskPressure
	log.Printf("agent[%s]: disk GC loop started (state_dir=%s, high=%d%%, low=%d%%, interval=%s, max_unused_bytes=%d, no_execute=%v)",
		a.cfg.NodeID, cfg.StateDir, cfg.HighThresholdPercent, cfg.LowThresholdPercent,
		cfg.CheckInterval, cfg.MaxUnusedImageBytes, cfg.EvictNoExecute)

	a.gcCheckOnce(ctx)

	ticker := time.NewTicker(cfg.CheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			log.Printf("agent[%s]: disk GC loop stopped", a.cfg.NodeID)
			return
		case <-ticker.C:
			a.gcCheckOnce(ctx)
		}
	}
}

// gcCheckOnce 执行单轮磁盘水位检测、必要时的锁外 GC 与 [Low, High] 滞回状态转移。
// 全程不持有 reconcileMu 与长锁 a.mu，依赖底层驱动内部锁序及 PinImage 保护并发安全，避免慢 GC 阻塞心跳与控制操作。
func (a *Agent) gcCheckOnce(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	cfg := a.cfg.DiskPressure
	high := float64(cfg.HighThresholdPercent)
	low := float64(cfg.LowThresholdPercent)

	pct, err := a.sampleDiskUsagePercent()
	if err != nil {
		log.Printf("agent[%s]: disk usage sample failed: %v", a.cfg.NodeID, err)
		return
	}

	if pct < high {
		if pct < low {
			// 仅在水位严格低于 LowThresholdPercent 时解除压力标记，避免在阈值附近来回振荡刷写污点。
			if a.diskPressure.Swap(false) {
				log.Printf("agent[%s]: disk pressure cleared (usage=%.2f%% < low=%d%%)", a.cfg.NodeID, pct, cfg.LowThresholdPercent)
				a.signalHeartbeatWake()
			}
		}
		return
	}

	log.Printf("agent[%s]: disk usage %.2f%% >= high=%d%%, running GC", a.cfg.NodeID, pct, cfg.HighThresholdPercent)
	if gcDrv, ok := a.drv.(DiskGCDriver); ok {
		protectedImages, protectedIDs := a.collectProtectedSet()
		removedDirs, reclaimedDirs, dirErr := gcDrv.PruneUnusedContainerDirs(protectedIDs)
		if dirErr != nil {
			// 目录清理失败不阻断镜像 GC，尽力最大化释放磁盘空间。
			log.Printf("agent[%s]: prune unused container dirs failed: %v", a.cfg.NodeID, dirErr)
		}
		gcRes, imgErr := gcDrv.CollectImageGarbage(protectedImages, cfg.MaxUnusedImageBytes)
		if imgErr != nil {
			log.Printf("agent[%s]: collect image garbage failed: %v", a.cfg.NodeID, imgErr)
		}
		if removedDirs > 0 || len(gcRes.RemovedRefs) > 0 || len(gcRes.RemovedLayers) > 0 || len(gcRes.RemovedBlobs) > 0 || gcRes.ReclaimedBytes > 0 || reclaimedDirs > 0 {
			log.Printf("agent[%s]: GC completed (removed_dirs=%d dir_bytes=%d removed_refs=%d removed_layers=%d removed_blobs=%d image_bytes=%d)",
				a.cfg.NodeID, removedDirs, reclaimedDirs, len(gcRes.RemovedRefs), len(gcRes.RemovedLayers), len(gcRes.RemovedBlobs), gcRes.ReclaimedBytes)
		}
	} else {
		log.Printf("agent[%s]: runtime driver %q does not implement DiskGCDriver, skipping cleanup", a.cfg.NodeID, a.drv.Name())
	}

	if ctx.Err() != nil {
		return
	}

	// GC 后复采水位：若仍 >= High 则立即置位压力并唤醒心跳；若复采失败保守按有压力处理；
	// 若已回落至 [Low, High) 区间则保持既有状态以维持滞回语义。
	postPct, postErr := a.sampleDiskUsagePercent()
	if postErr != nil {
		log.Printf("agent[%s]: post-GC disk usage sample failed: %v", a.cfg.NodeID, postErr)
		if !a.diskPressure.Swap(true) {
			a.signalHeartbeatWake()
		}
		return
	}
	if postPct >= high {
		if !a.diskPressure.Swap(true) {
			log.Printf("agent[%s]: disk pressure asserted after GC (usage=%.2f%% >= high=%d%%)", a.cfg.NodeID, postPct, cfg.HighThresholdPercent)
			a.signalHeartbeatWake()
		}
		return
	}
	if postPct < low {
		if a.diskPressure.Swap(false) {
			log.Printf("agent[%s]: disk pressure cleared after GC (usage=%.2f%% < low=%d%%)", a.cfg.NodeID, postPct, cfg.LowThresholdPercent)
			a.signalHeartbeatWake()
		}
	}
}
