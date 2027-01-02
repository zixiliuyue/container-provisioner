package controlplane

import (
	"context"
	"errors"
	"fmt"
	"log"
	"math"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"github.com/zixiliuyue/container-provisioner/internal/store"
)

const (
	// hpaStatsMaxAge 强制过滤超过 15 秒的陈旧指标，避免节点失联或采集停顿期间依据过期数据误扩缩。
	hpaStatsMaxAge = 15 * time.Second
	// hpaDeadzone 定义 ±10% 容忍死区，抑制指标小幅抖动引发频繁无效扩缩容。
	hpaDeadzone = 0.10
)

// reconcileHPAsLocked 在持有 reconcileMu 期间对账全部 HPA：
//  1. 优先清理 Deleting==true 的 HPA 并调用 FinalizeDeleteHPA，及时解除目标 Deployment 删除守卫；
//  2. 仅统计目标 Deployment 下 DesiredRunning && ActualRunning && Ready && nodeReady 且样本未超过 15s 的容器；
//  3. 按 CPU/Mem 各目标利用率的最大比例计算 ceil(current * ratio)，叠加 ±10% 死区、[Min, Max] 截断与独立升降冷却窗口。
func (s *Server) reconcileHPAsLocked(ctx context.Context, now time.Time) {
	hpas := s.store.ListHPAs(store.WorkloadFilter{})
	if len(hpas) == 0 {
		return
	}
	nodes := s.store.ListNodes()
	nodeReady := make(map[string]bool, len(nodes))
	for _, n := range nodes {
		nodeReady[n.ID] = n.Connectivity == domain.NodeReady
	}
	stats := s.SnapshotStats()

	for _, hpa := range hpas {
		if ctx != nil && ctx.Err() != nil {
			return
		}
		if hpa.Deleting {
			if err := s.finalizeDeleteHPACAS(hpa.ID); err != nil {
				if errors.Is(err, raft.ErrNotLeader) {
					return
				}
				log.Printf("controlplane: finalize deleting hpa %s failed: %v", hpa.ID, err)
				continue
			}
			s.emitEvent(domain.EventRecord{
				Type:         domain.EventNormal,
				Reason:       "HPADeleted",
				ResourceKind: "HPA",
				ResourceID:   hpa.ID,
				Namespace:    hpa.Namespace,
				Message:      fmt.Sprintf("hpa %s (%s) deleted", hpa.Name, hpa.ID),
			})
			continue
		}

		dep, err := s.store.GetDeploymentInNamespace(hpa.Namespace, hpa.TargetDeployment)
		if err != nil {
			if !errors.Is(err, store.ErrNotFound) {
				log.Printf("controlplane: hpa %s get deployment %s/%s failed: %v", hpa.ID, hpa.Namespace, hpa.TargetDeployment, err)
			}
			continue
		}
		if dep.Deleting {
			continue
		}

		containers := s.store.ListContainers(store.ContainerFilter{DeploymentID: dep.ID})
		var (
			sumCPUPct      float64
			sumCPUCap      float64
			cpuSamples     int
			sumMemBytes    float64
			sumMemCapBytes float64
			memSamples     int
		)
		for _, c := range containers {
			if c.DesiredState != domain.DesiredRunning || c.ActualState != domain.ActualRunning || !c.Ready || !nodeReady[c.NodeID] {
				continue
			}
			st, ok := stats[c.ID]
			// 样本缺失、时间戳为零或已超过 15s 陈旧阈值均跳过，防止用失真快照触发扩缩。
			if !ok || st.CollectedAt.IsZero() || now.Sub(st.CollectedAt) > hpaStatsMaxAge {
				continue
			}
			// 仅将存在有效新鲜样本的容器容量纳入分母，避免刚就绪尚未上报指标的副本拉低均值。
			if hpa.TargetCPUPercent > 0 && c.Spec.Resources.CPUMillis > 0 {
				sumCPUPct += st.CPUPercent
				sumCPUCap += float64(c.Spec.Resources.CPUMillis) / 10.0
				cpuSamples++
			}
			if hpa.TargetMemPercent > 0 && c.Spec.Resources.MemoryMB > 0 {
				sumMemBytes += float64(st.MemoryBytes)
				sumMemCapBytes += float64(c.Spec.Resources.MemoryMB) * 1024 * 1024
				memSamples++
			}
		}

		var (
			hasRatio  bool
			bestRatio float64
			obsCPU    int32
			obsMem    int32
		)
		if cpuSamples > 0 && sumCPUCap > 0 {
			cpuUtilPct := (sumCPUPct / sumCPUCap) * 100.0
			obsCPU = int32(math.Round(cpuUtilPct))
			ratio := cpuUtilPct / float64(hpa.TargetCPUPercent)
			if !hasRatio || ratio > bestRatio {
				bestRatio = ratio
				hasRatio = true
			}
		}
		if memSamples > 0 && sumMemCapBytes > 0 {
			memUtilPct := (sumMemBytes / sumMemCapBytes) * 100.0
			obsMem = int32(math.Round(memUtilPct))
			ratio := memUtilPct / float64(hpa.TargetMemPercent)
			if !hasRatio || ratio > bestRatio {
				bestRatio = ratio
				hasRatio = true
			}
		}
		if !hasRatio {
			// 所有已就绪副本指标均缺失或过期，本轮跳过扩缩且不推进 LastScaleAt。
			continue
		}

		current := dep.Replicas
		desired := current
		// 仅当当前副本数已处于 [Min, Max] 且比例落在 ±10% 死区内时保持不变；越界副本仍强制收敛回区间。
		if math.Abs(bestRatio-1.0) > hpaDeadzone || current < hpa.MinReplicas || current > hpa.MaxReplicas {
			if math.Abs(bestRatio-1.0) > hpaDeadzone {
				desired = int32(math.Ceil(float64(current) * bestRatio))
			}
			if desired < hpa.MinReplicas {
				desired = hpa.MinReplicas
			}
			if desired > hpa.MaxReplicas {
				desired = hpa.MaxReplicas
			}
		}

		scaled := false
		if desired != current && s.hpaCooldownElapsed(hpa, current, desired, now) {
			_, depErr := s.store.UpdateDeployment(dep.ID, dep.Version, func(d *domain.DeploymentRecord) error {
				if d.Deleting {
					return store.ErrDeploymentDeleting
				}
				if d.Replicas == desired {
					return errNoOp
				}
				d.Replicas = desired
				return nil
			})
			if depErr == nil || errors.Is(depErr, store.ErrCompactFailed) {
				if errors.Is(depErr, store.ErrCompactFailed) {
					log.Printf("controlplane: auto compact failed after hpa %s scaled deployment %s: %v", hpa.ID, dep.ID, depErr)
				}
				scaled = true
			} else if errors.Is(depErr, raft.ErrNotLeader) {
				return
			} else if !errors.Is(depErr, errNoOp) && !errors.Is(depErr, store.ErrVersionConflict) &&
				!errors.Is(depErr, store.ErrNotFound) && !errors.Is(depErr, store.ErrDeploymentDeleting) {
				log.Printf("controlplane: hpa %s scale deployment %s failed: %v", hpa.ID, dep.ID, depErr)
			}
		}

		nextCurrent := current
		var nextLastScaleAt *time.Time
		if scaled {
			nextCurrent = desired
			ts := now.UTC()
			nextLastScaleAt = &ts
		}
		_, _, updErr := s.updateHPACAS(hpa.ID, func(cur *domain.HPARecord) error {
			if cur.Deleting {
				return errNoOp
			}
			changed := cur.CurrentReplicas != nextCurrent ||
				cur.DesiredReplicas != desired ||
				cur.CurrentCPUPercent != obsCPU ||
				cur.CurrentMemPercent != obsMem
			if !scaled && !changed {
				return errNoOp
			}
			cur.CurrentReplicas = nextCurrent
			cur.DesiredReplicas = desired
			cur.CurrentCPUPercent = obsCPU
			cur.CurrentMemPercent = obsMem
			if scaled && nextLastScaleAt != nil {
				ts := *nextLastScaleAt
				cur.LastScaleAt = &ts
			}
			return nil
		})
		if errors.Is(updErr, raft.ErrNotLeader) {
			return
		}
		if updErr != nil && !errors.Is(updErr, store.ErrNotFound) {
			log.Printf("controlplane: update hpa %s status failed: %v", hpa.ID, updErr)
		}
		if scaled {
			s.emitEvent(domain.EventRecord{
				Type:         domain.EventNormal,
				Reason:       "HPAScaled",
				ResourceKind: "HPA",
				ResourceID:   hpa.ID,
				Namespace:    hpa.Namespace,
				Message:      fmt.Sprintf("hpa %s scaled deployment %s from %d to %d (cpu=%d%%, mem=%d%%)", hpa.Name, dep.Name, current, desired, obsCPU, obsMem),
			})
		}
	}
}

func (s *Server) hpaCooldownElapsed(hpa domain.HPARecord, current, desired int32, now time.Time) bool {
	if hpa.LastScaleAt == nil {
		return true
	}
	var cooldownSec int32
	if desired > current {
		cooldownSec = hpa.ScaleUpCooldownSec
		if cooldownSec <= 0 {
			cooldownSec = domain.DefaultHPAScaleUpCooldownSec
		}
	} else {
		cooldownSec = hpa.ScaleDownCooldownSec
		if cooldownSec <= 0 {
			cooldownSec = domain.DefaultHPAScaleDownCooldownSec
		}
	}
	return now.Sub(*hpa.LastScaleAt) >= time.Duration(cooldownSec)*time.Second
}

func (s *Server) finalizeDeleteHPACAS(hpaID string) error {
	for i := 0; i < maxCASRetries; i++ {
		cur, err := s.store.GetHPA(hpaID)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return nil
			}
			return err
		}
		err = s.store.FinalizeDeleteHPA(hpaID, cur.Version)
		if err == nil || errors.Is(err, store.ErrCompactFailed) {
			if errors.Is(err, store.ErrCompactFailed) {
				log.Printf("controlplane: auto compact failed after finalizing hpa %s: %v", hpaID, err)
			}
			return nil
		}
		if errors.Is(err, store.ErrNotFound) {
			return nil
		}
		if errors.Is(err, store.ErrVersionConflict) {
			continue
		}
		return err
	}
	return fmt.Errorf("%w: finalize hpa %s", store.ErrVersionConflict, hpaID)
}
