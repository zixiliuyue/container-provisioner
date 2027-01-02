package controlplane

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sort"
	"strings"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"github.com/zixiliuyue/container-provisioner/internal/store"
)

// reconcileJobsLocked 在持有 reconcileMu 期间对账全部批处理 Job：
//   - 保留已终结（Succeeded/Failed）的子容器历史记录直至 Job 被显式删除，保证切主或重启后完成计数 100% 确定；
//   - 判定 Completed（Succeeded >= Completions -> Complete；Failed > BackoffLimit -> BackoffLimitExceeded）；
//   - 未完成时按 min(Parallelism - active, Completions - succeeded - active) 并发补齐子容器；
//   - Deleting 态先停删全部子容器，归零后 FinalizeDeleteJob 解除对 CronJob 的引用保护。
func (s *Server) reconcileJobsLocked(ctx context.Context) {
	jobs := s.store.ListJobs(store.JobFilter{})
	if len(jobs) == 0 {
		return
	}
	for _, job := range jobs {
		if ctx != nil && ctx.Err() != nil {
			return
		}
		children := s.store.ListContainers(store.ContainerFilter{
			OwnerKind: domain.OwnerKindJob,
			OwnerID:   job.ID,
		})
		if job.Deleting {
			if err := s.reconcileJobDeleteLocked(job, children); errors.Is(err, raft.ErrNotLeader) {
				return
			}
			continue
		}

		var (
			succeeded        int32
			failed           int32
			active           int32
			activeContainers []domain.ContainerRecord
		)
		for _, c := range children {
			switch {
			case c.ActualState == domain.ActualStopped && c.ExitCode == 0:
				succeeded++
			case c.ActualState == domain.ActualFailed || (c.ActualState == domain.ActualStopped && c.ExitCode != 0):
				failed++
			case c.DesiredState == domain.DesiredRunning:
				active++
				activeContainers = append(activeContainers, c)
			}
		}

		completed := job.Completed
		reason := job.CompletionReason
		justCompleted := false
		if !completed {
			if succeeded >= job.Completions {
				completed = true
				reason = "Complete"
				justCompleted = true
			} else if failed > job.BackoffLimit {
				completed = true
				reason = "BackoffLimitExceeded"
				justCompleted = true
			}
		}

		if completed {
			// 任务已达终态，优雅回收仍在运行的盈余副本（不触碰已完成历史记录）。
			for _, c := range activeContainers {
				if err := s.deleteWorkloadContainerLocked(c.ID); errors.Is(err, raft.ErrNotLeader) {
					return
				}
			}
		} else {
			remaining := job.Completions - succeeded - active
			canSpawn := job.Parallelism - active
			toSpawn := remaining
			if canSpawn < toSpawn {
				toSpawn = canSpawn
			}
			for i := int32(0); i < toSpawn; i++ {
				if ctx != nil && ctx.Err() != nil {
					return
				}
				if _, err := s.createAndScheduleJobPodLocked(ctx, job); err != nil {
					if errors.Is(err, raft.ErrNotLeader) {
						return
					}
					if errors.Is(err, store.ErrWorkloadDeleting) || errors.Is(err, store.ErrNotFound) {
						break
					}
					log.Printf("controlplane: create job %s pod failed: %v", job.ID, err)
					break
				}
				active++
			}
		}

		_, _, updErr := s.updateJobCAS(job.ID, func(cur *domain.JobRecord) error {
			if cur.Deleting {
				return errNoOp
			}
			if cur.Succeeded == succeeded && cur.Failed == failed && cur.Active == active &&
				cur.Completed == completed && cur.CompletionReason == reason {
				return errNoOp
			}
			cur.Succeeded = succeeded
			cur.Failed = failed
			cur.Active = active
			cur.Completed = completed
			cur.CompletionReason = reason
			return nil
		})
		if errors.Is(updErr, raft.ErrNotLeader) {
			return
		}
		if updErr != nil && !errors.Is(updErr, store.ErrNotFound) {
			log.Printf("controlplane: update job %s status failed: %v", job.ID, updErr)
		}
		if justCompleted {
			evType := domain.EventNormal
			evReason := "JobCompleted"
			if reason == "BackoffLimitExceeded" {
				evType = domain.EventWarning
				evReason = "JobFailed"
			}
			s.emitEvent(domain.EventRecord{
				Type:         evType,
				Reason:       evReason,
				ResourceKind: "Job",
				ResourceID:   job.ID,
				Namespace:    job.Namespace,
				Message:      fmt.Sprintf("job %s finished (%s: succeeded=%d, failed=%d)", job.Name, reason, succeeded, failed),
			})
		}
	}
}

func (s *Server) reconcileJobDeleteLocked(job domain.JobRecord, children []domain.ContainerRecord) error {
	for _, c := range children {
		if c.DesiredState == domain.DesiredDeleted {
			if s.canFinalizeImmediately(c.NodeID) {
				if err := s.finalizeDeleteCAS(c.ID); errors.Is(err, raft.ErrNotLeader) {
					return err
				}
			}
			continue
		}
		if err := s.deleteWorkloadContainerLocked(c.ID); errors.Is(err, raft.ErrNotLeader) {
			return err
		}
	}
	if len(s.store.ListContainers(store.ContainerFilter{OwnerKind: domain.OwnerKindJob, OwnerID: job.ID})) > 0 {
		return nil
	}
	if err := s.finalizeDeleteJobCAS(job.ID); err != nil {
		return err
	}
	s.emitEvent(domain.EventRecord{
		Type:         domain.EventNormal,
		Reason:       "JobDeleted",
		ResourceKind: "Job",
		ResourceID:   job.ID,
		Namespace:    job.Namespace,
		Message:      fmt.Sprintf("job %s (%s) deleted", job.Name, job.ID),
	})
	return nil
}

func (s *Server) createAndScheduleJobPodLocked(ctx context.Context, job domain.JobRecord) (domain.ContainerRecord, error) {
	if ctx != nil && ctx.Err() != nil {
		return domain.ContainerRecord{}, ctx.Err()
	}
	id, err := generateContainerID()
	if err != nil {
		return domain.ContainerRecord{}, err
	}
	rec := domain.ContainerRecord{
		ID:            id,
		Namespace:     job.Namespace,
		Name:          fmt.Sprintf("%s-%s", job.Name, strings.TrimPrefix(id, "ctr-")),
		Spec:          job.Template,
		DesiredState:  domain.DesiredRunning,
		ActualState:   domain.ActualPending,
		OwnerKind:     domain.OwnerKindJob,
		OwnerID:       job.ID,
		OwnerRevision: 1,
		OwnerSpecHash: job.SpecHash,
	}
	return s.createAndScheduleWorkloadContainerLocked(rec, fmt.Sprintf("job %s", job.ID))
}

// reconcileCronJobsLocked 在持有 reconcileMu 期间对账全部 CronJob：
//   - Deleting 态：级联标记全部子 Job 为 Deleting，等待 Jobs 控制器清理归零后 FinalizeDeleteCronJob；
//   - 稳态：刷新 ActiveJobIDs 与单调 LastSuccessfulTime；
//   - 到期触发统一经由单帧原子命令 store.ScheduleCronJobRun（基于 "cjslot:" 隔离槽位与 Version CAS），
//     确保多节点 Raft 切主竞态下同一分钟槽位严格至多派生 1 个 Job。
func (s *Server) reconcileCronJobsLocked(ctx context.Context, now time.Time) {
	cronJobs := s.store.ListCronJobs(store.WorkloadFilter{})
	if len(cronJobs) == 0 {
		return
	}
	for _, cj := range cronJobs {
		if ctx != nil && ctx.Err() != nil {
			return
		}
		childJobs := s.store.ListJobs(store.JobFilter{CronJobID: cj.ID})
		if cj.Deleting {
			if err := s.reconcileCronJobDeleteLocked(cj, childJobs); errors.Is(err, raft.ErrNotLeader) {
				return
			}
			continue
		}

		var activeIDs []string
		lastSuccess := cj.LastSuccessfulTime
		for _, j := range childJobs {
			if !j.Completed && !j.Deleting {
				activeIDs = append(activeIDs, j.ID)
			}
			if j.Completed && j.CompletionReason == "Complete" {
				if lastSuccess == nil || j.UpdatedAt.After(*lastSuccess) {
					ts := j.UpdatedAt.UTC()
					lastSuccess = &ts
				}
			}
		}
		sort.Strings(activeIDs)

		if !stringSlicesEqual(cj.ActiveJobIDs, activeIDs) || !timePtrsEqual(cj.LastSuccessfulTime, lastSuccess) {
			updated, changed, updErr := s.updateCronJobCAS(cj.ID, func(cur *domain.CronJobRecord) error {
				if cur.Deleting {
					return errNoOp
				}
				if stringSlicesEqual(cur.ActiveJobIDs, activeIDs) && timePtrsEqual(cur.LastSuccessfulTime, lastSuccess) {
					return errNoOp
				}
				cur.ActiveJobIDs = append([]string(nil), activeIDs...)
				if lastSuccess != nil {
					ts := *lastSuccess
					cur.LastSuccessfulTime = &ts
				}
				return nil
			})
			if errors.Is(updErr, raft.ErrNotLeader) {
				return
			}
			if updErr != nil && !errors.Is(updErr, store.ErrNotFound) {
				log.Printf("controlplane: update cronjob %s status failed: %v", cj.ID, updErr)
				continue
			}
			if changed {
				cj = updated
			}
		}

		if cj.Suspend {
			continue
		}
		slotTime, due := domain.DueScheduleSlot(cj.Schedule, cj.LastScheduleTime, now)
		if !due {
			continue
		}
		jobID := fmt.Sprintf("job-%s-%d", cj.ID, slotTime.Unix())
		jobName := domain.CronJobChildName(cj.Name, slotTime.Unix())
		res, err := s.store.ScheduleCronJobRun(cj.ID, cj.Version, slotTime, jobID, jobName)
		if err != nil {
			if errors.Is(err, store.ErrCompactFailed) {
				log.Printf("controlplane: auto compact failed after scheduling cronjob %s slot=%s: %v", cj.ID, slotTime.Format(time.RFC3339), err)
			} else if errors.Is(err, raft.ErrNotLeader) {
				return
			} else if errors.Is(err, store.ErrVersionConflict) || errors.Is(err, store.ErrNotFound) || errors.Is(err, store.ErrWorkloadDeleting) {
				continue
			} else {
				log.Printf("controlplane: schedule cronjob %s slot=%s failed: %v", cj.ID, slotTime.Format(time.RFC3339), err)
				continue
			}
		}
		if res.Created {
			s.emitEvent(domain.EventRecord{
				Type:         domain.EventNormal,
				Reason:       "CronJobScheduled",
				ResourceKind: "CronJob",
				ResourceID:   cj.ID,
				Namespace:    cj.Namespace,
				Message:      fmt.Sprintf("cronjob %s scheduled job %s at %s", cj.Name, res.Job.ID, slotTime.UTC().Format(time.RFC3339)),
			})
			// 立即唤醒下一轮对账，加速新派生 Job 拉起容器及 Replace 策略中被替换旧 Job 停止清理。
			s.triggerReconcileAsync()
		}
	}
}

func (s *Server) reconcileCronJobDeleteLocked(cj domain.CronJobRecord, childJobs []domain.JobRecord) error {
	for _, j := range childJobs {
		if j.Deleting {
			continue
		}
		_, _, err := s.updateJobCAS(j.ID, func(cur *domain.JobRecord) error {
			if cur.Deleting {
				return errNoOp
			}
			cur.Deleting = true
			return nil
		})
		if errors.Is(err, raft.ErrNotLeader) {
			return err
		}
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			log.Printf("controlplane: mark child job %s deleting for cronjob %s failed: %v", j.ID, cj.ID, err)
		}
	}
	if len(s.store.ListJobs(store.JobFilter{CronJobID: cj.ID})) > 0 {
		return nil
	}
	if err := s.finalizeDeleteCronJobCAS(cj.ID); err != nil {
		return err
	}
	s.emitEvent(domain.EventRecord{
		Type:         domain.EventNormal,
		Reason:       "CronJobDeleted",
		ResourceKind: "CronJob",
		ResourceID:   cj.ID,
		Namespace:    cj.Namespace,
		Message:      fmt.Sprintf("cronjob %s (%s) deleted", cj.Name, cj.ID),
	})
	return nil
}

func (s *Server) finalizeDeleteJobCAS(jobID string) error {
	for i := 0; i < maxCASRetries; i++ {
		cur, err := s.store.GetJob(jobID)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return nil
			}
			return err
		}
		err = s.store.FinalizeDeleteJob(jobID, cur.Version)
		if err == nil || errors.Is(err, store.ErrCompactFailed) {
			if errors.Is(err, store.ErrCompactFailed) {
				log.Printf("controlplane: auto compact failed after finalizing job %s: %v", jobID, err)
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
	return fmt.Errorf("%w: finalize job %s", store.ErrVersionConflict, jobID)
}

func (s *Server) finalizeDeleteCronJobCAS(cjID string) error {
	for i := 0; i < maxCASRetries; i++ {
		cur, err := s.store.GetCronJob(cjID)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return nil
			}
			return err
		}
		err = s.store.FinalizeDeleteCronJob(cjID, cur.Version)
		if err == nil || errors.Is(err, store.ErrCompactFailed) {
			if errors.Is(err, store.ErrCompactFailed) {
				log.Printf("controlplane: auto compact failed after finalizing cronjob %s: %v", cjID, err)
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
	return fmt.Errorf("%w: finalize cronjob %s", store.ErrVersionConflict, cjID)
}

func stringSlicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func timePtrsEqual(a, b *time.Time) bool {
	if a == nil && b == nil {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	return a.Equal(*b)
}
