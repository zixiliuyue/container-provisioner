package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"path"
	"strconv"
	"strings"
	"time"
)

// 工作负载控制器归属类型常量，写入 ContainerRecord.OwnerKind（与 DeploymentID 严格解耦）。
const (
	OwnerKindDaemonSet   = "DaemonSet"
	OwnerKindStatefulSet = "StatefulSet"
	OwnerKindJob         = "Job"
)

// IsValidOwnerKind 判断归属类型是否为 Phase 11 已登记的合法工作负载控制器枚举。
func IsValidOwnerKind(kind string) bool {
	switch kind {
	case OwnerKindDaemonSet, OwnerKindStatefulSet, OwnerKindJob:
		return true
	default:
		return false
	}
}

// 工作负载默认参数与边界常量。
const (
	DefaultHPAScaleUpCooldownSec   int32 = 60
	DefaultHPAScaleDownCooldownSec int32 = 300
	MaxHPATargetPercent            int32 = 10000
	DefaultJobBackoffLimit         int32 = 6
	maxVolumeNameLen                     = 64
	volumeHashDigestLen                  = 10
	maxCronSearchYears                   = 29
)

// ConcurrencyPolicy 定义 CronJob 在前一周期 Job 尚未完成时对新触发槽位的并发处置策略。
type ConcurrencyPolicy string

const (
	ConcurrencyAllow   ConcurrencyPolicy = "Allow"
	ConcurrencyForbid  ConcurrencyPolicy = "Forbid"
	ConcurrencyReplace ConcurrencyPolicy = "Replace"
)

// PodManagementPolicy 定义 StatefulSet 副本创建、缩容与更新的顺序策略。
type PodManagementPolicy string

const (
	OrderedReady PodManagementPolicy = "OrderedReady"
	Parallel     PodManagementPolicy = "Parallel"
)

// HPARecord 描述针对指定 Deployment 的水平自动扩缩容策略与最近一次控制面对账观测状态。
type HPARecord struct {
	ID                   string     `json:"id"`
	Namespace            string     `json:"namespace,omitempty"`
	Name                 string     `json:"name"`
	TargetDeployment     string     `json:"target_deployment"`
	MinReplicas          int32      `json:"min_replicas"`
	MaxReplicas          int32      `json:"max_replicas"`
	TargetCPUPercent     int32      `json:"target_cpu_percent,omitempty"`
	TargetMemPercent     int32      `json:"target_mem_percent,omitempty"`
	ScaleUpCooldownSec   int32      `json:"scale_up_cooldown_sec,omitempty"`
	ScaleDownCooldownSec int32      `json:"scale_down_cooldown_sec,omitempty"`
	LastScaleAt          *time.Time `json:"last_scale_at,omitempty"`
	CurrentReplicas      int32      `json:"current_replicas"`
	DesiredReplicas      int32      `json:"desired_replicas"`
	CurrentCPUPercent    int32      `json:"current_cpu_percent,omitempty"`
	CurrentMemPercent    int32      `json:"current_mem_percent,omitempty"`
	Version              uint64     `json:"version"`
	Deleting             bool       `json:"deleting,omitempty"`
	CreatedAt            time.Time  `json:"created_at"`
	UpdatedAt            time.Time  `json:"updated_at"`
}

// DaemonSetRecord 描述确保每个符合条件的健康节点运行恰好一个副本的守卫工作负载。
type DaemonSetRecord struct {
	ID                     string        `json:"id"`
	Namespace              string        `json:"namespace,omitempty"`
	Name                   string        `json:"name"`
	Template               ContainerSpec `json:"template"`
	Revision               uint64        `json:"revision"`
	SpecHash               string        `json:"spec_hash,omitempty"`
	DesiredNumberScheduled int32         `json:"desired_number_scheduled"`
	CurrentNumberScheduled int32         `json:"current_number_scheduled"`
	NumberReady            int32         `json:"number_ready"`
	Version                uint64        `json:"version"`
	Deleting               bool          `json:"deleting,omitempty"`
	CreatedAt              time.Time     `json:"created_at"`
	UpdatedAt              time.Time     `json:"updated_at"`
}

// JobSpec 定义一次性批处理任务或 CronJob 模板的不可变执行参数。
// BackoffLimit 允许显式为 0（不重试），调用方如需默认 6 应在请求入参缺省分支补齐。
type JobSpec struct {
	Completions  int32         `json:"completions,omitempty"`
	Parallelism  int32         `json:"parallelism,omitempty"`
	BackoffLimit int32         `json:"backoff_limit"`
	Template     ContainerSpec `json:"template"`
}

// JobRecord 描述一次批处理任务的声明规格、可选所属 CronJob 与实时完成计数。
type JobRecord struct {
	ID               string        `json:"id"`
	Namespace        string        `json:"namespace,omitempty"`
	Name             string        `json:"name"`
	CronJobID        string        `json:"cron_job_id,omitempty"`
	ScheduledAt      *time.Time    `json:"scheduled_at,omitempty"`
	Completions      int32         `json:"completions"`
	Parallelism      int32         `json:"parallelism"`
	BackoffLimit     int32         `json:"backoff_limit"`
	Template         ContainerSpec `json:"template"`
	SpecHash         string        `json:"spec_hash,omitempty"`
	Succeeded        int32         `json:"succeeded"`
	Failed           int32         `json:"failed"`
	Active           int32         `json:"active"`
	Completed        bool          `json:"completed,omitempty"`
	CompletionReason string        `json:"completion_reason,omitempty"`
	Version          uint64        `json:"version"`
	Deleting         bool          `json:"deleting,omitempty"`
	CreatedAt        time.Time     `json:"created_at"`
	UpdatedAt        time.Time     `json:"updated_at"`
}

// CronJobRecord 描述基于 5 段 UTC Cron 表达式周期性派生 Job 的定时工作负载。
type CronJobRecord struct {
	ID                 string            `json:"id"`
	Namespace          string            `json:"namespace,omitempty"`
	Name               string            `json:"name"`
	Schedule           string            `json:"schedule"`
	ConcurrencyPolicy  ConcurrencyPolicy `json:"concurrency_policy,omitempty"`
	Suspend            bool              `json:"suspend,omitempty"`
	JobTemplate        JobSpec           `json:"job_template"`
	SpecHash           string            `json:"spec_hash,omitempty"`
	LastScheduleTime   *time.Time        `json:"last_schedule_time,omitempty"`
	ActiveJobIDs       []string          `json:"active_job_ids,omitempty"`
	LastSuccessfulTime *time.Time        `json:"last_successful_time,omitempty"`
	Version            uint64            `json:"version"`
	Deleting           bool              `json:"deleting,omitempty"`
	CreatedAt          time.Time         `json:"created_at"`
	UpdatedAt          time.Time         `json:"updated_at"`
}

// VolumeClaimTemplate 描述 StatefulSet 为每个序号副本自动派生的独占持久化卷挂载模板。
type VolumeClaimTemplate struct {
	Name     string `json:"name"`
	SizeMB   int64  `json:"size_mb,omitempty"`
	Target   string `json:"target"`
	ReadOnly bool   `json:"read_only,omitempty"`
}

// StatefulSetRecord 描述带稳定序号、稳定 Hostname 与独占持久化卷的有状态工作负载。
type StatefulSetRecord struct {
	ID                   string                `json:"id"`
	Namespace            string                `json:"namespace,omitempty"`
	Name                 string                `json:"name"`
	ServiceName          string                `json:"service_name,omitempty"`
	Replicas             int32                 `json:"replicas"`
	PodManagementPolicy  PodManagementPolicy   `json:"pod_management_policy,omitempty"`
	Template             ContainerSpec         `json:"template"`
	VolumeClaimTemplates []VolumeClaimTemplate `json:"volume_claim_templates,omitempty"`
	Revision             uint64                `json:"revision"`
	SpecHash             string                `json:"spec_hash,omitempty"`
	ReadyReplicas        int32                 `json:"ready_replicas"`
	CurrentReplicas      int32                 `json:"current_replicas"`
	Version              uint64                `json:"version"`
	Deleting             bool                  `json:"deleting,omitempty"`
	CreatedAt            time.Time             `json:"created_at"`
	UpdatedAt            time.Time             `json:"updated_at"`
}

// NormalizeHPARecord 返回已深拷贝并补齐默认命名空间、最小副本(1)与默认扩缩容冷却窗口(60s/300s)的 HPA 副本。
func NormalizeHPARecord(h HPARecord) HPARecord {
	out := CloneHPARecord(h)
	out.ID = strings.TrimSpace(h.ID)
	out.Namespace = NormalizeNamespace(h.Namespace)
	out.Name = strings.TrimSpace(h.Name)
	out.TargetDeployment = strings.TrimSpace(h.TargetDeployment)
	if out.MinReplicas == 0 {
		out.MinReplicas = 1
	}
	if out.ScaleUpCooldownSec == 0 {
		out.ScaleUpCooldownSec = DefaultHPAScaleUpCooldownSec
	}
	if out.ScaleDownCooldownSec == 0 {
		out.ScaleDownCooldownSec = DefaultHPAScaleDownCooldownSec
	}
	return out
}

// ValidateHPARecord 校验 HPA 名称、命名空间、目标 Deployment、副本上下界、目标利用率与冷却时间合法性。
func ValidateHPARecord(h HPARecord) error {
	normNS := NormalizeNamespace(h.Namespace)
	if err := ValidateNamespaceName(normNS); err != nil {
		return fmt.Errorf("hpa.namespace: %w", err)
	}
	if err := ValidateNamespaceName(h.Name); err != nil {
		return fmt.Errorf("hpa.name: %w", err)
	}
	if err := ValidateNamespaceName(h.TargetDeployment); err != nil {
		return fmt.Errorf("hpa.target_deployment: %w", err)
	}
	if h.MinReplicas < 0 {
		return fmt.Errorf("hpa.min_replicas must be >= 0, got %d", h.MinReplicas)
	}
	effectiveMin := h.MinReplicas
	if effectiveMin == 0 {
		effectiveMin = 1
	}
	if h.MaxReplicas < effectiveMin {
		return fmt.Errorf("hpa.max_replicas (%d) must be >= min_replicas (%d)", h.MaxReplicas, effectiveMin)
	}
	if h.TargetCPUPercent < 0 || h.TargetCPUPercent > MaxHPATargetPercent {
		return fmt.Errorf("hpa.target_cpu_percent %d out of range [0, %d]", h.TargetCPUPercent, MaxHPATargetPercent)
	}
	if h.TargetMemPercent < 0 || h.TargetMemPercent > MaxHPATargetPercent {
		return fmt.Errorf("hpa.target_mem_percent %d out of range [0, %d]", h.TargetMemPercent, MaxHPATargetPercent)
	}
	if h.TargetCPUPercent == 0 && h.TargetMemPercent == 0 {
		return errors.New("hpa requires at least one of target_cpu_percent or target_mem_percent > 0")
	}
	if h.ScaleUpCooldownSec < 0 {
		return fmt.Errorf("hpa.scale_up_cooldown_sec must be >= 0, got %d", h.ScaleUpCooldownSec)
	}
	if h.ScaleDownCooldownSec < 0 {
		return fmt.Errorf("hpa.scale_down_cooldown_sec must be >= 0, got %d", h.ScaleDownCooldownSec)
	}
	return nil
}

// CloneHPARecord 返回 HPARecord 的深拷贝，隔离 LastScaleAt 指针。
func CloneHPARecord(h HPARecord) HPARecord {
	out := h
	out.LastScaleAt = cloneTimePtr(h.LastScaleAt)
	return out
}

// NormalizeDaemonSetRecord 返回已深拷贝并补齐默认命名空间与容器模板规范化的 DaemonSet 副本。
func NormalizeDaemonSetRecord(ds DaemonSetRecord) DaemonSetRecord {
	out := CloneDaemonSetRecord(ds)
	out.ID = strings.TrimSpace(ds.ID)
	out.Namespace = NormalizeNamespace(ds.Namespace)
	out.Name = strings.TrimSpace(ds.Name)
	if out.Template.RestartPolicy == "" {
		out.Template.RestartPolicy = RestartAlways
	}
	out.Template = out.Template.Normalized()
	return out
}

// ValidateDaemonSetRecord 在调用 Normalized 之前校验原始容器模板，避免负探针参数被默认值静默掩盖。
func ValidateDaemonSetRecord(ds DaemonSetRecord) error {
	normNS := NormalizeNamespace(ds.Namespace)
	if err := ValidateNamespaceName(normNS); err != nil {
		return fmt.Errorf("daemonset.namespace: %w", err)
	}
	if err := ValidateNamespaceName(ds.Name); err != nil {
		return fmt.Errorf("daemonset.name: %w", err)
	}
	tmpl := cloneContainerSpec(ds.Template)
	if tmpl.RestartPolicy == "" {
		tmpl.RestartPolicy = RestartAlways
	}
	if err := ValidateContainerSpec(tmpl); err != nil {
		return fmt.Errorf("daemonset.template: %w", err)
	}
	return nil
}

// CloneDaemonSetRecord 返回 DaemonSetRecord 的深拷贝。
func CloneDaemonSetRecord(ds DaemonSetRecord) DaemonSetRecord {
	out := ds
	out.Template = cloneContainerSpec(ds.Template)
	return out
}

// NormalizeJobSpec 返回补齐默认 Completions(1)、Parallelism(1) 与默认 RestartNever 的 JobSpec 深拷贝。
func NormalizeJobSpec(spec JobSpec) JobSpec {
	out := CloneJobSpec(spec)
	if out.Completions == 0 {
		out.Completions = 1
	}
	if out.Parallelism == 0 {
		out.Parallelism = 1
	}
	if out.Template.RestartPolicy == "" {
		out.Template.RestartPolicy = RestartNever
	}
	out.Template = out.Template.Normalized()
	return out
}

// ValidateJobSpec 校验批处理任务规格；显式拒绝 RestartAlways，因为批处理 Job 必须能够终止。
func ValidateJobSpec(spec JobSpec) error {
	if spec.Completions < 0 {
		return fmt.Errorf("job.completions must be >= 0, got %d", spec.Completions)
	}
	if spec.Parallelism < 0 {
		return fmt.Errorf("job.parallelism must be >= 0, got %d", spec.Parallelism)
	}
	if spec.BackoffLimit < 0 {
		return fmt.Errorf("job.backoff_limit must be >= 0, got %d", spec.BackoffLimit)
	}
	tmpl := cloneContainerSpec(spec.Template)
	if tmpl.RestartPolicy == "" {
		tmpl.RestartPolicy = RestartNever
	}
	if tmpl.RestartPolicy == RestartAlways {
		return fmt.Errorf("job.template.restart_policy %q is forbidden for batch jobs; use %q or %q",
			RestartAlways, RestartNever, RestartOnFailure)
	}
	if err := ValidateContainerSpec(tmpl); err != nil {
		return fmt.Errorf("job.template: %w", err)
	}
	return nil
}

// CloneJobSpec 返回 JobSpec 的深拷贝。
func CloneJobSpec(spec JobSpec) JobSpec {
	out := spec
	out.Template = cloneContainerSpec(spec.Template)
	return out
}

// NormalizeJobRecord 返回已深拷贝并规整命名空间、默认计数与模板的 JobRecord 副本。
func NormalizeJobRecord(j JobRecord) JobRecord {
	out := CloneJobRecord(j)
	out.ID = strings.TrimSpace(j.ID)
	out.Namespace = NormalizeNamespace(j.Namespace)
	out.Name = strings.TrimSpace(j.Name)
	out.CronJobID = strings.TrimSpace(j.CronJobID)
	spec := NormalizeJobSpec(JobSpec{
		Completions:  out.Completions,
		Parallelism:  out.Parallelism,
		BackoffLimit: out.BackoffLimit,
		Template:     out.Template,
	})
	out.Completions = spec.Completions
	out.Parallelism = spec.Parallelism
	out.BackoffLimit = spec.BackoffLimit
	out.Template = spec.Template
	return out
}

// ValidateJobRecord 校验 JobRecord 名称、命名空间及内嵌 JobSpec。
func ValidateJobRecord(j JobRecord) error {
	normNS := NormalizeNamespace(j.Namespace)
	if err := ValidateNamespaceName(normNS); err != nil {
		return fmt.Errorf("job.namespace: %w", err)
	}
	if err := ValidateNamespaceName(j.Name); err != nil {
		return fmt.Errorf("job.name: %w", err)
	}
	return ValidateJobSpec(JobSpec{
		Completions:  j.Completions,
		Parallelism:  j.Parallelism,
		BackoffLimit: j.BackoffLimit,
		Template:     j.Template,
	})
}

// CloneJobRecord 返回 JobRecord 的深拷贝，隔离 ScheduledAt 指针与容器模板。
func CloneJobRecord(j JobRecord) JobRecord {
	out := j
	out.ScheduledAt = cloneTimePtr(j.ScheduledAt)
	out.Template = cloneContainerSpec(j.Template)
	return out
}

// NormalizeCronJobRecord 返回已深拷贝并补齐默认命名空间、并发策略(Allow)与 JobTemplate 默认值的 CronJob 副本。
func NormalizeCronJobRecord(cj CronJobRecord) CronJobRecord {
	out := CloneCronJobRecord(cj)
	out.ID = strings.TrimSpace(cj.ID)
	out.Namespace = NormalizeNamespace(cj.Namespace)
	out.Name = strings.TrimSpace(cj.Name)
	out.Schedule = strings.TrimSpace(cj.Schedule)
	if out.ConcurrencyPolicy == "" {
		out.ConcurrencyPolicy = ConcurrencyAllow
	}
	out.JobTemplate = NormalizeJobSpec(out.JobTemplate)
	return out
}

// ValidateCronJobRecord 校验 CronJob 名称、命名空间、5 段 UTC Cron 表达式、并发策略与子任务模板。
func ValidateCronJobRecord(cj CronJobRecord) error {
	normNS := NormalizeNamespace(cj.Namespace)
	if err := ValidateNamespaceName(normNS); err != nil {
		return fmt.Errorf("cronjob.namespace: %w", err)
	}
	if err := ValidateNamespaceName(cj.Name); err != nil {
		return fmt.Errorf("cronjob.name: %w", err)
	}
	if _, err := ParseCronSchedule(cj.Schedule); err != nil {
		return fmt.Errorf("cronjob.schedule: %w", err)
	}
	switch cj.ConcurrencyPolicy {
	case "", ConcurrencyAllow, ConcurrencyForbid, ConcurrencyReplace:
	default:
		return fmt.Errorf("cronjob.concurrency_policy %q must be Allow, Forbid, or Replace", cj.ConcurrencyPolicy)
	}
	if err := ValidateJobSpec(cj.JobTemplate); err != nil {
		return fmt.Errorf("cronjob.job_template: %w", err)
	}
	return nil
}

// CloneCronJobRecord 返回 CronJobRecord 的深拷贝，隔离时间指针、活跃列表与模板。
func CloneCronJobRecord(cj CronJobRecord) CronJobRecord {
	out := cj
	out.JobTemplate = CloneJobSpec(cj.JobTemplate)
	out.LastScheduleTime = cloneTimePtr(cj.LastScheduleTime)
	out.LastSuccessfulTime = cloneTimePtr(cj.LastSuccessfulTime)
	out.ActiveJobIDs = cloneStringSlice(cj.ActiveJobIDs)
	return out
}

// NormalizeStatefulSetRecord 返回已深拷贝并补齐默认命名空间、OrderedReady 策略与规整挂载路径的 StatefulSet 副本。
func NormalizeStatefulSetRecord(sts StatefulSetRecord) StatefulSetRecord {
	out := CloneStatefulSetRecord(sts)
	out.ID = strings.TrimSpace(sts.ID)
	out.Namespace = NormalizeNamespace(sts.Namespace)
	out.Name = strings.TrimSpace(sts.Name)
	out.ServiceName = strings.TrimSpace(sts.ServiceName)
	if out.PodManagementPolicy == "" {
		out.PodManagementPolicy = OrderedReady
	}
	if out.Template.RestartPolicy == "" {
		out.Template.RestartPolicy = RestartAlways
	}
	out.Template = out.Template.Normalized()
	for i := range out.VolumeClaimTemplates {
		out.VolumeClaimTemplates[i].Name = strings.TrimSpace(out.VolumeClaimTemplates[i].Name)
		t := strings.TrimSpace(out.VolumeClaimTemplates[i].Target)
		if t != "" {
			out.VolumeClaimTemplates[i].Target = path.Clean(t)
		}
	}
	return out
}

// ValidateStatefulSetRecord 校验 StatefulSet 基本字段、ServiceName、副本数、策略、模板以及独占卷模板与路径冲突。
func ValidateStatefulSetRecord(sts StatefulSetRecord) error {
	normNS := NormalizeNamespace(sts.Namespace)
	if err := ValidateNamespaceName(normNS); err != nil {
		return fmt.Errorf("statefulset.namespace: %w", err)
	}
	if err := ValidateNamespaceName(sts.Name); err != nil {
		return fmt.Errorf("statefulset.name: %w", err)
	}
	if strings.TrimSpace(sts.ServiceName) != "" {
		if err := ValidateNamespaceName(strings.TrimSpace(sts.ServiceName)); err != nil {
			return fmt.Errorf("statefulset.service_name: %w", err)
		}
	}
	if sts.Replicas < 0 {
		return fmt.Errorf("statefulset.replicas must be >= 0, got %d", sts.Replicas)
	}
	switch sts.PodManagementPolicy {
	case "", OrderedReady, Parallel:
	default:
		return fmt.Errorf("statefulset.pod_management_policy %q must be OrderedReady or Parallel", sts.PodManagementPolicy)
	}

	tmpl := cloneContainerSpec(sts.Template)
	if tmpl.RestartPolicy == "" {
		tmpl.RestartPolicy = RestartAlways
	}
	if err := ValidateContainerSpec(tmpl); err != nil {
		return fmt.Errorf("statefulset.template: %w", err)
	}

	// 将 Template.Volumes 与 VolumeClaimTemplates 的目标路径纳入同一去重集合，阻止挂载点相互覆盖。
	seenTargets := make(map[string]struct{}, len(tmpl.Volumes)+len(sts.VolumeClaimTemplates))
	for _, v := range tmpl.Volumes {
		t := strings.TrimSpace(v.Target)
		if t != "" {
			seenTargets[path.Clean(t)] = struct{}{}
		}
	}
	seenNames := make(map[string]struct{}, len(sts.VolumeClaimTemplates))
	for i, vct := range sts.VolumeClaimTemplates {
		name := strings.TrimSpace(vct.Name)
		if !volumeNamePattern.MatchString(name) {
			return fmt.Errorf("statefulset.volume_claim_templates[%d].name %q is invalid", i, vct.Name)
		}
		if _, dup := seenNames[name]; dup {
			return fmt.Errorf("statefulset.volume_claim_templates[%d].name %q is duplicated", i, name)
		}
		seenNames[name] = struct{}{}
		if vct.SizeMB < 0 {
			return fmt.Errorf("statefulset.volume_claim_templates[%d].size_mb must be >= 0, got %d", i, vct.SizeMB)
		}
		target := strings.TrimSpace(vct.Target)
		if target == "" || strings.ContainsRune(target, 0) || !strings.HasPrefix(target, "/") {
			return fmt.Errorf("statefulset.volume_claim_templates[%d].target %q must be an absolute path", i, vct.Target)
		}
		if hasDotDotSegment(target) {
			return fmt.Errorf("statefulset.volume_claim_templates[%d].target %q must not contain '..'", i, vct.Target)
		}
		cleanTarget := path.Clean(target)
		if isForbiddenMountTarget(cleanTarget) {
			return fmt.Errorf("statefulset.volume_claim_templates[%d].target %q is a forbidden mount target", i, vct.Target)
		}
		if _, dup := seenTargets[cleanTarget]; dup {
			return fmt.Errorf("statefulset.volume_claim_templates[%d].target %q duplicates an existing mount target", i, cleanTarget)
		}
		seenTargets[cleanTarget] = struct{}{}
	}
	return nil
}

// CloneStatefulSetRecord 返回 StatefulSetRecord 的深拷贝，隔离模板与 VolumeClaimTemplates 切片。
func CloneStatefulSetRecord(sts StatefulSetRecord) StatefulSetRecord {
	out := sts
	out.Template = cloneContainerSpec(sts.Template)
	if len(sts.VolumeClaimTemplates) > 0 {
		out.VolumeClaimTemplates = make([]VolumeClaimTemplate, len(sts.VolumeClaimTemplates))
		copy(out.VolumeClaimTemplates, sts.VolumeClaimTemplates)
	} else {
		out.VolumeClaimTemplates = nil
	}
	return out
}

// StatefulSetVolumeName 生成满足 ^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$ 的确定性全局唯一卷名。
// 始终附带 10 位 SHA-256 短哈希（基于 \x00 分隔的四元组），彻底杜绝跨命名空间或连字符拆分歧义导致的卷目录碰撞。
func StatefulSetVolumeName(namespace, stsName, tplName string, ordinal int32) string {
	normNS := NormalizeNamespace(namespace)
	ordStr := strconv.FormatInt(int64(ordinal), 10)
	hashInput := normNS + "\x00" + stsName + "\x00" + tplName + "\x00" + ordStr
	sum := sha256.Sum256([]byte(hashInput))
	digest := hex.EncodeToString(sum[:])[:volumeHashDigestLen]

	prefix := sanitizeVolumeName("pvc-" + normNS + "-" + stsName + "-" + tplName + "-" + ordStr)
	maxPrefix := maxVolumeNameLen - 1 - len(digest)
	if len(prefix) > maxPrefix {
		prefix = strings.TrimRight(prefix[:maxPrefix], "-_.")
	}
	if prefix == "" {
		prefix = "pvc"
	}
	return prefix + "-" + digest
}

// CronJobChildName 为 CronJob 派生的子 Job 生成长度不超过 63 字符的 DNS-1123 合法名称。
func CronJobChildName(cronJobName string, slotUnix int64) string {
	suffix := "-" + strconv.FormatInt(slotUnix, 10)
	base := strings.TrimSpace(cronJobName)
	if len(base)+len(suffix) <= maxNamespaceNameLen {
		return base + suffix
	}
	sum := sha256.Sum256([]byte(base + "\x00" + suffix))
	shortHash := hex.EncodeToString(sum[:])[:8]
	keep := maxNamespaceNameLen - len(suffix) - 1 - len(shortHash)
	if keep < 1 {
		return "cj-" + shortHash + suffix
	}
	trimmed := strings.TrimRight(base[:keep], "-")
	if trimmed == "" {
		trimmed = "cj"
	}
	return trimmed + "-" + shortHash + suffix
}

func sanitizeVolumeName(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		c := s[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if isAlphaNum || c == '-' || c == '_' || c == '.' {
			b.WriteByte(c)
		} else {
			b.WriteByte('-')
		}
	}
	return b.String()
}

func cloneTimePtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	v := *t
	return &v
}

// CronSchedule 表示解析后的 5 段 UTC Cron 表达式（minute hour dom month dow）。
type CronSchedule struct {
	expr    string
	minutes [60]bool
	hours   [24]bool
	dom     [32]bool
	months  [13]bool
	dow     [7]bool
	domWild bool
	dowWild bool
}

// ParseCronSchedule 解析零第三方依赖的 5 段 UTC Cron 表达式（支持常见 @hourly/@daily/@weekly/@monthly/@yearly 别名）。
// 若字段数不符、越界、步长 <= 0、起点大于终点或日历永不满足（如 2 月 31 日）则返回错误。
func ParseCronSchedule(expr string) (*CronSchedule, error) {
	trimmed := strings.TrimSpace(expr)
	if trimmed == "" {
		return nil, errors.New("cron schedule must not be empty")
	}
	canonical := trimmed
	switch strings.ToLower(trimmed) {
	case "@hourly":
		canonical = "0 * * * *"
	case "@daily", "@midnight":
		canonical = "0 0 * * *"
	case "@weekly":
		canonical = "0 0 * * 0"
	case "@monthly":
		canonical = "0 0 1 * *"
	case "@yearly", "@annually":
		canonical = "0 0 1 1 *"
	default:
		if strings.HasPrefix(trimmed, "@") {
			return nil, fmt.Errorf("unsupported cron alias %q", trimmed)
		}
	}

	fields := strings.Fields(canonical)
	if len(fields) != 5 {
		return nil, fmt.Errorf("cron schedule %q must have exactly 5 fields, got %d", expr, len(fields))
	}

	s := &CronSchedule{expr: trimmed}
	if _, err := parseCronField(fields[0], 0, 59, s.minutes[:], false); err != nil {
		return nil, fmt.Errorf("minute field %q: %w", fields[0], err)
	}
	if _, err := parseCronField(fields[1], 0, 23, s.hours[:], false); err != nil {
		return nil, fmt.Errorf("hour field %q: %w", fields[1], err)
	}
	domWild, err := parseCronField(fields[2], 1, 31, s.dom[:], false)
	if err != nil {
		return nil, fmt.Errorf("dom field %q: %w", fields[2], err)
	}
	s.domWild = domWild
	if _, err := parseCronField(fields[3], 1, 12, s.months[:], false); err != nil {
		return nil, fmt.Errorf("month field %q: %w", fields[3], err)
	}
	dowWild, err := parseCronField(fields[4], 0, 7, s.dow[:], true)
	if err != nil {
		return nil, fmt.Errorf("dow field %q: %w", fields[4], err)
	}
	s.dowWild = dowWild

	if !cronCalendarSatisfiable(s) {
		return nil, fmt.Errorf("cron schedule %q never matches any calendar date", expr)
	}
	return s, nil
}

// String 返回原始规范化后的表达式文本。
func (s *CronSchedule) String() string {
	if s == nil {
		return ""
	}
	return s.expr
}

// Matches 判断指定时刻（转换为 UTC 分钟粒度）是否命中当前 Cron 规则。
// 当 DOM 与 DOW 均非通配符 '*' 时遵循 POSIX/Kubernetes 语义取并集（OR），否则取交集（AND）。
func (s *CronSchedule) Matches(t time.Time) bool {
	if s == nil {
		return false
	}
	u := t.UTC()
	if !s.months[int(u.Month())] || !s.hours[u.Hour()] || !s.minutes[u.Minute()] {
		return false
	}
	return s.dayMatches(u)
}

func (s *CronSchedule) dayMatches(u time.Time) bool {
	domMatch := s.dom[u.Day()]
	dowMatch := s.dow[int(u.Weekday())]
	if !s.domWild && !s.dowWild {
		return domMatch || dowMatch
	}
	return domMatch && dowMatch
}

// NextScheduleTime 返回严格晚于 after（UTC 分钟对齐）的下一个触发时刻；超出 29 年窗口仍无匹配则返回零值。
func (s *CronSchedule) NextScheduleTime(after time.Time) time.Time {
	if s == nil {
		return time.Time{}
	}
	t := after.UTC().Truncate(time.Minute).Add(time.Minute)
	maxYear := t.Year() + maxCronSearchYears
	for t.Year() <= maxYear {
		if !s.months[int(t.Month())] {
			t = time.Date(t.Year(), t.Month()+1, 1, 0, 0, 0, 0, time.UTC)
			continue
		}
		if !s.dayMatches(t) {
			t = time.Date(t.Year(), t.Month(), t.Day()+1, 0, 0, 0, 0, time.UTC)
			continue
		}
		if !s.hours[t.Hour()] {
			t = time.Date(t.Year(), t.Month(), t.Day(), t.Hour()+1, 0, 0, 0, time.UTC)
			continue
		}
		if !s.minutes[t.Minute()] {
			t = t.Add(time.Minute)
			continue
		}
		return t
	}
	return time.Time{}
}

// prevMatchingSlot 从 atOrBefore 向下（不早于 lowerBound）快速回溯最近一个匹配槽位，
// 避免长期宕机后正向逐槽扫描造成高 CPU 抖动或积压暴发。
func (s *CronSchedule) prevMatchingSlot(atOrBefore, lowerBound time.Time) time.Time {
	t := atOrBefore.UTC().Truncate(time.Minute)
	bound := lowerBound.UTC().Truncate(time.Minute)
	for !t.Before(bound) {
		if !s.months[int(t.Month())] {
			// 跳至上月最后一天的 23:59。
			t = time.Date(t.Year(), t.Month(), 1, 0, 0, 0, 0, time.UTC).Add(-time.Minute)
			continue
		}
		if !s.dayMatches(t) {
			t = time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC).Add(-time.Minute)
			continue
		}
		if !s.hours[t.Hour()] {
			t = time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), 0, 0, 0, time.UTC).Add(-time.Minute)
			continue
		}
		if !s.minutes[t.Minute()] {
			t = t.Add(-time.Minute)
			continue
		}
		return t
	}
	return time.Time{}
}

// DueScheduleSlot 计算在 [last+1m, now] 窗口内当前应触发的最新 UTC 分钟槽位：
//   - schedule 非法直接返回 (zero, false)；
//   - last == nil 时仅当 now 所在分钟本身命中规则才触发（避免在无历史锚点时补发过去槽位）；
//   - last != nil 且存在已到期槽位时，返回不超过 now 的最近一个匹配槽位以防停机恢复时暴发追赶。
func DueScheduleSlot(schedule string, last *time.Time, now time.Time) (time.Time, bool) {
	s, err := ParseCronSchedule(schedule)
	if err != nil {
		return time.Time{}, false
	}
	nowMin := now.UTC().Truncate(time.Minute)
	if last == nil {
		if s.Matches(nowMin) {
			return nowMin, true
		}
		return time.Time{}, false
	}
	firstDue := s.NextScheduleTime(*last)
	if firstDue.IsZero() || firstDue.After(nowMin) {
		return time.Time{}, false
	}
	latest := s.prevMatchingSlot(nowMin, firstDue)
	if latest.IsZero() {
		return firstDue, true
	}
	return latest, true
}

func parseCronField(field string, minVal, maxVal int, bits []bool, foldSevenToZero bool) (wildcard bool, err error) {
	if field == "*" {
		for v := minVal; v <= maxVal; v++ {
			idx := v
			if foldSevenToZero && idx == 7 {
				idx = 0
			}
			bits[idx] = true
		}
		return true, nil
	}

	parts := strings.Split(field, ",")
	for _, part := range parts {
		if part == "" {
			return false, errors.New("empty list element")
		}
		rangeExpr := part
		step := 1
		if strings.Contains(part, "/") {
			stepParts := strings.Split(part, "/")
			if len(stepParts) != 2 || stepParts[0] == "" || stepParts[1] == "" {
				return false, fmt.Errorf("invalid step expression %q", part)
			}
			rangeExpr = stepParts[0]
			parsedStep, convErr := parseStrictNonNegInt(stepParts[1])
			if convErr != nil || parsedStep <= 0 {
				return false, fmt.Errorf("step must be a positive integer in %q", part)
			}
			step = parsedStep
		}

		var start, end int
		switch {
		case rangeExpr == "*":
			start, end = minVal, maxVal
		case strings.Contains(rangeExpr, "-"):
			bounds := strings.Split(rangeExpr, "-")
			if len(bounds) != 2 || bounds[0] == "" || bounds[1] == "" {
				return false, fmt.Errorf("invalid range expression %q", rangeExpr)
			}
			var convErr error
			start, convErr = parseStrictNonNegInt(bounds[0])
			if convErr != nil {
				return false, fmt.Errorf("invalid range start in %q", rangeExpr)
			}
			end, convErr = parseStrictNonNegInt(bounds[1])
			if convErr != nil {
				return false, fmt.Errorf("invalid range end in %q", rangeExpr)
			}
			if start > end {
				return false, fmt.Errorf("range start %d > end %d in %q", start, end, rangeExpr)
			}
		default:
			val, convErr := parseStrictNonNegInt(rangeExpr)
			if convErr != nil {
				return false, fmt.Errorf("invalid value %q", rangeExpr)
			}
			start = val
			if strings.Contains(part, "/") {
				// 标准 Cron 语义：单值带步长（如 "5/15"）表示从 start 延伸至字段最大值。
				end = maxVal
			} else {
				end = val
			}
		}

		if start < minVal || end > maxVal {
			return false, fmt.Errorf("value out of range [%d, %d] in %q", minVal, maxVal, part)
		}
		for v := start; v <= end; v += step {
			idx := v
			if foldSevenToZero && idx == 7 {
				idx = 0
			}
			bits[idx] = true
		}
	}
	return false, nil
}

// parseStrictNonNegInt 仅接受纯 ASCII 十进制数字，显式拒绝 strconv.Atoi 会放行的前导 '+'/'-' 或空白。
func parseStrictNonNegInt(s string) (int, error) {
	if s == "" {
		return 0, errors.New("empty integer")
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, fmt.Errorf("invalid unsigned integer %q", s)
		}
	}
	return strconv.Atoi(s)
}

// cronCalendarSatisfiable 在解析期拦截永远无法命中的月份与日期组合（如 2 月 30/31 日、4 月 31 日）。
func cronCalendarSatisfiable(s *CronSchedule) bool {
	if s.domWild || !s.dowWild {
		// 若 DOM 为通配符，或 DOW 非通配符（POSIX OR 语义下 DOW 可独立命中），则必存在有效日期。
		return true
	}
	maxDays := [13]int{0, 31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31}
	for m := 1; m <= 12; m++ {
		if !s.months[m] {
			continue
		}
		for d := 1; d <= maxDays[m]; d++ {
			if s.dom[d] {
				return true
			}
		}
	}
	return false
}
