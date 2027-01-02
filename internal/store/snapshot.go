package store

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

const (
	snapFileName    = "state.snap"
	snapTmpFileName = "state.snap.tmp"
)

// StateSnapshot 描述控制面全量状态的持久化快照，用于加速重启恢复与截断旧 WAL。
type StateSnapshot struct {
	LastSeq      uint64                              `json:"last_seq"`
	Nodes        map[string]domain.NodeRecord        `json:"nodes"`
	Containers   map[string]domain.ContainerRecord   `json:"containers"`
	Deployments  map[string]domain.DeploymentRecord  `json:"deployments,omitempty"`
	Namespaces   map[string]domain.NamespaceRecord   `json:"namespaces,omitempty"`
	Roles        map[string]domain.RoleRecord        `json:"roles,omitempty"`
	RoleBindings map[string]domain.RoleBindingRecord `json:"role_bindings,omitempty"`
	Services     map[string]domain.ServiceRecord     `json:"services,omitempty"`
	Endpoints    map[string]domain.EndpointsRecord   `json:"endpoints,omitempty"`
	HPAs         map[string]domain.HPARecord         `json:"hpas,omitempty"`
	DaemonSets   map[string]domain.DaemonSetRecord   `json:"daemon_sets,omitempty"`
	Jobs         map[string]domain.JobRecord         `json:"jobs,omitempty"`
	CronJobs     map[string]domain.CronJobRecord     `json:"cron_jobs,omitempty"`
	StatefulSets map[string]domain.StatefulSetRecord `json:"stateful_sets,omitempty"`
	Idempotency  map[string]domain.IdempotencyRecord `json:"idempotency"`
	// Events 持久化经 MaxEvents 容量裁剪后的最近集群事件切片（按 Seq 升序）。
	Events []domain.EventRecord `json:"events,omitempty"`
}

// newEmptySnapshot 构造所有 map 均已初始化的空快照，避免恢复后对 nil map 写入触发 panic。
func newEmptySnapshot() StateSnapshot {
	return StateSnapshot{
		Nodes:        make(map[string]domain.NodeRecord),
		Containers:   make(map[string]domain.ContainerRecord),
		Deployments:  make(map[string]domain.DeploymentRecord),
		Namespaces:   make(map[string]domain.NamespaceRecord),
		Roles:        make(map[string]domain.RoleRecord),
		RoleBindings: make(map[string]domain.RoleBindingRecord),
		// 显式初始化 Services/Endpoints 及 Phase 11 五大工作负载表非 nil，确保遗留快照升级后零 nil map panic。
		Services:     make(map[string]domain.ServiceRecord),
		Endpoints:    make(map[string]domain.EndpointsRecord),
		HPAs:         make(map[string]domain.HPARecord),
		DaemonSets:   make(map[string]domain.DaemonSetRecord),
		Jobs:         make(map[string]domain.JobRecord),
		CronJobs:     make(map[string]domain.CronJobRecord),
		StatefulSets: make(map[string]domain.StatefulSetRecord),
		Idempotency:  make(map[string]domain.IdempotencyRecord),
	}
}

// loadSnapshot 读取并反序列化 state.snap。
// 快照文件不存在属于首次启动正常场景，返回空快照；若文件存在但解析失败则显式报错，绝不静默丢数据。
func loadSnapshot(path string) (StateSnapshot, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			return newEmptySnapshot(), nil
		}
		return StateSnapshot{}, fmt.Errorf("read snapshot %s: %w", path, err)
	}

	var snap StateSnapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return StateSnapshot{}, fmt.Errorf("decode snapshot %s: %w", path, err)
	}
	if snap.Nodes == nil {
		snap.Nodes = make(map[string]domain.NodeRecord)
	}
	if snap.Containers == nil {
		snap.Containers = make(map[string]domain.ContainerRecord)
	}
	if snap.Deployments == nil {
		snap.Deployments = make(map[string]domain.DeploymentRecord)
	}
	if snap.Namespaces == nil {
		snap.Namespaces = make(map[string]domain.NamespaceRecord)
	}
	if snap.Roles == nil {
		snap.Roles = make(map[string]domain.RoleRecord)
	}
	if snap.RoleBindings == nil {
		snap.RoleBindings = make(map[string]domain.RoleBindingRecord)
	}
	// 兼容缺失 services/endpoints 及 Phase 11 五张工作负载表的历史快照，反序列化后统一补齐非 nil 空 map。
	if snap.Services == nil {
		snap.Services = make(map[string]domain.ServiceRecord)
	}
	if snap.Endpoints == nil {
		snap.Endpoints = make(map[string]domain.EndpointsRecord)
	}
	if snap.HPAs == nil {
		snap.HPAs = make(map[string]domain.HPARecord)
	}
	if snap.DaemonSets == nil {
		snap.DaemonSets = make(map[string]domain.DaemonSetRecord)
	}
	if snap.Jobs == nil {
		snap.Jobs = make(map[string]domain.JobRecord)
	}
	if snap.CronJobs == nil {
		snap.CronJobs = make(map[string]domain.CronJobRecord)
	}
	if snap.StatefulSets == nil {
		snap.StatefulSets = make(map[string]domain.StatefulSetRecord)
	}
	if snap.Idempotency == nil {
		snap.Idempotency = make(map[string]domain.IdempotencyRecord)
	}
	return snap, nil
}

// saveSnapshot 采用“写临时文件 -> Sync 刷盘 -> Close -> 原子 Rename -> Sync 目录”流程保存快照。
// 即使进程在任意步骤掉电，磁盘上也只会保留旧版完整快照或新版完整快照，不会出现半写入状态。
func saveSnapshot(snapPath string, snap StateSnapshot) error {
	dir := filepath.Dir(snapPath)
	tmpPath := filepath.Join(dir, snapTmpFileName)

	data, err := json.Marshal(snap)
	if err != nil {
		return fmt.Errorf("marshal snapshot: %w", err)
	}

	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("open temp snapshot %s: %w", tmpPath, err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		return fmt.Errorf("write temp snapshot %s: %w", tmpPath, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("sync temp snapshot %s: %w", tmpPath, err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close temp snapshot %s: %w", tmpPath, err)
	}

	if err := os.Rename(tmpPath, snapPath); err != nil {
		return fmt.Errorf("rename snapshot %s -> %s: %w", tmpPath, snapPath, err)
	}
	if err := syncDir(dir); err != nil {
		return fmt.Errorf("sync snapshot dir %s: %w", dir, err)
	}
	return nil
}

// syncDir 同步目录元数据，确保 os.Rename 产生的目录项变更在掉电后不会回滚。
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return syncErr
	}
	return closeErr
}
