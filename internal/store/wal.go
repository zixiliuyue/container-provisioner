package store

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

const (
	walFileName = "state.wal"
	// walMagic 为 ASCII "RAIL"，用于快速识别 WAL 帧边界并拦截非 WAL 数据篡改。
	walMagic uint32 = 0x5241494C
	// walHeaderSize = Magic(4B) + PayloadLen(4B) + CRC32(4B)。
	walHeaderSize = 12
	// maxWALPayloadLen 限制单条 WAL 帧最大 64MiB，防止损坏长度字段引发 OOM。
	maxWALPayloadLen = 64 * 1024 * 1024
)

// walRecordType 定义 WAL 原子变更的操作类型，仅用于可读性与排障审计。
type walRecordType string

const (
	walOpUpsertNode          walRecordType = "upsert_node"
	walOpHeartbeatNode       walRecordType = "heartbeat_node"
	walOpMarkNodeUnreachable walRecordType = "mark_node_unreachable"
	walOpCreateContainer     walRecordType = "create_container"
	walOpUpdateContainer     walRecordType = "update_container"
	walOpDeleteContainer     walRecordType = "delete_container"
	walOpRollbackContainer   walRecordType = "rollback_container"
	walOpCreateDeployment    walRecordType = "create_deployment"
	walOpUpdateDeployment    walRecordType = "update_deployment"
	walOpDeleteDeployment    walRecordType = "delete_deployment"
	walOpUpsertNamespace     walRecordType = "upsert_namespace"
	walOpDeleteNamespace     walRecordType = "delete_namespace"
	walOpApplyRole           walRecordType = "apply_role"
	walOpDeleteRole          walRecordType = "delete_role"
	walOpApplyRoleBinding    walRecordType = "apply_role_binding"
	walOpDeleteRoleBinding   walRecordType = "delete_role_binding"
	walOpCreateService       walRecordType = "create_service"
	walOpUpdateService       walRecordType = "update_service"
	walOpDeleteService       walRecordType = "delete_service"
	walOpUpsertEndpoints     walRecordType = "upsert_endpoints"
	walOpCreateHPA           walRecordType = "create_hpa"
	walOpUpdateHPA           walRecordType = "update_hpa"
	walOpDeleteHPA           walRecordType = "delete_hpa"
	walOpCreateDaemonSet     walRecordType = "create_daemonset"
	walOpUpdateDaemonSet     walRecordType = "update_daemonset"
	walOpDeleteDaemonSet     walRecordType = "delete_daemonset"
	walOpCreateJob           walRecordType = "create_job"
	walOpUpdateJob           walRecordType = "update_job"
	walOpDeleteJob           walRecordType = "delete_job"
	walOpCreateCronJob       walRecordType = "create_cronjob"
	walOpUpdateCronJob       walRecordType = "update_cronjob"
	walOpDeleteCronJob       walRecordType = "delete_cronjob"
	walOpScheduleCronJobRun  walRecordType = "schedule_cronjob_run"
	walOpCreateStatefulSet   walRecordType = "create_statefulset"
	walOpUpdateStatefulSet   walRecordType = "update_statefulset"
	walOpDeleteStatefulSet   walRecordType = "delete_statefulset"
	walOpAppendEvent         walRecordType = "append_event"
)

// walRecord 记录单次事务提交后的完整实体快照，确保回放与快照压缩结果 100% 幂等一致。
// Nodes 使用切片而非单指针，以支持单帧原子提交跨节点迁移时的旧节点释放与新节点预扣。
type walRecord struct {
	Seq                  uint64                    `json:"seq"`
	Type                 walRecordType             `json:"type"`
	Nodes                []domain.NodeRecord       `json:"nodes,omitempty"`
	Container            *domain.ContainerRecord   `json:"container,omitempty"`
	DeleteContainerID    string                    `json:"delete_container_id,omitempty"`
	Deployment           *domain.DeploymentRecord  `json:"deployment,omitempty"`
	DeleteDeploymentID   string                    `json:"delete_deployment_id,omitempty"`
	Namespace            *domain.NamespaceRecord   `json:"namespace,omitempty"`
	DeleteNamespaceName  string                    `json:"delete_namespace_name,omitempty"`
	Role                 *domain.RoleRecord        `json:"role,omitempty"`
	DeleteRoleID         string                    `json:"delete_role_id,omitempty"`
	DeleteRoleIDs        []string                  `json:"delete_role_ids,omitempty"`
	RoleBinding          *domain.RoleBindingRecord `json:"role_binding,omitempty"`
	DeleteRoleBindingID  string                    `json:"delete_role_binding_id,omitempty"`
	DeleteRoleBindingIDs []string                  `json:"delete_role_binding_ids,omitempty"`
	Service              *domain.ServiceRecord     `json:"service,omitempty"`
	DeleteServiceID      string                    `json:"delete_service_id,omitempty"`
	Endpoints            *domain.EndpointsRecord   `json:"endpoints,omitempty"`
	HPA                  *domain.HPARecord         `json:"hpa,omitempty"`
	DeleteHPAID          string                    `json:"delete_hpa_id,omitempty"`
	DaemonSet            *domain.DaemonSetRecord   `json:"daemon_set,omitempty"`
	DeleteDaemonSetID    string                    `json:"delete_daemon_set_id,omitempty"`
	Job                  *domain.JobRecord         `json:"job,omitempty"`
	// Jobs 仅用于 OpScheduleCronJobRun 的 Replace 策略，在同一 WAL 帧中原子更新被替换的旧活跃 Job。
	Jobs                  []domain.JobRecord         `json:"jobs,omitempty"`
	DeleteJobID           string                     `json:"delete_job_id,omitempty"`
	CronJob               *domain.CronJobRecord      `json:"cron_job,omitempty"`
	DeleteCronJobID       string                     `json:"delete_cron_job_id,omitempty"`
	StatefulSet           *domain.StatefulSetRecord  `json:"stateful_set,omitempty"`
	DeleteStatefulSetID   string                     `json:"delete_stateful_set_id,omitempty"`
	Idempotencies         []domain.IdempotencyRecord `json:"idempotencies,omitempty"`
	DeleteIdempotencyKeys []string                   `json:"delete_idempotency_keys,omitempty"`
	// Event 记录集群事件追加帧；Event.Seq 使用独立于 WAL 事务 Seq 的事件单调序列号。
	Event *domain.EventRecord `json:"event,omitempty"`
}

// walFile 抽象底层 WAL 文件操作，生产环境直接由 *os.File 实现，单测中可注入部分 I/O 失败验证回滚与熔断。
type walFile interface {
	Read([]byte) (int, error)
	WriteAt([]byte, int64) (int, error)
	Seek(int64, int) (int64, error)
	Truncate(int64) error
	Sync() error
	Stat() (os.FileInfo, error)
	Close() error
}

// walLog 管理单写者（由 Store.mu 串行化）CRC32 WAL 文件的打开、回放、同步追加与重置。
// 当 rollbackTo 或 reset 失败时置位 broken 并锁死后续写入，避免偏移失步恶化为中间损坏。
type walLog struct {
	path      string
	file      walFile
	offset    int64
	broken    bool
	brokenErr error
}

// openWAL 打开或创建 WAL 文件；启动时不会修改文件内容，需紧接着调用 replay 完成校验与尾截断。
func openWAL(path string) (*walLog, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open wal %s: %w", path, err)
	}
	return &walLog{path: path, file: f}, nil
}

// replay 顺序扫描并校验 WAL 帧：
//   - 若仅在文件末尾出现半帧（不足帧头或 payload 未落盘）或最后一条记录 CRC/JSON 损坏，
//     视为掉电尾写中断，将文件截断回上一合法偏移以保留全部已提交前缀；
//   - 若非末尾记录（或帧头 Magic/长度异常）损坏，视为磁盘/数据静默损坏，立即返回 ErrWALCorrupted 拒绝启动。
func (w *walLog) replay() ([]walRecord, error) {
	info, err := w.file.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat wal %s: %w", w.path, err)
	}
	fileSize := info.Size()
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return nil, fmt.Errorf("seek wal start: %w", err)
	}

	var (
		offset    int64
		records   []walRecord
		headerBuf [walHeaderSize]byte
		truncated bool
	)

	for offset < fileSize {
		remaining := fileSize - offset
		// 文件尾部不足完整 12 字节帧头，必定是未写完的尾帧，直接安全截断。
		if remaining < walHeaderSize {
			truncated = true
			break
		}
		if _, err := io.ReadFull(w.file, headerBuf[:]); err != nil {
			return nil, fmt.Errorf("read wal header at offset %d: %w", offset, err)
		}

		magic := binary.BigEndian.Uint32(headerBuf[0:4])
		payloadLen := binary.BigEndian.Uint32(headerBuf[4:8])
		storedCRC := binary.BigEndian.Uint32(headerBuf[8:12])

		// 完整帧头存在但 Magic 或长度非法，无法安全判定为正常尾截断，必须显式报错拒绝启动。
		if magic != walMagic {
			return nil, fmt.Errorf("%w: bad magic 0x%08x at offset %d", ErrWALCorrupted, magic, offset)
		}
		if payloadLen == 0 || payloadLen > maxWALPayloadLen {
			return nil, fmt.Errorf("%w: invalid payload length %d at offset %d", ErrWALCorrupted, payloadLen, offset)
		}

		// 帧头合法但剩余字节不足 payloadLen，说明写入 payload 中途掉电，回滚到该帧起点。
		if int64(payloadLen) > remaining-walHeaderSize {
			truncated = true
			break
		}

		payload := make([]byte, payloadLen)
		if _, err := io.ReadFull(w.file, payload); err != nil {
			return nil, fmt.Errorf("read wal payload at offset %d: %w", offset, err)
		}
		frameEnd := offset + walHeaderSize + int64(payloadLen)

		actualCRC := crc32.ChecksumIEEE(payload)
		if actualCRC != storedCRC {
			// 仅允许丢弃位于 EOF 处的最后一条损坏帧；中间帧损坏意味着历史数据被篡改，必须拒绝启动。
			if frameEnd == fileSize {
				truncated = true
				break
			}
			return nil, fmt.Errorf("%w: crc mismatch at offset %d (stored=0x%08x actual=0x%08x)", ErrWALCorrupted, offset, storedCRC, actualCRC)
		}

		var rec walRecord
		if err := json.Unmarshal(payload, &rec); err != nil {
			if frameEnd == fileSize {
				truncated = true
				break
			}
			return nil, fmt.Errorf("%w: decode json at offset %d: %v", ErrWALCorrupted, offset, err)
		}

		records = append(records, rec)
		offset = frameEnd
	}

	if truncated {
		if err := w.file.Truncate(offset); err != nil {
			return nil, fmt.Errorf("truncate wal tail to %d: %w", offset, err)
		}
		if err := w.file.Sync(); err != nil {
			return nil, fmt.Errorf("sync truncated wal: %w", err)
		}
	}
	if _, err := w.file.Seek(offset, io.SeekStart); err != nil {
		return nil, fmt.Errorf("seek wal end %d: %w", offset, err)
	}
	w.offset = offset
	return records, nil
}

// append 将单条事务记录编码为带 CRC32 校验的 WAL 帧并同步刷盘。
// 使用 WriteAt(frame, prevOffset) 显式指定写入偏移，消除对底层 fd 隐式 Seek 位置的依赖；
// 若写入或 Sync 失败，立即执行 Truncate+Sync 回滚；一旦回滚本身失败则将 WAL 标记为 broken 拒绝后续追加。
func (w *walLog) append(rec walRecord) error {
	if w.broken {
		return fmt.Errorf("wal %s is broken after prior failure: %w", w.path, w.brokenErr)
	}

	payload, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("marshal wal record seq=%d: %w", rec.Seq, err)
	}
	if len(payload) == 0 || len(payload) > maxWALPayloadLen {
		return fmt.Errorf("wal record seq=%d payload size %d out of range", rec.Seq, len(payload))
	}

	frame := make([]byte, walHeaderSize+len(payload))
	binary.BigEndian.PutUint32(frame[0:4], walMagic)
	binary.BigEndian.PutUint32(frame[4:8], uint32(len(payload)))
	binary.BigEndian.PutUint32(frame[8:12], crc32.ChecksumIEEE(payload))
	copy(frame[walHeaderSize:], payload)

	prevOffset := w.offset
	if _, err := w.file.WriteAt(frame, prevOffset); err != nil {
		if rbErr := w.rollbackTo(prevOffset); rbErr != nil {
			w.markBroken(rbErr)
			return fmt.Errorf("write wal frame seq=%d: %w; rollback failed: %w", rec.Seq, err, rbErr)
		}
		return fmt.Errorf("write wal frame seq=%d: %w", rec.Seq, err)
	}
	if err := w.file.Sync(); err != nil {
		if rbErr := w.rollbackTo(prevOffset); rbErr != nil {
			w.markBroken(rbErr)
			return fmt.Errorf("sync wal frame seq=%d: %w; rollback failed: %w", rec.Seq, err, rbErr)
		}
		return fmt.Errorf("sync wal frame seq=%d: %w", rec.Seq, err)
	}
	w.offset = prevOffset + int64(len(frame))
	return nil
}

// rollbackTo 在追加失败时将文件截断回上一合法偏移并 Sync 落盘，防止残留半帧污染后续写入。
func (w *walLog) rollbackTo(offset int64) error {
	if err := w.file.Truncate(offset); err != nil {
		return fmt.Errorf("truncate wal %s to %d: %w", w.path, offset, err)
	}
	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("sync rolled-back wal %s at %d: %w", w.path, offset, err)
	}
	w.offset = offset
	return nil
}

// reset 在原子快照落盘成功后清空并刷盘 WAL，复用当前文件描述符降低路径切换竞态风险。
// Truncate(0) 一旦成功即刻将 w.offset 归零，避免后续 Seek/Sync 失败导致内存偏移与真实文件长度失步。
// 任意步骤失败都会将 WAL 标记为 broken，阻止后续写入在异常文件上继续追加。
func (w *walLog) reset() error {
	if w.broken {
		return fmt.Errorf("wal %s is broken after prior failure: %w", w.path, w.brokenErr)
	}
	if err := w.file.Truncate(0); err != nil {
		w.markBroken(err)
		return fmt.Errorf("truncate wal %s: %w", w.path, err)
	}
	// 文件已被截断为 0 字节，必须在 Seek/Sync 之前立即同步更新内存偏移。
	w.offset = 0
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		w.markBroken(err)
		return fmt.Errorf("seek wal %s to start: %w", w.path, err)
	}
	if err := w.file.Sync(); err != nil {
		w.markBroken(err)
		return fmt.Errorf("sync reset wal %s: %w", w.path, err)
	}
	return nil
}

// markBroken 将 WAL 永久置为不可写状态直至进程重启重新回放恢复。
func (w *walLog) markBroken(err error) {
	if !w.broken {
		w.broken = true
		w.brokenErr = err
	}
}

// close 关闭底层 WAL 文件句柄；允许对空接收者幂等调用。
func (w *walLog) close() error {
	if w == nil || w.file == nil {
		return nil
	}
	err := w.file.Close()
	w.file = nil
	if err != nil && !errors.Is(err, os.ErrClosed) {
		return fmt.Errorf("close wal %s: %w", w.path, err)
	}
	return nil
}
