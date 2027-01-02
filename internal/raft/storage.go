package raft

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
)

const (
	raftSubDir      = "raft"
	walFileName     = "raft.wal"
	walTmpFileName  = "raft.wal.tmp"
	snapFileName    = "raft.snap"
	snapTmpFileName = "raft.snap.tmp"

	// walMagic 为 ASCII "RAFT"，用于校验 WAL 帧边界并拦截非 WAL 文件内容。
	walMagic uint32 = 0x52414654
	// walHeaderSize = Magic(4B) + PayloadLen(4B) + CRC32(4B)。
	walHeaderSize = 12
	// maxWALPayloadLen 限制单条 WAL 帧最大 64MiB，防止损坏长度字段引发 OOM。
	maxWALPayloadLen = 64 * 1024 * 1024

	// snapMagic 为旧版 v1 ASCII "RAFS"，保留只读向后兼容解码（无成员元数据）。
	snapMagic uint32 = 0x52414653
	// snapMagicV2 为新版 v2 ASCII "RAF2"，在载荷前封装 SnapshotMeta 成员配置并由头部 CRC32 整体校验。
	snapMagicV2 uint32 = 0x52414632
	// snapHeaderSize = Magic(4B) + Index(8B) + Term(8B) + PayloadLen(4B) + CRC32(4B)。
	snapHeaderSize = 28
	// snapV2MetaLenSize 为 v2 载荷前部记录 SnapshotMeta JSON 字节长度的定长字段。
	snapV2MetaLenSize = 4
	// maxSnapshotLen 限制单份快照状态机载荷最大 256MiB，防止损坏头字段导致异常内存分配。
	maxSnapshotLen = 256 * 1024 * 1024
	// maxSnapshotMetaLen 限制快照成员元数据最大 1MiB。
	maxSnapshotMetaLen = 1 * 1024 * 1024
)

// SnapshotMeta 记录随 v2 raft.snap 原子落盘的已提交集群成员配置，避免重启后退回陈旧静态配置。
type SnapshotMeta struct {
	Peers []Peer `json:"peers,omitempty"`
}

var errCompacted = errors.New("raft: log index compacted")

type walRecordKind string

const (
	walRecordHardState walRecordKind = "hard_state"
	walRecordEntries   walRecordKind = "entries"
	walRecordTruncate  walRecordKind = "truncate"
)

// raftWALRecord 表示持久化到 raft.wal 的单条原子帧载荷。
type raftWALRecord struct {
	Kind          walRecordKind        `json:"kind"`
	HardState     *HardState           `json:"hard_state,omitempty"`
	Entries       []apiv1.RaftLogEntry `json:"entries,omitempty"`
	TruncateAfter uint64               `json:"truncate_after,omitempty"`
}

// walFile 抽象底层 WAL 文件操作，便于单测注入 WriteAt/Sync 故障以验证回滚与熔断语义。
type walFile interface {
	Read([]byte) (int, error)
	WriteAt([]byte, int64) (int, error)
	Seek(int64, int) (int64, error)
	Truncate(int64) error
	Sync() error
	Stat() (os.FileInfo, error)
	Close() error
}

type walOpener func(path string) (walFile, error)

func defaultWALOpener(path string) (walFile, error) {
	return os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
}

// raftStorage 管理 <DataDir>/raft 下的 CRC32 WAL 与原子快照文件。
// 并发约定：写方法（SaveHardState/AppendEntries/TruncateSuffix/Compact/Close）由调用方（Node.persistMu）串行化；
// 内部 metaMu 仅作为纯内存叶子锁保护只读元数据查询，绝不跨磁盘 I/O 持有。
type raftStorage struct {
	dir      string
	walPath  string
	snapPath string
	openWAL  walOpener

	file      walFile
	offset    int64
	broken    bool
	brokenErr error

	metaMu    sync.RWMutex
	hardState HardState
	baseIndex uint64
	baseTerm  uint64
	entries   []apiv1.RaftLogEntry
}

func openRaftStorage(dataDir string) (*raftStorage, error) {
	return openRaftStorageWithOpener(dataDir, defaultWALOpener)
}

func openRaftStorageWithOpener(dataDir string, opener walOpener) (*raftStorage, error) {
	if opener == nil {
		opener = defaultWALOpener
	}
	dir := filepath.Join(dataDir, raftSubDir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create raft dir %s: %w", dir, err)
	}
	s := &raftStorage{
		dir:      dir,
		walPath:  filepath.Join(dir, walFileName),
		snapPath: filepath.Join(dir, snapFileName),
		openWAL:  opener,
	}

	// 启动时先读取快照以确定 baseIndex/baseTerm，使后续 WAL 回放自动剔除已被快照覆盖的旧前缀。
	snapIdx, snapTerm, _, _, err := s.LoadSnapshotWithPeers()
	if err != nil {
		return nil, err
	}
	s.baseIndex = snapIdx
	s.baseTerm = snapTerm

	f, err := opener(s.walPath)
	if err != nil {
		return nil, fmt.Errorf("open raft wal %s: %w", s.walPath, err)
	}
	s.file = f

	if err := s.replayLocked(); err != nil {
		if s.file != nil {
			_ = s.file.Close()
			s.file = nil
		}
		return nil, err
	}
	return s, nil
}

// replayLocked 顺序校验并回放 raft.wal：
//   - 若仅在 EOF 存在半帧或最后一条记录校验/JSON 失败，视为掉电尾写中断并截断回上一合法偏移；
//   - 若中间帧损坏或帧头 Magic/长度非法，返回 ErrCorruptedWAL 拒绝启动。
func (s *raftStorage) replayLocked() error {
	info, err := s.file.Stat()
	if err != nil {
		return fmt.Errorf("stat raft wal %s: %w", s.walPath, err)
	}
	fileSize := info.Size()
	if _, err := s.file.Seek(0, io.SeekStart); err != nil {
		return fmt.Errorf("seek raft wal start: %w", err)
	}

	var (
		offset    int64
		headerBuf [walHeaderSize]byte
		truncated bool
		hs        HardState
		replayed  []apiv1.RaftLogEntry
	)

	for offset < fileSize {
		remaining := fileSize - offset
		if remaining < walHeaderSize {
			truncated = true
			break
		}
		if _, err := io.ReadFull(s.file, headerBuf[:]); err != nil {
			return fmt.Errorf("read raft wal header at %d: %w", offset, err)
		}

		magic := binary.BigEndian.Uint32(headerBuf[0:4])
		payloadLen := binary.BigEndian.Uint32(headerBuf[4:8])
		storedCRC := binary.BigEndian.Uint32(headerBuf[8:12])
		if magic != walMagic {
			return fmt.Errorf("%w: bad magic 0x%08x at offset %d", ErrCorruptedWAL, magic, offset)
		}
		if payloadLen == 0 || payloadLen > maxWALPayloadLen {
			return fmt.Errorf("%w: invalid payload length %d at offset %d", ErrCorruptedWAL, payloadLen, offset)
		}
		if int64(payloadLen) > remaining-walHeaderSize {
			truncated = true
			break
		}

		payload := make([]byte, payloadLen)
		if _, err := io.ReadFull(s.file, payload); err != nil {
			return fmt.Errorf("read raft wal payload at %d: %w", offset, err)
		}
		frameEnd := offset + walHeaderSize + int64(payloadLen)
		actualCRC := crc32.ChecksumIEEE(payload)
		if actualCRC != storedCRC {
			if frameEnd == fileSize {
				truncated = true
				break
			}
			return fmt.Errorf("%w: crc mismatch at offset %d (stored=0x%08x actual=0x%08x)",
				ErrCorruptedWAL, offset, storedCRC, actualCRC)
		}

		var rec raftWALRecord
		if err := json.Unmarshal(payload, &rec); err != nil {
			if frameEnd == fileSize {
				truncated = true
				break
			}
			return fmt.Errorf("%w: decode json at offset %d: %v", ErrCorruptedWAL, offset, err)
		}

		switch rec.Kind {
		case walRecordHardState:
			if rec.HardState != nil {
				hs = *rec.HardState
			}
		case walRecordEntries:
			for _, e := range rec.Entries {
				replayed = append(replayed, cloneEntry(e))
			}
		case walRecordTruncate:
			cut := len(replayed)
			for cut > 0 && replayed[cut-1].Index > rec.TruncateAfter {
				cut--
			}
			replayed = replayed[:cut]
		default:
			return fmt.Errorf("%w: unknown record kind %q at offset %d", ErrCorruptedWAL, rec.Kind, offset)
		}
		offset = frameEnd
	}

	if truncated {
		if err := s.file.Truncate(offset); err != nil {
			return fmt.Errorf("truncate raft wal tail to %d: %w", offset, err)
		}
		if err := s.file.Sync(); err != nil {
			return fmt.Errorf("sync truncated raft wal: %w", err)
		}
	}
	if _, err := s.file.Seek(offset, io.SeekStart); err != nil {
		return fmt.Errorf("seek raft wal end %d: %w", offset, err)
	}
	s.offset = offset

	// 若快照已先于 WAL 重写落盘并发生崩溃，WAL 中可能仍残留快照点条目：
	// 若该条目任期与快照基线冲突，必须丢弃全部旧后缀以防止拼接分叉日志破坏 Log Matching。
	var suffix []apiv1.RaftLogEntry
	snapConflict := false
	if s.baseIndex > 0 {
		for _, e := range replayed {
			if e.Index == s.baseIndex {
				if e.Term != s.baseTerm {
					snapConflict = true
				}
				break
			}
		}
	}
	if snapConflict {
		// 必须立即原子重写 raft.wal 清除残留的旧任期冲突帧；否则后续追加的新任期日志会被拼在旧帧之后，
		// 二次重启回放时再次命中旧快照点任期冲突，导致已确认的新日志被静默全部丢弃。
		newOffset, newFile, err := s.rewriteWALAtomic(hs, nil)
		if err != nil {
			return fmt.Errorf("rewrite conflicting raft wal after snapshot %d: %w", s.baseIndex, err)
		}
		oldFile := s.file
		s.file = newFile
		s.offset = newOffset
		if oldFile != nil {
			_ = oldFile.Close()
		}
	} else {
		for _, e := range replayed {
			if e.Index > s.baseIndex {
				if len(suffix) == 0 && e.Index != s.baseIndex+1 {
					return fmt.Errorf("%w: log gap after snapshot baseIndex=%d first=%d", ErrCorruptedWAL, s.baseIndex, e.Index)
				}
				if len(suffix) > 0 && e.Index != suffix[len(suffix)-1].Index+1 {
					return fmt.Errorf("%w: non-contiguous log entry %d after %d", ErrCorruptedWAL, e.Index, suffix[len(suffix)-1].Index)
				}
				suffix = append(suffix, e)
			}
		}
	}

	s.metaMu.Lock()
	s.hardState = hs
	s.entries = suffix
	s.metaMu.Unlock()
	return nil
}

// appendFrameLocked 使用 WriteAt 写入单帧并 Sync；失败时回滚截断至 prevOffset。
// 仅当回滚自身也失败时置位 broken 熔断后续写入，保证单次临时 I/O 失败后偏移仍与磁盘一致。
func (s *raftStorage) appendFrameLocked(rec raftWALRecord) error {
	if s.broken {
		return fmt.Errorf("raft wal %s broken: %w", s.walPath, s.brokenErr)
	}
	if s.file == nil {
		return ErrStopped
	}
	frame, err := encodeWALFrame(rec)
	if err != nil {
		return err
	}

	prevOffset := s.offset
	if _, err := s.file.WriteAt(frame, prevOffset); err != nil {
		if rbErr := s.rollbackToLocked(prevOffset); rbErr != nil {
			s.markBrokenLocked(rbErr)
			return fmt.Errorf("write raft wal frame: %w; rollback failed: %w", err, rbErr)
		}
		return fmt.Errorf("write raft wal frame: %w", err)
	}
	if err := s.file.Sync(); err != nil {
		if rbErr := s.rollbackToLocked(prevOffset); rbErr != nil {
			s.markBrokenLocked(rbErr)
			return fmt.Errorf("sync raft wal frame: %w; rollback failed: %w", err, rbErr)
		}
		return fmt.Errorf("sync raft wal frame: %w", err)
	}
	s.offset = prevOffset + int64(len(frame))
	return nil
}

func (s *raftStorage) rollbackToLocked(offset int64) error {
	if err := s.file.Truncate(offset); err != nil {
		return fmt.Errorf("truncate raft wal to %d: %w", offset, err)
	}
	if err := s.file.Sync(); err != nil {
		return fmt.Errorf("sync rolled-back raft wal at %d: %w", offset, err)
	}
	s.offset = offset
	return nil
}

func (s *raftStorage) markBrokenLocked(err error) {
	if !s.broken {
		s.broken = true
		s.brokenErr = err
	}
}

func encodeWALFrame(rec raftWALRecord) ([]byte, error) {
	payload, err := json.Marshal(rec)
	if err != nil {
		return nil, fmt.Errorf("marshal raft wal record %s: %w", rec.Kind, err)
	}
	if len(payload) == 0 || len(payload) > maxWALPayloadLen {
		return nil, fmt.Errorf("raft wal record %s payload size %d out of range", rec.Kind, len(payload))
	}
	frame := make([]byte, walHeaderSize+len(payload))
	binary.BigEndian.PutUint32(frame[0:4], walMagic)
	binary.BigEndian.PutUint32(frame[4:8], uint32(len(payload)))
	binary.BigEndian.PutUint32(frame[8:12], crc32.ChecksumIEEE(payload))
	copy(frame[walHeaderSize:], payload)
	return frame, nil
}

// SaveHardState 同步持久化 CurrentTerm 与 VotedFor，仅在 fsync 成功后更新内存态。
func (s *raftStorage) SaveHardState(hs HardState) error {
	hsCopy := hs
	if err := s.appendFrameLocked(raftWALRecord{
		Kind:      walRecordHardState,
		HardState: &hsCopy,
	}); err != nil {
		return err
	}
	s.metaMu.Lock()
	s.hardState = hsCopy
	s.metaMu.Unlock()
	return nil
}

// AppendEntries 将连续日志批次写入单条 WAL 帧并同步刷盘，仅在成功后追加到内存切片。
func (s *raftStorage) AppendEntries(entries []apiv1.RaftLogEntry) error {
	if len(entries) == 0 {
		return nil
	}
	expected := s.LastIndex() + 1
	copied := make([]apiv1.RaftLogEntry, len(entries))
	for i, e := range entries {
		if e.Index != expected+uint64(i) {
			return fmt.Errorf("raft: non-contiguous append index %d (expected %d)", e.Index, expected+uint64(i))
		}
		copied[i] = cloneEntry(e)
	}
	if err := s.appendFrameLocked(raftWALRecord{
		Kind:    walRecordEntries,
		Entries: copied,
	}); err != nil {
		return err
	}
	s.metaMu.Lock()
	s.entries = append(s.entries, copied...)
	s.metaMu.Unlock()
	return nil
}

// TruncateSuffix 丢弃索引严格大于 afterIndex 的冲突后缀；仅在 WAL fsync 成功后修改内存切片。
func (s *raftStorage) TruncateSuffix(afterIndex uint64) error {
	s.metaMu.RLock()
	base := s.baseIndex
	last := base + uint64(len(s.entries))
	s.metaMu.RUnlock()

	if afterIndex < base {
		return fmt.Errorf("%w: cannot truncate to %d below baseIndex %d", errCompacted, afterIndex, base)
	}
	if afterIndex >= last {
		return nil
	}
	if err := s.appendFrameLocked(raftWALRecord{
		Kind:          walRecordTruncate,
		TruncateAfter: afterIndex,
	}); err != nil {
		return err
	}
	keep := int(afterIndex - base)
	s.metaMu.Lock()
	// 置空被丢弃切片中的 Data 引用，便于 GC 尽快回收大载荷。
	for i := keep; i < len(s.entries); i++ {
		s.entries[i].Data = nil
	}
	s.entries = s.entries[:keep]
	s.metaMu.Unlock()
	return nil
}

// Compact 原子写入无成员元数据的 v2 raft.snap 并裁剪旧 WAL 前缀，保留给内部兼容路径与存储单测。
func (s *raftStorage) Compact(snapIdx, snapTerm uint64, data []byte) error {
	return s.CompactWithPeers(snapIdx, snapTerm, nil, data)
}

// CompactWithPeers 原子写入包含已提交成员配置的 v2 raft.snap（tmp -> fsync -> rename -> dir fsync），
// 再原子重写 raft.wal 仅保留 HardState 与索引大于 snapIdx 的后缀条目。若 snapIdx 处现有日志任期与
// snapTerm 冲突，自动丢弃旧后缀以防止 InstallSnapshot 安装新历史后残留旧分叉日志。
func (s *raftStorage) CompactWithPeers(snapIdx, snapTerm uint64, peers []Peer, data []byte) error {
	if err := s.saveSnapshotWithPeersAtomic(snapIdx, snapTerm, peers, data); err != nil {
		return err
	}
	return s.commitCompactWAL(snapIdx, snapTerm)
}

// commitCompactWAL 在 raft.snap 已原子落盘后，于 persistMu 保护下裁剪旧 WAL 前缀并更新内存基线。
func (s *raftStorage) commitCompactWAL(snapIdx, snapTerm uint64) error {
	if s.broken {
		return fmt.Errorf("raft wal %s broken: %w", s.walPath, s.brokenErr)
	}
	s.metaMu.RLock()
	oldBase := s.baseIndex
	oldBaseTerm := s.baseTerm
	oldEntries := s.entries
	hs := s.hardState
	s.metaMu.RUnlock()

	if snapIdx < oldBase {
		return nil
	}
	if snapIdx == oldBase && snapTerm == oldBaseTerm {
		return nil
	}

	// 计算需要保留的后缀日志拷贝，避免重写期间被外部切片修改影响。
	var remaining []apiv1.RaftLogEntry
	oldLast := oldBase + uint64(len(oldEntries))
	if snapIdx >= oldBase && snapIdx <= oldLast {
		termAtSnap := oldBaseTerm
		if snapIdx > oldBase {
			termAtSnap = oldEntries[snapIdx-oldBase-1].Term
		}
		if termAtSnap == snapTerm && snapIdx < oldLast {
			start := int(snapIdx - oldBase)
			remaining = make([]apiv1.RaftLogEntry, len(oldEntries)-start)
			for i, e := range oldEntries[start:] {
				remaining[i] = cloneEntry(e)
			}
		}
	}

	// 原子重写 raft.wal.tmp -> fsync -> rename -> dir fsync -> 重开句柄，实现无损截断旧前缀。
	newOffset, newFile, err := s.rewriteWALAtomic(hs, remaining)
	if err != nil {
		s.markBrokenLocked(err)
		return err
	}

	oldFile := s.file
	s.file = newFile
	s.offset = newOffset
	if oldFile != nil {
		_ = oldFile.Close()
	}

	s.metaMu.Lock()
	s.baseIndex = snapIdx
	s.baseTerm = snapTerm
	s.entries = remaining
	s.metaMu.Unlock()
	return nil
}

func (s *raftStorage) saveSnapshotAtomic(index, term uint64, data []byte) error {
	return s.saveSnapshotWithPeersAtomic(index, term, nil, data)
}

// saveSnapshotWithPeersAtomic 以 v2（0x52414632）帧格式原子写入 raft.snap：
// 载荷为 [MetaLen(4B)][SnapshotMeta JSON][raw smData]，CRC32 覆盖整段载荷避免元数据被静默篡改。
func (s *raftStorage) saveSnapshotWithPeersAtomic(index, term uint64, peers []Peer, data []byte) error {
	if len(data) > maxSnapshotLen {
		return fmt.Errorf("raft snapshot size %d exceeds max %d", len(data), maxSnapshotLen)
	}
	metaBytes, err := json.Marshal(SnapshotMeta{Peers: normalizePeersExact(peers)})
	if err != nil {
		return fmt.Errorf("marshal raft snapshot meta: %w", err)
	}
	if len(metaBytes) > maxSnapshotMetaLen {
		return fmt.Errorf("raft snapshot meta size %d exceeds max %d", len(metaBytes), maxSnapshotMetaLen)
	}

	var metaLenBuf [snapV2MetaLenSize]byte
	binary.BigEndian.PutUint32(metaLenBuf[:], uint32(len(metaBytes)))
	payloadLen := uint64(snapV2MetaLenSize) + uint64(len(metaBytes)) + uint64(len(data))

	crcHash := crc32.NewIEEE()
	_, _ = crcHash.Write(metaLenBuf[:])
	_, _ = crcHash.Write(metaBytes)
	if len(data) > 0 {
		_, _ = crcHash.Write(data)
	}

	tmpPath := filepath.Join(s.dir, snapTmpFileName)
	var header [snapHeaderSize]byte
	binary.BigEndian.PutUint32(header[0:4], snapMagicV2)
	binary.BigEndian.PutUint64(header[4:12], index)
	binary.BigEndian.PutUint64(header[12:20], term)
	binary.BigEndian.PutUint32(header[20:24], uint32(payloadLen))
	binary.BigEndian.PutUint32(header[24:28], crcHash.Sum32())

	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("open temp raft snapshot %s: %w", tmpPath, err)
	}
	if _, err := f.Write(header[:]); err != nil {
		_ = f.Close()
		return fmt.Errorf("write temp raft snapshot header: %w", err)
	}
	if _, err := f.Write(metaLenBuf[:]); err != nil {
		_ = f.Close()
		return fmt.Errorf("write temp raft snapshot meta length: %w", err)
	}
	if _, err := f.Write(metaBytes); err != nil {
		_ = f.Close()
		return fmt.Errorf("write temp raft snapshot meta: %w", err)
	}
	if len(data) > 0 {
		if _, err := f.Write(data); err != nil {
			_ = f.Close()
			return fmt.Errorf("write temp raft snapshot payload: %w", err)
		}
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return fmt.Errorf("sync temp raft snapshot: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close temp raft snapshot: %w", err)
	}
	if err := os.Rename(tmpPath, s.snapPath); err != nil {
		return fmt.Errorf("rename raft snapshot %s -> %s: %w", tmpPath, s.snapPath, err)
	}
	if err := syncDir(s.dir); err != nil {
		return fmt.Errorf("sync raft snapshot dir %s: %w", s.dir, err)
	}
	return nil
}

func (s *raftStorage) rewriteWALAtomic(hs HardState, remaining []apiv1.RaftLogEntry) (int64, walFile, error) {
	tmpPath := filepath.Join(s.dir, walTmpFileName)
	tf, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return 0, nil, fmt.Errorf("open temp raft wal %s: %w", tmpPath, err)
	}

	var total int64
	hsCopy := hs
	hsFrame, err := encodeWALFrame(raftWALRecord{
		Kind:      walRecordHardState,
		HardState: &hsCopy,
	})
	if err != nil {
		_ = tf.Close()
		return 0, nil, err
	}
	if _, err := tf.Write(hsFrame); err != nil {
		_ = tf.Close()
		return 0, nil, fmt.Errorf("write temp raft wal hardstate: %w", err)
	}
	total += int64(len(hsFrame))

	if len(remaining) > 0 {
		entriesFrame, err := encodeWALFrame(raftWALRecord{
			Kind:    walRecordEntries,
			Entries: remaining,
		})
		if err != nil {
			_ = tf.Close()
			return 0, nil, err
		}
		if _, err := tf.Write(entriesFrame); err != nil {
			_ = tf.Close()
			return 0, nil, fmt.Errorf("write temp raft wal entries: %w", err)
		}
		total += int64(len(entriesFrame))
	}

	if err := tf.Sync(); err != nil {
		_ = tf.Close()
		return 0, nil, fmt.Errorf("sync temp raft wal: %w", err)
	}
	if err := tf.Close(); err != nil {
		return 0, nil, fmt.Errorf("close temp raft wal: %w", err)
	}
	if err := os.Rename(tmpPath, s.walPath); err != nil {
		return 0, nil, fmt.Errorf("rename raft wal %s -> %s: %w", tmpPath, s.walPath, err)
	}
	if err := syncDir(s.dir); err != nil {
		return 0, nil, fmt.Errorf("sync raft wal dir %s: %w", s.dir, err)
	}

	newFile, err := s.openWAL(s.walPath)
	if err != nil {
		return 0, nil, fmt.Errorf("reopen raft wal %s: %w", s.walPath, err)
	}
	if _, err := newFile.Seek(total, io.SeekStart); err != nil {
		_ = newFile.Close()
		return 0, nil, fmt.Errorf("seek reopened raft wal: %w", err)
	}
	return total, newFile, nil
}

// LoadSnapshot 原子读取 raft.snap（与 Compact 的 rename 语义协同，保证读到完整旧快照或完整新快照）。
// 文件不存在时返回 (0, 0, nil, nil)；若存在但损坏则返回包装 ErrCorruptedWAL 的显式错误。
func (s *raftStorage) LoadSnapshot() (index, term uint64, data []byte, err error) {
	index, term, _, data, err = s.LoadSnapshotWithPeers()
	return index, term, data, err
}

// LoadSnapshotWithPeers 同时兼容新版 v2（0x52414632，含 SnapshotMeta.Peers）与旧版 v1（0x52414653，返回 Peers=nil）。
func (s *raftStorage) LoadSnapshotWithPeers() (index, term uint64, peers []Peer, data []byte, err error) {
	raw, err := os.ReadFile(s.snapPath)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, 0, nil, nil, nil
		}
		return 0, 0, nil, nil, fmt.Errorf("read raft snapshot %s: %w", s.snapPath, err)
	}
	if len(raw) < snapHeaderSize {
		return 0, 0, nil, nil, fmt.Errorf("%w: snapshot too short (%d bytes)", ErrCorruptedWAL, len(raw))
	}
	magic := binary.BigEndian.Uint32(raw[0:4])
	index = binary.BigEndian.Uint64(raw[4:12])
	term = binary.BigEndian.Uint64(raw[12:20])
	dataLen := binary.BigEndian.Uint32(raw[20:24])
	storedCRC := binary.BigEndian.Uint32(raw[24:28])
	payload := raw[snapHeaderSize:]

	switch magic {
	case snapMagic:
		if dataLen > maxSnapshotLen || int(dataLen) != len(payload) {
			return 0, 0, nil, nil, fmt.Errorf("%w: invalid snapshot length %d (file=%d)", ErrCorruptedWAL, dataLen, len(raw))
		}
		if actualCRC := crc32.ChecksumIEEE(payload); actualCRC != storedCRC {
			return 0, 0, nil, nil, fmt.Errorf("%w: snapshot crc mismatch (stored=0x%08x actual=0x%08x)",
				ErrCorruptedWAL, storedCRC, actualCRC)
		}
		if len(payload) > 0 {
			data = make([]byte, len(payload))
			copy(data, payload)
		}
		return index, term, nil, data, nil

	case snapMagicV2:
		maxV2Payload := uint64(snapV2MetaLenSize) + uint64(maxSnapshotMetaLen) + uint64(maxSnapshotLen)
		if uint64(dataLen) > maxV2Payload || int(dataLen) != len(payload) || dataLen < snapV2MetaLenSize {
			return 0, 0, nil, nil, fmt.Errorf("%w: invalid v2 snapshot length %d (file=%d)", ErrCorruptedWAL, dataLen, len(raw))
		}
		if actualCRC := crc32.ChecksumIEEE(payload); actualCRC != storedCRC {
			return 0, 0, nil, nil, fmt.Errorf("%w: v2 snapshot crc mismatch (stored=0x%08x actual=0x%08x)",
				ErrCorruptedWAL, storedCRC, actualCRC)
		}
		metaLen := binary.BigEndian.Uint32(payload[0:snapV2MetaLenSize])
		if metaLen == 0 || metaLen > maxSnapshotMetaLen || uint64(metaLen) > uint64(len(payload)-snapV2MetaLenSize) {
			return 0, 0, nil, nil, fmt.Errorf("%w: invalid v2 snapshot meta length %d (payload=%d)", ErrCorruptedWAL, metaLen, len(payload))
		}
		var meta SnapshotMeta
		metaSlice := payload[snapV2MetaLenSize : snapV2MetaLenSize+int(metaLen)]
		if err := json.Unmarshal(metaSlice, &meta); err != nil {
			return 0, 0, nil, nil, fmt.Errorf("%w: decode v2 snapshot meta: %v", ErrCorruptedWAL, err)
		}
		smSlice := payload[snapV2MetaLenSize+int(metaLen):]
		if len(smSlice) > maxSnapshotLen {
			return 0, 0, nil, nil, fmt.Errorf("%w: v2 snapshot state size %d exceeds max %d", ErrCorruptedWAL, len(smSlice), maxSnapshotLen)
		}
		if len(smSlice) > 0 {
			data = make([]byte, len(smSlice))
			copy(data, smSlice)
		}
		return index, term, normalizePeersExact(meta.Peers), data, nil

	default:
		return 0, 0, nil, nil, fmt.Errorf("%w: bad snapshot magic 0x%08x", ErrCorruptedWAL, magic)
	}
}

// HardState 返回当前内存态持久化元数据。
func (s *raftStorage) HardState() HardState {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	return s.hardState
}

// BaseIndex 返回最新快照覆盖的最大日志索引（无快照时为 0）。
func (s *raftStorage) BaseIndex() uint64 {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	return s.baseIndex
}

// BaseTerm 返回最新快照覆盖的最后日志任期（无快照时为 0）。
func (s *raftStorage) BaseTerm() uint64 {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	return s.baseTerm
}

// LastIndex 返回当前已知最大日志索引（含快照基线）。
func (s *raftStorage) LastIndex() uint64 {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	return s.baseIndex + uint64(len(s.entries))
}

// LastLogIndexTerm 原子返回最后一条日志（或快照基线）的索引与任期。
func (s *raftStorage) LastLogIndexTerm() (uint64, uint64) {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	if len(s.entries) == 0 {
		return s.baseIndex, s.baseTerm
	}
	last := s.entries[len(s.entries)-1]
	return last.Index, last.Term
}

// Term 查询指定索引对应的日志任期；已被快照覆盖时返回 errCompacted。
func (s *raftStorage) Term(index uint64) (uint64, error) {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	if index < s.baseIndex {
		return 0, errCompacted
	}
	if index == s.baseIndex {
		return s.baseTerm, nil
	}
	last := s.baseIndex + uint64(len(s.entries))
	if index > last {
		return 0, fmt.Errorf("raft: index %d out of range (last=%d)", index, last)
	}
	return s.entries[index-s.baseIndex-1].Term, nil
}

// Entry 返回指定索引日志条目的深拷贝。
func (s *raftStorage) Entry(index uint64) (apiv1.RaftLogEntry, error) {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	if index <= s.baseIndex {
		return apiv1.RaftLogEntry{}, errCompacted
	}
	last := s.baseIndex + uint64(len(s.entries))
	if index > last {
		return apiv1.RaftLogEntry{}, fmt.Errorf("raft: index %d out of range (last=%d)", index, last)
	}
	return cloneEntry(s.entries[index-s.baseIndex-1]), nil
}

// EntriesFrom 返回索引 >= startIndex 的全部日志条目深拷贝；若 startIndex 已被压缩则返回 errCompacted。
func (s *raftStorage) EntriesFrom(startIndex uint64) ([]apiv1.RaftLogEntry, error) {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	if startIndex <= s.baseIndex {
		return nil, errCompacted
	}
	last := s.baseIndex + uint64(len(s.entries))
	if startIndex > last {
		return nil, nil
	}
	start := int(startIndex - s.baseIndex - 1)
	out := make([]apiv1.RaftLogEntry, len(s.entries)-start)
	for i, e := range s.entries[start:] {
		out[i] = cloneEntry(e)
	}
	return out, nil
}

// FirstIndexOfTerm 从 fromIndex 向回扫描查找 conflictTerm 的最小日志索引，供 AppendEntries 快速回退。
func (s *raftStorage) FirstIndexOfTerm(fromIndex, conflictTerm uint64) uint64 {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	if fromIndex <= s.baseIndex {
		return s.baseIndex + 1
	}
	last := s.baseIndex + uint64(len(s.entries))
	if fromIndex > last {
		fromIndex = last
	}
	idx := fromIndex
	for idx > s.baseIndex {
		if s.entries[idx-s.baseIndex-1].Term != conflictTerm {
			break
		}
		idx--
	}
	return idx + 1
}

// LastIndexOfTerm 从尾部向回查找指定任期的最大日志索引；不存在时返回 0。
func (s *raftStorage) LastIndexOfTerm(targetTerm uint64) uint64 {
	s.metaMu.RLock()
	defer s.metaMu.RUnlock()
	for i := len(s.entries) - 1; i >= 0; i-- {
		if s.entries[i].Term == targetTerm {
			return s.entries[i].Index
		}
	}
	if s.baseIndex > 0 && s.baseTerm == targetTerm {
		return s.baseIndex
	}
	return 0
}

// WALOffset 返回当前 WAL 有效写入偏移（仅用于测试校验回滚一致性）。
func (s *raftStorage) WALOffset() int64 {
	return s.offset
}

// Close 关闭底层 WAL 文件句柄，支持幂等调用。
func (s *raftStorage) Close() error {
	if s == nil || s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	if err != nil && !errors.Is(err, os.ErrClosed) {
		return fmt.Errorf("close raft wal %s: %w", s.walPath, err)
	}
	return nil
}

func cloneEntry(e apiv1.RaftLogEntry) apiv1.RaftLogEntry {
	cp := apiv1.RaftLogEntry{
		Index: e.Index,
		Term:  e.Term,
		Type:  e.Type,
	}
	if len(e.Data) > 0 {
		cp.Data = make([]byte, len(e.Data))
		copy(cp.Data, e.Data)
	}
	return cp
}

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
