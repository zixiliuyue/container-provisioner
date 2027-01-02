package raft

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
)

// faultWALFile 包装底层 walFile，用于按次数注入 Sync 失败以验证 WAL 偏移回滚与故障熔断。
type faultWALFile struct {
	walFile
	failSyncRemaining int
	syncErr           error
}

func (f *faultWALFile) Sync() error {
	if f.failSyncRemaining > 0 {
		f.failSyncRemaining--
		return f.syncErr
	}
	return f.walFile.Sync()
}

func TestRaftStorageWALReplayTruncationAndCorruption(t *testing.T) {
	dir := t.TempDir()
	s, err := openRaftStorage(dir)
	if err != nil {
		t.Fatalf("openRaftStorage: %v", err)
	}

	// 持久化 HardState 与初始 4 条日志。
	hs := HardState{CurrentTerm: 3, VotedFor: "n2"}
	if err := s.SaveHardState(hs); err != nil {
		t.Fatalf("SaveHardState: %v", err)
	}
	initial := []apiv1.RaftLogEntry{
		{Index: 1, Term: 1, Type: EntryCommand, Data: []byte("e1")},
		{Index: 2, Term: 1, Type: EntryCommand, Data: []byte("e2")},
		{Index: 3, Term: 2, Type: EntryCommand, Data: []byte("e3-old")},
		{Index: 4, Term: 2, Type: EntryCommand, Data: []byte("e4-old")},
	}
	if err := s.AppendEntries(initial); err != nil {
		t.Fatalf("AppendEntries initial: %v", err)
	}

	// 模拟冲突覆盖：截断到索引 2 后写入任期 3 的新条目。
	if err := s.TruncateSuffix(2); err != nil {
		t.Fatalf("TruncateSuffix: %v", err)
	}
	overwrite := []apiv1.RaftLogEntry{
		{Index: 3, Term: 3, Type: EntryCommand, Data: []byte("e3-new")},
		{Index: 4, Term: 3, Type: EntryCommand, Data: []byte("e4-new")},
	}
	if err := s.AppendEntries(overwrite); err != nil {
		t.Fatalf("AppendEntries overwrite: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// 重启回放验证 HardState 与冲突覆盖结果。
	s, err = openRaftStorage(dir)
	if err != nil {
		t.Fatalf("reopen raft storage: %v", err)
	}
	if got := s.HardState(); got != hs {
		t.Fatalf("hardState mismatch: got %+v want %+v", got, hs)
	}
	if got := s.LastIndex(); got != 4 {
		t.Fatalf("lastIndex mismatch: got %d want 4", got)
	}
	e3, err := s.Entry(3)
	if err != nil || e3.Term != 3 || string(e3.Data) != "e3-new" {
		t.Fatalf("entry 3 mismatch: entry=%+v err=%v", e3, err)
	}
	e4, err := s.Entry(4)
	if err != nil || e4.Term != 3 || string(e4.Data) != "e4-new" {
		t.Fatalf("entry 4 mismatch: entry=%+v err=%v", e4, err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close before tail test: %v", err)
	}

	// 在文件末尾追加半帧（模拟掉电尾写中断），重启后应自动安全截断并保留已提交前缀。
	walPath := filepath.Join(dir, "raft", walFileName)
	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open wal for tail garbage: %v", err)
	}
	if _, err := f.Write([]byte{0x52, 0x41, 0x46, 0x54, 0x00}); err != nil {
		_ = f.Close()
		t.Fatalf("write half frame: %v", err)
	}
	_ = f.Close()

	s, err = openRaftStorage(dir)
	if err != nil {
		t.Fatalf("reopen after half-frame EOF: %v", err)
	}
	if s.LastIndex() != 4 || s.HardState() != hs {
		t.Fatalf("half-frame recovery mismatch: lastIndex=%d hs=%+v", s.LastIndex(), s.HardState())
	}

	// 测试快照压缩与 WAL 截断。
	sizeBeforeCompact := mustFileSize(t, walPath)
	snapData := []byte("snapshot-payload-at-index-2")
	if err := s.Compact(2, 1, snapData); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	sizeAfterCompact := mustFileSize(t, walPath)
	if sizeAfterCompact >= sizeBeforeCompact {
		t.Fatalf("expected WAL shrink after compact: before=%d after=%d", sizeBeforeCompact, sizeAfterCompact)
	}
	snapIdx, snapTerm, gotSnap, err := s.LoadSnapshot()
	if err != nil {
		t.Fatalf("LoadSnapshot: %v", err)
	}
	if snapIdx != 2 || snapTerm != 1 || !bytes.Equal(gotSnap, snapData) {
		t.Fatalf("snapshot mismatch: idx=%d term=%d data=%q", snapIdx, snapTerm, gotSnap)
	}
	if _, err := s.Term(1); !errors.Is(err, errCompacted) {
		t.Fatalf("expected errCompacted for index 1, got %v", err)
	}
	if term2, err := s.Term(2); err != nil || term2 != 1 {
		t.Fatalf("expected term(2)=1, got term=%d err=%v", term2, err)
	}
	suffix, err := s.EntriesFrom(3)
	if err != nil || len(suffix) != 2 || suffix[0].Index != 3 || suffix[1].Index != 4 {
		t.Fatalf("unexpected suffix after compact: entries=%+v err=%v", suffix, err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close after compact: %v", err)
	}

	// 重启确认快照与剩余后缀均正确恢复。
	s, err = openRaftStorage(dir)
	if err != nil {
		t.Fatalf("reopen after compact: %v", err)
	}
	if s.BaseIndex() != 2 || s.BaseTerm() != 1 || s.LastIndex() != 4 || s.HardState() != hs {
		t.Fatalf("state mismatch after compact reopen: base=(%d,%d) last=%d hs=%+v",
			s.BaseIndex(), s.BaseTerm(), s.LastIndex(), s.HardState())
	}
	_ = s.Close()

	// 验证中间帧损坏时拒绝启动并返回 ErrCorruptedWAL。
	corruptDir := t.TempDir()
	cs, err := openRaftStorage(corruptDir)
	if err != nil {
		t.Fatalf("open corruptDir storage: %v", err)
	}
	if err := cs.SaveHardState(HardState{CurrentTerm: 1, VotedFor: "n1"}); err != nil {
		t.Fatalf("SaveHardState corruptDir: %v", err)
	}
	if err := cs.AppendEntries([]apiv1.RaftLogEntry{{Index: 1, Term: 1, Type: EntryCommand, Data: []byte("first")}}); err != nil {
		t.Fatalf("AppendEntries 1: %v", err)
	}
	if err := cs.AppendEntries([]apiv1.RaftLogEntry{{Index: 2, Term: 1, Type: EntryCommand, Data: []byte("second")}}); err != nil {
		t.Fatalf("AppendEntries 2: %v", err)
	}
	_ = cs.Close()

	corruptWAL := filepath.Join(corruptDir, "raft", walFileName)
	raw, err := os.ReadFile(corruptWAL)
	if err != nil {
		t.Fatalf("read corruptWAL: %v", err)
	}
	// 篡改首条 HardState 帧的 payload 字节（位于文件前部，非末尾帧）。
	raw[walHeaderSize+1] ^= 0xFF
	if err := os.WriteFile(corruptWAL, raw, 0o644); err != nil {
		t.Fatalf("write corruptWAL: %v", err)
	}
	if _, err := openRaftStorage(corruptDir); !errors.Is(err, ErrCorruptedWAL) {
		t.Fatalf("expected ErrCorruptedWAL on mid-file corruption, got %v", err)
	}
}

func TestRaftStorageInjectedSyncFailureRollsBack(t *testing.T) {
	dir := t.TempDir()
	var injected *faultWALFile
	openHook := func(path string) (walFile, error) {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
		if err != nil {
			return nil, err
		}
		injected = &faultWALFile{walFile: f}
		return injected, nil
	}

	s, err := openRaftStorageWithOpener(dir, openHook)
	if err != nil {
		t.Fatalf("openRaftStorageWithOpener: %v", err)
	}
	initHS := HardState{CurrentTerm: 2, VotedFor: "n1"}
	if err := s.SaveHardState(initHS); err != nil {
		t.Fatalf("initial SaveHardState: %v", err)
	}
	if err := s.AppendEntries([]apiv1.RaftLogEntry{{Index: 1, Term: 2, Type: EntryCommand, Data: []byte("ok")}}); err != nil {
		t.Fatalf("initial AppendEntries: %v", err)
	}
	prevOffset := s.WALOffset()
	prevLast := s.LastIndex()

	// 仅让第一次 Sync 失败（回滚中的 Sync 成功），确认内存状态与 WAL 偏移均保持一致。
	injected.failSyncRemaining = 1
	injected.syncErr = errors.New("injected fsync failure on hardstate")
	if err := s.SaveHardState(HardState{CurrentTerm: 9, VotedFor: "n3"}); err == nil {
		t.Fatal("expected SaveHardState error on injected sync failure")
	}
	if got := s.HardState(); got != initHS {
		t.Fatalf("hardState mutated despite sync failure: got %+v want %+v", got, initHS)
	}
	if got := s.WALOffset(); got != prevOffset {
		t.Fatalf("wal offset changed after rollback: got %d want %d", got, prevOffset)
	}

	// 再次注入单次 Sync 失败到 AppendEntries。
	injected.failSyncRemaining = 1
	injected.syncErr = errors.New("injected fsync failure on entries")
	if err := s.AppendEntries([]apiv1.RaftLogEntry{{Index: 2, Term: 2, Type: EntryCommand, Data: []byte("fail")}}); err == nil {
		t.Fatal("expected AppendEntries error on injected sync failure")
	}
	if got := s.LastIndex(); got != prevLast {
		t.Fatalf("lastIndex mutated despite sync failure: got %d want %d", got, prevLast)
	}
	if got := s.WALOffset(); got != prevOffset {
		t.Fatalf("wal offset changed after entry rollback: got %d want %d", got, prevOffset)
	}

	// 恢复正常后继续追加并重启回放，验证文件无残留半帧。
	if err := s.AppendEntries([]apiv1.RaftLogEntry{{Index: 2, Term: 2, Type: EntryCommand, Data: []byte("good")}}); err != nil {
		t.Fatalf("recovery AppendEntries: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := openRaftStorage(dir)
	if err != nil {
		t.Fatalf("reopen after rollback: %v", err)
	}
	defer reopened.Close()
	if reopened.HardState() != initHS {
		t.Fatalf("reopened hardState mismatch: got %+v want %+v", reopened.HardState(), initHS)
	}
	if reopened.LastIndex() != 2 {
		t.Fatalf("reopened lastIndex mismatch: got %d want 2", reopened.LastIndex())
	}
	e2, err := reopened.Entry(2)
	if err != nil || string(e2.Data) != "good" {
		t.Fatalf("reopened entry 2 mismatch: entry=%+v err=%v", e2, err)
	}

	// 验证连续 Sync 失败（连回滚 Sync 也失败）时触发熔断，拒绝后续写入避免偏移失步。
	brokenDir := t.TempDir()
	var brokenFile *faultWALFile
	brokenStorage, err := openRaftStorageWithOpener(brokenDir, func(path string) (walFile, error) {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
		if err != nil {
			return nil, err
		}
		brokenFile = &faultWALFile{walFile: f}
		return brokenFile, nil
	})
	if err != nil {
		t.Fatalf("open brokenStorage: %v", err)
	}
	defer brokenStorage.Close()
	brokenFile.failSyncRemaining = 2
	brokenFile.syncErr = errors.New("persistent disk error")
	if err := brokenStorage.SaveHardState(HardState{CurrentTerm: 5, VotedFor: "n1"}); err == nil {
		t.Fatal("expected error when both append and rollback sync fail")
	}
	if err := brokenStorage.SaveHardState(HardState{CurrentTerm: 6, VotedFor: "n1"}); err == nil {
		t.Fatal("expected broken WAL to reject subsequent writes")
	}
}

func TestRaftStorageReplayDropsConflictingSuffixAfterSnapshotCrash(t *testing.T) {
	// 场景 A：raft.snap(5, term=3) 先落盘后在重写 WAL 前崩溃，WAL 仍残留 term=2 的 1..8；
	// 重启后必须丢弃冲突旧后缀 6..8，防止拼接分叉日志破坏 Log Matching。
	conflictDir := t.TempDir()
	s, err := openRaftStorage(conflictDir)
	if err != nil {
		t.Fatalf("open conflictDir: %v", err)
	}
	hs := HardState{CurrentTerm: 2, VotedFor: "A"}
	if err := s.SaveHardState(hs); err != nil {
		t.Fatalf("SaveHardState: %v", err)
	}
	var entries []apiv1.RaftLogEntry
	for i := uint64(1); i <= 8; i++ {
		entries = append(entries, apiv1.RaftLogEntry{Index: i, Term: 2, Type: EntryCommand, Data: []byte("old")})
	}
	if err := s.AppendEntries(entries); err != nil {
		t.Fatalf("AppendEntries: %v", err)
	}
	if err := s.saveSnapshotAtomic(5, 3, []byte("snap-5-term-3")); err != nil {
		t.Fatalf("saveSnapshotAtomic: %v", err)
	}
	// 故意跳过 commitCompactWAL 模拟在快照 rename 后、WAL rename 前崩溃。
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := openRaftStorage(conflictDir)
	if err != nil {
		t.Fatalf("reopen conflictDir: %v", err)
	}
	if reopened.BaseIndex() != 5 || reopened.BaseTerm() != 3 {
		_ = reopened.Close()
		t.Fatalf("unexpected base after conflict crash: (%d, %d)", reopened.BaseIndex(), reopened.BaseTerm())
	}
	if reopened.LastIndex() != 5 {
		_ = reopened.Close()
		t.Fatalf("expected conflicting suffix 6..8 dropped, got lastIndex=%d", reopened.LastIndex())
	}
	if reopened.HardState() != hs {
		_ = reopened.Close()
		t.Fatalf("hardState lost across crash recovery: got %+v want %+v", reopened.HardState(), hs)
	}
	idx, term, snapData, err := reopened.LoadSnapshot()
	if err != nil || idx != 5 || term != 3 || string(snapData) != "snap-5-term-3" {
		_ = reopened.Close()
		t.Fatalf("unexpected snapshot after conflict crash: idx=%d term=%d data=%q err=%v", idx, term, snapData, err)
	}

	// 首次重启后追加新任期（term=3）的已确认日志 6, 7，再执行二次重启：
	// 若首次重启未原子重写 raft.wal 清除旧冲突帧，二次重启将再次触发 snapConflict 导致 6, 7 永久丢失。
	if err := reopened.AppendEntries([]apiv1.RaftLogEntry{
		{Index: 6, Term: 3, Type: EntryCommand, Data: []byte("new-6")},
		{Index: 7, Term: 3, Type: EntryCommand, Data: []byte("new-7")},
	}); err != nil {
		_ = reopened.Close()
		t.Fatalf("AppendEntries new term 3 entries: %v", err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("Close after appending term 3 entries: %v", err)
	}

	secondReopened, err := openRaftStorage(conflictDir)
	if err != nil {
		t.Fatalf("second reopen conflictDir: %v", err)
	}
	defer secondReopened.Close()
	if secondReopened.BaseIndex() != 5 || secondReopened.BaseTerm() != 3 || secondReopened.LastIndex() != 7 {
		t.Fatalf("term 3 entries lost on second restart: base=(%d,%d) last=%d (want last=7)",
			secondReopened.BaseIndex(), secondReopened.BaseTerm(), secondReopened.LastIndex())
	}
	if secondReopened.HardState() != hs {
		t.Fatalf("hardState lost on second restart: got %+v want %+v", secondReopened.HardState(), hs)
	}
	e6, err := secondReopened.Entry(6)
	if err != nil || e6.Term != 3 || string(e6.Data) != "new-6" {
		t.Fatalf("entry 6 mismatch on second restart: entry=%+v err=%v", e6, err)
	}
	e7, err := secondReopened.Entry(7)
	if err != nil || e7.Term != 3 || string(e7.Data) != "new-7" {
		t.Fatalf("entry 7 mismatch on second restart: entry=%+v err=%v", e7, err)
	}

	// 场景 B：相同崩溃窗口下，若 raft.snap(5, term=2) 与 WAL 中索引 5 的任期一致，
	// 重启后应保留合法后缀 6..8。
	matchDir := t.TempDir()
	ms, err := openRaftStorage(matchDir)
	if err != nil {
		t.Fatalf("open matchDir: %v", err)
	}
	if err := ms.SaveHardState(hs); err != nil {
		t.Fatalf("SaveHardState matchDir: %v", err)
	}
	if err := ms.AppendEntries(entries); err != nil {
		t.Fatalf("AppendEntries matchDir: %v", err)
	}
	if err := ms.saveSnapshotAtomic(5, 2, []byte("snap-5-term-2")); err != nil {
		t.Fatalf("saveSnapshotAtomic matchDir: %v", err)
	}
	if err := ms.Close(); err != nil {
		t.Fatalf("Close matchDir: %v", err)
	}

	matchReopened, err := openRaftStorage(matchDir)
	if err != nil {
		t.Fatalf("reopen matchDir: %v", err)
	}
	defer matchReopened.Close()
	if matchReopened.BaseIndex() != 5 || matchReopened.BaseTerm() != 2 || matchReopened.LastIndex() != 8 {
		t.Fatalf("expected matching suffix 6..8 preserved: base=(%d,%d) last=%d",
			matchReopened.BaseIndex(), matchReopened.BaseTerm(), matchReopened.LastIndex())
	}
}

func TestRaftStorageSnapshotV2WithPeersAndLegacyV1Compat(t *testing.T) {
	// 1. 构造旧版 v1（0x52414653）快照文件，验证 LoadSnapshot / LoadSnapshotWithPeers 无缝向后兼容且 Peers 为 nil。
	v1Dir := t.TempDir()
	v1RaftDir := filepath.Join(v1Dir, raftSubDir)
	if err := os.MkdirAll(v1RaftDir, 0o755); err != nil {
		t.Fatalf("mkdir v1 raft dir: %v", err)
	}
	v1Payload := []byte(`{"k":"legacy-v1"}`)
	v1Raw := make([]byte, snapHeaderSize+len(v1Payload))
	binary.BigEndian.PutUint32(v1Raw[0:4], 0x52414653)
	binary.BigEndian.PutUint64(v1Raw[4:12], 7)
	binary.BigEndian.PutUint64(v1Raw[12:20], 3)
	binary.BigEndian.PutUint32(v1Raw[20:24], uint32(len(v1Payload)))
	binary.BigEndian.PutUint32(v1Raw[24:28], crc32.ChecksumIEEE(v1Payload))
	copy(v1Raw[snapHeaderSize:], v1Payload)
	if err := os.WriteFile(filepath.Join(v1RaftDir, snapFileName), v1Raw, 0o644); err != nil {
		t.Fatalf("write legacy v1 snapshot: %v", err)
	}

	v1Storage, err := openRaftStorage(v1Dir)
	if err != nil {
		t.Fatalf("openRaftStorage on legacy v1 snapshot: %v", err)
	}
	defer v1Storage.Close()
	idx, term, peers, data, err := v1Storage.LoadSnapshotWithPeers()
	if err != nil {
		t.Fatalf("LoadSnapshotWithPeers v1: %v", err)
	}
	if idx != 7 || term != 3 || peers != nil || !bytes.Equal(data, v1Payload) {
		t.Fatalf("unexpected v1 decode: idx=%d term=%d peers=%+v data=%q", idx, term, peers, data)
	}
	if idx2, term2, data2, err := v1Storage.LoadSnapshot(); err != nil || idx2 != 7 || term2 != 3 || !bytes.Equal(data2, v1Payload) {
		t.Fatalf("LoadSnapshot v1 mismatch: idx=%d term=%d data=%q err=%v", idx2, term2, data2, err)
	}

	// 2. 使用 v2 快照持久化已提交成员配置，验证重启恢复与 CompactWithPeers 正常裁剪旧 WAL。
	v2Dir := t.TempDir()
	s, err := openRaftStorage(v2Dir)
	if err != nil {
		t.Fatalf("openRaftStorage v2: %v", err)
	}
	if err := s.SaveHardState(HardState{CurrentTerm: 4, VotedFor: "n2"}); err != nil {
		t.Fatalf("SaveHardState: %v", err)
	}
	if err := s.AppendEntries([]apiv1.RaftLogEntry{
		{Index: 1, Term: 4, Type: EntryCommand, Data: []byte("c1")},
		{Index: 2, Term: 4, Type: EntryCommand, Data: []byte("c2")},
		{Index: 3, Term: 4, Type: EntryCommand, Data: []byte("c3")},
	}); err != nil {
		t.Fatalf("AppendEntries: %v", err)
	}
	wantPeers := []Peer{
		{ID: "n1", Address: "127.0.0.1:1001"},
		{ID: "n2", Address: "127.0.0.1:1002"},
		{ID: "n3", Address: "127.0.0.1:1003"},
	}
	v2Payload := []byte("v2-snapshot-state")
	if err := s.CompactWithPeers(2, 4, wantPeers, v2Payload); err != nil {
		t.Fatalf("CompactWithPeers: %v", err)
	}
	_ = s.Close()

	reopened, err := openRaftStorage(v2Dir)
	if err != nil {
		t.Fatalf("reopen v2 storage: %v", err)
	}
	defer reopened.Close()
	idx, term, peers, data, err = reopened.LoadSnapshotWithPeers()
	if err != nil {
		t.Fatalf("LoadSnapshotWithPeers v2: %v", err)
	}
	if idx != 2 || term != 4 || !bytes.Equal(data, v2Payload) || !reflect.DeepEqual(peers, wantPeers) {
		t.Fatalf("v2 snapshot mismatch: idx=%d term=%d peers=%+v data=%q", idx, term, peers, data)
	}
	if reopened.LastIndex() != 3 {
		t.Fatalf("expected WAL suffix entry 3 preserved, got lastIndex=%d", reopened.LastIndex())
	}

	// 校验磁盘文件头 Magic 为 snapMagicV2（0x52414632）。
	rawV2, err := os.ReadFile(filepath.Join(v2Dir, raftSubDir, snapFileName))
	if err != nil {
		t.Fatalf("read raw v2 snap: %v", err)
	}
	if gotMagic := binary.BigEndian.Uint32(rawV2[0:4]); gotMagic != 0x52414632 {
		t.Fatalf("expected v2 magic 0x52414632, got 0x%08x", gotMagic)
	}

	// 3. 篡改 v2 快照 CRC 后必须返回 ErrCorruptedWAL。
	rawV2[len(rawV2)-1] ^= 0xFF
	if err := os.WriteFile(filepath.Join(v2Dir, raftSubDir, snapFileName), rawV2, 0o644); err != nil {
		t.Fatalf("write corrupt v2 snap: %v", err)
	}
	if _, _, _, _, err := reopened.LoadSnapshotWithPeers(); !errors.Is(err, ErrCorruptedWAL) {
		t.Fatalf("expected ErrCorruptedWAL on corrupt v2 snap, got %v", err)
	}

	// 4. v2 快照落盘后在重写 WAL 前崩溃且存在任期冲突时，应丢弃冲突旧后缀并保留 v2 成员配置。
	crashDir := t.TempDir()
	cs, err := openRaftStorage(crashDir)
	if err != nil {
		t.Fatalf("open crashDir: %v", err)
	}
	if err := cs.AppendEntries([]apiv1.RaftLogEntry{
		{Index: 1, Term: 1, Type: EntryCommand, Data: []byte("old-1")},
		{Index: 2, Term: 1, Type: EntryCommand, Data: []byte("old-2")},
		{Index: 3, Term: 1, Type: EntryCommand, Data: []byte("old-3")},
	}); err != nil {
		t.Fatalf("AppendEntries crashDir: %v", err)
	}
	if err := cs.saveSnapshotWithPeersAtomic(2, 5, wantPeers, []byte("crash-v2")); err != nil {
		t.Fatalf("saveSnapshotWithPeersAtomic: %v", err)
	}
	_ = cs.Close()

	reopenedCrash, err := openRaftStorage(crashDir)
	if err != nil {
		t.Fatalf("reopen crashDir: %v", err)
	}
	defer reopenedCrash.Close()
	if reopenedCrash.BaseIndex() != 2 || reopenedCrash.BaseTerm() != 5 || reopenedCrash.LastIndex() != 2 {
		t.Fatalf("expected conflicting suffix dropped after v2 snapshot crash: base=(%d,%d) last=%d",
			reopenedCrash.BaseIndex(), reopenedCrash.BaseTerm(), reopenedCrash.LastIndex())
	}
	_, _, gotPeers, _, err := reopenedCrash.LoadSnapshotWithPeers()
	if err != nil || !reflect.DeepEqual(gotPeers, wantPeers) {
		t.Fatalf("expected v2 peers preserved after crash recovery: peers=%+v err=%v", gotPeers, err)
	}
}

func mustFileSize(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	return info.Size()
}
