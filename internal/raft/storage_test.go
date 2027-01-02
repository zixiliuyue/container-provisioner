package raft

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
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

func mustFileSize(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	return info.Size()
}
