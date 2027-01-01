package store

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"container-provisioner/internal/domain"
)

func makeTestNode(id string, cpu, mem, disk int64) domain.NodeRecord {
	return domain.NodeRecord{
		ID:             id,
		Address:        "127.0.0.1:9001",
		Connectivity:   domain.NodeReady,
		Draining:       false,
		Capacity:       domain.ResourceSpec{CPUMillis: cpu, MemoryMB: mem, DiskMB: disk},
		PortRangeStart: 20000,
		PortRangeEnd:   20100,
		Labels:         map[string]string{"zone": "a"},
		LeaseTTL:       10 * time.Second,
	}
}

func makeTestContainer(id string, cpu, mem, disk int64, ports ...domain.PortMapping) domain.ContainerRecord {
	return domain.ContainerRecord{
		ID:   id,
		Name: id,
		Spec: domain.ContainerSpec{
			Image:         "busybox:latest",
			Command:       []string{"sleep", "60"},
			Resources:     domain.ResourceSpec{CPUMillis: cpu, MemoryMB: mem, DiskMB: disk},
			Ports:         ports,
			RestartPolicy: domain.RestartOnFailure,
			MaxRestarts:   3,
		},
		DesiredState: domain.DesiredRunning,
		ActualState:  domain.ActualPending,
	}
}

func TestStoreWALRecoveryAndCompaction(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 5})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	node, err := st.UpsertNode(makeTestNode("node-1", 4000, 4096, 10240))
	if err != nil {
		t.Fatalf("UpsertNode failed: %v", err)
	}
	if node.Version != 1 {
		t.Fatalf("expected node version 1, got %d", node.Version)
	}

	c1, replayed, err := st.CreateContainer(
		makeTestContainer("c1", 1000, 512, 200, domain.PortMapping{ContainerPort: 80, HostPort: 8080}),
		"idem-c1",
		"hash-c1",
	)
	if err != nil || replayed {
		t.Fatalf("CreateContainer c1 failed: replayed=%v err=%v", replayed, err)
	}

	c1, err = st.AssignContainer(c1.ID, "node-1", c1.Version)
	if err != nil {
		t.Fatalf("AssignContainer c1 failed: %v", err)
	}
	if c1.PlacementEpoch != 1 || c1.ActualState != domain.ActualScheduled || c1.NodeID != "node-1" {
		t.Fatalf("unexpected assigned container: %+v", c1)
	}
	wantVersion := c1.Version
	wantEpoch := c1.PlacementEpoch

	if err := st.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// 第一次重启：尚未达到 CompactThreshold(5)，完全依赖 WAL 恢复。
	st2, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 5})
	if err != nil {
		t.Fatalf("reopen #1 failed: %v", err)
	}

	gotNode, err := st2.GetNode("node-1")
	if err != nil {
		t.Fatalf("GetNode after reopen #1 failed: %v", err)
	}
	wantAlloc := domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 512, DiskMB: 200}
	if gotNode.Allocated != wantAlloc {
		t.Fatalf("node allocated mismatch: got %+v want %+v", gotNode.Allocated, wantAlloc)
	}
	if gotNode.AllocatedPorts[8080] != "c1" {
		t.Fatalf("expected port 8080 owned by c1, got %+v", gotNode.AllocatedPorts)
	}

	gotC1, err := st2.GetContainer("c1")
	if err != nil {
		t.Fatalf("GetContainer after reopen #1 failed: %v", err)
	}
	if gotC1.Version != wantVersion || gotC1.PlacementEpoch != wantEpoch || gotC1.NodeID != "node-1" {
		t.Fatalf("container mismatch after reopen #1: %+v", gotC1)
	}

	// 继续写入触发超过 CompactThreshold(5) 的自动压缩。
	walPath := filepath.Join(dir, walFileName)
	beforeInfo, err := os.Stat(walPath)
	if err != nil {
		t.Fatalf("stat wal before compact failed: %v", err)
	}
	if beforeInfo.Size() == 0 {
		t.Fatalf("expected non-empty wal before compact")
	}

	c2, _, err := st2.CreateContainer(makeTestContainer("c2", 500, 256, 100), "idem-c2", "hash-c2")
	if err != nil {
		t.Fatalf("CreateContainer c2 failed: %v", err)
	}
	c2, err = st2.AssignContainer(c2.ID, "node-1", c2.Version)
	if err != nil {
		t.Fatalf("AssignContainer c2 failed: %v", err)
	}

	// 此时总 WAL 条数刚好达到 5（前 3 条 + c2 创建 + c2 分配），自动 Compact 后应被轮转缩小。
	afterInfo, err := os.Stat(walPath)
	if err != nil {
		t.Fatalf("stat wal after auto compact failed: %v", err)
	}
	if afterInfo.Size() >= beforeInfo.Size() {
		t.Fatalf("expected wal shrunk after auto compact: before=%d after=%d", beforeInfo.Size(), afterInfo.Size())
	}

	// 再写入一条记录并手动调用 Compact，确认快照与增量 WAL 协作正常。
	c2, err = st2.UpdateContainerState(c2.ID, c2.Version, func(c *domain.ContainerRecord) error {
		c.ActualState = domain.ActualRunning
		c.Pid = 12345
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateContainerState c2 failed: %v", err)
	}
	if err := st2.Compact(); err != nil {
		t.Fatalf("manual Compact failed: %v", err)
	}
	afterManual, err := os.Stat(walPath)
	if err != nil {
		t.Fatalf("stat wal after manual compact failed: %v", err)
	}
	if afterManual.Size() != 0 {
		t.Fatalf("expected empty wal after manual compact, got %d bytes", afterManual.Size())
	}
	if err := st2.Close(); err != nil {
		t.Fatalf("Close #2 failed: %v", err)
	}

	// 第二次重启：从原子快照恢复，核对全部字段完全一致。
	st3, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 5})
	if err != nil {
		t.Fatalf("reopen #2 failed: %v", err)
	}
	defer st3.Close()

	gotNode, err = st3.GetNode("node-1")
	if err != nil {
		t.Fatalf("GetNode after reopen #2 failed: %v", err)
	}
	wantAlloc2 := domain.ResourceSpec{CPUMillis: 1500, MemoryMB: 768, DiskMB: 300}
	if gotNode.Allocated != wantAlloc2 {
		t.Fatalf("node allocated mismatch after compact: got %+v want %+v", gotNode.Allocated, wantAlloc2)
	}
	gotC2, err := st3.GetContainer("c2")
	if err != nil {
		t.Fatalf("GetContainer c2 after reopen #2 failed: %v", err)
	}
	if gotC2.Version != c2.Version || gotC2.Pid != 12345 || gotC2.ActualState != domain.ActualRunning {
		t.Fatalf("container c2 mismatch after compact: %+v", gotC2)
	}
}

func TestStoreWALTailTruncationVsMiddleCorruption(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 100})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	if _, err := st.UpsertNode(makeTestNode("node-1", 4000, 4096, 10240)); err != nil {
		t.Fatalf("UpsertNode failed: %v", err)
	}
	if _, _, err := st.CreateContainer(makeTestContainer("c1", 500, 256, 50), "k1", "h1"); err != nil {
		t.Fatalf("CreateContainer c1 failed: %v", err)
	}
	if _, _, err := st.CreateContainer(makeTestContainer("c2", 500, 256, 50), "k2", "h2"); err != nil {
		t.Fatalf("CreateContainer c2 failed: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	walPath := filepath.Join(dir, walFileName)
	origInfo, err := os.Stat(walPath)
	if err != nil {
		t.Fatalf("stat wal failed: %v", err)
	}

	// 场景 1：末尾追加 7 字节截断垃圾数据，重启后应恢复全部 3 条并截断回合法偏移。
	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open wal append failed: %v", err)
	}
	if _, err := f.Write([]byte{0x52, 0x41, 0x49, 0x4C, 0x00, 0x00, 0x01}); err != nil {
		f.Close()
		t.Fatalf("append garbage failed: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close appended wal failed: %v", err)
	}

	st2, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 100})
	if err != nil {
		t.Fatalf("Open should tolerate tail partial frame, got: %v", err)
	}
	if len(st2.ListNodes()) != 1 || len(st2.ListContainers(ContainerFilter{})) != 2 {
		t.Fatalf("expected 1 node and 2 containers recovered")
	}
	if err := st2.Close(); err != nil {
		t.Fatalf("Close st2 failed: %v", err)
	}
	truncInfo, err := os.Stat(walPath)
	if err != nil {
		t.Fatalf("stat truncated wal failed: %v", err)
	}
	if truncInfo.Size() != origInfo.Size() {
		t.Fatalf("expected wal truncated back to %d, got %d", origInfo.Size(), truncInfo.Size())
	}

	// 场景 2：篡改末尾最后一条记录的 CRC32，重启后应安全截断该记录并保留前 2 条。
	rawLast, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("read wal failed: %v", err)
	}
	var lastOffset int
	for off := 0; off < len(rawLast); {
		lastOffset = off
		pLen := int(binary.BigEndian.Uint32(rawLast[off+4 : off+8]))
		off += walHeaderSize + pLen
	}
	corruptTailDir := t.TempDir()
	corruptTailBytes := append([]byte(nil), rawLast...)
	corruptTailBytes[lastOffset+8] ^= 0xFF // 翻转最后一条记录的 CRC 字节
	if err := os.WriteFile(filepath.Join(corruptTailDir, walFileName), corruptTailBytes, 0o644); err != nil {
		t.Fatalf("write corrupt tail wal failed: %v", err)
	}
	stTail, err := Open(StoreConfig{DataDir: corruptTailDir, CompactThreshold: 100})
	if err != nil {
		t.Fatalf("Open should truncate corrupted final record, got: %v", err)
	}
	if len(stTail.ListNodes()) != 1 || len(stTail.ListContainers(ContainerFilter{})) != 1 {
		t.Fatalf("expected 1 node and 1 container after truncating corrupted final record, got nodes=%d containers=%d",
			len(stTail.ListNodes()), len(stTail.ListContainers(ContainerFilter{})))
	}
	_ = stTail.Close()

	// 场景 3：篡改第 1 条（非末尾）记录的 CRC32，Open 必须返回包裹 ErrWALCorrupted 的错误。
	corruptCRCDir := t.TempDir()
	corruptCRC := append([]byte(nil), rawLast...)
	corruptCRC[8] ^= 0x01
	if err := os.WriteFile(filepath.Join(corruptCRCDir, walFileName), corruptCRC, 0o644); err != nil {
		t.Fatalf("write corrupt crc wal failed: %v", err)
	}
	if _, err := Open(StoreConfig{DataDir: corruptCRCDir, CompactThreshold: 100}); !errors.Is(err, ErrWALCorrupted) {
		t.Fatalf("expected ErrWALCorrupted on middle CRC corruption, got %v", err)
	}

	// 场景 4：篡改第 1 条（非末尾）记录的 payload 字节，Open 必须返回包裹 ErrWALCorrupted 的错误。
	corruptPayloadDir := t.TempDir()
	corruptPayload := append([]byte(nil), rawLast...)
	corruptPayload[walHeaderSize] ^= 0x20
	if err := os.WriteFile(filepath.Join(corruptPayloadDir, walFileName), corruptPayload, 0o644); err != nil {
		t.Fatalf("write corrupt payload wal failed: %v", err)
	}
	if _, err := Open(StoreConfig{DataDir: corruptPayloadDir, CompactThreshold: 100}); !errors.Is(err, ErrWALCorrupted) {
		t.Fatalf("expected ErrWALCorrupted on middle payload corruption, got %v", err)
	}
}

func TestStoreIdempotencyAndDeletedTombstone(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 100})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer st.Close()

	if _, err := st.UpsertNode(makeTestNode("node-1", 4000, 4096, 10240)); err != nil {
		t.Fatalf("UpsertNode failed: %v", err)
	}

	// 首次创建。
	c1, replayed, err := st.CreateContainer(makeTestContainer("c1", 500, 512, 300), "idem-key-1", "hash-a")
	if err != nil || replayed {
		t.Fatalf("first CreateContainer failed: replayed=%v err=%v", replayed, err)
	}

	// 同 Key + 同 specHash 应返回原记录且 replayed == true。
	c1Dup, replayed, err := st.CreateContainer(makeTestContainer("c1-ignored", 500, 512, 300), "idem-key-1", "hash-a")
	if err != nil || !replayed || c1Dup.ID != c1.ID {
		t.Fatalf("expected replay of c1, got id=%s replayed=%v err=%v", c1Dup.ID, replayed, err)
	}

	// 同 Key + 不同 specHash 应返回 ErrIdempotencyConflict。
	if _, _, err := st.CreateContainer(makeTestContainer("c1-conflict", 1000, 512, 300), "idem-key-1", "hash-b"); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict, got %v", err)
	}

	// 分配后执行彻底删除，验证残余资源释放与墓碑拦截。
	c1, err = st.AssignContainer(c1.ID, "node-1", c1.Version)
	if err != nil {
		t.Fatalf("AssignContainer failed: %v", err)
	}
	if err := st.FinalizeDeleteContainer(c1.ID, c1.Version); err != nil {
		t.Fatalf("FinalizeDeleteContainer failed: %v", err)
	}

	if _, err := st.GetContainer(c1.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after delete, got %v", err)
	}
	node, err := st.GetNode("node-1")
	if err != nil {
		t.Fatalf("GetNode failed: %v", err)
	}
	if node.Allocated != (domain.ResourceSpec{}) || len(node.AllocatedPorts) != 0 {
		t.Fatalf("expected zero allocated resources after finalize delete, got %+v ports=%+v", node.Allocated, node.AllocatedPorts)
	}

	if _, _, err := st.CreateContainer(makeTestContainer("c1-revive", 500, 512, 300), "idem-key-1", "hash-a"); !errors.Is(err, ErrIdempotencyDeleted) {
		t.Fatalf("expected ErrIdempotencyDeleted, got %v", err)
	}

	// 重启后墓碑仍需生效，防止重启期间延迟重试误复活容器。
	if err := st.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	st2, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 100})
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer st2.Close()
	if _, _, err := st2.CreateContainer(makeTestContainer("c1-revive2", 500, 512, 300), "idem-key-1", "hash-a"); !errors.Is(err, ErrIdempotencyDeleted) {
		t.Fatalf("expected ErrIdempotencyDeleted after reopen, got %v", err)
	}
}

func TestStoreVersionCASAndAtomicPortReserve(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 100})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer st.Close()

	if _, err := st.UpsertNode(makeTestNode("node-1", 4000, 4096, 10240)); err != nil {
		t.Fatalf("UpsertNode failed: %v", err)
	}

	c1, _, err := st.CreateContainer(
		makeTestContainer("c1", 1000, 512, 100, domain.PortMapping{ContainerPort: 80, HostPort: 8080}),
		"k1",
		"h1",
	)
	if err != nil {
		t.Fatalf("CreateContainer c1 failed: %v", err)
	}
	c2, _, err := st.CreateContainer(
		makeTestContainer("c2", 1000, 512, 100, domain.PortMapping{ContainerPort: 80, HostPort: 8080}),
		"k2",
		"h2",
	)
	if err != nil {
		t.Fatalf("CreateContainer c2 failed: %v", err)
	}

	// 并发 CAS：仅一个协程能够命中 version==c1.Version 并更新成功，另一个必报 ErrVersionConflict。
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, uErr := st.UpdateContainerState(c1.ID, c1.Version, func(c *domain.ContainerRecord) error {
				c.StatusMessage = "update-" + string(rune('a'+idx))
				return nil
			})
			errs <- uErr
		}(i)
	}
	wg.Wait()
	close(errs)
	var okCount, conflictCount int
	for e := range errs {
		if e == nil {
			okCount++
		} else if errors.Is(e, ErrVersionConflict) {
			conflictCount++
		} else {
			t.Fatalf("unexpected CAS error: %v", e)
		}
	}
	if okCount != 1 || conflictCount != 1 {
		t.Fatalf("expected 1 success and 1 ErrVersionConflict, got ok=%d conflict=%d", okCount, conflictCount)
	}

	// 刷新 c1 最新版本并分配静态端口 8080。
	c1, err = st.GetContainer(c1.ID)
	if err != nil {
		t.Fatalf("GetContainer c1 failed: %v", err)
	}
	c1, err = st.AssignContainer(c1.ID, "node-1", c1.Version)
	if err != nil {
		t.Fatalf("AssignContainer c1 failed: %v", err)
	}

	// 第二个容器请求同一静态 HostPort=8080，必须返回 ErrPortConflict 且不扣减资源。
	if _, err := st.AssignContainer(c2.ID, "node-1", c2.Version); !errors.Is(err, ErrPortConflict) {
		t.Fatalf("expected ErrPortConflict for c2, got %v", err)
	}
	node, err := st.GetNode("node-1")
	if err != nil {
		t.Fatalf("GetNode failed: %v", err)
	}
	wantAlloc := domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 512, DiskMB: 100}
	if node.Allocated != wantAlloc {
		t.Fatalf("expected only c1 resources reserved, got %+v", node.Allocated)
	}
	if node.AllocatedPorts[8080] != "c1" || len(node.AllocatedPorts) != 1 {
		t.Fatalf("unexpected AllocatedPorts: %+v", node.AllocatedPorts)
	}

	// 过期版本调用 UpdateContainerState 必报 ErrVersionConflict。
	if _, err := st.UpdateContainerState(c1.ID, c1.Version-1, func(c *domain.ContainerRecord) error {
		c.StatusMessage = "stale"
		return nil
	}); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("expected ErrVersionConflict for stale version, got %v", err)
	}
}

func TestStoreResourceAccountingStopSameNodeReassignAndDynamicPorts(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 100})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer st.Close()

	// 节点总 DiskMB 为 500：若原地唤醒时错误双扣 DiskMB(300+300>500)，会误报 ErrInsufficientResource。
	if _, err := st.UpsertNode(makeTestNode("node-1", 2000, 2048, 500)); err != nil {
		t.Fatalf("UpsertNode failed: %v", err)
	}
	c1, _, err := st.CreateContainer(
		makeTestContainer("c1", 1000, 512, 300, domain.PortMapping{ContainerPort: 80, HostPort: 0}),
		"k1",
		"h1",
	)
	if err != nil {
		t.Fatalf("CreateContainer c1 failed: %v", err)
	}
	c2, _, err := st.CreateContainer(
		makeTestContainer("c2", 1000, 512, 100, domain.PortMapping{ContainerPort: 80, HostPort: 0}),
		"k2",
		"h2",
	)
	if err != nil {
		t.Fatalf("CreateContainer c2 failed: %v", err)
	}

	c1, err = st.AssignContainer(c1.ID, "node-1", c1.Version)
	if err != nil {
		t.Fatalf("AssignContainer c1 failed: %v", err)
	}
	c2, err = st.AssignContainer(c2.ID, "node-1", c2.Version)
	if err != nil {
		t.Fatalf("AssignContainer c2 failed: %v", err)
	}

	// Agent 为 c1 上报动态端口 20001。
	c1, err = st.UpdateContainerState(c1.ID, c1.Version, func(c *domain.ContainerRecord) error {
		c.ActualState = domain.ActualRunning
		c.AssignedPorts = []domain.PortMapping{{ContainerPort: 80, HostPort: 20001, Protocol: "tcp"}}
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateContainerState c1 running failed: %v", err)
	}

	// c2 试图占领同一动态端口 20001，应原子拒绝并保持 node.AllocatedPorts 归属 c1。
	if _, err := st.UpdateContainerState(c2.ID, c2.Version, func(c *domain.ContainerRecord) error {
		c.ActualState = domain.ActualRunning
		c.AssignedPorts = []domain.PortMapping{{ContainerPort: 80, HostPort: 20001, Protocol: "tcp"}}
		return nil
	}); !errors.Is(err, ErrPortConflict) {
		t.Fatalf("expected ErrPortConflict on dynamic port collision, got %v", err)
	}

	// c1 停止后释放 CPU/Mem/动态端口，但保留 DiskMB=300。
	c1, err = st.UpdateContainerState(c1.ID, c1.Version, func(c *domain.ContainerRecord) error {
		c.DesiredState = domain.DesiredStopped
		c.ActualState = domain.ActualStopped
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateContainerState c1 stopped failed: %v", err)
	}
	node, err := st.GetNode("node-1")
	if err != nil {
		t.Fatalf("GetNode failed: %v", err)
	}
	wantAfterStop := domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 512, DiskMB: 400}
	if node.Allocated != wantAfterStop {
		t.Fatalf("expected disk retained and compute released, got %+v want %+v", node.Allocated, wantAfterStop)
	}
	if len(node.AllocatedPorts) != 0 {
		t.Fatalf("expected dynamic port released on stop, got %+v", node.AllocatedPorts)
	}

	// 在同一节点原地重新 AssignContainer(c1)：绝不能双扣 DiskMB=300。
	c1, err = st.AssignContainer(c1.ID, "node-1", c1.Version)
	if err != nil {
		t.Fatalf("same-node reassign c1 failed (disk double-charged?): %v", err)
	}
	node, err = st.GetNode("node-1")
	if err != nil {
		t.Fatalf("GetNode after reassign failed: %v", err)
	}
	wantAfterReassign := domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 1024, DiskMB: 400}
	if node.Allocated != wantAfterReassign {
		t.Fatalf("unexpected allocated after same-node reassign: got %+v want %+v", node.Allocated, wantAfterReassign)
	}

	// 节点故障迁移：转为 Pending 时应释放全部资源（含 DiskMB）。
	c1, err = st.UpdateContainerState(c1.ID, c1.Version, func(c *domain.ContainerRecord) error {
		c.ActualState = domain.ActualPending
		return nil
	})
	if err != nil {
		t.Fatalf("transition c1 to Pending failed: %v", err)
	}
	if c1.NodeID != "" {
		t.Fatalf("expected NodeID cleared when moved to Pending, got %q", c1.NodeID)
	}
	node, err = st.GetNode("node-1")
	if err != nil {
		t.Fatalf("GetNode after pending failed: %v", err)
	}
	wantOnlyC2 := domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 512, DiskMB: 100}
	if node.Allocated != wantOnlyC2 {
		t.Fatalf("expected only c2 remaining after c1 moved to Pending, got %+v want %+v", node.Allocated, wantOnlyC2)
	}
}

func TestStoreSnapshotIdempotentReplayAfterCrashBetweenRenameAndTruncate(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 100})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	if _, err := st.UpsertNode(makeTestNode("node-1", 4000, 4096, 10240)); err != nil {
		t.Fatalf("UpsertNode failed: %v", err)
	}
	c1, _, err := st.CreateContainer(makeTestContainer("c1", 500, 256, 100), "k1", "h1")
	if err != nil {
		t.Fatalf("CreateContainer failed: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// 备份包含 seq=1..2 的旧 WAL，模拟 Compact 已完成 state.snap 原子重命名但尚未清空 WAL 即崩溃。
	walPath := filepath.Join(dir, walFileName)
	oldWAL, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("read old wal failed: %v", err)
	}
	snap := StateSnapshot{
		LastSeq: 2,
		Nodes:   map[string]domain.NodeRecord{"node-1": makeTestNode("node-1", 4000, 4096, 10240)},
		Containers: map[string]domain.ContainerRecord{
			"c1": func() domain.ContainerRecord {
				c := c1
				c.StatusMessage = "from-snapshot"
				return c
			}(),
		},
		Idempotency: map[string]domain.IdempotencyRecord{
			"k1": {Key: "k1", SpecHash: "h1", ContainerID: "c1"},
		},
	}
	rawSnap, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("marshal snap failed: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, snapFileName), rawSnap, 0o644); err != nil {
		t.Fatalf("write snap failed: %v", err)
	}
	if err := os.WriteFile(walPath, oldWAL, 0o644); err != nil {
		t.Fatalf("restore old wal failed: %v", err)
	}

	st2, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 100})
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer st2.Close()

	got, err := st2.GetContainer("c1")
	if err != nil {
		t.Fatalf("GetContainer failed: %v", err)
	}
	if got.StatusMessage != "from-snapshot" {
		t.Fatalf("stale WAL record <= snap.LastSeq overwrote snapshot state: %+v", got)
	}
}
