package store

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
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

// faultyWALFile 包裹真实 *os.File，用于确定性注入 WriteAt/Seek/Truncate/Sync 故障以验证 WAL 偏移一致与熔断。
type faultyWALFile struct {
	*os.File
	writeAtFn  func(base *os.File, p []byte, off int64) (int, error)
	seekFn     func(base *os.File, offset int64, whence int) (int64, error)
	truncateFn func(base *os.File, size int64) error
	syncFn     func(base *os.File) error
}

func (f *faultyWALFile) WriteAt(p []byte, off int64) (int, error) {
	if f.writeAtFn != nil {
		return f.writeAtFn(f.File, p, off)
	}
	return f.File.WriteAt(p, off)
}

func (f *faultyWALFile) Seek(offset int64, whence int) (int64, error) {
	if f.seekFn != nil {
		return f.seekFn(f.File, offset, whence)
	}
	return f.File.Seek(offset, whence)
}

func (f *faultyWALFile) Truncate(size int64) error {
	if f.truncateFn != nil {
		return f.truncateFn(f.File, size)
	}
	return f.File.Truncate(size)
}

func (f *faultyWALFile) Sync() error {
	if f.syncFn != nil {
		return f.syncFn(f.File)
	}
	return f.File.Sync()
}

func TestWALWriteAtRollbackResetPartialFailureAndBrokenGuard(t *testing.T) {
	makeSampleRec := func(seq uint64) walRecord {
		c := makeTestContainer("c1", 100, 128, 10)
		return walRecord{Seq: seq, Type: walOpCreateContainer, Container: &c}
	}

	// 场景 1：底层 fd 隐式偏移被拨偏时，WriteAt 仍按 w.offset 连续落盘，不产生 \x00 空洞。
	t.Run("WriteAt ignores drifted fd offset", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), walFileName)
		w, err := openWAL(path)
		if err != nil {
			t.Fatalf("openWAL failed: %v", err)
		}
		defer w.close()
		if err := w.append(makeSampleRec(1)); err != nil {
			t.Fatalf("append #1 failed: %v", err)
		}
		if _, err := w.file.Seek(w.offset+512, io.SeekStart); err != nil {
			t.Fatalf("drift seek failed: %v", err)
		}
		if err := w.append(makeSampleRec(2)); err != nil {
			t.Fatalf("append #2 failed: %v", err)
		}
		recs, err := w.replay()
		if err != nil || len(recs) != 2 {
			t.Fatalf("expected 2 valid records without hole, got len=%d err=%v", len(recs), err)
		}
	})

	// 场景 2：append 写失败但 rollbackTo 成功时，WAL 保持可写，后续写入可正常恢复。
	t.Run("rollback succeeds keeps wal usable", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), walFileName)
		raw, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
		if err != nil {
			t.Fatalf("open file failed: %v", err)
		}
		failNext := false
		w := &walLog{
			path: path,
			file: &faultyWALFile{
				File: raw,
				writeAtFn: func(base *os.File, p []byte, off int64) (int, error) {
					if failNext {
						failNext = false
						// 模拟半帧写入后返回错误，验证 rollbackTo 会截断并 Sync 恢复。
						_, _ = base.WriteAt(p[:5], off)
						return 5, errors.New("injected partial write error")
					}
					return base.WriteAt(p, off)
				},
			},
		}
		defer w.close()

		if err := w.append(makeSampleRec(1)); err != nil {
			t.Fatalf("append #1 failed: %v", err)
		}
		failNext = true
		if err := w.append(makeSampleRec(2)); err == nil {
			t.Fatalf("expected append #2 write error")
		}
		if w.broken {
			t.Fatalf("expected wal NOT broken when rollback succeeded")
		}
		if err := w.append(makeSampleRec(3)); err != nil {
			t.Fatalf("append #3 after clean rollback failed: %v", err)
		}
		recs, err := w.replay()
		if err != nil || len(recs) != 2 || recs[0].Seq != 1 || recs[1].Seq != 3 {
			t.Fatalf("expected seq [1,3] recovered, got recs=%+v err=%v", recs, err)
		}
	})

	// 场景 3：append 写失败且 rollbackTo 的 Truncate 也失败时，WAL 必须置为 broken 拒绝继续追加。
	t.Run("rollback failure marks wal broken", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), walFileName)
		raw, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
		if err != nil {
			t.Fatalf("open file failed: %v", err)
		}
		writeErr := errors.New("injected write error")
		truncErr := errors.New("injected truncate error")
		w := &walLog{
			path: path,
			file: &faultyWALFile{
				File: raw,
				writeAtFn: func(_ *os.File, _ []byte, _ int64) (int, error) {
					return 0, writeErr
				},
				truncateFn: func(_ *os.File, _ int64) error {
					return truncErr
				},
			},
		}
		defer w.close()

		err = w.append(makeSampleRec(1))
		if !errors.Is(err, writeErr) || !errors.Is(err, truncErr) {
			t.Fatalf("expected wrapped write & truncate error, got %v", err)
		}
		if !w.broken {
			t.Fatalf("expected wal marked broken after rollback failure")
		}
		if err := w.append(makeSampleRec(2)); !errors.Is(err, truncErr) {
			t.Fatalf("expected subsequent append refused with brokenErr, got %v", err)
		}
		if err := w.reset(); !errors.Is(err, truncErr) {
			t.Fatalf("expected reset refused on broken wal, got %v", err)
		}
	})

	// 场景 4：reset() 中 Truncate(0) 成功但 Seek 或 Sync 失败时，w.offset 必须立即归零且标记 broken 拒绝写入。
	for _, tc := range []struct {
		name     string
		failSeek bool
		failSync bool
	}{
		{name: "reset fails on seek", failSeek: true},
		{name: "reset fails on sync", failSync: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), walFileName)
			raw, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
			if err != nil {
				t.Fatalf("open file failed: %v", err)
			}
			injectErr := errors.New("injected reset failure")
			failReset := false
			w := &walLog{
				path: path,
				file: &faultyWALFile{
					File: raw,
					seekFn: func(base *os.File, off int64, whence int) (int64, error) {
						if failReset && tc.failSeek {
							return 0, injectErr
						}
						return base.Seek(off, whence)
					},
					syncFn: func(base *os.File) error {
						if failReset && tc.failSync {
							return injectErr
						}
						return base.Sync()
					},
				},
			}
			defer w.close()

			if err := w.append(makeSampleRec(1)); err != nil {
				t.Fatalf("append #1 failed: %v", err)
			}
			if w.offset == 0 {
				t.Fatalf("expected non-zero offset before reset")
			}

			failReset = true
			if err := w.reset(); !errors.Is(err, injectErr) {
				t.Fatalf("expected reset error %v, got %v", injectErr, err)
			}
			if w.offset != 0 {
				t.Fatalf("expected offset synced to 0 immediately after Truncate(0), got %d", w.offset)
			}
			if !w.broken {
				t.Fatalf("expected wal marked broken after partial reset failure")
			}
			if err := w.append(makeSampleRec(2)); !errors.Is(err, injectErr) {
				t.Fatalf("expected subsequent append rejected on broken wal, got %v", err)
			}
		})
	}
}

func TestStoreAutoCompactFailureReturnsErrCompactFailedAfterCommit(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 2})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	if _, err := st.UpsertNode(makeTestNode("node-1", 4000, 4096, 10240)); err != nil {
		t.Fatalf("UpsertNode failed: %v", err)
	}

	// 注入故障：允许第 2 条记录 WAL append 正常落盘与 Sync，但让随后的 reset() Truncate(0) 失败。
	rawFile, ok := st.wal.file.(*os.File)
	if !ok {
		t.Fatalf("expected *os.File backing wal")
	}
	truncErr := errors.New("injected wal reset truncate failure")
	st.wal.file = &faultyWALFile{
		File: rawFile,
		truncateFn: func(_ *os.File, size int64) error {
			if size == 0 {
				return truncErr
			}
			return rawFile.Truncate(size)
		},
	}

	created, replayed, err := st.CreateContainer(makeTestContainer("c1", 500, 256, 100), "k1", "h1")
	if !errors.Is(err, ErrCompactFailed) {
		t.Fatalf("expected ErrCompactFailed, got %v", err)
	}
	if !errors.Is(err, truncErr) {
		t.Fatalf("expected underlying reset error wrapped, got %v", err)
	}
	if replayed || created.ID != "c1" {
		t.Fatalf("expected committed container returned alongside ErrCompactFailed, got %+v replayed=%v", created, replayed)
	}

	// 事务已提交内存，不应被误视为未提交。
	got, err := st.GetContainer("c1")
	if err != nil || got.ID != "c1" {
		t.Fatalf("expected c1 present in memory after ErrCompactFailed, got %+v err=%v", got, err)
	}

	// 由于 reset() 失败，WAL 已进入 broken 状态，后续写必须显式拒绝直到重启。
	if _, _, err := st.CreateContainer(makeTestContainer("c2", 500, 256, 100), "k2", "h2"); err == nil {
		t.Fatalf("expected write rejected while wal is broken")
	}

	if err := st.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// 重启后可从已原子落盘的 state.snap 无损恢复 node-1 与 c1（且跳过 seq <= LastSeq 的旧 WAL）。
	st2, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 100})
	if err != nil {
		t.Fatalf("reopen after ErrCompactFailed failed: %v", err)
	}
	defer st2.Close()
	if _, err := st2.GetContainer("c1"); err != nil {
		t.Fatalf("expected c1 recovered after reopen, got %v", err)
	}
	if _, err := st2.GetNode("node-1"); err != nil {
		t.Fatalf("expected node-1 recovered after reopen, got %v", err)
	}
}

func TestStoreCreateContainerRejectsPreassignedNodeAndInvalidState(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 100})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer st.Close()

	if _, err := st.UpsertNode(makeTestNode("node-1", 4000, 4096, 10240)); err != nil {
		t.Fatalf("UpsertNode failed: %v", err)
	}

	withNode := makeTestContainer("c-node", 500, 256, 100)
	withNode.NodeID = "node-1"
	if _, _, err := st.CreateContainer(withNode, "k-node", "h-node"); err == nil {
		t.Fatalf("expected error when CreateContainer receives pre-filled NodeID")
	}
	if _, err := st.GetContainer("c-node"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("rejected container must not be persisted, got %v", err)
	}

	for _, badState := range []domain.ActualState{
		domain.ActualScheduled,
		domain.ActualStarting,
		domain.ActualRunning,
		domain.ActualStopping,
		domain.ActualStopped,
		domain.ActualFailed,
	} {
		rec := makeTestContainer("c-bad-"+string(badState), 500, 256, 100)
		rec.ActualState = badState
		if _, _, err := st.CreateContainer(rec, "", ""); err == nil {
			t.Fatalf("expected error for initial actual_state=%s", badState)
		}
		if _, err := st.GetContainer(rec.ID); !errors.Is(err, ErrNotFound) {
			t.Fatalf("rejected container %s must not be persisted, got %v", rec.ID, err)
		}
	}

	// 空 ActualState 或 ActualPending 且 NodeID 为空应正常创建并规范化为 ActualPending。
	emptyState := makeTestContainer("c-empty-state", 500, 256, 100)
	emptyState.ActualState = ""
	got, _, err := st.CreateContainer(emptyState, "k-ok", "h-ok")
	if err != nil {
		t.Fatalf("expected empty ActualState allowed, got %v", err)
	}
	if got.ActualState != domain.ActualPending || got.NodeID != "" {
		t.Fatalf("expected normalized Pending with empty NodeID, got %+v", got)
	}
}

func TestStoreRollbackUnscheduledContainer(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 100})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	if _, err := st.UpsertNode(makeTestNode("node-1", 4000, 4096, 10240)); err != nil {
		t.Fatalf("UpsertNode failed: %v", err)
	}

	// 不存在的容器返回 reclaimed=false 且无错误。
	if reclaimed, err := st.RollbackUnscheduledContainer("missing", 1); err != nil || reclaimed {
		t.Fatalf("expected missing rollback to return (false, nil), got (%v, %v)", reclaimed, err)
	}

	// 版本不匹配时不删除容器也不删除幂等键。
	c1, _, err := st.CreateContainer(makeTestContainer("c-rb-1", 500, 256, 100), "k-rb-1", "h-1")
	if err != nil {
		t.Fatalf("CreateContainer c1 failed: %v", err)
	}
	if reclaimed, err := st.RollbackUnscheduledContainer(c1.ID, c1.Version+1); err != nil || reclaimed {
		t.Fatalf("expected version mismatch to return (false, nil), got (%v, %v)", reclaimed, err)
	}
	if _, err := st.GetContainer(c1.ID); err != nil {
		t.Fatalf("c1 must remain after version mismatch, got %v", err)
	}

	// 正常回滚 Pending && NodeID=="" 容器：物理删除容器和幂等键（不写墓碑）。
	reclaimed, err := st.RollbackUnscheduledContainer(c1.ID, c1.Version)
	if err != nil || !reclaimed {
		t.Fatalf("expected rollback (true, nil), got (%v, %v)", reclaimed, err)
	}
	if _, err := st.GetContainer(c1.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected c1 removed after rollback, got %v", err)
	}

	// 已被并发调度绑定的容器，即使版本匹配也不允许回滚删除。
	c2, _, err := st.CreateContainer(makeTestContainer("c-rb-2", 500, 256, 100), "k-rb-2", "h-2")
	if err != nil {
		t.Fatalf("CreateContainer c2 failed: %v", err)
	}
	c2, err = st.AssignContainer(c2.ID, "node-1", c2.Version)
	if err != nil {
		t.Fatalf("AssignContainer c2 failed: %v", err)
	}
	if reclaimed, err := st.RollbackUnscheduledContainer(c2.ID, c2.Version); err != nil || reclaimed {
		t.Fatalf("expected scheduled container rollback to return (false, nil), got (%v, %v)", reclaimed, err)
	}
	if _, err := st.GetContainer(c2.ID); err != nil {
		t.Fatalf("scheduled container c2 must not be deleted, got %v", err)
	}

	// 关闭重开后验证 WAL 回放一致性：c1 及其幂等键 k-rb-1 均已移除，允许同键重新创建。
	if err := st.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	st2, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 100})
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer st2.Close()

	if _, err := st2.GetContainer(c1.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected c1 absent after reopen, got %v", err)
	}
	recreated, replayed, err := st2.CreateContainer(makeTestContainer("c-rb-1-retry", 500, 256, 100), "k-rb-1", "h-1-new")
	if err != nil || replayed || recreated.ID != "c-rb-1-retry" {
		t.Fatalf("expected k-rb-1 reusable without tombstone after rollback, got rec=%+v replayed=%v err=%v", recreated, replayed, err)
	}
	if _, err := st2.GetContainer(c2.ID); err != nil {
		t.Fatalf("expected c2 preserved after reopen, got %v", err)
	}
}

func TestStoreEventsBoundedEvictionReplayAndPagination(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 100, MaxEvents: 5})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	// 追加 8 条混合 ResourceID / Reason / NodeID 的事件，验证单调 Seq 与 MaxEvents=5 头部淘汰。
	specs := []domain.EventRecord{
		{Type: domain.EventNormal, Reason: "Created", ResourceKind: "Container", ResourceID: "c1", NodeID: "", Message: "m1"},
		{Type: domain.EventNormal, Reason: "Scheduled", ResourceKind: "Container", ResourceID: "c1", NodeID: "n1", Message: "m2"},
		{Type: domain.EventNormal, Reason: "Started", ResourceKind: "Container", ResourceID: "c1", NodeID: "n1", Message: "m3"},
		{Type: domain.EventWarning, Reason: "ReadinessFailed", ResourceKind: "Container", ResourceID: "c1", NodeID: "n1", Message: "m4"},
		{Type: domain.EventNormal, Reason: "Created", ResourceKind: "Container", ResourceID: "c2", NodeID: "", Message: "m5"},
		{Type: domain.EventNormal, Reason: "Scheduled", ResourceKind: "Container", ResourceID: "c2", NodeID: "n2", Message: "m6"},
		{Type: domain.EventWarning, Reason: "LivenessFailed", ResourceKind: "Container", ResourceID: "c1", NodeID: "n1", Message: "m7"},
		{Type: domain.EventWarning, Reason: "Restarting", ResourceKind: "Container", ResourceID: "c1", NodeID: "n1", Message: "m8"},
	}
	for i, ev := range specs {
		got, err := st.AppendEvent(ev)
		if err != nil {
			t.Fatalf("AppendEvent #%d failed: %v", i+1, err)
		}
		wantSeq := uint64(i + 1)
		if got.Seq != wantSeq {
			t.Fatalf("event #%d seq mismatch: got %d want %d", i+1, got.Seq, wantSeq)
		}
		if got.ID == "" || got.Timestamp.IsZero() {
			t.Fatalf("event #%d expected generated ID and Timestamp, got %+v", i+1, got)
		}
	}

	assertSeqs := func(name string, events []domain.EventRecord, want []uint64) {
		t.Helper()
		if len(events) != len(want) {
			t.Fatalf("%s length mismatch: got %d (%+v) want %d (%v)", name, len(events), events, len(want), want)
		}
		for i, w := range want {
			if events[i].Seq != w {
				t.Fatalf("%s[%d].Seq = %d, want %d", name, i, events[i].Seq, w)
			}
		}
	}

	// SinceSeq == 0 时默认返回最新 5 条并按 Seq 升序排列。
	assertSeqs("default tail", st.ListEvents(EventFilter{}), []uint64{4, 5, 6, 7, 8})
	// SinceSeq == 0 且 Limit=3 时返回最新 3 条（Seq 6..8 升序）。
	assertSeqs("tail limit 3", st.ListEvents(EventFilter{Limit: 3}), []uint64{6, 7, 8})
	// SinceSeq > 0 时返回游标之后最早的 Limit=2 条（Seq 5..6 升序）。
	assertSeqs("cursor since 4 limit 2", st.ListEvents(EventFilter{SinceSeq: 4, Limit: 2}), []uint64{5, 6})
	// 维度过滤条件需同时生效。
	assertSeqs("filter resource c1", st.ListEvents(EventFilter{ResourceKind: "Container", ResourceID: "c1", NodeID: "n1"}), []uint64{4, 7, 8})
	assertSeqs("filter reason", st.ListEvents(EventFilter{Reason: "Scheduled"}), []uint64{6})

	// 修改返回切片元素不得污染 Store 内部账本。
	snapshotCopy := st.ListEvents(EventFilter{Limit: 1})
	snapshotCopy[0].Message = "mutated"
	if after := st.ListEvents(EventFilter{Limit: 1}); after[0].Message != "m8" {
		t.Fatalf("expected internal event slice isolated from caller mutation, got %q", after[0].Message)
	}

	// 未压缩直接重启：依赖 WAL 回放恢复 Seq 4..8 与 eventSeq=8。
	if err := st.Close(); err != nil {
		t.Fatalf("Close before WAL replay failed: %v", err)
	}
	st2, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 100, MaxEvents: 5})
	if err != nil {
		t.Fatalf("Open #2 (WAL replay) failed: %v", err)
	}
	assertSeqs("after WAL replay", st2.ListEvents(EventFilter{}), []uint64{4, 5, 6, 7, 8})

	// 追加第 9 条事件：应获得 Seq=9 并淘汰 Seq=4，仅保留 Seq 5..9。
	ev9, err := st2.AppendEvent(domain.EventRecord{
		Type:         domain.EventNormal,
		Reason:       "Started",
		ResourceKind: "Container",
		ResourceID:   "c1",
		NodeID:       "n1",
		Message:      "m9",
	})
	if err != nil {
		t.Fatalf("AppendEvent #9 failed: %v", err)
	}
	if ev9.Seq != 9 {
		t.Fatalf("expected seq=9 after WAL replay, got %d", ev9.Seq)
	}
	assertSeqs("after append #9", st2.ListEvents(EventFilter{}), []uint64{5, 6, 7, 8, 9})

	// 压缩快照后再次重启：应精准保留 Seq 5..9 与 eventSeq=9。
	if err := st2.Compact(); err != nil {
		t.Fatalf("Compact failed: %v", err)
	}
	if err := st2.Close(); err != nil {
		t.Fatalf("Close #2 failed: %v", err)
	}
	st3, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 100, MaxEvents: 5})
	if err != nil {
		t.Fatalf("Open #3 (snapshot replay) failed: %v", err)
	}
	assertSeqs("after snapshot reopen", st3.ListEvents(EventFilter{}), []uint64{5, 6, 7, 8, 9})

	// 验证订阅实时投递、慢消费者满缓冲非阻塞丢弃、幂等退订与 Close() 并发安全关闭。
	fastCh, fastUnsub := st3.SubscribeEvents(4)
	slowCh, slowUnsub := st3.SubscribeEvents(4)

	// 追加 1 条验证实时到达（Seq=10）。
	ev10, err := st3.AppendEvent(domain.EventRecord{
		Type:         domain.EventNormal,
		Reason:       "ReadinessPassed",
		ResourceKind: "Container",
		ResourceID:   "c1",
		NodeID:       "n1",
		Message:      "m10",
	})
	if err != nil {
		t.Fatalf("AppendEvent #10 failed: %v", err)
	}
	if ev10.Seq != 10 {
		t.Fatalf("expected seq=10 after snapshot reopen, got %d", ev10.Seq)
	}
	select {
	case got := <-fastCh:
		if got.Seq != 10 || got.Reason != "ReadinessPassed" {
			t.Fatalf("unexpected live event on fastCh: %+v", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for live event #10 on fastCh")
	}

	// 不读取 slowCh，连续写入 6 条（超过 bufSize=4），验证慢消费者丢弃且 AppendEvent 绝不阻塞。
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 1; i <= 6; i++ {
			if _, err := st3.AppendEvent(domain.EventRecord{
				Type:         domain.EventNormal,
				Reason:       "Burst",
				ResourceKind: "Cluster",
				ResourceID:   "cluster",
				Message:      "burst",
			}); err != nil {
				t.Errorf("burst AppendEvent #%d failed: %v", i, err)
				return
			}
		}
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("AppendEvent blocked by slow subscriber channel")
	}

	// 退订 fastCh 后应可排空已缓冲的 4 条事件并立即可观测到 channel 关闭，且重复调用必须幂等。
	fastUnsub()
	fastUnsub()
	fastClosed := make(chan int, 1)
	go func() {
		count := 0
		for range fastCh {
			count++
		}
		fastClosed <- count
	}()
	select {
	case count := <-fastClosed:
		if count != 4 {
			t.Fatalf("expected fastCh buffered 4 burst events before close, got %d", count)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("expected fastCh closed after unsubscribe")
	}

	// 并发执行 slowUnsub() 与 st3.Close()，验证无 double-close panic 与竞态。
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		slowUnsub()
		slowUnsub()
	}()
	go func() {
		defer wg.Done()
		if err := st3.Close(); err != nil {
			t.Errorf("Close #3 failed: %v", err)
		}
	}()
	wg.Wait()

	// 读尽 slowCh 缓冲后必须观测到通道正常关闭，且最多只收到 4 条（缓冲容量上限）。
	drained := 0
	for range slowCh {
		drained++
	}
	if drained != 4 {
		t.Fatalf("expected slowCh buffered exactly 4 events before drop, got %d", drained)
	}

	// 对已关闭的 Store 订阅应立即返回已关闭通道且 unsub 幂等安全。
	closedCh, closedUnsub := st3.SubscribeEvents(2)
	if _, ok := <-closedCh; ok {
		t.Fatalf("expected SubscribeEvents on closed store to return closed channel")
	}
	closedUnsub()
}

func TestStoreAppendEventDefaultsAndCompactFailureBroadcastsAfterCommit(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 2})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	if st.cfg.MaxEvents != defaultMaxEvents {
		t.Fatalf("expected default MaxEvents=%d, got %d", defaultMaxEvents, st.cfg.MaxEvents)
	}

	if _, err := st.AppendEvent(domain.EventRecord{
		Type:         domain.EventNormal,
		Reason:       "NodeRegistered",
		ResourceKind: "Node",
		ResourceID:   "n1",
		NodeID:       "n1",
		Message:      "registered",
	}); err != nil {
		t.Fatalf("first AppendEvent failed: %v", err)
	}

	subCh, unsub := st.SubscribeEvents(2)
	defer unsub()

	// 注入 reset Truncate(0) 失败，使第 2 条事件 WAL append + 内存写入 + 订阅广播成功后自动压缩报错。
	rawFile, ok := st.wal.file.(*os.File)
	if !ok {
		t.Fatalf("expected *os.File backing wal")
	}
	truncErr := errors.New("injected wal reset truncate failure")
	st.wal.file = &faultyWALFile{
		File: rawFile,
		truncateFn: func(_ *os.File, size int64) error {
			if size == 0 {
				return truncErr
			}
			return rawFile.Truncate(size)
		},
	}

	got, err := st.AppendEvent(domain.EventRecord{
		Reason:       "NodeDrained",
		ResourceKind: "Node",
		ResourceID:   "n1",
		NodeID:       "n1",
		Message:      "drained",
	})
	if !errors.Is(err, ErrCompactFailed) {
		t.Fatalf("expected ErrCompactFailed, got %v", err)
	}
	if !errors.Is(err, truncErr) {
		t.Fatalf("expected wrapped truncErr, got %v", err)
	}
	if got.Seq != 2 || got.Type != domain.EventNormal {
		t.Fatalf("expected seq=2 and default EventNormal, got %+v", got)
	}

	// 内存状态与订阅通道均应已收到该已提交事件。
	listed := st.ListEvents(EventFilter{})
	if len(listed) != 2 || listed[1].Seq != 2 {
		t.Fatalf("expected committed event #2 visible in memory, got %+v", listed)
	}
	select {
	case ev := <-subCh:
		if ev.Seq != 2 || ev.Reason != "NodeDrained" {
			t.Fatalf("unexpected broadcast event on ErrCompactFailed: %+v", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("expected subscriber to receive event #2 before ErrCompactFailed returned")
	}

	if err := st.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// 重启后从原子快照恢复，验证两条事件与 eventSeq=2 均无损保留。
	st2, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 100})
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer st2.Close()
	if gotAfter := st2.ListEvents(EventFilter{}); len(gotAfter) != 2 || gotAfter[1].Seq != 2 {
		t.Fatalf("expected 2 events recovered after ErrCompactFailed reopen, got %+v", gotAfter)
	}
}

func TestStoreDeploymentWALReplayAndLegacySnapshotCompat(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 100})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	tolSec := int64(45)
	evictAt := time.Date(2027, 1, 2, 15, 0, 45, 0, time.UTC)

	node := makeTestNode("node-1", 4000, 4096, 10240)
	node.Taints = []domain.Taint{
		{Key: "dedicated", Value: "gpu", Effect: domain.TaintEffectNoSchedule},
		{Key: "maint", Effect: domain.TaintEffectNoExecute},
	}
	if _, err := st.UpsertNode(node); err != nil {
		t.Fatalf("UpsertNode failed: %v", err)
	}
	// 篡改入参切片不得影响存储内部污点。
	node.Taints[0].Value = "mutated"

	maxU := int32(1)
	maxS := int32(2)
	depIn := domain.DeploymentRecord{
		ID:       "dep-1",
		Name:     "web",
		Replicas: 3,
		Strategy: domain.DeploymentStrategy{
			Type:          domain.StrategyRollingUpdate,
			RollingUpdate: &domain.RollingUpdateStrategy{MaxUnavailable: &maxU, MaxSurge: &maxS},
		},
		Template: domain.ContainerSpec{
			Image:     "nginx:1.25",
			Labels:    map[string]string{"tier": "frontend"},
			Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 256, DiskMB: 128},
			Affinity: &domain.AffinitySpec{
				NodeAffinity: &domain.NodeAffinitySpec{
					RequiredDuringScheduling: []domain.NodeSelectorTerm{{
						MatchExpressions: []domain.LabelSelectorRequirement{{
							Key: "zone", Operator: domain.LabelOpIn, Values: []string{"a"},
						}},
					}},
				},
			},
			Tolerations: []domain.Toleration{
				{Key: "dedicated", Operator: domain.TolerationOpEqual, Value: "gpu", Effect: domain.TaintEffectNoSchedule},
				{Key: "maint", Operator: domain.TolerationOpExists, Effect: domain.TaintEffectNoExecute, TolerationSeconds: &tolSec},
			},
		},
		CurrentRevision: 1,
		SpecHash:        "spec-v1",
		Revisions: []domain.DeploymentRevision{{
			Revision: 1,
			SpecHash: "spec-v1",
			Template: domain.ContainerSpec{
				Image:     "nginx:1.25",
				Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 256, DiskMB: 128},
			},
			ChangeReason: "initial",
			CreatedAt:    evictAt.Add(-time.Minute),
		}},
		Status: domain.DeploymentStatus{ObservedRevision: 1},
	}
	dep, replayed, err := st.CreateDeployment(depIn, "dk-1", "dh-1")
	if err != nil || replayed {
		t.Fatalf("CreateDeployment failed: replayed=%v err=%v", replayed, err)
	}
	// 篡改入参与返回值不得污染存储内部 Deployment。
	*depIn.Strategy.RollingUpdate.MaxSurge = 99
	depIn.Template.Labels["tier"] = "mutated"
	*dep.Template.Tolerations[1].TolerationSeconds = 999
	dep.Revisions[0].ChangeReason = "mutated"

	cIn := makeTestContainer("ctr-1", 200, 256, 128)
	cIn.DeploymentID = "dep-1"
	cIn.DeploymentRevision = 1
	cIn.DeploymentSpecHash = "spec-v1"
	cIn.Spec.Labels = map[string]string{"app": "web", "tier": "frontend"}
	cIn.Spec.Affinity = depIn.Template.Affinity
	cIn.Spec.Tolerations = depIn.Template.Tolerations
	cCreated, _, err := st.CreateContainer(cIn, "ck-1", "ch-1")
	if err != nil {
		t.Fatalf("CreateContainer failed: %v", err)
	}
	cAssigned, err := st.AssignContainer(cCreated.ID, "node-1", cCreated.Version)
	if err != nil {
		t.Fatalf("AssignContainer failed: %v", err)
	}
	cRunning, err := st.UpdateContainerState(cAssigned.ID, cAssigned.Version, func(rec *domain.ContainerRecord) error {
		rec.ActualState = domain.ActualRunning
		t := evictAt
		rec.TaintEvictAfter = &t
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateContainerState running failed: %v", err)
	}

	// 1. 仅依靠 WAL 回放恢复（未压缩）。
	if err := st.Close(); err != nil {
		t.Fatalf("Close #1 failed: %v", err)
	}
	stWAL, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 100})
	if err != nil {
		t.Fatalf("reopen WAL failed: %v", err)
	}
	assertFidelity := func(label string, s *Store, wantReplicas int32, wantPaused bool) {
		t.Helper()
		gotN, err := s.GetNode("node-1")
		if err != nil || len(gotN.Taints) != 2 || gotN.Taints[0].Value != "gpu" || gotN.Taints[1].Effect != domain.TaintEffectNoExecute {
			t.Fatalf("%s: node taints mismatch: %+v err=%v", label, gotN.Taints, err)
		}
		gotD, err := s.GetDeployment("web")
		if err != nil {
			t.Fatalf("%s: GetDeployment(web) failed: %v", label, err)
		}
		if gotD.ID != "dep-1" || gotD.Replicas != wantReplicas || gotD.Paused != wantPaused ||
			*gotD.Strategy.RollingUpdate.MaxSurge != 2 || gotD.Template.Labels["tier"] != "frontend" ||
			gotD.Template.Tolerations[1].TolerationSeconds == nil || *gotD.Template.Tolerations[1].TolerationSeconds != 45 ||
			len(gotD.Revisions) != 1 || gotD.Revisions[0].ChangeReason != "initial" {
			t.Fatalf("%s: deployment mismatch: %+v", label, gotD)
		}
		gotC, err := s.GetContainer("ctr-1")
		if err != nil {
			t.Fatalf("%s: GetContainer(ctr-1) failed: %v", label, err)
		}
		if gotC.DeploymentID != "dep-1" || gotC.Spec.Labels["app"] != "web" ||
			gotC.Spec.Affinity == nil || gotC.Spec.Affinity.NodeAffinity == nil ||
			gotC.Spec.Tolerations[1].TolerationSeconds == nil || *gotC.Spec.Tolerations[1].TolerationSeconds != 45 ||
			gotC.TaintEvictAfter == nil || !gotC.TaintEvictAfter.Equal(evictAt) {
			t.Fatalf("%s: container mismatch: %+v", label, gotC)
		}
	}
	assertFidelity("wal-replay", stWAL, 3, false)

	// 2. 压缩快照后再追加一次 UpdateDeployment WAL 增量，验证 Snapshot + WAL 叠加回放。
	if err := stWAL.Compact(); err != nil {
		t.Fatalf("Compact failed: %v", err)
	}
	if _, err := stWAL.UpdateDeployment("dep-1", dep.Version, func(d *domain.DeploymentRecord) error {
		d.Replicas = 5
		d.Paused = true
		return nil
	}); err != nil {
		t.Fatalf("UpdateDeployment after compact failed: %v", err)
	}
	if err := stWAL.Close(); err != nil {
		t.Fatalf("Close #2 failed: %v", err)
	}
	stSnap, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 100})
	if err != nil {
		t.Fatalf("reopen snapshot+wal failed: %v", err)
	}
	defer stSnap.Close()
	assertFidelity("snapshot+wal", stSnap, 5, true)
	if cGot, err := stSnap.GetContainer(cRunning.ID); err != nil || cGot.Version != cRunning.Version {
		t.Fatalf("container version mismatch after snapshot+wal: %+v err=%v", cGot, err)
	}

	// 3. 兼容加载不含 "deployments" 字段的 Phase 5 旧快照 JSON。
	legacyDir := t.TempDir()
	legacyJSON := `{"last_seq":3,"nodes":{"n-old":{"id":"n-old","connectivity":"Ready","capacity":{"cpu_millis":1000,"memory_mb":1024,"disk_mb":512},"version":1}},"containers":{},"idempotency":{}}`
	if err := os.WriteFile(filepath.Join(legacyDir, snapFileName), []byte(legacyJSON), 0o644); err != nil {
		t.Fatalf("write legacy snapshot: %v", err)
	}
	stLegacy, err := Open(StoreConfig{DataDir: legacyDir, CompactThreshold: 100})
	if err != nil {
		t.Fatalf("Open legacy Phase 5 snapshot failed: %v", err)
	}
	defer stLegacy.Close()
	if deps := stLegacy.ListDeployments(); len(deps) != 0 {
		t.Fatalf("expected empty deployments from legacy snapshot, got %+v", deps)
	}
	if _, _, err := stLegacy.CreateDeployment(domain.DeploymentRecord{
		ID:       "dep-legacy-new",
		Name:     "after-upgrade",
		Replicas: 1,
		Template: domain.ContainerSpec{
			Image:     "busybox:latest",
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 128, DiskMB: 64},
		},
	}, "dk-legacy", "dh-legacy"); err != nil {
		t.Fatalf("CreateDeployment on legacy snapshot store failed: %v", err)
	}
}

// TestStoreLegacyNamespaceSnapshotMigration 验证磁盘级 Phase 7 旧快照加载后自动播种 default 命名空间、
// 迁移空命名空间容器与部署至 default、保留空命名空间集群事件，并支持新命名空间/RBAC 持久化与压缩重开。
func TestStoreLegacyNamespaceSnapshotMigration(t *testing.T) {
	dir := t.TempDir()
	legacyJSON := `{
		"last_seq": 5,
		"nodes": {},
		"containers": {
			"c-old": {"id":"c-old","spec":{"image":"busybox","resources":{"cpu_millis":100,"memory_mb":64,"disk_mb":32}},"desired_state":"Running","actual_state":"Pending","version":1}
		},
		"deployments": {
			"d-old": {"id":"d-old","name":"old-web","replicas":1,"template":{"image":"nginx","resources":{"cpu_millis":100,"memory_mb":64,"disk_mb":32}},"version":1}
		},
		"idempotency": {},
		"events": [
			{"id":"ev-1","seq":1,"type":"Normal","reason":"NodeRegistered","resource_kind":"Node","resource_id":"n1","message":"ok"}
		]
	}`
	if err := os.WriteFile(filepath.Join(dir, snapFileName), []byte(legacyJSON), 0o644); err != nil {
		t.Fatalf("write legacy snapshot: %v", err)
	}

	st, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 64})
	if err != nil {
		t.Fatalf("Open legacy snapshot: %v", err)
	}
	if _, err := st.GetNamespace(domain.DefaultNamespace); err != nil {
		t.Fatalf("expected default namespace seeded: %v", err)
	}
	if c, err := st.GetContainer("c-old"); err != nil || c.Namespace != domain.DefaultNamespace {
		t.Fatalf("expected c-old migrated to default, got %+v err=%v", c, err)
	}
	if d, err := st.GetDeploymentInNamespace(domain.DefaultNamespace, "old-web"); err != nil || d.ID != "d-old" || d.Namespace != domain.DefaultNamespace {
		t.Fatalf("expected d-old migrated to default/old-web, got %+v err=%v", d, err)
	}
	if evs := st.ListEvents(EventFilter{}); len(evs) != 1 || evs[0].Namespace != "" {
		t.Fatalf("expected cluster event namespace kept empty, got %+v", evs)
	}

	// 新增命名空间（含幂等键）、角色与绑定并压缩重开验证完整持久化。
	if _, replayed, err := st.CreateNamespace(domain.NamespaceRecord{Name: "team-b"}, "ns-team-b-k1"); err != nil || replayed {
		t.Fatalf("CreateNamespace team-b: replayed=%v err=%v", replayed, err)
	}
	role, err := st.ApplyRole(domain.RoleRecord{
		Namespace: "team-b",
		Name:      "viewer",
		Rules:     []domain.PolicyRule{{Resources: []string{"containers"}, Verbs: []string{"get", "list"}}},
	}, 0)
	if err != nil {
		t.Fatalf("ApplyRole viewer: %v", err)
	}
	rb, err := st.ApplyRoleBinding(domain.RoleBindingRecord{
		Namespace: "team-b",
		Name:      "viewer-rb",
		RoleRef:   "viewer",
		Subjects:  []domain.SubjectRef{{Kind: domain.SubjectUser, Name: "bob"}},
	}, 0)
	if err != nil {
		t.Fatalf("ApplyRoleBinding viewer-rb: %v", err)
	}
	// 创建并删除临时命名空间，验证幂等墓碑在压缩重开后依然生效。
	if _, _, err := st.CreateNamespace(domain.NamespaceRecord{Name: "team-temp"}, "ns-temp-k1"); err != nil {
		t.Fatalf("CreateNamespace team-temp: %v", err)
	}
	if err := st.FinalizeDeleteNamespace("team-temp", 1); err != nil {
		t.Fatalf("FinalizeDeleteNamespace team-temp: %v", err)
	}
	if err := st.Compact(); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	st2, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 64})
	if err != nil {
		t.Fatalf("reopen after compact: %v", err)
	}
	defer st2.Close()
	if _, err := st2.GetNamespace("team-b"); err != nil {
		t.Fatalf("GetNamespace team-b after reopen: %v", err)
	}
	if _, replayed, err := st2.CreateNamespace(domain.NamespaceRecord{Name: "team-b"}, "ns-team-b-k1"); err != nil || !replayed {
		t.Fatalf("CreateNamespace team-b replay after reopen failed: replayed=%v err=%v", replayed, err)
	}
	if _, _, err := st2.CreateNamespace(domain.NamespaceRecord{Name: "team-temp"}, "ns-temp-k1"); !errors.Is(err, ErrIdempotencyDeleted) {
		t.Fatalf("expected ErrIdempotencyDeleted for team-temp after reopen, got %v", err)
	}
	if gotR, err := st2.GetRole(role.ID); err != nil || gotR.Version != role.Version {
		t.Fatalf("GetRole after reopen mismatch: %+v err=%v", gotR, err)
	}
	if gotB, err := st2.GetRoleBinding(rb.ID); err != nil || gotB.Version != rb.Version {
		t.Fatalf("GetRoleBinding after reopen mismatch: %+v err=%v", gotB, err)
	}
}

func TestStoreServiceEndpointsPersistenceAndInvalidCIDR(t *testing.T) {
	badDir := filepath.Join(t.TempDir(), "should-not-create")
	if _, err := Open(StoreConfig{DataDir: badDir, ServiceCIDR: "10.96.0.0/30"}); err == nil {
		t.Fatal("expected Open to fail closed on invalid ServiceCIDR")
	}
	if _, err := os.Stat(badDir); !os.IsNotExist(err) {
		t.Fatalf("Open must not create DataDir when ServiceCIDR is invalid, stat err=%v", err)
	}

	dir := t.TempDir()
	st, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 64, ServiceCIDR: "10.96.1.0/29"})
	if err != nil {
		t.Fatalf("Open with custom ServiceCIDR: %v", err)
	}
	s1, replayed, err := st.CreateService(domain.ServiceRecord{
		ID:    "svc-1",
		Name:  "web",
		Ports: []domain.ServicePort{{Port: 80}},
	}, "svc-k1", "hash-1")
	if err != nil || replayed || s1.ClusterIP != "10.96.1.2" {
		t.Fatalf("CreateService svc-1 mismatch: svc=%+v replayed=%v err=%v", s1, replayed, err)
	}
	s1Upd, err := st.UpdateService(s1.ID, s1.Version, func(s *domain.ServiceRecord) error {
		s.Selector = map[string]string{"app": "web"}
		return nil
	})
	if err != nil || s1Upd.Version != 2 {
		t.Fatalf("UpdateService svc-1 mismatch: svc=%+v err=%v", s1Upd, err)
	}
	ep1, err := st.UpsertEndpoints(domain.EndpointsRecord{ServiceID: s1.ID}, 0)
	if err != nil || ep1.Version != 1 || ep1.ReadyAddresses == nil || ep1.NotReadyAddresses == nil {
		t.Fatalf("UpsertEndpoints svc-1 mismatch: ep=%+v err=%v", ep1, err)
	}
	sTmp, _, err := st.CreateService(domain.ServiceRecord{
		ID:        "svc-tmp",
		Name:      "tmp",
		ClusterIP: domain.ClusterIPNone,
		Ports:     []domain.ServicePort{{Port: 90}},
	}, "svc-tmp-k1", "hash-tmp")
	if err != nil {
		t.Fatalf("CreateService svc-tmp: %v", err)
	}
	if err := st.FinalizeDeleteService(sTmp.ID, sTmp.Version); err != nil {
		t.Fatalf("FinalizeDeleteService svc-tmp: %v", err)
	}
	if err := st.Compact(); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	st2, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 64, ServiceCIDR: "10.96.1.0/29"})
	if err != nil {
		t.Fatalf("reopen after compact: %v", err)
	}
	defer st2.Close()

	if got, err := st2.GetService("web"); err != nil || got.ClusterIP != "10.96.1.2" || got.Selector["app"] != "web" {
		t.Fatalf("GetService after reopen mismatch: %+v err=%v", got, err)
	}
	if gotEP, err := st2.GetEndpoints("web"); err != nil || gotEP.Version != 1 || gotEP.ReadyAddresses == nil {
		t.Fatalf("GetEndpoints after reopen mismatch: %+v err=%v", gotEP, err)
	}
	if _, replayed, err := st2.CreateService(domain.ServiceRecord{
		ID: "svc-retry", Name: "web", Ports: []domain.ServicePort{{Port: 80}},
	}, "svc-k1", "hash-1"); err != nil || !replayed {
		t.Fatalf("service idempotency replay after reopen failed: replayed=%v err=%v", replayed, err)
	}
	if _, _, err := st2.CreateService(domain.ServiceRecord{
		ID: "svc-tmp-2", Name: "tmp", Ports: []domain.ServicePort{{Port: 90}},
	}, "svc-tmp-k1", "hash-tmp"); !errors.Is(err, ErrIdempotencyDeleted) {
		t.Fatalf("expected ErrIdempotencyDeleted for svc-tmp after reopen, got %v", err)
	}
	// 下一可用 ClusterIP 应为 10.96.1.3（证明快照重建了 serviceClusterIPs）。
	s2, _, err := st2.CreateService(domain.ServiceRecord{
		ID: "svc-2", Name: "api", Ports: []domain.ServicePort{{Port: 8080}},
	}, "", "")
	if err != nil || s2.ClusterIP != "10.96.1.3" {
		t.Fatalf("expected next cluster ip 10.96.1.3 after reopen, got %+v err=%v", s2, err)
	}
}
