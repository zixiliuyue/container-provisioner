package store

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

func TestStateEngineDeterministicReplay(t *testing.T) {
	base := time.Date(2027, 1, 2, 10, 0, 0, 0, time.UTC)

	type stepResult struct {
		walJSON   []byte
		res       ApplyResult
		noOp      bool
		errKind   string
		snapAfter []byte
	}

	runSequence := func(t *testing.T, sleepBetween time.Duration) (*StateEngine, []stepResult) {
		t.Helper()
		eng := NewStateEngine(4)
		var seq uint64
		var results []stepResult

		exec := func(name string, cmd Command, wantErr error, wantNoOp bool) (ApplyResult, bool) {
			t.Helper()
			if sleepBetween > 0 {
				time.Sleep(sleepBetween)
			}
			beforeSnap, err := json.Marshal(eng.ExportSnapshot())
			if err != nil {
				t.Fatalf("%s: marshal before snapshot: %v", name, err)
			}

			nextSeq := seq + 1
			res, rec, noOp, applyErr := eng.ApplyCommand(nextSeq, cmd)

			var errKind string
			if applyErr != nil {
				errKind = applyErr.Error()
			}
			if wantErr != nil {
				if !errors.Is(applyErr, wantErr) {
					t.Fatalf("%s: expected error %v, got %v", name, wantErr, applyErr)
				}
				afterSnap, mErr := json.Marshal(eng.ExportSnapshot())
				if mErr != nil {
					t.Fatalf("%s: marshal after snapshot: %v", name, mErr)
				}
				if !bytes.Equal(beforeSnap, afterSnap) {
					t.Fatalf("%s: engine state mutated on error %v", name, applyErr)
				}
				results = append(results, stepResult{errKind: errKind, snapAfter: afterSnap})
				return res, false
			}
			if applyErr != nil {
				t.Fatalf("%s: unexpected error: %v", name, applyErr)
			}
			if noOp != wantNoOp {
				t.Fatalf("%s: expected noOp=%v, got %v", name, wantNoOp, noOp)
			}

			var walJSON []byte
			if !noOp {
				seq = nextSeq
				walJSON, err = json.Marshal(rec)
				if err != nil {
					t.Fatalf("%s: marshal walRecord: %v", name, err)
				}
			}
			afterSnap, err := json.Marshal(eng.ExportSnapshot())
			if err != nil {
				t.Fatalf("%s: marshal after snapshot: %v", name, err)
			}
			if noOp && !bytes.Equal(beforeSnap, afterSnap) {
				t.Fatalf("%s: engine state mutated on noOp", name)
			}
			results = append(results, stepResult{
				walJSON:   walJSON,
				res:       res,
				noOp:      noOp,
				snapAfter: afterSnap,
			})
			return res, true
		}

		execExpectCustomErr := func(name string, cmd Command) {
			t.Helper()
			beforeSnap, err := json.Marshal(eng.ExportSnapshot())
			if err != nil {
				t.Fatalf("%s: marshal before snapshot: %v", name, err)
			}
			_, _, _, applyErr := eng.ApplyCommand(seq+1, cmd)
			if applyErr == nil {
				t.Fatalf("%s: expected error, got nil", name)
			}
			afterSnap, err := json.Marshal(eng.ExportSnapshot())
			if err != nil {
				t.Fatalf("%s: marshal after snapshot: %v", name, err)
			}
			if !bytes.Equal(beforeSnap, afterSnap) {
				t.Fatalf("%s: engine state mutated on error %v", name, applyErr)
			}
			results = append(results, stepResult{errKind: applyErr.Error(), snapAfter: afterSnap})
		}

		// 1. OpUpsertNode：注册两个节点（node-1 容量紧凑，用于触发容量与端口冲突）。
		n1 := makeTestNode("node-1", 2000, 2048, 500)
		exec("upsert node-1", Command{Op: OpUpsertNode, Now: base.Add(1 * time.Second), Node: &n1}, nil, false)
		n2 := makeTestNode("node-2", 4000, 4096, 1024)
		n2.Draining = true
		n2Res, _ := exec("upsert node-2 draining", Command{Op: OpUpsertNode, Now: base.Add(2 * time.Second), Node: &n2}, nil, false)

		// 2. OpCreateContainer：创建 c1（静态 8080）、c2（静态 8080）、c3（超容量）、c4（回滚）、c5（删除墓碑）、c6（动态端口冲突）。
		c1Init := makeTestContainer("c1", 1000, 512, 300, domain.PortMapping{ContainerPort: 80, HostPort: 8080})
		c1Res, _ := exec("create c1", Command{
			Op: OpCreateContainer, Now: base.Add(3 * time.Second),
			Container: &c1Init, IdempotencyKey: "k-c1", SpecHash: "h-c1",
		}, nil, false)
		if c1Res.Container.CreatedAt != base.Add(3*time.Second) || c1Res.Container.UpdatedAt != base.Add(3*time.Second) {
			t.Fatalf("expected deterministic timestamps from cmd.Now, got %+v", c1Res.Container)
		}

		// 幂等重放与幂等冲突。
		exec("replay c1", Command{
			Op: OpCreateContainer, Now: base.Add(4 * time.Second),
			Container: &c1Init, IdempotencyKey: "k-c1", SpecHash: "h-c1",
		}, nil, true)
		exec("idempotency conflict c1", Command{
			Op: OpCreateContainer, Now: base.Add(4 * time.Second),
			Container: &c1Init, IdempotencyKey: "k-c1", SpecHash: "h-other",
		}, ErrIdempotencyConflict, false)

		c2Init := makeTestContainer("c2", 500, 256, 100, domain.PortMapping{ContainerPort: 80, HostPort: 8080})
		c2Res, _ := exec("create c2", Command{
			Op: OpCreateContainer, Now: base.Add(5 * time.Second),
			Container: &c2Init, IdempotencyKey: "k-c2", SpecHash: "h-c2",
		}, nil, false)

		c3Init := makeTestContainer("c3", 3000, 256, 100)
		c3Res, _ := exec("create c3", Command{
			Op: OpCreateContainer, Now: base.Add(6 * time.Second),
			Container: &c3Init, IdempotencyKey: "k-c3", SpecHash: "h-c3",
		}, nil, false)

		c4Init := makeTestContainer("c4", 500, 256, 100)
		c4Res, _ := exec("create c4", Command{
			Op: OpCreateContainer, Now: base.Add(7 * time.Second),
			Container: &c4Init, IdempotencyKey: "k-c4", SpecHash: "h-c4",
		}, nil, false)

		c5Init := makeTestContainer("c5", 500, 256, 100)
		c5Res, _ := exec("create c5", Command{
			Op: OpCreateContainer, Now: base.Add(8 * time.Second),
			Container: &c5Init, IdempotencyKey: "k-c5", SpecHash: "h-c5",
		}, nil, false)

		c6Init := makeTestContainer("c6", 500, 256, 100, domain.PortMapping{ContainerPort: 80, HostPort: 0})
		c6Res, _ := exec("create c6", Command{
			Op: OpCreateContainer, Now: base.Add(9 * time.Second),
			Container: &c6Init, IdempotencyKey: "k-c6", SpecHash: "h-c6",
		}, nil, false)

		// 3. OpAssignContainer：正常分配 + 节点 Draining + 静态端口冲突 + 容量不足 + 版本冲突。
		c1Res, _ = exec("assign c1 to node-1", Command{
			Op: OpAssignContainer, Now: base.Add(10 * time.Second),
			ContainerID: c1Res.Container.ID, NodeID: "node-1", ExpectedVersion: c1Res.Container.Version,
		}, nil, false)
		exec("assign c2 to draining node-2", Command{
			Op: OpAssignContainer, Now: base.Add(11 * time.Second),
			ContainerID: c2Res.Container.ID, NodeID: "node-2", ExpectedVersion: c2Res.Container.Version,
		}, ErrNodeNotSchedulable, false)
		exec("assign c2 static port conflict", Command{
			Op: OpAssignContainer, Now: base.Add(12 * time.Second),
			ContainerID: c2Res.Container.ID, NodeID: "node-1", ExpectedVersion: c2Res.Container.Version,
		}, ErrPortConflict, false)
		exec("assign c3 insufficient resource", Command{
			Op: OpAssignContainer, Now: base.Add(13 * time.Second),
			ContainerID: c3Res.Container.ID, NodeID: "node-1", ExpectedVersion: c3Res.Container.Version,
		}, ErrInsufficientResource, false)
		exec("assign c1 version conflict", Command{
			Op: OpAssignContainer, Now: base.Add(14 * time.Second),
			ContainerID: c1Res.Container.ID, NodeID: "node-1", ExpectedVersion: c1Res.Container.Version - 1,
		}, ErrVersionConflict, false)

		c6Res, _ = exec("assign c6 to node-1", Command{
			Op: OpAssignContainer, Now: base.Add(15 * time.Second),
			ContainerID: c6Res.Container.ID, NodeID: "node-1", ExpectedVersion: c6Res.Container.Version,
		}, nil, false)

		// 4. OpUpdateContainer：合法转移 + 动态端口登记/冲突 + 停止保留磁盘 + 非法 CanTransitionActual 拒绝。
		c1Run := cloneContainer(c1Res.Container)
		c1Run.ActualState = domain.ActualRunning
		c1Run.AssignedPorts = []domain.PortMapping{{ContainerPort: 80, HostPort: 20001, Protocol: "tcp"}}
		c1Res, _ = exec("update c1 running with dynamic port", Command{
			Op: OpUpdateContainer, Now: base.Add(16 * time.Second),
			ContainerID: c1Res.Container.ID, ExpectedVersion: c1Res.Container.Version, NextContainer: &c1Run,
		}, nil, false)

		c6DupPort := cloneContainer(c6Res.Container)
		c6DupPort.ActualState = domain.ActualRunning
		c6DupPort.AssignedPorts = []domain.PortMapping{{ContainerPort: 80, HostPort: 20001, Protocol: "tcp"}}
		exec("update c6 dynamic port conflict", Command{
			Op: OpUpdateContainer, Now: base.Add(17 * time.Second),
			ContainerID: c6Res.Container.ID, ExpectedVersion: c6Res.Container.Version, NextContainer: &c6DupPort,
		}, ErrPortConflict, false)

		c1Stop := cloneContainer(c1Res.Container)
		c1Stop.DesiredState = domain.DesiredStopped
		c1Stop.ActualState = domain.ActualStopped
		c1Res, _ = exec("update c1 stopped", Command{
			Op: OpUpdateContainer, Now: base.Add(18 * time.Second),
			ContainerID: c1Res.Container.ID, ExpectedVersion: c1Res.Container.Version, NextContainer: &c1Stop,
		}, nil, false)

		// CanTransitionActual 拦截：Stopped 不允许直接跳 Running，必须经由 AssignContainer/Scheduled。
		c1Illegal := cloneContainer(c1Res.Container)
		c1Illegal.ActualState = domain.ActualRunning
		execExpectCustomErr("update c1 illegal Stopped->Running", Command{
			Op: OpUpdateContainer, Now: base.Add(19 * time.Second),
			ContainerID: c1Res.Container.ID, ExpectedVersion: c1Res.Container.Version, NextContainer: &c1Illegal,
		})

		// 5. OpUpdateNode：解除 node-2 Draining 状态并续约心跳。
		n2Ready := cloneNode(n2Res.Node)
		n2Ready.Draining = false
		n2Ready.LeaseExpiresAt = base.Add(30 * time.Second)
		exec("update node-2 undrain", Command{
			Op: OpUpdateNode, Now: base.Add(20 * time.Second),
			NodeID: n2Ready.ID, ExpectedVersion: n2Res.Node.Version, Node: &n2Ready,
		}, nil, false)

		// 6. OpRollbackUnscheduledContainer：FailFast 回滚释放幂等键，且版本不匹配/不存在返回 noOp。
		exec("rollback missing", Command{
			Op: OpRollbackUnscheduledContainer, Now: base.Add(21 * time.Second),
			ContainerID: "missing", ExpectedVersion: 1,
		}, nil, true)
		exec("rollback c4 version mismatch", Command{
			Op: OpRollbackUnscheduledContainer, Now: base.Add(21 * time.Second),
			ContainerID: c4Res.Container.ID, ExpectedVersion: c4Res.Container.Version + 1,
		}, nil, true)
		rbRes, _ := exec("rollback c4", Command{
			Op: OpRollbackUnscheduledContainer, Now: base.Add(22 * time.Second),
			ContainerID: c4Res.Container.ID, ExpectedVersion: c4Res.Container.Version,
		}, nil, false)
		if !rbRes.Reclaimed {
			t.Fatalf("expected c4 reclaimed=true")
		}
		// 无墓碑后同幂等键可复用。
		c4Retry := makeTestContainer("c4-retry", 500, 256, 100)
		exec("recreate c4 with reused key", Command{
			Op: OpCreateContainer, Now: base.Add(23 * time.Second),
			Container: &c4Retry, IdempotencyKey: "k-c4", SpecHash: "h-c4-new",
		}, nil, false)

		// 7. OpFinalizeDeleteContainer：写入删除墓碑并释放节点资源。
		c5Res, _ = exec("assign c5 to node-2", Command{
			Op: OpAssignContainer, Now: base.Add(24 * time.Second),
			ContainerID: c5Res.Container.ID, NodeID: "node-2", ExpectedVersion: c5Res.Container.Version,
		}, nil, false)
		exec("finalize delete c5", Command{
			Op: OpFinalizeDeleteContainer, Now: base.Add(25 * time.Second),
			ContainerID: c5Res.Container.ID, ExpectedVersion: c5Res.Container.Version,
		}, nil, false)
		exec("create c5 tombstone conflict", Command{
			Op: OpCreateContainer, Now: base.Add(26 * time.Second),
			Container: &c5Init, IdempotencyKey: "k-c5", SpecHash: "h-c5",
		}, ErrIdempotencyDeleted, false)

		// 8. OpAppendEvent：追加 6 条事件超过 MaxEvents=4，校验确定性 Seq/ID/Timestamp/Type 与头部淘汰。
		for i := 1; i <= 6; i++ {
			ev := domain.EventRecord{
				Reason:       "Reason",
				ResourceKind: "Container",
				ResourceID:   "c1",
				NodeID:       "node-1",
				Message:      "msg",
			}
			evTime := base.Add(time.Duration(30+i) * time.Second)
			evRes, _ := exec("append event", Command{
				Op: OpAppendEvent, Now: evTime, Event: &ev,
			}, nil, false)
			wantSeq := uint64(i)
			wantID := "ev-" + string(rune('0'+i))
			if evRes.Event.Seq != wantSeq || evRes.Event.ID != wantID {
				t.Fatalf("event #%d mismatch: got seq=%d id=%q want seq=%d id=%q",
					i, evRes.Event.Seq, evRes.Event.ID, wantSeq, wantID)
			}
			if evRes.Event.Type != domain.EventNormal || !evRes.Event.Timestamp.Equal(evTime) {
				t.Fatalf("event #%d default mismatch: %+v", i, evRes.Event)
			}
		}

		return eng, results
	}

	e1, r1 := runSequence(t, 0)
	e2, r2 := runSequence(t, 2*time.Millisecond)

	if len(r1) != len(r2) {
		t.Fatalf("step count mismatch: %d vs %d", len(r1), len(r2))
	}
	for i := range r1 {
		if !bytes.Equal(r1[i].walJSON, r2[i].walJSON) {
			t.Fatalf("step %d walRecord mismatch:\n e1=%s\n e2=%s", i, r1[i].walJSON, r2[i].walJSON)
		}
		if !bytes.Equal(r1[i].snapAfter, r2[i].snapAfter) {
			t.Fatalf("step %d snapshot mismatch:\n e1=%s\n e2=%s", i, r1[i].snapAfter, r2[i].snapAfter)
		}
		if r1[i].noOp != r2[i].noOp || r1[i].errKind != r2[i].errKind {
			t.Fatalf("step %d outcome mismatch: %+v vs %+v", i, r1[i], r2[i])
		}
	}

	snap1 := e1.ExportSnapshot()
	snap2 := e2.ExportSnapshot()
	if !reflect.DeepEqual(snap1, snap2) {
		t.Fatalf("ExportSnapshot mismatch:\n e1=%+v\n e2=%+v", snap1, snap2)
	}
	raw1, err := json.Marshal(snap1)
	if err != nil {
		t.Fatalf("marshal snap1: %v", err)
	}
	raw2, err := json.Marshal(snap2)
	if err != nil {
		t.Fatalf("marshal snap2: %v", err)
	}
	if !bytes.Equal(raw1, raw2) {
		t.Fatalf("snapshot JSON bytes mismatch:\n e1=%s\n e2=%s", raw1, raw2)
	}
	if len(snap1.Events) != 4 || snap1.Events[0].Seq != 3 || snap1.Events[3].Seq != 6 {
		t.Fatalf("expected events trimmed to Seq [3..6], got %+v", snap1.Events)
	}
}

func TestStateEngineRestoreSnapshotResetsSubscribersSafely(t *testing.T) {
	base := time.Date(2027, 1, 2, 11, 0, 0, 0, time.UTC)
	eng := NewStateEngine(3)

	// 先写入旧节点与 2 条事件，并注册旧订阅者。
	oldNode := makeTestNode("old-node", 1000, 1024, 100)
	if _, _, _, err := eng.ApplyCommand(1, Command{Op: OpUpsertNode, Now: base, Node: &oldNode}); err != nil {
		t.Fatalf("upsert old node: %v", err)
	}
	for i := 1; i <= 2; i++ {
		ev := domain.EventRecord{Reason: "Old", ResourceKind: "Node", ResourceID: "old-node"}
		if _, _, _, err := eng.ApplyCommand(uint64(1+i), Command{Op: OpAppendEvent, Now: base, Event: &ev}); err != nil {
			t.Fatalf("append old event #%d: %v", i, err)
		}
	}
	oldSubID, oldCh := eng.AddSubscriber(2)

	// 恢复含 5 条事件（Seq 4..8）的快照，验证超过 MaxEvents=3 时正确裁剪且 eventSeq 保持单调。
	snap := StateSnapshot{
		LastSeq: 20,
		Nodes: map[string]domain.NodeRecord{
			"new-node": makeTestNode("new-node", 2000, 2048, 500),
		},
		Containers:  nil,
		Idempotency: nil,
		Events: []domain.EventRecord{
			{Seq: 4, ID: "ev-4", Type: domain.EventNormal, Reason: "R4", Timestamp: base},
			{Seq: 5, ID: "ev-5", Type: domain.EventNormal, Reason: "R5", Timestamp: base},
			{Seq: 6, ID: "ev-6", Type: domain.EventNormal, Reason: "R6", Timestamp: base},
			{Seq: 7, ID: "ev-7", Type: domain.EventNormal, Reason: "R7", Timestamp: base},
			{Seq: 8, ID: "ev-8", Type: domain.EventNormal, Reason: "R8", Timestamp: base},
		},
	}
	eng.RestoreSnapshot(snap)

	// 篡改传入快照不得污染引擎内部状态。
	snap.Nodes["mutated-node"] = makeTestNode("mutated-node", 100, 100, 100)
	snap.Events[4].Reason = "MUTATED"

	// 旧订阅者通道应被安全关闭；重复退订与广播均不得 panic。
	if _, ok := <-oldCh; ok {
		t.Fatalf("expected old subscriber channel closed on RestoreSnapshot")
	}
	eng.RemoveSubscriber(oldSubID)
	eng.RemoveSubscriber(oldSubID)
	eng.BroadcastEvent(domain.EventRecord{Seq: 99, ID: "ev-99"})

	// 旧节点应被替换，新节点存在且 nil map 已被初始化可正常写入。
	if _, err := eng.GetNode("old-node"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected old-node removed after RestoreSnapshot, got %v", err)
	}
	if _, err := eng.GetNode("mutated-node"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected caller snapshot mutation isolated, got %v", err)
	}
	if _, err := eng.GetNode("new-node"); err != nil {
		t.Fatalf("expected new-node present after RestoreSnapshot, got %v", err)
	}

	events := eng.ListEvents(EventFilter{})
	if len(events) != 3 || events[0].Seq != 6 || events[2].Seq != 8 || events[2].Reason != "R8" {
		t.Fatalf("expected trimmed isolated events [6..8], got %+v", events)
	}
	if eng.LastSeq() != 20 || eng.EventSeq() != 8 {
		t.Fatalf("expected lastSeq=20 eventSeq=8, got lastSeq=%d eventSeq=%d", eng.LastSeq(), eng.EventSeq())
	}

	// 新订阅者在恢复后注册，且移除旧 ID 不会误关新订阅者。
	newSubID, newCh := eng.AddSubscriber(2)
	eng.RemoveSubscriber(oldSubID)
	evNext := domain.EventRecord{Reason: "AfterRestore", ResourceKind: "Node", ResourceID: "new-node"}
	res, _, _, err := eng.ApplyCommand(21, Command{Op: OpAppendEvent, Now: base.Add(time.Minute), Event: &evNext})
	if err != nil {
		t.Fatalf("append event after restore: %v", err)
	}
	if res.Event.Seq != 9 || res.Event.ID != "ev-9" {
		t.Fatalf("expected monotonic seq=9 id=ev-9 after restore, got %+v", res.Event)
	}
	select {
	case got := <-newCh:
		if got.Seq != 9 || got.Reason != "AfterRestore" {
			t.Fatalf("unexpected event on new subscriber: %+v", got)
		}
	default:
		t.Fatalf("expected live event delivered to post-restore subscriber")
	}
	eng.RemoveSubscriber(newSubID)

	// 在原 nil Containers/Idempotency 恢复后写入新容器不应 panic。
	c := makeTestContainer("c-after-restore", 100, 128, 10)
	if _, _, _, err := eng.ApplyCommand(22, Command{
		Op: OpCreateContainer, Now: base.Add(2 * time.Minute),
		Container: &c, IdempotencyKey: "k-after", SpecHash: "h-after",
	}); err != nil {
		t.Fatalf("create container after nil-map snapshot restore: %v", err)
	}

	// 再次恢复一个空事件快照时，eventSeq 仍不得回退（保持单调）。
	eng.RestoreSnapshot(StateSnapshot{LastSeq: 30})
	if eng.EventSeq() != 9 {
		t.Fatalf("expected eventSeq preserved monotonically at 9, got %d", eng.EventSeq())
	}
}

func TestStateEnginePrepareCommandDoesNotMutateBeforeApplyWAL(t *testing.T) {
	base := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	eng := NewStateEngine(10)
	node := makeTestNode("n1", 1000, 1024, 100)

	_, rec, noOp, err := eng.PrepareCommand(1, Command{Op: OpUpsertNode, Now: base, Node: &node})
	if err != nil || noOp {
		t.Fatalf("PrepareCommand failed: noOp=%v err=%v", noOp, err)
	}
	if _, err := eng.GetNode("n1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("PrepareCommand must not mutate engine before ApplyWALRecord, got %v", err)
	}
	if eng.LastSeq() != 0 {
		t.Fatalf("expected lastSeq=0 before ApplyWALRecord, got %d", eng.LastSeq())
	}

	eng.ApplyWALRecord(rec)
	if _, err := eng.GetNode("n1"); err != nil {
		t.Fatalf("expected n1 present after ApplyWALRecord, got %v", err)
	}
	if eng.LastSeq() != 1 {
		t.Fatalf("expected lastSeq=1 after ApplyWALRecord, got %d", eng.LastSeq())
	}
}

func TestStoreSatisfiesBackendInterface(t *testing.T) {
	var _ Backend = (*Store)(nil)
}

func TestCloneAndReplayContainerWithVolumesSecurityAndPinning(t *testing.T) {
	dataDir := t.TempDir()
	st, err := Open(StoreConfig{DataDir: dataDir, CompactThreshold: 64})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = st.Close()
		}
	}()

	if _, err := st.UpsertNode(makeTestNode("node-a", 4000, 4096, 2048)); err != nil {
		t.Fatalf("upsert node-a: %v", err)
	}
	if _, err := st.UpsertNode(makeTestNode("node-b", 4000, 4096, 2048)); err != nil {
		t.Fatalf("upsert node-b: %v", err)
	}

	nnp := false
	origVols := []domain.VolumeMount{
		{Type: domain.VolumeTypeVolume, Name: "pgdata", Target: "/var/lib/postgresql/data"},
		{Type: domain.VolumeTypeBind, Source: "/host/cfg", Target: "/etc/app", ReadOnly: true},
	}
	origDrop := []string{"ALL"}
	origAdd := []string{"NET_BIND_SERVICE"}
	in := makeTestContainer("c-vol", 500, 512, 256)
	in.Spec.Volumes = origVols
	in.Spec.Security = &domain.SecuritySpec{
		User:           "1000:1000",
		NoNewPrivs:     &nnp,
		CapDrop:        origDrop,
		CapAdd:         origAdd,
		SeccompProfile: domain.SeccompUnconfined,
	}

	created, replayed, err := st.CreateContainer(in, "k-vol", "h-vol")
	if err != nil || replayed {
		t.Fatalf("CreateContainer failed: replayed=%v err=%v", replayed, err)
	}

	// 修改调用方入参与 CreateContainer 返回值，不得污染存储内部记录。
	origVols[0].Name = "mutated-in"
	origDrop[0] = "MUTATED"
	origAdd[0] = "MUTATED"
	nnp = true
	created.Spec.Volumes[1].Target = "/mutated-out"
	*created.Spec.Security.NoNewPrivs = true
	created.Spec.Security.CapAdd[0] = "MUTATED"

	gotAfterCreate, err := st.GetContainer("c-vol")
	if err != nil {
		t.Fatalf("GetContainer after create: %v", err)
	}
	if gotAfterCreate.Spec.Volumes[0].Name != "pgdata" || gotAfterCreate.Spec.Volumes[1].Target != "/etc/app" {
		t.Fatalf("Volumes leaked mutation across CreateContainer: %+v", gotAfterCreate.Spec.Volumes)
	}
	if gotAfterCreate.Spec.Security == nil ||
		gotAfterCreate.Spec.Security.NoNewPrivs == nil ||
		*gotAfterCreate.Spec.Security.NoNewPrivs != false ||
		gotAfterCreate.Spec.Security.CapDrop[0] != "ALL" ||
		gotAfterCreate.Spec.Security.CapAdd[0] != "NET_BIND_SERVICE" {
		t.Fatalf("Security leaked mutation across CreateContainer: %+v", gotAfterCreate.Spec.Security)
	}

	// 首次 AssignContainer 到 node-a 应自动固定 PinnedNodeID="node-a"，且返回副本修改不污染内部状态。
	assigned, err := st.AssignContainer("c-vol", "node-a", gotAfterCreate.Version)
	if err != nil {
		t.Fatalf("AssignContainer node-a failed: %v", err)
	}
	if assigned.PinnedNodeID != "node-a" {
		t.Fatalf("expected PinnedNodeID=node-a, got %q", assigned.PinnedNodeID)
	}
	assigned.Spec.Volumes[0].Name = "mutated-assign"
	*assigned.Spec.Security.NoNewPrivs = true
	assigned.Spec.Security.CapDrop[0] = "MUTATED"

	// 无卷容器不应设置 PinnedNodeID。
	plain, _, err := st.CreateContainer(makeTestContainer("c-plain", 100, 128, 64), "", "")
	if err != nil {
		t.Fatalf("create plain container: %v", err)
	}
	plainAssigned, err := st.AssignContainer(plain.ID, "node-a", plain.Version)
	if err != nil {
		t.Fatalf("assign plain container: %v", err)
	}
	if plainAssigned.PinnedNodeID != "" {
		t.Fatalf("expected empty PinnedNodeID for volume-less container, got %q", plainAssigned.PinnedNodeID)
	}

	// 释放回 Pending 后，尝试将带卷容器跨节点分配到 node-b 必须返回 ErrNodeNotSchedulable。
	pendingRec, err := st.UpdateContainerState("c-vol", assigned.Version, func(rec *domain.ContainerRecord) error {
		rec.ActualState = domain.ActualPending
		rec.NodeID = ""
		return nil
	})
	if err != nil {
		t.Fatalf("release c-vol to Pending: %v", err)
	}
	if pendingRec.PinnedNodeID != "node-a" {
		t.Fatalf("expected PinnedNodeID preserved on Pending release, got %q", pendingRec.PinnedNodeID)
	}
	if _, err := st.AssignContainer("c-vol", "node-b", pendingRec.Version); !errors.Is(err, ErrNodeNotSchedulable) {
		t.Fatalf("expected ErrNodeNotSchedulable assigning pinned container to node-b, got %v", err)
	}

	// 触发快照压缩后再重启 Store，验证 WAL/Snapshot 回放完整保留 Volumes、Security 与 PinnedNodeID。
	if err := st.Compact(); err != nil {
		t.Fatalf("Compact failed: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close before reopen failed: %v", err)
	}
	closed = true

	reopened, err := Open(StoreConfig{DataDir: dataDir, CompactThreshold: 64})
	if err != nil {
		t.Fatalf("reopen store: %v", err)
	}
	defer reopened.Close()

	replayedC, err := reopened.GetContainer("c-vol")
	if err != nil {
		t.Fatalf("GetContainer after reopen: %v", err)
	}
	if replayedC.PinnedNodeID != "node-a" {
		t.Fatalf("expected PinnedNodeID=node-a after replay, got %q", replayedC.PinnedNodeID)
	}
	if len(replayedC.Spec.Volumes) != 2 || replayedC.Spec.Volumes[0].Name != "pgdata" || !replayedC.Spec.Volumes[1].ReadOnly {
		t.Fatalf("unexpected Volumes after replay: %+v", replayedC.Spec.Volumes)
	}
	if replayedC.Spec.Security == nil ||
		replayedC.Spec.Security.NoNewPrivs == nil ||
		*replayedC.Spec.Security.NoNewPrivs != false ||
		replayedC.Spec.Security.CapDrop[0] != "ALL" ||
		replayedC.Spec.Security.CapAdd[0] != "NET_BIND_SERVICE" ||
		replayedC.Spec.Security.SeccompProfile != domain.SeccompUnconfined {
		t.Fatalf("unexpected Security after replay: %+v", replayedC.Spec.Security)
	}

	// 仍可重新分配回原固定节点 node-a。
	if _, err := reopened.AssignContainer("c-vol", "node-a", replayedC.Version); err != nil {
		t.Fatalf("reassigning pinned container back to node-a failed: %v", err)
	}
}

func TestEngineDeploymentCRUDIdempotencyAndReferentialIntegrity(t *testing.T) {
	base := time.Date(2027, 1, 2, 13, 0, 0, 0, time.UTC)
	eng := NewStateEngine(16)
	var seq uint64
	nextSeq := func() uint64 {
		seq++
		return seq
	}

	// 1. 同一幂等键字符串 "k1" 同时用于单容器与 Deployment 时必须按 "dep:" 前缀隔离，互不冲突。
	cPlain := makeTestContainer("shared-id", 100, 128, 64)
	if _, _, noOp, err := eng.ApplyCommand(nextSeq(), Command{
		Op:             OpCreateContainer,
		Now:            base,
		Container:      &cPlain,
		IdempotencyKey: "k1",
		SpecHash:       "ctr-hash-1",
	}); err != nil || noOp {
		t.Fatalf("create container with key k1 failed: noOp=%v err=%v", noOp, err)
	}

	maxU := int32(0)
	maxS := int32(1)
	dep1 := domain.DeploymentRecord{
		ID:       "shared-id",
		Name:     "web",
		Replicas: 2,
		Strategy: domain.DeploymentStrategy{
			Type:          domain.StrategyRollingUpdate,
			RollingUpdate: &domain.RollingUpdateStrategy{MaxUnavailable: &maxU, MaxSurge: &maxS},
		},
		Template: domain.ContainerSpec{
			Image:     "nginx:1.25",
			Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 256, DiskMB: 128},
		},
		CurrentRevision: 1,
		SpecHash:        "dep-spec-v1",
		Revisions: []domain.DeploymentRevision{{
			Revision: 1,
			SpecHash: "dep-spec-v1",
			Template: domain.ContainerSpec{
				Image:     "nginx:1.25",
				Resources: domain.ResourceSpec{CPUMillis: 200, MemoryMB: 256, DiskMB: 128},
			},
			ChangeReason: "init",
			CreatedAt:    base,
		}},
	}
	res1, _, noOp, err := eng.ApplyCommand(nextSeq(), Command{
		Op:             OpCreateDeployment,
		Now:            base.Add(time.Second),
		Deployment:     &dep1,
		IdempotencyKey: "k1",
		SpecHash:       "dep-hash-1",
	})
	if err != nil || noOp {
		t.Fatalf("create deployment with key k1 failed (namespace collision?): noOp=%v err=%v", noOp, err)
	}
	if res1.Deployment.Version != 1 || res1.Deployment.Template.RestartPolicy != domain.RestartAlways || res1.Deployment.Template.Labels["app"] != "web" {
		t.Fatalf("unexpected normalized deployment: %+v", res1.Deployment)
	}
	if res1.Deployment.RevisionHistoryLimit != domain.DefaultDeploymentRevisionHistoryLimit {
		t.Fatalf("expected default RevisionHistoryLimit=%d, got %d",
			domain.DefaultDeploymentRevisionHistoryLimit, res1.Deployment.RevisionHistoryLimit)
	}

	// 同幂等键 + 同 SpecHash 重放返回已存在 Deployment 且 noOp=true。
	replayRes, _, noOp, err := eng.ApplyCommand(seq+1, Command{
		Op:             OpCreateDeployment,
		Now:            base.Add(2 * time.Second),
		Deployment:     &dep1,
		IdempotencyKey: "k1",
		SpecHash:       "dep-hash-1",
	})
	if err != nil || !noOp || !replayRes.Replayed || replayRes.Deployment.ID != "shared-id" {
		t.Fatalf("expected deployment replay, got res=%+v noOp=%v err=%v", replayRes, noOp, err)
	}
	// 同幂等键 + 不同 SpecHash 返回 ErrIdempotencyConflict。
	if _, _, _, err := eng.ApplyCommand(seq+1, Command{
		Op:             OpCreateDeployment,
		Now:            base.Add(2 * time.Second),
		Deployment:     &dep1,
		IdempotencyKey: "k1",
		SpecHash:       "dep-hash-other",
	}); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict for deployment key k1, got %v", err)
	}

	// 2. 活跃同名拒绝（ErrDuplicateName），且 GetDeployment 支持 ID 优先、回退 Name。
	depDupName := dep1
	depDupName.ID = "dep-dup"
	if _, _, _, err := eng.ApplyCommand(seq+1, Command{
		Op:             OpCreateDeployment,
		Now:            base.Add(3 * time.Second),
		Deployment:     &depDupName,
		IdempotencyKey: "k2",
		SpecHash:       "dep-hash-2",
	}); !errors.Is(err, ErrDuplicateName) {
		t.Fatalf("expected ErrDuplicateName, got %v", err)
	}
	if gotByName, err := eng.GetDeployment("web"); err != nil || gotByName.ID != "shared-id" {
		t.Fatalf("GetDeployment by name failed: got=%+v err=%v", gotByName, err)
	}
	// 创建 ID 恰好等于 "web" 的另一 Deployment 时，GetDeployment("web") 必须优先精确匹配 ID。
	depShadow := domain.DeploymentRecord{
		ID:       "web",
		Name:     "api",
		Replicas: 1,
		Template: domain.ContainerSpec{
			Image:     "api:v1",
			Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 128, DiskMB: 64},
		},
	}
	shadowRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:         OpCreateDeployment,
		Now:        base.Add(3 * time.Second),
		Deployment: &depShadow,
	})
	if err != nil {
		t.Fatalf("create shadow deployment failed: %v", err)
	}
	if got, err := eng.GetDeployment("web"); err != nil || got.ID != "web" || got.Name != "api" {
		t.Fatalf("expected exact ID match precedence for GetDeployment(web), got=%+v err=%v", got, err)
	}
	if list := eng.ListDeployments(); len(list) != 2 || list[0].ID != "shared-id" || list[1].ID != "web" {
		t.Fatalf("expected deployments sorted by ID, got %+v", list)
	}

	// 3. 删除同名 Deployment 之外的测试：先验证单容器删除不会误墓碑化同 ID Deployment 的 "dep:k1"。
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:              OpFinalizeDeleteContainer,
		Now:             base.Add(4 * time.Second),
		ContainerID:     "shared-id",
		ExpectedVersion: 1,
	}); err != nil {
		t.Fatalf("finalize delete container shared-id failed: %v", err)
	}
	if _, _, noOp, err := eng.ApplyCommand(seq+1, Command{
		Op:             OpCreateDeployment,
		Now:            base.Add(4 * time.Second),
		Deployment:     &dep1,
		IdempotencyKey: "k1",
		SpecHash:       "dep-hash-1",
	}); err != nil || !noOp {
		t.Fatalf("deleting container with same ID must not tombstone dep:k1, got noOp=%v err=%v", noOp, err)
	}

	// 4. prepareCreateContainer 引用完整性：不存在或 Deleting==true 的 DeploymentID 必须拒绝。
	cMissingDep := makeTestContainer("c-miss-dep", 100, 128, 64)
	cMissingDep.DeploymentID = "no-such-dep"
	if _, _, _, err := eng.ApplyCommand(seq+1, Command{
		Op:        OpCreateContainer,
		Now:       base.Add(5 * time.Second),
		Container: &cMissingDep,
	}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing DeploymentID, got %v", err)
	}

	cValidDep := makeTestContainer("c-dep-1", 100, 128, 64)
	cValidDep.DeploymentID = "shared-id"
	cValidDep.DeploymentRevision = 1
	cValidDep.DeploymentSpecHash = "dep-spec-v1"
	cValidRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:        OpCreateContainer,
		Now:       base.Add(5 * time.Second),
		Container: &cValidDep,
	})
	if err != nil {
		t.Fatalf("create container referencing active deployment failed: %v", err)
	}
	if filtered := eng.ListContainers(ContainerFilter{DeploymentID: "shared-id"}); len(filtered) != 1 || filtered[0].ID != "c-dep-1" {
		t.Fatalf("expected ListContainers filtered by DeploymentID to return [c-dep-1], got %+v", filtered)
	}

	// 4b. OpUpdateContainer 不允许修改既有容器的 DeploymentID（防止跨 Deployment 越界归属或脱离级联删除）。
	cMutateDep := cloneContainer(cValidRes.Container)
	cMutateDep.DeploymentID = "other-dep"
	if _, _, _, err := eng.ApplyCommand(seq+1, Command{
		Op:              OpUpdateContainer,
		Now:             base.Add(5500 * time.Millisecond),
		ContainerID:     cValidRes.Container.ID,
		ExpectedVersion: cValidRes.Container.Version,
		NextContainer:   &cMutateDep,
	}); err == nil || err.Error() != "container deployment_id is immutable" {
		t.Fatalf("expected immutable deployment_id error, got %v", err)
	}
	cUnbindDep := cloneContainer(cValidRes.Container)
	cUnbindDep.DeploymentID = ""
	if _, _, _, err := eng.ApplyCommand(seq+1, Command{
		Op:              OpUpdateContainer,
		Now:             base.Add(5600 * time.Millisecond),
		ContainerID:     cValidRes.Container.ID,
		ExpectedVersion: cValidRes.Container.Version,
		NextContainer:   &cUnbindDep,
	}); err == nil || err.Error() != "container deployment_id is immutable" {
		t.Fatalf("expected immutable deployment_id error when clearing, got %v", err)
	}
	if cur, err := eng.GetContainer(cValidRes.Container.ID); err != nil || cur.DeploymentID != "shared-id" || cur.Version != cValidRes.Container.Version {
		t.Fatalf("container mutated after rejected deployment_id change: err=%v cur=%+v", err, cur)
	}

	// 5. prepareFinalizeDeleteDeployment 拒绝仍有关联容器的删除，且标记 Deleting 后禁止创建新容器。
	if _, _, _, err := eng.ApplyCommand(seq+1, Command{
		Op:              OpFinalizeDeleteDeployment,
		Now:             base.Add(6 * time.Second),
		DeploymentID:    "shared-id",
		ExpectedVersion: res1.Deployment.Version,
	}); !errors.Is(err, ErrDeploymentHasContainers) {
		t.Fatalf("expected ErrDeploymentHasContainers while child container exists, got %v", err)
	}

	depDeleting := res1.Deployment
	depDeleting.Deleting = true
	updRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:              OpUpdateDeployment,
		Now:             base.Add(7 * time.Second),
		DeploymentID:    "shared-id",
		ExpectedVersion: res1.Deployment.Version,
		Deployment:      &depDeleting,
	})
	if err != nil {
		t.Fatalf("mark deployment deleting failed: %v", err)
	}

	cBlocked := makeTestContainer("c-dep-blocked", 100, 128, 64)
	cBlocked.DeploymentID = "shared-id"
	if _, _, _, err := eng.ApplyCommand(seq+1, Command{
		Op:        OpCreateContainer,
		Now:       base.Add(8 * time.Second),
		Container: &cBlocked,
	}); !errors.Is(err, ErrDeploymentDeleting) {
		t.Fatalf("expected ErrDeploymentDeleting for container referencing deleting deployment, got %v", err)
	}

	// 6. 移除全部子容器后 FinalizeDeleteDeployment 成功：墓碑化 "dep:k1" 且允许同名重建。
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:              OpFinalizeDeleteContainer,
		Now:             base.Add(9 * time.Second),
		ContainerID:     cValidRes.Container.ID,
		ExpectedVersion: cValidRes.Container.Version,
	}); err != nil {
		t.Fatalf("finalize delete child container failed: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:              OpFinalizeDeleteDeployment,
		Now:             base.Add(10 * time.Second),
		DeploymentID:    "shared-id",
		ExpectedVersion: updRes.Deployment.Version,
	}); err != nil {
		t.Fatalf("finalize delete deployment failed: %v", err)
	}
	if _, err := eng.GetDeployment("shared-id"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected deleted deployment ErrNotFound, got %v", err)
	}
	if _, err := eng.GetDeployment("web"); err != nil {
		t.Fatalf("shadow deployment with ID=web should remain untouched, got %v", err)
	}
	// 同 "dep:k1" 重放必须报 ErrIdempotencyDeleted，防止延迟重试复活。
	if _, _, _, err := eng.ApplyCommand(seq+1, Command{
		Op:             OpCreateDeployment,
		Now:            base.Add(11 * time.Second),
		Deployment:     &dep1,
		IdempotencyKey: "k1",
		SpecHash:       "dep-hash-1",
	}); !errors.Is(err, ErrIdempotencyDeleted) {
		t.Fatalf("expected ErrIdempotencyDeleted after FinalizeDeleteDeployment, got %v", err)
	}
	// 删除后名称 "web" 可被新 Deployment 复用（使用新 ID 与新幂等键）。
	depReuse := dep1
	depReuse.ID = "dep-reused"
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:             OpCreateDeployment,
		Now:            base.Add(12 * time.Second),
		Deployment:     &depReuse,
		IdempotencyKey: "k-reuse",
		SpecHash:       "dep-hash-reuse",
	}); err != nil {
		t.Fatalf("expected name web reusable after finalize delete, got %v", err)
	}
	// 确认容器侧的 "k1" 幂等键仍未被 Deployment 删除误伤（仍为容器墓碑而非影响其他键，验证 dep-shadow 独立性）。
	if _, _, _, err := eng.ApplyCommand(seq+1, Command{
		Op:              OpFinalizeDeleteDeployment,
		Now:             base.Add(13 * time.Second),
		DeploymentID:    shadowRes.Deployment.ID,
		ExpectedVersion: shadowRes.Deployment.Version,
	}); err != nil {
		t.Fatalf("finalize delete shadow deployment failed: %v", err)
	}
	// 确认部署墓碑不会影响容器键 "k1" 的独立语义：容器 k1 之前已删所以是 ErrIdempotencyDeleted，再用另一容器键验证。
	cKeyCheck := makeTestContainer("c-key-check", 100, 128, 64)
	cKeyCheck.ID = "dep-reused" // 故意复用当前活跃 deployment 的 ID
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:             OpCreateContainer,
		Now:            base.Add(14 * time.Second),
		Container:      &cKeyCheck,
		IdempotencyKey: "k-reuse",
		SpecHash:       "ctr-reuse-hash",
	}); err != nil {
		t.Fatalf("container sharing id and raw key with active deployment failed: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:              OpFinalizeDeleteDeployment,
		Now:             base.Add(15 * time.Second),
		DeploymentID:    "dep-reused",
		ExpectedVersion: 1,
	}); err != nil {
		t.Fatalf("finalize delete dep-reused failed: %v", err)
	}
	// 容器侧同名键 "k-reuse" 必须仍可正常幂等重放，证明未受 "dep:k-reuse" 墓碑影响。
	cReplay, _, noOp, err := eng.ApplyCommand(seq+1, Command{
		Op:             OpCreateContainer,
		Now:            base.Add(16 * time.Second),
		Container:      &cKeyCheck,
		IdempotencyKey: "k-reuse",
		SpecHash:       "ctr-reuse-hash",
	})
	if err != nil || !noOp || !cReplay.Replayed || cReplay.Container.ID != "dep-reused" {
		t.Fatalf("deleting deployment dep-reused must not tombstone container key k-reuse, got res=%+v noOp=%v err=%v", cReplay, noOp, err)
	}
}

func TestEngineAssignEnforcesHardConstraintsAndClearsTaintEvictAfter(t *testing.T) {
	base := time.Date(2027, 1, 2, 14, 0, 0, 0, time.UTC)
	eng := NewStateEngine(16)
	var seq uint64
	nextSeq := func() uint64 {
		seq++
		return seq
	}

	mustUpsertNode := func(n domain.NodeRecord) {
		t.Helper()
		if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{Op: OpUpsertNode, Now: base, Node: &n}); err != nil {
			t.Fatalf("upsert node %s: %v", n.ID, err)
		}
	}

	nNoSched := makeTestNode("n-nosched", 2000, 2048, 1024)
	nNoSched.Taints = []domain.Taint{{Key: "gpu", Value: "true", Effect: domain.TaintEffectNoSchedule}}
	mustUpsertNode(nNoSched)

	nNoExec := makeTestNode("n-noexec", 2000, 2048, 1024)
	nNoExec.Taints = []domain.Taint{{Key: "maint", Effect: domain.TaintEffectNoExecute}}
	mustUpsertNode(nNoExec)

	nZoneA1 := makeTestNode("n-a1", 2000, 2048, 1024)
	nZoneA1.Labels = map[string]string{"zone": "a", "tier": "ssd"}
	mustUpsertNode(nZoneA1)

	nZoneA2 := makeTestNode("n-a2", 2000, 2048, 1024)
	nZoneA2.Labels = map[string]string{"zone": "a", "tier": "hdd"}
	mustUpsertNode(nZoneA2)

	nZoneB := makeTestNode("n-b", 2000, 2048, 1024)
	nZoneB.Labels = map[string]string{"zone": "b", "tier": "ssd"}
	mustUpsertNode(nZoneB)

	nNoZone := makeTestNode("n-nozone", 2000, 2048, 1024)
	nNoZone.Labels = map[string]string{"tier": "ssd"}
	mustUpsertNode(nNoZone)

	// 1. 准备一个运行在 n-a1 的活跃 peer 容器（label app=cache）。
	peer := makeTestContainer("peer-cache", 100, 128, 64)
	peer.Spec.Labels = map[string]string{"app": "cache"}
	peerRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{Op: OpCreateContainer, Now: base, Container: &peer})
	if err != nil {
		t.Fatalf("create peer: %v", err)
	}
	peerRes, _, _, err = eng.ApplyCommand(nextSeq(), Command{
		Op: OpAssignContainer, Now: base, ContainerID: peer.ID, NodeID: "n-a1", ExpectedVersion: peerRes.Container.Version,
	})
	if err != nil {
		t.Fatalf("assign peer: %v", err)
	}

	// 2. 硬性污点过滤（NoSchedule / 未容忍 NoExecute / 0 秒宽限 NoExecute）。
	zero := int64(0)
	thirty := int64(30)
	cTaint := makeTestContainer("c-taint", 100, 128, 64)
	cTaint.Spec.Tolerations = []domain.Toleration{{
		Key:               "maint",
		Operator:          domain.TolerationOpExists,
		Effect:            domain.TaintEffectNoExecute,
		TolerationSeconds: &zero,
	}}
	cTaintRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{Op: OpCreateContainer, Now: base, Container: &cTaint})
	if err != nil {
		t.Fatalf("create c-taint: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(seq+1, Command{
		Op: OpAssignContainer, Now: base, ContainerID: cTaint.ID, NodeID: "n-nosched", ExpectedVersion: cTaintRes.Container.Version,
	}); !errors.Is(err, ErrNodeNotSchedulable) {
		t.Fatalf("expected ErrNodeNotSchedulable on NoSchedule taint, got %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(seq+1, Command{
		Op: OpAssignContainer, Now: base, ContainerID: cTaint.ID, NodeID: "n-noexec", ExpectedVersion: cTaintRes.Container.Version,
	}); !errors.Is(err, ErrNodeNotSchedulable) {
		t.Fatalf("expected ErrNodeNotSchedulable on 0s NoExecute toleration, got %v", err)
	}

	cNoExecUntol := makeTestContainer("c-noexec-untol", 100, 128, 64)
	cNoExecRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{Op: OpCreateContainer, Now: base, Container: &cNoExecUntol})
	if err != nil {
		t.Fatalf("create c-noexec-untol: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(seq+1, Command{
		Op: OpAssignContainer, Now: base, ContainerID: cNoExecUntol.ID, NodeID: "n-noexec", ExpectedVersion: cNoExecRes.Container.Version,
	}); !errors.Is(err, ErrNodeNotSchedulable) {
		t.Fatalf("expected ErrNodeNotSchedulable on untolerated NoExecute taint, got %v", err)
	}

	// 3. 硬性 NodeAffinity.Required 过滤。
	cNA := makeTestContainer("c-na", 100, 128, 64)
	cNA.Spec.Affinity = &domain.AffinitySpec{
		NodeAffinity: &domain.NodeAffinitySpec{
			RequiredDuringScheduling: []domain.NodeSelectorTerm{{
				MatchExpressions: []domain.LabelSelectorRequirement{{
					Key: "tier", Operator: domain.LabelOpIn, Values: []string{"ssd"},
				}},
			}},
		},
	}
	cNARes, _, _, err := eng.ApplyCommand(nextSeq(), Command{Op: OpCreateContainer, Now: base, Container: &cNA})
	if err != nil {
		t.Fatalf("create c-na: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(seq+1, Command{
		Op: OpAssignContainer, Now: base, ContainerID: cNA.ID, NodeID: "n-a2", ExpectedVersion: cNARes.Container.Version,
	}); !errors.Is(err, ErrNodeNotSchedulable) {
		t.Fatalf("expected ErrNodeNotSchedulable on NodeAffinity mismatch, got %v", err)
	}

	// 4. 硬性 ContainerAffinity.Required（同 zone=a 且有 app=cache）。
	cAff := makeTestContainer("c-aff", 100, 128, 64)
	cAff.Spec.Affinity = &domain.AffinitySpec{
		ContainerAffinity: &domain.ContainerAffinityRule{
			RequiredDuringScheduling: []domain.ContainerAffinityTerm{{
				TopologyKey:   "zone",
				LabelSelector: domain.LabelSelector{MatchLabels: map[string]string{"app": "cache"}},
			}},
		},
	}
	cAffRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{Op: OpCreateContainer, Now: base, Container: &cAff})
	if err != nil {
		t.Fatalf("create c-aff: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(seq+1, Command{
		Op: OpAssignContainer, Now: base, ContainerID: cAff.ID, NodeID: "n-b", ExpectedVersion: cAffRes.Container.Version,
	}); !errors.Is(err, ErrNodeNotSchedulable) {
		t.Fatalf("expected ErrNodeNotSchedulable on ContainerAffinity mismatch (zone b), got %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(seq+1, Command{
		Op: OpAssignContainer, Now: base, ContainerID: cAff.ID, NodeID: "n-nozone", ExpectedVersion: cAffRes.Container.Version,
	}); !errors.Is(err, ErrNodeNotSchedulable) {
		t.Fatalf("expected ErrNodeNotSchedulable on missing topology key, got %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpAssignContainer, Now: base, ContainerID: cAff.ID, NodeID: "n-a2", ExpectedVersion: cAffRes.Container.Version,
	}); err != nil {
		t.Fatalf("expected ContainerAffinity match on n-a2 (zone a), got %v", err)
	}

	// 5. 硬性 ContainerAntiAffinity.Required（排斥同 zone 的 app=cache，同时迁移时排除候选容器自身）。
	cAnti := makeTestContainer("c-anti", 100, 128, 64)
	cAnti.Spec.Labels = map[string]string{"app": "cache"}
	cAnti.Spec.Affinity = &domain.AffinitySpec{
		ContainerAntiAffinity: &domain.ContainerAffinityRule{
			RequiredDuringScheduling: []domain.ContainerAffinityTerm{{
				TopologyKey:   "zone",
				LabelSelector: domain.LabelSelector{MatchLabels: map[string]string{"app": "cache"}},
			}},
		},
	}
	cAntiRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{Op: OpCreateContainer, Now: base, Container: &cAnti})
	if err != nil {
		t.Fatalf("create c-anti: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(seq+1, Command{
		Op: OpAssignContainer, Now: base, ContainerID: cAnti.ID, NodeID: "n-a2", ExpectedVersion: cAntiRes.Container.Version,
	}); !errors.Is(err, ErrNodeNotSchedulable) {
		t.Fatalf("expected ErrNodeNotSchedulable on ContainerAntiAffinity conflict (zone a), got %v", err)
	}
	cAntiRes, _, _, err = eng.ApplyCommand(nextSeq(), Command{
		Op: OpAssignContainer, Now: base, ContainerID: cAnti.ID, NodeID: "n-b", ExpectedVersion: cAntiRes.Container.Version,
	})
	if err != nil {
		t.Fatalf("expected ContainerAntiAffinity pass on n-b (zone b), got %v", err)
	}
	// 同节点重分配时必须排除 c-anti 自身，不得误判自己与自己冲突。
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpAssignContainer, Now: base, ContainerID: cAnti.ID, NodeID: "n-b", ExpectedVersion: cAntiRes.Container.Version,
	}); err != nil {
		t.Fatalf("self must be excluded in ContainerAntiAffinity on reassign, got %v", err)
	}

	// 6. TaintEvictAfter 清零不变量：经 prepareAssignContainer 或 prepareUpdateContainer(->Pending) 均自动置 nil。
	evictAt := base.Add(30 * time.Second)
	cEvict := makeTestContainer("c-evict", 100, 128, 64)
	cEvict.Spec.Tolerations = []domain.Toleration{{
		Key:               "maint",
		Operator:          domain.TolerationOpExists,
		Effect:            domain.TaintEffectNoExecute,
		TolerationSeconds: &thirty,
	}}
	cEvictRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{Op: OpCreateContainer, Now: base, Container: &cEvict})
	if err != nil {
		t.Fatalf("create c-evict: %v", err)
	}
	cEvictRes, _, _, err = eng.ApplyCommand(nextSeq(), Command{
		Op: OpAssignContainer, Now: base, ContainerID: cEvict.ID, NodeID: "n-noexec", ExpectedVersion: cEvictRes.Container.Version,
	})
	if err != nil {
		t.Fatalf("assign c-evict with 30s toleration failed: %v", err)
	}
	cWithTimer := cloneContainer(cEvictRes.Container)
	cWithTimer.ActualState = domain.ActualRunning
	cWithTimer.TaintEvictAfter = &evictAt
	cEvictRes, _, _, err = eng.ApplyCommand(nextSeq(), Command{
		Op: OpUpdateContainer, Now: base, ContainerID: cEvict.ID, ExpectedVersion: cEvictRes.Container.Version, NextContainer: &cWithTimer,
	})
	if err != nil || cEvictRes.Container.TaintEvictAfter == nil {
		t.Fatalf("expected TaintEvictAfter stored, got %+v err=%v", cEvictRes.Container.TaintEvictAfter, err)
	}
	// 路径 A：经 prepareAssignContainer 直接迁移到新节点 -> TaintEvictAfter 必须清零。
	cMigrated, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpAssignContainer, Now: base.Add(time.Second), ContainerID: cEvict.ID, NodeID: "n-b", ExpectedVersion: cEvictRes.Container.Version,
	})
	if err != nil || cMigrated.Container.TaintEvictAfter != nil {
		t.Fatalf("expected TaintEvictAfter cleared by prepareAssignContainer, got %v err=%v", cMigrated.Container.TaintEvictAfter, err)
	}
	// 路径 B：再次写入 TaintEvictAfter 后经 prepareUpdateContainer 转为 ActualPending -> 必须清零。
	cWithTimer2 := cloneContainer(cMigrated.Container)
	cWithTimer2.ActualState = domain.ActualRunning
	cWithTimer2.TaintEvictAfter = &evictAt
	cRunAgain, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpUpdateContainer, Now: base.Add(2 * time.Second), ContainerID: cEvict.ID, ExpectedVersion: cMigrated.Container.Version, NextContainer: &cWithTimer2,
	})
	if err != nil || cRunAgain.Container.TaintEvictAfter == nil {
		t.Fatalf("expected TaintEvictAfter set again, got %v err=%v", cRunAgain.Container.TaintEvictAfter, err)
	}
	cPending := cloneContainer(cRunAgain.Container)
	cPending.ActualState = domain.ActualPending
	cPendingRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpUpdateContainer, Now: base.Add(3 * time.Second), ContainerID: cEvict.ID, ExpectedVersion: cRunAgain.Container.Version, NextContainer: &cPending,
	})
	if err != nil || cPendingRes.Container.TaintEvictAfter != nil || cPendingRes.Container.NodeID != "" {
		t.Fatalf("expected Pending transition to clear NodeID and TaintEvictAfter, got node=%q evict=%v err=%v",
			cPendingRes.Container.NodeID, cPendingRes.Container.TaintEvictAfter, err)
	}
}

// TestStoreMigrateLegacyNodeLeaseAndDecoupledCAS 验证节点租约版本 LeaseVersion 与管理版本 Version 解耦：
// 1. 不含 lease_version 字段的历史快照可无损反序列化为 0；
// 2. OpHeartbeatNode 仅推进 LeaseVersion、保持 Version 不变，具备时钟回退保护、Offline 拒绝及 Unreachable 恢复（保留 Draining）；
// 3. OpUpdateNode 持心跳前的旧 Version 仍可提交，且不覆盖并发心跳/失联判定写入的租约字段与连通性；
// 4. OpMarkNodeUnreachable 严格校验 ExpectedLeaseVersion，发出独立 walOpMarkNodeUnreachable 审计类型且不修改管理版本 Version；
// 5. WAL 回放 walOpHeartbeatNode 与 walOpMarkNodeUnreachable 后，连通性、LeaseVersion 与 Version 在重启后保持一致。
func TestStoreMigrateLegacyNodeLeaseAndDecoupledCAS(t *testing.T) {
	base := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)

	// 1. 构造不含 lease_version 字段的历史 V1 快照 JSON 并恢复。
	legacySnapJSON := `{
		"last_seq": 5,
		"nodes": {
			"node-legacy": {
				"id": "node-legacy",
				"address": "127.0.0.1:9001",
				"connectivity": "Ready",
				"draining": false,
				"capacity": {"cpu_millis": 4000, "memory_mb": 4096, "disk_mb": 4096},
				"allocated": {"cpu_millis": 0, "memory_mb": 0, "disk_mb": 0},
				"port_range_start": 20000,
				"port_range_end": 20100,
				"lease_ttl": 5000000000,
				"last_heartbeat": "2027-01-02T12:00:00Z",
				"lease_expires_at": "2027-01-02T12:00:05Z",
				"version": 3
			}
		},
		"containers": {},
		"idempotency": {}
	}`
	var snap StateSnapshot
	if err := json.Unmarshal([]byte(legacySnapJSON), &snap); err != nil {
		t.Fatalf("unmarshal legacy snapshot: %v", err)
	}
	eng := NewStateEngine(32)
	eng.RestoreSnapshot(snap)

	legacyNode, err := eng.GetNode("node-legacy")
	if err != nil {
		t.Fatalf("GetNode node-legacy: %v", err)
	}
	if legacyNode.LeaseVersion != 0 || legacyNode.Version != 3 {
		t.Fatalf("expected legacy lease_version=0 version=3, got lease=%d version=%d",
			legacyNode.LeaseVersion, legacyNode.Version)
	}

	seq := eng.LastSeq()
	nextSeq := func() uint64 {
		seq++
		return seq
	}

	// 2. OpUpsertNode：新节点 LeaseVersion=0 归一化为 1；既有节点递增 LeaseVersion。
	newNode := makeTestNode("node-new", 2000, 2048, 1024)
	newNode.LastHeartbeat = base
	newNode.LeaseExpiresAt = base.Add(5 * time.Second)
	upRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{Op: OpUpsertNode, Now: base, Node: &newNode})
	if err != nil {
		t.Fatalf("upsert node-new: %v", err)
	}
	if upRes.Node.Version != 1 || upRes.Node.LeaseVersion != 1 {
		t.Fatalf("expected new node version=1 lease_version=1, got v=%d l=%d",
			upRes.Node.Version, upRes.Node.LeaseVersion)
	}
	upRes2, _, _, err := eng.ApplyCommand(nextSeq(), Command{Op: OpUpsertNode, Now: base.Add(time.Second), Node: &newNode})
	if err != nil {
		t.Fatalf("re-upsert node-new: %v", err)
	}
	if upRes2.Node.Version != 2 || upRes2.Node.LeaseVersion != 2 {
		t.Fatalf("expected re-upserted node version=2 lease_version=2, got v=%d l=%d",
			upRes2.Node.Version, upRes2.Node.LeaseVersion)
	}

	// 3. OpHeartbeatNode 仅递增 LeaseVersion，不修改 Version，且抵御时钟回退。
	preHB := legacyNode
	hb1Time := base.Add(2 * time.Second)
	hb1Exp := base.Add(7 * time.Second)
	hbRes1, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpHeartbeatNode, Now: hb1Time, NodeID: "node-legacy", LeaseExpiresAt: hb1Exp,
	})
	if err != nil {
		t.Fatalf("heartbeat 1: %v", err)
	}
	if hbRes1.Node.Version != preHB.Version || hbRes1.Node.LeaseVersion != 1 {
		t.Fatalf("heartbeat must keep Version=%d and bump LeaseVersion=1, got v=%d l=%d",
			preHB.Version, hbRes1.Node.Version, hbRes1.Node.LeaseVersion)
	}
	if hbRes1.Reclaimed {
		t.Fatalf("heartbeat on Ready node must not report Reclaimed=true")
	}

	// 时钟回退心跳不得将 LastHeartbeat / LeaseExpiresAt 倒拨。
	hbRes2, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpHeartbeatNode, Now: base.Add(1 * time.Second), NodeID: "node-legacy", LeaseExpiresAt: base.Add(4 * time.Second),
	})
	if err != nil {
		t.Fatalf("regressed heartbeat: %v", err)
	}
	if !hbRes2.Node.LastHeartbeat.Equal(hb1Time) || !hbRes2.Node.LeaseExpiresAt.Equal(hb1Exp) {
		t.Fatalf("expected clock regression defense to retain %s/%s, got %s/%s",
			hb1Time, hb1Exp, hbRes2.Node.LastHeartbeat, hbRes2.Node.LeaseExpiresAt)
	}
	if hbRes2.Node.Version != preHB.Version || hbRes2.Node.LeaseVersion != 2 {
		t.Fatalf("expected v=%d l=2 after heartbeat 2, got v=%d l=%d",
			preHB.Version, hbRes2.Node.Version, hbRes2.Node.LeaseVersion)
	}

	// 4. OpUpdateNode 持心跳前旧 Version 提交运维排空时必须成功，且不得覆盖更新后的心跳时间戳与 LeaseVersion。
	staleAdmin := cloneNode(preHB)
	staleAdmin.Draining = true
	admRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpUpdateNode, Now: base.Add(3 * time.Second),
		NodeID: "node-legacy", ExpectedVersion: preHB.Version, Node: &staleAdmin,
	})
	if err != nil {
		t.Fatalf("update node with pre-heartbeat Version should succeed: %v", err)
	}
	if !admRes.Node.Draining || admRes.Node.Version != preHB.Version+1 || admRes.Node.LeaseVersion != 2 {
		t.Fatalf("unexpected node after admin update: draining=%v v=%d l=%d",
			admRes.Node.Draining, admRes.Node.Version, admRes.Node.LeaseVersion)
	}
	if !admRes.Node.LastHeartbeat.Equal(hb1Time) || !admRes.Node.LeaseExpiresAt.Equal(hb1Exp) {
		t.Fatalf("admin update clobbered heartbeat timestamps: got %s/%s want %s/%s",
			admRes.Node.LastHeartbeat, admRes.Node.LeaseExpiresAt, hb1Time, hb1Exp)
	}

	// 5. OpMarkNodeUnreachable：过期前 no-op；过期版本拒绝；匹配版本标记失联且不动 Version。
	curLeaseVer := admRes.Node.LeaseVersion
	staleLeaseVer := curLeaseVer - 1
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpMarkNodeUnreachable, Now: hb1Exp.Add(time.Second),
		NodeID: "node-legacy", ExpectedLeaseVersion: &staleLeaseVer,
	}); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("expected ErrVersionConflict for stale ExpectedLeaseVersion, got %v", err)
	}
	if _, _, noOp, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpMarkNodeUnreachable, Now: hb1Exp,
		NodeID: "node-legacy", ExpectedLeaseVersion: &curLeaseVer,
	}); err != nil || !noOp {
		t.Fatalf("expected noOp when lease not yet expired, got noOp=%v err=%v", noOp, err)
	}
	unreachRes, unreachWAL, noOp, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpMarkNodeUnreachable, Now: hb1Exp.Add(time.Second),
		NodeID: "node-legacy", ExpectedLeaseVersion: &curLeaseVer,
	})
	if err != nil || noOp {
		t.Fatalf("mark node unreachable failed: noOp=%v err=%v", noOp, err)
	}
	if unreachWAL.Type != walOpMarkNodeUnreachable {
		t.Fatalf("expected wal record type %q, got %q", walOpMarkNodeUnreachable, unreachWAL.Type)
	}
	if unreachRes.Node.Connectivity != domain.NodeUnreachable || unreachRes.Node.Version != admRes.Node.Version || unreachRes.Node.LeaseVersion != curLeaseVer+1 {
		t.Fatalf("unexpected unreachable node: conn=%s v=%d (want %d) l=%d (want %d)",
			unreachRes.Node.Connectivity, unreachRes.Node.Version, admRes.Node.Version, unreachRes.Node.LeaseVersion, curLeaseVer+1)
	}

	// 5b. 模拟运维写在失联判定前读到 Ready，随后提交 UpdateNode：不得把 NodeUnreachable 误复活回 Ready。
	staleReadyAdmin := cloneNode(admRes.Node)
	staleReadyAdmin.Taints = []domain.Taint{{Key: "maint", Effect: domain.TaintEffectNoSchedule}}
	admAfterUnreach, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpUpdateNode, Now: hb1Exp.Add(2 * time.Second),
		NodeID: "node-legacy", ExpectedVersion: admRes.Node.Version, Node: &staleReadyAdmin,
	})
	if err != nil {
		t.Fatalf("admin taint update after unreachable should succeed: %v", err)
	}
	if admAfterUnreach.Node.Connectivity != domain.NodeUnreachable || len(admAfterUnreach.Node.Taints) != 1 || admAfterUnreach.Node.LeaseVersion != unreachRes.Node.LeaseVersion {
		t.Fatalf("admin update clobbered unreachable state: %+v", admAfterUnreach.Node)
	}

	// 6. 并发心跳将 Unreachable 恢复 Ready（保留 Draining）后，持有旧 Unreachable 快照的 UpdateNode 不得覆写回 Unreachable。
	staleUnreachAdmin := cloneNode(admAfterUnreach.Node)
	recRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpHeartbeatNode, Now: hb1Exp.Add(3 * time.Second),
		NodeID: "node-legacy", LeaseExpiresAt: hb1Exp.Add(8 * time.Second),
	})
	if err != nil || !recRes.Reclaimed || recRes.Node.Connectivity != domain.NodeReady || !recRes.Node.Draining {
		t.Fatalf("expected heartbeat recovery preserving Draining, got reclaimed=%v node=%+v err=%v",
			recRes.Reclaimed, recRes.Node, err)
	}
	staleUnreachAdmin.Taints = append(staleUnreachAdmin.Taints, domain.Taint{Key: "gpu", Value: "1", Effect: domain.TaintEffectNoSchedule})
	admAfterRec, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpUpdateNode, Now: hb1Exp.Add(4 * time.Second),
		NodeID: "node-legacy", ExpectedVersion: staleUnreachAdmin.Version, Node: &staleUnreachAdmin,
	})
	if err != nil {
		t.Fatalf("admin update with stale Unreachable snapshot should succeed: %v", err)
	}
	if admAfterRec.Node.Connectivity != domain.NodeReady || !admAfterRec.Node.LastHeartbeat.Equal(hb1Exp.Add(3*time.Second)) || admAfterRec.Node.LeaseVersion != recRes.Node.LeaseVersion {
		t.Fatalf("admin update clobbered recovered Ready heartbeat state: %+v", admAfterRec.Node)
	}

	// 7. RegisterNode 等显式推进 LastHeartbeat 的 UpdateNode 应同步推进 LeaseVersion。
	regRefresh := cloneNode(admAfterRec.Node)
	regRefresh.LastHeartbeat = hb1Exp.Add(10 * time.Second)
	regRefresh.LeaseExpiresAt = hb1Exp.Add(15 * time.Second)
	regRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpUpdateNode, Now: hb1Exp.Add(10 * time.Second),
		NodeID: "node-legacy", ExpectedVersion: admAfterRec.Node.Version, Node: &regRefresh,
	})
	if err != nil {
		t.Fatalf("register refresh update failed: %v", err)
	}
	if regRes.Node.LeaseVersion != admAfterRec.Node.LeaseVersion+1 || regRes.Node.Version != admAfterRec.Node.Version+1 {
		t.Fatalf("expected both LeaseVersion and Version incremented on register refresh, got v=%d l=%d",
			regRes.Node.Version, regRes.Node.LeaseVersion)
	}

	// 8. NodeOffline 拒绝心跳复活；未知节点返回 ErrNotFound。
	offlineNode := cloneNode(regRes.Node)
	offlineNode.Connectivity = domain.NodeOffline
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpUpdateNode, Now: hb1Exp.Add(11 * time.Second),
		NodeID: "node-legacy", ExpectedVersion: regRes.Node.Version, Node: &offlineNode,
	}); err != nil {
		t.Fatalf("mark offline: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpHeartbeatNode, Now: hb1Exp.Add(12 * time.Second),
		NodeID: "node-legacy", LeaseExpiresAt: hb1Exp.Add(17 * time.Second),
	}); !errors.Is(err, ErrNodeOffline) {
		t.Fatalf("expected ErrNodeOffline on offline heartbeat, got %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpHeartbeatNode, Now: hb1Exp.Add(12 * time.Second),
		NodeID: "missing-node", LeaseExpiresAt: hb1Exp.Add(17 * time.Second),
	}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound on missing node heartbeat, got %v", err)
	}

	// 9. 通过 *Store 验证 HeartbeatNode / MarkNodeUnreachable WAL 落盘与重启回放一致性。
	dir := t.TempDir()
	st, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 64})
	if err != nil {
		t.Fatalf("Open store: %v", err)
	}
	n := makeTestNode("w-wal", 1000, 1024, 1024)
	n.LastHeartbeat = base
	n.LeaseExpiresAt = base.Add(5 * time.Second)
	n, err = st.UpsertNode(n)
	if err != nil {
		t.Fatalf("UpsertNode w-wal: %v", err)
	}
	nHB, _, err := st.HeartbeatNode("w-wal", base.Add(2*time.Second), base.Add(7*time.Second))
	if err != nil {
		t.Fatalf("HeartbeatNode w-wal: %v", err)
	}
	if nHB.Version != n.Version || nHB.LeaseVersion != n.LeaseVersion+1 {
		t.Fatalf("store HeartbeatNode unexpected versions: before=(%d,%d) after=(%d,%d)",
			n.Version, n.LeaseVersion, nHB.Version, nHB.LeaseVersion)
	}
	nUnreach, changed, err := st.MarkNodeUnreachable("w-wal", nHB.LeaseVersion, base.Add(8*time.Second))
	if err != nil || !changed {
		t.Fatalf("store MarkNodeUnreachable failed: changed=%v err=%v", changed, err)
	}
	if nUnreach.Connectivity != domain.NodeUnreachable || nUnreach.Version != n.Version || nUnreach.LeaseVersion != nHB.LeaseVersion+1 {
		t.Fatalf("store MarkNodeUnreachable unexpected state: conn=%s versions=(%d,%d) want=(%s,%d,%d)",
			nUnreach.Connectivity, nUnreach.Version, nUnreach.LeaseVersion, domain.NodeUnreachable, n.Version, nHB.LeaseVersion+1)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close store: %v", err)
	}
	// 核验磁盘 WAL 中确实落盘了独立的 walOpMarkNodeUnreachable 记录类型，便于后续排障审计。
	wl, err := openWAL(filepath.Join(dir, walFileName))
	if err != nil {
		t.Fatalf("openWAL for audit check: %v", err)
	}
	walRecs, err := wl.replay()
	_ = wl.close()
	if err != nil {
		t.Fatalf("replay WAL for audit check: %v", err)
	}
	var sawHeartbeat, sawMarkUnreachable bool
	for _, r := range walRecs {
		if r.Type == walOpHeartbeatNode {
			sawHeartbeat = true
		}
		if r.Type == walOpMarkNodeUnreachable {
			sawMarkUnreachable = true
		}
	}
	if !sawHeartbeat || !sawMarkUnreachable {
		t.Fatalf("expected both %q and %q in WAL, got heartbeat=%v mark_unreachable=%v",
			walOpHeartbeatNode, walOpMarkNodeUnreachable, sawHeartbeat, sawMarkUnreachable)
	}
	st2, err := Open(StoreConfig{DataDir: dir, CompactThreshold: 64})
	if err != nil {
		t.Fatalf("Reopen store: %v", err)
	}
	defer st2.Close()
	got, err := st2.GetNode("w-wal")
	if err != nil {
		t.Fatalf("GetNode after reopen: %v", err)
	}
	if got.Connectivity != domain.NodeUnreachable || got.Version != n.Version || got.LeaseVersion != nUnreach.LeaseVersion {
		t.Fatalf("replayed node state mismatch: got=(%s,%d,%d) want=(%s,%d,%d)",
			got.Connectivity, got.Version, got.LeaseVersion, domain.NodeUnreachable, n.Version, nUnreach.LeaseVersion)
	}
}

// TestEngineClearsTaintEvictAfterOnStoppedAndFailedAndIsolatesLastEvictedAt 验证：
// 1. prepareUpdateContainer 在跃迁至 ActualStopped / ActualFailed 时同样清零 TaintEvictAfter；
// 2. LastEvictedNodeID / LastEvictedAt 在 Stopped/Failed/Assign/Running 等流转中保持不被清除，便于冷却期内多跳防抖；
// 3. cloneContainer 对 LastEvictedAt 执行独立深拷贝，修改入参或返回值指针不会污染状态机。
func TestEngineClearsTaintEvictAfterOnStoppedAndFailedAndIsolatesLastEvictedAt(t *testing.T) {
	base := time.Date(2027, 1, 2, 14, 0, 0, 0, time.UTC)
	eng := NewStateEngine(16)
	var seq uint64
	nextSeq := func() uint64 {
		seq++
		return seq
	}

	n1 := makeTestNode("node-1", 4000, 4096, 4096)
	n2 := makeTestNode("node-2", 4000, 4096, 4096)
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{Op: OpUpsertNode, Now: base, Node: &n1}); err != nil {
		t.Fatalf("upsert node-1: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{Op: OpUpsertNode, Now: base, Node: &n2}); err != nil {
		t.Fatalf("upsert node-2: %v", err)
	}

	for _, tc := range []struct {
		id         string
		finalState domain.ActualState
	}{
		{id: "c-stop", finalState: domain.ActualStopped},
		{id: "c-fail", finalState: domain.ActualFailed},
	} {
		t.Run(tc.id, func(t *testing.T) {
			c := makeTestContainer(tc.id, 100, 128, 64)
			res, _, _, err := eng.ApplyCommand(nextSeq(), Command{Op: OpCreateContainer, Now: base, Container: &c})
			if err != nil {
				t.Fatalf("create %s: %v", tc.id, err)
			}
			res, _, _, err = eng.ApplyCommand(nextSeq(), Command{
				Op: OpAssignContainer, Now: base, ContainerID: tc.id, NodeID: "node-1", ExpectedVersion: res.Container.Version,
			})
			if err != nil {
				t.Fatalf("assign %s: %v", tc.id, err)
			}

			evictAfter := base.Add(30 * time.Second)
			lastEvictedAt := base.Add(-5 * time.Second)
			running := cloneContainer(res.Container)
			running.ActualState = domain.ActualRunning
			running.TaintEvictAfter = &evictAfter
			running.LastEvictedNodeID = "node-2"
			running.LastEvictedAt = &lastEvictedAt
			res, _, _, err = eng.ApplyCommand(nextSeq(), Command{
				Op: OpUpdateContainer, Now: base.Add(time.Second), ContainerID: tc.id, ExpectedVersion: res.Container.Version, NextContainer: &running,
			})
			if err != nil {
				t.Fatalf("update running %s: %v", tc.id, err)
			}
			// 篡改入参与返回值指针，确认状态机内部副本完全隔离。
			lastEvictedAt = lastEvictedAt.Add(time.Hour)
			*res.Container.LastEvictedAt = res.Container.LastEvictedAt.Add(2 * time.Hour)
			gotRunning, err := eng.GetContainer(tc.id)
			if err != nil {
				t.Fatalf("get running %s: %v", tc.id, err)
			}
			wantEvictedAt := base.Add(-5 * time.Second)
			if gotRunning.LastEvictedAt == nil || !gotRunning.LastEvictedAt.Equal(wantEvictedAt) {
				t.Fatalf("LastEvictedAt mutated through pointer alias: got=%v want=%v", gotRunning.LastEvictedAt, wantEvictedAt)
			}

			// 转为 Stopped / Failed 后 TaintEvictAfter 必须清零，LastEvictedNodeID/LastEvictedAt 必须保留。
			ended := cloneContainer(gotRunning)
			ended.ActualState = tc.finalState
			endedRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
				Op: OpUpdateContainer, Now: base.Add(2 * time.Second), ContainerID: tc.id, ExpectedVersion: gotRunning.Version, NextContainer: &ended,
			})
			if err != nil {
				t.Fatalf("transition %s to %s: %v", tc.id, tc.finalState, err)
			}
			if endedRes.Container.TaintEvictAfter != nil {
				t.Fatalf("expected TaintEvictAfter cleared on %s, got %v", tc.finalState, endedRes.Container.TaintEvictAfter)
			}
			if endedRes.Container.LastEvictedNodeID != "node-2" || endedRes.Container.LastEvictedAt == nil || !endedRes.Container.LastEvictedAt.Equal(wantEvictedAt) {
				t.Fatalf("expected LastEvicted metadata preserved on %s, got node=%q at=%v",
					tc.finalState, endedRes.Container.LastEvictedNodeID, endedRes.Container.LastEvictedAt)
			}

			// 再次 AssignContainer 后 LastEvicted 元数据仍保持，便于冷却期内多跳防抖。
			reassigned, _, _, err := eng.ApplyCommand(nextSeq(), Command{
				Op: OpAssignContainer, Now: base.Add(3 * time.Second), ContainerID: tc.id, NodeID: "node-1", ExpectedVersion: endedRes.Container.Version,
			})
			if err != nil {
				t.Fatalf("reassign %s: %v", tc.id, err)
			}
			if reassigned.Container.LastEvictedNodeID != "node-2" || reassigned.Container.LastEvictedAt == nil || !reassigned.Container.LastEvictedAt.Equal(wantEvictedAt) {
				t.Fatalf("expected LastEvicted metadata preserved after AssignContainer, got node=%q at=%v",
					reassigned.Container.LastEvictedNodeID, reassigned.Container.LastEvictedAt)
			}
		})
	}
}

// TestStateEngineNamespaceIsolationAndQuota 验证多租户命名空间生命周期、跨命名空间 Deployment 名称与 ID 隔离、
// 幂等键分桶隔离、配额硬限制、RBAC 持久化校验与历史快照/WAL 兼容迁移。
func TestStateEngineNamespaceIsolationAndQuota(t *testing.T) {
	base := time.Date(2027, 1, 2, 18, 0, 0, 0, time.UTC)
	eng := NewStateEngine(64)
	var seq uint64
	nextSeq := func() uint64 {
		seq++
		return seq
	}

	// 1. 新建引擎自动播种 default 命名空间。
	defNS, err := eng.GetNamespace(domain.DefaultNamespace)
	if err != nil {
		t.Fatalf("expected default namespace seeded, got %v", err)
	}
	if defNS.Name != domain.DefaultNamespace || defNS.Version != 1 {
		t.Fatalf("unexpected default namespace: %+v", defNS)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:        OpUpsertNamespace,
		Now:       base,
		Namespace: &domain.NamespaceRecord{Name: domain.DefaultNamespace},
	}); !errors.Is(err, ErrDuplicateName) {
		t.Fatalf("expected ErrDuplicateName for duplicate default namespace, got %v", err)
	}

	// 拒绝非法命名空间名与负配额，禁止将 default 标记为删除中或物理删除。
	badQuota := domain.ResourceQuotaSpec{CPUMillis: -1}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:        OpUpsertNamespace,
		Now:       base,
		Namespace: &domain.NamespaceRecord{Name: "team-bad", HardQuota: &badQuota},
	}); err == nil {
		t.Fatal("expected error for negative quota")
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:        OpUpsertNamespace,
		Now:       base,
		Namespace: &domain.NamespaceRecord{Name: "Team/Bad"},
	}); err == nil {
		t.Fatal("expected error for invalid DNS namespace name")
	}
	delDefault := domain.CloneNamespaceRecord(defNS)
	delDefault.Deleting = true
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:              OpUpdateNamespace,
		Now:             base,
		ExpectedVersion: defNS.Version,
		Namespace:       &delDefault,
	}); !errors.Is(err, ErrCannotDeleteDefaultNamespace) {
		t.Fatalf("expected ErrCannotDeleteDefaultNamespace when marking default deleting, got %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:                  OpFinalizeDeleteNamespace,
		Now:                 base,
		DeleteNamespaceName: domain.DefaultNamespace,
		ExpectedVersion:     defNS.Version,
	}); !errors.Is(err, ErrCannotDeleteDefaultNamespace) {
		t.Fatalf("expected ErrCannotDeleteDefaultNamespace on finalize delete default, got %v", err)
	}

	// 2. 创建 team-a（带配额）与 team-a-2（验证前缀隔离，避免 "ns:team-a:" 误伤 "ns:team-a-2:"）。
	teamAQuota := domain.ResourceQuotaSpec{
		CPUMillis:      1000,
		MemoryMB:       1024,
		DiskMB:         2048,
		MaxContainers:  2,
		MaxDeployments: 1,
	}
	nsARes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:  OpUpsertNamespace,
		Now: base,
		Namespace: &domain.NamespaceRecord{
			Name:      "team-a",
			Labels:    map[string]string{"env": "prod"},
			HardQuota: &teamAQuota,
		},
	})
	if err != nil {
		t.Fatalf("create team-a: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:        OpUpsertNamespace,
		Now:       base,
		Namespace: &domain.NamespaceRecord{Name: "team-a-2"},
	}); err != nil {
		t.Fatalf("create team-a-2: %v", err)
	}

	// 3. Deployment 跨命名空间同名隔离、GetDeploymentInNamespace 与 MaxDeployments 配额。
	makeDep := func(id, ns, name string) domain.DeploymentRecord {
		return domain.DeploymentRecord{
			ID:        id,
			Namespace: ns,
			Name:      name,
			Replicas:  1,
			Template: domain.ContainerSpec{
				Image:     "nginx:1.25",
				Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 128, DiskMB: 64},
			},
		}
	}
	depDef := makeDep("dep-def-1", "", "web")
	depDefRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateDeployment, Now: base, Deployment: &depDef, IdempotencyKey: "same-dep-key", SpecHash: "h1",
	})
	if err != nil || depDefRes.Deployment.Namespace != domain.DefaultNamespace {
		t.Fatalf("create default dep web: res=%+v err=%v", depDefRes.Deployment, err)
	}
	depA := makeDep("dep-a-1", "team-a", "web")
	depARes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateDeployment, Now: base, Deployment: &depA, IdempotencyKey: "same-dep-key", SpecHash: "h1",
	})
	if err != nil {
		t.Fatalf("create team-a dep web with same name/key should succeed: %v", err)
	}
	// 同命名空间重名拒绝。
	depADup := makeDep("dep-a-2", "team-a", "web")
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateDeployment, Now: base, Deployment: &depADup,
	}); !errors.Is(err, ErrDuplicateName) {
		t.Fatalf("expected ErrDuplicateName for duplicate deployment in team-a, got %v", err)
	}
	// team-a MaxDeployments=1，不同名也应触发 ErrQuotaExceeded。
	depAOver := makeDep("dep-a-over", "team-a", "api")
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateDeployment, Now: base, Deployment: &depAOver,
	}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("expected ErrQuotaExceeded for team-a deployments, got %v", err)
	}
	// 跨命名空间查询隔离。
	if got, err := eng.GetDeployment("web"); err != nil || got.ID != "dep-def-1" {
		t.Fatalf("GetDeployment(web) should resolve default dep-def-1, got %+v err=%v", got, err)
	}
	if got, err := eng.GetDeploymentInNamespace("team-a", "web"); err != nil || got.ID != "dep-a-1" {
		t.Fatalf("GetDeploymentInNamespace(team-a, web) failed: %+v err=%v", got, err)
	}
	if _, err := eng.GetDeploymentInNamespace("default", "dep-a-1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for cross-namespace ID lookup, got %v", err)
	}
	if got := eng.ListDeploymentsFiltered(DeploymentFilter{Namespace: "team-a"}); len(got) != 1 || got[0].ID != "dep-a-1" {
		t.Fatalf("ListDeploymentsFiltered(team-a) unexpected: %+v", got)
	}

	// 禁止原地篡改 Deployment.Namespace。
	mutDep := depARes.Deployment
	mutDep.Namespace = "default"
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpUpdateDeployment, Now: base, DeploymentID: depARes.Deployment.ID, ExpectedVersion: depARes.Deployment.Version, Deployment: &mutDep,
	}); err == nil {
		t.Fatal("expected error when mutating deployment namespace")
	}

	// 4. 容器引用完整性、命名空间幂等键隔离与三维/数量配额守卫。
	missingNSCtr := makeTestContainer("c-missing-ns", 100, 128, 64)
	missingNSCtr.Namespace = "no-such-ns"
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{Op: OpCreateContainer, Now: base, Container: &missingNSCtr}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing namespace, got %v", err)
	}
	crossDepCtr := makeTestContainer("c-cross-dep", 100, 128, 64)
	crossDepCtr.Namespace = "default"
	crossDepCtr.DeploymentID = "dep-a-1"
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{Op: OpCreateContainer, Now: base, Container: &crossDepCtr}); err == nil {
		t.Fatal("expected error when container references deployment in another namespace")
	}

	cDef := makeTestContainer("c-def-1", 400, 256, 256)
	cDefRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateContainer, Now: base, Container: &cDef, IdempotencyKey: "same-ctr-key", SpecHash: "hc",
	})
	if err != nil || cDefRes.Container.Namespace != domain.DefaultNamespace {
		t.Fatalf("create default ctr: %+v err=%v", cDefRes.Container, err)
	}
	cA1 := makeTestContainer("c-a-1", 600, 512, 1024)
	cA1.Namespace = "team-a"
	cA1.DeploymentID = "dep-a-1"
	cA1Res, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateContainer, Now: base, Container: &cA1, IdempotencyKey: "same-ctr-key", SpecHash: "hc",
	})
	if err != nil {
		t.Fatalf("create team-a ctr with same idempotency key should succeed: %v", err)
	}
	cA2Prefix := makeTestContainer("c-a2-1", 100, 128, 64)
	cA2Prefix.Namespace = "team-a-2"
	cA2PrefixRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateContainer, Now: base, Container: &cA2Prefix, IdempotencyKey: "same-ctr-key", SpecHash: "hc",
	})
	if err != nil {
		t.Fatalf("create team-a-2 ctr should succeed: %v", err)
	}

	// 校验配额拒绝 CPU / Memory / Disk / MaxContainers，且 DesiredDeleted 不计入已用配额。
	cAOverCPU := makeTestContainer("c-a-cpu", 500, 128, 128)
	cAOverCPU.Namespace = "team-a"
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{Op: OpCreateContainer, Now: base, Container: &cAOverCPU}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("expected ErrQuotaExceeded for CPU, got %v", err)
	}
	cAOverMem := makeTestContainer("c-a-mem", 100, 600, 128)
	cAOverMem.Namespace = "team-a"
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{Op: OpCreateContainer, Now: base, Container: &cAOverMem}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("expected ErrQuotaExceeded for Memory, got %v", err)
	}
	cAOverDisk := makeTestContainer("c-a-disk", 100, 128, 1200)
	cAOverDisk.Namespace = "team-a"
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{Op: OpCreateContainer, Now: base, Container: &cAOverDisk}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("expected ErrQuotaExceeded for Disk, got %v", err)
	}
	// 创建第 2 个合规容器占满 MaxContainers=2。
	cA2 := makeTestContainer("c-a-2", 400, 512, 1024)
	cA2.Namespace = "team-a"
	cA2Res, _, _, err := eng.ApplyCommand(nextSeq(), Command{Op: OpCreateContainer, Now: base, Container: &cA2})
	if err != nil {
		t.Fatalf("create c-a-2 fitting exact quota should succeed: %v", err)
	}
	cA3 := makeTestContainer("c-a-3", 0, 0, 0)
	cA3.Namespace = "team-a"
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{Op: OpCreateContainer, Now: base, Container: &cA3}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("expected ErrQuotaExceeded for MaxContainers, got %v", err)
	}
	// 将 c-a-2 置为 DesiredDeleted 后不再占用配额，0 资源容器应可创建。
	delCA2 := cloneContainer(cA2Res.Container)
	delCA2.DesiredState = domain.DesiredDeleted
	cA2Res, _, _, err = eng.ApplyCommand(nextSeq(), Command{
		Op: OpUpdateContainer, Now: base, ContainerID: cA2Res.Container.ID, ExpectedVersion: cA2Res.Container.Version, NextContainer: &delCA2,
	})
	if err != nil {
		t.Fatalf("mark c-a-2 DesiredDeleted: %v", err)
	}
	cA3Res, _, _, err := eng.ApplyCommand(nextSeq(), Command{Op: OpCreateContainer, Now: base, Container: &cA3})
	if err != nil {
		t.Fatalf("expected creation allowed after existing container marked DesiredDeleted, got %v", err)
	}
	// 禁止原地篡改 Container.Namespace。
	mutCtr := cloneContainer(cA3Res.Container)
	mutCtr.Namespace = "default"
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpUpdateContainer, Now: base, ContainerID: cA3Res.Container.ID, ExpectedVersion: cA3Res.Container.Version, NextContainer: &mutCtr,
	}); err == nil {
		t.Fatal("expected error when mutating container namespace")
	}

	// 验证删除 default 容器仅墓碑化 default 幂等键，不影响 team-a / team-a-2。
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpFinalizeDeleteContainer, Now: base, ContainerID: cDefRes.Container.ID, ExpectedVersion: cDefRes.Container.Version,
	}); err != nil {
		t.Fatalf("delete default ctr: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateContainer, Now: base, Container: &cDef, IdempotencyKey: "same-ctr-key", SpecHash: "hc",
	}); !errors.Is(err, ErrIdempotencyDeleted) {
		t.Fatalf("expected ErrIdempotencyDeleted in default, got %v", err)
	}
	if replayA, _, noOp, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateContainer, Now: base, Container: &cA1, IdempotencyKey: "same-ctr-key", SpecHash: "hc",
	}); err != nil || !noOp || !replayA.Replayed || replayA.Container.ID != cA1Res.Container.ID {
		t.Fatalf("expected team-a idempotency intact after default delete, got res=%+v noOp=%v err=%v", replayA, noOp, err)
	}
	if replayA2, _, noOp, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateContainer, Now: base, Container: &cA2Prefix, IdempotencyKey: "same-ctr-key", SpecHash: "hc",
	}); err != nil || !noOp || !replayA2.Replayed || replayA2.Container.ID != cA2PrefixRes.Container.ID {
		t.Fatalf("expected team-a-2 idempotency intact, got res=%+v noOp=%v err=%v", replayA2, noOp, err)
	}

	// 删除 default deployment 仅墓碑化 default dep: 键，不影响 team-a。
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpFinalizeDeleteDeployment, Now: base, DeploymentID: depDefRes.Deployment.ID, ExpectedVersion: depDefRes.Deployment.Version,
	}); err != nil {
		t.Fatalf("delete default dep: %v", err)
	}
	if replayDepA, _, noOp, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateDeployment, Now: base, Deployment: &depA, IdempotencyKey: "same-dep-key", SpecHash: "h1",
	}); err != nil || !noOp || !replayDepA.Replayed || replayDepA.Deployment.ID != depARes.Deployment.ID {
		t.Fatalf("expected team-a deployment idempotency intact, got res=%+v noOp=%v err=%v", replayDepA, noOp, err)
	}

	// 回滚 default 未调度容器仅删除 default 键，不影响 team-a 同名幂等键。
	cDefRB := makeTestContainer("c-def-rb", 50, 64, 32)
	cDefRBRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateContainer, Now: base, Container: &cDefRB, IdempotencyKey: "rb-key", SpecHash: "hrb",
	})
	if err != nil {
		t.Fatalf("create default rollback ctr: %v", err)
	}
	cARB := makeTestContainer("c-a2-rb", 50, 64, 32)
	cARB.Namespace = "team-a-2"
	cARBRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateContainer, Now: base, Container: &cARB, IdempotencyKey: "rb-key", SpecHash: "hrb",
	})
	if err != nil {
		t.Fatalf("create team-a-2 rollback ctr: %v", err)
	}
	if rbRes, _, noOp, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpRollbackUnscheduledContainer, Now: base, ContainerID: cDefRBRes.Container.ID, ExpectedVersion: cDefRBRes.Container.Version,
	}); err != nil || noOp || !rbRes.Reclaimed {
		t.Fatalf("rollback default ctr failed: res=%+v noOp=%v err=%v", rbRes, noOp, err)
	}
	if replayARB, _, noOp, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateContainer, Now: base, Container: &cARB, IdempotencyKey: "rb-key", SpecHash: "hrb",
	}); err != nil || !noOp || !replayARB.Replayed || replayARB.Container.ID != cARBRes.Container.ID {
		t.Fatalf("expected team-a-2 rb-key intact after default rollback, got res=%+v noOp=%v err=%v", replayARB, noOp, err)
	}

	// 4b. 保留幂等前缀、畸形命名空间与跨命名空间命中兜底：阻止伪造前缀碰撞、探测 Deployment 分桶与跨区重放泄漏。
	cForgeNS := makeTestContainer("c-forge-ns", 10, 16, 16)
	if res, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateContainer, Now: base, Container: &cForgeNS, IdempotencyKey: "ns:team-a:same-ctr-key", SpecHash: "hc",
	}); err == nil || res.Replayed || errors.Is(err, ErrIdempotencyConflict) || errors.Is(err, ErrIdempotencyDeleted) {
		t.Fatalf("expected default container with ns: prefix rejected, got res=%+v err=%v", res, err)
	}
	cForgeDep := makeTestContainer("c-forge-dep", 10, 16, 16)
	if res, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateContainer, Now: base, Container: &cForgeDep, IdempotencyKey: "dep:same-dep-key", SpecHash: "h1",
	}); err == nil || res.Replayed || errors.Is(err, ErrIdempotencyConflict) || errors.Is(err, ErrIdempotencyDeleted) {
		t.Fatalf("expected default container with dep: prefix rejected, got res=%+v err=%v", res, err)
	}
	cTeamAForgedDep := makeTestContainer("c-a-forge-dep", 10, 16, 16)
	cTeamAForgedDep.Namespace = "team-a"
	for _, badKey := range []string{"dep:same-dep-key", "ns:team-a-2:same-ctr-key"} {
		if res, _, _, err := eng.ApplyCommand(nextSeq(), Command{
			Op: OpCreateContainer, Now: base, Container: &cTeamAForgedDep, IdempotencyKey: badKey, SpecHash: "h1",
		}); err == nil || res.Replayed || errors.Is(err, ErrIdempotencyConflict) || errors.Is(err, ErrIdempotencyDeleted) {
			t.Fatalf("expected team-a container with reserved key %q rejected, got res=%+v err=%v", badKey, res, err)
		}
	}
	for _, ns := range []string{"default", "team-a"} {
		for _, badKey := range []string{"dep:same-dep-key", "ns:team-a:same-ctr-key"} {
			dForge := makeDep("d-forge-"+ns+"-"+badKey, ns, "forge-dep")
			if res, _, _, err := eng.ApplyCommand(nextSeq(), Command{
				Op: OpCreateDeployment, Now: base, Deployment: &dForge, IdempotencyKey: badKey, SpecHash: "h1",
			}); err == nil || res.Replayed || errors.Is(err, ErrIdempotencyConflict) || errors.Is(err, ErrIdempotencyDeleted) {
				t.Fatalf("expected %s deployment with reserved key %q rejected, got res=%+v err=%v", ns, badKey, res, err)
			}
		}
	}
	// 畸形命名空间 "team-a:dep" 若未在幂等查表前校验，会拼接成 "ns:team-a:dep:same-dep-key" 探测 team-a 部署分桶并返回 ErrIdempotencyConflict。
	cMalformedNS := makeTestContainer("c-malformed-ns", 10, 16, 16)
	cMalformedNS.Namespace = "team-a:dep"
	if res, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateContainer, Now: base, Container: &cMalformedNS, IdempotencyKey: "same-dep-key", SpecHash: "wrong-hash",
	}); err == nil || res.Replayed || errors.Is(err, ErrIdempotencyConflict) || errors.Is(err, ErrIdempotencyDeleted) {
		t.Fatalf("expected malformed namespace container rejected before idempotency lookup, got res=%+v err=%v", res, err)
	}
	dMalformedNS := makeDep("d-malformed-ns", "team-a:dep", "probe-dep")
	if res, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateDeployment, Now: base, Deployment: &dMalformedNS, IdempotencyKey: "same-dep-key", SpecHash: "wrong-hash",
	}); err == nil || res.Replayed || errors.Is(err, ErrIdempotencyConflict) || errors.Is(err, ErrIdempotencyDeleted) {
		t.Fatalf("expected malformed namespace deployment rejected before idempotency lookup, got res=%+v err=%v", res, err)
	}
	// 纵深防御：模拟异常快照导致幂等索引指向其他命名空间记录时，禁止重放或经由 ErrIdempotencyConflict 泄漏哈希。
	eng.idempotency["corrupt-ctr-key"] = domain.IdempotencyRecord{
		Key: "corrupt-ctr-key", SpecHash: "h-corrupt", ContainerID: cA1Res.Container.ID, CreatedAt: base,
	}
	eng.idempotency[deploymentIdempotencyPrefix+"corrupt-dep-key"] = domain.IdempotencyRecord{
		Key: deploymentIdempotencyPrefix + "corrupt-dep-key", SpecHash: "h-corrupt", ContainerID: depARes.Deployment.ID, CreatedAt: base,
	}
	defer func() {
		delete(eng.idempotency, "corrupt-ctr-key")
		delete(eng.idempotency, deploymentIdempotencyPrefix+"corrupt-dep-key")
	}()
	cCrossReplay := makeTestContainer("c-cross-replay", 10, 16, 16)
	for _, hash := range []string{"h-corrupt", "other-hash"} {
		if res, _, _, err := eng.ApplyCommand(nextSeq(), Command{
			Op: OpCreateContainer, Now: base, Container: &cCrossReplay, IdempotencyKey: "corrupt-ctr-key", SpecHash: hash,
		}); err == nil || res.Replayed || errors.Is(err, ErrIdempotencyConflict) {
			t.Fatalf("expected cross-namespace container idempotency hit rejected for hash=%q, got res=%+v err=%v", hash, res, err)
		}
	}
	dCrossReplay := makeDep("d-cross-replay", "default", "cross-replay-dep")
	for _, hash := range []string{"h-corrupt", "other-hash"} {
		if res, _, _, err := eng.ApplyCommand(nextSeq(), Command{
			Op: OpCreateDeployment, Now: base, Deployment: &dCrossReplay, IdempotencyKey: "corrupt-dep-key", SpecHash: hash,
		}); err == nil || res.Replayed || errors.Is(err, ErrIdempotencyConflict) {
			t.Fatalf("expected cross-namespace deployment idempotency hit rejected for hash=%q, got res=%+v err=%v", hash, res, err)
		}
	}

	// 5. Role / RoleBinding Apply（按 scoped key upsert、保留 ID 递增 Version）与非法校验。
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:  OpApplyRole,
		Now: base,
		Role: &domain.RoleRecord{
			Name:          "bad-cluster-role",
			Namespace:     "team-a",
			IsClusterRole: true,
			Rules:         []domain.PolicyRule{{Resources: []string{"nodes"}, Verbs: []string{"get"}}},
		},
	}); err == nil {
		t.Fatal("expected error for cluster role with non-empty namespace")
	}
	cRoleRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:  OpApplyRole,
		Now: base,
		Role: &domain.RoleRecord{
			ID:            "cr-admin",
			Name:          "cluster-admin",
			IsClusterRole: true,
			Rules:         []domain.PolicyRule{{Resources: []string{"*"}, Verbs: []string{"*"}}},
		},
	})
	if err != nil || cRoleRes.Role.Version != 1 {
		t.Fatalf("apply cluster role: %+v err=%v", cRoleRes.Role, err)
	}
	nsRoleRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:  OpApplyRole,
		Now: base,
		Role: &domain.RoleRecord{
			Namespace: "team-a",
			Name:      "dev",
			Rules:     []domain.PolicyRule{{Resources: []string{"containers"}, Verbs: []string{"get", "list"}}},
		},
	})
	if err != nil || nsRoleRes.Role.ID == "" || nsRoleRes.Role.Version != 1 {
		t.Fatalf("apply namespaced role: %+v err=%v", nsRoleRes.Role, err)
	}
	// 不传 ID 再次按 (isCluster, ns, name) Apply 必须保留原 ID 并递增 Version。
	nsRoleUpd, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:  OpApplyRole,
		Now: base.Add(time.Second),
		Role: &domain.RoleRecord{
			Namespace: "team-a",
			Name:      "dev",
			Rules:     []domain.PolicyRule{{Resources: []string{"containers"}, Verbs: []string{"*"}}},
		},
	})
	if err != nil || nsRoleUpd.Role.ID != nsRoleRes.Role.ID || nsRoleUpd.Role.Version != 2 {
		t.Fatalf("upsert role should preserve ID=%s and bump Version=2, got %+v err=%v", nsRoleRes.Role.ID, nsRoleUpd.Role, err)
	}
	// 相同 (isCluster, ns, name) 与不同显式 ID 冲突应拒绝。
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:  OpApplyRole,
		Now: base,
		Role: &domain.RoleRecord{
			ID:        "conflict-id",
			Namespace: "team-a",
			Name:      "dev",
			Rules:     []domain.PolicyRule{{Resources: []string{"containers"}, Verbs: []string{"get"}}},
		},
	}); !errors.Is(err, ErrDuplicateName) {
		t.Fatalf("expected ErrDuplicateName on role ID/name conflict, got %v", err)
	}

	nsRBRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:  OpApplyRoleBinding,
		Now: base,
		RoleBinding: &domain.RoleBindingRecord{
			Namespace: "team-a",
			Name:      "dev-binding",
			RoleRef:   "dev",
			Subjects:  []domain.SubjectRef{{Kind: domain.SubjectUser, Name: "alice"}},
		},
	})
	if err != nil || nsRBRes.RoleBinding.Version != 1 {
		t.Fatalf("apply namespaced role binding: %+v err=%v", nsRBRes.RoleBinding, err)
	}
	nsRBUpd, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:  OpApplyRoleBinding,
		Now: base.Add(time.Second),
		RoleBinding: &domain.RoleBindingRecord{
			Namespace: "team-a",
			Name:      "dev-binding",
			RoleRef:   "dev",
			Subjects:  []domain.SubjectRef{{Kind: domain.SubjectGroup, Name: "team-a-devs"}},
		},
	})
	if err != nil || nsRBUpd.RoleBinding.ID != nsRBRes.RoleBinding.ID || nsRBUpd.RoleBinding.Version != 2 {
		t.Fatalf("upsert role binding should preserve ID=%s and bump Version=2, got %+v err=%v", nsRBRes.RoleBinding.ID, nsRBUpd.RoleBinding, err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:  OpApplyRoleBinding,
		Now: base,
		RoleBinding: &domain.RoleBindingRecord{
			ID:        "conflict-rb-id",
			Namespace: "team-a",
			Name:      "dev-binding",
			RoleRef:   "dev",
			Subjects:  []domain.SubjectRef{{Kind: domain.SubjectUser, Name: "alice"}},
		},
	}); !errors.Is(err, ErrDuplicateName) {
		t.Fatalf("expected ErrDuplicateName on role binding ID/name conflict, got %v", err)
	}
	cRBRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:  OpApplyRoleBinding,
		Now: base,
		RoleBinding: &domain.RoleBindingRecord{
			ID:               "crb-admin",
			Name:             "admins",
			RoleRef:          "cluster-admin",
			RoleIsCluster:    true,
			IsClusterBinding: true,
			Subjects:         []domain.SubjectRef{{Kind: domain.SubjectUser, Name: "root"}},
		},
	})
	if err != nil || cRBRes.RoleBinding.Version != 1 {
		t.Fatalf("apply cluster role binding: %+v err=%v", cRBRes.RoleBinding, err)
	}

	// 6. 删除非空命名空间被 ErrNamespaceNotEmpty 拦截；标记 Deleting 后拒绝新建容器/部署/角色；清空资源后级联清理本命名空间 RBAC，保留集群 RBAC。
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpFinalizeDeleteNamespace, Now: base, DeleteNamespaceName: "team-a", ExpectedVersion: nsARes.Namespace.Version,
	}); !errors.Is(err, ErrNamespaceNotEmpty) {
		t.Fatalf("expected ErrNamespaceNotEmpty for team-a, got %v", err)
	}
	delNSA := domain.CloneNamespaceRecord(nsARes.Namespace)
	delNSA.Deleting = true
	nsADelRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpUpdateNamespace, Now: base, ExpectedVersion: nsARes.Namespace.Version, Namespace: &delNSA,
	})
	if err != nil || !nsADelRes.Namespace.Deleting {
		t.Fatalf("mark team-a deleting failed: res=%+v err=%v", nsADelRes.Namespace, err)
	}
	nsARes = nsADelRes
	cInDelNS := makeTestContainer("c-in-del-ns", 10, 16, 16)
	cInDelNS.Namespace = "team-a"
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{Op: OpCreateContainer, Now: base, Container: &cInDelNS}); err == nil {
		t.Fatal("expected error creating container in deleting namespace")
	}
	dInDelNS := makeDep("d-in-del-ns", "team-a", "blocked")
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{Op: OpCreateDeployment, Now: base, Deployment: &dInDelNS}); err == nil {
		t.Fatal("expected error creating deployment in deleting namespace")
	}
	// 删除中的命名空间必须在幂等查表前被拦截，防止已进入删除流程的租户继续通过重放响应。
	if res, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateContainer, Now: base, Container: &cA1, IdempotencyKey: "same-ctr-key", SpecHash: "hc",
	}); err == nil || res.Replayed {
		t.Fatalf("expected deleting namespace check before container idempotency replay, got res=%+v err=%v", res, err)
	}
	if res, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateDeployment, Now: base, Deployment: &depA, IdempotencyKey: "same-dep-key", SpecHash: "h1",
	}); err == nil || res.Replayed {
		t.Fatalf("expected deleting namespace check before deployment idempotency replay, got res=%+v err=%v", res, err)
	}
	for _, ctr := range eng.ListContainers(ContainerFilter{Namespace: "team-a"}) {
		if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
			Op: OpFinalizeDeleteContainer, Now: base, ContainerID: ctr.ID, ExpectedVersion: ctr.Version,
		}); err != nil {
			t.Fatalf("cleanup team-a ctr %s: %v", ctr.ID, err)
		}
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpFinalizeDeleteDeployment, Now: base, DeploymentID: depARes.Deployment.ID, ExpectedVersion: depARes.Deployment.Version,
	}); err != nil {
		t.Fatalf("cleanup team-a dep: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpFinalizeDeleteNamespace, Now: base, DeleteNamespaceName: "team-a", ExpectedVersion: nsARes.Namespace.Version,
	}); err != nil {
		t.Fatalf("finalize delete empty team-a should succeed: %v", err)
	}
	if _, err := eng.GetNamespace("team-a"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected team-a removed, got %v", err)
	}
	if _, err := eng.GetRole(nsRoleRes.Role.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected team-a role cascaded away, got %v", err)
	}
	if _, err := eng.GetRoleBinding(nsRBRes.RoleBinding.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected team-a role binding cascaded away, got %v", err)
	}
	if _, err := eng.GetRole(cRoleRes.Role.ID); err != nil {
		t.Fatalf("cluster role must remain after namespace delete: %v", err)
	}
	if _, err := eng.GetRoleBinding(cRBRes.RoleBinding.ID); err != nil {
		t.Fatalf("cluster role binding must remain after namespace delete: %v", err)
	}

	// 7. 事件过滤：保留空 Namespace 作为集群事件，不混入 tenant 过滤。
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpAppendEvent, Now: base, Event: &domain.EventRecord{Reason: "NodeReady", ResourceKind: "Node", ResourceID: "n1"},
	}); err != nil {
		t.Fatalf("append cluster event: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpAppendEvent, Now: base, Event: &domain.EventRecord{Namespace: "default", Reason: "Created", ResourceKind: "Container", ResourceID: "c1"},
	}); err != nil {
		t.Fatalf("append default event: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpAppendEvent, Now: base, Event: &domain.EventRecord{Namespace: "team-a-2", Reason: "Created", ResourceKind: "Container", ResourceID: "c2"},
	}); err != nil {
		t.Fatalf("append team-a-2 event: %v", err)
	}
	if all := eng.ListEvents(EventFilter{}); len(all) != 3 || all[0].Namespace != "" {
		t.Fatalf("empty EventFilter must return all events preserving cluster empty namespace, got %+v", all)
	}
	if defEvs := eng.ListEvents(EventFilter{Namespace: "default"}); len(defEvs) != 1 || defEvs[0].Namespace != "default" {
		t.Fatalf("EventFilter(default) must not leak cluster events, got %+v", defEvs)
	}
	if a2Evs := eng.ListEvents(EventFilter{Namespace: "team-a-2"}); len(a2Evs) != 1 || a2Evs[0].Namespace != "team-a-2" {
		t.Fatalf("EventFilter(team-a-2) unexpected: %+v", a2Evs)
	}

	// 8. 历史快照与 legacy WAL 回放迁移：空容器/部署命名空间归一至 default，事件保持空串。
	legacySnap := StateSnapshot{
		LastSeq: 10,
		Containers: map[string]domain.ContainerRecord{
			"legacy-c": {ID: "legacy-c", DesiredState: domain.DesiredRunning, ActualState: domain.ActualPending, Version: 1},
		},
		Deployments: map[string]domain.DeploymentRecord{
			"legacy-d": {ID: "legacy-d", Name: "legacy-web", Replicas: 1, Version: 1},
		},
		Events: []domain.EventRecord{
			{ID: "ev-1", Seq: 1, Reason: "NodeReady", ResourceKind: "Node", ResourceID: "n-old"},
		},
	}
	migrated := NewStateEngine(16)
	migrated.RestoreSnapshot(legacySnap)
	if _, err := migrated.GetNamespace(domain.DefaultNamespace); err != nil {
		t.Fatalf("RestoreSnapshot must seed default namespace: %v", err)
	}
	if lc, err := migrated.GetContainer("legacy-c"); err != nil || lc.Namespace != domain.DefaultNamespace {
		t.Fatalf("expected legacy container migrated to default, got %+v err=%v", lc, err)
	}
	if ld, err := migrated.GetDeploymentInNamespace(domain.DefaultNamespace, "legacy-web"); err != nil || ld.ID != "legacy-d" || ld.Namespace != domain.DefaultNamespace {
		t.Fatalf("expected legacy deployment indexed under default/legacy-web, got %+v err=%v", ld, err)
	}
	if evs := migrated.ListEvents(EventFilter{}); len(evs) != 1 || evs[0].Namespace != "" {
		t.Fatalf("expected legacy cluster event namespace kept empty, got %+v", evs)
	}

	migrated.ApplyWALRecord(walRecord{
		Seq:        11,
		Type:       walOpCreateContainer,
		Container:  &domain.ContainerRecord{ID: "wal-c", DesiredState: domain.DesiredRunning, ActualState: domain.ActualPending, Version: 1},
		Deployment: &domain.DeploymentRecord{ID: "wal-d", Name: "wal-web", Replicas: 1, Version: 1},
		Event:      &domain.EventRecord{ID: "ev-2", Seq: 2, Reason: "NodeTick", ResourceKind: "Node", ResourceID: "n-old"},
	})
	if wc, err := migrated.GetContainer("wal-c"); err != nil || wc.Namespace != domain.DefaultNamespace {
		t.Fatalf("expected legacy WAL container migrated to default, got %+v err=%v", wc, err)
	}
	if wd, err := migrated.GetDeploymentInNamespace(domain.DefaultNamespace, "wal-web"); err != nil || wd.ID != "wal-d" || wd.Namespace != domain.DefaultNamespace {
		t.Fatalf("expected legacy WAL deployment migrated to default/wal-web, got %+v err=%v", wd, err)
	}
	if evs := migrated.ListEvents(EventFilter{SinceSeq: 1}); len(evs) != 1 || evs[0].Namespace != "" {
		t.Fatalf("expected legacy WAL cluster event namespace kept empty, got %+v", evs)
	}
}

func TestStateEngineQuotaSaturatingAddNoWraparound(t *testing.T) {
	base := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	dims := []struct {
		name string
		huge domain.ResourceSpec
		q    domain.ResourceQuotaSpec
		req  domain.ResourceSpec
	}{
		{
			name: "cpu",
			huge: domain.ResourceSpec{CPUMillis: math.MaxInt64/2 + 100},
			q:    domain.ResourceQuotaSpec{CPUMillis: 1000},
			req:  domain.ResourceSpec{CPUMillis: 1},
		},
		{
			name: "memory",
			huge: domain.ResourceSpec{MemoryMB: math.MaxInt64/2 + 100},
			q:    domain.ResourceQuotaSpec{MemoryMB: 1000},
			req:  domain.ResourceSpec{MemoryMB: 1},
		},
		{
			name: "disk",
			huge: domain.ResourceSpec{DiskMB: math.MaxInt64/2 + 100},
			q:    domain.ResourceQuotaSpec{DiskMB: 1000},
			req:  domain.ResourceSpec{DiskMB: 1},
		},
	}
	for _, tc := range dims {
		t.Run(tc.name, func(t *testing.T) {
			eng := NewStateEngine(16)
			var seq uint64
			nextSeq := func() uint64 { seq++; return seq }

			nsRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
				Op:        OpUpsertNamespace,
				Now:       base,
				Namespace: &domain.NamespaceRecord{Name: "team-big"},
			})
			if err != nil {
				t.Fatalf("create team-big: %v", err)
			}
			// 在未启用配额时写入两个合计超过 math.MaxInt64 的容器。
			for _, id := range []string{"c-huge-1", "c-huge-2"} {
				c := makeTestContainer(id, tc.huge.CPUMillis, tc.huge.MemoryMB, tc.huge.DiskMB)
				c.Namespace = "team-big"
				if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
					Op:        OpCreateContainer,
					Now:       base,
					Container: &c,
				}); err != nil {
					t.Fatalf("seed %s: %v", id, err)
				}
			}
			// 后置收紧为有限硬配额，再创建极小容器必须命中 ErrQuotaExceeded 而非因 int64 溢出回绕放行。
			upd := domain.CloneNamespaceRecord(nsRes.Namespace)
			quota := tc.q
			upd.HardQuota = &quota
			if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
				Op:              OpUpdateNamespace,
				Now:             base,
				ExpectedVersion: nsRes.Namespace.Version,
				Namespace:       &upd,
			}); err != nil {
				t.Fatalf("update quota: %v", err)
			}
			small := makeTestContainer("c-small", tc.req.CPUMillis, tc.req.MemoryMB, tc.req.DiskMB)
			small.Namespace = "team-big"
			if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
				Op:        OpCreateContainer,
				Now:       base,
				Container: &small,
			}); !errors.Is(err, ErrQuotaExceeded) {
				t.Fatalf("expected ErrQuotaExceeded on %s overflow, got %v", tc.name, err)
			}
		})
	}
}

func TestStateEngineRestoreSnapshotDeterministicNamespaces(t *testing.T) {
	// 异常快照中 "" 与 "default" 均归一化至 default；排序后 "default" 必然晚于 "" 写入，保证所有副本一致。
	snap := StateSnapshot{
		LastSeq: 5,
		Namespaces: map[string]domain.NamespaceRecord{
			"":        {Name: "", Labels: map[string]string{"src": "empty"}, Version: 1},
			"default": {Name: "default", Labels: map[string]string{"src": "explicit"}, Version: 2},
		},
	}
	for i := 0; i < 32; i++ {
		eng := NewStateEngine(8)
		eng.RestoreSnapshot(snap)
		got, err := eng.GetNamespace(domain.DefaultNamespace)
		if err != nil {
			t.Fatalf("iter %d: GetNamespace(default): %v", i, err)
		}
		if got.Labels["src"] != "explicit" || got.Version != 2 {
			t.Fatalf("iter %d: non-deterministic default namespace restore: %+v", i, got)
		}
	}
}

func TestStateEngineNamespaceIdempotencyAndRBACAtomicCAS(t *testing.T) {
	base := time.Date(2027, 1, 2, 13, 0, 0, 0, time.UTC)
	eng := NewStateEngine(16)
	var seq uint64
	nextSeq := func() uint64 { seq++; return seq }

	// 1. CreateNamespace 拒绝保留前缀，并持久化 "ns::<key>" 幂等键。
	for _, badKey := range []string{"ns:forged", "dep:forged"} {
		if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
			Op:             OpUpsertNamespace,
			Now:            base,
			IdempotencyKey: badKey,
			SpecHash:       "h-bad",
			Namespace:      &domain.NamespaceRecord{Name: "team-x"},
		}); err == nil {
			t.Fatalf("expected reserved prefix %q rejected", badKey)
		}
	}
	nsX := domain.NamespaceRecord{Name: "team-x", Labels: map[string]string{"owner": "alice"}}
	res1, wal1, noOp, err := eng.ApplyCommand(nextSeq(), Command{
		Op:             OpUpsertNamespace,
		Now:            base,
		IdempotencyKey: "k1",
		SpecHash:       "hash-x-1",
		Namespace:      &nsX,
	})
	if err != nil || noOp || res1.Replayed {
		t.Fatalf("create team-x: res=%+v noOp=%v err=%v", res1, noOp, err)
	}
	if len(wal1.Idempotencies) != 1 || wal1.Idempotencies[0].Key != "ns::k1" || wal1.Idempotencies[0].ContainerID != "team-x" {
		t.Fatalf("expected ns::k1 persisted in WAL record, got %+v", wal1.Idempotencies)
	}
	// 确认 "ns::k1" 不与 default 或非 default 的容器/部署分桶冲突。
	if idempotencyKeyInScope("ns::k1", "default", false) || idempotencyKeyInScope("ns::k1", "default", true) ||
		idempotencyKeyInScope("ns::k1", "team-x", false) || idempotencyKeyInScope("ns::k1", "team-x", true) {
		t.Fatal("ns::k1 must not collide with any container/deployment idempotency bucket")
	}

	// 同 key 同 spec 重放返回 Replayed=true 且 noOp=true。
	replay, _, noOp, err := eng.ApplyCommand(nextSeq(), Command{
		Op:             OpUpsertNamespace,
		Now:            base,
		IdempotencyKey: "k1",
		SpecHash:       "hash-x-1",
		Namespace:      &nsX,
	})
	if err != nil || !noOp || !replay.Replayed || replay.Namespace.Name != "team-x" {
		t.Fatalf("expected replay for team-x/k1, got res=%+v noOp=%v err=%v", replay, noOp, err)
	}
	// 同 key 不同 spec 返回 ErrIdempotencyConflict。
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:             OpUpsertNamespace,
		Now:            base,
		IdempotencyKey: "k1",
		SpecHash:       "hash-x-2",
		Namespace:      &nsX,
	}); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict, got %v", err)
	}
	// 不同 key 同名返回 ErrDuplicateName。
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:             OpUpsertNamespace,
		Now:            base,
		IdempotencyKey: "k2",
		SpecHash:       "hash-x-1",
		Namespace:      &nsX,
	}); !errors.Is(err, ErrDuplicateName) {
		t.Fatalf("expected ErrDuplicateName for k2 on existing team-x, got %v", err)
	}
	// 删除 team-x 时同步墓碑化 "ns::k1"，随后用 k1 重试必须返回 ErrIdempotencyDeleted 防复活。
	_, delWAL, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:                  OpFinalizeDeleteNamespace,
		Now:                 base,
		DeleteNamespaceName: "team-x",
		ExpectedVersion:     res1.Namespace.Version,
	})
	if err != nil {
		t.Fatalf("delete team-x: %v", err)
	}
	if len(delWAL.Idempotencies) != 1 || delWAL.Idempotencies[0].Key != "ns::k1" || !delWAL.Idempotencies[0].Deleted {
		t.Fatalf("expected ns::k1 tombstoned in delete WAL record, got %+v", delWAL.Idempotencies)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:             OpUpsertNamespace,
		Now:            base,
		IdempotencyKey: "k1",
		SpecHash:       "hash-x-1",
		Namespace:      &nsX,
	}); !errors.Is(err, ErrIdempotencyDeleted) {
		t.Fatalf("expected ErrIdempotencyDeleted after deleting team-x, got %v", err)
	}
	if _, err := eng.GetNamespace("team-x"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("team-x must not resurrect after deleted-key retry, got %v", err)
	}
	// 确认容器删除不误伤其他命名空间元数据幂等键前缀。
	if !strings.HasPrefix(namespaceMetaIdempotencyPrefix, namespaceIdempotencyPrefix) {
		t.Fatal("namespaceMetaIdempotencyPrefix must reuse reserved ns: prefix")
	}

	// 2. ApplyRole / ApplyRoleBinding 在 StateEngine 层原子校验 ExpectedVersion。
	roleRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:  OpApplyRole,
		Now: base,
		Role: &domain.RoleRecord{
			Namespace: "default",
			Name:      "atomic-role",
			Rules:     []domain.PolicyRule{{Resources: []string{"containers"}, Verbs: []string{"get"}}},
		},
	})
	if err != nil || roleRes.Role.Version != 1 {
		t.Fatalf("create atomic-role: res=%+v err=%v", roleRes.Role, err)
	}
	roleV2, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:              OpApplyRole,
		Now:             base,
		ExpectedVersion: 1,
		Role: &domain.RoleRecord{
			Namespace: "default",
			Name:      "atomic-role",
			Rules:     []domain.PolicyRule{{Resources: []string{"containers"}, Verbs: []string{"get", "list"}}},
		},
	})
	if err != nil || roleV2.Role.Version != 2 {
		t.Fatalf("update atomic-role v2: res=%+v err=%v", roleV2.Role, err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:           OpDeleteRole,
		Now:          base,
		DeleteRoleID: roleV2.Role.ID,
	}); err != nil {
		t.Fatalf("delete atomic-role: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:              OpApplyRole,
		Now:             base,
		ExpectedVersion: 2,
		Role: &domain.RoleRecord{
			Namespace: "default",
			Name:      "atomic-role",
			Rules:     []domain.PolicyRule{{Resources: []string{"containers"}, Verbs: []string{"*"}}},
		},
	}); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("expected ErrVersionConflict when updating deleted role with expectedVersion=2, got %v", err)
	}
	if _, err := eng.GetRole(roleV2.Role.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted role must not resurrect at version 1, got %v", err)
	}

	rbRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:  OpApplyRoleBinding,
		Now: base,
		RoleBinding: &domain.RoleBindingRecord{
			Namespace: "default",
			Name:      "atomic-rb",
			RoleRef:   "atomic-role",
			Subjects:  []domain.SubjectRef{{Kind: domain.SubjectUser, Name: "alice"}},
		},
	})
	if err != nil || rbRes.RoleBinding.Version != 1 {
		t.Fatalf("create atomic-rb: res=%+v err=%v", rbRes.RoleBinding, err)
	}
	rbV2, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:              OpApplyRoleBinding,
		Now:             base,
		ExpectedVersion: 1,
		RoleBinding: &domain.RoleBindingRecord{
			Namespace: "default",
			Name:      "atomic-rb",
			RoleRef:   "atomic-role",
			Subjects:  []domain.SubjectRef{{Kind: domain.SubjectUser, Name: "bob"}},
		},
	})
	if err != nil || rbV2.RoleBinding.Version != 2 {
		t.Fatalf("update atomic-rb v2: res=%+v err=%v", rbV2.RoleBinding, err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:                  OpDeleteRoleBinding,
		Now:                 base,
		DeleteRoleBindingID: rbV2.RoleBinding.ID,
	}); err != nil {
		t.Fatalf("delete atomic-rb: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:              OpApplyRoleBinding,
		Now:             base,
		ExpectedVersion: 2,
		RoleBinding: &domain.RoleBindingRecord{
			Namespace: "default",
			Name:      "atomic-rb",
			RoleRef:   "atomic-role",
			Subjects:  []domain.SubjectRef{{Kind: domain.SubjectUser, Name: "eve"}},
		},
	}); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("expected ErrVersionConflict when updating deleted role binding with expectedVersion=2, got %v", err)
	}
	if _, err := eng.GetRoleBinding(rbV2.RoleBinding.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted role binding must not resurrect at version 1, got %v", err)
	}
}

func TestStateEngineServiceClusterIPDeterministicAndReuse(t *testing.T) {
	base := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)

	// 1. 非法 CIDR 必须在构造阶段 fail-closed，空字符串回落至 DefaultServiceCIDR。
	for _, bad := range []string{"10.96.0.0/30", "fd00::/64", "not-a-cidr", "   "} {
		if _, err := NewStateEngineWithConfig(16, bad); err == nil {
			t.Fatalf("expected error for invalid service CIDR %q, got nil", bad)
		}
	}
	defaultEng, err := NewStateEngineWithConfig(16, "")
	if err != nil {
		t.Fatalf("NewStateEngineWithConfig default cidr failed: %v", err)
	}
	defRes, _, _, err := defaultEng.ApplyCommand(1, Command{
		Op:  OpCreateService,
		Now: base,
		Service: &domain.ServiceRecord{
			ID:    "svc-def",
			Name:  "def-svc",
			Ports: []domain.ServicePort{{Port: 80}},
		},
	})
	if err != nil {
		t.Fatalf("create service on default cidr: %v", err)
	}
	if defRes.Service.ClusterIP != "10.96.0.2" {
		t.Fatalf("default cidr first cluster ip = %q, want 10.96.0.2", defRes.Service.ClusterIP)
	}

	// 2. /29 网段共 8 个地址：跳过 .0（网络）、.1（保留/网关）、.7（广播），仅 .2~.6 共 5 个可用。
	eng, err := NewStateEngineWithConfig(16, "10.96.0.0/29")
	if err != nil {
		t.Fatalf("NewStateEngineWithConfig /29 failed: %v", err)
	}
	var seq uint64
	nextSeq := func() uint64 { seq++; return seq }

	mkSvc := func(id, name, clusterIP string) *domain.ServiceRecord {
		return &domain.ServiceRecord{
			ID:        id,
			Name:      name,
			ClusterIP: clusterIP,
			Ports:     []domain.ServicePort{{Name: "http", Port: 80, TargetPort: 8080}},
		}
	}

	for _, badIP := range []string{"10.96.0.0", "10.96.0.1", "10.96.0.7", "10.96.0.10"} {
		if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
			Op:      OpCreateService,
			Now:     base,
			Service: mkSvc("bad-"+badIP, "bad-svc", badIP),
		}); !errors.Is(err, ErrClusterIPConflict) {
			t.Fatalf("expected ErrClusterIPConflict for explicit %q, got %v", badIP, err)
		}
	}

	// 显式占用 .4，后续自动分配必须按递增主机序跳过 .4。
	s4, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:      OpCreateService,
		Now:     base,
		Service: mkSvc("svc-4", "svc-4", "10.96.0.4"),
	})
	if err != nil || s4.Service.ClusterIP != "10.96.0.4" {
		t.Fatalf("create explicit .4 failed: res=%+v err=%v", s4.Service, err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:      OpCreateService,
		Now:     base,
		Service: mkSvc("svc-dup", "svc-dup", "10.96.0.4"),
	}); !errors.Is(err, ErrClusterIPConflict) {
		t.Fatalf("expected ErrClusterIPConflict for duplicate .4, got %v", err)
	}

	// 依次自动分配应精确得到 .2, .3, .5, .6。
	wantAuto := []string{"10.96.0.2", "10.96.0.3", "10.96.0.5", "10.96.0.6"}
	created := make(map[string]domain.ServiceRecord, len(wantAuto))
	for i, wantIP := range wantAuto {
		id := "svc-auto-" + string(rune('a'+i))
		res, walRec, _, err := eng.ApplyCommand(nextSeq(), Command{
			Op:      OpCreateService,
			Now:     base,
			Service: mkSvc(id, id, ""),
		})
		if err != nil {
			t.Fatalf("auto create %s failed: %v", id, err)
		}
		if res.Service.ClusterIP != wantIP {
			t.Fatalf("auto create %s cluster ip = %q, want %q", id, res.Service.ClusterIP, wantIP)
		}
		if walRec.Service == nil || walRec.Service.ClusterIP != wantIP {
			t.Fatalf("wal record did not persist allocated cluster ip %q: %+v", wantIP, walRec.Service)
		}
		created[id] = res.Service
	}

	// Headless Service 不占用 IP 池。
	hl, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:      OpCreateService,
		Now:     base,
		Service: mkSvc("svc-hl", "headless", domain.ClusterIPNone),
	})
	if err != nil || hl.Service.ClusterIP != domain.ClusterIPNone {
		t.Fatalf("create headless failed: res=%+v err=%v", hl.Service, err)
	}

	// IP 池已满时返回 ErrClusterIPExhausted。
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:      OpCreateService,
		Now:     base,
		Service: mkSvc("svc-full", "svc-full", ""),
	}); !errors.Is(err, ErrClusterIPExhausted) {
		t.Fatalf("expected ErrClusterIPExhausted, got %v", err)
	}

	// 3. UpdateService 必须拒绝修改 Name/Namespace/ClusterIP，并校验 CAS；Deleting=true 期间仍保留 ClusterIP。
	s3 := created["svc-auto-b"] // 10.96.0.3
	immutableCases := []struct {
		name   string
		mutate func(*domain.ServiceRecord)
	}{
		{name: "rename", mutate: func(s *domain.ServiceRecord) { s.Name = "renamed" }},
		{name: "change namespace", mutate: func(s *domain.ServiceRecord) { s.Namespace = "other" }},
		{name: "change cluster ip", mutate: func(s *domain.ServiceRecord) { s.ClusterIP = "10.96.0.2" }},
		{name: "clear cluster ip", mutate: func(s *domain.ServiceRecord) { s.ClusterIP = "" }},
		{name: "switch headless", mutate: func(s *domain.ServiceRecord) { s.ClusterIP = domain.ClusterIPNone }},
	}
	for _, tc := range immutableCases {
		bad := domain.CloneServiceRecord(s3)
		tc.mutate(&bad)
		if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
			Op:              OpUpdateService,
			Now:             base,
			ServiceID:       s3.ID,
			ExpectedVersion: s3.Version,
			Service:         &bad,
		}); err == nil {
			t.Fatalf("expected immutability error for %s, got nil", tc.name)
		}
	}

	delMark := domain.CloneServiceRecord(s3)
	delMark.Deleting = true
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:              OpUpdateService,
		Now:             base,
		ServiceID:       s3.ID,
		ExpectedVersion: s3.Version + 9,
		Service:         &delMark,
	}); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("expected ErrVersionConflict on stale update, got %v", err)
	}
	s3Marked, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:              OpUpdateService,
		Now:             base,
		ServiceID:       s3.ID,
		ExpectedVersion: s3.Version,
		Service:         &delMark,
	})
	if err != nil {
		t.Fatalf("mark svc-auto-b deleting: %v", err)
	}
	// Deleting 期间 ClusterIP 仍不可抢占，也不可被自动分配回收。
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:      OpCreateService,
		Now:     base,
		Service: mkSvc("svc-steal", "svc-steal", "10.96.0.3"),
	}); !errors.Is(err, ErrClusterIPConflict) {
		t.Fatalf("expected ErrClusterIPConflict while deleting=true, got %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:      OpCreateService,
		Now:     base,
		Service: mkSvc("svc-exhaust2", "svc-exhaust2", ""),
	}); !errors.Is(err, ErrClusterIPExhausted) {
		t.Fatalf("expected ErrClusterIPExhausted while deleting=true, got %v", err)
	}

	// 4. FinalizeDeleteService 释放 ClusterIP 并级联删除 Endpoints；随后自动分配应确定性复用 .3。
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:  OpUpsertEndpoints,
		Now: base,
		Endpoints: &domain.EndpointsRecord{
			ServiceID:      s3.ID,
			ReadyAddresses: []domain.EndpointAddress{{ContainerID: "c1", NodeID: "n1", PodIP: "10.244.1.2"}},
		},
	}); err != nil {
		t.Fatalf("upsert endpoints for s3: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:              OpFinalizeDeleteService,
		Now:             base,
		ServiceID:       s3.ID,
		ExpectedVersion: s3Marked.Service.Version,
	}); err != nil {
		t.Fatalf("finalize delete s3: %v", err)
	}
	if _, err := eng.GetEndpoints(s3.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected endpoints cascade-deleted, got %v", err)
	}
	reused, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:      OpCreateService,
		Now:     base,
		Service: mkSvc("svc-reuse", "svc-reuse", ""),
	})
	if err != nil {
		t.Fatalf("create svc-reuse: %v", err)
	}
	if reused.Service.ClusterIP != "10.96.0.3" {
		t.Fatalf("reused cluster ip = %q, want 10.96.0.3", reused.Service.ClusterIP)
	}

	// 5. 快照导出/恢复与 Phase 1-8 遗留快照兼容性验证。
	snap := eng.ExportSnapshot()
	// 修改导出快照不能影响原状态机。
	sReused := snap.Services["svc-reuse"]
	sReused.Ports[0].Port = 9999
	snap.Services["svc-reuse"] = sReused
	if got, _ := eng.GetService("svc-reuse"); got.Ports[0].Port != 80 {
		t.Fatalf("ExportSnapshot mutated engine state: got port %d", got.Ports[0].Port)
	}

	restored, err := NewStateEngineWithConfig(16, "10.96.0.0/29")
	if err != nil {
		t.Fatalf("create restored engine: %v", err)
	}
	restored.RestoreSnapshot(eng.ExportSnapshot())
	if _, _, _, err := restored.ApplyCommand(nextSeq(), Command{
		Op:      OpCreateService,
		Now:     base,
		Service: mkSvc("svc-after-restore", "svc-after-restore", ""),
	}); !errors.Is(err, ErrClusterIPExhausted) {
		t.Fatalf("expected ErrClusterIPExhausted after restore, got %v", err)
	}

	var legacySnap StateSnapshot
	if err := json.Unmarshal([]byte(`{"last_seq":3,"nodes":{},"containers":{},"idempotency":{}}`), &legacySnap); err != nil {
		t.Fatalf("unmarshal legacy snap: %v", err)
	}
	restored.RestoreSnapshot(legacySnap)
	if len(restored.ListServices(ServiceFilter{})) != 0 || len(restored.ListEndpoints(ServiceFilter{})) != 0 {
		t.Fatalf("legacy snapshot should yield empty services/endpoints")
	}
	afterLegacy, _, _, err := restored.ApplyCommand(4, Command{
		Op:      OpCreateService,
		Now:     base,
		Service: mkSvc("svc-legacy", "svc-legacy", ""),
	})
	if err != nil || afterLegacy.Service.ClusterIP != "10.96.0.2" {
		t.Fatalf("create service after legacy restore failed: res=%+v err=%v", afterLegacy.Service, err)
	}
}

func TestStateEngineServiceNamespaceIsolationAndIdempotency(t *testing.T) {
	base := time.Date(2027, 1, 2, 13, 0, 0, 0, time.UTC)
	eng := NewStateEngine(16)
	var seq uint64
	nextSeq := func() uint64 { seq++; return seq }

	for _, ns := range []string{"team-a", "team-a-2"} {
		if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
			Op:        OpUpsertNamespace,
			Now:       base,
			Namespace: &domain.NamespaceRecord{Name: ns},
		}); err != nil {
			t.Fatalf("create namespace %s: %v", ns, err)
		}
	}

	// 1. 拒绝调用方伪造保留前缀（svc: / dep: / ns:）。
	for _, badKey := range []string{"svc:x", "dep:x", "ns:x"} {
		if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
			Op:             OpCreateService,
			Now:            base,
			IdempotencyKey: badKey,
			Service: &domain.ServiceRecord{
				ID:    "svc-bad-key",
				Name:  "bad-key",
				Ports: []domain.ServicePort{{Port: 80}},
			},
		}); err == nil {
			t.Fatalf("expected reserved prefix rejection for service key %q", badKey)
		}
		c := makeTestContainer("c-bad-key", 100, 128, 128)
		if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
			Op:             OpCreateContainer,
			Now:            base,
			IdempotencyKey: badKey,
			Container:      &c,
		}); err == nil {
			t.Fatalf("expected reserved prefix rejection for container key %q", badKey)
		}
	}

	// 2. 同名原始幂等键 "same-k" 在 default / team-a / team-a-2 的容器、部署、服务间必须完全隔离。
	const rawKey = "same-k"
	defCtr := makeTestContainer("c-def", 100, 128, 128)
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateContainer, Now: base, Container: &defCtr, IdempotencyKey: rawKey, SpecHash: "hc-def",
	}); err != nil {
		t.Fatalf("create c-def: %v", err)
	}
	teamACtr := makeTestContainer("c-ta", 100, 128, 128)
	teamACtr.Namespace = "team-a"
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateContainer, Now: base, Container: &teamACtr, IdempotencyKey: rawKey, SpecHash: "hc-ta",
	}); err != nil {
		t.Fatalf("create c-ta: %v", err)
	}
	defDep := domain.DeploymentRecord{
		ID:       "d-def",
		Name:     "api",
		Replicas: 1,
		Template: domain.ContainerSpec{Image: "nginx:1", Resources: domain.ResourceSpec{CPUMillis: 100, MemoryMB: 128, DiskMB: 128}},
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateDeployment, Now: base, Deployment: &defDep, IdempotencyKey: rawKey, SpecHash: "hd-def",
	}); err != nil {
		t.Fatalf("create d-def: %v", err)
	}

	svcDef, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateService, Now: base, IdempotencyKey: rawKey, SpecHash: "hs-def",
		Service: &domain.ServiceRecord{ID: "s-def", Name: "api", Ports: []domain.ServicePort{{Port: 80}}},
	})
	if err != nil {
		t.Fatalf("create s-def: %v", err)
	}
	svcTA, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateService, Now: base, IdempotencyKey: rawKey, SpecHash: "hs-ta",
		Service: &domain.ServiceRecord{ID: "s-ta", Namespace: "team-a", Name: "api", Ports: []domain.ServicePort{{Port: 80}}},
	})
	if err != nil {
		t.Fatalf("create s-ta: %v", err)
	}
	svcTA2, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateService, Now: base, IdempotencyKey: rawKey, SpecHash: "hs-ta2",
		Service: &domain.ServiceRecord{ID: "s-ta2", Namespace: "team-a-2", Name: "api", Ports: []domain.ServicePort{{Port: 80}}},
	})
	if err != nil {
		t.Fatalf("create s-ta2: %v", err)
	}

	// 同命名空间同名冲突。
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateService, Now: base,
		Service: &domain.ServiceRecord{ID: "s-dup", Namespace: "team-a", Name: "api", Ports: []domain.ServicePort{{Port: 80}}},
	}); !errors.Is(err, ErrDuplicateName) {
		t.Fatalf("expected ErrDuplicateName for duplicate team-a/api, got %v", err)
	}

	// 幂等重放不消耗新 ClusterIP；不同 SpecHash 冲突。
	replayed, _, noOp, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateService, Now: base, IdempotencyKey: rawKey, SpecHash: "hs-def",
		Service: &domain.ServiceRecord{ID: "s-def-retry", Name: "api", Ports: []domain.ServicePort{{Port: 80}}},
	})
	if err != nil || !noOp || !replayed.Replayed || replayed.Service.ID != svcDef.Service.ID || replayed.Service.ClusterIP != svcDef.Service.ClusterIP {
		t.Fatalf("expected idempotent replay for s-def, got res=%+v noOp=%v err=%v", replayed, noOp, err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateService, Now: base, IdempotencyKey: rawKey, SpecHash: "hs-wrong",
		Service: &domain.ServiceRecord{ID: "s-def-bad", Name: "api", Ports: []domain.ServicePort{{Port: 80}}},
	}); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict, got %v", err)
	}

	// 查询与 Endpoints 命名空间隔离。
	if got, err := eng.GetService("api"); err != nil || got.ID != "s-def" {
		t.Fatalf("GetService(api) got %+v err=%v", got, err)
	}
	if got, err := eng.GetServiceInNamespace("team-a", "api"); err != nil || got.ID != "s-ta" {
		t.Fatalf("GetServiceInNamespace(team-a, api) got %+v err=%v", got, err)
	}
	if _, err := eng.GetServiceInNamespace("team-a", "s-def"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cross-namespace GetServiceInNamespace must return ErrNotFound, got %v", err)
	}
	if list := eng.ListServices(ServiceFilter{Namespace: "team-a"}); len(list) != 1 || list[0].ID != "s-ta" {
		t.Fatalf("ListServices(team-a) got %+v", list)
	}

	// UpsertEndpoints：不存在 Service 返回 ErrNotFound；空切片转为非 nil []；Namespace/Name 对齐所属 Service。
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:        OpUpsertEndpoints,
		Now:       base,
		Endpoints: &domain.EndpointsRecord{ServiceID: "missing-svc"},
	}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for missing service endpoints, got %v", err)
	}
	ep1, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:  OpUpsertEndpoints,
		Now: base,
		Endpoints: &domain.EndpointsRecord{
			ServiceID: "s-ta",
			Namespace: "wrong-ns",
			Name:      "wrong-name",
		},
	})
	if err != nil {
		t.Fatalf("upsert endpoints s-ta v1: %v", err)
	}
	if ep1.Endpoints.Namespace != "team-a" || ep1.Endpoints.Name != "api" || ep1.Endpoints.Version != 1 {
		t.Fatalf("endpoints metadata mismatch: %+v", ep1.Endpoints)
	}
	if ep1.Endpoints.ReadyAddresses == nil || ep1.Endpoints.NotReadyAddresses == nil {
		t.Fatalf("empty endpoint slices must be non-nil: %+v", ep1.Endpoints)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:              OpUpsertEndpoints,
		Now:             base,
		ExpectedVersion: 99,
		Endpoints:       &domain.EndpointsRecord{ServiceID: "s-ta"},
	}); !errors.Is(err, ErrVersionConflict) {
		t.Fatalf("expected ErrVersionConflict on stale endpoints upsert, got %v", err)
	}
	if _, err := eng.GetEndpointsInNamespace("team-a-2", "s-ta"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cross-namespace GetEndpointsInNamespace must return ErrNotFound, got %v", err)
	}
	if got, err := eng.GetEndpointsInNamespace("team-a", "api"); err != nil || got.ServiceID != "s-ta" {
		t.Fatalf("GetEndpointsInNamespace(team-a, api) got %+v err=%v", got, err)
	}
	if eps := eng.ListEndpoints(ServiceFilter{Namespace: "team-a"}); len(eps) != 1 || eps[0].ServiceID != "s-ta" {
		t.Fatalf("ListEndpoints(team-a) got %+v", eps)
	}

	// 删除 default Service 仅墓碑化 "svc:same-k"，绝不误伤容器与 Deployment，也不影响其他命名空间 Service。
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpFinalizeDeleteService, Now: base, ServiceID: svcDef.Service.ID, ExpectedVersion: svcDef.Service.Version,
	}); err != nil {
		t.Fatalf("delete s-def: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateService, Now: base, IdempotencyKey: rawKey, SpecHash: "hs-def",
		Service: &domain.ServiceRecord{ID: "s-def-2", Name: "api", Ports: []domain.ServicePort{{Port: 80}}},
	}); !errors.Is(err, ErrIdempotencyDeleted) {
		t.Fatalf("expected ErrIdempotencyDeleted for s-def retry, got %v", err)
	}
	if res, _, noOp, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateContainer, Now: base, Container: &defCtr, IdempotencyKey: rawKey, SpecHash: "hc-def",
	}); err != nil || !noOp || !res.Replayed {
		t.Fatalf("default container key must survive service tombstone: res=%+v noOp=%v err=%v", res, noOp, err)
	}
	if res, _, noOp, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateDeployment, Now: base, Deployment: &defDep, IdempotencyKey: rawKey, SpecHash: "hd-def",
	}); err != nil || !noOp || !res.Replayed {
		t.Fatalf("default deployment key must survive service tombstone: res=%+v noOp=%v err=%v", res, noOp, err)
	}
	if res, _, noOp, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateService, Now: base, IdempotencyKey: rawKey, SpecHash: "hs-ta",
		Service: &domain.ServiceRecord{ID: "s-ta-retry", Namespace: "team-a", Name: "api", Ports: []domain.ServicePort{{Port: 80}}},
	}); err != nil || !noOp || !res.Replayed || res.Service.ID != svcTA.Service.ID {
		t.Fatalf("team-a service key must survive default service tombstone: res=%+v noOp=%v err=%v", res, noOp, err)
	}

	// 删除 default 与 team-a 容器时，绝不能误墓碑化 svc: 与 ns:team-a:svc: 键。
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpFinalizeDeleteContainer, Now: base, ContainerID: "c-def", ExpectedVersion: 1,
	}); err != nil {
		t.Fatalf("delete c-def: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpFinalizeDeleteContainer, Now: base, ContainerID: "c-ta", ExpectedVersion: 1,
	}); err != nil {
		t.Fatalf("delete c-ta: %v", err)
	}
	// 同时构造 ID 与容器相同的边界记录，验证 idempotencyKeyInScope 对前缀的硬隔离（而非靠 ContainerID 碰巧不同）。
	eng.idempotency["ns:team-a:svc:collide"] = domain.IdempotencyRecord{Key: "ns:team-a:svc:collide", ContainerID: "c-ta-col", SpecHash: "h1"}
	eng.idempotency["ns::collide"] = domain.IdempotencyRecord{Key: "ns::collide", ContainerID: "c-ta-col", SpecHash: "h1"}
	eng.idempotency["svc:collide"] = domain.IdempotencyRecord{Key: "svc:collide", ContainerID: "c-def-col", SpecHash: "h1"}
	if idempotencyKeyInScope("svc:collide", domain.DefaultNamespace, false) {
		t.Fatal("default container scope must not match svc: prefix")
	}
	if idempotencyKeyInScope("ns:team-a:svc:collide", "team-a", false) {
		t.Fatal("team-a container scope must not match ns:team-a:svc: prefix")
	}
	if idempotencyKeyInScope("ns::collide", "team-a", false) {
		t.Fatal("team-a container scope must not match ns:: prefix")
	}
	if res, _, noOp, err := eng.ApplyCommand(nextSeq(), Command{
		Op: OpCreateService, Now: base, IdempotencyKey: rawKey, SpecHash: "hs-ta2",
		Service: &domain.ServiceRecord{ID: "s-ta2-retry", Namespace: "team-a-2", Name: "api", Ports: []domain.ServicePort{{Port: 80}}},
	}); err != nil || !noOp || !res.Replayed || res.Service.ID != svcTA2.Service.ID {
		t.Fatalf("team-a-2 service key must survive deletions: res=%+v noOp=%v err=%v", res, noOp, err)
	}
}

func TestStateEngineContainerIPClearedOnNonRunning(t *testing.T) {
	base := time.Date(2027, 1, 2, 14, 0, 0, 0, time.UTC)
	eng := NewStateEngine(16)
	var seq uint64
	nextSeq := func() uint64 { seq++; return seq }

	n1 := makeTestNode("n1", 2000, 2048, 2048)
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{Op: OpUpsertNode, Now: base, Node: &n1}); err != nil {
		t.Fatalf("upsert node: %v", err)
	}
	c1 := makeTestContainer("c1", 200, 256, 256)
	created, _, _, err := eng.ApplyCommand(nextSeq(), Command{Op: OpCreateContainer, Now: base, Container: &c1})
	if err != nil {
		t.Fatalf("create c1: %v", err)
	}
	cur := created.Container

	for _, tc := range []struct {
		target domain.ActualState
		ip     string
		wantNo string
	}{
		{target: domain.ActualStopped, ip: "10.244.1.10", wantNo: "n1"},
		{target: domain.ActualFailed, ip: "10.244.1.11", wantNo: "n1"},
		{target: domain.ActualPending, ip: "10.244.1.12", wantNo: ""},
	} {
		assigned, _, _, err := eng.ApplyCommand(nextSeq(), Command{
			Op: OpAssignContainer, Now: base, ContainerID: cur.ID, NodeID: "n1", ExpectedVersion: cur.Version,
		})
		if err != nil {
			t.Fatalf("assign before %s: %v", tc.target, err)
		}
		running := cloneContainer(assigned.Container)
		running.ActualState = domain.ActualRunning
		running.IPAddress = tc.ip
		runRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
			Op: OpUpdateContainer, Now: base, ContainerID: cur.ID, ExpectedVersion: assigned.Container.Version, NextContainer: &running,
		})
		if err != nil || runRes.Container.IPAddress != tc.ip {
			t.Fatalf("transition to Running(%s) failed: ip=%q err=%v", tc.ip, runRes.Container.IPAddress, err)
		}
		next := cloneContainer(runRes.Container)
		next.ActualState = tc.target
		// 模拟旧状态仍残留旧 IPAddress，确认状态机强制清空。
		next.IPAddress = tc.ip
		res, _, _, err := eng.ApplyCommand(nextSeq(), Command{
			Op: OpUpdateContainer, Now: base, ContainerID: cur.ID, ExpectedVersion: runRes.Container.Version, NextContainer: &next,
		})
		if err != nil {
			t.Fatalf("transition to %s failed: %v", tc.target, err)
		}
		if res.Container.IPAddress != "" {
			t.Fatalf("expected IPAddress cleared on %s, got %q", tc.target, res.Container.IPAddress)
		}
		if res.Container.NodeID != tc.wantNo {
			t.Fatalf("expected NodeID=%q on %s, got %q", tc.wantNo, tc.target, res.Container.NodeID)
		}
		cur = res.Container
	}
}

func TestStateEnginePrepareDeleteNamespaceBlockedByService(t *testing.T) {
	base := time.Date(2027, 1, 2, 15, 0, 0, 0, time.UTC)
	eng := NewStateEngine(16)
	var seq uint64
	nextSeq := func() uint64 { seq++; return seq }

	nsRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:        OpUpsertNamespace,
		Now:       base,
		Namespace: &domain.NamespaceRecord{Name: "team-svc"},
	})
	if err != nil {
		t.Fatalf("create team-svc: %v", err)
	}
	svcRes, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:  OpCreateService,
		Now: base,
		Service: &domain.ServiceRecord{
			ID:        "svc-blocker",
			Namespace: "team-svc",
			Name:      "blocker",
			Ports:     []domain.ServicePort{{Port: 80}},
		},
	})
	if err != nil {
		t.Fatalf("create svc-blocker: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:                  OpFinalizeDeleteNamespace,
		Now:                 base,
		DeleteNamespaceName: "team-svc",
		ExpectedVersion:     nsRes.Namespace.Version,
	}); !errors.Is(err, ErrNamespaceNotEmpty) || !strings.Contains(err.Error(), "svc-blocker") {
		t.Fatalf("expected ErrNamespaceNotEmpty mentioning svc-blocker, got %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:              OpFinalizeDeleteService,
		Now:             base,
		ServiceID:       svcRes.Service.ID,
		ExpectedVersion: svcRes.Service.Version,
	}); err != nil {
		t.Fatalf("delete svc-blocker: %v", err)
	}
	if _, _, _, err := eng.ApplyCommand(nextSeq(), Command{
		Op:                  OpFinalizeDeleteNamespace,
		Now:                 base,
		DeleteNamespaceName: "team-svc",
		ExpectedVersion:     nsRes.Namespace.Version,
	}); err != nil {
		t.Fatalf("delete empty team-svc failed: %v", err)
	}
}
