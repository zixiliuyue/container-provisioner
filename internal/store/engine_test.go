package store

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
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
