package scheduler

import (
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/store"
)

// newTestStore 创建基于临时目录的隔离 Store，避免测试间状态污染并自动释放句柄。
func newTestStore(t *testing.T) *store.Store {
	t.Helper()
	st, err := store.Open(store.StoreConfig{
		DataDir:          filepath.Join(t.TempDir(), "data"),
		CompactThreshold: 64,
	})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() {
		if err := st.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
	})
	return st
}

// mustUpsertNode 写入测试节点记录并在失败时立即中止当前用例。
func mustUpsertNode(t *testing.T, st *store.Store, n domain.NodeRecord) domain.NodeRecord {
	t.Helper()
	out, err := st.UpsertNode(n)
	if err != nil {
		t.Fatalf("upsert node %s: %v", n.ID, err)
	}
	return out
}

// mustCreateContainer 创建测试容器记录并在失败时立即中止当前用例。
func mustCreateContainer(t *testing.T, st *store.Store, c domain.ContainerRecord) domain.ContainerRecord {
	t.Helper()
	out, _, err := st.CreateContainer(c, "", "")
	if err != nil {
		t.Fatalf("create container %s: %v", c.ID, err)
	}
	return out
}

func makeReadyNode(id string, cap, alloc domain.ResourceSpec) domain.NodeRecord {
	return domain.NodeRecord{
		ID:           id,
		Address:      id + ":9001",
		Connectivity: domain.NodeReady,
		Capacity:     cap,
		Allocated:    alloc,
		Labels:       map[string]string{"zone": "az1"},
	}
}

func makePendingContainer(id string, res domain.ResourceSpec, createdAt time.Time) domain.ContainerRecord {
	return domain.ContainerRecord{
		ID: id,
		Spec: domain.ContainerSpec{
			Image:         "nginx:1.25",
			Resources:     res,
			RestartPolicy: domain.RestartOnFailure,
			MaxRestarts:   3,
		},
		DesiredState: domain.DesiredRunning,
		ActualState:  domain.ActualPending,
		CreatedAt:    createdAt,
	}
}

// TestSchedulerBinPackVsSpread 验证 BinPack 紧凑装箱与 Spread 打散策略的打分方向、同分按 NodeID 字典序决胜，
// 以及存在零容量维度（例如 DiskMB=0）时不会触发除零或产生 NaN。
func TestSchedulerBinPackVsSpread(t *testing.T) {
	cap3D := domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4000}
	req := domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 1000}

	t.Run("BinPack选择高利用率节点_Spread选择低利用率节点", func(t *testing.T) {
		st := newTestStore(t)
		// 故意先插入低利用率节点 node-a，确保策略选择不是靠字典序碰巧命中。
		mustUpsertNode(t, st, makeReadyNode("node-a", cap3D, domain.ResourceSpec{}))
		mustUpsertNode(t, st, makeReadyNode("node-b", cap3D, domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2000}))

		cBin := mustCreateContainer(t, st, makePendingContainer("c-bin", req, time.Now().UTC()))
		binSched := New(st, domain.StrategyBinPack)
		gotBin, ok, err := binSched.ScheduleOne(cBin.ID)
		if err != nil || !ok {
			t.Fatalf("BinPack ScheduleOne failed: ok=%v err=%v", ok, err)
		}
		if gotBin.NodeID != "node-b" {
			t.Fatalf("BinPack expected node-b (50%% used), got %s", gotBin.NodeID)
		}

		// 另建存储验证 Spread，避免前一次调度修改节点利用率干扰对比。
		st2 := newTestStore(t)
		mustUpsertNode(t, st2, makeReadyNode("node-a", cap3D, domain.ResourceSpec{}))
		mustUpsertNode(t, st2, makeReadyNode("node-b", cap3D, domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2000}))

		cSpread := mustCreateContainer(t, st2, makePendingContainer("c-spread", req, time.Now().UTC()))
		spreadSched := New(st2, domain.StrategySpread)
		gotSpread, ok, err := spreadSched.ScheduleOne(cSpread.ID)
		if err != nil || !ok {
			t.Fatalf("Spread ScheduleOne failed: ok=%v err=%v", ok, err)
		}
		if gotSpread.NodeID != "node-a" {
			t.Fatalf("Spread expected node-a (0%% used), got %s", gotSpread.NodeID)
		}
	})

	t.Run("分数相等按NodeID字典序选择且默认策略为BinPack", func(t *testing.T) {
		st := newTestStore(t)
		mustUpsertNode(t, st, makeReadyNode("node-z", cap3D, domain.ResourceSpec{}))
		mustUpsertNode(t, st, makeReadyNode("node-a", cap3D, domain.ResourceSpec{}))

		c1 := mustCreateContainer(t, st, makePendingContainer("c-tie-1", req, time.Now().UTC()))
		defaultSched := New(st, "")
		got, ok, err := defaultSched.ScheduleOne(c1.ID)
		if err != nil || !ok {
			t.Fatalf("default ScheduleOne failed: ok=%v err=%v", ok, err)
		}
		if got.NodeID != "node-a" {
			t.Fatalf("tie-breaker expected node-a, got %s", got.NodeID)
		}

		// 默认空策略应与 BinPack 打分一致：node-a 放入 c1 后利用率达到 25%，第二台容器应继续落到 node-a。
		c2 := mustCreateContainer(t, st, makePendingContainer("c-tie-2", req, time.Now().UTC()))
		got2, ok, err := defaultSched.ScheduleOne(c2.ID)
		if err != nil || !ok {
			t.Fatalf("default ScheduleOne second failed: ok=%v err=%v", ok, err)
		}
		if got2.NodeID != "node-a" {
			t.Fatalf("default strategy expected BinPack onto node-a, got %s", got2.NodeID)
		}
	})

	t.Run("零容量维度跳过均值计算不产生NaN", func(t *testing.T) {
		st := newTestStore(t)
		binSched := New(st, domain.StrategyBinPack)
		spreadSched := New(st, domain.StrategySpread)

		// DiskMB 容量为 0 时仅平均 CPU 与 Memory（部署后分别为 0.5 与 0.25 -> 0.375）。
		n := makeReadyNode("n-no-disk",
			domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 4000, DiskMB: 0},
			domain.ResourceSpec{CPUMillis: 500, MemoryMB: 0, DiskMB: 0},
		)
		c := makePendingContainer("c-no-disk", domain.ResourceSpec{CPUMillis: 500, MemoryMB: 1000, DiskMB: 0}, time.Now().UTC())

		binScore := binSched.ScoreNode(c, n)
		spreadScore := spreadSched.ScoreNode(c, n)
		if math.IsNaN(binScore) || math.Abs(binScore-37.5) > 1e-9 {
			t.Fatalf("expected BinPack score 37.5, got %v", binScore)
		}
		if math.IsNaN(spreadScore) || math.Abs(spreadScore-62.5) > 1e-9 {
			t.Fatalf("expected Spread score 62.5, got %v", spreadScore)
		}

		// 所有容量维度都为 0 时，利用率视作 0（避免除零）。
		zeroNode := makeReadyNode("n-zero", domain.ResourceSpec{}, domain.ResourceSpec{})
		if s := binSched.ScoreNode(c, zeroNode); s != 0 {
			t.Fatalf("expected zero-capacity BinPack score 0, got %v", s)
		}
		if s := spreadSched.ScoreNode(c, zeroNode); s != 100 {
			t.Fatalf("expected zero-capacity Spread score 100, got %v", s)
		}
	})
}

// TestSchedulerFilterConstraints 验证连通性、排空状态、标签选择器（含空值缺失键）、静态端口冲突、
// 单维磁盘超限以及同节点 Stopped 容器原地唤醒时不双扣磁盘的过滤行为。
func TestSchedulerFilterConstraints(t *testing.T) {
	st := newTestStore(t)
	sched := New(st, domain.StrategyBinPack)

	baseCap := domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 1000}
	req := domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 600}

	c := domain.ContainerRecord{
		ID: "c-target",
		Spec: domain.ContainerSpec{
			Image:     "app:v1",
			Resources: req,
			Ports: []domain.PortMapping{
				{ContainerPort: 80, HostPort: 8080, Protocol: "tcp"},
				{ContainerPort: 9090, HostPort: 0, Protocol: "tcp"}, // 动态端口不参与静态端口冲突检查
			},
			NodeSelector: map[string]string{
				"gpu":  "true",
				"tier": "",
			},
			RestartPolicy: domain.RestartOnFailure,
		},
		DesiredState: domain.DesiredRunning,
		ActualState:  domain.ActualPending,
	}

	nodes := []domain.NodeRecord{
		{
			ID:           "n-unreachable",
			Connectivity: domain.NodeUnreachable,
			Capacity:     baseCap,
			Labels:       map[string]string{"gpu": "true", "tier": ""},
		},
		{
			ID:           "n-offline",
			Connectivity: domain.NodeOffline,
			Capacity:     baseCap,
			Labels:       map[string]string{"gpu": "true", "tier": ""},
		},
		{
			ID:           "n-draining",
			Connectivity: domain.NodeReady,
			Draining:     true,
			Capacity:     baseCap,
			Labels:       map[string]string{"gpu": "true", "tier": ""},
		},
		{
			ID:           "n-label-mismatch",
			Connectivity: domain.NodeReady,
			Capacity:     baseCap,
			Labels:       map[string]string{"gpu": "false", "tier": ""},
		},
		{
			ID:           "n-label-missing-empty-val",
			Connectivity: domain.NodeReady,
			Capacity:     baseCap,
			Labels:       map[string]string{"gpu": "true"}, // 缺少 tier 键，不应误匹配 tier=""
		},
		{
			ID:             "n-port-taken",
			Connectivity:   domain.NodeReady,
			Capacity:       baseCap,
			AllocatedPorts: map[int32]string{8080: "other-container"},
			Labels:         map[string]string{"gpu": "true", "tier": ""},
		},
		{
			ID:           "n-disk-full",
			Connectivity: domain.NodeReady,
			Capacity:     baseCap,
			Allocated:    domain.ResourceSpec{CPUMillis: 0, MemoryMB: 0, DiskMB: 500}, // CPU/内存充足但磁盘仅剩 500MB
			Labels:       map[string]string{"gpu": "true", "tier": ""},
		},
		{
			ID:             "n-ok-self-port",
			Connectivity:   domain.NodeReady,
			Capacity:       baseCap,
			AllocatedPorts: map[int32]string{8080: "c-target"}, // 被自身占用不算冲突
			Labels:         map[string]string{"gpu": "true", "tier": "", "extra": "ok"},
		},
	}

	got := sched.FilterNodes(c, nodes)
	if len(got) != 1 || got[0].ID != "n-ok-self-port" {
		ids := make([]string, len(got))
		for i, n := range got {
			ids[i] = n.ID
		}
		t.Fatalf("expected only [n-ok-self-port], got %v", ids)
	}

	// 验证 Stopped 容器原地唤醒：节点总磁盘 1000MB，已为 c-stopped 保留 600MB 磁盘，不应双扣磁盘导致误剔除。
	stopped := domain.ContainerRecord{
		ID:     "c-stopped",
		NodeID: "n-home",
		Spec: domain.ContainerSpec{
			Image:         "app:v1",
			Resources:     req,
			RestartPolicy: domain.RestartOnFailure,
		},
		DesiredState: domain.DesiredRunning,
		ActualState:  domain.ActualStopped,
	}
	homeNode := domain.NodeRecord{
		ID:           "n-home",
		Connectivity: domain.NodeReady,
		Capacity:     baseCap,
		Allocated:    domain.ResourceSpec{DiskMB: 600},
	}
	gotHome := sched.FilterNodes(stopped, []domain.NodeRecord{homeNode})
	if len(gotHome) != 1 || gotHome[0].ID != "n-home" {
		t.Fatalf("expected stopped container to fit on its home node without double-counting disk, got %v", gotHome)
	}
	// 打分也应按不双扣后的磁盘用量（600/1000=0.6）而非 1200/1000=1.0 计算：
	// (1000/4000 + 1024/4096 + 600/1000) / 3 = (0.25 + 0.25 + 0.6) / 3 = 1.1/3
	expectedScore := 100.0 * (0.25 + 0.25 + 0.6) / 3.0
	if score := sched.ScoreNode(stopped, homeNode); math.Abs(score-expectedScore) > 1e-9 {
		t.Fatalf("expected home node score %.6f without disk double-count, got %.6f", expectedScore, score)
	}
}

// TestSchedulerConcurrentRaceZeroOvercommit 验证高并发调用 ScheduleOne 争抢单节点稀缺容量时，
// 存储层原子预扣保证严格零超卖，且失败容器停留在 Pending 并记录 "insufficient capacity"。
func TestSchedulerConcurrentRaceZeroOvercommit(t *testing.T) {
	st := newTestStore(t)
	mustUpsertNode(t, st, makeReadyNode("node-solo",
		domain.ResourceSpec{CPUMillis: 3000, MemoryMB: 3072, DiskMB: 3000},
		domain.ResourceSpec{},
	))

	const total = 20
	req := domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 1000}
	now := time.Now().UTC()
	ids := make([]string, total)
	for i := 0; i < total; i++ {
		id := fmt.Sprintf("c-%02d", i)
		ids[i] = id
		mustCreateContainer(t, st, makePendingContainer(id, req, now.Add(time.Duration(i)*time.Millisecond)))
	}

	sched := New(st, domain.StrategyBinPack)
	start := make(chan struct{})
	var wg sync.WaitGroup
	var mu sync.Mutex
	scheduledCount := 0
	var errs []error

	for _, id := range ids {
		wg.Add(1)
		go func(containerID string) {
			defer wg.Done()
			<-start
			_, ok, err := sched.ScheduleOne(containerID)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, fmt.Errorf("%s: %w", containerID, err))
			}
			if ok {
				scheduledCount++
			}
		}(id)
	}
	close(start)
	wg.Wait()

	if len(errs) > 0 {
		t.Fatalf("unexpected concurrent ScheduleOne errors: %v", errs)
	}
	if scheduledCount != 3 {
		t.Fatalf("expected exactly 3 scheduled containers, got %d", scheduledCount)
	}

	node, err := st.GetNode("node-solo")
	if err != nil {
		t.Fatalf("get node: %v", err)
	}
	if node.Allocated.CPUMillis != 3000 || node.Allocated.MemoryMB != 3072 || node.Allocated.DiskMB != 3000 {
		t.Fatalf("unexpected node allocated resources: %+v", node.Allocated)
	}

	var actualScheduled, actualPending int
	for _, id := range ids {
		rec, err := st.GetContainer(id)
		if err != nil {
			t.Fatalf("get container %s: %v", id, err)
		}
		switch rec.ActualState {
		case domain.ActualScheduled:
			actualScheduled++
		case domain.ActualPending:
			actualPending++
			if rec.StatusMessage != "insufficient capacity" {
				t.Fatalf("pending container %s expected status_message 'insufficient capacity', got %q", id, rec.StatusMessage)
			}
		default:
			t.Fatalf("container %s in unexpected state %s", id, rec.ActualState)
		}
	}
	if actualScheduled != 3 || actualPending != total-3 {
		t.Fatalf("expected scheduled=3 pending=%d, got scheduled=%d pending=%d", total-3, actualScheduled, actualPending)
	}
}

// TestSchedulerSchedulePendingFIFOAndSkipNonRunnable 验证 SchedulePending 严格按 CreatedAt FIFO 调度，
// 并跳过 DesiredStopped 或已调度容器；同时验证在多节点争抢下能够回退到次优节点。
func TestSchedulerSchedulePendingFIFOAndSkipNonRunnable(t *testing.T) {
	t.Run("FIFO顺序与非待调度容器跳过", func(t *testing.T) {
		st := newTestStore(t)
		mustUpsertNode(t, st, makeReadyNode("node-1",
			domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2000},
			domain.ResourceSpec{},
		))
		base := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
		req := domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 1000}

		// 准备一个已调度容器，确保 SchedulePending 与 ScheduleOne 均跳过且不推进 Version/PlacementEpoch。
		cAlready := mustCreateContainer(t, st, makePendingContainer("c-already", req, base.Add(4*time.Second)))
		cAlready, err := st.AssignContainer(cAlready.ID, "node-1", cAlready.Version)
		if err != nil {
			t.Fatalf("assign c-already: %v", err)
		}

		// 故意乱序创建，确认按 CreatedAt 而非插入顺序调度（剩余可用容量仅够 c-1）。
		mustCreateContainer(t, st, makePendingContainer("c-3", req, base.Add(3*time.Second)))
		mustCreateContainer(t, st, makePendingContainer("c-1", req, base.Add(1*time.Second)))
		stopped := makePendingContainer("c-stopped-desired", req, base)
		stopped.DesiredState = domain.DesiredStopped
		mustCreateContainer(t, st, stopped)
		mustCreateContainer(t, st, makePendingContainer("c-2", req, base.Add(2*time.Second)))

		sched := New(st, domain.StrategyBinPack)
		n, err := sched.SchedulePending()
		if err != nil {
			t.Fatalf("SchedulePending error: %v", err)
		}
		if n != 1 {
			t.Fatalf("expected 1 scheduled (node-1 only had 1 slot left after c-already), got %d", n)
		}

		for _, tc := range []struct {
			id      string
			state   domain.ActualState
			message string
		}{
			{"c-already", domain.ActualScheduled, ""},
			{"c-1", domain.ActualScheduled, ""},
			{"c-2", domain.ActualPending, "insufficient capacity"},
			{"c-3", domain.ActualPending, "insufficient capacity"},
			{"c-stopped-desired", domain.ActualPending, ""},
		} {
			rec, err := st.GetContainer(tc.id)
			if err != nil {
				t.Fatalf("get %s: %v", tc.id, err)
			}
			if rec.ActualState != tc.state {
				t.Fatalf("%s expected state %s, got %s", tc.id, tc.state, rec.ActualState)
			}
			if rec.StatusMessage != tc.message {
				t.Fatalf("%s expected status_message %q, got %q", tc.id, tc.message, rec.StatusMessage)
			}
		}

		// 直接对已调度与 DesiredStopped 容器调用 ScheduleOne 应幂等跳过。
		for _, skipRec := range []struct {
			id              string
			expectedVersion uint64
			expectedEpoch   uint64
		}{
			{cAlready.ID, cAlready.Version, cAlready.PlacementEpoch},
			{"c-stopped-desired", 1, 0},
		} {
			got, ok, err := sched.ScheduleOne(skipRec.id)
			if err != nil || ok {
				t.Fatalf("ScheduleOne(%s) expected (false, nil), got (ok=%v, err=%v)", skipRec.id, ok, err)
			}
			if got.Version != skipRec.expectedVersion || got.PlacementEpoch != skipRec.expectedEpoch {
				t.Fatalf("ScheduleOne(%s) mutated skipped container: version %d->%d epoch %d->%d",
					skipRec.id, skipRec.expectedVersion, got.Version, skipRec.expectedEpoch, got.PlacementEpoch)
			}
		}

		// 二次调用无可用容量时应保持幂等，不增加多余版本号写盘。
		before, err := st.GetContainer("c-3")
		if err != nil {
			t.Fatalf("get c-3: %v", err)
		}
		n2, err := sched.SchedulePending()
		if err != nil || n2 != 0 {
			t.Fatalf("second SchedulePending expected (0, nil), got (%d, %v)", n2, err)
		}
		after, err := st.GetContainer("c-3")
		if err != nil {
			t.Fatalf("get c-3 after: %v", err)
		}
		if after.Version != before.Version {
			t.Fatalf("expected no redundant WAL write when status_message unchanged: version %d -> %d", before.Version, after.Version)
		}
	})

	t.Run("Stopped容器经ScheduleOne原地唤醒时不双扣磁盘", func(t *testing.T) {
		st := newTestStore(t)
		mustUpsertNode(t, st, makeReadyNode("node-disk",
			domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 1000},
			domain.ResourceSpec{},
		))
		req := domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 800}
		c := mustCreateContainer(t, st, makePendingContainer("c-wake", req, time.Now().UTC()))
		c, err := st.AssignContainer(c.ID, "node-disk", c.Version)
		if err != nil {
			t.Fatalf("assign c-wake: %v", err)
		}
		// 停止后节点保留 800MB 磁盘，仅余 200MB 账面磁盘；校验释放与唤醒后预扣均准确无双扣。
		c, err = st.UpdateContainerState(c.ID, c.Version, func(rec *domain.ContainerRecord) error {
			rec.DesiredState = domain.DesiredRunning
			rec.ActualState = domain.ActualStopped
			return nil
		})
		if err != nil {
			t.Fatalf("stop c-wake: %v", err)
		}
		nodeAfterStop, err := st.GetNode("node-disk")
		if err != nil {
			t.Fatalf("get node-disk after stop: %v", err)
		}
		if nodeAfterStop.Allocated != (domain.ResourceSpec{DiskMB: 800}) {
			t.Fatalf("expected node-disk allocated {0,0,800} after stop, got %+v", nodeAfterStop.Allocated)
		}

		sched := New(st, domain.StrategyBinPack)
		woken, ok, err := sched.ScheduleOne(c.ID)
		if err != nil || !ok {
			t.Fatalf("ScheduleOne wake failed: ok=%v err=%v", ok, err)
		}
		if woken.NodeID != "node-disk" || woken.ActualState != domain.ActualScheduled || woken.PlacementEpoch != c.PlacementEpoch+1 {
			t.Fatalf("unexpected woken container: %+v", woken)
		}
		nodeAfterWake, err := st.GetNode("node-disk")
		if err != nil {
			t.Fatalf("get node-disk after wake: %v", err)
		}
		if nodeAfterWake.Allocated != req {
			t.Fatalf("expected node-disk allocated %+v after wake, got %+v", req, nodeAfterWake.Allocated)
		}
	})

	t.Run("并发争抢双节点静态端口时自动重试次优节点", func(t *testing.T) {
		st := newTestStore(t)
		cap3D := domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4000}
		mustUpsertNode(t, st, makeReadyNode("node-a", cap3D, domain.ResourceSpec{}))
		mustUpsertNode(t, st, makeReadyNode("node-b", cap3D, domain.ResourceSpec{}))

		now := time.Now().UTC()
		req := domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 1000}
		for i := 0; i < 2; i++ {
			c := makePendingContainer(fmt.Sprintf("c-port-%d", i), req, now)
			c.Spec.Ports = []domain.PortMapping{{ContainerPort: 80, HostPort: 18080, Protocol: "tcp"}}
			mustCreateContainer(t, st, c)
		}

		sched := New(st, domain.StrategyBinPack)
		start := make(chan struct{})
		var wg sync.WaitGroup
		results := make(chan struct {
			node string
			ok   bool
			err  error
		}, 2)

		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				rec, ok, err := sched.ScheduleOne(fmt.Sprintf("c-port-%d", idx))
				results <- struct {
					node string
					ok   bool
					err  error
				}{node: rec.NodeID, ok: ok, err: err}
			}(i)
		}
		close(start)
		wg.Wait()
		close(results)

		seen := map[string]int{}
		for r := range results {
			if r.err != nil || !r.ok {
				t.Fatalf("expected both port-constrained containers scheduled via fallback, got ok=%v err=%v node=%s", r.ok, r.err, r.node)
			}
			seen[r.node]++
		}
		if seen["node-a"] != 1 || seen["node-b"] != 1 {
			t.Fatalf("expected one container on node-a and one on node-b, got %v", seen)
		}
	})
}

// hookStore 嵌入真实 *store.Store，仅在 UpdateContainerState 转发前执行一次并发副作用，
// 用于确定性复现 markInsufficientCapacity 提交窗口内的版本冲突与容器删除。
type hookStore struct {
	*store.Store
	beforeUpdate func(containerID string)
}

func (h *hookStore) UpdateContainerState(containerID string, expectedVersion uint64, mutate func(*domain.ContainerRecord) error) (domain.ContainerRecord, error) {
	if h.beforeUpdate != nil {
		h.beforeUpdate(containerID)
	}
	return h.Store.UpdateContainerState(containerID, expectedVersion, mutate)
}

// TestSchedulerMarkInsufficientCapacityPropagatesErrors 验证无可用节点进入 markInsufficientCapacity 时，
// 若容器在提交前被并发修改或删除，ScheduleOne 原样透传 ErrVersionConflict/ErrNotFound 而非静默吞掉；
// 同时确认 SchedulePending 仍会跳过这两个并发错误而不阻断后续容器。
func TestSchedulerMarkInsufficientCapacityPropagatesErrors(t *testing.T) {
	req := domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 1000}

	t.Run("UpdateContainerState版本冲突时ScheduleOne透传ErrVersionConflict", func(t *testing.T) {
		st := newTestStore(t)
		c := mustCreateContainer(t, st, makePendingContainer("c-conflict", req, time.Now().UTC()))

		hooked := &hookStore{
			Store: st,
			beforeUpdate: func(containerID string) {
				// 模拟另一并发请求在 ScheduleOne 写 status_message 前先一步修改了容器。
				if _, err := st.UpdateContainerState(containerID, c.Version, func(rec *domain.ContainerRecord) error {
					rec.DesiredState = domain.DesiredStopped
					return nil
				}); err != nil {
					t.Errorf("concurrent stop failed: %v", err)
				}
			},
		}
		sched := &Scheduler{store: hooked, strategy: domain.StrategyBinPack}

		_, ok, err := sched.ScheduleOne(c.ID)
		if ok {
			t.Fatalf("expected scheduled=false on version conflict")
		}
		if !errors.Is(err, store.ErrVersionConflict) {
			t.Fatalf("expected ErrVersionConflict, got %v", err)
		}
	})

	t.Run("UpdateContainerState容器不存在时ScheduleOne透传ErrNotFound", func(t *testing.T) {
		st := newTestStore(t)
		c := mustCreateContainer(t, st, makePendingContainer("c-deleted", req, time.Now().UTC()))

		hooked := &hookStore{
			Store: st,
			beforeUpdate: func(containerID string) {
				// 模拟另一并发请求在 ScheduleOne 写 status_message 前彻底删除了容器。
				if err := st.FinalizeDeleteContainer(containerID, c.Version); err != nil {
					t.Errorf("concurrent delete failed: %v", err)
				}
			},
		}
		sched := &Scheduler{store: hooked, strategy: domain.StrategyBinPack}

		_, ok, err := sched.ScheduleOne(c.ID)
		if ok {
			t.Fatalf("expected scheduled=false when container deleted")
		}
		if !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("expected ErrNotFound, got %v", err)
		}
	})

	t.Run("SchedulePending跳过markInsufficientCapacity阶段的版本冲突与不存在错误", func(t *testing.T) {
		st := newTestStore(t)
		base := time.Date(2027, 1, 1, 1, 0, 0, 0, time.UTC)
		cConflict := mustCreateContainer(t, st, makePendingContainer("c-1-conflict", req, base))
		cDeleted := mustCreateContainer(t, st, makePendingContainer("c-2-deleted", req, base.Add(time.Second)))
		cRemain := mustCreateContainer(t, st, makePendingContainer("c-3-remain", req, base.Add(2*time.Second)))

		hooked := &hookStore{
			Store: st,
			beforeUpdate: func(containerID string) {
				switch containerID {
				case cConflict.ID:
					if _, err := st.UpdateContainerState(containerID, cConflict.Version, func(rec *domain.ContainerRecord) error {
						rec.DesiredState = domain.DesiredStopped
						return nil
					}); err != nil {
						t.Errorf("concurrent stop c-1 failed: %v", err)
					}
				case cDeleted.ID:
					if err := st.FinalizeDeleteContainer(containerID, cDeleted.Version); err != nil {
						t.Errorf("concurrent delete c-2 failed: %v", err)
					}
				}
			},
		}
		sched := &Scheduler{store: hooked, strategy: domain.StrategyBinPack}

		n, err := sched.SchedulePending()
		if err != nil || n != 0 {
			t.Fatalf("SchedulePending expected (0, nil), got (%d, %v)", n, err)
		}
		gotRemain, err := st.GetContainer(cRemain.ID)
		if err != nil {
			t.Fatalf("get %s: %v", cRemain.ID, err)
		}
		if gotRemain.StatusMessage != "insufficient capacity" {
			t.Fatalf("expected %s to still be processed with status 'insufficient capacity', got %q", cRemain.ID, gotRemain.StatusMessage)
		}
	})
}

// TestSchedulerWakeupPrefersHomeNodeOnTie 验证停在字典序靠后节点 node-b 上的 Stopped/Failed 容器，
// 在与空节点 node-a 打分完全相等时优先原地唤醒不迁移，并核验停止后与唤醒后的节点资源账本。
func TestSchedulerWakeupPrefersHomeNodeOnTie(t *testing.T) {
	cap3D := domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 1000}
	req := domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 800}

	for _, tc := range []struct {
		name     string
		strategy domain.ScheduleStrategy
		state    domain.ActualState
	}{
		{name: "BinPack_Stopped优先原节点node-b", strategy: domain.StrategyBinPack, state: domain.ActualStopped},
		{name: "Spread_Stopped优先原节点node-b", strategy: domain.StrategySpread, state: domain.ActualStopped},
		{name: "BinPack_Failed优先原节点node-b", strategy: domain.StrategyBinPack, state: domain.ActualFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := newTestStore(t)
			mustUpsertNode(t, st, makeReadyNode("node-a", cap3D, domain.ResourceSpec{}))
			mustUpsertNode(t, st, makeReadyNode("node-b", cap3D, domain.ResourceSpec{}))

			c := mustCreateContainer(t, st, makePendingContainer("c-home", req, time.Now().UTC()))
			c, err := st.AssignContainer(c.ID, "node-b", c.Version)
			if err != nil {
				t.Fatalf("assign to node-b: %v", err)
			}
			// 切为 Stopped/Failed（保留 DesiredRunning 模拟后续显式 StartContainer 唤醒前的状态）。
			c, err = st.UpdateContainerState(c.ID, c.Version, func(rec *domain.ContainerRecord) error {
				rec.DesiredState = domain.DesiredRunning
				rec.ActualState = tc.state
				return nil
			})
			if err != nil {
				t.Fatalf("transition to %s: %v", tc.state, err)
			}

			nodeABefore, err := st.GetNode("node-a")
			if err != nil {
				t.Fatalf("get node-a: %v", err)
			}
			nodeBBefore, err := st.GetNode("node-b")
			if err != nil {
				t.Fatalf("get node-b: %v", err)
			}
			if nodeBBefore.Allocated != (domain.ResourceSpec{DiskMB: 800}) {
				t.Fatalf("expected node-b allocated {0,0,800} after %s, got %+v", tc.state, nodeBBefore.Allocated)
			}
			if nodeABefore.Allocated != (domain.ResourceSpec{}) {
				t.Fatalf("expected node-a allocated {0,0,0}, got %+v", nodeABefore.Allocated)
			}

			sched := New(st, tc.strategy)
			// 确认两台节点在扣除原节点保留 DiskMB 后打分确实完全相等，从而证明选中 node-b 来自原节点优先规则。
			scoreA := sched.ScoreNode(c, nodeABefore)
			scoreB := sched.ScoreNode(c, nodeBBefore)
			if scoreA != scoreB {
				t.Fatalf("expected equal score between node-a and node-b, got %v vs %v", scoreA, scoreB)
			}

			woken, ok, err := sched.ScheduleOne(c.ID)
			if err != nil || !ok {
				t.Fatalf("ScheduleOne wake failed: ok=%v err=%v", ok, err)
			}
			if woken.NodeID != "node-b" {
				t.Fatalf("expected wakeup to stay on home node-b, got migrated to %s", woken.NodeID)
			}
			if woken.ActualState != domain.ActualScheduled || woken.PlacementEpoch != c.PlacementEpoch+1 {
				t.Fatalf("unexpected woken container state/epoch: %+v", woken)
			}

			nodeAAfter, err := st.GetNode("node-a")
			if err != nil {
				t.Fatalf("get node-a after wake: %v", err)
			}
			nodeBAfter, err := st.GetNode("node-b")
			if err != nil {
				t.Fatalf("get node-b after wake: %v", err)
			}
			if nodeBAfter.Allocated != req {
				t.Fatalf("expected node-b allocated %+v after wake, got %+v", req, nodeBAfter.Allocated)
			}
			if nodeAAfter.Allocated != (domain.ResourceSpec{}) {
				t.Fatalf("expected node-a to remain untouched {0,0,0}, got %+v", nodeAAfter.Allocated)
			}
		})
	}
}

// TestSchedulerRespectsPinnedNodeID 验证固定节点容器不会被调度至其他健康节点，
// 且固定节点缺失、失联或排空时明确记录 "pinned node <id> unavailable"（容量不足时保留 "insufficient capacity"）。
func TestSchedulerRespectsPinnedNodeID(t *testing.T) {
	cap3D := domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4000}
	req := domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 1000}

	st := newTestStore(t)
	nodeB := makeReadyNode("node-b", cap3D, domain.ResourceSpec{})
	mustUpsertNode(t, st, nodeB)

	pinned := makePendingContainer("c-pinned", req, time.Now().UTC())
	pinned.PinnedNodeID = "node-a"
	pinned.Spec.Volumes = []domain.VolumeMount{{Type: domain.VolumeTypeVolume, Name: "data", Target: "/data"}}
	pinned = mustCreateContainer(t, st, pinned)

	sched := New(st, domain.StrategyBinPack)

	// 1. node-a 缺失时不得调度至 node-b，且状态信息明确提示 pinned node unavailable。
	got, ok, err := sched.ScheduleOne(pinned.ID)
	if err != nil || ok {
		t.Fatalf("expected pinned container not scheduled when node-a missing: ok=%v err=%v", ok, err)
	}
	if got.StatusMessage != "pinned node node-a unavailable" {
		t.Fatalf("expected 'pinned node node-a unavailable', got %q", got.StatusMessage)
	}
	// 幂等性校验：重复调度不应递增 Version。
	got2, ok, err := sched.ScheduleOne(pinned.ID)
	if err != nil || ok {
		t.Fatalf("second ScheduleOne failed: ok=%v err=%v", ok, err)
	}
	if got2.Version != got.Version {
		t.Fatalf("expected idempotent status message without version bump: %d -> %d", got.Version, got2.Version)
	}

	// 2. node-a Unreachable 时仍不得调度至 node-b。
	nodeA := makeReadyNode("node-a", cap3D, domain.ResourceSpec{})
	nodeA.Connectivity = domain.NodeUnreachable
	mustUpsertNode(t, st, nodeA)
	if cands := sched.FilterNodes(got2, st.ListNodes()); len(cands) != 0 {
		t.Fatalf("expected 0 candidates when pinned node-a unreachable, got %+v", cands)
	}
	got, ok, err = sched.ScheduleOne(pinned.ID)
	if err != nil || ok || got.StatusMessage != "pinned node node-a unavailable" {
		t.Fatalf("unreachable node-a: ok=%v err=%v msg=%q", ok, err, got.StatusMessage)
	}

	// 3. node-a Draining 时仍不得调度至 node-b。
	nodeA.Connectivity = domain.NodeReady
	nodeA.Draining = true
	mustUpsertNode(t, st, nodeA)
	got, ok, err = sched.ScheduleOne(pinned.ID)
	if err != nil || ok || got.StatusMessage != "pinned node node-a unavailable" {
		t.Fatalf("draining node-a: ok=%v err=%v msg=%q", ok, err, got.StatusMessage)
	}

	// 4. node-a Ready 但容量已满时应记录 "insufficient capacity"，而不是 unavailable。
	nodeA.Draining = false
	nodeA.Allocated = cap3D
	mustUpsertNode(t, st, nodeA)
	got, ok, err = sched.ScheduleOne(pinned.ID)
	if err != nil || ok || got.StatusMessage != "insufficient capacity" {
		t.Fatalf("full ready node-a: ok=%v err=%v msg=%q", ok, err, got.StatusMessage)
	}

	// 5. node-a 恢复容量后应重新调度回 node-a。
	nodeA.Allocated = domain.ResourceSpec{}
	mustUpsertNode(t, st, nodeA)
	got, ok, err = sched.ScheduleOne(pinned.ID)
	if err != nil || !ok {
		t.Fatalf("expected pinned container scheduled back to node-a: ok=%v err=%v", ok, err)
	}
	if got.NodeID != "node-a" || got.ActualState != domain.ActualScheduled {
		t.Fatalf("expected container on node-a Scheduled, got node=%q state=%s", got.NodeID, got.ActualState)
	}

	// 6. 非固定容器在所有节点不可用时仍记录 "insufficient capacity"。
	nodeA.Draining = true
	mustUpsertNode(t, st, nodeA)
	nodeB.Draining = true
	mustUpsertNode(t, st, nodeB)
	plain := mustCreateContainer(t, st, makePendingContainer("c-non-pinned", req, time.Now().UTC()))
	plainGot, ok, err := sched.ScheduleOne(plain.ID)
	if err != nil || ok || plainGot.StatusMessage != "insufficient capacity" {
		t.Fatalf("non-pinned container: ok=%v err=%v msg=%q", ok, err, plainGot.StatusMessage)
	}
}
