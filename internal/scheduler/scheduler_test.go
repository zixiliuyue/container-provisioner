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

func int64Ptr(v int64) *int64 {
	return &v
}

// TestSchedulerTaintsFilteringAndPreferNoScheduleTier 验证 NoSchedule/NoExecute 硬过滤（含 0 秒宽限防活锁）、
// 容忍匹配语义以及 PreferNoSchedule 的词典序分层排序严格高于资源分与软亲和分。
func TestSchedulerTaintsFilteringAndPreferNoScheduleTier(t *testing.T) {
	cap3D := domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4000}
	req := domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 1000}

	t.Run("NoSchedule与NoExecute及0秒宽限硬过滤", func(t *testing.T) {
		st := newTestStore(t)
		sched := New(st, domain.StrategyBinPack)

		nodes := []domain.NodeRecord{
			{
				ID:           "n-nosched",
				Connectivity: domain.NodeReady,
				Capacity:     cap3D,
				Taints:       []domain.Taint{{Key: "dedicated", Value: "gpu", Effect: domain.TaintEffectNoSchedule}},
			},
			{
				ID:           "n-noexec-untol",
				Connectivity: domain.NodeReady,
				Capacity:     cap3D,
				Taints:       []domain.Taint{{Key: "maint", Value: "true", Effect: domain.TaintEffectNoExecute}},
			},
			{
				ID:           "n-noexec-zero",
				Connectivity: domain.NodeReady,
				Capacity:     cap3D,
				Taints:       []domain.Taint{{Key: "drain-soon", Value: "1", Effect: domain.TaintEffectNoExecute}},
			},
			{
				ID:           "n-noexec-grace",
				Connectivity: domain.NodeReady,
				Capacity:     cap3D,
				Taints:       []domain.Taint{{Key: "evict-later", Value: "1", Effect: domain.TaintEffectNoExecute}},
			},
			{
				ID:           "n-noexec-inf",
				Connectivity: domain.NodeReady,
				Capacity:     cap3D,
				Taints:       []domain.Taint{{Key: "infra", Value: "yes", Effect: domain.TaintEffectNoExecute}},
			},
		}

		c := makePendingContainer("c-taints", req, time.Now().UTC())
		c.Spec.Tolerations = []domain.Toleration{
			{Key: "drain-soon", Operator: domain.TolerationOpEqual, Value: "1", Effect: domain.TaintEffectNoExecute, TolerationSeconds: int64Ptr(0)},
			{Key: "evict-later", Operator: domain.TolerationOpEqual, Value: "1", Effect: domain.TaintEffectNoExecute, TolerationSeconds: int64Ptr(60)},
			{Key: "infra", Operator: domain.TolerationOpExists, Effect: domain.TaintEffectNoExecute},
		}

		got := sched.FilterNodes(c, nodes)
		if len(got) != 2 || got[0].ID != "n-noexec-grace" || got[1].ID != "n-noexec-inf" {
			ids := make([]string, len(got))
			for i, n := range got {
				ids[i] = n.ID
			}
			t.Fatalf("expected [n-noexec-grace n-noexec-inf], got %v", ids)
		}

		// 容忍 NoSchedule 后应允许落点。
		c.Spec.Tolerations = append(c.Spec.Tolerations, domain.Toleration{
			Key: "dedicated", Value: "gpu", Effect: domain.TaintEffectNoSchedule,
		})
		got = sched.FilterNodes(c, nodes)
		if len(got) != 3 || got[0].ID != "n-nosched" {
			ids := make([]string, len(got))
			for i, n := range got {
				ids[i] = n.ID
			}
			t.Fatalf("expected n-nosched allowed when tolerated, got %v", ids)
		}
	})

	t.Run("PreferNoSchedule词典序分层严格优于满分资源与软亲和", func(t *testing.T) {
		st := newTestStore(t)
		// node-tainted：BinPack 资源得分最高（放入后 100% 满载）且命中 weight=100 节点软亲和（总分 200），但有 1 个未容忍 PreferNoSchedule。
		tainted := makeReadyNode("node-tainted", cap3D, domain.ResourceSpec{CPUMillis: 3000, MemoryMB: 3072, DiskMB: 3000})
		tainted.Labels = map[string]string{"tier": "hot"}
		tainted.Taints = []domain.Taint{{Key: "avoid", Value: "yes", Effect: domain.TaintEffectPreferNoSchedule}}

		// node-tolerated：低资源分（放入后 25%）且无软亲和命中，但 PreferNoSchedule 污点已被容器容忍（untolerated=0）。
		tolerated := makeReadyNode("node-tolerated", cap3D, domain.ResourceSpec{})
		tolerated.Labels = map[string]string{"tier": "cold"}
		tolerated.Taints = []domain.Taint{{Key: "ok-soft", Value: "yes", Effect: domain.TaintEffectPreferNoSchedule}}

		// node-two-taints：2 个未容忍 PreferNoSchedule，用于验证 1 个未容忍严格优于 2 个未容忍。
		twoTaints := makeReadyNode("node-two-taints", cap3D, domain.ResourceSpec{CPUMillis: 3000, MemoryMB: 3072, DiskMB: 3000})
		twoTaints.Labels = map[string]string{"tier": "hot"}
		twoTaints.Taints = []domain.Taint{
			{Key: "avoid", Value: "yes", Effect: domain.TaintEffectPreferNoSchedule},
			{Key: "cost", Value: "high", Effect: domain.TaintEffectPreferNoSchedule},
		}

		mustUpsertNode(t, st, tainted)
		mustUpsertNode(t, st, twoTaints)
		mustUpsertNode(t, st, tolerated)

		c := makePendingContainer("c-prefer-tier", req, time.Now().UTC())
		c.Spec.Tolerations = []domain.Toleration{
			{Key: "ok-soft", Value: "yes", Effect: domain.TaintEffectPreferNoSchedule},
		}
		c.Spec.Affinity = &domain.AffinitySpec{
			NodeAffinity: &domain.NodeAffinitySpec{
				PreferredDuringScheduling: []domain.PreferredSchedulingTerm{
					{
						Weight: 100,
						Preference: domain.NodeSelectorTerm{
							MatchExpressions: []domain.LabelSelectorRequirement{
								{Key: "tier", Operator: domain.LabelOpIn, Values: []string{"hot"}},
							},
						},
					},
				},
			},
		}
		c = mustCreateContainer(t, st, c)

		sched := New(st, domain.StrategyBinPack)
		// 核验 ScoreNode 与 ScoreCandidate 数值口径：
		// ScoreNode 对 tainted 返回 100 + 100 - 1000*1 = -800；对 tolerated 返回 25。
		if s := sched.ScoreNode(c, tainted); math.Abs(s-(-800.0)) > 1e-9 {
			t.Fatalf("expected ScoreNode(tainted)=-800, got %v", s)
		}
		if s := sched.ScoreNode(c, tolerated); math.Abs(s-25.0) > 1e-9 {
			t.Fatalf("expected ScoreNode(tolerated)=25, got %v", s)
		}
		if untol, total := sched.ScoreCandidate(c, tainted, nil, nil); untol != 1 || math.Abs(total-200.0) > 1e-9 {
			t.Fatalf("expected ScoreCandidate(tainted)=(1, 200), got (%d, %v)", untol, total)
		}
		if untol, total := sched.ScoreCandidate(c, tolerated, nil, nil); untol != 0 || math.Abs(total-25.0) > 1e-9 {
			t.Fatalf("expected ScoreCandidate(tolerated)=(0, 25), got (%d, %v)", untol, total)
		}

		ranked := sched.rankCandidates(c, []domain.NodeRecord{twoTaints, tainted, tolerated})
		if len(ranked) != 3 || ranked[0].node.ID != "node-tolerated" || ranked[1].node.ID != "node-tainted" || ranked[2].node.ID != "node-two-taints" {
			t.Fatalf("unexpected rank order: %+v", ranked)
		}

		got, ok, err := sched.ScheduleOne(c.ID)
		if err != nil || !ok {
			t.Fatalf("ScheduleOne failed: ok=%v err=%v", ok, err)
		}
		if got.NodeID != "node-tolerated" {
			t.Fatalf("expected node-tolerated (0 untolerated PreferNoSchedule) to win, got %s", got.NodeID)
		}
	})
}

// TestSchedulerNodeAffinityRequiredAndPreferred 验证节点硬亲和 OR-of-ANDs（含缺失键语义）
// 以及软亲和按权重归一化打破资源同分平局。
func TestSchedulerNodeAffinityRequiredAndPreferred(t *testing.T) {
	cap3D := domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4000}
	req := domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 1000}

	st := newTestStore(t)
	nMismatch := makeReadyNode("n-a-mismatch", cap3D, domain.ResourceSpec{})
	nMismatch.Labels = map[string]string{"env": "dev", "gpu": "t4"}

	nTerm1LowPref := makeReadyNode("n-b-term1-low", cap3D, domain.ResourceSpec{})
	// 显式置 rack="r9"，避免缺失键按 NotIn 语义误命中 weight=80 偏好。
	nTerm1LowPref.Labels = map[string]string{"env": "prod", "arch": "amd64", "ssd": "true", "rack": "r9"}

	nTerm2HighPref := makeReadyNode("n-c-term2-high", cap3D, domain.ResourceSpec{})
	nTerm2HighPref.Labels = map[string]string{"zone": "az2", "disk": "nvme", "rack": "r1"}

	nMissingNoLegacy := makeReadyNode("n-d-missing-key", cap3D, domain.ResourceSpec{})
	nMissingNoLegacy.Labels = map[string]string{"env": "prod", "arch": "amd64", "legacy": "true"}

	mustUpsertNode(t, st, nMismatch)
	mustUpsertNode(t, st, nTerm1LowPref)
	mustUpsertNode(t, st, nTerm2HighPref)
	mustUpsertNode(t, st, nMissingNoLegacy)

	c := makePendingContainer("c-node-aff", req, time.Now().UTC())
	c.Spec.Affinity = &domain.AffinitySpec{
		NodeAffinity: &domain.NodeAffinitySpec{
			// Term1: env In [prod] AND arch == amd64 AND legacy DoesNotExist
			// OR Term2: zone In [az2] AND disk Exists
			RequiredDuringScheduling: []domain.NodeSelectorTerm{
				{
					MatchExpressions: []domain.LabelSelectorRequirement{
						{Key: "env", Operator: domain.LabelOpIn, Values: []string{"prod"}},
						{Key: "arch", Operator: domain.LabelOpIn, Values: []string{"amd64"}},
						{Key: "legacy", Operator: domain.LabelOpDoesNotExist},
					},
				},
				{
					MatchExpressions: []domain.LabelSelectorRequirement{
						{Key: "zone", Operator: domain.LabelOpIn, Values: []string{"az2"}},
						{Key: "disk", Operator: domain.LabelOpExists},
					},
				},
			},
			// 总权重 20 + 80 = 100：nTerm1LowPref 命中 20%，nTerm2HighPref 命中 80%。
			PreferredDuringScheduling: []domain.PreferredSchedulingTerm{
				{
					Weight: 20,
					Preference: domain.NodeSelectorTerm{
						MatchExpressions: []domain.LabelSelectorRequirement{
							{Key: "ssd", Operator: domain.LabelOpIn, Values: []string{"true"}},
						},
					},
				},
				{
					Weight: 80,
					Preference: domain.NodeSelectorTerm{
						MatchExpressions: []domain.LabelSelectorRequirement{
							{Key: "rack", Operator: domain.LabelOpNotIn, Values: []string{"r9"}},
						},
					},
				},
			},
		},
	}
	c = mustCreateContainer(t, st, c)

	sched := New(st, domain.StrategyBinPack)
	cands := sched.FilterNodes(c, st.ListNodes())
	if len(cands) != 2 || cands[0].ID != "n-b-term1-low" || cands[1].ID != "n-c-term2-high" {
		ids := make([]string, len(cands))
		for i, n := range cands {
			ids[i] = n.ID
		}
		t.Fatalf("expected [n-b-term1-low n-c-term2-high], got %v", ids)
	}

	// 资源分均为 25；nTerm1LowPref 软分 20（总 45），nTerm2HighPref 软分 80（总 105）。
	if s := sched.ScoreNode(c, nTerm1LowPref); math.Abs(s-45.0) > 1e-9 {
		t.Fatalf("expected nTerm1LowPref score 45, got %v", s)
	}
	if s := sched.ScoreNode(c, nTerm2HighPref); math.Abs(s-105.0) > 1e-9 {
		t.Fatalf("expected nTerm2HighPref score 105, got %v", s)
	}

	got, ok, err := sched.ScheduleOne(c.ID)
	if err != nil || !ok {
		t.Fatalf("ScheduleOne failed: ok=%v err=%v", ok, err)
	}
	if got.NodeID != "n-c-term2-high" {
		t.Fatalf("expected n-c-term2-high to win preferred tie-break, got %s", got.NodeID)
	}
}

// TestSchedulerContainerAffinityAndAntiAffinity 覆盖隐式 node/hostname 拓扑回退、自定义 zone 拓扑、
// 缺失拓扑键拒绝反亲和、仅活跃占位状态生效、自身排除、子集 FilterNodes 感知跨节点同伴及多规则归一化打分。
func TestSchedulerContainerAffinityAndAntiAffinity(t *testing.T) {
	cap3D := domain.ResourceSpec{CPUMillis: 8000, MemoryMB: 8192, DiskMB: 8000}
	req := domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 1000}

	makeNode := func(id string, labels map[string]string) domain.NodeRecord {
		n := makeReadyNode(id, cap3D, domain.ResourceSpec{})
		n.Labels = labels
		return n
	}

	placePeer := func(t *testing.T, st *store.Store, id, nodeID string, labels map[string]string, state domain.ActualState) domain.ContainerRecord {
		t.Helper()
		p := makePendingContainer(id, req, time.Now().UTC())
		p.Spec.Labels = labels
		p = mustCreateContainer(t, st, p)
		if nodeID != "" && state != domain.ActualPending {
			var err error
			p, err = st.AssignContainer(p.ID, nodeID, p.Version)
			if err != nil {
				t.Fatalf("assign peer %s to %s: %v", id, nodeID, err)
			}
			if state != domain.ActualScheduled {
				p, err = st.UpdateContainerState(p.ID, p.Version, func(rec *domain.ContainerRecord) error {
					rec.ActualState = state
					return nil
				})
				if err != nil {
					t.Fatalf("set peer %s state %s: %v", id, state, err)
				}
			}
		}
		return p
	}

	t.Run("隐式node与hostname拓扑回退及子集FilterNodes感知", func(t *testing.T) {
		st := newTestStore(t)
		n1 := mustUpsertNode(t, st, makeNode("node-1", map[string]string{}))
		n2 := mustUpsertNode(t, st, makeNode("node-2", map[string]string{}))
		n3 := mustUpsertNode(t, st, makeNode("node-3", map[string]string{"hostname": "host-shared"}))
		n4 := mustUpsertNode(t, st, makeNode("node-4", map[string]string{"hostname": "host-shared"}))

		placePeer(t, st, "web-1", "node-1", map[string]string{"app": "web"}, domain.ActualRunning)
		placePeer(t, st, "cache-3", "node-3", map[string]string{"app": "cache"}, domain.ActualScheduled)

		sched := New(st, domain.StrategyBinPack)

		// AntiAffinity on implicit "node": node-1 被占用，node-2 空闲；只传入子集 [n1] 或 [n2] 也应精确判断。
		cAntiNode := makePendingContainer("web-2", req, time.Now().UTC())
		cAntiNode.Spec.Affinity = &domain.AffinitySpec{
			ContainerAntiAffinity: &domain.ContainerAffinityRule{
				RequiredDuringScheduling: []domain.ContainerAffinityTerm{
					{
						LabelSelector: domain.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
						TopologyKey:   "node",
					},
				},
			},
		}
		if got := sched.FilterNodes(cAntiNode, []domain.NodeRecord{n1}); len(got) != 0 {
			t.Fatalf("expected node-1 blocked by implicit node anti-affinity, got %+v", got)
		}
		if got := sched.FilterNodes(cAntiNode, []domain.NodeRecord{n1, n2}); len(got) != 1 || got[0].ID != "node-2" {
			t.Fatalf("expected only node-2 allowed, got %+v", got)
		}

		// Affinity on "hostname": 即使只传子集 [n4]，仍能从 store 看到 node-3 上共享 hostname="host-shared" 的 cache-3。
		cAffHost := makePendingContainer("api-1", req, time.Now().UTC())
		cAffHost.Spec.Affinity = &domain.AffinitySpec{
			ContainerAffinity: &domain.ContainerAffinityRule{
				RequiredDuringScheduling: []domain.ContainerAffinityTerm{
					{
						LabelSelector: domain.LabelSelector{MatchLabels: map[string]string{"app": "cache"}},
						TopologyKey:   "hostname",
					},
				},
			},
		}
		if got := sched.FilterNodes(cAffHost, []domain.NodeRecord{n4}); len(got) != 1 || got[0].ID != "node-4" {
			t.Fatalf("expected node-4 matched via shared hostname label and subset FilterNodes, got %+v", got)
		}
		if got := sched.FilterNodes(cAffHost, []domain.NodeRecord{n2, n3}); len(got) != 1 || got[0].ID != "node-3" {
			t.Fatalf("expected only node-3 matched by hostname affinity, got %+v", got)
		}
	})

	t.Run("自定义zone拓扑_缺失zone节点在Required反亲和下严格拒绝_且仅活跃状态占位", func(t *testing.T) {
		st := newTestStore(t)
		nZoneA1 := mustUpsertNode(t, st, makeNode("n-az1-1", map[string]string{"zone": "az1"}))
		nZoneA2 := mustUpsertNode(t, st, makeNode("n-az1-2", map[string]string{"zone": "az1"}))
		nZoneB := mustUpsertNode(t, st, makeNode("n-az2-1", map[string]string{"zone": "az2"}))
		nZoneC := mustUpsertNode(t, st, makeNode("n-az3-1", map[string]string{"zone": "az3"}))
		nZoneD := mustUpsertNode(t, st, makeNode("n-az4-1", map[string]string{"zone": "az4"}))
		nNoZone := mustUpsertNode(t, st, makeNode("n-no-zone", map[string]string{}))

		// 在 az1..az4 放置各种生命周期状态的 db 副本：
		// az1: Stopped / Failed / Pending -> 非活跃，不阻塞反亲和！
		// az2: Scheduled -> 活跃，阻塞！
		// az3: Starting -> 活跃，阻塞！
		// az4: Stopping -> 活跃，阻塞！
		placePeer(t, st, "db-stopped", nZoneA1.ID, map[string]string{"app": "db"}, domain.ActualStopped)
		placePeer(t, st, "db-failed", nZoneA1.ID, map[string]string{"app": "db"}, domain.ActualFailed)
		placePeer(t, st, "db-pending", "", map[string]string{"app": "db"}, domain.ActualPending)
		placePeer(t, st, "db-sched", nZoneB.ID, map[string]string{"app": "db"}, domain.ActualScheduled)
		placePeer(t, st, "db-start", nZoneC.ID, map[string]string{"app": "db"}, domain.ActualStarting)
		placePeer(t, st, "db-stop", nZoneD.ID, map[string]string{"app": "db"}, domain.ActualStopping)

		// 待调度自身若已在 az1（例如直接调用 FilterNodes 或重调度），不得阻塞自身。
		self := placePeer(t, st, "db-self", nZoneA1.ID, map[string]string{"app": "db"}, domain.ActualRunning)
		self.Spec.Affinity = &domain.AffinitySpec{
			ContainerAntiAffinity: &domain.ContainerAffinityRule{
				RequiredDuringScheduling: []domain.ContainerAffinityTerm{
					{
						LabelSelector: domain.LabelSelector{MatchLabels: map[string]string{"app": "db"}},
						TopologyKey:   "zone",
					},
				},
			},
		}

		sched := New(st, domain.StrategyBinPack)
		got := sched.FilterNodes(self, []domain.NodeRecord{nZoneA1, nZoneA2, nZoneB, nZoneC, nZoneD, nNoZone})
		// nZoneA1 与 nZoneA2 均在 az1 且自身被排除、非活跃副本忽略 -> 均允许；
		// nZoneB/C/D 存在活跃副本 -> 拒绝；
		// nNoZone 缺少自定义 topologyKey="zone" -> 必须严格拒绝！
		if len(got) != 2 || got[0].ID != "n-az1-1" || got[1].ID != "n-az1-2" {
			ids := make([]string, len(got))
			for i, n := range got {
				ids[i] = n.ID
			}
			t.Fatalf("expected [n-az1-1 n-az1-2] (missing-zone and active peers rejected, inactive/self ignored), got %v", ids)
		}

		// 验证缺失自定义 topologyKey="zone" 在 Required ContainerAffinity 下同样拒绝：
		// 对于独立容器 client-1，db-self（Running 在 az1）与 db-sched（Scheduled 在 az2）均是活跃同伴，故 n-az1-2 与 n-az2-1 均命中。
		cAffZone := makePendingContainer("client-1", req, time.Now().UTC())
		cAffZone.Spec.Affinity = &domain.AffinitySpec{
			ContainerAffinity: &domain.ContainerAffinityRule{
				RequiredDuringScheduling: []domain.ContainerAffinityTerm{
					{
						LabelSelector: domain.LabelSelector{MatchLabels: map[string]string{"app": "db"}},
						TopologyKey:   "zone",
					},
				},
			},
		}
		affGot := sched.FilterNodes(cAffZone, []domain.NodeRecord{nZoneA2, nNoZone, nZoneB})
		if len(affGot) != 2 || affGot[0].ID != "n-az1-2" || affGot[1].ID != "n-az2-1" {
			ids := make([]string, len(affGot))
			for i, n := range affGot {
				ids[i] = n.ID
			}
			t.Fatalf("expected [n-az1-2 n-az2-1] matched for required zone affinity (missing zone rejected), got %v", ids)
		}
		// 若待调度对象为 db-self 本身，排除自身后 az1 再无其他活跃 db 同伴，故 n-az1-2 不应自匹配。
		cAffSelf := cAffZone
		cAffSelf.ID = self.ID
		selfAffGot := sched.FilterNodes(cAffSelf, []domain.NodeRecord{nZoneA2, nNoZone, nZoneB})
		if len(selfAffGot) != 1 || selfAffGot[0].ID != "n-az2-1" {
			ids := make([]string, len(selfAffGot))
			for i, n := range selfAffGot {
				ids[i] = n.ID
			}
			t.Fatalf("expected only [n-az2-1] when self excluded in required zone affinity, got %v", ids)
		}
	})

	t.Run("多规则Preferred归一化打分及缺失拓扑不得分", func(t *testing.T) {
		st := newTestStore(t)
		nBest := mustUpsertNode(t, st, makeNode("n-best", map[string]string{"zone": "az1", "tier": "fast"}))
		nPartial := mustUpsertNode(t, st, makeNode("n-partial", map[string]string{"zone": "az2", "tier": "slow"}))
		nNoZone := mustUpsertNode(t, st, makeNode("n-no-zone", map[string]string{"tier": "fast"}))

		peerCache := placePeer(t, st, "cache-1", nBest.ID, map[string]string{"app": "cache"}, domain.ActualRunning)
		peerBad := placePeer(t, st, "bad-1", nPartial.ID, map[string]string{"app": "noisy"}, domain.ActualRunning)
		// 回读节点最新已分配资源视图，确保下方 ScoreCandidate 与 store 实际容量一致。
		var err error
		if nBest, err = st.GetNode(nBest.ID); err != nil {
			t.Fatalf("get nBest: %v", err)
		}
		if nPartial, err = st.GetNode(nPartial.ID); err != nil {
			t.Fatalf("get nPartial: %v", err)
		}

		// 声明总权重 = NodeAffinity(20) + ContainerAffinity(30) + ContainerAntiAffinity(50) = 100。
		c := makePendingContainer("c-multi-pref", req, time.Now().UTC())
		c.Spec.Affinity = &domain.AffinitySpec{
			NodeAffinity: &domain.NodeAffinitySpec{
				PreferredDuringScheduling: []domain.PreferredSchedulingTerm{
					{
						Weight: 20,
						Preference: domain.NodeSelectorTerm{
							MatchExpressions: []domain.LabelSelectorRequirement{
								{Key: "tier", Operator: domain.LabelOpIn, Values: []string{"fast"}},
							},
						},
					},
				},
			},
			ContainerAffinity: &domain.ContainerAffinityRule{
				PreferredDuringScheduling: []domain.WeightedContainerAffinityTerm{
					{
						Weight: 30,
						Term: domain.ContainerAffinityTerm{
							LabelSelector: domain.LabelSelector{MatchLabels: map[string]string{"app": "cache"}},
							TopologyKey:   "zone",
						},
					},
				},
			},
			ContainerAntiAffinity: &domain.ContainerAffinityRule{
				PreferredDuringScheduling: []domain.WeightedContainerAffinityTerm{
					{
						Weight: 50,
						Term: domain.ContainerAffinityTerm{
							LabelSelector: domain.LabelSelector{MatchLabels: map[string]string{"app": "noisy"}},
							TopologyKey:   "zone",
						},
					},
				},
			},
		}
		c = mustCreateContainer(t, st, c)

		sched := New(st, domain.StrategySpread)
		// 即使传入未过滤的 peers（含自身 c），ScoreCandidate 也应排除自身。
		unfilteredPeers := []domain.ContainerRecord{peerCache, peerBad, {
			ID:          c.ID,
			NodeID:      nBest.ID,
			ActualState: domain.ActualRunning,
			Spec:        domain.ContainerSpec{Labels: map[string]string{"app": "noisy"}},
		}}
		nodesByID := map[string]domain.NodeRecord{
			nBest.ID:    nBest,
			nPartial.ID: nPartial,
			nNoZone.ID:  nNoZone,
		}

		// nBest: resScore = 100*(1 - 2/8) = 75（已载 peerCache 1/8 + 放入 c 1/8）; pref = 20+30+50 = 100 -> 175
		if untol, total := sched.ScoreCandidate(c, nBest, unfilteredPeers, nodesByID); untol != 0 || math.Abs(total-175.0) > 1e-9 {
			t.Fatalf("expected nBest ScoreCandidate=(0, 175), got (%d, %v)", untol, total)
		}
		// nPartial: resScore = 100*(1 - 2/8) = 75; pref = 0 -> 75
		if untol, total := sched.ScoreCandidate(c, nPartial, unfilteredPeers, nodesByID); untol != 0 || math.Abs(total-75.0) > 1e-9 {
			t.Fatalf("expected nPartial ScoreCandidate=(0, 75), got (%d, %v)", untol, total)
		}
		// nNoZone: resScore = 100*(1 - 1/8) = 87.5; pref 仅命中 NodeAffinity(20)，缺失 zone 不能拿 AntiAffinity(50) 分 -> 107.5
		if untol, total := sched.ScoreCandidate(c, nNoZone, unfilteredPeers, nodesByID); untol != 0 || math.Abs(total-107.5) > 1e-9 {
			t.Fatalf("expected nNoZone ScoreCandidate=(0, 107.5), got (%d, %v)", untol, total)
		}

		got, ok, err := sched.ScheduleOne(c.ID)
		if err != nil || !ok {
			t.Fatalf("ScheduleOne failed: ok=%v err=%v", ok, err)
		}
		if got.NodeID != nBest.ID {
			t.Fatalf("expected %s to win multi-term preferred scoring, got %s", nBest.ID, got.NodeID)
		}
	})
}

// TestSchedulerLegacyScoreNodeUnchanged 回归验证无 Phase 6 亲和与未容忍污点时，
// ScoreNode 与 ScoreCandidate 严格保持 Phase 1–5 既有 [0, 100] 资源得分不变。
func TestSchedulerLegacyScoreNodeUnchanged(t *testing.T) {
	st := newTestStore(t)
	n := makeReadyNode("node-legacy",
		domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4000},
		domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 2000},
	)
	c := makePendingContainer("c-legacy",
		domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 0},
		time.Now().UTC(),
	)
	// 放入后利用率：(2000/4000 + 2048/4096 + 2000/4000) / 3 = 0.5 -> BinPack=50, Spread=50。
	n2 := makeReadyNode("node-legacy-asym",
		domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4000},
		domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 1024, DiskMB: 0},
	)
	// 放入后利用率：(3000/4000 + 2048/4096 + 0/4000) / 3 = (0.75 + 0.5 + 0) / 3 = 1.25/3
	wantBin := 100.0 * (0.75 + 0.5) / 3.0
	wantSpread := 100.0 * (1.0 - (0.75+0.5)/3.0)

	binSched := New(st, domain.StrategyBinPack)
	spreadSched := New(st, domain.StrategySpread)

	if s := binSched.ScoreNode(c, n); math.Abs(s-50.0) > 1e-9 {
		t.Fatalf("legacy BinPack ScoreNode expected 50, got %v", s)
	}
	if s := binSched.ScoreNode(c, n2); math.Abs(s-wantBin) > 1e-9 {
		t.Fatalf("legacy BinPack ScoreNode asym expected %.9f, got %.9f", wantBin, s)
	}
	if s := spreadSched.ScoreNode(c, n2); math.Abs(s-wantSpread) > 1e-9 {
		t.Fatalf("legacy Spread ScoreNode asym expected %.9f, got %.9f", wantSpread, s)
	}
	if untol, total := binSched.ScoreCandidate(c, n2, nil, nil); untol != 0 || math.Abs(total-wantBin) > 1e-9 {
		t.Fatalf("legacy ScoreCandidate expected (0, %.9f), got (%d, %.9f)", wantBin, untol, total)
	}
	if untol, total := spreadSched.ScoreCandidate(c, n2, nil, nil); untol != 0 || math.Abs(total-wantSpread) > 1e-9 {
		t.Fatalf("legacy ScoreCandidate expected (0, %.9f), got (%d, %.9f)", wantSpread, untol, total)
	}
}

// TestSchedulerDeprioritizesRecentlyTaintEvictedNodeWithinCooldown 验证 NoExecute 驱逐 60s 冷却层级：
// 1. 冷却期内即使被驱逐节点 node-1 资源分更高，也优先选择干净节点 node-2；
// 2. 冷却期满后（+61s），node-1 凭借更高资源分重新胜出；
// 3. 未容忍 PreferNoSchedule 污点层（tier 1）仍高于冷却层（tier 2）；
// 4. 若仅剩 node-1 单节点，FilterNodes 与 ScheduleOne 仍允许回落至 node-1；
// 5. 导出的 ScoreNode / ScoreCandidate 保持纯函数，不读时钟也不受冷却字段影响。
func TestSchedulerDeprioritizesRecentlyTaintEvictedNodeWithinCooldown(t *testing.T) {
	base := time.Date(2027, 1, 2, 14, 0, 0, 0, time.UTC)
	fakeNow := base.Add(30 * time.Second)
	cap3D := domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 4000}
	req := domain.ResourceSpec{CPUMillis: 1000, MemoryMB: 1024, DiskMB: 1000}

	makeEvicted := func(id string, evictedAt time.Time) domain.ContainerRecord {
		c := makePendingContainer(id, req, base)
		at := evictedAt
		c.LastEvictedNodeID = "node-1"
		c.LastEvictedAt = &at
		return c
	}

	t.Run("冷却期内避开更高分的被驱逐节点_到期后恢复", func(t *testing.T) {
		st := newTestStore(t)
		// BinPack 策略下 node-1（已用 50%）资源分显著高于 node-2（0%）。
		n1 := mustUpsertNode(t, st, makeReadyNode("node-1", cap3D, domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2000}))
		n2 := mustUpsertNode(t, st, makeReadyNode("node-2", cap3D, domain.ResourceSpec{}))
		c := mustCreateContainer(t, st, makeEvicted("c-cool", base))

		sched := New(st, domain.StrategyBinPack)
		sched.SetNowFn(func() time.Time { return fakeNow })

		// ScoreNode 与 ScoreCandidate 保持纯函数：node-1 资源分仍高于 node-2。
		s1 := sched.ScoreNode(c, n1)
		s2 := sched.ScoreNode(c, n2)
		if !(s1 > s2) {
			t.Fatalf("expected pure ScoreNode(node-1)=%v > ScoreNode(node-2)=%v", s1, s2)
		}
		_, c1Score := sched.ScoreCandidate(c, n1, nil, nil)
		_, c2Score := sched.ScoreCandidate(c, n2, nil, nil)
		if c1Score != s1 || c2Score != s2 {
			t.Fatalf("expected ScoreCandidate to stay pure and match ScoreNode, got (%v,%v) vs (%v,%v)", c1Score, c2Score, s1, s2)
		}

		got, ok, err := sched.ScheduleOne(c.ID)
		if err != nil || !ok {
			t.Fatalf("ScheduleOne within cooldown failed: ok=%v err=%v", ok, err)
		}
		if got.NodeID != "node-2" {
			t.Fatalf("expected clean node-2 within 60s cooldown, got %s", got.NodeID)
		}

		// 推进伪时钟至 +61s，新待调度容器（同样 LastEvicted=node-1@base）应重新选中更高分的 node-1。
		fakeNow = base.Add(61 * time.Second)
		cAfter := mustCreateContainer(t, st, makeEvicted("c-expired", base))
		gotAfter, ok, err := sched.ScheduleOne(cAfter.ID)
		if err != nil || !ok {
			t.Fatalf("ScheduleOne after cooldown failed: ok=%v err=%v", ok, err)
		}
		if gotAfter.NodeID != "node-1" {
			t.Fatalf("expected node-1 to win again after 60s cooldown expired, got %s", gotAfter.NodeID)
		}
	})

	t.Run("未容忍PreferNoSchedule污点层严格优先于冷却降权", func(t *testing.T) {
		st := newTestStore(t)
		mustUpsertNode(t, st, makeReadyNode("node-1", cap3D, domain.ResourceSpec{}))
		n2 := makeReadyNode("node-2", cap3D, domain.ResourceSpec{CPUMillis: 2000, MemoryMB: 2048, DiskMB: 2000})
		n2.Taints = []domain.Taint{{Key: "spot", Value: "true", Effect: domain.TaintEffectPreferNoSchedule}}
		mustUpsertNode(t, st, n2)
		c := mustCreateContainer(t, st, makeEvicted("c-prefer-wins", base))

		sched := New(st, domain.StrategyBinPack)
		sched.SetNowFn(func() time.Time { return base.Add(10 * time.Second) })
		got, ok, err := sched.ScheduleOne(c.ID)
		if err != nil || !ok {
			t.Fatalf("ScheduleOne failed: ok=%v err=%v", ok, err)
		}
		if got.NodeID != "node-1" {
			t.Fatalf("expected cooldown node-1 (untoleratedPrefer=0) to beat tainted node-2 (untoleratedPrefer=1), got %s", got.NodeID)
		}
	})

	t.Run("仅剩被驱逐单节点时仍允许回落调度", func(t *testing.T) {
		st := newTestStore(t)
		n1 := mustUpsertNode(t, st, makeReadyNode("node-1", cap3D, domain.ResourceSpec{}))
		c := mustCreateContainer(t, st, makeEvicted("c-solo", base))

		sched := New(st, domain.StrategyBinPack)
		sched.SetNowFn(func() time.Time { return base.Add(5 * time.Second) })
		if filtered := sched.FilterNodes(c, []domain.NodeRecord{n1}); len(filtered) != 1 || filtered[0].ID != "node-1" {
			t.Fatalf("FilterNodes must NOT reject LastEvictedNodeID, got %+v", filtered)
		}
		got, ok, err := sched.ScheduleOne(c.ID)
		if err != nil || !ok || got.NodeID != "node-1" {
			t.Fatalf("expected solo fallback to node-1, got node=%q ok=%v err=%v", got.NodeID, ok, err)
		}
	})
}
