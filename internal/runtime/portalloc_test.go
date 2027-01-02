package runtime

import (
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

// TestPortAllocatorStaticDynamicAndRelease 验证端口池的核心语义：
// 1. 动态端口（HostPort=0）在配置范围内唯一分配，且滚动游标避免刚释放端口立即抖动复用；
// 2. 静态端口冲突与同请求内重复端口均返回 ErrPortInUse，同容器幂等重申请允许复用；
// 3. probeOS=true 时自动跳过被宿主机 TCP/UDP 占用的端口；
// 4. 任一端口分配失败时原子回滚本次调用已预留的端口，且不误释放该容器原有端口；
// 5. Release 释放后端口可被重新分配，范围耗尽返回包裹 ErrPortInUse 的错误。
func TestPortAllocatorStaticDynamicAndRelease(t *testing.T) {
	// 场景 1：动态分配在 [20000, 20010] 内不重复，并验证滚动游标行为。
	alloc := NewPortAllocator(20000, 20010, false)
	got1, err := alloc.Allocate("c1", []domain.PortMapping{
		{ContainerPort: 80, HostPort: 0},
		{ContainerPort: 443, HostPort: 0, Protocol: "TCP"},
	})
	if err != nil {
		t.Fatalf("动态分配 c1 失败: %v", err)
	}
	if len(got1) != 2 {
		t.Fatalf("期望返回 2 个端口，实际 %d", len(got1))
	}
	seen := make(map[int32]bool)
	for _, p := range got1 {
		if p.HostPort < 20000 || p.HostPort > 20010 {
			t.Fatalf("分配端口 %d 超出区间 [20000,20010]", p.HostPort)
		}
		if p.Protocol != "tcp" {
			t.Fatalf("期望协议规范化为 tcp，实际 %q", p.Protocol)
		}
		if seen[p.HostPort] {
			t.Fatalf("动态分配出现重复端口 %d", p.HostPort)
		}
		seen[p.HostPort] = true
	}

	// 释放 c1 后再次动态分配，滚动游标应优先跳过刚释放的端口，降低端口快速复用风险。
	alloc.Release("c1")
	got2, err := alloc.Allocate("c2", []domain.PortMapping{{ContainerPort: 8080, HostPort: 0}})
	if err != nil {
		t.Fatalf("释放后动态分配 c2 失败: %v", err)
	}
	if seen[got2[0].HostPort] {
		t.Fatalf("期望滚动游标避开刚释放端口 %v，实际得到 %d", seen, got2[0].HostPort)
	}

	// 场景 2：静态端口冲突与同容器幂等重申请。
	if _, err := alloc.Allocate("c3", []domain.PortMapping{{ContainerPort: 80, HostPort: 20009}}); err != nil {
		t.Fatalf("静态分配 20009 给 c3 失败: %v", err)
	}
	if _, err := alloc.Allocate("c4", []domain.PortMapping{{ContainerPort: 80, HostPort: 20009}}); !errors.Is(err, ErrPortInUse) {
		t.Fatalf("期望跨容器静态冲突返回 ErrPortInUse，实际 %v", err)
	}
	if _, err := alloc.Allocate("c3", []domain.PortMapping{{ContainerPort: 80, HostPort: 20009}}); err != nil {
		t.Fatalf("同容器幂等重申请 20009 应成功，实际 %v", err)
	}
	if _, err := alloc.Allocate("c5", []domain.PortMapping{
		{ContainerPort: 80, HostPort: 20010},
		{ContainerPort: 81, HostPort: 20010},
	}); !errors.Is(err, ErrPortInUse) {
		t.Fatalf("期望单次请求内重复静态端口返回 ErrPortInUse，实际 %v", err)
	}

	// 场景 3：原子回滚验证——后一个端口失败时，前面新预留的 20008 必须释放，但 c3 原有的 20009 不能被释放。
	if _, err := alloc.Allocate("c3", []domain.PortMapping{
		{ContainerPort: 80, HostPort: 20009},            // 原有
		{ContainerPort: 81, HostPort: 20008},            // 本次新预留，随后应被回滚
		{ContainerPort: 82, HostPort: got2[0].HostPort}, // 被 c2 占用，触发失败
	}); !errors.Is(err, ErrPortInUse) {
		t.Fatalf("期望冲突触发失败并返回 ErrPortInUse，实际 %v", err)
	}
	if _, err := alloc.Allocate("c6", []domain.PortMapping{{ContainerPort: 81, HostPort: 20008}}); err != nil {
		t.Fatalf("20008 应在失败后被回滚释放，但 c6 申请失败: %v", err)
	}
	if _, err := alloc.Allocate("c7", []domain.PortMapping{{ContainerPort: 80, HostPort: 20009}}); !errors.Is(err, ErrPortInUse) {
		t.Fatalf("c3 原有的 20009 不应因后续失败被误释放，实际 err=%v", err)
	}

	// 场景 4：probeOS=true 自动跳过宿主机已监听的 TCP 端口，并拒绝静态绑定已占用的 TCP/UDP 端口。
	// 并发执行全量测试时相邻端口可能被其他测试瞬间占用，因此主动探寻空闲连续端口对并在极小竞态下重试。
	var (
		lnBusy     net.Listener
		busyTCP    int32
		probeAlloc *PortAllocator
		gotProbe   []domain.PortMapping
	)
	for attempt := 0; attempt < 32; attempt++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("监听测试 TCP 端口失败: %v", err)
		}
		p := int32(ln.Addr().(*net.TCPAddr).Port)
		if p >= 65535 {
			_ = ln.Close()
			continue
		}
		nextTCP, errTCP := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", p+1))
		if errTCP != nil {
			_ = ln.Close()
			continue
		}
		nextUDP, errUDP := net.ListenPacket("udp", fmt.Sprintf("127.0.0.1:%d", p+1))
		if errUDP != nil {
			_ = nextTCP.Close()
			_ = ln.Close()
			continue
		}
		_ = nextUDP.Close()
		_ = nextTCP.Close()

		// 构造以 busyTCP 为起点的窄区间，验证动态分配跳过 busyTCP 并在紧邻端口耗尽时报错。
		candidate := NewPortAllocator(p, p+1, true)
		if _, err := candidate.Allocate("p-static", []domain.PortMapping{{ContainerPort: 80, HostPort: p}}); !errors.Is(err, ErrPortInUse) {
			_ = ln.Close()
			t.Fatalf("probeOS=true 时静态申请已占用 TCP 端口 %d 应返回 ErrPortInUse，实际 %v", p, err)
		}
		got, err := candidate.Allocate("p-dyn", []domain.PortMapping{{ContainerPort: 80, HostPort: 0}})
		if errors.Is(err, ErrPortInUse) {
			// 若 p+1 在探测释放与 Allocate 之间恰好被并发测试抢占，则换一组连续端口重试。
			_ = ln.Close()
			continue
		}
		if err != nil {
			_ = ln.Close()
			t.Fatalf("probeOS=true 动态分配应跳过 %d 并分配可用端口，实际失败: %v", p, err)
		}
		lnBusy = ln
		busyTCP = p
		probeAlloc = candidate
		gotProbe = got
		break
	}
	if lnBusy == nil {
		t.Fatal("连续 32 次未找到空闲连续测试端口对 [p, p+1]")
	}
	defer lnBusy.Close()
	if gotProbe[0].HostPort == busyTCP {
		t.Fatalf("动态分配未跳过已被 OS 监听的 TCP 端口 %d", busyTCP)
	}

	// 此时 [busyTCP, busyTCP+1] 中 busyTCP 被 OS 占用、busyTCP+1 被 p-dyn 占用，继续分配应报耗尽。
	if _, err := probeAlloc.Allocate("p-full", []domain.PortMapping{{ContainerPort: 80, HostPort: 0}}); !errors.Is(err, ErrPortInUse) {
		t.Fatalf("期望端口池耗尽返回 ErrPortInUse，实际 %v", err)
	}

	// 释放 p-dyn 后应可重新拿到 busyTCP+1。
	probeAlloc.Release("p-dyn")
	gotRealloc, err := probeAlloc.Allocate("p-realloc", []domain.PortMapping{{ContainerPort: 80, HostPort: 0}})
	if err != nil {
		t.Fatalf("Release 后应可重新分配端口，实际 %v", err)
	}
	if gotRealloc[0].HostPort != gotProbe[0].HostPort {
		t.Fatalf("期望重新拿到端口 %d，实际 %d", gotProbe[0].HostPort, gotRealloc[0].HostPort)
	}

	// UDP 静态端口占用探测。
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("监听测试 UDP 端口失败: %v", err)
	}
	defer pc.Close()
	busyUDP := int32(pc.LocalAddr().(*net.UDPAddr).Port)
	if _, err := probeAlloc.Allocate("p-udp", []domain.PortMapping{{ContainerPort: 53, HostPort: busyUDP, Protocol: "udp"}}); !errors.Is(err, ErrPortInUse) {
		t.Fatalf("probeOS=true 时静态申请已占用 UDP 端口 %d 应返回 ErrPortInUse，实际 %v", busyUDP, err)
	}
}

// TestPortAllocatorDefaultsAndConcurrency 验证非法区间默认回落到 [20000,29999] 且并发分配零冲突。
func TestPortAllocatorDefaultsAndConcurrency(t *testing.T) {
	alloc := NewPortAllocator(0, 0, false)
	const workers = 32
	results := make(chan int32, workers)
	errs := make(chan error, workers)

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			id := "c-" + string(rune('a'+(idx%26))) + "-" + string(rune('0'+(idx/26)))
			ports, err := alloc.Allocate(id, []domain.PortMapping{{ContainerPort: 80, HostPort: 0}})
			if err != nil {
				errs <- err
				return
			}
			results <- ports[0].HostPort
		}(i)
	}
	wg.Wait()
	close(results)
	close(errs)

	for err := range errs {
		t.Fatalf("并发分配出现意外错误: %v", err)
	}
	used := make(map[int32]bool)
	for p := range results {
		if p < 20000 || p > 29999 {
			t.Fatalf("默认区间端口越界: %d", p)
		}
		if used[p] {
			t.Fatalf("并发分配产生重复端口: %d", p)
		}
		used[p] = true
	}
}
