package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/agent"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/runtime"
	"github.com/zixiliuyue/container-provisioner/internal/runtime/linux"
	"github.com/zixiliuyue/container-provisioner/internal/runtime/proc"
	"github.com/zixiliuyue/container-provisioner/internal/runtime/sim"
)

func main() {
	// 必须在 flag.Parse() 之前检测容器自举与 Exec 哨兵参数：
	// LinuxDriver 会 re-exec /proc/self/exe 拉起隔离命名空间内的 PID 1 或执行命令，
	// 若误入正常 flag 解析流程将破坏管道握手。
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case linux.InitSentinel:
			linux.RunContainerInit()
			return
		case linux.ExecSentinel:
			linux.RunContainerExec()
			return
		}
	}

	nodeID := flag.String("node-id", "", "节点唯一标识（为空时默认回退到主机名）")
	masterAddr := flag.String("master", "127.0.0.1:9090", "控制面 rail-master gRPC 地址")
	listenAddr := flag.String("listen", "127.0.0.1:0", "NodeAgentService 本地监听地址")
	advertiseAddr := flag.String("advertise", "", "上报给控制面的可回连地址（留空则自动推导）")
	driverName := flag.String("driver", "proc", "容器运行时驱动: sim、proc 或 linux")
	stateDir := flag.String("state-dir", "", "容器工作目录（proc/linux 驱动默认 /tmp/rail-agent-<node-id>）")
	cpuMillis := flag.Int64("cpu", 4000, "节点 CPU 容量（毫核）")
	memMB := flag.Int64("mem", 4096, "节点内存容量（MB）")
	diskMB := flag.Int64("disk", 20480, "节点磁盘容量（MB）")
	portStart := flag.Int("port-start", 20000, "动态宿主机端口池起始端口")
	portEnd := flag.Int("port-end", 29999, "动态宿主机端口池结束端口")
	labelsFlag := flag.String("labels", "", "节点调度标签，格式 k1=v1,k2=v2")
	backoffBase := flag.Duration("backoff-base", 500*time.Millisecond, "容器异常退出重启退避初值")
	backoffMax := flag.Duration("backoff-max", 10*time.Second, "容器异常退出重启退避上限")
	flag.Parse()

	resolvedNodeID := strings.TrimSpace(*nodeID)
	if resolvedNodeID == "" {
		host, err := os.Hostname()
		if err != nil || strings.TrimSpace(host) == "" {
			log.Fatalf("rail-agent: -node-id is required (hostname fallback failed: %v)", err)
		}
		resolvedNodeID = strings.TrimSpace(host)
	}

	if *portStart < 1 || *portEnd > 65535 || *portEnd < *portStart {
		log.Fatalf("rail-agent: invalid port range [%d, %d] (must satisfy 1 <= start <= end <= 65535)", *portStart, *portEnd)
	}

	labels, err := parseLabels(*labelsFlag)
	if err != nil {
		log.Fatalf("rail-agent: %v", err)
	}

	drv, resolvedStateDir, err := buildDriver(*driverName, resolvedNodeID, *stateDir, int32(*portStart), int32(*portEnd))
	if err != nil {
		log.Fatalf("rail-agent: %v", err)
	}

	ag, err := agent.New(agent.Config{
		NodeID:         resolvedNodeID,
		MasterAddr:     *masterAddr,
		ListenAddr:     *listenAddr,
		AdvertiseAddr:  *advertiseAddr,
		Capacity:       domain.ResourceSpec{CPUMillis: *cpuMillis, MemoryMB: *memMB, DiskMB: *diskMB},
		PortRangeStart: int32(*portStart),
		PortRangeEnd:   int32(*portEnd),
		Labels:         labels,
		BackoffBase:    *backoffBase,
		BackoffMax:     *backoffMax,
	}, drv)
	if err != nil {
		log.Fatalf("rail-agent: init failed: %v", err)
	}

	// 捕获 SIGINT/SIGTERM 取消 Run(ctx)，触发优雅停机与 DeregisterNode，避免控制面误等租约超时。
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Printf("rail-agent[%s]: starting (master=%s, listen=%s, driver=%s, state_dir=%s, cpu=%d, mem=%d, disk=%d, ports=%d-%d)",
		resolvedNodeID, *masterAddr, *listenAddr, drv.Name(), resolvedStateDir, *cpuMillis, *memMB, *diskMB, *portStart, *portEnd)

	if err := ag.Run(ctx); err != nil {
		log.Fatalf("rail-agent[%s]: run failed: %v", resolvedNodeID, err)
	}
}

// buildDriver 根据 -driver 选择纯内存 SimDriver、宿主机子进程 ProcDriver 或原生隔离 LinuxDriver。
// SimDriver 关闭 OS 真实端口探测，便于单机多节点模拟而不受本地占用端口干扰；ProcDriver/LinuxDriver 默认开启探测。
func buildDriver(name, nodeID, stateDir string, portStart, portEnd int32) (runtime.RuntimeDriver, string, error) {
	switch strings.ToLower(strings.TrimSpace(name)) {
	case "sim":
		alloc := runtime.NewPortAllocator(portStart, portEnd, false)
		return sim.NewDriver(sim.SimConfig{PortAllocator: alloc}), "(memory)", nil
	case "proc":
		dir := strings.TrimSpace(stateDir)
		if dir == "" {
			dir = fmt.Sprintf("/tmp/rail-agent-%s", nodeID)
		}
		alloc := runtime.NewPortAllocator(portStart, portEnd, true)
		drv, err := proc.NewDriver(dir, alloc)
		if err != nil {
			return nil, "", fmt.Errorf("init proc driver: %w", err)
		}
		return drv, dir, nil
	case "linux":
		dir := strings.TrimSpace(stateDir)
		if dir == "" {
			dir = fmt.Sprintf("/tmp/rail-agent-%s", nodeID)
		}
		alloc := runtime.NewPortAllocator(portStart, portEnd, true)
		drv, err := linux.NewDriver(linux.Config{
			StateDir:      dir,
			PortAllocator: alloc,
		})
		if err != nil {
			return nil, "", fmt.Errorf("init linux driver: %w", err)
		}
		if !linux.HasContainerPrivileges() {
			log.Printf("rail-agent[%s]: WARNING linux driver lacks CAP_SYS_ADMIN/CAP_NET_ADMIN; CreateAndStart will fail until granted", nodeID)
		}
		return drv, dir, nil
	default:
		return nil, "", fmt.Errorf("invalid driver %q (supported: sim, proc, linux)", name)
	}
}

// parseLabels 解析逗号分隔的 k=v 标签字符串，拒绝空键或缺失 '=' 的畸形片段。
func parseLabels(raw string) (map[string]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	out := make(map[string]string)
	for _, item := range strings.Split(trimmed, ",") {
		part := strings.TrimSpace(item)
		if part == "" {
			continue
		}
		k, v, ok := strings.Cut(part, "=")
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if !ok || k == "" {
			return nil, fmt.Errorf("invalid label %q (expected key=value)", part)
		}
		out[k] = v
	}
	return out, nil
}
