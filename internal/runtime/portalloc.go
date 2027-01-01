package runtime

import (
	"fmt"
	"net"
	"sync"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

const (
	defaultPortRangeStart int32 = 20000
	defaultPortRangeEnd   int32 = 29999
)

// PortAllocator 管理单机 Agent 的宿主机端口池，支持静态端口校验、动态端口滚动分配
// 以及可选的宿主机 OS 真实 bind 探测，避免多容器并发或外部进程冲突导致启动失败。
type PortAllocator struct {
	mu         sync.Mutex
	start      int32
	end        int32
	cursor     int32 // 滚动游标：避免容器刚释放端口后被立即复用，降低 TIME_WAIT 与误连风险
	probeOS    bool
	portOwner  map[int32]string   // HostPort -> ContainerID
	ownerPorts map[string][]int32 // ContainerID -> 已持有 HostPort 列表
}

// NewPortAllocator 创建端口分配器；当区间非法（<=0、倒挂或越界）时默认回落到 [20000, 29999]。
// probeOS=true 时会在预留前尝试真实绑定宿主机 socket，跳过已被系统其他进程占用的端口。
func NewPortAllocator(start, end int32, probeOS bool) *PortAllocator {
	if start <= 0 || end < start || end > 65535 {
		start = defaultPortRangeStart
		end = defaultPortRangeEnd
	}
	return &PortAllocator{
		start:      start,
		end:        end,
		cursor:     start,
		probeOS:    probeOS,
		portOwner:  make(map[int32]string),
		ownerPorts: make(map[string][]int32),
	}
}

// Allocate 为指定容器原子分配全部请求端口；若其中任一端口冲突或端口池耗尽，
// 会完整回滚本次调用已预留的新端口，同时保留该容器先前已持有的端口不变。
func (a *PortAllocator) Allocate(containerID string, reqs []domain.PortMapping) ([]domain.PortMapping, error) {
	if containerID == "" {
		return nil, fmt.Errorf("container id must not be empty")
	}
	if len(reqs) == 0 {
		return nil, nil
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	assigned := make([]domain.PortMapping, 0, len(reqs))
	seenInReq := make(map[int32]struct{}, len(reqs))
	newlyReserved := make([]int32, 0, len(reqs))

	// rollback 仅撤销本次 Allocate 新写入 portOwner 的端口，避免误删同容器原有映射。
	rollback := func() {
		for _, p := range newlyReserved {
			delete(a.portOwner, p)
		}
	}

	for _, raw := range reqs {
		req := raw.Normalized()
		if req.Protocol != "tcp" && req.Protocol != "udp" {
			rollback()
			return nil, fmt.Errorf("unsupported port protocol %q", req.Protocol)
		}
		if req.HostPort < 0 || req.HostPort > 65535 {
			rollback()
			return nil, fmt.Errorf("invalid host port %d", req.HostPort)
		}

		if req.HostPort > 0 {
			if _, dup := seenInReq[req.HostPort]; dup {
				rollback()
				return nil, fmt.Errorf("%w: duplicate static host port %d in request", ErrPortInUse, req.HostPort)
			}
			owner, taken := a.portOwner[req.HostPort]
			if taken && owner != containerID {
				rollback()
				return nil, fmt.Errorf("%w: host port %d held by %s", ErrPortInUse, req.HostPort, owner)
			}
			// 同容器幂等重申请时无需重复做 OS 探测或重复登记，保留原有归属即可。
			if !taken {
				if a.probeOS && !isOSPortAvailable(req.HostPort, req.Protocol) {
					rollback()
					return nil, fmt.Errorf("%w: host port %d (%s) occupied on host OS", ErrPortInUse, req.HostPort, req.Protocol)
				}
				a.portOwner[req.HostPort] = containerID
				newlyReserved = append(newlyReserved, req.HostPort)
			}
			seenInReq[req.HostPort] = struct{}{}
			assigned = append(assigned, req)
			continue
		}

		// 动态端口（HostPort == 0）从滚动游标出发环形扫描整个区间。
		hostPort, ok := a.pickDynamicLocked(req.Protocol)
		if !ok {
			rollback()
			return nil, fmt.Errorf("%w: no available dynamic port in [%d,%d]", ErrPortInUse, a.start, a.end)
		}
		a.portOwner[hostPort] = containerID
		newlyReserved = append(newlyReserved, hostPort)
		seenInReq[hostPort] = struct{}{}
		req.HostPort = hostPort
		assigned = append(assigned, req)
	}

	// 仅在全部请求成功后才提交到 ownerPorts，确保失败回滚无需维护双向索引删除逻辑。
	if len(newlyReserved) > 0 {
		a.ownerPorts[containerID] = append(a.ownerPorts[containerID], newlyReserved...)
	}
	return assigned, nil
}

// pickDynamicLocked 在持锁状态下寻找下一个可用动态端口并推进游标。
func (a *PortAllocator) pickDynamicLocked(protocol string) (int32, bool) {
	total := a.end - a.start + 1
	for i := int32(0); i < total; i++ {
		cand := a.cursor
		a.advanceCursorLocked()
		if _, taken := a.portOwner[cand]; taken {
			continue
		}
		if a.probeOS && !isOSPortAvailable(cand, protocol) {
			continue
		}
		return cand, true
	}
	return 0, false
}

// advanceCursorLocked 将滚动游标前移一位并在到达上界时回绕到区间起点。
func (a *PortAllocator) advanceCursorLocked() {
	a.cursor++
	if a.cursor > a.end {
		a.cursor = a.start
	}
}

// Release 幂等释放指定容器持有的全部宿主机端口。
func (a *PortAllocator) Release(containerID string) {
	a.mu.Lock()
	defer a.mu.Unlock()

	ports, ok := a.ownerPorts[containerID]
	if !ok {
		return
	}
	for _, p := range ports {
		if a.portOwner[p] == containerID {
			delete(a.portOwner, p)
		}
	}
	delete(a.ownerPorts, containerID)
}

// isOSPortAvailable 通过临时绑定宿主机通配地址探测端口是否空闲；绑定成功后立即关闭句柄。
func isOSPortAvailable(port int32, protocol string) bool {
	addr := fmt.Sprintf(":%d", port)
	if protocol == "udp" {
		pc, err := net.ListenPacket("udp", addr)
		if err != nil {
			return false
		}
		_ = pc.Close()
		return true
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return false
	}
	_ = ln.Close()
	return true
}
