package store

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"sort"
	"strings"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

const (
	// deploymentIdempotencyPrefix 将 default 命名空间内的 Deployment 幂等键与单容器幂等键隔离在同一 idempotency 表内，
	// 防止两者使用相同原始幂等键或 ID 时相互覆盖或误写删除墓碑。
	deploymentIdempotencyPrefix = "dep:"
	// serviceIdempotencyPrefix 将 default 命名空间内的 Service 幂等键与容器、Deployment 隔离在同一 idempotency 表内。
	serviceIdempotencyPrefix = "svc:"
	// namespaceIdempotencyPrefix 隔离非 default 命名空间的幂等键（容器: "ns:<ns>:<key>"，部署: "ns:<ns>:dep:<key>"，服务: "ns:<ns>:svc:<key>"），
	// 保持存量 default 命名空间键布局 100% 向后兼容。
	namespaceIdempotencyPrefix = "ns:"
	// namespaceMetaIdempotencyPrefix 复用已保留的 "ns:" 前缀隔离命名空间自身创建的幂等键（"ns::<key>"）。
	// 因 DNS-1123 禁止空命名空间名，不会与 "ns:<ns>:<key>" 容器/部署/服务分桶碰撞，同时继续拦截调用方伪造 "ns:" 前缀。
	namespaceMetaIdempotencyPrefix = "ns::"
)

// rbacScopedKey 以结构化三元组作为 RBAC 名称唯一索引键，彻底杜绝分隔符碰撞注入。
type rbacScopedKey struct {
	isCluster bool
	namespace string
	name      string
}

// StateEngine 持有控制面全部内存索引、确定性状态转移、资源/端口对账、有界事件账本与实时订阅分发。
// 单机 *Store 与多副本 *RaftStore 复用同一 StateEngine 实现，消除领域规则重复与行为分叉。
// 内部不读墙钟也不使用随机源，且不自带互斥锁；并发访问必须由外层（如 Store.mu / RaftStore.mu）串行保护。
type StateEngine struct {
	maxEvents         int
	lastSeq           uint64
	serviceNet        *net.IPNet
	serviceBaseUint32 uint32
	serviceTotalHosts uint32
	nodes             map[string]domain.NodeRecord
	containers        map[string]domain.ContainerRecord
	deployments       map[string]domain.DeploymentRecord
	deploymentNames   map[string]string
	namespaces        map[string]domain.NamespaceRecord
	roles             map[string]domain.RoleRecord
	roleIndex         map[rbacScopedKey]string
	roleBindings      map[string]domain.RoleBindingRecord
	roleBindingIndex  map[rbacScopedKey]string
	services          map[string]domain.ServiceRecord
	serviceNames      map[string]string
	serviceClusterIPs map[string]string
	endpoints         map[string]domain.EndpointsRecord
	idempotency       map[string]domain.IdempotencyRecord
	// eventSeq 为独立于 WAL/Raft 事务 lastSeq 的事件单调序列号，避免节点/容器变更造成事件游标无谓跳号。
	eventSeq    uint64
	events      []domain.EventRecord
	nextSubID   uint64
	subscribers map[uint64]chan domain.EventRecord
}

// NewStateEngine 创建使用默认 ServiceCIDR（10.96.0.0/16）并自动播种 default 命名空间的空状态机；
// maxEvents <= 0 时回落至 defaultMaxEvents(1000)。
func NewStateEngine(maxEvents int) *StateEngine {
	eng, err := NewStateEngineWithConfig(maxEvents, domain.DefaultServiceCIDR)
	if err != nil {
		// DefaultServiceCIDR 为已校验常量，不可能失败；保留显式 panic 以便常量误改时立即暴露。
		panic(fmt.Sprintf("store: invalid default service cidr %q: %v", domain.DefaultServiceCIDR, err))
	}
	return eng
}

// NewStateEngineWithConfig 创建带确定性 IPv4 ClusterIP 池配置的状态机；
// serviceCIDR 为空时回落至 domain.DefaultServiceCIDR，非法 CIDR 直接返回错误（fail-closed）。
func NewStateEngineWithConfig(maxEvents int, serviceCIDR string) (*StateEngine, error) {
	if maxEvents <= 0 {
		maxEvents = defaultMaxEvents
	}
	if serviceCIDR == "" {
		serviceCIDR = domain.DefaultServiceCIDR
	}
	svcNet, err := domain.ValidateServiceCIDR(serviceCIDR)
	if err != nil {
		return nil, err
	}
	ones, bits := svcNet.Mask.Size()
	mask4 := net.IP(svcNet.Mask).To4()
	baseIP := binary.BigEndian.Uint32(svcNet.IP.To4()) & binary.BigEndian.Uint32(mask4)
	totalHosts := uint32(1) << uint32(bits-ones)

	namespaces := map[string]domain.NamespaceRecord{
		domain.DefaultNamespace: defaultNamespaceRecord(),
	}
	return &StateEngine{
		maxEvents:         maxEvents,
		serviceNet:        svcNet,
		serviceBaseUint32: baseIP,
		serviceTotalHosts: totalHosts,
		nodes:             make(map[string]domain.NodeRecord),
		containers:        make(map[string]domain.ContainerRecord),
		deployments:       make(map[string]domain.DeploymentRecord),
		deploymentNames:   make(map[string]string),
		namespaces:        namespaces,
		roles:             make(map[string]domain.RoleRecord),
		roleIndex:         make(map[rbacScopedKey]string),
		roleBindings:      make(map[string]domain.RoleBindingRecord),
		roleBindingIndex:  make(map[rbacScopedKey]string),
		services:          make(map[string]domain.ServiceRecord),
		serviceNames:      make(map[string]string),
		serviceClusterIPs: make(map[string]string),
		endpoints:         make(map[string]domain.EndpointsRecord),
		idempotency:       make(map[string]domain.IdempotencyRecord),
		subscribers:       make(map[uint64]chan domain.EventRecord),
	}, nil
}

// LastSeq 返回最近一次已应用到内存状态机的事务/日志序号。
func (e *StateEngine) LastSeq() uint64 {
	return e.lastSeq
}

// EventSeq 返回当前已分配的最大事件序列号。
func (e *StateEngine) EventSeq() uint64 {
	return e.eventSeq
}

// PrepareCommand 对单条 Command 执行无副作用校验并计算确定性 walRecord 与 ApplyResult。
// 调用前不会修改 StateEngine 任何内存状态，便于 *Store 在 wal.append 失败时保持零脏改，
// 也确保冲突/非法状态转移在任意副本上都返回相同结果而不污染状态机。
// 当返回 noOp=true 且 err=nil（如幂等重放或回滚未命中）时，调用方应跳过持久化与 ApplyWALRecord。
func (e *StateEngine) PrepareCommand(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	switch cmd.Op {
	case OpCreateContainer:
		return e.prepareCreateContainer(seq, cmd)
	case OpAssignContainer:
		return e.prepareAssignContainer(seq, cmd)
	case OpUpdateContainer:
		return e.prepareUpdateContainer(seq, cmd)
	case OpFinalizeDeleteContainer:
		return e.prepareFinalizeDeleteContainer(seq, cmd)
	case OpRollbackUnscheduledContainer:
		return e.prepareRollbackUnscheduledContainer(seq, cmd)
	case OpUpsertNode:
		return e.prepareUpsertNode(seq, cmd)
	case OpUpdateNode:
		return e.prepareUpdateNode(seq, cmd)
	case OpHeartbeatNode:
		return e.prepareHeartbeatNode(seq, cmd)
	case OpMarkNodeUnreachable:
		return e.prepareMarkNodeUnreachable(seq, cmd)
	case OpCreateDeployment:
		return e.prepareCreateDeployment(seq, cmd)
	case OpUpdateDeployment:
		return e.prepareUpdateDeployment(seq, cmd)
	case OpFinalizeDeleteDeployment:
		return e.prepareFinalizeDeleteDeployment(seq, cmd)
	case OpUpsertNamespace:
		return e.prepareUpsertNamespace(seq, cmd)
	case OpUpdateNamespace:
		return e.prepareUpdateNamespace(seq, cmd)
	case OpFinalizeDeleteNamespace:
		return e.prepareFinalizeDeleteNamespace(seq, cmd)
	case OpApplyRole:
		return e.prepareApplyRole(seq, cmd)
	case OpDeleteRole:
		return e.prepareDeleteRole(seq, cmd)
	case OpApplyRoleBinding:
		return e.prepareApplyRoleBinding(seq, cmd)
	case OpDeleteRoleBinding:
		return e.prepareDeleteRoleBinding(seq, cmd)
	case OpCreateService:
		return e.prepareCreateService(seq, cmd)
	case OpUpdateService:
		return e.prepareUpdateService(seq, cmd)
	case OpFinalizeDeleteService:
		return e.prepareFinalizeDeleteService(seq, cmd)
	case OpUpsertEndpoints:
		return e.prepareUpsertEndpoints(seq, cmd)
	case OpAppendEvent:
		return e.prepareAppendEvent(seq, cmd)
	default:
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("unknown command op %q", cmd.Op)
	}
}

// ApplyCommand 组合执行 PrepareCommand -> ApplyWALRecord -> 事件非阻塞广播。
// 若校验报错或判定为 noOp，保证内存状态机零修改并返回空 walRecord。
func (e *StateEngine) ApplyCommand(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	res, rec, noOp, err := e.PrepareCommand(seq, cmd)
	if err != nil || noOp {
		return res, walRecord{}, noOp, err
	}
	e.ApplyWALRecord(rec)
	if rec.Event != nil {
		e.BroadcastEvent(*rec.Event)
	}
	return res, rec, false, nil
}

// ApplyWALRecord 将已落盘或已提交的 walRecord 幂等应用至内存索引并推进 lastSeq 与 eventSeq。
func (e *StateEngine) ApplyWALRecord(rec walRecord) {
	for _, node := range rec.Nodes {
		e.nodes[node.ID] = cloneNode(node)
	}
	if rec.Container != nil {
		nextC := cloneContainer(*rec.Container)
		// 兼容历史无命名空间 WAL 记录，回放期统一归一化至 default。
		nextC.Namespace = domain.NormalizeNamespace(nextC.Namespace)
		e.containers[nextC.ID] = nextC
	}
	if rec.DeleteContainerID != "" {
		delete(e.containers, rec.DeleteContainerID)
	}
	if rec.Deployment != nil {
		nextDep := cloneDeployment(*rec.Deployment)
		// 兼容历史无命名空间 WAL 记录，在写入 "<ns>/<name>" 索引前归一化至 default。
		nextDep.Namespace = domain.NormalizeNamespace(nextDep.Namespace)
		// 同步维护按命名空间隔离的名称唯一索引；若记录发生更名或跨区变更仅在索引仍指向自身时摘除旧键。
		if prev, exists := e.deployments[nextDep.ID]; exists {
			prevKey := deploymentNameKey(prev.Namespace, prev.Name)
			nextKey := deploymentNameKey(nextDep.Namespace, nextDep.Name)
			if prevKey != nextKey && e.deploymentNames[prevKey] == prev.ID {
				delete(e.deploymentNames, prevKey)
			}
		}
		e.deployments[nextDep.ID] = nextDep
		if nextDep.Name != "" {
			e.deploymentNames[deploymentNameKey(nextDep.Namespace, nextDep.Name)] = nextDep.ID
		}
	}
	if rec.DeleteDeploymentID != "" {
		if prev, exists := e.deployments[rec.DeleteDeploymentID]; exists {
			prevKey := deploymentNameKey(prev.Namespace, prev.Name)
			if e.deploymentNames[prevKey] == prev.ID {
				delete(e.deploymentNames, prevKey)
			}
			delete(e.deployments, rec.DeleteDeploymentID)
		}
	}
	if rec.Namespace != nil {
		ns := domain.CloneNamespaceRecord(*rec.Namespace)
		e.namespaces[ns.Name] = ns
	}
	if rec.DeleteNamespaceName != "" {
		delete(e.namespaces, rec.DeleteNamespaceName)
	}
	if rec.Role != nil {
		nextRole := domain.CloneRoleRecord(*rec.Role)
		if !nextRole.IsClusterRole {
			nextRole.Namespace = domain.NormalizeNamespace(nextRole.Namespace)
		}
		if prev, exists := e.roles[nextRole.ID]; exists {
			prevKey := roleScopedKey(prev)
			nextKey := roleScopedKey(nextRole)
			if prevKey != nextKey && e.roleIndex[prevKey] == prev.ID {
				delete(e.roleIndex, prevKey)
			}
		}
		e.roles[nextRole.ID] = nextRole
		if nextRole.Name != "" {
			e.roleIndex[roleScopedKey(nextRole)] = nextRole.ID
		}
	}
	if rec.DeleteRoleID != "" {
		e.deleteRoleByID(rec.DeleteRoleID)
	}
	for _, id := range rec.DeleteRoleIDs {
		e.deleteRoleByID(id)
	}
	if rec.RoleBinding != nil {
		nextRB := domain.CloneRoleBindingRecord(*rec.RoleBinding)
		if !nextRB.IsClusterBinding {
			nextRB.Namespace = domain.NormalizeNamespace(nextRB.Namespace)
		}
		if prev, exists := e.roleBindings[nextRB.ID]; exists {
			prevKey := roleBindingScopedKey(prev)
			nextKey := roleBindingScopedKey(nextRB)
			if prevKey != nextKey && e.roleBindingIndex[prevKey] == prev.ID {
				delete(e.roleBindingIndex, prevKey)
			}
		}
		e.roleBindings[nextRB.ID] = nextRB
		if nextRB.Name != "" {
			e.roleBindingIndex[roleBindingScopedKey(nextRB)] = nextRB.ID
		}
	}
	if rec.DeleteRoleBindingID != "" {
		e.deleteRoleBindingByID(rec.DeleteRoleBindingID)
	}
	for _, id := range rec.DeleteRoleBindingIDs {
		e.deleteRoleBindingByID(id)
	}
	if rec.Service != nil {
		nextSvc := domain.CloneServiceRecord(*rec.Service)
		// 兼容历史或未归一化记录，在维护 "<ns>/<name>" 唯一索引前统一归入 default。
		nextSvc.Namespace = domain.NormalizeNamespace(nextSvc.Namespace)
		if prev, exists := e.services[nextSvc.ID]; exists {
			prevKey := serviceNameKey(prev.Namespace, prev.Name)
			nextKey := serviceNameKey(nextSvc.Namespace, nextSvc.Name)
			if prevKey != nextKey && e.serviceNames[prevKey] == prev.ID {
				delete(e.serviceNames, prevKey)
			}
			if prev.ClusterIP != nextSvc.ClusterIP && prev.ClusterIP != "" && prev.ClusterIP != domain.ClusterIPNone && e.serviceClusterIPs[prev.ClusterIP] == prev.ID {
				delete(e.serviceClusterIPs, prev.ClusterIP)
			}
		}
		e.services[nextSvc.ID] = nextSvc
		if nextSvc.Name != "" {
			e.serviceNames[serviceNameKey(nextSvc.Namespace, nextSvc.Name)] = nextSvc.ID
		}
		if nextSvc.ClusterIP != "" && nextSvc.ClusterIP != domain.ClusterIPNone {
			e.serviceClusterIPs[nextSvc.ClusterIP] = nextSvc.ID
		}
	}
	if rec.DeleteServiceID != "" {
		if prev, exists := e.services[rec.DeleteServiceID]; exists {
			prevKey := serviceNameKey(prev.Namespace, prev.Name)
			if e.serviceNames[prevKey] == prev.ID {
				delete(e.serviceNames, prevKey)
			}
			if prev.ClusterIP != "" && prev.ClusterIP != domain.ClusterIPNone && e.serviceClusterIPs[prev.ClusterIP] == prev.ID {
				delete(e.serviceClusterIPs, prev.ClusterIP)
			}
			delete(e.services, rec.DeleteServiceID)
		}
		// 即使主记录已缺失也原子清理关联 Endpoints，杜绝孤儿端点残留。
		delete(e.endpoints, rec.DeleteServiceID)
	}
	if rec.Endpoints != nil {
		nextEP := normalizeEndpointsRecord(*rec.Endpoints)
		e.endpoints[nextEP.ServiceID] = nextEP
	}
	for _, idem := range rec.Idempotencies {
		e.idempotency[idem.Key] = idem
	}
	for _, key := range rec.DeleteIdempotencyKeys {
		delete(e.idempotency, key)
	}
	if rec.Event != nil {
		// 保持 Event.Namespace 原样（空串表示集群/节点事件），不得归一化为 default。
		ev := cloneEvent(*rec.Event)
		if ev.Seq > e.eventSeq {
			e.eventSeq = ev.Seq
		}
		e.events = append(e.events, ev)
		e.trimEvents()
	}
	e.lastSeq = rec.Seq
}

// ExportSnapshot 导出当前状态机的深拷贝快照，保证外部读写或 JSON 序列化不会污染内存状态。
func (e *StateEngine) ExportSnapshot() StateSnapshot {
	snap := StateSnapshot{
		LastSeq:      e.lastSeq,
		Nodes:        make(map[string]domain.NodeRecord, len(e.nodes)),
		Containers:   make(map[string]domain.ContainerRecord, len(e.containers)),
		Deployments:  make(map[string]domain.DeploymentRecord, len(e.deployments)),
		Namespaces:   make(map[string]domain.NamespaceRecord, len(e.namespaces)),
		Roles:        make(map[string]domain.RoleRecord, len(e.roles)),
		RoleBindings: make(map[string]domain.RoleBindingRecord, len(e.roleBindings)),
		Services:     make(map[string]domain.ServiceRecord, len(e.services)),
		Endpoints:    make(map[string]domain.EndpointsRecord, len(e.endpoints)),
		Idempotency:  make(map[string]domain.IdempotencyRecord, len(e.idempotency)),
		Events:       cloneEventsSlice(e.events),
	}
	for k, v := range e.nodes {
		snap.Nodes[k] = cloneNode(v)
	}
	for k, v := range e.containers {
		snap.Containers[k] = cloneContainer(v)
	}
	for k, v := range e.deployments {
		snap.Deployments[k] = cloneDeployment(v)
	}
	for k, v := range e.namespaces {
		snap.Namespaces[k] = domain.CloneNamespaceRecord(v)
	}
	for k, v := range e.roles {
		snap.Roles[k] = domain.CloneRoleRecord(v)
	}
	for k, v := range e.roleBindings {
		snap.RoleBindings[k] = domain.CloneRoleBindingRecord(v)
	}
	for k, v := range e.services {
		snap.Services[k] = domain.CloneServiceRecord(v)
	}
	for k, v := range e.endpoints {
		snap.Endpoints[k] = domain.CloneEndpointsRecord(v)
	}
	for k, v := range e.idempotency {
		snap.Idempotency[k] = v
	}
	return snap
}

// RestoreSnapshot 用目标快照全量替换内存业务状态，并对旧订阅者通道执行安全关闭与重置。
// 恢复时自动播种缺失的 default 命名空间，将历史空命名空间容器/部署归一化至 default 后重建索引，
// 同时保持事件 Namespace 原样（空串表示集群/节点事件）；
// 先按快照事件推进 eventSeq 再裁剪至 maxEvents，且保留既有更高的 eventSeq 与单调 nextSubID。
func (e *StateEngine) RestoreSnapshot(snap StateSnapshot) {
	nodes := make(map[string]domain.NodeRecord, len(snap.Nodes))
	for k, v := range snap.Nodes {
		nodes[k] = cloneNode(v)
	}
	containers := make(map[string]domain.ContainerRecord, len(snap.Containers))
	for k, v := range snap.Containers {
		c := cloneContainer(v)
		c.Namespace = domain.NormalizeNamespace(c.Namespace)
		containers[k] = c
	}
	deployments := make(map[string]domain.DeploymentRecord, len(snap.Deployments))
	deploymentNames := make(map[string]string, len(snap.Deployments))
	// 按 ID 字典序重建名称索引，确保异常重复名快照在各副本上的索引结果完全一致。
	depIDs := make([]string, 0, len(snap.Deployments))
	for id := range snap.Deployments {
		depIDs = append(depIDs, id)
	}
	sort.Strings(depIDs)
	for _, id := range depIDs {
		dep := cloneDeployment(snap.Deployments[id])
		dep.Namespace = domain.NormalizeNamespace(dep.Namespace)
		deployments[id] = dep
		if dep.Name != "" {
			deploymentNames[deploymentNameKey(dep.Namespace, dep.Name)] = dep.ID
		}
	}
	namespaces := make(map[string]domain.NamespaceRecord, len(snap.Namespaces)+1)
	// 按快照键字典序恢复，避免异常快照中不同 key 归一化到同一 Name 时各 Raft 副本出现非确定覆盖。
	nsKeys := make([]string, 0, len(snap.Namespaces))
	for k := range snap.Namespaces {
		nsKeys = append(nsKeys, k)
	}
	sort.Strings(nsKeys)
	for _, k := range nsKeys {
		ns := domain.CloneNamespaceRecord(snap.Namespaces[k])
		if ns.Name == "" {
			ns.Name = domain.NormalizeNamespace(k)
		}
		namespaces[ns.Name] = ns
	}
	// 升级自旧快照或异常缺少 default 时自动补种，保证所有历史工作负载归属有效命名空间。
	if _, ok := namespaces[domain.DefaultNamespace]; !ok {
		namespaces[domain.DefaultNamespace] = defaultNamespaceRecord()
	}

	roles := make(map[string]domain.RoleRecord, len(snap.Roles))
	roleIndex := make(map[rbacScopedKey]string, len(snap.Roles))
	roleIDs := make([]string, 0, len(snap.Roles))
	for id := range snap.Roles {
		roleIDs = append(roleIDs, id)
	}
	sort.Strings(roleIDs)
	for _, id := range roleIDs {
		r := domain.CloneRoleRecord(snap.Roles[id])
		if !r.IsClusterRole {
			r.Namespace = domain.NormalizeNamespace(r.Namespace)
		}
		roles[id] = r
		if r.Name != "" {
			roleIndex[roleScopedKey(r)] = r.ID
		}
	}

	roleBindings := make(map[string]domain.RoleBindingRecord, len(snap.RoleBindings))
	roleBindingIndex := make(map[rbacScopedKey]string, len(snap.RoleBindings))
	rbIDs := make([]string, 0, len(snap.RoleBindings))
	for id := range snap.RoleBindings {
		rbIDs = append(rbIDs, id)
	}
	sort.Strings(rbIDs)
	for _, id := range rbIDs {
		rb := domain.CloneRoleBindingRecord(snap.RoleBindings[id])
		if !rb.IsClusterBinding {
			rb.Namespace = domain.NormalizeNamespace(rb.Namespace)
		}
		roleBindings[id] = rb
		if rb.Name != "" {
			roleBindingIndex[roleBindingScopedKey(rb)] = rb.ID
		}
	}

	// 按键字典序重建 Service 名称与 ClusterIP 唯一索引，确保遗留快照与异常重复快照在所有副本上结果完全确定。
	services := make(map[string]domain.ServiceRecord, len(snap.Services))
	serviceNames := make(map[string]string, len(snap.Services))
	serviceClusterIPs := make(map[string]string, len(snap.Services))
	svcIDs := make([]string, 0, len(snap.Services))
	for id := range snap.Services {
		svcIDs = append(svcIDs, id)
	}
	sort.Strings(svcIDs)
	for _, id := range svcIDs {
		svc := domain.CloneServiceRecord(snap.Services[id])
		svc.Namespace = domain.NormalizeNamespace(svc.Namespace)
		services[id] = svc
		if svc.Name != "" {
			serviceNames[serviceNameKey(svc.Namespace, svc.Name)] = svc.ID
		}
		if svc.ClusterIP != "" && svc.ClusterIP != domain.ClusterIPNone {
			serviceClusterIPs[svc.ClusterIP] = svc.ID
		}
	}

	endpoints := make(map[string]domain.EndpointsRecord, len(snap.Endpoints))
	epIDs := make([]string, 0, len(snap.Endpoints))
	for id := range snap.Endpoints {
		epIDs = append(epIDs, id)
	}
	sort.Strings(epIDs)
	for _, id := range epIDs {
		ep := normalizeEndpointsRecord(snap.Endpoints[id])
		endpoints[id] = ep
	}

	idempotency := make(map[string]domain.IdempotencyRecord, len(snap.Idempotency))
	for k, v := range snap.Idempotency {
		idempotency[k] = v
	}

	e.lastSeq = snap.LastSeq
	e.nodes = nodes
	e.containers = containers
	e.deployments = deployments
	e.deploymentNames = deploymentNames
	e.namespaces = namespaces
	e.roles = roles
	e.roleIndex = roleIndex
	e.roleBindings = roleBindings
	e.roleBindingIndex = roleBindingIndex
	e.services = services
	e.serviceNames = serviceNames
	e.serviceClusterIPs = serviceClusterIPs
	e.endpoints = endpoints
	e.idempotency = idempotency
	e.events = cloneEventsSlice(snap.Events)

	for _, ev := range e.events {
		if ev.Seq > e.eventSeq {
			e.eventSeq = ev.Seq
		}
	}
	e.trimEvents()
	// 快照安装可能跨越事件序列区间，关闭旧订阅通道促使流式监听方重连对齐最新状态。
	e.CloseSubscribers()
}

// GetContainer 返回指定容器的深拷贝副本；不存在时返回 ErrNotFound。
func (e *StateEngine) GetContainer(id string) (domain.ContainerRecord, error) {
	rec, ok := e.containers[id]
	if !ok {
		return domain.ContainerRecord{}, ErrNotFound
	}
	return cloneContainer(rec), nil
}

// ListContainers 按过滤条件返回容器深拷贝切片，并按 CreatedAt 升序、ID 升序稳定排序，便于 FIFO 调度。
func (e *StateEngine) ListContainers(filter ContainerFilter) []domain.ContainerRecord {
	wantNS := ""
	if filter.Namespace != "" {
		wantNS = domain.NormalizeNamespace(filter.Namespace)
	}
	out := make([]domain.ContainerRecord, 0, len(e.containers))
	for _, rec := range e.containers {
		if wantNS != "" && domain.NormalizeNamespace(rec.Namespace) != wantNS {
			continue
		}
		if filter.NodeID != "" && rec.NodeID != filter.NodeID {
			continue
		}
		if filter.DeploymentID != "" && rec.DeploymentID != filter.DeploymentID {
			continue
		}
		if filter.DesiredState != "" && rec.DesiredState != filter.DesiredState {
			continue
		}
		if filter.ActualState != "" && rec.ActualState != filter.ActualState {
			continue
		}
		out = append(out, cloneContainer(rec))
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].ID < out[j].ID
	})
	return out
}

// GetNode 返回指定节点的深拷贝副本；不存在时返回 ErrNotFound。
func (e *StateEngine) GetNode(id string) (domain.NodeRecord, error) {
	node, ok := e.nodes[id]
	if !ok {
		return domain.NodeRecord{}, ErrNotFound
	}
	return cloneNode(node), nil
}

// ListNodes 返回全部节点的深拷贝切片，按 ID 字典序稳定排序。
func (e *StateEngine) ListNodes() []domain.NodeRecord {
	out := make([]domain.NodeRecord, 0, len(e.nodes))
	for _, node := range e.nodes {
		out = append(out, cloneNode(node))
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

// GetDeployment 先按 ID 精确匹配；未命中时仅回退至 default 命名空间的活跃名称索引，保持存量调用兼容。
func (e *StateEngine) GetDeployment(idOrName string) (domain.DeploymentRecord, error) {
	if dep, ok := e.deployments[idOrName]; ok {
		return cloneDeployment(dep), nil
	}
	if id, ok := e.deploymentNames[deploymentNameKey(domain.DefaultNamespace, idOrName)]; ok {
		if dep, exists := e.deployments[id]; exists {
			return cloneDeployment(dep), nil
		}
	}
	return domain.DeploymentRecord{}, ErrNotFound
}

// GetDeploymentInNamespace 在指定命名空间内查找 Deployment：
// 先按 ID 精确匹配（且必须归属目标命名空间），未命中再按 "<ns>/<name>" 索引匹配，防止跨命名空间越界读取。
func (e *StateEngine) GetDeploymentInNamespace(namespace, idOrName string) (domain.DeploymentRecord, error) {
	ns := domain.NormalizeNamespace(namespace)
	if dep, ok := e.deployments[idOrName]; ok && domain.NormalizeNamespace(dep.Namespace) == ns {
		return cloneDeployment(dep), nil
	}
	if id, ok := e.deploymentNames[deploymentNameKey(ns, idOrName)]; ok {
		if dep, exists := e.deployments[id]; exists && domain.NormalizeNamespace(dep.Namespace) == ns {
			return cloneDeployment(dep), nil
		}
	}
	return domain.DeploymentRecord{}, ErrNotFound
}

// ListDeployments 返回全部 Deployment 深拷贝切片，按 ID 字典序稳定排序。
func (e *StateEngine) ListDeployments() []domain.DeploymentRecord {
	return e.ListDeploymentsFiltered(DeploymentFilter{})
}

// ListDeploymentsFiltered 按过滤条件返回 Deployment 深拷贝切片，按 ID 字典序稳定排序。
func (e *StateEngine) ListDeploymentsFiltered(filter DeploymentFilter) []domain.DeploymentRecord {
	wantNS := ""
	if filter.Namespace != "" {
		wantNS = domain.NormalizeNamespace(filter.Namespace)
	}
	out := make([]domain.DeploymentRecord, 0, len(e.deployments))
	for _, dep := range e.deployments {
		if wantNS != "" && domain.NormalizeNamespace(dep.Namespace) != wantNS {
			continue
		}
		out = append(out, cloneDeployment(dep))
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

// GetNamespace 返回指定命名空间的深拷贝副本；不存在时返回 ErrNotFound。
func (e *StateEngine) GetNamespace(name string) (domain.NamespaceRecord, error) {
	ns, ok := e.namespaces[name]
	if !ok {
		return domain.NamespaceRecord{}, ErrNotFound
	}
	return domain.CloneNamespaceRecord(ns), nil
}

// ListNamespaces 返回全部命名空间的深拷贝切片，按 Name 字典序稳定排序。
func (e *StateEngine) ListNamespaces() []domain.NamespaceRecord {
	out := make([]domain.NamespaceRecord, 0, len(e.namespaces))
	for _, ns := range e.namespaces {
		out = append(out, domain.CloneNamespaceRecord(ns))
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].Name < out[j].Name
	})
	return out
}

// GetRole 返回指定 Role/ClusterRole 的深拷贝副本；不存在时返回 ErrNotFound。
func (e *StateEngine) GetRole(id string) (domain.RoleRecord, error) {
	r, ok := e.roles[id]
	if !ok {
		return domain.RoleRecord{}, ErrNotFound
	}
	return domain.CloneRoleRecord(r), nil
}

// ListRoles 返回全部 Role/ClusterRole 的深拷贝切片，按 ID 字典序稳定排序。
func (e *StateEngine) ListRoles() []domain.RoleRecord {
	out := make([]domain.RoleRecord, 0, len(e.roles))
	for _, r := range e.roles {
		out = append(out, domain.CloneRoleRecord(r))
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

// GetRoleBinding 返回指定 RoleBinding/ClusterRoleBinding 的深拷贝副本；不存在时返回 ErrNotFound。
func (e *StateEngine) GetRoleBinding(id string) (domain.RoleBindingRecord, error) {
	rb, ok := e.roleBindings[id]
	if !ok {
		return domain.RoleBindingRecord{}, ErrNotFound
	}
	return domain.CloneRoleBindingRecord(rb), nil
}

// ListRoleBindings 返回全部 RoleBinding/ClusterRoleBinding 的深拷贝切片，按 ID 字典序稳定排序。
func (e *StateEngine) ListRoleBindings() []domain.RoleBindingRecord {
	out := make([]domain.RoleBindingRecord, 0, len(e.roleBindings))
	for _, rb := range e.roleBindings {
		out = append(out, domain.CloneRoleBindingRecord(rb))
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

// GetService 先按 ID 精确匹配；未命中时仅回退至 default 命名空间活跃名称索引，保持存量调用兼容。
func (e *StateEngine) GetService(idOrName string) (domain.ServiceRecord, error) {
	if svc, ok := e.services[idOrName]; ok {
		return domain.CloneServiceRecord(svc), nil
	}
	if id, ok := e.serviceNames[serviceNameKey(domain.DefaultNamespace, idOrName)]; ok {
		if svc, exists := e.services[id]; exists {
			return domain.CloneServiceRecord(svc), nil
		}
	}
	return domain.ServiceRecord{}, ErrNotFound
}

// GetServiceInNamespace 在指定命名空间内按 ID 或名称查询 Service，拦截跨命名空间越界读取。
func (e *StateEngine) GetServiceInNamespace(namespace, idOrName string) (domain.ServiceRecord, error) {
	ns := domain.NormalizeNamespace(namespace)
	if svc, ok := e.services[idOrName]; ok && domain.NormalizeNamespace(svc.Namespace) == ns {
		return domain.CloneServiceRecord(svc), nil
	}
	if id, ok := e.serviceNames[serviceNameKey(ns, idOrName)]; ok {
		if svc, exists := e.services[id]; exists && domain.NormalizeNamespace(svc.Namespace) == ns {
			return domain.CloneServiceRecord(svc), nil
		}
	}
	return domain.ServiceRecord{}, ErrNotFound
}

// ListServices 按过滤条件返回 Service 深拷贝切片，按 ID 字典序稳定排序。
func (e *StateEngine) ListServices(filter ServiceFilter) []domain.ServiceRecord {
	wantNS := ""
	if filter.Namespace != "" {
		wantNS = domain.NormalizeNamespace(filter.Namespace)
	}
	out := make([]domain.ServiceRecord, 0, len(e.services))
	for _, svc := range e.services {
		if wantNS != "" && domain.NormalizeNamespace(svc.Namespace) != wantNS {
			continue
		}
		out = append(out, domain.CloneServiceRecord(svc))
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

// GetEndpoints 先按 ServiceID 精确匹配；未命中时仅回退至 default 命名空间 Service 名称解析。
func (e *StateEngine) GetEndpoints(serviceIDOrName string) (domain.EndpointsRecord, error) {
	if ep, ok := e.endpoints[serviceIDOrName]; ok {
		return normalizeEndpointsRecord(ep), nil
	}
	if svc, err := e.GetService(serviceIDOrName); err == nil {
		if ep, ok := e.endpoints[svc.ID]; ok {
			return normalizeEndpointsRecord(ep), nil
		}
	}
	return domain.EndpointsRecord{}, ErrNotFound
}

// GetEndpointsInNamespace 在指定命名空间内按 ServiceID 或名称查询 Endpoints，防止跨命名空间越界读取。
func (e *StateEngine) GetEndpointsInNamespace(namespace, serviceIDOrName string) (domain.EndpointsRecord, error) {
	ns := domain.NormalizeNamespace(namespace)
	if ep, ok := e.endpoints[serviceIDOrName]; ok && domain.NormalizeNamespace(ep.Namespace) == ns {
		return normalizeEndpointsRecord(ep), nil
	}
	if svc, err := e.GetServiceInNamespace(ns, serviceIDOrName); err == nil {
		if ep, ok := e.endpoints[svc.ID]; ok && domain.NormalizeNamespace(ep.Namespace) == ns {
			return normalizeEndpointsRecord(ep), nil
		}
	}
	return domain.EndpointsRecord{}, ErrNotFound
}

// ListEndpoints 按过滤条件返回 Endpoints 深拷贝切片，按 ServiceID 字典序稳定排序。
func (e *StateEngine) ListEndpoints(filter ServiceFilter) []domain.EndpointsRecord {
	wantNS := ""
	if filter.Namespace != "" {
		wantNS = domain.NormalizeNamespace(filter.Namespace)
	}
	out := make([]domain.EndpointsRecord, 0, len(e.endpoints))
	for _, ep := range e.endpoints {
		if wantNS != "" && domain.NormalizeNamespace(ep.Namespace) != wantNS {
			continue
		}
		out = append(out, normalizeEndpointsRecord(ep))
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ServiceID < out[j].ServiceID
	})
	return out
}

// ListEvents 按过滤条件与游标窗口返回事件副本切片，结果始终按 Seq 升序排列。
// SinceSeq == 0 时从尾部倒序采集最新 Limit 条后反转；SinceSeq > 0 时正序返回游标之后最早的 Limit 条。
func (e *StateEngine) ListEvents(filter EventFilter) []domain.EventRecord {
	limit := filter.Limit
	if limit <= 0 {
		limit = defaultEventListLimit
	} else if limit > maxEventListLimit {
		limit = maxEventListLimit
	}

	if filter.SinceSeq > 0 {
		out := make([]domain.EventRecord, 0, min(limit, len(e.events)))
		for _, ev := range e.events {
			if ev.Seq <= filter.SinceSeq || !matchEvent(ev, filter) {
				continue
			}
			out = append(out, cloneEvent(ev))
			if len(out) >= limit {
				break
			}
		}
		return out
	}

	out := make([]domain.EventRecord, 0, min(limit, len(e.events)))
	for i := len(e.events) - 1; i >= 0; i-- {
		ev := e.events[i]
		if !matchEvent(ev, filter) {
			continue
		}
		out = append(out, cloneEvent(ev))
		if len(out) >= limit {
			break
		}
	}
	// 倒序采集后原地反转，使返回窗口保持与其他查询一致的 Seq 升序契约。
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
	return out
}

// AddSubscriber 注册实时事件订阅缓冲通道并返回全局单调订阅 ID（由外层持锁调用）。
func (e *StateEngine) AddSubscriber(bufSize int) (uint64, chan domain.EventRecord) {
	if bufSize <= 0 {
		bufSize = defaultEventSubBufSize
	}
	if e.subscribers == nil {
		e.subscribers = make(map[uint64]chan domain.EventRecord)
	}
	id := e.nextSubID
	e.nextSubID++
	ch := make(chan domain.EventRecord, bufSize)
	e.subscribers[id] = ch
	return id, ch
}

// RemoveSubscriber 安全摘除并关闭指定订阅通道；若已被 CloseSubscribers 或并发退订移除则幂等忽略。
func (e *StateEngine) RemoveSubscriber(id uint64) {
	if sub, ok := e.subscribers[id]; ok {
		delete(e.subscribers, id)
		close(sub)
	}
}

// CloseSubscribers 摘除并关闭全部活跃订阅通道，并确保 subscribers map 仍可用（不重置 nextSubID）。
func (e *StateEngine) CloseSubscribers() {
	for id, ch := range e.subscribers {
		delete(e.subscribers, id)
		close(ch)
	}
	if e.subscribers == nil {
		e.subscribers = make(map[uint64]chan domain.EventRecord)
	}
}

// BroadcastEvent 向全部活跃订阅者非阻塞投递事件副本。
// 慢消费者缓冲满时丢弃而非阻塞外层写锁；须与 RemoveSubscriber/CloseSubscribers 处于同一互斥锁下调用。
func (e *StateEngine) BroadcastEvent(ev domain.EventRecord) {
	for _, ch := range e.subscribers {
		select {
		case ch <- cloneEvent(ev):
		default:
		}
	}
}

func (e *StateEngine) prepareCreateContainer(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	if err := validateIdempotencyKey(cmd.IdempotencyKey); err != nil {
		return ApplyResult{}, walRecord{}, false, err
	}
	if cmd.Container == nil {
		return ApplyResult{}, walRecord{}, false, errors.New("create container command requires container")
	}
	targetNS := domain.NormalizeNamespace(cmd.Container.Namespace)
	if err := domain.ValidateNamespaceName(targetNS); err != nil {
		return ApplyResult{}, walRecord{}, false, err
	}
	// 命名空间合法性、存在性与删除态检查必须先于幂等查表，阻止畸形命名空间（如 "team-a:dep"）探测他人分桶或让删除中租户继续重放。
	nsRec, ok := e.namespaces[targetNS]
	if !ok {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: namespace %s", ErrNotFound, targetNS)
	}
	if nsRec.Deleting {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("namespace %s is deleting", targetNS)
	}

	scopedKey := containerIdempotencyKey(targetNS, cmd.IdempotencyKey)
	if cmd.IdempotencyKey != "" {
		if idem, ok := e.idempotency[scopedKey]; ok {
			if idem.Deleted {
				return ApplyResult{}, walRecord{}, false, ErrIdempotencyDeleted
			}
			existing, exists := e.containers[idem.ContainerID]
			// 纵深防御：在哈希比对与重放前复核记录归属命名空间，避免异常索引错位时跨租户泄漏数据或探测 SpecHash。
			if exists && domain.NormalizeNamespace(existing.Namespace) != targetNS {
				return ApplyResult{}, walRecord{}, false, fmt.Errorf("idempotency key %q resolves to container %s in namespace %q, not %q",
					cmd.IdempotencyKey, existing.ID, domain.NormalizeNamespace(existing.Namespace), targetNS)
			}
			if idem.SpecHash != cmd.SpecHash {
				return ApplyResult{}, walRecord{}, false, ErrIdempotencyConflict
			}
			if !exists {
				// 理论不变量兜底：索引指向已移除容器时视同墓碑，防止误创建。
				return ApplyResult{}, walRecord{}, false, ErrIdempotencyDeleted
			}
			return ApplyResult{Container: cloneContainer(existing), Replayed: true}, walRecord{}, true, nil
		}
	}

	rec := *cmd.Container
	rec.Namespace = targetNS
	if rec.ID == "" {
		return ApplyResult{}, walRecord{}, false, errors.New("container id must not be empty")
	}
	if _, exists := e.containers[rec.ID]; exists {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("container %s already exists", rec.ID)
	}
	// 创建入口只接受待调度容器，避免预填 NodeID 或活跃状态绕过 AssignContainer 的资源/端口预扣。
	if rec.NodeID != "" {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("create container %s must not pre-assign node_id %q", rec.ID, rec.NodeID)
	}
	if rec.ActualState != "" && rec.ActualState != domain.ActualPending {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("create container %s initial actual_state must be empty or %q, got %q", rec.ID, domain.ActualPending, rec.ActualState)
	}
	// 引用完整性守卫：托管容器创建时必须指向同命名空间内存在的非删除态 Deployment，防止跨区挂载或孤儿遗留。
	if rec.DeploymentID != "" {
		dep, exists := e.deployments[rec.DeploymentID]
		if !exists {
			return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: deployment %s", ErrNotFound, rec.DeploymentID)
		}
		if domain.NormalizeNamespace(dep.Namespace) != rec.Namespace {
			return ApplyResult{}, walRecord{}, false, fmt.Errorf("deployment %s belongs to namespace %q, not %q",
				rec.DeploymentID, domain.NormalizeNamespace(dep.Namespace), rec.Namespace)
		}
		if dep.Deleting {
			return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: deployment %s", ErrDeploymentDeleting, rec.DeploymentID)
		}
	}
	// 命名空间硬配额守卫：统计同命名空间内所有非 DesiredDeleted 容器，0 表示对应维度不限制。
	if nsRec.HardQuota != nil {
		var count int64
		var used domain.ResourceSpec
		for _, c := range e.containers {
			if domain.NormalizeNamespace(c.Namespace) != rec.Namespace || c.DesiredState == domain.DesiredDeleted {
				continue
			}
			count++
			used = saturatingAddResourceSpec(used, c.Spec.Resources)
		}
		if nsRec.HardQuota.MaxContainers > 0 && count+1 > int64(nsRec.HardQuota.MaxContainers) {
			return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: namespace=%s containers %d/%d",
				ErrQuotaExceeded, rec.Namespace, count+1, nsRec.HardQuota.MaxContainers)
		}
		if dim, exceeded := exceedsResourceQuota(used, rec.Spec.Resources, *nsRec.HardQuota); exceeded {
			return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: namespace=%s dimension=%s",
				ErrQuotaExceeded, rec.Namespace, dim)
		}
	}

	// 严格使用调用方传入的确定性时间戳 cmd.Now，禁止读取系统墙钟。
	now := cmd.Now.UTC()
	next := cloneContainer(rec)
	next.Namespace = rec.Namespace
	next.Spec = next.Spec.Normalized()
	next.AssignedPorts = normalizePorts(next.AssignedPorts)
	if next.DesiredState == "" {
		next.DesiredState = domain.DesiredRunning
	}
	if next.ActualState == "" {
		next.ActualState = domain.ActualPending
	}
	if next.Version == 0 {
		next.Version = 1
	}
	if next.CreatedAt.IsZero() {
		next.CreatedAt = now
	}
	if next.UpdatedAt.IsZero() {
		next.UpdatedAt = next.CreatedAt
	}

	walRec := walRecord{
		Seq:       seq,
		Type:      walOpCreateContainer,
		Container: ptrContainer(cloneContainer(next)),
	}
	if cmd.IdempotencyKey != "" {
		walRec.Idempotencies = []domain.IdempotencyRecord{{
			Key:         scopedKey,
			SpecHash:    cmd.SpecHash,
			ContainerID: next.ID,
			Deleted:     false,
			CreatedAt:   now,
		}}
	}
	return ApplyResult{Container: cloneContainer(next)}, walRec, false, nil
}

func (e *StateEngine) prepareAssignContainer(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	oldC, ok := e.containers[cmd.ContainerID]
	if !ok {
		return ApplyResult{}, walRecord{}, false, ErrNotFound
	}
	if oldC.Version != cmd.ExpectedVersion {
		return ApplyResult{}, walRecord{}, false, ErrVersionConflict
	}
	if oldC.DesiredState == domain.DesiredDeleted {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("cannot assign deleted container %s", cmd.ContainerID)
	}
	// 带卷容器在首次落点后绑定 PinnedNodeID，状态机入口硬拦截跨节点重新分配以防止本地卷数据丢失。
	if len(oldC.Spec.Volumes) > 0 && oldC.PinnedNodeID != "" && cmd.NodeID != oldC.PinnedNodeID {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: container=%s pinned_node=%s requested_node=%s",
			ErrNodeNotSchedulable, cmd.ContainerID, oldC.PinnedNodeID, cmd.NodeID)
	}

	targetNode, ok := e.nodes[cmd.NodeID]
	if !ok {
		return ApplyResult{}, walRecord{}, false, ErrNotFound
	}
	if targetNode.Connectivity != domain.NodeReady || targetNode.Draining {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: node=%s connectivity=%s draining=%v",
			ErrNodeNotSchedulable, cmd.NodeID, targetNode.Connectivity, targetNode.Draining)
	}
	// 状态机事务级硬约束兜底：即使多节点并发或绕过调度器直调 AssignContainer，也绝不允许违背污点与硬亲和。
	if ok, _ := domain.MatchNodeTaintsForSchedule(targetNode.Taints, oldC.Spec.Tolerations); !ok {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: node=%s container=%s untolerated taint",
			ErrNodeNotSchedulable, cmd.NodeID, cmd.ContainerID)
	}
	if aff := oldC.Spec.Affinity; aff != nil {
		if !domain.MatchNodeAffinityRequired(aff.NodeAffinity, targetNode.Labels) {
			return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: node=%s container=%s node affinity mismatch",
				ErrNodeNotSchedulable, cmd.NodeID, cmd.ContainerID)
		}
		hasAffReq := aff.ContainerAffinity != nil && len(aff.ContainerAffinity.RequiredDuringScheduling) > 0
		hasAntiReq := aff.ContainerAntiAffinity != nil && len(aff.ContainerAntiAffinity.RequiredDuringScheduling) > 0
		if hasAffReq || hasAntiReq {
			// 构建活跃占位容器列表时必须排除候选容器自身，防止迁移或同机重分配误判自我冲突。
			activePeers := make([]domain.ContainerRecord, 0, len(e.containers))
			for _, p := range e.containers {
				if p.ID != oldC.ID && p.NodeID != "" && domain.IsActivePlacementState(p.ActualState) {
					activePeers = append(activePeers, p)
				}
			}
			if hasAffReq {
				for _, term := range aff.ContainerAffinity.RequiredDuringScheduling {
					if !domain.MatchContainerAffinityTerm(term, targetNode, activePeers, e.nodes, false) {
						return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: node=%s container=%s container affinity mismatch",
							ErrNodeNotSchedulable, cmd.NodeID, cmd.ContainerID)
					}
				}
			}
			if hasAntiReq {
				for _, term := range aff.ContainerAntiAffinity.RequiredDuringScheduling {
					if !domain.MatchContainerAffinityTerm(term, targetNode, activePeers, e.nodes, true) {
						return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: node=%s container=%s container anti-affinity conflict",
							ErrNodeNotSchedulable, cmd.NodeID, cmd.ContainerID)
					}
				}
			}
		}
	}

	oldHeld := containerHeldResources(oldC)
	nextTarget := cloneNode(targetNode)
	var modifiedNodes []domain.NodeRecord

	if oldC.NodeID == cmd.NodeID {
		// 同节点重分配（典型场景：Stop 后原地 Start）：先释放已保留的 DiskMB 再校验完整三维需求，防止双扣磁盘。
		nextTarget.Allocated = nextTarget.Allocated.Sub(oldHeld)
		removePortsByOwner(nextTarget.AllocatedPorts, oldC.ID)
	} else if oldC.NodeID != "" {
		// 跨节点迁移：同步释放原节点上的残余资源（含磁盘）与端口占用。
		if oldNode, exists := e.nodes[oldC.NodeID]; exists {
			nextOld := cloneNode(oldNode)
			nextOld.Allocated = nextOld.Allocated.Sub(oldHeld)
			removePortsByOwner(nextOld.AllocatedPorts, oldC.ID)
			nextOld.Version++
			modifiedNodes = append(modifiedNodes, nextOld)
		}
	}

	if !domain.ResourceFits(nextTarget.Capacity, nextTarget.Allocated, oldC.Spec.Resources) {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: node=%s container=%s", ErrInsufficientResource, cmd.NodeID, cmd.ContainerID)
	}
	if err := reservePorts(&nextTarget, oldC.ID, staticHostPorts(oldC.Spec.Ports)); err != nil {
		return ApplyResult{}, walRecord{}, false, err
	}
	nextTarget.Allocated = nextTarget.Allocated.Add(oldC.Spec.Resources)
	nextTarget.Version++
	modifiedNodes = append(modifiedNodes, nextTarget)

	nextC := cloneContainer(oldC)
	if len(oldC.Spec.Volumes) > 0 && nextC.PinnedNodeID == "" {
		// 带卷容器首次调度成功时记录固定节点，后续排空或失联释放仅清空 NodeID 而保留 PinnedNodeID。
		nextC.PinnedNodeID = cmd.NodeID
	}
	nextC.NodeID = cmd.NodeID
	nextC.ActualState = domain.ActualScheduled
	// 每次重新绑定调度均单调递增 PlacementEpoch，用于围栏拦截旧节点滞后的僵尸心跳。
	nextC.PlacementEpoch++
	nextC.Version++
	nextC.AssignedPorts = nil
	// 重新绑定节点时无条件清零旧节点的 NoExecute 宽限截止时间，防止历史定时器污染新落点。
	nextC.TaintEvictAfter = nil
	nextC.StatusMessage = ""
	nextC.Pid = 0
	nextC.ExitCode = 0
	nextC.UpdatedAt = cmd.Now.UTC()

	walRec := walRecord{
		Seq:       seq,
		Type:      walOpUpdateContainer,
		Nodes:     modifiedNodes,
		Container: ptrContainer(cloneContainer(nextC)),
	}
	return ApplyResult{Container: cloneContainer(nextC), Node: cloneNode(nextTarget)}, walRec, false, nil
}

func (e *StateEngine) prepareUpdateContainer(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	oldC, ok := e.containers[cmd.ContainerID]
	if !ok {
		return ApplyResult{}, walRecord{}, false, ErrNotFound
	}
	if oldC.Version != cmd.ExpectedVersion {
		return ApplyResult{}, walRecord{}, false, ErrVersionConflict
	}
	if cmd.NextContainer == nil {
		return ApplyResult{}, walRecord{}, false, errors.New("update container command requires next_container")
	}

	nextC := cloneContainer(*cmd.NextContainer)
	if nextC.ID != oldC.ID {
		return ApplyResult{}, walRecord{}, false, errors.New("container id is immutable")
	}
	// 禁止原地变更容器归属的 Namespace，防止绕过目标命名空间配额校验与 RBAC 隔离边界。
	nextC.Namespace = domain.NormalizeNamespace(nextC.Namespace)
	if nextC.Namespace != domain.NormalizeNamespace(oldC.Namespace) {
		return ApplyResult{}, walRecord{}, false, errors.New("container namespace is immutable")
	}
	// 禁止原地变更容器归属的 DeploymentID，防止跨 Deployment 越界篡改或绕过级联删除引用计数检查。
	if nextC.DeploymentID != oldC.DeploymentID {
		return ApplyResult{}, walRecord{}, false, errors.New("container deployment_id is immutable")
	}
	// 在状态机入口统一守卫双状态机合法跃迁，防止跨副本或直接调用绕过控制面校验产生非法状态跳变。
	if nextC.ActualState != oldC.ActualState && !domain.CanTransitionActual(oldC.ActualState, nextC.ActualState) {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("invalid container state transition %q -> %q for %s",
			oldC.ActualState, nextC.ActualState, oldC.ID)
	}

	nextC.Spec = nextC.Spec.Normalized()
	nextC.AssignedPorts = normalizePorts(nextC.AssignedPorts)
	// Pending 表示脱离任何节点等待重调度；Stopped/Failed 表示进程已停止，清理动态端口防账本残留。
	// 三者均不再持有有效运行时容器 IP，同步清空 IPAddress 防止失效地址继续被 Service Endpoints/DNS 路由；
	// 也不再参与在运行容器的 NoExecute 倒计时，同步清零 TaintEvictAfter；
	// 故意保留 LastEvictedNodeID/LastEvictedAt，确保冷却窗口内的多跳重调度仍会避让刚驱逐的节点。
	if nextC.ActualState == domain.ActualPending {
		nextC.NodeID = ""
		nextC.AssignedPorts = nil
		nextC.TaintEvictAfter = nil
		nextC.IPAddress = ""
	} else if nextC.ActualState == domain.ActualStopped || nextC.ActualState == domain.ActualFailed {
		nextC.AssignedPorts = nil
		nextC.TaintEvictAfter = nil
		nextC.IPAddress = ""
	}

	modifiedNodes, err := e.reconcileNodesForContainerChange(oldC, nextC)
	if err != nil {
		return ApplyResult{}, walRecord{}, false, err
	}

	nextC.Version = oldC.Version + 1
	if nextC.UpdatedAt.Equal(oldC.UpdatedAt) {
		nextC.UpdatedAt = cmd.Now.UTC()
	}

	res := ApplyResult{Container: cloneContainer(nextC)}
	if len(modifiedNodes) > 0 {
		res.Node = cloneNode(modifiedNodes[len(modifiedNodes)-1])
	}
	walRec := walRecord{
		Seq:       seq,
		Type:      walOpUpdateContainer,
		Nodes:     modifiedNodes,
		Container: ptrContainer(cloneContainer(nextC)),
	}
	return res, walRec, false, nil
}

func (e *StateEngine) prepareFinalizeDeleteContainer(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	oldC, ok := e.containers[cmd.ContainerID]
	if !ok {
		return ApplyResult{}, walRecord{}, false, ErrNotFound
	}
	if oldC.Version != cmd.ExpectedVersion {
		return ApplyResult{}, walRecord{}, false, ErrVersionConflict
	}

	var modifiedNodes []domain.NodeRecord
	if oldC.NodeID != "" {
		if node, exists := e.nodes[oldC.NodeID]; exists {
			nextNode := cloneNode(node)
			nextNode.Allocated = nextNode.Allocated.Sub(containerHeldResources(oldC))
			removePortsByOwner(nextNode.AllocatedPorts, oldC.ID)
			nextNode.Version++
			modifiedNodes = append(modifiedNodes, nextNode)
		}
	}

	var tombstones []domain.IdempotencyRecord
	for _, idem := range e.idempotency {
		// 仅匹配当前容器所属命名空间的容器幂等键分桶，避免误墓碑化 Deployment 或其他命名空间的键。
		if !idempotencyKeyInScope(idem.Key, oldC.Namespace, false) {
			continue
		}
		if idem.ContainerID == cmd.ContainerID && !idem.Deleted {
			idem.Deleted = true
			tombstones = append(tombstones, idem)
		}
	}
	// 对墓碑记录按 Key 稳定排序，消除 Go map 遍历随机性，确保多副本 walRecord JSON 字节完全一致。
	sort.Slice(tombstones, func(i, j int) bool {
		return tombstones[i].Key < tombstones[j].Key
	})

	res := ApplyResult{Container: cloneContainer(oldC)}
	if len(modifiedNodes) > 0 {
		res.Node = cloneNode(modifiedNodes[len(modifiedNodes)-1])
	}
	walRec := walRecord{
		Seq:               seq,
		Type:              walOpDeleteContainer,
		Nodes:             modifiedNodes,
		DeleteContainerID: cmd.ContainerID,
		Idempotencies:     tombstones,
	}
	return res, walRec, false, nil
}

func (e *StateEngine) prepareRollbackUnscheduledContainer(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	oldC, ok := e.containers[cmd.ContainerID]
	if !ok {
		return ApplyResult{Reclaimed: false}, walRecord{}, true, nil
	}
	if oldC.Version != cmd.ExpectedVersion {
		return ApplyResult{Reclaimed: false}, walRecord{}, true, nil
	}
	// 复核容器仍未脱离 Pending 且未绑定任何节点，防止误删刚被后台 SchedulePending 抢先调度的实例。
	if oldC.ActualState != domain.ActualPending || oldC.NodeID != "" {
		return ApplyResult{Reclaimed: false}, walRecord{}, true, nil
	}

	var delKeys []string
	for key, idem := range e.idempotency {
		// 仅物理移除当前容器所属命名空间的容器幂等键分桶中尚未墓碑化的记录。
		if !idempotencyKeyInScope(key, oldC.Namespace, false) {
			continue
		}
		if idem.ContainerID == cmd.ContainerID && !idem.Deleted {
			delKeys = append(delKeys, key)
		}
	}
	sort.Strings(delKeys)

	walRec := walRecord{
		Seq:                   seq,
		Type:                  walOpRollbackContainer,
		DeleteContainerID:     cmd.ContainerID,
		DeleteIdempotencyKeys: delKeys,
	}
	return ApplyResult{Container: cloneContainer(oldC), Reclaimed: true}, walRec, false, nil
}

func (e *StateEngine) prepareUpsertNode(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	if cmd.Node == nil {
		return ApplyResult{}, walRecord{}, false, errors.New("upsert node command requires node")
	}
	if cmd.Node.ID == "" {
		return ApplyResult{}, walRecord{}, false, errors.New("node id must not be empty")
	}

	next := cloneNode(*cmd.Node)
	if existing, exists := e.nodes[next.ID]; exists {
		next.Version = existing.Version + 1
		next.LeaseVersion = existing.LeaseVersion + 1
	} else {
		if next.Version == 0 {
			next.Version = 1
		}
		if next.LeaseVersion == 0 {
			next.LeaseVersion = 1
		}
	}

	walRec := walRecord{
		Seq:   seq,
		Type:  walOpUpsertNode,
		Nodes: []domain.NodeRecord{cloneNode(next)},
	}
	return ApplyResult{Node: cloneNode(next)}, walRec, false, nil
}

func (e *StateEngine) prepareUpdateNode(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	oldN, ok := e.nodes[cmd.NodeID]
	if !ok {
		return ApplyResult{}, walRecord{}, false, ErrNotFound
	}
	if oldN.Version != cmd.ExpectedVersion {
		return ApplyResult{}, walRecord{}, false, ErrVersionConflict
	}
	if cmd.Node == nil {
		return ApplyResult{}, walRecord{}, false, errors.New("update node command requires node")
	}

	nextN := cloneNode(*cmd.Node)
	if nextN.ID != oldN.ID {
		return ApplyResult{}, walRecord{}, false, errors.New("node id is immutable")
	}
	if !nextN.LastHeartbeat.After(oldN.LastHeartbeat) {
		// 调用方未推进心跳（如 Drain/Uncordon/SetNodeTaints，或并发落后的 RegisterNode）：
		// 保留在途 OpHeartbeatNode / OpMarkNodeUnreachable 写入的租约字段、LeaseVersion 及连通性跃迁，
		// 避免无心跳推进权限的普通运维写覆写并发心跳或失联判定更新后的租约状态。
		nextN.LastHeartbeat = oldN.LastHeartbeat
		if oldN.LeaseExpiresAt.After(nextN.LeaseExpiresAt) {
			nextN.LeaseExpiresAt = oldN.LeaseExpiresAt
		}
		nextN.LeaseVersion = oldN.LeaseVersion
		if (nextN.Connectivity == domain.NodeUnreachable && oldN.Connectivity == domain.NodeReady) ||
			(nextN.Connectivity == domain.NodeReady && oldN.Connectivity == domain.NodeUnreachable) {
			nextN.Connectivity = oldN.Connectivity
		}
	} else {
		// 调用方显式推进了 LastHeartbeat（典型如 RegisterNode 刷新租约）：同步递增独立租约版本。
		nextN.LeaseVersion = max(oldN.LeaseVersion, nextN.LeaseVersion) + 1
	}
	nextN.Version = oldN.Version + 1

	walRec := walRecord{
		Seq:   seq,
		Type:  walOpUpsertNode,
		Nodes: []domain.NodeRecord{cloneNode(nextN)},
	}
	return ApplyResult{Node: cloneNode(nextN)}, walRec, false, nil
}

func (e *StateEngine) prepareHeartbeatNode(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	oldN, ok := e.nodes[cmd.NodeID]
	if !ok {
		return ApplyResult{}, walRecord{}, false, ErrNotFound
	}
	// 已优雅下线的节点拒绝延迟心跳复活，必须由存活节点重新执行 RegisterNode 上线。
	if oldN.Connectivity == domain.NodeOffline {
		return ApplyResult{}, walRecord{}, false, ErrNodeOffline
	}

	nextN := cloneNode(oldN)
	nextHB := cmd.Now.UTC()
	// 防御 NTP 回调或乱序提议导致的租约时间倒拨。
	if oldN.LastHeartbeat.After(nextHB) {
		nextHB = oldN.LastHeartbeat
	}
	nextExp := cmd.LeaseExpiresAt.UTC()
	if oldN.LeaseExpiresAt.After(nextExp) {
		nextExp = oldN.LeaseExpiresAt
	}
	nextN.LastHeartbeat = nextHB
	nextN.LeaseExpiresAt = nextExp

	recovered := false
	// 仅恢复连通性为 Ready，绝不清除运维人工设置的 Draining 标记。
	if oldN.Connectivity == domain.NodeUnreachable {
		nextN.Connectivity = domain.NodeReady
		recovered = true
	}
	// 仅递增独立租约版本 LeaseVersion，保持管理版本 Version 不变，消除与运维 CAS 写的互相饥饿。
	nextN.LeaseVersion = oldN.LeaseVersion + 1

	walRec := walRecord{
		Seq:   seq,
		Type:  walOpHeartbeatNode,
		Nodes: []domain.NodeRecord{cloneNode(nextN)},
	}
	return ApplyResult{Node: cloneNode(nextN), Reclaimed: recovered}, walRec, false, nil
}

func (e *StateEngine) prepareMarkNodeUnreachable(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	oldN, ok := e.nodes[cmd.NodeID]
	if !ok {
		return ApplyResult{}, walRecord{}, false, ErrNotFound
	}
	if cmd.ExpectedLeaseVersion == nil {
		return ApplyResult{}, walRecord{}, false, errors.New("mark node unreachable requires expected_lease_version")
	}
	if oldN.LeaseVersion != *cmd.ExpectedLeaseVersion {
		return ApplyResult{}, walRecord{}, false, ErrVersionConflict
	}
	now := cmd.Now.UTC()
	// 复核节点仍为 Ready 且租约已真实过期，避免无租约记录或临界续约被误判失联。
	if oldN.Connectivity != domain.NodeReady || oldN.LeaseExpiresAt.IsZero() || !now.After(oldN.LeaseExpiresAt) {
		return ApplyResult{Node: cloneNode(oldN)}, walRecord{}, true, nil
	}

	nextN := cloneNode(oldN)
	nextN.Connectivity = domain.NodeUnreachable
	// 失联判定仅推进 LeaseVersion，保持管理版本 Version 不变。
	nextN.LeaseVersion = oldN.LeaseVersion + 1

	walRec := walRecord{
		Seq:   seq,
		Type:  walOpMarkNodeUnreachable,
		Nodes: []domain.NodeRecord{cloneNode(nextN)},
	}
	return ApplyResult{Node: cloneNode(nextN)}, walRec, false, nil
}

func (e *StateEngine) prepareCreateDeployment(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	if err := validateIdempotencyKey(cmd.IdempotencyKey); err != nil {
		return ApplyResult{}, walRecord{}, false, err
	}
	if cmd.Deployment == nil {
		return ApplyResult{}, walRecord{}, false, errors.New("create deployment command requires deployment")
	}
	targetNS := domain.NormalizeNamespace(cmd.Deployment.Namespace)
	if err := domain.ValidateNamespaceName(targetNS); err != nil {
		return ApplyResult{}, walRecord{}, false, err
	}
	// 命名空间合法性、存在性与删除态检查必须先于幂等查表，阻止畸形命名空间探测他人分桶或让删除中租户继续重放。
	nsRec, ok := e.namespaces[targetNS]
	if !ok {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: namespace %s", ErrNotFound, targetNS)
	}
	if nsRec.Deleting {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("namespace %s is deleting", targetNS)
	}

	scopedKey := deploymentIdempotencyKey(targetNS, cmd.IdempotencyKey)
	if cmd.IdempotencyKey != "" {
		if idem, ok := e.idempotency[scopedKey]; ok {
			if idem.Deleted {
				return ApplyResult{}, walRecord{}, false, ErrIdempotencyDeleted
			}
			existing, exists := e.deployments[idem.ContainerID]
			// 纵深防御：在哈希比对与重放前复核记录归属命名空间，避免异常索引错位时跨租户泄漏数据或探测 SpecHash。
			if exists && domain.NormalizeNamespace(existing.Namespace) != targetNS {
				return ApplyResult{}, walRecord{}, false, fmt.Errorf("idempotency key %q resolves to deployment %s in namespace %q, not %q",
					cmd.IdempotencyKey, existing.ID, domain.NormalizeNamespace(existing.Namespace), targetNS)
			}
			if idem.SpecHash != cmd.SpecHash {
				return ApplyResult{}, walRecord{}, false, ErrIdempotencyConflict
			}
			if !exists {
				// 索引指向已清除记录时按墓碑处理，防止延迟重试误重建。
				return ApplyResult{}, walRecord{}, false, ErrIdempotencyDeleted
			}
			return ApplyResult{Deployment: cloneDeployment(existing), Replayed: true}, walRecord{}, true, nil
		}
	}

	rec := *cmd.Deployment
	rec.Namespace = targetNS
	if rec.ID == "" {
		return ApplyResult{}, walRecord{}, false, errors.New("deployment id must not be empty")
	}
	if strings.TrimSpace(rec.Name) == "" {
		return ApplyResult{}, walRecord{}, false, errors.New("deployment name must not be empty")
	}
	if _, exists := e.deployments[rec.ID]; exists {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("deployment %s already exists", rec.ID)
	}
	if _, exists := e.deploymentNames[deploymentNameKey(rec.Namespace, rec.Name)]; exists {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: deployment %s/%s already exists", ErrDuplicateName, rec.Namespace, rec.Name)
	}
	if nsRec.HardQuota != nil && nsRec.HardQuota.MaxDeployments > 0 {
		var count int64
		for _, dep := range e.deployments {
			if domain.NormalizeNamespace(dep.Namespace) == rec.Namespace {
				count++
			}
		}
		if count+1 > int64(nsRec.HardQuota.MaxDeployments) {
			return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: namespace=%s deployments %d/%d",
				ErrQuotaExceeded, rec.Namespace, count+1, nsRec.HardQuota.MaxDeployments)
		}
	}

	now := cmd.Now.UTC()
	next := cloneDeployment(rec)
	next.Namespace = rec.Namespace
	next.Strategy = next.Strategy.Normalized()
	next.Template = domain.NormalizeDeploymentTemplate(next.Name, next.Template)
	if next.RevisionHistoryLimit <= 0 {
		next.RevisionHistoryLimit = domain.DefaultDeploymentRevisionHistoryLimit
	}
	if next.Version == 0 {
		next.Version = 1
	}
	if next.CreatedAt.IsZero() {
		next.CreatedAt = now
	}
	if next.UpdatedAt.IsZero() {
		next.UpdatedAt = next.CreatedAt
	}

	walRec := walRecord{
		Seq:        seq,
		Type:       walOpCreateDeployment,
		Deployment: ptrDeployment(cloneDeployment(next)),
	}
	if cmd.IdempotencyKey != "" {
		walRec.Idempotencies = []domain.IdempotencyRecord{{
			Key:         scopedKey,
			SpecHash:    cmd.SpecHash,
			ContainerID: next.ID,
			Deleted:     false,
			CreatedAt:   now,
		}}
	}
	return ApplyResult{Deployment: cloneDeployment(next)}, walRec, false, nil
}

func (e *StateEngine) prepareUpdateDeployment(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	oldD, ok := e.deployments[cmd.DeploymentID]
	if !ok {
		return ApplyResult{}, walRecord{}, false, ErrNotFound
	}
	if oldD.Version != cmd.ExpectedVersion {
		return ApplyResult{}, walRecord{}, false, ErrVersionConflict
	}
	if cmd.Deployment == nil {
		return ApplyResult{}, walRecord{}, false, errors.New("update deployment command requires deployment")
	}

	nextD := cloneDeployment(*cmd.Deployment)
	if nextD.ID != oldD.ID {
		return ApplyResult{}, walRecord{}, false, errors.New("deployment id is immutable")
	}
	nextD.Namespace = domain.NormalizeNamespace(nextD.Namespace)
	if nextD.Namespace != domain.NormalizeNamespace(oldD.Namespace) {
		return ApplyResult{}, walRecord{}, false, errors.New("deployment namespace is immutable")
	}
	if nextD.Name != oldD.Name {
		return ApplyResult{}, walRecord{}, false, errors.New("deployment name is immutable")
	}
	nextD.Strategy = nextD.Strategy.Normalized()
	nextD.Template = domain.NormalizeDeploymentTemplate(nextD.Name, nextD.Template)
	if nextD.RevisionHistoryLimit <= 0 {
		nextD.RevisionHistoryLimit = domain.DefaultDeploymentRevisionHistoryLimit
	}
	nextD.Version = oldD.Version + 1
	if nextD.UpdatedAt.Equal(oldD.UpdatedAt) {
		nextD.UpdatedAt = cmd.Now.UTC()
	}

	walRec := walRecord{
		Seq:        seq,
		Type:       walOpUpdateDeployment,
		Deployment: ptrDeployment(cloneDeployment(nextD)),
	}
	return ApplyResult{Deployment: cloneDeployment(nextD)}, walRec, false, nil
}

func (e *StateEngine) prepareFinalizeDeleteDeployment(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	oldD, ok := e.deployments[cmd.DeploymentID]
	if !ok {
		return ApplyResult{}, walRecord{}, false, ErrNotFound
	}
	if oldD.Version != cmd.ExpectedVersion {
		return ApplyResult{}, walRecord{}, false, ErrVersionConflict
	}

	// 原子核查仍引用该 Deployment 的容器并排序 ID，彻底封堵级联删除遗留孤儿并保持跨副本错误确定。
	var remaining []string
	for id, c := range e.containers {
		if c.DeploymentID == cmd.DeploymentID {
			remaining = append(remaining, id)
		}
	}
	if len(remaining) > 0 {
		sort.Strings(remaining)
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: deployment=%s containers=%v",
			ErrDeploymentHasContainers, cmd.DeploymentID, remaining)
	}

	var tombstones []domain.IdempotencyRecord
	for _, idem := range e.idempotency {
		// 仅墓碑化当前 Deployment 所属命名空间的部署幂等键分桶，隔离容器及其他命名空间。
		if idempotencyKeyInScope(idem.Key, oldD.Namespace, true) && idem.ContainerID == cmd.DeploymentID && !idem.Deleted {
			idem.Deleted = true
			tombstones = append(tombstones, idem)
		}
	}
	sort.Slice(tombstones, func(i, j int) bool {
		return tombstones[i].Key < tombstones[j].Key
	})

	walRec := walRecord{
		Seq:                seq,
		Type:               walOpDeleteDeployment,
		DeleteDeploymentID: cmd.DeploymentID,
		Idempotencies:      tombstones,
	}
	return ApplyResult{Deployment: cloneDeployment(oldD)}, walRec, false, nil
}

func (e *StateEngine) prepareUpsertNamespace(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	if err := validateIdempotencyKey(cmd.IdempotencyKey); err != nil {
		return ApplyResult{}, walRecord{}, false, err
	}
	if cmd.Namespace == nil {
		return ApplyResult{}, walRecord{}, false, errors.New("upsert namespace command requires namespace")
	}
	next := domain.CloneNamespaceRecord(*cmd.Namespace)
	if err := domain.ValidateNamespaceRecord(next); err != nil {
		return ApplyResult{}, walRecord{}, false, err
	}
	if next.Name == domain.DefaultNamespace && next.Deleting {
		return ApplyResult{}, walRecord{}, false, ErrCannotDeleteDefaultNamespace
	}

	scopedKey := ""
	if cmd.IdempotencyKey != "" {
		scopedKey = namespaceMetaIdempotencyPrefix + cmd.IdempotencyKey
		if idem, ok := e.idempotency[scopedKey]; ok {
			if idem.Deleted {
				return ApplyResult{}, walRecord{}, false, ErrIdempotencyDeleted
			}
			if idem.SpecHash != cmd.SpecHash {
				return ApplyResult{}, walRecord{}, false, ErrIdempotencyConflict
			}
			existing, exists := e.namespaces[idem.ContainerID]
			if !exists {
				// 索引指向已清除命名空间时视同墓碑，防止重试意外复活。
				return ApplyResult{}, walRecord{}, false, ErrIdempotencyDeleted
			}
			return ApplyResult{Namespace: domain.CloneNamespaceRecord(existing), Replayed: true}, walRecord{}, true, nil
		}
	}

	// 创建入口拒绝覆盖已存在命名空间，防止并发创建或不同幂等键静默重置配额或 Deleting 标记。
	if _, exists := e.namespaces[next.Name]; exists {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: namespace %q already exists", ErrDuplicateName, next.Name)
	}

	now := cmd.Now.UTC()
	if next.Version == 0 {
		next.Version = 1
	}
	if next.CreatedAt.IsZero() {
		next.CreatedAt = now
	}
	if next.UpdatedAt.IsZero() {
		next.UpdatedAt = next.CreatedAt
	}

	walRec := walRecord{
		Seq:       seq,
		Type:      walOpUpsertNamespace,
		Namespace: ptrNamespace(domain.CloneNamespaceRecord(next)),
	}
	if scopedKey != "" {
		walRec.Idempotencies = []domain.IdempotencyRecord{{
			Key:         scopedKey,
			SpecHash:    cmd.SpecHash,
			ContainerID: next.Name,
			Deleted:     false,
			CreatedAt:   now,
		}}
	}
	return ApplyResult{Namespace: domain.CloneNamespaceRecord(next)}, walRec, false, nil
}

func (e *StateEngine) prepareUpdateNamespace(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	if cmd.Namespace == nil {
		return ApplyResult{}, walRecord{}, false, errors.New("update namespace command requires namespace")
	}
	next := domain.CloneNamespaceRecord(*cmd.Namespace)
	oldNS, ok := e.namespaces[next.Name]
	if !ok {
		return ApplyResult{}, walRecord{}, false, ErrNotFound
	}
	if oldNS.Version != cmd.ExpectedVersion {
		return ApplyResult{}, walRecord{}, false, ErrVersionConflict
	}
	if err := domain.ValidateNamespaceRecord(next); err != nil {
		return ApplyResult{}, walRecord{}, false, err
	}
	// 禁止将 default 标记为删除中，防止默认租户被软锁定无法继续创建工作负载。
	if next.Name == domain.DefaultNamespace && next.Deleting {
		return ApplyResult{}, walRecord{}, false, ErrCannotDeleteDefaultNamespace
	}

	next.Version = oldNS.Version + 1
	if next.UpdatedAt.Equal(oldNS.UpdatedAt) {
		next.UpdatedAt = cmd.Now.UTC()
	}

	walRec := walRecord{
		Seq:       seq,
		Type:      walOpUpsertNamespace,
		Namespace: ptrNamespace(domain.CloneNamespaceRecord(next)),
	}
	return ApplyResult{Namespace: domain.CloneNamespaceRecord(next)}, walRec, false, nil
}

func (e *StateEngine) prepareFinalizeDeleteNamespace(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	name := cmd.DeleteNamespaceName
	if name == domain.DefaultNamespace {
		return ApplyResult{}, walRecord{}, false, ErrCannotDeleteDefaultNamespace
	}
	oldNS, ok := e.namespaces[name]
	if !ok {
		return ApplyResult{}, walRecord{}, false, ErrNotFound
	}
	if oldNS.Version != cmd.ExpectedVersion {
		return ApplyResult{}, walRecord{}, false, ErrVersionConflict
	}

	var remainContainers []string
	for id, c := range e.containers {
		if domain.NormalizeNamespace(c.Namespace) == name {
			remainContainers = append(remainContainers, id)
		}
	}
	var remainDeployments []string
	for id, dep := range e.deployments {
		if domain.NormalizeNamespace(dep.Namespace) == name {
			remainDeployments = append(remainDeployments, id)
		}
	}
	var remainServices []string
	for id, svc := range e.services {
		if domain.NormalizeNamespace(svc.Namespace) == name {
			remainServices = append(remainServices, id)
		}
	}
	if len(remainContainers) > 0 || len(remainDeployments) > 0 || len(remainServices) > 0 {
		sort.Strings(remainContainers)
		sort.Strings(remainDeployments)
		sort.Strings(remainServices)
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: namespace=%s containers=%v deployments=%v services=%v",
			ErrNamespaceNotEmpty, name, remainContainers, remainDeployments, remainServices)
	}

	// 按排序 ID 收集本命名空间内残留的局部角色、绑定及 "ns::" 创建幂等键墓碑，保持 WAL 在多副本间字节一致。
	var delRoleIDs []string
	for id, r := range e.roles {
		if !r.IsClusterRole && domain.NormalizeNamespace(r.Namespace) == name {
			delRoleIDs = append(delRoleIDs, id)
		}
	}
	sort.Strings(delRoleIDs)

	var delBindingIDs []string
	for id, rb := range e.roleBindings {
		if !rb.IsClusterBinding && domain.NormalizeNamespace(rb.Namespace) == name {
			delBindingIDs = append(delBindingIDs, id)
		}
	}
	sort.Strings(delBindingIDs)

	var tombstones []domain.IdempotencyRecord
	for k, idem := range e.idempotency {
		if !idem.Deleted && strings.HasPrefix(k, namespaceMetaIdempotencyPrefix) && idem.ContainerID == name {
			idem.Deleted = true
			tombstones = append(tombstones, idem)
		}
	}
	sort.Slice(tombstones, func(i, j int) bool {
		return tombstones[i].Key < tombstones[j].Key
	})

	walRec := walRecord{
		Seq:                  seq,
		Type:                 walOpDeleteNamespace,
		DeleteNamespaceName:  name,
		DeleteRoleIDs:        delRoleIDs,
		DeleteRoleBindingIDs: delBindingIDs,
		Idempotencies:        tombstones,
	}
	return ApplyResult{Namespace: domain.CloneNamespaceRecord(oldNS)}, walRec, false, nil
}

func (e *StateEngine) prepareApplyRole(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	if cmd.Role == nil {
		return ApplyResult{}, walRecord{}, false, errors.New("apply role command requires role")
	}
	next := domain.NormalizeRoleRecord(*cmd.Role)
	if err := domain.ValidateRoleRecord(next); err != nil {
		return ApplyResult{}, walRecord{}, false, err
	}
	if !next.IsClusterRole {
		nsRec, ok := e.namespaces[next.Namespace]
		if !ok {
			return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: namespace %s", ErrNotFound, next.Namespace)
		}
		if nsRec.Deleting {
			return ApplyResult{}, walRecord{}, false, fmt.Errorf("namespace %s is deleting", next.Namespace)
		}
	}

	var existing domain.RoleRecord
	hasID := false
	if next.ID != "" {
		existing, hasID = e.roles[next.ID]
	}
	key := roleScopedKey(next)
	keyID, hasKey := e.roleIndex[key]
	// 显式指定的 ID 与既有 (isCluster, ns, name) 指向的主键不一致时拒绝静默覆盖，防止身份错位。
	if next.ID != "" && hasKey && keyID != next.ID {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: role %q conflicts with existing id %s", ErrDuplicateName, next.Name, keyID)
	}

	found := false
	if hasID {
		if existing.IsClusterRole != next.IsClusterRole || (!next.IsClusterRole && domain.NormalizeNamespace(existing.Namespace) != next.Namespace) {
			return ApplyResult{}, walRecord{}, false, errors.New("role scope and namespace are immutable")
		}
		found = true
	} else if hasKey {
		existing = e.roles[keyID]
		found = true
	}
	// 原子 CAS 校验：ExpectedVersion > 0 时要求目标存在且版本严格一致，
	// 防止并发删除后更新静默按 Version=1 复活角色或 Raft 切主期间绕过控制面预校验。
	if cmd.ExpectedVersion > 0 && (!found || existing.Version != cmd.ExpectedVersion) {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: role %q", ErrVersionConflict, next.Name)
	}

	now := cmd.Now.UTC()
	if found {
		next.ID = existing.ID
		next.Version = existing.Version + 1
		next.CreatedAt = existing.CreatedAt
		if next.CreatedAt.IsZero() {
			next.CreatedAt = now
		}
		if next.UpdatedAt.IsZero() || next.UpdatedAt.Equal(existing.UpdatedAt) {
			next.UpdatedAt = now
		}
	} else {
		if next.ID == "" {
			next.ID = deriveDeterministicRBACID(e.roles, next.IsClusterRole, next.Namespace, next.Name, "crole:", "role:", seq)
		}
		next.Version = 1
		if next.CreatedAt.IsZero() {
			next.CreatedAt = now
		}
		if next.UpdatedAt.IsZero() {
			next.UpdatedAt = next.CreatedAt
		}
	}

	walRec := walRecord{
		Seq:  seq,
		Type: walOpApplyRole,
		Role: ptrRole(domain.CloneRoleRecord(next)),
	}
	return ApplyResult{Role: domain.CloneRoleRecord(next)}, walRec, false, nil
}

func (e *StateEngine) prepareDeleteRole(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	oldR, ok := e.roles[cmd.DeleteRoleID]
	if !ok {
		return ApplyResult{}, walRecord{}, false, ErrNotFound
	}
	walRec := walRecord{
		Seq:          seq,
		Type:         walOpDeleteRole,
		DeleteRoleID: cmd.DeleteRoleID,
	}
	return ApplyResult{Role: domain.CloneRoleRecord(oldR)}, walRec, false, nil
}

func (e *StateEngine) prepareApplyRoleBinding(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	if cmd.RoleBinding == nil {
		return ApplyResult{}, walRecord{}, false, errors.New("apply role binding command requires role_binding")
	}
	next := domain.NormalizeRoleBindingRecord(*cmd.RoleBinding)
	if err := domain.ValidateRoleBindingRecord(next); err != nil {
		return ApplyResult{}, walRecord{}, false, err
	}
	if !next.IsClusterBinding {
		nsRec, ok := e.namespaces[next.Namespace]
		if !ok {
			return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: namespace %s", ErrNotFound, next.Namespace)
		}
		if nsRec.Deleting {
			return ApplyResult{}, walRecord{}, false, fmt.Errorf("namespace %s is deleting", next.Namespace)
		}
	}

	var existing domain.RoleBindingRecord
	hasID := false
	if next.ID != "" {
		existing, hasID = e.roleBindings[next.ID]
	}
	key := roleBindingScopedKey(next)
	keyID, hasKey := e.roleBindingIndex[key]
	// 显式指定的 ID 与既有 (isCluster, ns, name) 指向的主键不一致时拒绝静默覆盖，防止身份错位。
	if next.ID != "" && hasKey && keyID != next.ID {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: role binding %q conflicts with existing id %s", ErrDuplicateName, next.Name, keyID)
	}

	found := false
	if hasID {
		if existing.IsClusterBinding != next.IsClusterBinding || (!next.IsClusterBinding && domain.NormalizeNamespace(existing.Namespace) != next.Namespace) {
			return ApplyResult{}, walRecord{}, false, errors.New("role binding scope and namespace are immutable")
		}
		found = true
	} else if hasKey {
		existing = e.roleBindings[keyID]
		found = true
	}
	// 原子 CAS 校验：ExpectedVersion > 0 时要求目标存在且版本严格一致，
	// 防止并发删除后更新静默按 Version=1 复活绑定或 Raft 切主期间绕过控制面预校验。
	if cmd.ExpectedVersion > 0 && (!found || existing.Version != cmd.ExpectedVersion) {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: role binding %q", ErrVersionConflict, next.Name)
	}

	now := cmd.Now.UTC()
	if found {
		next.ID = existing.ID
		next.Version = existing.Version + 1
		next.CreatedAt = existing.CreatedAt
		if next.CreatedAt.IsZero() {
			next.CreatedAt = now
		}
		if next.UpdatedAt.IsZero() || next.UpdatedAt.Equal(existing.UpdatedAt) {
			next.UpdatedAt = now
		}
	} else {
		if next.ID == "" {
			next.ID = deriveDeterministicRBACID(e.roleBindings, next.IsClusterBinding, next.Namespace, next.Name, "crb:", "rb:", seq)
		}
		next.Version = 1
		if next.CreatedAt.IsZero() {
			next.CreatedAt = now
		}
		if next.UpdatedAt.IsZero() {
			next.UpdatedAt = next.CreatedAt
		}
	}

	walRec := walRecord{
		Seq:         seq,
		Type:        walOpApplyRoleBinding,
		RoleBinding: ptrRoleBinding(domain.CloneRoleBindingRecord(next)),
	}
	return ApplyResult{RoleBinding: domain.CloneRoleBindingRecord(next)}, walRec, false, nil
}

func (e *StateEngine) prepareDeleteRoleBinding(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	oldRB, ok := e.roleBindings[cmd.DeleteRoleBindingID]
	if !ok {
		return ApplyResult{}, walRecord{}, false, ErrNotFound
	}
	walRec := walRecord{
		Seq:                 seq,
		Type:                walOpDeleteRoleBinding,
		DeleteRoleBindingID: cmd.DeleteRoleBindingID,
	}
	return ApplyResult{RoleBinding: domain.CloneRoleBindingRecord(oldRB)}, walRec, false, nil
}

func (e *StateEngine) prepareCreateService(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	if err := validateIdempotencyKey(cmd.IdempotencyKey); err != nil {
		return ApplyResult{}, walRecord{}, false, err
	}
	if cmd.Service == nil {
		return ApplyResult{}, walRecord{}, false, errors.New("create service command requires service")
	}
	targetNS := domain.NormalizeNamespace(cmd.Service.Namespace)
	if err := domain.ValidateNamespaceName(targetNS); err != nil {
		return ApplyResult{}, walRecord{}, false, err
	}
	// 命名空间合法性、存在性与删除态检查先于幂等查表，阻止畸形命名空间探测其他租户分桶或让删除中租户继续重放。
	nsRec, ok := e.namespaces[targetNS]
	if !ok {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: namespace %s", ErrNotFound, targetNS)
	}
	if nsRec.Deleting {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("namespace %s is deleting", targetNS)
	}

	scopedKey := serviceIdempotencyKey(targetNS, cmd.IdempotencyKey)
	if cmd.IdempotencyKey != "" {
		if idem, ok := e.idempotency[scopedKey]; ok {
			if idem.Deleted {
				return ApplyResult{}, walRecord{}, false, ErrIdempotencyDeleted
			}
			existing, exists := e.services[idem.ContainerID]
			if exists && domain.NormalizeNamespace(existing.Namespace) != targetNS {
				return ApplyResult{}, walRecord{}, false, fmt.Errorf("idempotency key %q resolves to service %s in namespace %q, not %q",
					cmd.IdempotencyKey, existing.ID, domain.NormalizeNamespace(existing.Namespace), targetNS)
			}
			if idem.SpecHash != cmd.SpecHash {
				return ApplyResult{}, walRecord{}, false, ErrIdempotencyConflict
			}
			if !exists {
				return ApplyResult{}, walRecord{}, false, ErrIdempotencyDeleted
			}
			// 幂等重放必须在 ClusterIP 分配之前短路返回既有记录，避免重复消耗虚拟 IP。
			return ApplyResult{Service: domain.CloneServiceRecord(existing), Replayed: true}, walRecord{}, true, nil
		}
	}

	if err := domain.ValidateServiceRecord(*cmd.Service); err != nil {
		return ApplyResult{}, walRecord{}, false, err
	}
	next := domain.NormalizeServiceRecord(*cmd.Service)
	next.Namespace = targetNS
	if next.ID == "" {
		return ApplyResult{}, walRecord{}, false, errors.New("service id must not be empty")
	}
	if _, exists := e.services[next.ID]; exists {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("service %s already exists", next.ID)
	}
	if _, exists := e.serviceNames[serviceNameKey(next.Namespace, next.Name)]; exists {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: service %s/%s already exists", ErrDuplicateName, next.Namespace, next.Name)
	}

	// 确定性 ClusterIP 分配：空串走顺序 IPAM 并固化写入 walRec.Service 供回放复用；
	// "None" 表示 Headless Service，不占 IP 池；显式指定则校验位于可用主机区间 [2, totalHosts-2] 且未被占用。
	switch next.ClusterIP {
	case "":
		ip, err := e.allocateClusterIP()
		if err != nil {
			return ApplyResult{}, walRecord{}, false, err
		}
		next.ClusterIP = ip
	case domain.ClusterIPNone:
	default:
		if err := e.validateExplicitClusterIP(next.ClusterIP); err != nil {
			return ApplyResult{}, walRecord{}, false, err
		}
	}

	now := cmd.Now.UTC()
	if next.Version == 0 {
		next.Version = 1
	}
	if next.CreatedAt.IsZero() {
		next.CreatedAt = now
	}
	if next.UpdatedAt.IsZero() {
		next.UpdatedAt = next.CreatedAt
	}

	walRec := walRecord{
		Seq:     seq,
		Type:    walOpCreateService,
		Service: ptrService(domain.CloneServiceRecord(next)),
	}
	if cmd.IdempotencyKey != "" {
		walRec.Idempotencies = []domain.IdempotencyRecord{{
			Key:         scopedKey,
			SpecHash:    cmd.SpecHash,
			ContainerID: next.ID,
			Deleted:     false,
			CreatedAt:   now,
		}}
	}
	return ApplyResult{Service: domain.CloneServiceRecord(next)}, walRec, false, nil
}

func (e *StateEngine) prepareUpdateService(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	oldS, ok := e.services[cmd.ServiceID]
	if !ok {
		return ApplyResult{}, walRecord{}, false, ErrNotFound
	}
	if oldS.Version != cmd.ExpectedVersion {
		return ApplyResult{}, walRecord{}, false, ErrVersionConflict
	}
	if cmd.Service == nil {
		return ApplyResult{}, walRecord{}, false, errors.New("update service command requires service")
	}

	rawNext := domain.CloneServiceRecord(*cmd.Service)
	// Name、Namespace 与 ClusterIP 构成服务稳定 DNS 与虚 IP 身份，禁止原地修改；
	// 删除过渡期（Deleting=true）仍保留原 ClusterIP，直到 FinalizeDeleteService 原子回收。
	if rawNext.ID != oldS.ID {
		return ApplyResult{}, walRecord{}, false, errors.New("service id is immutable")
	}
	if domain.NormalizeNamespace(rawNext.Namespace) != domain.NormalizeNamespace(oldS.Namespace) {
		return ApplyResult{}, walRecord{}, false, errors.New("service namespace is immutable")
	}
	if rawNext.Name != oldS.Name {
		return ApplyResult{}, walRecord{}, false, errors.New("service name is immutable")
	}
	if rawNext.ClusterIP != oldS.ClusterIP {
		return ApplyResult{}, walRecord{}, false, errors.New("service cluster_ip is immutable")
	}
	if err := domain.ValidateServiceRecord(rawNext); err != nil {
		return ApplyResult{}, walRecord{}, false, err
	}

	nextS := domain.NormalizeServiceRecord(rawNext)
	nextS.Namespace = domain.NormalizeNamespace(oldS.Namespace)
	nextS.ClusterIP = oldS.ClusterIP
	nextS.Version = oldS.Version + 1
	if nextS.UpdatedAt.IsZero() || nextS.UpdatedAt.Equal(oldS.UpdatedAt) {
		nextS.UpdatedAt = cmd.Now.UTC()
	}

	walRec := walRecord{
		Seq:     seq,
		Type:    walOpUpdateService,
		Service: ptrService(domain.CloneServiceRecord(nextS)),
	}
	return ApplyResult{Service: domain.CloneServiceRecord(nextS)}, walRec, false, nil
}

func (e *StateEngine) prepareFinalizeDeleteService(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	oldS, ok := e.services[cmd.ServiceID]
	if !ok {
		return ApplyResult{}, walRecord{}, false, ErrNotFound
	}
	if oldS.Version != cmd.ExpectedVersion {
		return ApplyResult{}, walRecord{}, false, ErrVersionConflict
	}

	// 仅墓碑化当前 Service 所属命名空间的 "svc:" / "ns:<ns>:svc:" 幂等键，并按 Key 排序保证多副本 WAL 字节一致。
	var tombstones []domain.IdempotencyRecord
	for _, idem := range e.idempotency {
		if serviceIdempotencyKeyInScope(idem.Key, oldS.Namespace) && idem.ContainerID == cmd.ServiceID && !idem.Deleted {
			idem.Deleted = true
			tombstones = append(tombstones, idem)
		}
	}
	sort.Slice(tombstones, func(i, j int) bool {
		return tombstones[i].Key < tombstones[j].Key
	})

	walRec := walRecord{
		Seq:             seq,
		Type:            walOpDeleteService,
		DeleteServiceID: cmd.ServiceID,
		Idempotencies:   tombstones,
	}
	return ApplyResult{Service: domain.CloneServiceRecord(oldS)}, walRec, false, nil
}

func (e *StateEngine) prepareUpsertEndpoints(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	if cmd.Endpoints == nil {
		return ApplyResult{}, walRecord{}, false, errors.New("upsert endpoints command requires endpoints")
	}
	next := normalizeEndpointsRecord(*cmd.Endpoints)
	next.ServiceID = strings.TrimSpace(next.ServiceID)
	svc, ok := e.services[next.ServiceID]
	if !ok {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: service %s", ErrNotFound, next.ServiceID)
	}

	oldEP, exists := e.endpoints[next.ServiceID]
	if cmd.ExpectedVersion > 0 && (!exists || oldEP.Version != cmd.ExpectedVersion) {
		return ApplyResult{}, walRecord{}, false, fmt.Errorf("%w: endpoints for service %s", ErrVersionConflict, next.ServiceID)
	}

	// 强制对齐所属 Service 的 Namespace 与 Name，防止控制面/调用方误写导致端点索引错位。
	next.Namespace = domain.NormalizeNamespace(svc.Namespace)
	next.Name = svc.Name
	if exists {
		next.Version = oldEP.Version + 1
	} else {
		next.Version = 1
	}
	if next.UpdatedAt.IsZero() || (exists && next.UpdatedAt.Equal(oldEP.UpdatedAt)) {
		next.UpdatedAt = cmd.Now.UTC()
	}

	walRec := walRecord{
		Seq:       seq,
		Type:      walOpUpsertEndpoints,
		Endpoints: ptrEndpoints(domain.CloneEndpointsRecord(next)),
	}
	return ApplyResult{Endpoints: domain.CloneEndpointsRecord(next)}, walRec, false, nil
}

// allocateClusterIP 按递增主机偏移量从 [2, totalHosts-2] 中选取首个空闲 IPv4。
// 跳过偏移 0（网络地址）、1（保留/网关地址）和 totalHosts-1（广播地址），保证多副本与回放分配完全确定。
func (e *StateEngine) allocateClusterIP() (string, error) {
	for offset := uint32(2); offset <= e.serviceTotalHosts-2; offset++ {
		candidate := uint32ToIPv4(e.serviceBaseUint32 + offset)
		if _, taken := e.serviceClusterIPs[candidate]; !taken {
			return candidate, nil
		}
	}
	return "", ErrClusterIPExhausted
}

func (e *StateEngine) validateExplicitClusterIP(ipStr string) error {
	if strings.Contains(ipStr, ":") || ipStr != strings.TrimSpace(ipStr) {
		return fmt.Errorf("%w: invalid cluster ip %q", ErrClusterIPConflict, ipStr)
	}
	ip := net.ParseIP(ipStr)
	if ip == nil {
		return fmt.Errorf("%w: invalid cluster ip %q", ErrClusterIPConflict, ipStr)
	}
	ip4 := ip.To4()
	if ip4 == nil || !e.serviceNet.Contains(ip4) {
		return fmt.Errorf("%w: cluster ip %q out of service cidr %s", ErrClusterIPConflict, ipStr, e.serviceNet.String())
	}
	addr := binary.BigEndian.Uint32(ip4)
	offset := addr - e.serviceBaseUint32
	if offset < 2 || offset > e.serviceTotalHosts-2 {
		return fmt.Errorf("%w: cluster ip %q is reserved in service cidr %s", ErrClusterIPConflict, ipStr, e.serviceNet.String())
	}
	canonical := ip4.String()
	if _, taken := e.serviceClusterIPs[canonical]; taken {
		return fmt.Errorf("%w: cluster ip %q already allocated", ErrClusterIPConflict, canonical)
	}
	return nil
}

func uint32ToIPv4(v uint32) string {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], v)
	return net.IPv4(b[0], b[1], b[2], b[3]).String()
}

func (e *StateEngine) prepareAppendEvent(seq uint64, cmd Command) (ApplyResult, walRecord, bool, error) {
	if cmd.Event == nil {
		return ApplyResult{}, walRecord{}, false, errors.New("append event command requires event")
	}

	next := cloneEvent(*cmd.Event)
	next.Seq = e.eventSeq + 1
	if next.ID == "" {
		next.ID = fmt.Sprintf("ev-%d", next.Seq)
	}
	if next.Timestamp.IsZero() {
		next.Timestamp = cmd.Now.UTC()
	}
	if next.Type == "" {
		// 未显式指定严重级别时默认归为 Normal，避免空枚举值污染展示与过滤。
		next.Type = domain.EventNormal
	}

	walRec := walRecord{
		Seq:   seq,
		Type:  walOpAppendEvent,
		Event: ptrEvent(cloneEvent(next)),
	}
	return ApplyResult{Event: cloneEvent(next)}, walRec, false, nil
}

// trimEvents 在超出 maxEvents 时淘汰最旧头部事件并拷贝至新切片，
// 避免长期只前移切片头指针导致旧底层数组无法被 GC 回收。
func (e *StateEngine) trimEvents() {
	if len(e.events) <= e.maxEvents {
		return
	}
	excess := len(e.events) - e.maxEvents
	trimmed := make([]domain.EventRecord, e.maxEvents)
	copy(trimmed, e.events[excess:])
	e.events = trimmed
}

// reconcileNodesForContainerChange 根据变更前后的 ContainerRecord 计算并校验关联节点的资源与端口变更。
func (e *StateEngine) reconcileNodesForContainerChange(oldC, nextC domain.ContainerRecord) ([]domain.NodeRecord, error) {
	oldHeld := containerHeldResources(oldC)
	newHeld := containerHeldResources(nextC)

	var modified []domain.NodeRecord
	if oldC.NodeID != nextC.NodeID {
		if oldC.NodeID != "" {
			if oldNode, exists := e.nodes[oldC.NodeID]; exists {
				nextOld := cloneNode(oldNode)
				nextOld.Allocated = nextOld.Allocated.Sub(oldHeld)
				removePortsByOwner(nextOld.AllocatedPorts, oldC.ID)
				nextOld.Version++
				modified = append(modified, nextOld)
			}
		}
		if nextC.NodeID != "" {
			newNode, exists := e.nodes[nextC.NodeID]
			if !exists {
				return nil, fmt.Errorf("%w: target node %s", ErrNotFound, nextC.NodeID)
			}
			nextNew := cloneNode(newNode)
			if !domain.ResourceFits(nextNew.Capacity, nextNew.Allocated, newHeld) {
				return nil, fmt.Errorf("%w: node=%s container=%s", ErrInsufficientResource, nextC.NodeID, nextC.ID)
			}
			if isContainerActiveState(nextC.ActualState) {
				if err := reservePorts(&nextNew, nextC.ID, desiredActivePorts(nextC)); err != nil {
					return nil, err
				}
			}
			nextNew.Allocated = nextNew.Allocated.Add(newHeld)
			nextNew.Version++
			modified = append(modified, nextNew)
		}
		return modified, nil
	}

	if nextC.NodeID == "" {
		return nil, nil
	}
	node, exists := e.nodes[nextC.NodeID]
	if !exists {
		return nil, nil
	}

	nextNode := cloneNode(node)
	changed := false
	if oldHeld != newHeld {
		released := nextNode.Allocated.Sub(oldHeld)
		// 仅当某维度预占量较变更前增大时校验容量，避免纯释放或元数据更新被历史超卖阻断。
		if newHeld.CPUMillis > oldHeld.CPUMillis ||
			newHeld.MemoryMB > oldHeld.MemoryMB ||
			newHeld.DiskMB > oldHeld.DiskMB {
			if !domain.ResourceFits(nextNode.Capacity, released, newHeld) {
				return nil, fmt.Errorf("%w: node=%s container=%s", ErrInsufficientResource, nextC.NodeID, nextC.ID)
			}
		}
		nextNode.Allocated = released.Add(newHeld)
		changed = true
	}

	if isContainerActiveState(nextC.ActualState) {
		portChanged, err := syncPortsForOwner(&nextNode, nextC.ID, desiredActivePorts(nextC))
		if err != nil {
			return nil, err
		}
		if portChanged {
			changed = true
		}
	} else {
		if removePortsByOwner(nextNode.AllocatedPorts, nextC.ID) {
			changed = true
		}
	}

	if !changed {
		return nil, nil
	}
	nextNode.Version++
	return []domain.NodeRecord{nextNode}, nil
}

// containerHeldResources 定义容器在其绑定节点上的资源预占口径，是全部资源加减的唯一真相来源：
//   - 未绑定节点或 Pending：0；
//   - Stopped / Failed 终态：仅保留 DiskMB，释放 CPU 与内存；
//   - 其余活跃状态（Scheduled/Starting/Running/Stopping）：持有全部三维资源。
func containerHeldResources(c domain.ContainerRecord) domain.ResourceSpec {
	if c.NodeID == "" || c.ActualState == domain.ActualPending {
		return domain.ResourceSpec{}
	}
	if c.ActualState == domain.ActualStopped || c.ActualState == domain.ActualFailed {
		return domain.ResourceSpec{DiskMB: c.Spec.Resources.DiskMB}
	}
	return c.Spec.Resources
}

func isContainerActiveState(state domain.ActualState) bool {
	return state != domain.ActualPending && state != domain.ActualStopped && state != domain.ActualFailed
}

func staticHostPorts(ports []domain.PortMapping) []int32 {
	var out []int32
	for _, p := range ports {
		if p.HostPort > 0 {
			out = append(out, p.HostPort)
		}
	}
	return out
}

// desiredActivePorts 汇总活跃容器需要占用的宿主机端口：静态声明端口与 Agent 上报的动态端口并集。
func desiredActivePorts(c domain.ContainerRecord) []int32 {
	out := staticHostPorts(c.Spec.Ports)
	for _, p := range c.AssignedPorts {
		if p.HostPort > 0 {
			out = append(out, p.HostPort)
		}
	}
	return out
}

// reservePorts 为容器原子校验并登记一组端口；若同一容器内出现重复端口或已被其他容器占用则返回 ErrPortConflict。
func reservePorts(node *domain.NodeRecord, ownerID string, ports []int32) error {
	if len(ports) == 0 {
		return nil
	}
	seen := make(map[int32]struct{}, len(ports))
	for _, port := range ports {
		if _, dup := seen[port]; dup {
			return fmt.Errorf("%w: duplicate host port %d for container %s", ErrPortConflict, port, ownerID)
		}
		seen[port] = struct{}{}
		if holder, taken := node.AllocatedPorts[port]; taken && holder != ownerID {
			return fmt.Errorf("%w: node=%s port=%d owned_by=%s requested_by=%s",
				ErrPortConflict, node.ID, port, holder, ownerID)
		}
	}
	if node.AllocatedPorts == nil {
		node.AllocatedPorts = make(map[int32]string, len(ports))
	}
	for _, port := range ports {
		node.AllocatedPorts[port] = ownerID
	}
	return nil
}

// syncPortsForOwner 将节点上归属 ownerID 的端口集合精确对账至 desiredPorts，返回是否发生实际变更。
func syncPortsForOwner(node *domain.NodeRecord, ownerID string, desiredPorts []int32) (bool, error) {
	desiredSet := make(map[int32]struct{}, len(desiredPorts))
	for _, port := range desiredPorts {
		if holder, taken := node.AllocatedPorts[port]; taken && holder != ownerID {
			return false, fmt.Errorf("%w: node=%s port=%d owned_by=%s requested_by=%s",
				ErrPortConflict, node.ID, port, holder, ownerID)
		}
		desiredSet[port] = struct{}{}
	}

	changed := false
	for port, holder := range node.AllocatedPorts {
		if holder != ownerID {
			continue
		}
		if _, keep := desiredSet[port]; !keep {
			delete(node.AllocatedPorts, port)
			changed = true
		}
	}
	if len(desiredSet) > 0 && node.AllocatedPorts == nil {
		node.AllocatedPorts = make(map[int32]string, len(desiredSet))
	}
	for port := range desiredSet {
		if node.AllocatedPorts[port] != ownerID {
			node.AllocatedPorts[port] = ownerID
			changed = true
		}
	}
	return changed, nil
}

// removePortsByOwner 释放节点上所有归属 ownerID 的宿主机端口，返回是否实际移除了条目。
func removePortsByOwner(allocatedPorts map[int32]string, ownerID string) bool {
	if len(allocatedPorts) == 0 {
		return false
	}
	removed := false
	for port, holder := range allocatedPorts {
		if holder == ownerID {
			delete(allocatedPorts, port)
			removed = true
		}
	}
	return removed
}

func normalizePorts(ports []domain.PortMapping) []domain.PortMapping {
	if len(ports) == 0 {
		return nil
	}
	out := make([]domain.PortMapping, len(ports))
	for i, p := range ports {
		out[i] = p.Normalized()
	}
	return out
}

func ptrContainer(c domain.ContainerRecord) *domain.ContainerRecord {
	return &c
}

func ptrDeployment(d domain.DeploymentRecord) *domain.DeploymentRecord {
	return &d
}

func ptrNamespace(ns domain.NamespaceRecord) *domain.NamespaceRecord {
	return &ns
}

func ptrRole(r domain.RoleRecord) *domain.RoleRecord {
	return &r
}

func ptrRoleBinding(rb domain.RoleBindingRecord) *domain.RoleBindingRecord {
	return &rb
}

func ptrService(svc domain.ServiceRecord) *domain.ServiceRecord {
	return &svc
}

func ptrEndpoints(ep domain.EndpointsRecord) *domain.EndpointsRecord {
	return &ep
}

func ptrEvent(ev domain.EventRecord) *domain.EventRecord {
	return &ev
}

func defaultNamespaceRecord() domain.NamespaceRecord {
	return domain.NamespaceRecord{
		Name:    domain.DefaultNamespace,
		Version: 1,
	}
}

func deploymentNameKey(ns, name string) string {
	return domain.NormalizeNamespace(ns) + "/" + name
}

func serviceNameKey(ns, name string) string {
	return domain.NormalizeNamespace(ns) + "/" + name
}

// normalizeEndpointsRecord 执行深拷贝、命名空间归一化，并将空的地址切片统一转换为非 nil []EndpointAddress{}，
// 确保 JSON 序列化输出稳定的 [] 而非 null。
func normalizeEndpointsRecord(ep domain.EndpointsRecord) domain.EndpointsRecord {
	out := domain.CloneEndpointsRecord(ep)
	out.Namespace = domain.NormalizeNamespace(out.Namespace)
	if out.ReadyAddresses == nil {
		out.ReadyAddresses = []domain.EndpointAddress{}
	}
	if out.NotReadyAddresses == nil {
		out.NotReadyAddresses = []domain.EndpointAddress{}
	}
	return out
}

// validateIdempotencyKey 拦截内部保留分桶前缀，防止直连 StateEngine/Store 的调用方伪造跨命名空间或跨资源类型的幂等键。
func validateIdempotencyKey(key string) error {
	if strings.HasPrefix(key, namespaceIdempotencyPrefix) ||
		strings.HasPrefix(key, deploymentIdempotencyPrefix) ||
		strings.HasPrefix(key, serviceIdempotencyPrefix) {
		return fmt.Errorf("idempotency key must not start with reserved prefix %q, %q or %q",
			namespaceIdempotencyPrefix, deploymentIdempotencyPrefix, serviceIdempotencyPrefix)
	}
	return nil
}

func containerIdempotencyKey(ns, key string) string {
	if key == "" {
		return ""
	}
	norm := domain.NormalizeNamespace(ns)
	if norm == domain.DefaultNamespace {
		return key
	}
	return namespaceIdempotencyPrefix + norm + ":" + key
}

func deploymentIdempotencyKey(ns, key string) string {
	if key == "" {
		return ""
	}
	norm := domain.NormalizeNamespace(ns)
	if norm == domain.DefaultNamespace {
		return deploymentIdempotencyPrefix + key
	}
	return namespaceIdempotencyPrefix + norm + ":" + deploymentIdempotencyPrefix + key
}

// serviceIdempotencyKey 将 default 命名空间服务幂等键隔离在 "svc:" 前缀，
// 非 default 命名空间隔离在 "ns:<ns>:svc:" 前缀，与容器、部署及命名空间自身幂等键互不碰撞。
func serviceIdempotencyKey(ns, key string) string {
	if key == "" {
		return ""
	}
	norm := domain.NormalizeNamespace(ns)
	if norm == domain.DefaultNamespace {
		return serviceIdempotencyPrefix + key
	}
	return namespaceIdempotencyPrefix + norm + ":" + serviceIdempotencyPrefix + key
}

// idempotencyKeyInScope 精确判断幂等键是否归属指定 (namespace, isDeployment) 分桶，
// 明确排除 "svc:" / "ns:<ns>:svc:" / "ns::"，防止删除或回滚操作误触 Service、命名空间或其他租户的键。
func idempotencyKeyInScope(key, ns string, isDeployment bool) bool {
	norm := domain.NormalizeNamespace(ns)
	if norm == domain.DefaultNamespace {
		if isDeployment {
			return strings.HasPrefix(key, deploymentIdempotencyPrefix)
		}
		return !strings.HasPrefix(key, deploymentIdempotencyPrefix) &&
			!strings.HasPrefix(key, serviceIdempotencyPrefix) &&
			!strings.HasPrefix(key, namespaceIdempotencyPrefix)
	}
	ctrPrefix := namespaceIdempotencyPrefix + norm + ":"
	depPrefix := ctrPrefix + deploymentIdempotencyPrefix
	svcPrefix := ctrPrefix + serviceIdempotencyPrefix
	if isDeployment {
		return strings.HasPrefix(key, depPrefix)
	}
	return strings.HasPrefix(key, ctrPrefix) &&
		!strings.HasPrefix(key, depPrefix) &&
		!strings.HasPrefix(key, svcPrefix) &&
		!strings.HasPrefix(key, namespaceMetaIdempotencyPrefix)
}

// serviceIdempotencyKeyInScope 精确匹配指定命名空间的 Service 幂等键分桶，供删除墓碑化使用。
func serviceIdempotencyKeyInScope(key, ns string) bool {
	norm := domain.NormalizeNamespace(ns)
	if norm == domain.DefaultNamespace {
		return strings.HasPrefix(key, serviceIdempotencyPrefix)
	}
	return strings.HasPrefix(key, namespaceIdempotencyPrefix+norm+":"+serviceIdempotencyPrefix)
}

// saturatingAddInt64 执行防溢出饱和加法，避免多个超大容器累计资源回绕为负数而绕过配额校验。
func saturatingAddInt64(a, b int64) int64 {
	if b > 0 && a > math.MaxInt64-b {
		return math.MaxInt64
	}
	if b < 0 && a < math.MinInt64-b {
		return math.MinInt64
	}
	return a + b
}

func saturatingAddResourceSpec(a, b domain.ResourceSpec) domain.ResourceSpec {
	return domain.ResourceSpec{
		CPUMillis: saturatingAddInt64(a.CPUMillis, b.CPUMillis),
		MemoryMB:  saturatingAddInt64(a.MemoryMB, b.MemoryMB),
		DiskMB:    saturatingAddInt64(a.DiskMB, b.DiskMB),
	}
}

// computeNamespaceCreateHash 计算命名空间创建规格的确定性 SHA256 哈希，
// 显式按字典序排序 Labels 键并将空 map 与 nil 视为等价，确保幂等重试跨副本一致。
func computeNamespaceCreateHash(ns domain.NamespaceRecord) (string, error) {
	type labelKV struct {
		Key   string `json:"key"`
		Value string `json:"value"`
	}
	var labels []labelKV
	if len(ns.Labels) > 0 {
		keys := make([]string, 0, len(ns.Labels))
		for k := range ns.Labels {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		labels = make([]labelKV, len(keys))
		for i, k := range keys {
			labels[i] = labelKV{Key: k, Value: ns.Labels[k]}
		}
	}
	payload := struct {
		Name      string                    `json:"name"`
		Labels    []labelKV                 `json:"labels,omitempty"`
		HardQuota *domain.ResourceQuotaSpec `json:"hard_quota,omitempty"`
	}{
		Name:      ns.Name,
		Labels:    labels,
		HardQuota: ns.HardQuota,
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("marshal namespace hash payload: %w", err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// exceedsResourceQuota 以防溢出减法校验新增容器资源是否突破硬配额；quota 维度为 0 表示不限制。
func exceedsResourceQuota(used, req domain.ResourceSpec, q domain.ResourceQuotaSpec) (string, bool) {
	if q.CPUMillis > 0 && (used.CPUMillis > q.CPUMillis || req.CPUMillis > q.CPUMillis-used.CPUMillis) {
		return "cpu_millis", true
	}
	if q.MemoryMB > 0 && (used.MemoryMB > q.MemoryMB || req.MemoryMB > q.MemoryMB-used.MemoryMB) {
		return "memory_mb", true
	}
	if q.DiskMB > 0 && (used.DiskMB > q.DiskMB || req.DiskMB > q.DiskMB-used.DiskMB) {
		return "disk_mb", true
	}
	return "", false
}

func roleScopedKey(r domain.RoleRecord) rbacScopedKey {
	if r.IsClusterRole {
		return rbacScopedKey{isCluster: true, name: r.Name}
	}
	return rbacScopedKey{isCluster: false, namespace: domain.NormalizeNamespace(r.Namespace), name: r.Name}
}

func roleBindingScopedKey(rb domain.RoleBindingRecord) rbacScopedKey {
	if rb.IsClusterBinding {
		return rbacScopedKey{isCluster: true, name: rb.Name}
	}
	return rbacScopedKey{isCluster: false, namespace: domain.NormalizeNamespace(rb.Namespace), name: rb.Name}
}

// deriveDeterministicRBACID 在调用方未指定 ID 时生成跨 Raft 副本完全一致的确定性主键；
// 仅当目标基础 ID 已被改名后的历史记录占用时才追加当前日志序号消歧。
func deriveDeterministicRBACID[V any](existing map[string]V, isCluster bool, ns, name, clusterPrefix, nsPrefix string, seq uint64) string {
	id := clusterPrefix + name
	if !isCluster {
		id = nsPrefix + ns + ":" + name
	}
	if _, taken := existing[id]; taken {
		return fmt.Sprintf("%s-%d", id, seq)
	}
	return id
}

func (e *StateEngine) deleteRoleByID(id string) {
	prev, exists := e.roles[id]
	if !exists {
		return
	}
	key := roleScopedKey(prev)
	if e.roleIndex[key] == prev.ID {
		delete(e.roleIndex, key)
	}
	delete(e.roles, id)
}

func (e *StateEngine) deleteRoleBindingByID(id string) {
	prev, exists := e.roleBindings[id]
	if !exists {
		return
	}
	key := roleBindingScopedKey(prev)
	if e.roleBindingIndex[key] == prev.ID {
		delete(e.roleBindingIndex, key)
	}
	delete(e.roleBindings, id)
}

func matchEvent(ev domain.EventRecord, filter EventFilter) bool {
	// Namespace 过滤采用精确匹配，防止空 Namespace 的集群/节点事件泄漏进租户（含 default）视图。
	if filter.Namespace != "" && ev.Namespace != filter.Namespace {
		return false
	}
	if filter.ResourceKind != "" && ev.ResourceKind != filter.ResourceKind {
		return false
	}
	if filter.ResourceID != "" && ev.ResourceID != filter.ResourceID {
		return false
	}
	if filter.NodeID != "" && ev.NodeID != filter.NodeID {
		return false
	}
	if filter.Reason != "" && ev.Reason != filter.Reason {
		return false
	}
	return true
}

// cloneEvent 当前 EventRecord 仅包含值类型字段，独立封装以保持与 cloneNode/cloneContainer 一致的隔离契约。
func cloneEvent(ev domain.EventRecord) domain.EventRecord {
	return ev
}

func cloneEventsSlice(src []domain.EventRecord) []domain.EventRecord {
	if len(src) == 0 {
		return nil
	}
	out := make([]domain.EventRecord, len(src))
	copy(out, src)
	return out
}

func cloneNode(n domain.NodeRecord) domain.NodeRecord {
	out := n
	if n.AllocatedPorts != nil {
		out.AllocatedPorts = make(map[int32]string, len(n.AllocatedPorts))
		for k, v := range n.AllocatedPorts {
			out.AllocatedPorts[k] = v
		}
	}
	if n.Labels != nil {
		out.Labels = make(map[string]string, len(n.Labels))
		for k, v := range n.Labels {
			out.Labels[k] = v
		}
	}
	out.Taints = domain.CloneTaints(n.Taints)
	return out
}

func cloneDeployment(d domain.DeploymentRecord) domain.DeploymentRecord {
	return domain.CloneDeploymentRecord(d)
}

func cloneContainer(c domain.ContainerRecord) domain.ContainerRecord {
	out := c
	if c.Spec.Command != nil {
		out.Spec.Command = append([]string(nil), c.Spec.Command...)
	}
	if c.Spec.Args != nil {
		out.Spec.Args = append([]string(nil), c.Spec.Args...)
	}
	if c.Spec.Env != nil {
		out.Spec.Env = make(map[string]string, len(c.Spec.Env))
		for k, v := range c.Spec.Env {
			out.Spec.Env[k] = v
		}
	}
	if c.Spec.Ports != nil {
		out.Spec.Ports = append([]domain.PortMapping(nil), c.Spec.Ports...)
	}
	if c.Spec.NodeSelector != nil {
		out.Spec.NodeSelector = make(map[string]string, len(c.Spec.NodeSelector))
		for k, v := range c.Spec.NodeSelector {
			out.Spec.NodeSelector[k] = v
		}
	}
	if c.Spec.Volumes != nil {
		out.Spec.Volumes = append([]domain.VolumeMount(nil), c.Spec.Volumes...)
	}
	if c.Spec.Security != nil {
		out.Spec.Security = cloneSecuritySpec(c.Spec.Security)
	}
	if c.Spec.Labels != nil {
		out.Spec.Labels = make(map[string]string, len(c.Spec.Labels))
		for k, v := range c.Spec.Labels {
			out.Spec.Labels[k] = v
		}
	}
	out.Spec.Affinity = domain.CloneAffinitySpec(c.Spec.Affinity)
	out.Spec.Tolerations = domain.CloneTolerations(c.Spec.Tolerations)
	if c.AssignedPorts != nil {
		out.AssignedPorts = append([]domain.PortMapping(nil), c.AssignedPorts...)
	}
	out.TaintEvictAfter = cloneTimePtr(c.TaintEvictAfter)
	out.LastEvictedAt = cloneTimePtr(c.LastEvictedAt)
	return out
}

func cloneTimePtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	v := *t
	return &v
}

// cloneSecuritySpec 执行无损深拷贝（不调用 Normalized 改写原始大小写/空白），
// 确保 CreateContainer/AssignContainer/快照导入导出之间的指针与切片完全隔离。
func cloneSecuritySpec(in *domain.SecuritySpec) *domain.SecuritySpec {
	if in == nil {
		return nil
	}
	out := *in
	if in.NoNewPrivs != nil {
		v := *in.NoNewPrivs
		out.NoNewPrivs = &v
	}
	if in.CapDrop != nil {
		out.CapDrop = append([]string(nil), in.CapDrop...)
	}
	if in.CapAdd != nil {
		out.CapAdd = append([]string(nil), in.CapAdd...)
	}
	return &out
}
