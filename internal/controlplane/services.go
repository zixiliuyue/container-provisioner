package controlplane

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"hash/fnv"
	"log"
	"net"
	"sort"
	"strings"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"github.com/zixiliuyue/container-provisioner/internal/store"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// serviceCreateHashPayload 覆盖归一化后的 Service 核心创建参数，
// 确保幂等重放时等价默认值/空 Selector（nil 与 {}）得到相同指纹，而任一实质参数变更均触发冲突。
type serviceCreateHashPayload struct {
	Namespace       string               `json:"namespace"`
	Name            string               `json:"name"`
	ClusterIP       string               `json:"cluster_ip,omitempty"`
	Ports           []domain.ServicePort `json:"ports"`
	Selector        map[string]string    `json:"selector,omitempty"`
	SessionAffinity string               `json:"session_affinity"`
}

// SnapshotServices 返回本地状态机视图下的全部 Service 副本（按 ID 升序），不触发 Raft 读屏障。
// 供进程内只读 Web UI 在 Leader/Follower 上无阻塞展示已复制状态。
func (s *Server) SnapshotServices() []domain.ServiceRecord {
	return s.store.ListServices(store.ServiceFilter{})
}

// SnapshotEndpoints 返回本地状态机视图下的全部 Endpoints 副本（按 ServiceID 升序），不触发 Raft 读屏障。
func (s *Server) SnapshotEndpoints() []domain.EndpointsRecord {
	return s.store.ListEndpoints(store.ServiceFilter{})
}

// CreateService 校验并创建 Service 记录，按确定性 IPAM 分配/校验 ClusterIP，并登记 "svc:" 幂等分桶。
func (s *Server) CreateService(ctx context.Context, req *apiv1.CreateServiceReq) (*apiv1.ServiceResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request must not be nil")
	}
	ns, err := validateExplicitNamespace(req.Namespace)
	if err != nil {
		return nil, err
	}
	if _, err := s.authorizeRequest(ctx, domain.VerbCreate, domain.ResourceServices, ns, req.Name); err != nil {
		return nil, err
	}
	if isReservedIdempotencyPrefix(req.IdempotencyKey) {
		return nil, status.Error(codes.InvalidArgument, "idempotency_key must not start with reserved prefix \"dep:\", \"ns:\" or \"svc:\"")
	}

	rawSvc := domain.ServiceRecord{
		Namespace:       ns,
		Name:            req.Name,
		ClusterIP:       req.ClusterIP,
		Ports:           cloneServicePorts(req.Ports),
		Selector:        cloneStringMap(req.Selector),
		SessionAffinity: req.SessionAffinity,
	}
	// 先校验原始入参再归一化，避免空白填充或非法负端口被默认值修补而绕过 fail-fast 校验。
	if err := domain.ValidateServiceRecord(rawSvc); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	normSvc := domain.NormalizeServiceRecord(rawSvc)
	specHash, err := computeServiceSpecHash(normSvc)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "hash service spec: %v", err)
	}
	id, err := generateServiceID()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "generate service id: %v", err)
	}
	now := s.now()
	normSvc.ID = id
	normSvc.CreatedAt = now
	normSvc.UpdatedAt = now

	created, replayed, err := s.store.CreateService(normSvc, req.IdempotencyKey, specHash)
	if err != nil {
		if errors.Is(err, store.ErrCompactFailed) {
			// 事务已提交落盘，仅自动压缩失败，不得报错诱导客户端重试。
			log.Printf("controlplane: auto compact failed after create service %s: %v", created.ID, err)
		} else {
			return nil, s.mapServiceErr(ctx, err, "create service", req.Name)
		}
	}
	if replayed {
		return &apiv1.ServiceResp{Service: created, Replayed: true}, nil
	}

	s.emitEvent(domain.EventRecord{
		Type:         domain.EventNormal,
		Reason:       "ServiceCreated",
		ResourceKind: "Service",
		ResourceID:   created.ID,
		Namespace:    created.Namespace,
		Message:      fmt.Sprintf("service %s (%s) created (cluster_ip=%s)", created.Name, created.ID, created.ClusterIP),
	})
	// 创建后立即非阻塞唤醒对账器，尽快为已运行的匹配容器构建 Endpoints。
	s.triggerReconcileAsync()
	return &apiv1.ServiceResp{Service: created, Replayed: false}, nil
}

// GetService 按 ID 或名称查询单个 Service，显式命名空间执行零存在性预言机隔离。
func (s *Server) GetService(ctx context.Context, req *apiv1.GetServiceReq) (*apiv1.ServiceResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ID) == "" {
		return nil, status.Error(codes.InvalidArgument, "service id must not be empty")
	}
	svc, err := s.resolveAuthorizedService(ctx, domain.VerbGet, domain.ResourceServices, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}
	return &apiv1.ServiceResp{Service: svc}, nil
}

// ListServices 返回授权命名空间内的 Service 列表（按 ID 字典序排列）。
func (s *Server) ListServices(ctx context.Context, req *apiv1.ListServicesReq) (*apiv1.ListServicesResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	if req != nil && req.Namespace != "" {
		ns, err := validateExplicitNamespace(req.Namespace)
		if err != nil {
			return nil, err
		}
		if _, err := s.authorizeRequest(ctx, domain.VerbList, domain.ResourceServices, ns, ""); err != nil {
			return nil, err
		}
		return &apiv1.ListServicesResp{
			Services: s.store.ListServices(store.ServiceFilter{Namespace: ns}),
		}, nil
	}
	p, bypass, err := s.resolvePrincipalForList(ctx)
	if err != nil {
		return nil, err
	}
	all := s.store.ListServices(store.ServiceFilter{})
	if bypass {
		return &apiv1.ListServicesResp{Services: all}, nil
	}
	allNS, allowedNS := s.allowedNamespacesFor(p, domain.VerbList, domain.ResourceServices)
	if !allNS && len(allowedNS) == 0 {
		s.emitRBACDenied(p, domain.VerbList, domain.ResourceServices, "*", "", "no accessible namespaces")
		return nil, status.Error(codes.PermissionDenied, "permission denied: no accessible namespaces")
	}
	if allNS {
		return &apiv1.ListServicesResp{Services: all}, nil
	}
	filtered := make([]domain.ServiceRecord, 0, len(all))
	for _, svc := range all {
		if _, ok := allowedNS[domain.NormalizeNamespace(svc.Namespace)]; ok {
			filtered = append(filtered, svc)
		}
	}
	return &apiv1.ListServicesResp{Services: filtered}, nil
}

// UpdateService 更新 Service 的 Ports、Selector 或 SessionAffinity（不可变字段由存储层与协议契约共同锁定）。
// ExpectedVersion > 0 时启用单次 CAS 版本锁，冲突返回 Aborted。
func (s *Server) UpdateService(ctx context.Context, req *apiv1.UpdateServiceReq) (*apiv1.ServiceResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ID) == "" {
		return nil, status.Error(codes.InvalidArgument, "service id must not be empty")
	}
	if req.Ports != nil && len(req.Ports) == 0 {
		return nil, status.Error(codes.InvalidArgument, "service.ports must not be empty")
	}
	cur, err := s.resolveAuthorizedService(ctx, domain.VerbUpdate, domain.ResourceServices, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}

	mutate := func(svc *domain.ServiceRecord) error {
		if svc.Deleting {
			return fmt.Errorf("%w: service %s is deleting", errPrecondition, svc.ID)
		}
		candidate := domain.CloneServiceRecord(*svc)
		if len(req.Ports) > 0 {
			candidate.Ports = cloneServicePorts(req.Ports)
		}
		if req.Selector != nil {
			candidate.Selector = cloneStringMap(req.Selector)
		}
		if req.SessionAffinity != "" {
			candidate.SessionAffinity = req.SessionAffinity
		}
		// 回调内先校验原始候选值再归一化，确保非法枚举或越界端口返回 InvalidArgument。
		if err := domain.ValidateServiceRecord(candidate); err != nil {
			return fmt.Errorf("%w: %v", errInvalidArg, err)
		}
		normCur := domain.NormalizeServiceRecord(*svc)
		normNext := domain.NormalizeServiceRecord(candidate)
		if servicePortsEqual(normCur.Ports, normNext.Ports) &&
			stringMapsEqual(normCur.Selector, normNext.Selector) &&
			normCur.SessionAffinity == normNext.SessionAffinity {
			return errNoOp
		}
		svc.Ports = normNext.Ports
		svc.Selector = normNext.Selector
		svc.SessionAffinity = normNext.SessionAffinity
		return nil
	}

	var (
		updated domain.ServiceRecord
		changed bool
	)
	if req.ExpectedVersion > 0 {
		updated, changed, err = s.updateServiceWithExpectedVersion(cur.ID, req.ExpectedVersion, mutate)
	} else {
		updated, changed, err = s.updateServiceCAS(cur.ID, mutate)
	}
	if err != nil {
		return nil, s.mapServiceErr(ctx, err, "update service", req.ID)
	}
	if changed {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "ServiceUpdated",
			ResourceKind: "Service",
			ResourceID:   updated.ID,
			Namespace:    updated.Namespace,
			Message:      fmt.Sprintf("service %s (%s) updated (version=%d)", updated.Name, updated.ID, updated.Version),
		})
		// 选择器或端口更新后立即唤醒对账器重算 Endpoints。
		s.triggerReconcileAsync()
	}
	return &apiv1.ServiceResp{Service: updated}, nil
}

// DeleteService 幂等标记 Service 进入 Deleting 态，并异步唤醒对账器先清空 Endpoints 再物理移除及回收 ClusterIP。
func (s *Server) DeleteService(ctx context.Context, req *apiv1.DeleteServiceReq) (*apiv1.ServiceResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ID) == "" {
		return nil, status.Error(codes.InvalidArgument, "service id must not be empty")
	}
	cur, err := s.resolveAuthorizedService(ctx, domain.VerbDelete, domain.ResourceServices, req.Namespace, req.ID)
	if err != nil {
		return nil, err
	}
	updated, changed, err := s.updateServiceCAS(cur.ID, func(svc *domain.ServiceRecord) error {
		if svc.Deleting {
			return errNoOp
		}
		svc.Deleting = true
		return nil
	})
	if err != nil {
		return nil, s.mapServiceErr(ctx, err, "delete service", req.ID)
	}
	if changed {
		s.emitEvent(domain.EventRecord{
			Type:         domain.EventNormal,
			Reason:       "ServiceDeleting",
			ResourceKind: "Service",
			ResourceID:   updated.ID,
			Namespace:    updated.Namespace,
			Message:      fmt.Sprintf("service %s (%s) marked deleting", updated.Name, updated.ID),
		})
	}
	// 即便已处 Deleting 仍尝试唤醒一次对账器，推动 Endpoints 清空与最终回收收敛。
	s.triggerReconcileAsync()
	return &apiv1.ServiceResp{Service: updated}, nil
}

// GetEndpoints 查询指定 Service 当前对账出的后端端点快照；鉴权独立使用 endpoints 资源的 get 权限。
func (s *Server) GetEndpoints(ctx context.Context, req *apiv1.GetEndpointsReq) (*apiv1.EndpointsResp, error) {
	if err := s.requireLeaderRead(ctx); err != nil {
		return nil, err
	}
	if req == nil || strings.TrimSpace(req.ServiceID) == "" {
		return nil, status.Error(codes.InvalidArgument, "service_id must not be empty")
	}
	svc, err := s.resolveAuthorizedService(ctx, domain.VerbGet, domain.ResourceEndpoints, req.Namespace, req.ServiceID)
	if err != nil {
		return nil, err
	}
	ep, err := s.store.GetEndpointsInNamespace(svc.Namespace, svc.ID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return &apiv1.EndpointsResp{
				Endpoints: domain.EndpointsRecord{
					ServiceID:         svc.ID,
					Namespace:         domain.NormalizeNamespace(svc.Namespace),
					Name:              svc.Name,
					ReadyAddresses:    []domain.EndpointAddress{},
					NotReadyAddresses: []domain.EndpointAddress{},
				},
			}, nil
		}
		return nil, status.Errorf(codes.Internal, "get endpoints for service %s: %v", svc.ID, err)
	}
	return &apiv1.EndpointsResp{Endpoints: ep}, nil
}

// reconcileServicesLocked 在持有 reconcileMu 期间对账全部 Service 的 Endpoints 及删除收尾：
//   - Deleting 的 Service 必须先清空已存在的 Endpoints（让节点代理立即卸载 VIP 后端），再 FinalizeDeleteService 回收 ClusterIP；
//   - 稳态对账仅在 Endpoints 内容发生变化时才落盘 UpsertEndpoints，避免无谓 WAL/Raft 写放大。
func (s *Server) reconcileServicesLocked(ctx context.Context) {
	services := s.store.ListServices(store.ServiceFilter{})
	if len(services) == 0 {
		return
	}
	containers := s.store.ListContainers(store.ContainerFilter{})
	nodes := s.store.ListNodes()
	nodeHostIP := make(map[string]string, len(nodes))
	nodeReady := make(map[string]bool, len(nodes))
	for _, n := range nodes {
		nodeHostIP[n.ID] = extractHostIP(n.Address)
		nodeReady[n.ID] = n.Connectivity == domain.NodeReady
	}

	for _, svc := range services {
		if ctx != nil && ctx.Err() != nil {
			return
		}
		svcNS := domain.NormalizeNamespace(svc.Namespace)
		existingEp, epErr := s.store.GetEndpoints(svc.ID)
		if epErr != nil && !errors.Is(epErr, store.ErrNotFound) {
			log.Printf("controlplane: get endpoints for service %s failed: %v", svc.ID, epErr)
			continue
		}

		if svc.Deleting {
			if epErr == nil && (len(existingEp.ReadyAddresses) > 0 || len(existingEp.NotReadyAddresses) > 0) {
				_, clearErr := s.store.UpsertEndpoints(domain.EndpointsRecord{
					ServiceID:         svc.ID,
					Namespace:         svcNS,
					Name:              svc.Name,
					ReadyAddresses:    []domain.EndpointAddress{},
					NotReadyAddresses: []domain.EndpointAddress{},
				}, existingEp.Version)
				if clearErr != nil {
					if errors.Is(clearErr, store.ErrCompactFailed) {
						log.Printf("controlplane: auto compact failed after clearing endpoints for service %s: %v", svc.ID, clearErr)
					} else if errors.Is(clearErr, raft.ErrNotLeader) {
						return
					} else if !errors.Is(clearErr, store.ErrNotFound) {
						log.Printf("controlplane: clear endpoints for deleting service %s failed: %v", svc.ID, clearErr)
						continue
					}
				}
			}
			delErr := s.store.FinalizeDeleteService(svc.ID, svc.Version)
			if delErr != nil {
				if errors.Is(delErr, store.ErrCompactFailed) {
					log.Printf("controlplane: auto compact failed after finalizing deleted service %s: %v", svc.ID, delErr)
				} else if errors.Is(delErr, raft.ErrNotLeader) {
					return
				} else if !errors.Is(delErr, store.ErrVersionConflict) && !errors.Is(delErr, store.ErrNotFound) {
					log.Printf("controlplane: finalize delete service %s failed: %v", svc.ID, delErr)
					continue
				} else {
					continue
				}
			}
			s.emitEvent(domain.EventRecord{
				Type:         domain.EventNormal,
				Reason:       "ServiceDeleted",
				ResourceKind: "Service",
				ResourceID:   svc.ID,
				Namespace:    svcNS,
				Message:      fmt.Sprintf("service %s (%s) deleted", svc.Name, svc.ID),
			})
			continue
		}

		ready := make([]domain.EndpointAddress, 0)
		notReady := make([]domain.EndpointAddress, 0)
		for _, c := range containers {
			if domain.NormalizeNamespace(c.Namespace) != svcNS {
				continue
			}
			if !domain.MatchServiceSelector(svc.Selector, c.Spec.Labels) {
				continue
			}
			podIP := strings.TrimSpace(c.IPAddress)
			hostIP := nodeHostIP[c.NodeID]

			// 仅当容器同时满足节点 NodeReady、期望运行、实际 Running 且 Ready==true 时才可进入 ReadyAddresses；
			// 一旦节点失联/离线、容器被标记 DesiredDeleted、进入 Stopping/非 Running 或 Ready==false，必须立即降入 NotReadyAddresses 摘流，
			// 绝不等待 ActualStopped 或最终删除，避免故障与滚动更新过渡期向不可达或退出中的实例转发流量。
			isReady := nodeReady[c.NodeID] &&
				c.DesiredState == domain.DesiredRunning &&
				c.ActualState == domain.ActualRunning &&
				c.Ready

			if len(svc.Ports) == 0 {
				addr := domain.EndpointAddress{
					ContainerID: c.ID,
					NodeID:      c.NodeID,
					PodIP:       podIP,
					HostIP:      hostIP,
					// 透传裁剪后的容器主机名，供 Headless Service 派生 4 标签 DNS 与 SRV 目标。
					Hostname: strings.TrimSpace(c.Hostname),
				}
				if isReady && podIP != "" {
					ready = append(ready, addr)
				} else {
					notReady = append(notReady, addr)
				}
				continue
			}
			for _, port := range svc.Ports {
				hp, _ := domain.ResolveContainerHostPort(c, port.TargetPort, port.Protocol)
				addr := domain.EndpointAddress{
					ContainerID: c.ID,
					NodeID:      c.NodeID,
					PodIP:       podIP,
					HostIP:      hostIP,
					HostPort:    hp,
					TargetPort:  port.TargetPort,
					// 多端口服务对同一容器各端口重复携带相同 Hostname，供 Agent 按唯一主机名去重生成 SRV。
					Hostname: strings.TrimSpace(c.Hostname),
				}
				// 至少具备一种可达端点（容器 PodIP 或节点 HostIP+HostPort）时才允许暴露为就绪后端。
				reachable := podIP != "" || (hostIP != "" && hp > 0)
				if isReady && reachable {
					ready = append(ready, addr)
				} else {
					notReady = append(notReady, addr)
				}
			}
		}

		sortEndpointAddresses(ready)
		sortEndpointAddresses(notReady)
		desiredEp := domain.EndpointsRecord{
			ServiceID:         svc.ID,
			Namespace:         svcNS,
			Name:              svc.Name,
			ReadyAddresses:    ready,
			NotReadyAddresses: notReady,
		}
		if epErr == nil && endpointsEqual(existingEp, desiredEp) {
			continue
		}
		var expectedVer uint64
		if epErr == nil {
			expectedVer = existingEp.Version
		}
		if _, err := s.store.UpsertEndpoints(desiredEp, expectedVer); err != nil {
			if errors.Is(err, store.ErrCompactFailed) {
				log.Printf("controlplane: auto compact failed after upsert endpoints for service %s: %v", svc.ID, err)
			} else if errors.Is(err, raft.ErrNotLeader) {
				return
			} else if !errors.Is(err, store.ErrVersionConflict) && !errors.Is(err, store.ErrNotFound) {
				log.Printf("controlplane: upsert endpoints for service %s failed: %v", svc.ID, err)
			}
		}
	}
}

// buildClusterServicesSnapshot 基于已复制的 Service 与 Endpoints 状态计算确定性目录版本号，
// 仅在 knownRevision 与当前版本不一致时才组装并返回全量快照，避免稳态心跳冗余载荷。
// 不使用单节点内存自增计数作为版本号：切主后新 Leader 内存计数会归零重启，极易与节点旧 KnownServicesRevision 碰撞导致漏推更新。
func (s *Server) buildClusterServicesSnapshot(knownRevision uint64) (uint64, []apiv1.ServiceEndpointsSnapshot) {
	services := s.store.ListServices(store.ServiceFilter{})
	endpoints := s.store.ListEndpoints(store.ServiceFilter{})
	epBySvcID := make(map[string]domain.EndpointsRecord, len(endpoints))
	for _, ep := range endpoints {
		epBySvcID[ep.ServiceID] = ep
	}

	h := fnv.New64a()
	for _, svc := range services {
		ep := epBySvcID[svc.ID]
		writeHashField(h, svc.ID)
		writeHashUint64(h, svc.Version)
		if svc.Deleting {
			writeHashField(h, "D")
		} else {
			writeHashField(h, "A")
		}
		writeHashField(h, svc.ClusterIP)
		writeHashUint64(h, ep.Version)
		writeHashUint64(h, uint64(len(ep.ReadyAddresses)))
		// 将就绪端点 Hostname 纳入 FNV-64a 摘要，确保新增或变更副本主机名时即便端点数量与版本未变，
		// 也能确定性推进 ServicesRevision 并向 Agent 下发最新 Headless DNS 快照。
		for _, addr := range ep.ReadyAddresses {
			writeHashField(h, addr.Hostname)
		}
	}
	rev := h.Sum64()
	if rev == 0 {
		// 保留 0 作为 Agent 尚未同步的初始哨兵值，确保空集群首跳也能收敛到稳定非零版本。
		rev = 1
	}
	if knownRevision == rev {
		return rev, nil
	}

	snap := make([]apiv1.ServiceEndpointsSnapshot, 0, len(services))
	for _, svc := range services {
		// 标记 Deleting 的 Service 立即从下发快照中摘除，使节点代理与 DNS 提前撤除 VIP 路由。
		if svc.Deleting {
			continue
		}
		ep := epBySvcID[svc.ID]
		readyCopy := make([]domain.EndpointAddress, len(ep.ReadyAddresses))
		copy(readyCopy, ep.ReadyAddresses)
		snap = append(snap, apiv1.ServiceEndpointsSnapshot{
			Service:          svc,
			ReadyAddresses:   readyCopy,
			EndpointsVersion: ep.Version,
		})
	}
	return rev, snap
}

func (s *Server) updateServiceCAS(id string, mutate func(*domain.ServiceRecord) error) (domain.ServiceRecord, bool, error) {
	for i := 0; i < maxCASRetries; i++ {
		cur, err := s.store.GetService(id)
		if err != nil {
			return domain.ServiceRecord{}, false, err
		}
		updated, err := s.store.UpdateService(id, cur.Version, mutate)
		if err == nil {
			return updated, true, nil
		}
		if errors.Is(err, store.ErrCompactFailed) {
			log.Printf("controlplane: auto compact failed after updating service %s: %v", id, err)
			return updated, true, nil
		}
		if errors.Is(err, errNoOp) {
			return cur, false, nil
		}
		if errors.Is(err, store.ErrVersionConflict) {
			continue
		}
		return cur, false, err
	}
	return domain.ServiceRecord{}, false, fmt.Errorf("%w: update service %s", store.ErrVersionConflict, id)
}

func (s *Server) updateServiceWithExpectedVersion(id string, expectedVersion uint64, mutate func(*domain.ServiceRecord) error) (domain.ServiceRecord, bool, error) {
	updated, err := s.store.UpdateService(id, expectedVersion, mutate)
	if err == nil {
		return updated, true, nil
	}
	if errors.Is(err, store.ErrCompactFailed) {
		log.Printf("controlplane: auto compact failed after updating service %s: %v", id, err)
		return updated, true, nil
	}
	if errors.Is(err, errNoOp) {
		cur, getErr := s.store.GetService(id)
		if getErr != nil {
			return domain.ServiceRecord{}, false, getErr
		}
		return cur, false, nil
	}
	return domain.ServiceRecord{}, false, err
}

func (s *Server) mapServiceErr(ctx context.Context, err error, action, target string) error {
	msg := err.Error()
	switch {
	case errors.Is(err, raft.ErrNotLeader):
		return s.notLeaderErrFrom(ctx, err)
	case errors.Is(err, errInvalidArg):
		return status.Error(codes.InvalidArgument, msg)
	case errors.Is(err, errPrecondition), errors.Is(err, store.ErrIdempotencyDeleted):
		return status.Error(codes.FailedPrecondition, msg)
	case errors.Is(err, store.ErrVersionConflict):
		return status.Errorf(codes.Aborted, "%s %s: %v", action, target, err)
	case errors.Is(err, store.ErrDuplicateName), errors.Is(err, store.ErrIdempotencyConflict):
		return status.Error(codes.AlreadyExists, msg)
	case errors.Is(err, store.ErrClusterIPConflict):
		if strings.Contains(msg, "already allocated") {
			return status.Error(codes.AlreadyExists, msg)
		}
		return status.Error(codes.FailedPrecondition, msg)
	case errors.Is(err, store.ErrClusterIPExhausted):
		return status.Error(codes.ResourceExhausted, msg)
	case strings.Contains(msg, "is deleting"):
		return status.Error(codes.FailedPrecondition, msg)
	case strings.Contains(msg, "immutable"):
		return status.Error(codes.InvalidArgument, msg)
	default:
		return s.mapMutationErr(ctx, err, action, target)
	}
}

func computeServiceSpecHash(normSvc domain.ServiceRecord) (string, error) {
	var sel map[string]string
	if len(normSvc.Selector) > 0 {
		sel = normSvc.Selector
	}
	payload := serviceCreateHashPayload{
		Namespace:       domain.NormalizeNamespace(normSvc.Namespace),
		Name:            normSvc.Name,
		ClusterIP:       normSvc.ClusterIP,
		Ports:           normSvc.Ports,
		Selector:        sel,
		SessionAffinity: normSvc.SessionAffinity,
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

func generateServiceID() (string, error) {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return "svc-" + hex.EncodeToString(raw[:]), nil
}

func extractHostIP(addr string) string {
	trimmed := strings.TrimSpace(addr)
	if trimmed == "" || strings.HasPrefix(trimmed, "unix:") {
		return ""
	}
	if host, _, err := net.SplitHostPort(trimmed); err == nil {
		return strings.TrimSpace(host)
	}
	if net.ParseIP(trimmed) != nil {
		return trimmed
	}
	return ""
}

func sortEndpointAddresses(addrs []domain.EndpointAddress) {
	sort.Slice(addrs, func(i, j int) bool {
		a, b := addrs[i], addrs[j]
		if a.ContainerID != b.ContainerID {
			return a.ContainerID < b.ContainerID
		}
		if a.TargetPort != b.TargetPort {
			return a.TargetPort < b.TargetPort
		}
		if a.HostPort != b.HostPort {
			return a.HostPort < b.HostPort
		}
		if a.NodeID != b.NodeID {
			return a.NodeID < b.NodeID
		}
		if a.PodIP != b.PodIP {
			return a.PodIP < b.PodIP
		}
		if a.HostIP != b.HostIP {
			return a.HostIP < b.HostIP
		}
		// 纳入 Hostname 保证仅有主机名不同的端点也具备稳定排序；endpointSlicesEqual 通过结构体全等对比感知 Hostname 变更。
		return a.Hostname < b.Hostname
	})
}

func endpointsEqual(a, b domain.EndpointsRecord) bool {
	return a.ServiceID == b.ServiceID &&
		domain.NormalizeNamespace(a.Namespace) == domain.NormalizeNamespace(b.Namespace) &&
		a.Name == b.Name &&
		endpointSlicesEqual(a.ReadyAddresses, b.ReadyAddresses) &&
		endpointSlicesEqual(a.NotReadyAddresses, b.NotReadyAddresses)
}

func endpointSlicesEqual(a, b []domain.EndpointAddress) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func cloneServicePorts(in []domain.ServicePort) []domain.ServicePort {
	if in == nil {
		return nil
	}
	out := make([]domain.ServicePort, len(in))
	copy(out, in)
	return out
}

func servicePortsEqual(a, b []domain.ServicePort) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func writeHashField(h hash.Hash64, s string) {
	_, _ = h.Write([]byte(s))
	_, _ = h.Write([]byte{0})
}

func writeHashUint64(h hash.Hash64, v uint64) {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], v)
	_, _ = h.Write(buf[:])
}
