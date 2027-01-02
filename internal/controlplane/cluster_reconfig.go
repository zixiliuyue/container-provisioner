package controlplane

import (
	"context"
	"errors"
	"fmt"
	"strings"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// buildClusterStatusResp 基于本地 RaftStatus 快照构造对外响应，
// 供已分别完成各自 RBAC 校验的 GetClusterStatus/AddClusterMember/RemoveClusterMember 复用，
// 避免成员变更调用方因仅拥有 ResourceCluster 权限而在回包阶段被 ResourceNodes 误拒。
func (s *Server) buildClusterStatusResp() *apiv1.ClusterStatusResp {
	st := s.RaftStatus()
	peers := make([]apiv1.RaftPeerStatus, 0, len(st.Peers))
	for _, p := range st.Peers {
		peers = append(peers, apiv1.RaftPeerStatus{
			ID:         p.ID,
			Address:    p.Address,
			MatchIndex: p.MatchIndex,
			NextIndex:  p.NextIndex,
			LastAckAt:  p.LastAckAt,
			Healthy:    p.Healthy,
		})
	}
	return &apiv1.ClusterStatusResp{
		NodeID:        st.NodeID,
		Role:          string(st.Role),
		Term:          st.Term,
		LeaderID:      st.LeaderID,
		LeaderAddr:    st.LeaderAddr,
		CommitIndex:   st.CommitIndex,
		AppliedIndex:  st.AppliedIndex,
		LastLogIndex:  st.LastLogIndex,
		SnapshotIndex: st.SnapshotIndex,
		Peers:         peers,
	}
}

// AddClusterMember 在 Raft Leader 上执行单步成员扩容（add_node）。
// 授权与前置顺序：先校验 Leader（向 Follower 调用方返回 LeaderHint），再校验 ResourceCluster create，
// 非 Raft 单机模式与空参数均 fail-closed 拦截。
func (s *Server) AddClusterMember(ctx context.Context, req *apiv1.AddClusterMemberReq) (*apiv1.ClusterStatusResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if _, err := s.authorizeRequest(ctx, domain.VerbCreate, domain.ResourceCluster, "*", ""); err != nil {
		return nil, err
	}
	if s.raftBackend == nil {
		return nil, status.Error(codes.FailedPrecondition, "cluster membership requires raft mode")
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request must not be nil")
	}
	nodeID := strings.TrimSpace(req.NodeID)
	addr := strings.TrimSpace(req.Address)
	if nodeID == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id must not be empty")
	}
	if addr == "" {
		return nil, status.Error(codes.InvalidArgument, "address must not be empty")
	}

	if err := s.raftBackend.ProposeConfChange(ctx, raft.ConfChange{
		Type:    raft.ConfChangeAddNode,
		NodeID:  nodeID,
		Address: addr,
	}); err != nil {
		return nil, s.mapConfChangeErr(ctx, err, "add", nodeID)
	}

	s.emitEvent(domain.EventRecord{
		Type:         domain.EventNormal,
		Reason:       "ClusterMemberAdded",
		ResourceKind: "Cluster",
		ResourceID:   nodeID,
		Message:      fmt.Sprintf("cluster member %s added (addr=%s)", nodeID, addr),
	})
	return s.buildClusterStatusResp(), nil
}

// RemoveClusterMember 在 Raft Leader 上执行单步成员缩容（remove_node）。
// 授权使用 ResourceCluster delete；若移除的是当前 Leader 自身，Raft 层提交后会退位并返回 nil，
// 此时审计事件写入会自动失败并仅记日志而不破坏成功回包语义。
func (s *Server) RemoveClusterMember(ctx context.Context, req *apiv1.RemoveClusterMemberReq) (*apiv1.ClusterStatusResp, error) {
	if err := s.requireLeader(ctx); err != nil {
		return nil, err
	}
	if _, err := s.authorizeRequest(ctx, domain.VerbDelete, domain.ResourceCluster, "*", ""); err != nil {
		return nil, err
	}
	if s.raftBackend == nil {
		return nil, status.Error(codes.FailedPrecondition, "cluster membership requires raft mode")
	}
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "request must not be nil")
	}
	nodeID := strings.TrimSpace(req.NodeID)
	if nodeID == "" {
		return nil, status.Error(codes.InvalidArgument, "node_id must not be empty")
	}

	if err := s.raftBackend.ProposeConfChange(ctx, raft.ConfChange{
		Type:   raft.ConfChangeRemoveNode,
		NodeID: nodeID,
	}); err != nil {
		return nil, s.mapConfChangeErr(ctx, err, "remove", nodeID)
	}

	s.emitEvent(domain.EventRecord{
		Type:         domain.EventNormal,
		Reason:       "ClusterMemberRemoved",
		ResourceKind: "Cluster",
		ResourceID:   nodeID,
		Message:      fmt.Sprintf("cluster member %s removed", nodeID),
	})
	return s.buildClusterStatusResp(), nil
}

// mapConfChangeErr 将底层 Raft 成员变更哨兵错误精确映射为 gRPC 状态码与可读提示。
func (s *Server) mapConfChangeErr(ctx context.Context, err error, op, nodeID string) error {
	switch {
	case errors.Is(err, raft.ErrNotLeader):
		return s.notLeaderErrFrom(ctx, err)
	case errors.Is(err, raft.ErrInvalidConfChange):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, raft.ErrConfChangePending):
		return status.Error(codes.FailedPrecondition, "raft configuration change already in progress")
	case errors.Is(err, raft.ErrPeerAlreadyExists):
		return status.Error(codes.AlreadyExists, err.Error())
	case errors.Is(err, raft.ErrPeerNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, raft.ErrTimeout):
		return status.Error(codes.DeadlineExceeded, err.Error())
	case errors.Is(err, raft.ErrStopped):
		return status.Error(codes.Unavailable, err.Error())
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return status.FromContextError(err).Err()
	default:
		return status.Errorf(codes.Internal, "%s cluster member %s: %v", op, nodeID, err)
	}
}

// applyDiskPressureTaints 计算节点在指定磁盘压力上报下的目标污点集合，完整保留全部无关运维污点：
//   - pressure=true：施加 NoSchedule；noExecute=true 时同时施加 NoExecute，否则移除 NoExecute；
//   - pressure=false：清除全部 Key 为 TaintKeyDiskPressure 的内置污点。
func applyDiskPressureTaints(existing []domain.Taint, pressure, noExecute bool) ([]domain.Taint, error) {
	if !pressure {
		return domain.ApplyNodeTaints(existing, nil, []domain.Taint{{Key: domain.TaintKeyDiskPressure}})
	}
	upserts := []domain.Taint{{
		Key:    domain.TaintKeyDiskPressure,
		Value:  domain.TaintValueDiskPressure,
		Effect: domain.TaintEffectNoSchedule,
	}}
	var removes []domain.Taint
	if noExecute {
		upserts = append(upserts, domain.Taint{
			Key:    domain.TaintKeyDiskPressure,
			Value:  domain.TaintValueDiskPressure,
			Effect: domain.TaintEffectNoExecute,
		})
	} else {
		removes = []domain.Taint{{
			Key:    domain.TaintKeyDiskPressure,
			Effect: domain.TaintEffectNoExecute,
		}}
	}
	return domain.ApplyNodeTaints(existing, upserts, removes)
}
