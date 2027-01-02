package apiv1_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

const testBufSize = 1024 * 1024

type stubControlPlaneServer struct {
	createFn                    func(context.Context, *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error)
	streamFn                    func(*apiv1.StreamLogsReq, apiv1.ControlPlaneService_StreamContainerLogsServer) error
	setNodeTaintsFn             func(context.Context, *apiv1.SetNodeTaintsReq) (*apiv1.NodeResp, error)
	createDeploymentFn          func(context.Context, *apiv1.CreateDeploymentReq) (*apiv1.DeploymentResp, error)
	getDeploymentFn             func(context.Context, *apiv1.GetDeploymentReq) (*apiv1.DeploymentResp, error)
	listDeploymentsFn           func(context.Context, *apiv1.ListDeploymentsReq) (*apiv1.ListDeploymentsResp, error)
	updateDeploymentFn          func(context.Context, *apiv1.UpdateDeploymentReq) (*apiv1.DeploymentResp, error)
	scaleDeploymentFn           func(context.Context, *apiv1.ScaleDeploymentReq) (*apiv1.DeploymentResp, error)
	rollbackDeployFn            func(context.Context, *apiv1.RollbackDeploymentReq) (*apiv1.DeploymentResp, error)
	pauseDeploymentFn           func(context.Context, *apiv1.PauseDeploymentReq) (*apiv1.DeploymentResp, error)
	resumeDeploymentFn          func(context.Context, *apiv1.ResumeDeploymentReq) (*apiv1.DeploymentResp, error)
	deleteDeploymentFn          func(context.Context, *apiv1.DeleteDeploymentReq) (*apiv1.DeploymentResp, error)
	createNamespaceFn           func(context.Context, *apiv1.CreateNamespaceReq) (*apiv1.NamespaceResp, error)
	getNamespaceFn              func(context.Context, *apiv1.GetNamespaceReq) (*apiv1.NamespaceResp, error)
	listNamespacesFn            func(context.Context, *apiv1.ListNamespacesReq) (*apiv1.ListNamespacesResp, error)
	updateNamespaceQuotaFn      func(context.Context, *apiv1.UpdateNamespaceQuotaReq) (*apiv1.NamespaceResp, error)
	deleteNamespaceFn           func(context.Context, *apiv1.DeleteNamespaceReq) (*apiv1.NamespaceResp, error)
	applyRoleFn                 func(context.Context, *apiv1.ApplyRoleReq) (*apiv1.RoleResp, error)
	getRoleFn                   func(context.Context, *apiv1.GetRoleReq) (*apiv1.RoleResp, error)
	listRolesFn                 func(context.Context, *apiv1.ListRolesReq) (*apiv1.ListRolesResp, error)
	deleteRoleFn                func(context.Context, *apiv1.DeleteRoleReq) (*apiv1.AckResp, error)
	applyRoleBindingFn          func(context.Context, *apiv1.ApplyRoleBindingReq) (*apiv1.RoleBindingResp, error)
	getRoleBindingFn            func(context.Context, *apiv1.GetRoleBindingReq) (*apiv1.RoleBindingResp, error)
	listRoleBindingsFn          func(context.Context, *apiv1.ListRoleBindingsReq) (*apiv1.ListRoleBindingsResp, error)
	deleteRoleBindingFn         func(context.Context, *apiv1.DeleteRoleBindingReq) (*apiv1.AckResp, error)
	createServiceFn             func(context.Context, *apiv1.CreateServiceReq) (*apiv1.ServiceResp, error)
	getServiceFn                func(context.Context, *apiv1.GetServiceReq) (*apiv1.ServiceResp, error)
	listServicesFn              func(context.Context, *apiv1.ListServicesReq) (*apiv1.ListServicesResp, error)
	updateServiceFn             func(context.Context, *apiv1.UpdateServiceReq) (*apiv1.ServiceResp, error)
	deleteServiceFn             func(context.Context, *apiv1.DeleteServiceReq) (*apiv1.ServiceResp, error)
	getEndpointsFn              func(context.Context, *apiv1.GetEndpointsReq) (*apiv1.EndpointsResp, error)
	addClusterMemberFn          func(context.Context, *apiv1.AddClusterMemberReq) (*apiv1.ClusterStatusResp, error)
	removeClusterMemberFn       func(context.Context, *apiv1.RemoveClusterMemberReq) (*apiv1.ClusterStatusResp, error)
	createHPAFn                 func(context.Context, *apiv1.CreateHPAReq) (*apiv1.HPAResp, error)
	updateHPAFn                 func(context.Context, *apiv1.UpdateHPAReq) (*apiv1.HPAResp, error)
	triggerCronJobFn            func(context.Context, *apiv1.TriggerCronJobReq) (*apiv1.JobResp, error)
	suspendCronJobFn            func(context.Context, *apiv1.SuspendCronJobReq) (*apiv1.CronJobResp, error)
	scaleStatefulSetFn          func(context.Context, *apiv1.ScaleStatefulSetReq) (*apiv1.StatefulSetResp, error)
	forceDeleteStatefulSetPodFn func(context.Context, *apiv1.ForceDeleteStatefulSetPodReq) (*apiv1.ContainerResp, error)
	createDaemonSetFn           func(context.Context, *apiv1.CreateDaemonSetReq) (*apiv1.DaemonSetResp, error)
	updateDaemonSetFn           func(context.Context, *apiv1.UpdateDaemonSetReq) (*apiv1.DaemonSetResp, error)
	createJobFn                 func(context.Context, *apiv1.CreateJobReq) (*apiv1.JobResp, error)
	deleteJobFn                 func(context.Context, *apiv1.DeleteJobReq) (*apiv1.JobResp, error)
	createCronJobFn             func(context.Context, *apiv1.CreateCronJobReq) (*apiv1.CronJobResp, error)
	updateCronJobFn             func(context.Context, *apiv1.UpdateCronJobReq) (*apiv1.CronJobResp, error)
	deleteCronJobFn             func(context.Context, *apiv1.DeleteCronJobReq) (*apiv1.CronJobResp, error)
	createStatefulSetFn         func(context.Context, *apiv1.CreateStatefulSetReq) (*apiv1.StatefulSetResp, error)
	updateStatefulSetFn         func(context.Context, *apiv1.UpdateStatefulSetReq) (*apiv1.StatefulSetResp, error)
	deleteStatefulSetFn         func(context.Context, *apiv1.DeleteStatefulSetReq) (*apiv1.StatefulSetResp, error)
	deleteDaemonSetFn           func(context.Context, *apiv1.DeleteDaemonSetReq) (*apiv1.DaemonSetResp, error)
}

func (s *stubControlPlaneServer) CreateContainer(ctx context.Context, req *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error) {
	if s.createFn != nil {
		return s.createFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "not implemented")
}

func (s *stubControlPlaneServer) GetContainer(_ context.Context, req *apiv1.GetContainerReq) (*apiv1.ContainerResp, error) {
	return &apiv1.ContainerResp{Container: domain.ContainerRecord{ID: req.ID}}, nil
}

func (s *stubControlPlaneServer) ListContainers(_ context.Context, req *apiv1.ListContainersReq) (*apiv1.ListContainersResp, error) {
	return &apiv1.ListContainersResp{
		Containers: []domain.ContainerRecord{{ID: req.NodeID, DesiredState: req.DesiredState, ActualState: req.ActualState}},
	}, nil
}

func (s *stubControlPlaneServer) StopContainer(_ context.Context, req *apiv1.StopContainerReq) (*apiv1.ContainerResp, error) {
	return &apiv1.ContainerResp{Container: domain.ContainerRecord{ID: req.ID, DesiredState: domain.DesiredStopped}}, nil
}

func (s *stubControlPlaneServer) StartContainer(_ context.Context, req *apiv1.StartContainerReq) (*apiv1.ContainerResp, error) {
	return &apiv1.ContainerResp{Container: domain.ContainerRecord{ID: req.ID, DesiredState: domain.DesiredRunning}}, nil
}

func (s *stubControlPlaneServer) DeleteContainer(_ context.Context, req *apiv1.DeleteContainerReq) (*apiv1.ContainerResp, error) {
	return &apiv1.ContainerResp{Container: domain.ContainerRecord{ID: req.ID, DesiredState: domain.DesiredDeleted}}, nil
}

func (s *stubControlPlaneServer) StreamContainerLogs(req *apiv1.StreamLogsReq, stream apiv1.ControlPlaneService_StreamContainerLogsServer) error {
	if s.streamFn != nil {
		return s.streamFn(req, stream)
	}
	return status.Error(codes.Unimplemented, "not implemented")
}

func (s *stubControlPlaneServer) ListNodes(context.Context, *apiv1.ListNodesReq) (*apiv1.ListNodesResp, error) {
	return &apiv1.ListNodesResp{Nodes: []domain.NodeRecord{{ID: "node-1", Connectivity: domain.NodeReady}}}, nil
}

func (s *stubControlPlaneServer) DrainNode(_ context.Context, req *apiv1.DrainNodeReq) (*apiv1.NodeResp, error) {
	return &apiv1.NodeResp{Node: domain.NodeRecord{ID: req.NodeID, Draining: req.Evict}}, nil
}

func (s *stubControlPlaneServer) UncordonNode(_ context.Context, req *apiv1.UncordonNodeReq) (*apiv1.NodeResp, error) {
	return &apiv1.NodeResp{Node: domain.NodeRecord{ID: req.NodeID, Draining: false}}, nil
}

func (s *stubControlPlaneServer) ListEvents(_ context.Context, req *apiv1.ListEventsReq) (*apiv1.ListEventsResp, error) {
	return &apiv1.ListEventsResp{
		Events: []domain.EventRecord{
			{
				ID:           "ev-1",
				Seq:          req.SinceSeq + 1,
				Timestamp:    time.Date(2027, 1, 1, 6, 0, 0, 0, time.UTC),
				Type:         domain.EventNormal,
				Reason:       req.Reason,
				ResourceKind: req.ResourceKind,
				ResourceID:   req.ResourceID,
				NodeID:       req.NodeID,
				Epoch:        2,
				Message:      "readiness passed",
			},
		},
	}, nil
}

func (s *stubControlPlaneServer) StreamEvents(req *apiv1.ListEventsReq, stream apiv1.ControlPlaneService_StreamEventsServer) error {
	for i := 0; i < req.Limit; i++ {
		if err := stream.Send(&domain.EventRecord{
			ID:           "ev-stream",
			Seq:          req.SinceSeq + uint64(i+1),
			Timestamp:    time.Date(2027, 1, 1, 6, 0, i, 0, time.UTC),
			Type:         domain.EventWarning,
			Reason:       req.Reason,
			ResourceKind: req.ResourceKind,
			ResourceID:   req.ResourceID,
			NodeID:       req.NodeID,
			Message:      "liveness failed",
		}); err != nil {
			return err
		}
	}
	return nil
}

func (s *stubControlPlaneServer) GetContainerStats(_ context.Context, req *apiv1.GetContainerStatsReq) (*apiv1.GetContainerStatsResp, error) {
	return &apiv1.GetContainerStatsResp{
		Stats: []domain.ContainerStats{
			{
				ContainerID:      req.ContainerID,
				NodeID:           req.NodeID,
				Epoch:            3,
				CPUUsageNanos:    125000000,
				CPUPercent:       42.5,
				MemoryBytes:      64 * 1024 * 1024,
				MemoryLimitBytes: 256 * 1024 * 1024,
				PidsCurrent:      5,
				PidsLimit:        128,
				CollectedAt:      time.Date(2027, 1, 1, 6, 1, 0, 0, time.UTC),
			},
		},
	}, nil
}

func (s *stubControlPlaneServer) ExecContainer(stream apiv1.ControlPlaneService_ExecContainerServer) error {
	return handleStubExecStream(stream.Recv, stream.Send)
}

func (s *stubControlPlaneServer) GetClusterStatus(context.Context, *apiv1.ClusterStatusReq) (*apiv1.ClusterStatusResp, error) {
	return &apiv1.ClusterStatusResp{
		NodeID:        "m1",
		Role:          "leader",
		Term:          5,
		LeaderID:      "m1",
		LeaderAddr:    "127.0.0.1:9090",
		CommitIndex:   42,
		AppliedIndex:  41,
		LastLogIndex:  45,
		SnapshotIndex: 10,
		Peers: []apiv1.RaftPeerStatus{
			{
				ID:         "m2",
				Address:    "127.0.0.1:9091",
				MatchIndex: 42,
				NextIndex:  43,
				LastAckAt:  time.Date(2027, 1, 2, 1, 0, 0, 0, time.UTC),
				Healthy:    true,
			},
			{
				ID:      "m3",
				Address: "127.0.0.1:9092",
				Healthy: false,
			},
		},
	}, nil
}

func (s *stubControlPlaneServer) SetNodeTaints(ctx context.Context, req *apiv1.SetNodeTaintsReq) (*apiv1.NodeResp, error) {
	if s.setNodeTaintsFn != nil {
		return s.setNodeTaintsFn(ctx, req)
	}
	return &apiv1.NodeResp{Node: domain.NodeRecord{ID: req.NodeID, Taints: req.Upsert}}, nil
}

func (s *stubControlPlaneServer) CreateDeployment(ctx context.Context, req *apiv1.CreateDeploymentReq) (*apiv1.DeploymentResp, error) {
	if s.createDeploymentFn != nil {
		return s.createDeploymentFn(ctx, req)
	}
	return &apiv1.DeploymentResp{Deployment: domain.DeploymentRecord{ID: "dep-1", Name: req.Name, Replicas: req.Replicas}}, nil
}

func (s *stubControlPlaneServer) GetDeployment(ctx context.Context, req *apiv1.GetDeploymentReq) (*apiv1.DeploymentResp, error) {
	if s.getDeploymentFn != nil {
		return s.getDeploymentFn(ctx, req)
	}
	return &apiv1.DeploymentResp{Deployment: domain.DeploymentRecord{ID: req.ID}}, nil
}

func (s *stubControlPlaneServer) ListDeployments(ctx context.Context, req *apiv1.ListDeploymentsReq) (*apiv1.ListDeploymentsResp, error) {
	if s.listDeploymentsFn != nil {
		return s.listDeploymentsFn(ctx, req)
	}
	return &apiv1.ListDeploymentsResp{Deployments: []domain.DeploymentRecord{{ID: "dep-1"}}}, nil
}

func (s *stubControlPlaneServer) UpdateDeployment(ctx context.Context, req *apiv1.UpdateDeploymentReq) (*apiv1.DeploymentResp, error) {
	if s.updateDeploymentFn != nil {
		return s.updateDeploymentFn(ctx, req)
	}
	return &apiv1.DeploymentResp{Deployment: domain.DeploymentRecord{ID: req.ID, Version: req.ExpectedVersion + 1}}, nil
}

func (s *stubControlPlaneServer) ScaleDeployment(ctx context.Context, req *apiv1.ScaleDeploymentReq) (*apiv1.DeploymentResp, error) {
	if s.scaleDeploymentFn != nil {
		return s.scaleDeploymentFn(ctx, req)
	}
	return &apiv1.DeploymentResp{Deployment: domain.DeploymentRecord{ID: req.ID, Replicas: req.Replicas}}, nil
}

func (s *stubControlPlaneServer) RollbackDeployment(ctx context.Context, req *apiv1.RollbackDeploymentReq) (*apiv1.DeploymentResp, error) {
	if s.rollbackDeployFn != nil {
		return s.rollbackDeployFn(ctx, req)
	}
	return &apiv1.DeploymentResp{Deployment: domain.DeploymentRecord{ID: req.ID, CurrentRevision: req.Revision}}, nil
}

func (s *stubControlPlaneServer) PauseDeployment(ctx context.Context, req *apiv1.PauseDeploymentReq) (*apiv1.DeploymentResp, error) {
	if s.pauseDeploymentFn != nil {
		return s.pauseDeploymentFn(ctx, req)
	}
	return &apiv1.DeploymentResp{Deployment: domain.DeploymentRecord{ID: req.ID, Paused: true}}, nil
}

func (s *stubControlPlaneServer) ResumeDeployment(ctx context.Context, req *apiv1.ResumeDeploymentReq) (*apiv1.DeploymentResp, error) {
	if s.resumeDeploymentFn != nil {
		return s.resumeDeploymentFn(ctx, req)
	}
	return &apiv1.DeploymentResp{Deployment: domain.DeploymentRecord{ID: req.ID, Paused: false}}, nil
}

func (s *stubControlPlaneServer) DeleteDeployment(ctx context.Context, req *apiv1.DeleteDeploymentReq) (*apiv1.DeploymentResp, error) {
	if s.deleteDeploymentFn != nil {
		return s.deleteDeploymentFn(ctx, req)
	}
	return &apiv1.DeploymentResp{Deployment: domain.DeploymentRecord{ID: req.ID, Deleting: true}}, nil
}

func (s *stubControlPlaneServer) CreateNamespace(ctx context.Context, req *apiv1.CreateNamespaceReq) (*apiv1.NamespaceResp, error) {
	if s.createNamespaceFn != nil {
		return s.createNamespaceFn(ctx, req)
	}
	return &apiv1.NamespaceResp{Namespace: domain.NamespaceRecord{Name: req.Name, Labels: req.Labels, HardQuota: req.HardQuota}}, nil
}

func (s *stubControlPlaneServer) GetNamespace(ctx context.Context, req *apiv1.GetNamespaceReq) (*apiv1.NamespaceResp, error) {
	if s.getNamespaceFn != nil {
		return s.getNamespaceFn(ctx, req)
	}
	return &apiv1.NamespaceResp{Namespace: domain.NamespaceRecord{Name: req.Name}}, nil
}

func (s *stubControlPlaneServer) ListNamespaces(ctx context.Context, req *apiv1.ListNamespacesReq) (*apiv1.ListNamespacesResp, error) {
	if s.listNamespacesFn != nil {
		return s.listNamespacesFn(ctx, req)
	}
	return &apiv1.ListNamespacesResp{Namespaces: []domain.NamespaceRecord{{Name: domain.DefaultNamespace}}}, nil
}

func (s *stubControlPlaneServer) UpdateNamespaceQuota(ctx context.Context, req *apiv1.UpdateNamespaceQuotaReq) (*apiv1.NamespaceResp, error) {
	if s.updateNamespaceQuotaFn != nil {
		return s.updateNamespaceQuotaFn(ctx, req)
	}
	return &apiv1.NamespaceResp{Namespace: domain.NamespaceRecord{Name: req.Name, Labels: req.Labels, HardQuota: req.HardQuota, Version: req.ExpectedVersion + 1}}, nil
}

func (s *stubControlPlaneServer) DeleteNamespace(ctx context.Context, req *apiv1.DeleteNamespaceReq) (*apiv1.NamespaceResp, error) {
	if s.deleteNamespaceFn != nil {
		return s.deleteNamespaceFn(ctx, req)
	}
	return &apiv1.NamespaceResp{Namespace: domain.NamespaceRecord{Name: req.Name, Deleting: true}}, nil
}

func (s *stubControlPlaneServer) ApplyRole(ctx context.Context, req *apiv1.ApplyRoleReq) (*apiv1.RoleResp, error) {
	if s.applyRoleFn != nil {
		return s.applyRoleFn(ctx, req)
	}
	return &apiv1.RoleResp{Role: req.Role}, nil
}

func (s *stubControlPlaneServer) GetRole(ctx context.Context, req *apiv1.GetRoleReq) (*apiv1.RoleResp, error) {
	if s.getRoleFn != nil {
		return s.getRoleFn(ctx, req)
	}
	return &apiv1.RoleResp{Role: domain.RoleRecord{ID: req.ID, Namespace: req.Namespace, IsClusterRole: req.IsClusterRole}}, nil
}

func (s *stubControlPlaneServer) ListRoles(ctx context.Context, req *apiv1.ListRolesReq) (*apiv1.ListRolesResp, error) {
	if s.listRolesFn != nil {
		return s.listRolesFn(ctx, req)
	}
	return &apiv1.ListRolesResp{Roles: []domain.RoleRecord{{ID: "role-1", Namespace: req.Namespace}}}, nil
}

func (s *stubControlPlaneServer) DeleteRole(ctx context.Context, req *apiv1.DeleteRoleReq) (*apiv1.AckResp, error) {
	if s.deleteRoleFn != nil {
		return s.deleteRoleFn(ctx, req)
	}
	return &apiv1.AckResp{Accepted: true, Message: req.ID}, nil
}

func (s *stubControlPlaneServer) ApplyRoleBinding(ctx context.Context, req *apiv1.ApplyRoleBindingReq) (*apiv1.RoleBindingResp, error) {
	if s.applyRoleBindingFn != nil {
		return s.applyRoleBindingFn(ctx, req)
	}
	return &apiv1.RoleBindingResp{RoleBinding: req.RoleBinding}, nil
}

func (s *stubControlPlaneServer) GetRoleBinding(ctx context.Context, req *apiv1.GetRoleBindingReq) (*apiv1.RoleBindingResp, error) {
	if s.getRoleBindingFn != nil {
		return s.getRoleBindingFn(ctx, req)
	}
	return &apiv1.RoleBindingResp{RoleBinding: domain.RoleBindingRecord{ID: req.ID, Namespace: req.Namespace, IsClusterBinding: req.IsClusterBinding}}, nil
}

func (s *stubControlPlaneServer) ListRoleBindings(ctx context.Context, req *apiv1.ListRoleBindingsReq) (*apiv1.ListRoleBindingsResp, error) {
	if s.listRoleBindingsFn != nil {
		return s.listRoleBindingsFn(ctx, req)
	}
	return &apiv1.ListRoleBindingsResp{RoleBindings: []domain.RoleBindingRecord{{ID: "rb-1", Namespace: req.Namespace}}}, nil
}

func (s *stubControlPlaneServer) DeleteRoleBinding(ctx context.Context, req *apiv1.DeleteRoleBindingReq) (*apiv1.AckResp, error) {
	if s.deleteRoleBindingFn != nil {
		return s.deleteRoleBindingFn(ctx, req)
	}
	return &apiv1.AckResp{Accepted: true, Message: req.ID}, nil
}

func (s *stubControlPlaneServer) CreateService(ctx context.Context, req *apiv1.CreateServiceReq) (*apiv1.ServiceResp, error) {
	if s.createServiceFn != nil {
		return s.createServiceFn(ctx, req)
	}
	return &apiv1.ServiceResp{Service: domain.ServiceRecord{ID: "svc-1", Namespace: req.Namespace, Name: req.Name, ClusterIP: req.ClusterIP, Ports: req.Ports, Selector: req.Selector, SessionAffinity: req.SessionAffinity}}, nil
}

func (s *stubControlPlaneServer) GetService(ctx context.Context, req *apiv1.GetServiceReq) (*apiv1.ServiceResp, error) {
	if s.getServiceFn != nil {
		return s.getServiceFn(ctx, req)
	}
	return &apiv1.ServiceResp{Service: domain.ServiceRecord{ID: req.ID, Namespace: req.Namespace}}, nil
}

func (s *stubControlPlaneServer) ListServices(ctx context.Context, req *apiv1.ListServicesReq) (*apiv1.ListServicesResp, error) {
	if s.listServicesFn != nil {
		return s.listServicesFn(ctx, req)
	}
	return &apiv1.ListServicesResp{Services: []domain.ServiceRecord{{ID: "svc-1", Namespace: req.Namespace}}}, nil
}

func (s *stubControlPlaneServer) UpdateService(ctx context.Context, req *apiv1.UpdateServiceReq) (*apiv1.ServiceResp, error) {
	if s.updateServiceFn != nil {
		return s.updateServiceFn(ctx, req)
	}
	return &apiv1.ServiceResp{Service: domain.ServiceRecord{ID: req.ID, Namespace: req.Namespace, Ports: req.Ports, Selector: req.Selector, SessionAffinity: req.SessionAffinity, Version: req.ExpectedVersion + 1}}, nil
}

func (s *stubControlPlaneServer) DeleteService(ctx context.Context, req *apiv1.DeleteServiceReq) (*apiv1.ServiceResp, error) {
	if s.deleteServiceFn != nil {
		return s.deleteServiceFn(ctx, req)
	}
	return &apiv1.ServiceResp{Service: domain.ServiceRecord{ID: req.ID, Namespace: req.Namespace, Deleting: true}}, nil
}

func (s *stubControlPlaneServer) GetEndpoints(ctx context.Context, req *apiv1.GetEndpointsReq) (*apiv1.EndpointsResp, error) {
	if s.getEndpointsFn != nil {
		return s.getEndpointsFn(ctx, req)
	}
	return &apiv1.EndpointsResp{Endpoints: domain.EndpointsRecord{ServiceID: req.ServiceID, Namespace: req.Namespace}}, nil
}

func (s *stubControlPlaneServer) AddClusterMember(ctx context.Context, req *apiv1.AddClusterMemberReq) (*apiv1.ClusterStatusResp, error) {
	if s.addClusterMemberFn != nil {
		return s.addClusterMemberFn(ctx, req)
	}
	return &apiv1.ClusterStatusResp{
		NodeID: "m1",
		Role:   "leader",
		Peers:  []apiv1.RaftPeerStatus{{ID: req.NodeID, Address: req.Address, Healthy: true}},
	}, nil
}

func (s *stubControlPlaneServer) RemoveClusterMember(ctx context.Context, req *apiv1.RemoveClusterMemberReq) (*apiv1.ClusterStatusResp, error) {
	if s.removeClusterMemberFn != nil {
		return s.removeClusterMemberFn(ctx, req)
	}
	return &apiv1.ClusterStatusResp{NodeID: "m1", Role: "leader"}, nil
}

func (s *stubControlPlaneServer) CreateHPA(ctx context.Context, req *apiv1.CreateHPAReq) (*apiv1.HPAResp, error) {
	if s.createHPAFn != nil {
		return s.createHPAFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) GetHPA(context.Context, *apiv1.GetHPAReq) (*apiv1.HPAResp, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) ListHPAs(context.Context, *apiv1.ListHPAsReq) (*apiv1.ListHPAsResp, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) UpdateHPA(ctx context.Context, req *apiv1.UpdateHPAReq) (*apiv1.HPAResp, error) {
	if s.updateHPAFn != nil {
		return s.updateHPAFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) DeleteHPA(context.Context, *apiv1.DeleteHPAReq) (*apiv1.HPAResp, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) CreateDaemonSet(ctx context.Context, req *apiv1.CreateDaemonSetReq) (*apiv1.DaemonSetResp, error) {
	if s.createDaemonSetFn != nil {
		return s.createDaemonSetFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) GetDaemonSet(context.Context, *apiv1.GetDaemonSetReq) (*apiv1.DaemonSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) ListDaemonSets(context.Context, *apiv1.ListDaemonSetsReq) (*apiv1.ListDaemonSetsResp, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) UpdateDaemonSet(ctx context.Context, req *apiv1.UpdateDaemonSetReq) (*apiv1.DaemonSetResp, error) {
	if s.updateDaemonSetFn != nil {
		return s.updateDaemonSetFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) DeleteDaemonSet(ctx context.Context, req *apiv1.DeleteDaemonSetReq) (*apiv1.DaemonSetResp, error) {
	if s.deleteDaemonSetFn != nil {
		return s.deleteDaemonSetFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) CreateJob(ctx context.Context, req *apiv1.CreateJobReq) (*apiv1.JobResp, error) {
	if s.createJobFn != nil {
		return s.createJobFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) GetJob(context.Context, *apiv1.GetJobReq) (*apiv1.JobResp, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) ListJobs(context.Context, *apiv1.ListJobsReq) (*apiv1.ListJobsResp, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) DeleteJob(ctx context.Context, req *apiv1.DeleteJobReq) (*apiv1.JobResp, error) {
	if s.deleteJobFn != nil {
		return s.deleteJobFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) CreateCronJob(ctx context.Context, req *apiv1.CreateCronJobReq) (*apiv1.CronJobResp, error) {
	if s.createCronJobFn != nil {
		return s.createCronJobFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) GetCronJob(context.Context, *apiv1.GetCronJobReq) (*apiv1.CronJobResp, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) ListCronJobs(context.Context, *apiv1.ListCronJobsReq) (*apiv1.ListCronJobsResp, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) UpdateCronJob(ctx context.Context, req *apiv1.UpdateCronJobReq) (*apiv1.CronJobResp, error) {
	if s.updateCronJobFn != nil {
		return s.updateCronJobFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) SuspendCronJob(ctx context.Context, req *apiv1.SuspendCronJobReq) (*apiv1.CronJobResp, error) {
	if s.suspendCronJobFn != nil {
		return s.suspendCronJobFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) TriggerCronJob(ctx context.Context, req *apiv1.TriggerCronJobReq) (*apiv1.JobResp, error) {
	if s.triggerCronJobFn != nil {
		return s.triggerCronJobFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) DeleteCronJob(ctx context.Context, req *apiv1.DeleteCronJobReq) (*apiv1.CronJobResp, error) {
	if s.deleteCronJobFn != nil {
		return s.deleteCronJobFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) CreateStatefulSet(ctx context.Context, req *apiv1.CreateStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	if s.createStatefulSetFn != nil {
		return s.createStatefulSetFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) GetStatefulSet(context.Context, *apiv1.GetStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) ListStatefulSets(context.Context, *apiv1.ListStatefulSetsReq) (*apiv1.ListStatefulSetsResp, error) {
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) UpdateStatefulSet(ctx context.Context, req *apiv1.UpdateStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	if s.updateStatefulSetFn != nil {
		return s.updateStatefulSetFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) ScaleStatefulSet(ctx context.Context, req *apiv1.ScaleStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	if s.scaleStatefulSetFn != nil {
		return s.scaleStatefulSetFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) ForceDeleteStatefulSetPod(ctx context.Context, req *apiv1.ForceDeleteStatefulSetPodReq) (*apiv1.ContainerResp, error) {
	if s.forceDeleteStatefulSetPodFn != nil {
		return s.forceDeleteStatefulSetPodFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "not implemented")
}
func (s *stubControlPlaneServer) DeleteStatefulSet(ctx context.Context, req *apiv1.DeleteStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	if s.deleteStatefulSetFn != nil {
		return s.deleteStatefulSetFn(ctx, req)
	}
	return nil, status.Error(codes.Unimplemented, "not implemented")
}

type stubRaftServer struct {
	mu       sync.Mutex
	snapData []byte
	lastVote *apiv1.RequestVoteReq
	lastAE   *apiv1.AppendEntriesReq
}

func (s *stubRaftServer) RequestVote(_ context.Context, req *apiv1.RequestVoteReq) (*apiv1.RequestVoteResp, error) {
	s.mu.Lock()
	s.lastVote = req
	s.mu.Unlock()
	// PreVote 请求返回赞成，非 PreVote 且 LastLogTerm==0 返回拒绝以验证 false 字段不被 omitempty 丢失。
	return &apiv1.RequestVoteResp{
		Term:        req.Term,
		VoteGranted: req.PreVote || req.LastLogTerm > 0,
	}, nil
}

func (s *stubRaftServer) AppendEntries(_ context.Context, req *apiv1.AppendEntriesReq) (*apiv1.AppendEntriesResp, error) {
	s.mu.Lock()
	s.lastAE = req
	s.mu.Unlock()
	if req.PrevLogTerm == 99 {
		return &apiv1.AppendEntriesResp{
			Term:          req.Term + 1,
			Success:       false,
			ConflictTerm:  7,
			ConflictIndex: 12,
		}, nil
	}
	return &apiv1.AppendEntriesResp{
		Term:    req.Term,
		Success: true,
	}, nil
}

func (s *stubRaftServer) InstallSnapshot(_ context.Context, req *apiv1.InstallSnapshotReq) (*apiv1.InstallSnapshotResp, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if req.Offset == 0 {
		s.snapData = nil
	}
	if int(req.Offset) != len(s.snapData) {
		return &apiv1.InstallSnapshotResp{Term: req.Term, Accepted: false}, nil
	}
	s.snapData = append(s.snapData, req.Data...)
	return &apiv1.InstallSnapshotResp{Term: req.Term, Accepted: true}, nil
}

func handleStubExecStream(recv func() (*apiv1.ExecFrame, error), send func(*apiv1.ExecFrame) error) error {
	first, err := recv()
	if err != nil {
		return err
	}
	if first.Init == nil || first.Init.ContainerID == "" || len(first.Init.Command) == 0 {
		return status.Error(codes.InvalidArgument, "first frame must include init with container_id and command")
	}

	var stdinBuf bytes.Buffer
	var sawResize bool
	var sawCloseStdin bool
	for {
		frame, err := recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		if frame.Stream == "stdin" {
			stdinBuf.Write(frame.Data)
		}
		if frame.Resize != nil && frame.Resize.Rows == 40 && frame.Resize.Cols == 120 {
			sawResize = true
		}
		if frame.CloseStdin {
			sawCloseStdin = true
			break
		}
	}
	if !sawResize || !sawCloseStdin {
		return status.Error(codes.FailedPrecondition, "missing resize or close_stdin frame")
	}

	if err := send(&apiv1.ExecFrame{Stream: "stdout", Data: stdinBuf.Bytes()}); err != nil {
		return err
	}
	if err := send(&apiv1.ExecFrame{Stream: "stderr", Data: []byte("warn:" + first.Init.ContainerID)}); err != nil {
		return err
	}
	return send(&apiv1.ExecFrame{Exited: true, ExitCode: 7})
}

type stubAgentControlServer struct {
	lastHeartbeatReq *apiv1.HeartbeatReq
}

func (s *stubAgentControlServer) RegisterNode(_ context.Context, req *apiv1.RegisterNodeReq) (*apiv1.RegisterNodeResp, error) {
	return &apiv1.RegisterNodeResp{
		Node: domain.NodeRecord{
			ID:             req.NodeID,
			Address:        req.Address,
			Connectivity:   domain.NodeReady,
			Capacity:       req.Capacity,
			PortRangeStart: req.PortRangeStart,
			PortRangeEnd:   req.PortRangeEnd,
			Labels:         req.Labels,
		},
		HeartbeatIntervalMs: 1000,
		LeaseTTLMs:          5000,
	}, nil
}

func (s *stubAgentControlServer) Heartbeat(_ context.Context, req *apiv1.HeartbeatReq) (*apiv1.HeartbeatResp, error) {
	s.lastHeartbeatReq = req
	leaseExp := time.Date(2027, 1, 1, 5, 0, 0, 0, time.UTC)
	return &apiv1.HeartbeatResp{
		DesiredAssignments: []apiv1.ContainerAssignment{
			{
				ContainerID: "ctr-assign-1",
				Epoch:       2,
				Spec: domain.ContainerSpec{
					Image:         "busybox:latest",
					Resources:     domain.ResourceSpec{CPUMillis: 500, MemoryMB: 128, DiskMB: 256},
					RestartPolicy: domain.RestartOnFailure,
					MaxRestarts:   3,
				},
			},
		},
		FenceStops: []apiv1.FenceStop{
			{
				ContainerID: req.Containers[0].ContainerID,
				Epoch:       req.Containers[0].Epoch,
				Reason:      "stale epoch",
			},
		},
		LeaseExpiresAt: leaseExp,
	}, nil
}

func (s *stubAgentControlServer) DeregisterNode(_ context.Context, _ *apiv1.DeregisterNodeReq) (*apiv1.DeregisterNodeResp, error) {
	return &apiv1.DeregisterNodeResp{Accepted: true}, nil
}

type stubNodeAgentServer struct{}

func (s *stubNodeAgentServer) DispatchContainer(_ context.Context, req *apiv1.DispatchReq) (*apiv1.AckResp, error) {
	return &apiv1.AckResp{
		Accepted: true,
		Message:  req.Assignment.ContainerID,
	}, nil
}

func (s *stubNodeAgentServer) StopContainer(_ context.Context, req *apiv1.StopReq) (*apiv1.AckResp, error) {
	return &apiv1.AckResp{
		Accepted: req.Remove,
		Message:  req.ContainerID,
	}, nil
}

func (s *stubNodeAgentServer) StreamLogs(req *apiv1.StreamLogsReq, stream apiv1.NodeAgentService_StreamLogsServer) error {
	for i := 0; i < req.Tail; i++ {
		if err := stream.Send(&apiv1.LogEntry{
			Timestamp: time.Date(2027, 1, 1, 5, 0, i, 0, time.UTC),
			Stream:    "stdout",
			Line:      "agent-line",
		}); err != nil {
			return err
		}
	}
	return nil
}

func (s *stubNodeAgentServer) Exec(stream apiv1.NodeAgentService_ExecServer) error {
	return handleStubExecStream(stream.Recv, stream.Send)
}

func (s *stubNodeAgentServer) GetStats(_ context.Context, req *apiv1.GetStatsReq) (*apiv1.GetStatsResp, error) {
	return &apiv1.GetStatsResp{
		Stats: []domain.ContainerStats{
			{
				ContainerID:      req.ContainerID,
				NodeID:           "node-1",
				Epoch:            2,
				CPUUsageNanos:    99000000,
				CPUPercent:       15.25,
				MemoryBytes:      32 * 1024 * 1024,
				MemoryLimitBytes: 128 * 1024 * 1024,
				PidsCurrent:      3,
				PidsLimit:        64,
				CollectedAt:      time.Date(2027, 1, 1, 6, 2, 0, 0, time.UTC),
			},
		},
	}, nil
}

func startBufconnServer(t *testing.T, useRawServer bool, register func(*grpc.Server), opts ...grpc.ServerOption) *bufconn.Listener {
	t.Helper()
	lis := bufconn.Listen(testBufSize)
	var srv *grpc.Server
	if useRawServer {
		srv = grpc.NewServer(opts...)
	} else {
		srv = apiv1.NewServer(opts...)
	}
	// gRPC 要求在 Serve 启动前完成全部服务注册，避免并发竞争触发 FATAL。
	register(srv)
	go func() {
		_ = srv.Serve(lis)
	}()
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
	})
	return lis
}

func dialBufconn(t *testing.T, lis *bufconn.Listener, useHelperDial bool) *grpc.ClientConn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	baseOpts := []grpc.DialOption{
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
			return lis.Dial()
		}),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	}

	var (
		conn *grpc.ClientConn
		err  error
	)
	if useHelperDial {
		conn, err = apiv1.Dial(ctx, "bufnet", baseOpts...)
	} else {
		dialOpts := append(apiv1.DialOptions(), baseOpts...)
		conn, err = grpc.DialContext(ctx, "bufnet", dialOpts...)
	}
	if err != nil {
		t.Fatalf("dial bufconn failed: %v", err)
	}
	t.Cleanup(func() {
		_ = conn.Close()
	})
	return conn
}

func TestGRPCUnaryRoundtripAndStatusError(t *testing.T) {
	now := time.Date(2027, 1, 1, 4, 55, 0, 0, time.UTC)
	var seenMethods []string
	interceptor := func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		seenMethods = append(seenMethods, info.FullMethod)
		return handler(ctx, req)
	}

	lis := startBufconnServer(t, false, func(srv *grpc.Server) {
		apiv1.RegisterControlPlaneServiceServer(srv, &stubControlPlaneServer{
			createFn: func(_ context.Context, req *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error) {
				if req.Spec.Image == "" {
					return nil, status.Error(codes.InvalidArgument, "image must not be empty")
				}
				return &apiv1.CreateContainerResp{
					Container: domain.ContainerRecord{
						ID:             "ctr-1",
						Name:           req.Name,
						Spec:           req.Spec,
						NodeID:         "node-1",
						DesiredState:   domain.DesiredRunning,
						ActualState:    domain.ActualScheduled,
						AssignedPorts:  req.Spec.Ports,
						PlacementEpoch: 1,
						Version:        2,
						CreatedAt:      now,
						UpdatedAt:      now,
					},
					Replayed: true,
				}, nil
			},
		})
		apiv1.RegisterAgentControlServiceServer(srv, &stubAgentControlServer{})
		apiv1.RegisterNodeAgentServiceServer(srv, &stubNodeAgentServer{})
	}, grpc.UnaryInterceptor(interceptor))

	conn := dialBufconn(t, lis, true)
	cpClient := apiv1.NewControlPlaneServiceClient(conn)

	wantReq := &apiv1.CreateContainerReq{
		IdempotencyKey: "idem-001",
		Name:           "web",
		FailFast:       true,
		Spec: domain.ContainerSpec{
			Image:   "nginx:1.25",
			Command: []string{"/bin/sh", "-c"},
			Args:    []string{"echo ok"},
			Env:     map[string]string{"ENV": "test"},
			Resources: domain.ResourceSpec{
				CPUMillis: 1000,
				MemoryMB:  512,
				DiskMB:    1024,
			},
			Ports: []domain.PortMapping{
				{ContainerPort: 80, HostPort: 8080, Protocol: "tcp"},
			},
			NodeSelector:  map[string]string{"zone": "sg"},
			RestartPolicy: domain.RestartOnFailure,
			MaxRestarts:   3,
		},
	}

	resp, err := cpClient.CreateContainer(context.Background(), wantReq)
	if err != nil {
		t.Fatalf("CreateContainer unexpected error: %v", err)
	}
	if !resp.Replayed || resp.Container.ID != "ctr-1" || resp.Container.Name != "web" {
		t.Fatalf("unexpected container response: %+v", resp)
	}
	if resp.Container.Spec.Image != "nginx:1.25" || resp.Container.Spec.Env["ENV"] != "test" {
		t.Fatalf("spec roundtrip mismatch: %+v", resp.Container.Spec)
	}
	if resp.Container.Spec.Resources.CPUMillis != 1000 || resp.Container.Spec.Ports[0].HostPort != 8080 {
		t.Fatalf("resource/port roundtrip mismatch: %+v", resp.Container.Spec)
	}
	if !resp.Container.CreatedAt.Equal(now) {
		t.Fatalf("timestamp roundtrip mismatch: got %v want %v", resp.Container.CreatedAt, now)
	}

	// 验证 gRPC Status 错误码与消息能通过 HTTP/2 Trailer 完整保留。
	_, err = cpClient.CreateContainer(context.Background(), &apiv1.CreateContainerReq{})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected codes.InvalidArgument, got %v (%v)", status.Code(err), err)
	}

	// 验证 AgentControlService 与 NodeAgentService Unary 契约同样完整往返。
	acClient := apiv1.NewAgentControlServiceClient(conn)
	regResp, err := acClient.RegisterNode(context.Background(), &apiv1.RegisterNodeReq{
		NodeID:         "node-1",
		Address:        "127.0.0.1:9001",
		Capacity:       domain.ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 10240},
		PortRangeStart: 20000,
		PortRangeEnd:   29999,
		Labels:         map[string]string{"zone": "sg"},
	})
	if err != nil {
		t.Fatalf("RegisterNode failed: %v", err)
	}
	if regResp.Node.ID != "node-1" || regResp.HeartbeatIntervalMs != 1000 || regResp.LeaseTTLMs != 5000 {
		t.Fatalf("unexpected RegisterNode response: %+v", regResp)
	}

	hbResp, err := acClient.Heartbeat(context.Background(), &apiv1.HeartbeatReq{
		NodeID: "node-1",
		Containers: []apiv1.ContainerStatusReport{
			{
				ContainerID:   "ctr-stale",
				Epoch:         1,
				ActualState:   domain.ActualRunning,
				Pid:           1234,
				ExitCode:      0,
				Message:       "running",
				AssignedPorts: []domain.PortMapping{{ContainerPort: 80, HostPort: 20001, Protocol: "tcp"}},
				IPAddress:     "10.88.0.2",
			},
		},
	})
	if err != nil {
		t.Fatalf("Heartbeat failed: %v", err)
	}
	if len(hbResp.DesiredAssignments) != 1 || hbResp.DesiredAssignments[0].Epoch != 2 {
		t.Fatalf("unexpected desired assignments: %+v", hbResp.DesiredAssignments)
	}
	if len(hbResp.FenceStops) != 1 || hbResp.FenceStops[0].ContainerID != "ctr-stale" {
		t.Fatalf("unexpected fence stops: %+v", hbResp.FenceStops)
	}

	naClient := apiv1.NewNodeAgentServiceClient(conn)
	ack, err := naClient.DispatchContainer(context.Background(), &apiv1.DispatchReq{
		Assignment: hbResp.DesiredAssignments[0],
	})
	if err != nil || !ack.Accepted || ack.Message != "ctr-assign-1" {
		t.Fatalf("unexpected DispatchContainer result: ack=%+v err=%v", ack, err)
	}

	stopAck, err := naClient.StopContainer(context.Background(), &apiv1.StopReq{
		ContainerID:    "ctr-assign-1",
		Epoch:          2,
		GracePeriodSec: 5,
		Remove:         true,
	})
	if err != nil || !stopAck.Accepted || stopAck.Message != "ctr-assign-1" {
		t.Fatalf("unexpected NodeAgent StopContainer result: ack=%+v err=%v", stopAck, err)
	}

	deregResp, err := acClient.DeregisterNode(context.Background(), &apiv1.DeregisterNodeReq{NodeID: "node-1"})
	if err != nil || !deregResp.Accepted {
		t.Fatalf("unexpected DeregisterNode result: resp=%+v err=%v", deregResp, err)
	}

	wantMethods := []string{
		"/provisioner.v1.ControlPlaneService/CreateContainer",
		"/provisioner.v1.ControlPlaneService/CreateContainer",
		"/provisioner.v1.AgentControlService/RegisterNode",
		"/provisioner.v1.AgentControlService/Heartbeat",
		"/provisioner.v1.NodeAgentService/DispatchContainer",
		"/provisioner.v1.NodeAgentService/StopContainer",
		"/provisioner.v1.AgentControlService/DeregisterNode",
	}
	if len(seenMethods) != len(wantMethods) {
		t.Fatalf("interceptor saw %d methods (%v), want %d (%v)", len(seenMethods), seenMethods, len(wantMethods), wantMethods)
	}
	for i := range wantMethods {
		if seenMethods[i] != wantMethods[i] {
			t.Fatalf("method[%d] = %q, want %q", i, seenMethods[i], wantMethods[i])
		}
	}
}

func TestGRPCServerStreamLogsAndCancel(t *testing.T) {
	serverExited := make(chan struct{})
	lis := startBufconnServer(t, false, func(srv *grpc.Server) {
		apiv1.RegisterControlPlaneServiceServer(srv, &stubControlPlaneServer{
			streamFn: func(req *apiv1.StreamLogsReq, stream apiv1.ControlPlaneService_StreamContainerLogsServer) error {
				defer close(serverExited)
				if req.ContainerID != "ctr-stream" || !req.Follow {
					return status.Error(codes.InvalidArgument, "unexpected stream request")
				}
				for seq := 1; ; seq++ {
					select {
					case <-stream.Context().Done():
						return stream.Context().Err()
					default:
						err := stream.Send(&apiv1.LogEntry{
							Timestamp: time.Now().UTC(),
							Stream:    "stdout",
							Line:      "log-line",
						})
						if err != nil {
							return err
						}
						if seq >= 2 {
							// 发送完前两条后等待客户端取消，验证 stream.Context().Done() 能可靠唤醒服务端。
							<-stream.Context().Done()
							return stream.Context().Err()
						}
					}
				}
			},
		})
		apiv1.RegisterNodeAgentServiceServer(srv, &stubNodeAgentServer{})
	})

	conn := dialBufconn(t, lis, true)
	cpClient := apiv1.NewControlPlaneServiceClient(conn)

	ctx, cancel := context.WithCancel(context.Background())
	stream, err := cpClient.StreamContainerLogs(ctx, &apiv1.StreamLogsReq{
		ContainerID: "ctr-stream",
		Follow:      true,
		Tail:        10,
	})
	if err != nil {
		t.Fatalf("StreamContainerLogs start failed: %v", err)
	}

	for i := 0; i < 2; i++ {
		entry, err := stream.Recv()
		if err != nil {
			t.Fatalf("stream.Recv[%d] failed: %v", i, err)
		}
		if entry.Stream != "stdout" || entry.Line != "log-line" || entry.Timestamp.IsZero() {
			t.Fatalf("unexpected log entry[%d]: %+v", i, entry)
		}
	}

	// 客户端接收 2 条后主动取消，服务端必须在短时间内退出且不阻塞。
	cancel()

	select {
	case <-serverExited:
	case <-time.After(3 * time.Second):
		t.Fatal("server stream handler did not exit after client cancel")
	}

	_, err = stream.Recv()
	if err == nil || status.Code(err) != codes.Canceled {
		t.Fatalf("expected Canceled after client cancel, got %v (code=%v)", err, status.Code(err))
	}

	// 同时验证 NodeAgentService.StreamLogs 正常结束返回 io.EOF。
	naClient := apiv1.NewNodeAgentServiceClient(conn)
	naStream, err := naClient.StreamLogs(context.Background(), &apiv1.StreamLogsReq{
		ContainerID: "ctr-agent",
		Tail:        2,
	})
	if err != nil {
		t.Fatalf("NodeAgent StreamLogs failed: %v", err)
	}
	count := 0
	for {
		_, err := naStream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("unexpected NodeAgent Recv error: %v", err)
		}
		count++
	}
	if count != 2 {
		t.Fatalf("expected 2 agent log entries, got %d", count)
	}
}

func TestGRPCContentSubtypeNegotiationOnRawServer(t *testing.T) {
	// 验证通过 init() 注册 json codec 后，未调用 apiv1.NewServer 的标准 grpc.NewServer()
	// 也能通过 application/grpc+json content-subtype 与 apiv1.DialOptions() 正常通信。
	lis := startBufconnServer(t, true, func(srv *grpc.Server) {
		apiv1.RegisterControlPlaneServiceServer(srv, &stubControlPlaneServer{
			createFn: func(_ context.Context, req *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error) {
				return &apiv1.CreateContainerResp{
					Container: domain.ContainerRecord{ID: "raw-" + req.Name},
				}, nil
			},
		})
	})

	conn := dialBufconn(t, lis, false)
	client := apiv1.NewControlPlaneServiceClient(conn)
	resp, err := client.CreateContainer(context.Background(), &apiv1.CreateContainerReq{Name: "ok"})
	if err != nil {
		t.Fatalf("raw grpc.NewServer negotiation failed: %v", err)
	}
	if resp.Container.ID != "raw-ok" {
		t.Fatalf("unexpected response: %+v", resp)
	}
}

func TestGRPCControlPlaneRemainingUnaryMethodsAndCodec(t *testing.T) {
	codec := encoding.GetCodec(apiv1.CodecName)
	if codec == nil {
		t.Fatalf("expected codec %q to be registered", apiv1.CodecName)
	}
	var emptyReq apiv1.ListNodesReq
	if err := codec.Unmarshal(nil, &emptyReq); err != nil {
		t.Fatalf("expected empty payload to decode cleanly, got: %v", err)
	}
	if err := codec.Unmarshal([]byte("{invalid"), &emptyReq); err == nil {
		t.Fatal("expected malformed JSON payload to return error")
	}

	lis := startBufconnServer(t, false, func(srv *grpc.Server) {
		apiv1.RegisterControlPlaneServiceServer(srv, &stubControlPlaneServer{})
	})
	conn := dialBufconn(t, lis, true)
	cp := apiv1.NewControlPlaneServiceClient(conn)

	if resp, err := cp.GetContainer(context.Background(), &apiv1.GetContainerReq{ID: "c1"}); err != nil || resp.Container.ID != "c1" {
		t.Fatalf("GetContainer failed: resp=%+v err=%v", resp, err)
	}
	if resp, err := cp.ListContainers(context.Background(), &apiv1.ListContainersReq{
		NodeID:       "n1",
		DesiredState: domain.DesiredRunning,
		ActualState:  domain.ActualRunning,
	}); err != nil || len(resp.Containers) != 1 || resp.Containers[0].ID != "n1" {
		t.Fatalf("ListContainers failed: resp=%+v err=%v", resp, err)
	}
	if resp, err := cp.StopContainer(context.Background(), &apiv1.StopContainerReq{ID: "c1", GracePeriodSec: 3}); err != nil || resp.Container.DesiredState != domain.DesiredStopped {
		t.Fatalf("StopContainer failed: resp=%+v err=%v", resp, err)
	}
	if resp, err := cp.StartContainer(context.Background(), &apiv1.StartContainerReq{ID: "c1"}); err != nil || resp.Container.DesiredState != domain.DesiredRunning {
		t.Fatalf("StartContainer failed: resp=%+v err=%v", resp, err)
	}
	if resp, err := cp.DeleteContainer(context.Background(), &apiv1.DeleteContainerReq{ID: "c1"}); err != nil || resp.Container.DesiredState != domain.DesiredDeleted {
		t.Fatalf("DeleteContainer failed: resp=%+v err=%v", resp, err)
	}
	if resp, err := cp.ListNodes(context.Background(), &apiv1.ListNodesReq{}); err != nil || len(resp.Nodes) != 1 || resp.Nodes[0].ID != "node-1" {
		t.Fatalf("ListNodes failed: resp=%+v err=%v", resp, err)
	}
	if resp, err := cp.DrainNode(context.Background(), &apiv1.DrainNodeReq{NodeID: "node-1", Evict: true}); err != nil || !resp.Node.Draining {
		t.Fatalf("DrainNode failed: resp=%+v err=%v", resp, err)
	}
	if resp, err := cp.UncordonNode(context.Background(), &apiv1.UncordonNodeReq{NodeID: "node-1"}); err != nil || resp.Node.Draining {
		t.Fatalf("UncordonNode failed: resp=%+v err=%v", resp, err)
	}
}

func TestGRPCContractsPhase3EventsStatsAndBidiExec(t *testing.T) {
	agentCtrlStub := &stubAgentControlServer{}
	lis := startBufconnServer(t, false, func(srv *grpc.Server) {
		apiv1.RegisterControlPlaneServiceServer(srv, &stubControlPlaneServer{})
		apiv1.RegisterAgentControlServiceServer(srv, agentCtrlStub)
		apiv1.RegisterNodeAgentServiceServer(srv, &stubNodeAgentServer{})
	})
	conn := dialBufconn(t, lis, true)

	cp := apiv1.NewControlPlaneServiceClient(conn)
	ac := apiv1.NewAgentControlServiceClient(conn)
	na := apiv1.NewNodeAgentServiceClient(conn)

	// 1. 验证 Heartbeat 扩展字段（Ready/ProbeMessage/RestartCount/Stats + Events）完整往返。
	ts := time.Date(2027, 1, 1, 6, 0, 0, 0, time.UTC)
	_, err := ac.Heartbeat(context.Background(), &apiv1.HeartbeatReq{
		NodeID: "node-1",
		Containers: []apiv1.ContainerStatusReport{
			{
				ContainerID:  "ctr-obs",
				Epoch:        2,
				ActualState:  domain.ActualRunning,
				Ready:        true,
				ProbeMessage: "http 200 ok",
				RestartCount: 2,
				Stats: &domain.ContainerStats{
					ContainerID:   "ctr-obs",
					NodeID:        "node-1",
					Epoch:         2,
					CPUUsageNanos: 500000,
					CPUPercent:    12.5,
					MemoryBytes:   4096,
					PidsCurrent:   2,
					CollectedAt:   ts,
				},
			},
		},
		Events: []apiv1.AgentEvent{
			{
				ID:          "aev-1",
				Timestamp:   ts,
				Type:        domain.EventNormal,
				Reason:      "ReadinessPassed",
				ContainerID: "ctr-obs",
				Epoch:       2,
				Message:     "http probe succeeded",
			},
		},
	})
	if err != nil {
		t.Fatalf("Heartbeat with Phase 3 fields failed: %v", err)
	}
	gotHB := agentCtrlStub.lastHeartbeatReq
	if gotHB == nil || len(gotHB.Containers) != 1 || !gotHB.Containers[0].Ready || gotHB.Containers[0].RestartCount != 2 {
		t.Fatalf("heartbeat container status fields mismatch: %+v", gotHB)
	}
	if gotHB.Containers[0].ProbeMessage != "http 200 ok" || gotHB.Containers[0].Stats == nil || gotHB.Containers[0].Stats.CPUPercent != 12.5 {
		t.Fatalf("heartbeat probe/stats fields mismatch: %+v", gotHB.Containers[0])
	}
	if len(gotHB.Events) != 1 || gotHB.Events[0].Reason != "ReadinessPassed" || gotHB.Events[0].Type != domain.EventNormal {
		t.Fatalf("heartbeat events mismatch: %+v", gotHB.Events)
	}

	// 2. 验证 ListEvents / StreamEvents / GetContainerStats / NodeAgent.GetStats。
	evResp, err := cp.ListEvents(context.Background(), &apiv1.ListEventsReq{
		ResourceKind: "Container",
		ResourceID:   "ctr-obs",
		NodeID:       "node-1",
		Reason:       "ReadinessPassed",
		SinceSeq:     10,
		Limit:        5,
	})
	if err != nil || len(evResp.Events) != 1 || evResp.Events[0].Seq != 11 || evResp.Events[0].ResourceID != "ctr-obs" {
		t.Fatalf("ListEvents mismatch: resp=%+v err=%v", evResp, err)
	}

	evStream, err := cp.StreamEvents(context.Background(), &apiv1.ListEventsReq{
		ResourceKind: "Container",
		ResourceID:   "ctr-obs",
		NodeID:       "node-1",
		Reason:       "LivenessFailed",
		SinceSeq:     20,
		Limit:        2,
	})
	if err != nil {
		t.Fatalf("StreamEvents failed: %v", err)
	}
	var streamedSeqs []uint64
	for {
		ev, err := evStream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("StreamEvents Recv failed: %v", err)
		}
		streamedSeqs = append(streamedSeqs, ev.Seq)
	}
	if len(streamedSeqs) != 2 || streamedSeqs[0] != 21 || streamedSeqs[1] != 22 {
		t.Fatalf("StreamEvents sequences mismatch: %v", streamedSeqs)
	}

	statsResp, err := cp.GetContainerStats(context.Background(), &apiv1.GetContainerStatsReq{
		ContainerID: "ctr-obs",
		NodeID:      "node-1",
	})
	if err != nil || len(statsResp.Stats) != 1 || statsResp.Stats[0].CPUPercent != 42.5 || statsResp.Stats[0].PidsCurrent != 5 {
		t.Fatalf("GetContainerStats mismatch: resp=%+v err=%v", statsResp, err)
	}

	naStatsResp, err := na.GetStats(context.Background(), &apiv1.GetStatsReq{ContainerID: "ctr-obs"})
	if err != nil || len(naStatsResp.Stats) != 1 || naStatsResp.Stats[0].CPUPercent != 15.25 || naStatsResp.Stats[0].MemoryBytes != 32*1024*1024 {
		t.Fatalf("NodeAgent GetStats mismatch: resp=%+v err=%v", naStatsResp, err)
	}

	// 3. 验证 ControlPlaneService.ExecContainer 与 NodeAgentService.Exec 双向流。
	verifyExec := func(name string, send func(*apiv1.ExecFrame) error, recv func() (*apiv1.ExecFrame, error)) {
		t.Helper()
		if err := send(&apiv1.ExecFrame{
			Init: &apiv1.ExecInit{
				ContainerID: "ctr-exec",
				Command:     []string{"/bin/sh", "-c", "cat"},
				Env:         map[string]string{"FOO": "bar"},
				WorkDir:     "/tmp",
				TTY:         true,
				Rows:        24,
				Cols:        80,
			},
		}); err != nil {
			t.Fatalf("%s send Init failed: %v", name, err)
		}
		if err := send(&apiv1.ExecFrame{Stream: "stdin", Data: []byte("hello-exec\n")}); err != nil {
			t.Fatalf("%s send stdin failed: %v", name, err)
		}
		if err := send(&apiv1.ExecFrame{Resize: &apiv1.ExecResize{Rows: 40, Cols: 120}}); err != nil {
			t.Fatalf("%s send resize failed: %v", name, err)
		}
		if err := send(&apiv1.ExecFrame{CloseStdin: true}); err != nil {
			t.Fatalf("%s send close_stdin failed: %v", name, err)
		}

		var gotStdout, gotStderr string
		var gotExited bool
		var gotCode int32
		for {
			frame, err := recv()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				t.Fatalf("%s recv failed: %v", name, err)
			}
			switch frame.Stream {
			case "stdout":
				gotStdout += string(frame.Data)
			case "stderr":
				gotStderr += string(frame.Data)
			}
			if frame.Exited {
				gotExited = true
				gotCode = frame.ExitCode
			}
		}
		if gotStdout != "hello-exec\n" || gotStderr != "warn:ctr-exec" || !gotExited || gotCode != 7 {
			t.Fatalf("%s result mismatch: stdout=%q stderr=%q exited=%v code=%d", name, gotStdout, gotStderr, gotExited, gotCode)
		}
	}

	cpExec, err := cp.ExecContainer(context.Background())
	if err != nil {
		t.Fatalf("ExecContainer open failed: %v", err)
	}
	verifyExec("ControlPlane.ExecContainer", cpExec.Send, cpExec.Recv)

	naExec, err := na.Exec(context.Background())
	if err != nil {
		t.Fatalf("NodeAgent.Exec open failed: %v", err)
	}
	verifyExec("NodeAgent.Exec", naExec.Send, naExec.Recv)
}

func TestRaftServiceRoundTripAndBinaryPayload(t *testing.T) {
	raftStub := &stubRaftServer{}
	lis := startBufconnServer(t, false, func(srv *grpc.Server) {
		apiv1.RegisterControlPlaneServiceServer(srv, &stubControlPlaneServer{})
		apiv1.RegisterRaftServiceServer(srv, raftStub)
	})
	conn := dialBufconn(t, lis, true)

	// 1. 验证 ControlPlaneService.GetClusterStatus 契约往返。
	cpClient := apiv1.NewControlPlaneServiceClient(conn)
	csResp, err := cpClient.GetClusterStatus(context.Background(), &apiv1.ClusterStatusReq{})
	if err != nil {
		t.Fatalf("GetClusterStatus failed: %v", err)
	}
	if csResp.NodeID != "m1" || csResp.Role != "leader" || csResp.Term != 5 || csResp.LeaderAddr != "127.0.0.1:9090" {
		t.Fatalf("GetClusterStatus header mismatch: %+v", csResp)
	}
	if csResp.CommitIndex != 42 || csResp.AppliedIndex != 41 || csResp.LastLogIndex != 45 || csResp.SnapshotIndex != 10 {
		t.Fatalf("GetClusterStatus indices mismatch: %+v", csResp)
	}
	if len(csResp.Peers) != 2 || !csResp.Peers[0].Healthy || csResp.Peers[0].MatchIndex != 42 || csResp.Peers[1].Healthy {
		t.Fatalf("GetClusterStatus peers mismatch: %+v", csResp.Peers)
	}

	// 2. 验证 RaftService.RequestVote（含 PreVote）。
	raftClient := apiv1.NewRaftServiceClient(conn)
	pvResp, err := raftClient.RequestVote(context.Background(), &apiv1.RequestVoteReq{
		Term:         8,
		CandidateID:  "m2",
		LastLogIndex: 40,
		LastLogTerm:  7,
		PreVote:      true,
	})
	if err != nil || pvResp.Term != 8 || !pvResp.VoteGranted {
		t.Fatalf("PreVote RequestVote mismatch: resp=%+v err=%v", pvResp, err)
	}
	if !raftStub.lastVote.PreVote || raftStub.lastVote.CandidateID != "m2" {
		t.Fatalf("server did not receive PreVote fields: %+v", raftStub.lastVote)
	}

	denyResp, err := raftClient.RequestVote(context.Background(), &apiv1.RequestVoteReq{
		Term:         9,
		CandidateID:  "m3",
		LastLogIndex: 1,
		LastLogTerm:  0,
		PreVote:      false,
	})
	if err != nil || denyResp.VoteGranted {
		t.Fatalf("expected vote denied, got resp=%+v err=%v", denyResp, err)
	}

	// 3. 验证 RaftService.AppendEntries（二进制载荷与 ConflictTerm/ConflictIndex）。
	binPayload := []byte{0x00, 0x01, 0xfe, 0xff, '{', '}', 0x80, '\n'}
	aeResp, err := raftClient.AppendEntries(context.Background(), &apiv1.AppendEntriesReq{
		Term:         9,
		LeaderID:     "m1",
		PrevLogIndex: 30,
		PrevLogTerm:  99,
		Entries: []apiv1.RaftLogEntry{
			{Index: 31, Term: 9, Type: "command", Data: binPayload},
		},
		LeaderCommit: 29,
	})
	if err != nil {
		t.Fatalf("AppendEntries failed: %v", err)
	}
	if aeResp.Success || aeResp.Term != 10 || aeResp.ConflictTerm != 7 || aeResp.ConflictIndex != 12 {
		t.Fatalf("AppendEntries conflict mismatch: %+v", aeResp)
	}
	if len(raftStub.lastAE.Entries) != 1 || !bytes.Equal(raftStub.lastAE.Entries[0].Data, binPayload) {
		t.Fatalf("AppendEntries binary payload mismatch: %+v", raftStub.lastAE.Entries)
	}
	if raftStub.lastAE.Entries[0].Type != "command" || raftStub.lastAE.Entries[0].Index != 31 {
		t.Fatalf("AppendEntries entry metadata mismatch: %+v", raftStub.lastAE.Entries[0])
	}

	// 4. 验证 RaftService.InstallSnapshot 分块二进制传输（Offset/Data/Done）。
	fullSnap := []byte{0x00, 0xde, 0xad, 0xbe, 0xef, 0x10, 0x20, 0x7f, 0xff, 0x42}
	chunk1 := fullSnap[:4]
	chunk2 := fullSnap[4:]
	snapResp1, err := raftClient.InstallSnapshot(context.Background(), &apiv1.InstallSnapshotReq{
		Term:              10,
		LeaderID:          "m1",
		LastIncludedIndex: 100,
		LastIncludedTerm:  9,
		Offset:            0,
		Data:              chunk1,
		Done:              false,
	})
	if err != nil || !snapResp1.Accepted || snapResp1.Term != 10 {
		t.Fatalf("InstallSnapshot chunk1 mismatch: resp=%+v err=%v", snapResp1, err)
	}
	snapResp2, err := raftClient.InstallSnapshot(context.Background(), &apiv1.InstallSnapshotReq{
		Term:              10,
		LeaderID:          "m1",
		LastIncludedIndex: 100,
		LastIncludedTerm:  9,
		Offset:            uint64(len(chunk1)),
		Data:              chunk2,
		Done:              true,
	})
	if err != nil || !snapResp2.Accepted {
		t.Fatalf("InstallSnapshot chunk2 mismatch: resp=%+v err=%v", snapResp2, err)
	}
	if !bytes.Equal(raftStub.snapData, fullSnap) {
		t.Fatalf("reassembled snapshot mismatch: got %x want %x", raftStub.snapData, fullSnap)
	}
}

func TestParseMasterAddrs(t *testing.T) {
	got, err := apiv1.ParseMasterAddrs(" 127.0.0.1:9090 , , 127.0.0.1:9091,127.0.0.1:9090, 127.0.0.1:9092 ")
	if err != nil {
		t.Fatalf("ParseMasterAddrs unexpected error: %v", err)
	}
	want := []string{"127.0.0.1:9090", "127.0.0.1:9091", "127.0.0.1:9092"}
	if len(got) != len(want) {
		t.Fatalf("ParseMasterAddrs len mismatch: got %v want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("ParseMasterAddrs[%d] = %q, want %q", i, got[i], want[i])
		}
	}

	for _, bad := range []string{"", "   ", ",,,", " , , "} {
		if _, err := apiv1.ParseMasterAddrs(bad); err == nil {
			t.Fatalf("expected ParseMasterAddrs(%q) to fail", bad)
		}
	}
}

func TestLeaderHintHelpers(t *testing.T) {
	// trailer 优先于 header，且缺少 addr 时 ok 为 false。
	hdr := metadata.Pairs(apiv1.HeaderLeaderAddr, "hdr-addr:9090", apiv1.HeaderLeaderID, "hdr-id")
	trl := metadata.Pairs(apiv1.HeaderLeaderAddr, "trl-addr:9091", apiv1.HeaderLeaderID, "trl-id")
	addr, id, ok := apiv1.ExtractLeaderHint(hdr, trl)
	if !ok || addr != "trl-addr:9091" || id != "trl-id" {
		t.Fatalf("expected trailer precedence, got addr=%q id=%q ok=%v", addr, id, ok)
	}
	addr, id, ok = apiv1.ExtractLeaderHint(hdr, nil)
	if !ok || addr != "hdr-addr:9090" || id != "hdr-id" {
		t.Fatalf("expected header fallback, got addr=%q id=%q ok=%v", addr, id, ok)
	}
	_, _, ok = apiv1.ExtractLeaderHint(metadata.Pairs(apiv1.HeaderLeaderID, "only-id"), nil)
	if ok {
		t.Fatal("expected ok=false when leader addr is missing")
	}

	notLeaderErr := apiv1.NewNotLeaderError("m2", "127.0.0.1:9091")
	if status.Code(notLeaderErr) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition when addr present, got %v", status.Code(notLeaderErr))
	}
	electingErr := apiv1.NewNotLeaderError("", "")
	if status.Code(electingErr) != codes.Unavailable {
		t.Fatalf("expected Unavailable during election with empty hint, got %v", status.Code(electingErr))
	}
}

func TestLeaderPoolRedirectionAndNonIdempotentGuard(t *testing.T) {
	var followerHits atomic.Int32
	var leaderHits atomic.Int32
	var crashHits atomic.Int32

	followerLis := startBufconnServer(t, false, func(srv *grpc.Server) {
		apiv1.RegisterControlPlaneServiceServer(srv, &stubControlPlaneServer{
			createFn: func(ctx context.Context, _ *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error) {
				followerHits.Add(1)
				apiv1.AttachLeaderHint(ctx, "m2", "leader")
				return nil, apiv1.NewNotLeaderError("m2", "leader")
			},
		})
	})
	leaderLis := startBufconnServer(t, false, func(srv *grpc.Server) {
		apiv1.RegisterControlPlaneServiceServer(srv, &stubControlPlaneServer{
			createFn: func(_ context.Context, req *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error) {
				leaderHits.Add(1)
				if req.Name == "biz-precond" {
					return nil, status.Error(codes.FailedPrecondition, "business precondition failed")
				}
				return &apiv1.CreateContainerResp{
					Container: domain.ContainerRecord{ID: "ok-" + req.Name},
				}, nil
			},
		})
	})
	crashLis := startBufconnServer(t, false, func(srv *grpc.Server) {
		apiv1.RegisterControlPlaneServiceServer(srv, &stubControlPlaneServer{
			createFn: func(_ context.Context, req *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error) {
				crashHits.Add(1)
				if req.Name == "deadline" {
					return nil, status.Error(codes.DeadlineExceeded, "rpc deadline exceeded")
				}
				return nil, status.Error(codes.Unavailable, "leader crashed mid-write")
			},
		})
	})

	listeners := map[string]*bufconn.Listener{
		"follower": followerLis,
		"leader":   leaderLis,
		"crash":    crashLis,
	}
	makeDialer := func() apiv1.LeaderDialFunc {
		return func(ctx context.Context, addr string) (*grpc.ClientConn, error) {
			lis, ok := listeners[addr]
			if !ok {
				return nil, status.Errorf(codes.Unavailable, "unknown addr %s", addr)
			}
			return apiv1.Dial(
				ctx,
				addr,
				grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
					return lis.Dial()
				}),
				grpc.WithTransportCredentials(insecure.NewCredentials()),
			)
		}
	}

	// 1. Follower 返回 FailedPrecondition + x-rail-leader-addr 时应透明跳转并缓存 Leader。
	pool, err := apiv1.NewLeaderPool([]string{"follower", "leader"}, nil, nil, makeDialer())
	if err != nil {
		t.Fatalf("NewLeaderPool failed: %v", err)
	}
	t.Cleanup(func() { _ = pool.Close() })

	var createdID string
	err = pool.CallControlPlane(context.Background(), false, func(ctx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		resp, err := client.CreateContainer(ctx, &apiv1.CreateContainerReq{Name: "first"}, opts...)
		if err != nil {
			return err
		}
		createdID = resp.Container.ID
		return nil
	})
	if err != nil || createdID != "ok-first" {
		t.Fatalf("redirected CreateContainer failed: id=%q err=%v", createdID, err)
	}
	if pool.PreferredLeader() != "leader" || followerHits.Load() != 1 || leaderHits.Load() != 1 {
		t.Fatalf("unexpected redirect stats: preferred=%q follower=%d leader=%d", pool.PreferredLeader(), followerHits.Load(), leaderHits.Load())
	}

	// 第二次调用直接命中缓存的 Leader，且业务 FailedPrecondition（无 hint）绝不重试。
	err = pool.CallControlPlane(context.Background(), true, func(ctx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		_, err := client.CreateContainer(ctx, &apiv1.CreateContainerReq{Name: "biz-precond"}, opts...)
		return err
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition passthrough, got %v", err)
	}
	if followerHits.Load() != 1 || leaderHits.Load() != 2 {
		t.Fatalf("expected cached leader direct hit without retry: follower=%d leader=%d", followerHits.Load(), leaderHits.Load())
	}

	// 2. retryOnUnavailable == false 时，遇到 Unavailable 或 DeadlineExceeded 严禁重试。
	noRetryPool, err := apiv1.NewLeaderPool([]string{"crash", "leader"}, nil, nil, makeDialer())
	if err != nil {
		t.Fatalf("NewLeaderPool(noRetry) failed: %v", err)
	}
	t.Cleanup(func() { _ = noRetryPool.Close() })

	crashHits.Store(0)
	leaderHits.Store(0)
	err = noRetryPool.CallControlPlane(context.Background(), false, func(ctx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		_, err := client.CreateContainer(ctx, &apiv1.CreateContainerReq{Name: "unkeyed-unavail"}, opts...)
		return err
	})
	if status.Code(err) != codes.Unavailable || crashHits.Load() != 1 || leaderHits.Load() != 0 {
		t.Fatalf("unkeyed Unavailable must not retry: err=%v crash=%d leader=%d", err, crashHits.Load(), leaderHits.Load())
	}

	err = noRetryPool.CallControlPlane(context.Background(), false, func(ctx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		_, err := client.CreateContainer(ctx, &apiv1.CreateContainerReq{Name: "deadline"}, opts...)
		return err
	})
	if status.Code(err) != codes.DeadlineExceeded || crashHits.Load() != 2 || leaderHits.Load() != 0 {
		t.Fatalf("unkeyed DeadlineExceeded must not retry: err=%v crash=%d leader=%d", err, crashHits.Load(), leaderHits.Load())
	}

	// 2b. 非幂等调用先命中重定向到 crash 的 Follower 时，允许跳转一次，但目标返回 Unavailable 后不得继续轮询。
	redirectToCrashLis := startBufconnServer(t, false, func(srv *grpc.Server) {
		apiv1.RegisterControlPlaneServiceServer(srv, &stubControlPlaneServer{
			createFn: func(ctx context.Context, _ *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error) {
				followerHits.Add(1)
				apiv1.AttachLeaderHint(ctx, "m-crash", "crash")
				return nil, apiv1.NewNotLeaderError("m-crash", "crash")
			},
		})
	})
	listeners["follower-crash"] = redirectToCrashLis
	redirCrashPool, err := apiv1.NewLeaderPool([]string{"follower-crash", "leader"}, nil, nil, makeDialer())
	if err != nil {
		t.Fatalf("NewLeaderPool(redirCrash) failed: %v", err)
	}
	t.Cleanup(func() { _ = redirCrashPool.Close() })
	followerHits.Store(0)
	crashHits.Store(0)
	leaderHits.Store(0)
	err = redirCrashPool.CallControlPlane(context.Background(), false, func(ctx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		_, err := client.CreateContainer(ctx, &apiv1.CreateContainerReq{Name: "unkeyed-after-redirect"}, opts...)
		return err
	})
	if status.Code(err) != codes.Unavailable || followerHits.Load() != 1 || crashHits.Load() != 1 || leaderHits.Load() != 0 {
		t.Fatalf("redirect-then-Unavailable must stop without rotating: err=%v follower=%d crash=%d leader=%d",
			err, followerHits.Load(), crashHits.Load(), leaderHits.Load())
	}

	// 3. retryOnUnavailable == true 时，遇到 Unavailable / DeadlineExceeded 会轮询切换到健康节点。
	err = noRetryPool.CallControlPlane(context.Background(), true, func(ctx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		resp, err := client.CreateContainer(ctx, &apiv1.CreateContainerReq{IdempotencyKey: "k1", Name: "keyed"}, opts...)
		if err != nil {
			return err
		}
		createdID = resp.Container.ID
		return nil
	})
	if err != nil || createdID != "ok-keyed" || leaderHits.Load() != 1 || noRetryPool.PreferredLeader() != "leader" {
		t.Fatalf("retryable call did not failover to leader: id=%q err=%v leaderHits=%d preferred=%q",
			createdID, err, leaderHits.Load(), noRetryPool.PreferredLeader())
	}

	// 4. 并发调用验证 -race 安全与 Close() 后显式报错。
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = pool.CallControlPlane(context.Background(), true, func(ctx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
				_, err := client.GetContainer(ctx, &apiv1.GetContainerReq{ID: "c1"}, opts...)
				return err
			})
		}()
	}
	wg.Wait()

	if err := pool.Close(); err != nil {
		t.Fatalf("pool.Close failed: %v", err)
	}
	err = pool.CallControlPlane(context.Background(), true, func(ctx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		_, err := client.GetContainer(ctx, &apiv1.GetContainerReq{ID: "c1"}, opts...)
		return err
	})
	if err == nil {
		t.Fatal("expected error after pool.Close()")
	}
}

func TestLeaderPoolRedirectSkipsJustFailedNode(t *testing.T) {
	// 场景 A：3 节点 ["m1", "m2", "m3"]，m1 重定向到 m2 后 m2 返回 Unavailable（无 hint），
	// 期望直接切换至 m3 而非再次命中刚失败的 m2。
	var seqMu sync.Mutex
	var callSeq []string
	record := func(node string) {
		seqMu.Lock()
		callSeq = append(callSeq, node)
		seqMu.Unlock()
	}

	m1Lis := startBufconnServer(t, false, func(srv *grpc.Server) {
		apiv1.RegisterControlPlaneServiceServer(srv, &stubControlPlaneServer{
			createFn: func(ctx context.Context, _ *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error) {
				record("m1")
				apiv1.AttachLeaderHint(ctx, "m2", "m2")
				return nil, apiv1.NewNotLeaderError("m2", "m2")
			},
		})
	})
	m2Lis := startBufconnServer(t, false, func(srv *grpc.Server) {
		apiv1.RegisterControlPlaneServiceServer(srv, &stubControlPlaneServer{
			createFn: func(_ context.Context, _ *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error) {
				record("m2")
				return nil, status.Error(codes.Unavailable, "m2 unavailable")
			},
		})
	})
	m3Lis := startBufconnServer(t, false, func(srv *grpc.Server) {
		apiv1.RegisterControlPlaneServiceServer(srv, &stubControlPlaneServer{
			createFn: func(_ context.Context, _ *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error) {
				record("m3")
				return &apiv1.CreateContainerResp{Container: domain.ContainerRecord{ID: "from-m3"}}, nil
			},
		})
	})

	listeners := map[string]*bufconn.Listener{"m1": m1Lis, "m2": m2Lis, "m3": m3Lis}
	dialBuf := func(ctx context.Context, addr string) (*grpc.ClientConn, error) {
		lis := listeners[addr]
		return apiv1.Dial(ctx, addr,
			grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
	}

	pool3, err := apiv1.NewLeaderPool([]string{"m1", "m2", "m3"}, nil, nil, dialBuf)
	if err != nil {
		t.Fatalf("NewLeaderPool(3) failed: %v", err)
	}
	t.Cleanup(func() { _ = pool3.Close() })

	var gotID string
	err = pool3.CallControlPlane(context.Background(), true, func(ctx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		resp, err := client.CreateContainer(ctx, &apiv1.CreateContainerReq{IdempotencyKey: "k-3"}, opts...)
		if err != nil {
			return err
		}
		gotID = resp.Container.ID
		return nil
	})
	if err != nil || gotID != "from-m3" {
		t.Fatalf("3-node failover failed: id=%q err=%v seq=%v", gotID, err, callSeq)
	}
	wantSeq3 := []string{"m1", "m2", "m3"}
	if !reflect.DeepEqual(callSeq, wantSeq3) {
		t.Fatalf("expected call sequence %v without repeating failed m2, got %v", wantSeq3, callSeq)
	}

	// 场景 B：2 节点 ["m1", "m2"]，m1 重定向到 m2 后 m2 拨号失败，
	// 期望跳过刚失败的 m2 回到 m1，绝不出现 m1 -> m2 -> m2 -> m1。
	callSeq = nil
	dialFailM2 := func(ctx context.Context, addr string) (*grpc.ClientConn, error) {
		if addr == "m2" {
			record("dial-fail-m2")
			return nil, status.Error(codes.Unavailable, "m2 dial refused")
		}
		lis := listeners[addr]
		return apiv1.Dial(ctx, addr,
			grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
	}
	pool2, err := apiv1.NewLeaderPool([]string{"m1", "m2"}, nil, nil, dialFailM2)
	if err != nil {
		t.Fatalf("NewLeaderPool(2) failed: %v", err)
	}
	t.Cleanup(func() { _ = pool2.Close() })

	_ = pool2.CallControlPlane(context.Background(), true, func(ctx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		_, err := client.CreateContainer(ctx, &apiv1.CreateContainerReq{IdempotencyKey: "k-2"}, opts...)
		return err
	})
	wantSeq2 := []string{"m1", "dial-fail-m2", "m1", "dial-fail-m2"}
	if !reflect.DeepEqual(callSeq, wantSeq2) {
		t.Fatalf("expected 2-node alternating sequence %v, got %v", wantSeq2, callSeq)
	}

	// 场景 C：m1 返回 Unavailable + hint=m2 后 m2 拨号失败，同样不得连续重试 m2。
	callSeq = nil
	m1UnavailLis := startBufconnServer(t, false, func(srv *grpc.Server) {
		apiv1.RegisterControlPlaneServiceServer(srv, &stubControlPlaneServer{
			createFn: func(ctx context.Context, _ *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error) {
				record("m1")
				apiv1.AttachLeaderHint(ctx, "m2", "m2")
				return nil, status.Error(codes.Unavailable, "m1 draining toward m2")
			},
		})
	})
	listeners["m1"] = m1UnavailLis
	poolUnavailHint, err := apiv1.NewLeaderPool([]string{"m1", "m2", "m3"}, nil, nil, dialFailM2)
	if err != nil {
		t.Fatalf("NewLeaderPool(unavailHint) failed: %v", err)
	}
	t.Cleanup(func() { _ = poolUnavailHint.Close() })

	err = poolUnavailHint.CallControlPlane(context.Background(), true, func(ctx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		resp, err := client.CreateContainer(ctx, &apiv1.CreateContainerReq{IdempotencyKey: "k-uh"}, opts...)
		if err != nil {
			return err
		}
		gotID = resp.Container.ID
		return nil
	})
	if err != nil || gotID != "from-m3" {
		t.Fatalf("unavailable-hint failover failed: id=%q err=%v seq=%v", gotID, err, callSeq)
	}
	wantSeqC := []string{"m1", "dial-fail-m2", "m3"}
	if !reflect.DeepEqual(callSeq, wantSeqC) {
		t.Fatalf("expected sequence %v after unavailable+hint then dial failure, got %v", wantSeqC, callSeq)
	}
}

// generateSplitSANTestPKI 签发 SAN 互不重叠的测试证书（m1 仅含 127.0.0.1，m2 仅含 localhost），
// 确保跨目标复用单一 ServerName 必然导致 TLS 握手失败。
func generateSplitSANTestPKI(t *testing.T) (caPath string, m1, m2, cli tlsx.CertKeyPair) {
	t.Helper()
	dir := t.TempDir()
	now := time.Now()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "split-san-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	caPath = filepath.Join(dir, "ca.crt")
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o644); err != nil {
		t.Fatalf("write CA cert: %v", err)
	}

	issue := func(name, role string, serial int64, dnsNames []string, ips []net.IP) tlsx.CertKeyPair {
		t.Helper()
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatalf("generate %s key: %v", name, err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject: pkix.Name{
				CommonName:         name,
				OrganizationalUnit: []string{role},
			},
			NotBefore:   now.Add(-time.Hour),
			NotAfter:    now.Add(24 * time.Hour),
			KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
			DNSNames:    dnsNames,
			IPAddresses: ips,
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
		if err != nil {
			t.Fatalf("create %s cert: %v", name, err)
		}
		keyDER, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			t.Fatalf("marshal %s key: %v", name, err)
		}
		certPath := filepath.Join(dir, name+".crt")
		keyPath := filepath.Join(dir, name+".key")
		if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644); err != nil {
			t.Fatalf("write %s cert: %v", name, err)
		}
		if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
			t.Fatalf("write %s key: %v", name, err)
		}
		return tlsx.CertKeyPair{CertPath: certPath, KeyPath: keyPath}
	}

	m1 = issue("m1", tlsx.RoleMaster, 2, nil, []net.IP{net.ParseIP("127.0.0.1")})
	m2 = issue("m2", tlsx.RoleMaster, 3, []string{"localhost"}, nil)
	cli = issue("cli", tlsx.RoleCLI, 4, nil, nil)
	return caPath, m1, m2, cli
}

func TestLeaderPoolPerTargetTLSAndFailClosedConfig(t *testing.T) {
	// 半截 TLS 配置必须在构造阶段 Fail-Closed 拒绝。
	if _, err := apiv1.NewLeaderPool([]string{"127.0.0.1:9090"}, &tlsx.Config{CertFile: "/nonexistent/cert.pem"}, nil, nil); err == nil {
		t.Fatal("expected NewLeaderPool to reject half-configured tlsCfg")
	}
	if _, err := apiv1.NewLeaderPool(nil, nil, nil, nil); err == nil {
		t.Fatal("expected NewLeaderPool to reject empty addrs")
	}

	// 启动两个 SAN 互不重叠的真实 TLS gRPC 服务端（m1 仅含 127.0.0.1，m2 仅含 localhost），
	// 确保跨目标复用单一 ServerName 必然握手失败。
	caPath, m1Cert, m2Cert, cliCert := generateSplitSANTestPKI(t)
	startTLSServer := func(id string, kp tlsx.CertKeyPair, addr string) string {
		srvOpt, err := tlsx.NewGRPCServerOption(tlsx.Config{
			CAFile:            caPath,
			CertFile:          kp.CertPath,
			KeyFile:           kp.KeyPath,
			RequireClientCert: true,
			AllowedClientOUs:  []string{tlsx.RoleCLI},
		})
		if err != nil {
			t.Fatalf("NewGRPCServerOption(%s): %v", id, err)
		}
		lis, err := net.Listen("tcp", addr)
		if err != nil {
			t.Fatalf("listen %s: %v", addr, err)
		}
		srv := apiv1.NewServer(srvOpt)
		apiv1.RegisterControlPlaneServiceServer(srv, &stubControlPlaneServer{
			createFn: func(ctx context.Context, _ *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error) {
				if id == "m1" {
					// 首个节点故意引导跳转至另一个主机名，验证跨目标 TLS SAN 独立校验证书。
					return nil, status.Error(codes.Unavailable, "switch to m2")
				}
				return &apiv1.CreateContainerResp{Container: domain.ContainerRecord{ID: "tls-" + id}}, nil
			},
		})
		go func() { _ = srv.Serve(lis) }()
		t.Cleanup(func() {
			srv.Stop()
			_ = lis.Close()
		})
		return lis.Addr().String()
	}

	addr1 := startTLSServer("m1", m1Cert, "127.0.0.1:0")
	_, port2, err := net.SplitHostPort(startTLSServer("m2", m2Cert, "127.0.0.1:0"))
	if err != nil {
		t.Fatalf("SplitHostPort: %v", err)
	}
	addr2 := net.JoinHostPort("localhost", port2)

	// 前置断言：将 m1 的 ServerName (127.0.0.1) 误用到 m2 (localhost) 必须握手失败。
	wrongSNPool, err := apiv1.NewLeaderPool(
		[]string{addr2},
		&tlsx.Config{
			CAFile:     caPath,
			CertFile:   cliCert.CertPath,
			KeyFile:    cliCert.KeyPath,
			ServerName: "127.0.0.1",
		},
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("NewLeaderPool(wrongSN) failed: %v", err)
	}
	t.Cleanup(func() { _ = wrongSNPool.Close() })
	wrongCtx, wrongCancel := context.WithTimeout(context.Background(), time.Second)
	defer wrongCancel()
	if err := wrongSNPool.CallControlPlane(wrongCtx, false, func(ctx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		_, err := client.GetContainer(ctx, &apiv1.GetContainerReq{ID: "c1"}, opts...)
		return err
	}); err == nil {
		t.Fatal("expected TLS handshake failure when reusing 127.0.0.1 ServerName against localhost-only cert")
	}

	// 同理将 m2 的 ServerName (localhost) 误用到 m1 (127.0.0.1) 也必须握手失败。
	wrongSNPool2, err := apiv1.NewLeaderPool(
		[]string{addr1},
		&tlsx.Config{
			CAFile:     caPath,
			CertFile:   cliCert.CertPath,
			KeyFile:    cliCert.KeyPath,
			ServerName: "localhost",
		},
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("NewLeaderPool(wrongSN2) failed: %v", err)
	}
	t.Cleanup(func() { _ = wrongSNPool2.Close() })
	wrongCtx2, wrongCancel2 := context.WithTimeout(context.Background(), time.Second)
	defer wrongCancel2()
	if err := wrongSNPool2.CallControlPlane(wrongCtx2, false, func(ctx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		_, err := client.GetContainer(ctx, &apiv1.GetContainerReq{ID: "c1"}, opts...)
		return err
	}); err == nil {
		t.Fatal("expected TLS handshake failure when reusing localhost ServerName against 127.0.0.1-only cert")
	}

	pool, err := apiv1.NewLeaderPool(
		[]string{addr1, addr2},
		&tlsx.Config{
			CAFile:   caPath,
			CertFile: cliCert.CertPath,
			KeyFile:  cliCert.KeyPath,
		},
		nil,
		nil,
	)
	if err != nil {
		t.Fatalf("NewLeaderPool(TLS) failed: %v", err)
	}
	t.Cleanup(func() { _ = pool.Close() })

	var gotID string
	err = pool.CallControlPlane(context.Background(), true, func(ctx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		resp, err := client.CreateContainer(ctx, &apiv1.CreateContainerReq{IdempotencyKey: "tls-k1", Name: "secure"}, opts...)
		if err != nil {
			return err
		}
		gotID = resp.Container.ID
		return nil
	})
	if err != nil || gotID != "tls-m2" {
		t.Fatalf("multi-host mTLS failover failed: id=%q err=%v", gotID, err)
	}

	// 验证 tlsCfg == nil 但 dialOpts 显式传入自定义 TLS 凭据时，不会被默认 insecure 覆盖。
	customOpt, err := tlsx.NewGRPCDialOption(tlsx.Config{
		CAFile:   caPath,
		CertFile: cliCert.CertPath,
		KeyFile:  cliCert.KeyPath,
	}, addr2)
	if err != nil {
		t.Fatalf("NewGRPCDialOption(custom): %v", err)
	}
	customCredsPool, err := apiv1.NewLeaderPool([]string{addr2}, nil, []grpc.DialOption{customOpt}, nil)
	if err != nil {
		t.Fatalf("NewLeaderPool(customCreds) failed: %v", err)
	}
	t.Cleanup(func() { _ = customCredsPool.Close() })
	var customID string
	err = customCredsPool.CallControlPlane(context.Background(), false, func(ctx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		resp, err := client.CreateContainer(ctx, &apiv1.CreateContainerReq{Name: "custom-creds"}, opts...)
		if err != nil {
			return err
		}
		customID = resp.Container.ID
		return nil
	})
	if err != nil || customID != "tls-m2" {
		t.Fatalf("custom creds in dialOpts should override default insecure: id=%q err=%v", customID, err)
	}
}

// generatePhase6RolePKI 生成单 CA 签发的指定 OU 角色客户端/服务端证书，用于校验新 RPC 自动继承 mTLS ACL。
func generatePhase6RolePKI(t *testing.T) (caPath string, master, cli, agent tlsx.CertKeyPair) {
	t.Helper()
	dir := t.TempDir()
	now := time.Now()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "phase6-test-ca"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	caPath = filepath.Join(dir, "ca.crt")
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o644); err != nil {
		t.Fatalf("write CA cert: %v", err)
	}

	issue := func(name, role string, serial int64) tlsx.CertKeyPair {
		t.Helper()
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatalf("generate %s key: %v", name, err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject: pkix.Name{
				CommonName:         name,
				OrganizationalUnit: []string{role},
			},
			NotBefore:   now.Add(-time.Hour),
			NotAfter:    now.Add(24 * time.Hour),
			KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
			ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
			IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, caCert, &key.PublicKey, caKey)
		if err != nil {
			t.Fatalf("create %s cert: %v", name, err)
		}
		keyDER, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			t.Fatalf("marshal %s key: %v", name, err)
		}
		certPath := filepath.Join(dir, name+".crt")
		keyPath := filepath.Join(dir, name+".key")
		if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644); err != nil {
			t.Fatalf("write %s cert: %v", name, err)
		}
		if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
			t.Fatalf("write %s key: %v", name, err)
		}
		return tlsx.CertKeyPair{CertPath: certPath, KeyPath: keyPath}
	}

	return caPath, issue("m1", tlsx.RoleMaster, 2), issue("cli", tlsx.RoleCLI, 3), issue("node-1", tlsx.RoleAgent, 4)
}

// TestGRPCContractsPhase6DeploymentAndTaints 验证 Phase 6 新增的 10 个 ControlPlaneService RPC：
// 1) 方法全限定路径与 provisioner.proto 完全一致；
// 2) Taint/Toleration/Affinity/Deployment 复杂嵌套与指针零值（MaxUnavailable=0、TolerationSeconds=0、Replicas=0）完整往返；
// 3) 既存 ControlPlaneService 前缀 mTLS ACL 自动放行 OU=cli/OU=master 并拒绝 OU=agent；
// 4) Phase 6 扩展字段保持零值 omitempty 兼容。
func TestGRPCContractsPhase6DeploymentAndTaints(t *testing.T) {
	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	tolZero := int64(0)
	maxUnavail := int32(0)
	maxSurge := int32(1)
	var seenMethods []string
	var mu sync.Mutex
	methodRecorder := func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		mu.Lock()
		seenMethods = append(seenMethods, info.FullMethod)
		mu.Unlock()
		return handler(ctx, req)
	}

	var gotScaleReplicas int32 = -1
	var gotUpdateStrategyNil bool
	var gotRollbackVer uint64
	stub := &stubControlPlaneServer{
		setNodeTaintsFn: func(_ context.Context, req *apiv1.SetNodeTaintsReq) (*apiv1.NodeResp, error) {
			return &apiv1.NodeResp{Node: domain.NodeRecord{
				ID:      req.NodeID,
				Taints:  req.Upsert,
				Version: req.ExpectedVersion + 1,
			}}, nil
		},
		createDeploymentFn: func(_ context.Context, req *apiv1.CreateDeploymentReq) (*apiv1.DeploymentResp, error) {
			return &apiv1.DeploymentResp{
				Deployment: domain.DeploymentRecord{
					ID:                   "dep-web",
					Name:                 req.Name,
					Replicas:             req.Replicas,
					Strategy:             req.Strategy,
					Template:             req.Template,
					RevisionHistoryLimit: req.RevisionHistoryLimit,
					CurrentRevision:      1,
					SpecHash:             "hash-v1",
					Revisions: []domain.DeploymentRevision{
						{Revision: 1, SpecHash: "hash-v1", Template: req.Template, ChangeReason: "init", CreatedAt: now},
					},
					Status:    domain.DeploymentStatus{ObservedRevision: 1, Replicas: req.Replicas},
					Version:   1,
					CreatedAt: now,
					UpdatedAt: now,
				},
				Replayed: req.IdempotencyKey == "replay",
			}, nil
		},
		updateDeploymentFn: func(_ context.Context, req *apiv1.UpdateDeploymentReq) (*apiv1.DeploymentResp, error) {
			gotUpdateStrategyNil = req.Strategy == nil
			return &apiv1.DeploymentResp{Deployment: domain.DeploymentRecord{
				ID:              req.ID,
				Template:        req.Template,
				CurrentRevision: 2,
				Version:         req.ExpectedVersion + 1,
			}}, nil
		},
		scaleDeploymentFn: func(_ context.Context, req *apiv1.ScaleDeploymentReq) (*apiv1.DeploymentResp, error) {
			gotScaleReplicas = req.Replicas
			return &apiv1.DeploymentResp{Deployment: domain.DeploymentRecord{ID: req.ID, Replicas: req.Replicas}}, nil
		},
		rollbackDeployFn: func(_ context.Context, req *apiv1.RollbackDeploymentReq) (*apiv1.DeploymentResp, error) {
			gotRollbackVer = req.ExpectedVersion
			return &apiv1.DeploymentResp{Deployment: domain.DeploymentRecord{ID: req.ID, CurrentRevision: 3}}, nil
		},
	}

	lis := startBufconnServer(t, false, func(srv *grpc.Server) {
		apiv1.RegisterControlPlaneServiceServer(srv, stub)
	}, grpc.UnaryInterceptor(methodRecorder))
	conn := dialBufconn(t, lis, true)
	cp := apiv1.NewControlPlaneServiceClient(conn)

	// 1. SetNodeTaints 往返（包含 Upsert/Remove 与 ExpectedVersion）。
	taintResp, err := cp.SetNodeTaints(context.Background(), &apiv1.SetNodeTaintsReq{
		NodeID:          "node-1",
		Upsert:          []domain.Taint{{Key: "gpu", Value: "true", Effect: domain.TaintEffectNoSchedule}},
		Remove:          []domain.Taint{{Key: "old", Effect: ""}},
		ExpectedVersion: 5,
	})
	if err != nil || taintResp.Node.Version != 6 || len(taintResp.Node.Taints) != 1 || taintResp.Node.Taints[0].Key != "gpu" {
		t.Fatalf("SetNodeTaints roundtrip mismatch: resp=%+v err=%v", taintResp, err)
	}

	// 2. CreateDeployment 往返（覆盖 Labels/Affinity/Tolerations 与 RollingUpdate 0/1 指针语义）。
	tmpl := domain.ContainerSpec{
		Image:  "nginx:1.25",
		Labels: map[string]string{"app": "web"},
		Affinity: &domain.AffinitySpec{
			NodeAffinity: &domain.NodeAffinitySpec{
				RequiredDuringScheduling: []domain.NodeSelectorTerm{
					{MatchExpressions: []domain.LabelSelectorRequirement{
						{Key: "zone", Operator: domain.LabelOpIn, Values: []string{"a", "b"}},
					}},
				},
				PreferredDuringScheduling: []domain.PreferredSchedulingTerm{
					{Weight: 80, Preference: domain.NodeSelectorTerm{
						MatchExpressions: []domain.LabelSelectorRequirement{
							{Key: "ssd", Operator: domain.LabelOpExists},
						},
					}},
				},
			},
			ContainerAntiAffinity: &domain.ContainerAffinityRule{
				RequiredDuringScheduling: []domain.ContainerAffinityTerm{
					{LabelSelector: domain.LabelSelector{MatchLabels: map[string]string{"app": "web"}}, TopologyKey: "hostname"},
				},
			},
		},
		Tolerations: []domain.Toleration{
			{Key: "gpu", Operator: domain.TolerationOpEqual, Value: "true", Effect: domain.TaintEffectNoExecute, TolerationSeconds: &tolZero},
		},
	}
	createResp, err := cp.CreateDeployment(context.Background(), &apiv1.CreateDeploymentReq{
		IdempotencyKey: "dep-k1",
		Name:           "web",
		Replicas:       3,
		Strategy: domain.DeploymentStrategy{
			Type: domain.StrategyRollingUpdate,
			RollingUpdate: &domain.RollingUpdateStrategy{
				MaxUnavailable: &maxUnavail,
				MaxSurge:       &maxSurge,
			},
		},
		RevisionHistoryLimit: 10,
		Template:             tmpl,
	})
	if err != nil {
		t.Fatalf("CreateDeployment failed: %v", err)
	}
	if createResp.Replayed || createResp.Deployment.ID != "dep-web" || createResp.Deployment.Replicas != 3 {
		t.Fatalf("CreateDeployment response mismatch: %+v", createResp)
	}
	gotRU := createResp.Deployment.Strategy.RollingUpdate
	if gotRU == nil || gotRU.MaxUnavailable == nil || *gotRU.MaxUnavailable != 0 || gotRU.MaxSurge == nil || *gotRU.MaxSurge != 1 {
		t.Fatalf("RollingUpdate pointer zero value lost: %+v", gotRU)
	}
	gotTol := createResp.Deployment.Template.Tolerations
	if len(gotTol) != 1 || gotTol[0].TolerationSeconds == nil || *gotTol[0].TolerationSeconds != 0 {
		t.Fatalf("TolerationSeconds=0 lost on wire: %+v", gotTol)
	}
	if createResp.Deployment.Template.Affinity == nil || createResp.Deployment.Template.Affinity.NodeAffinity == nil ||
		createResp.Deployment.Template.Affinity.ContainerAntiAffinity == nil {
		t.Fatalf("Affinity lost on wire: %+v", createResp.Deployment.Template.Affinity)
	}

	// 3. 其余 Deployment Unary RPC 往返。
	if resp, err := cp.GetDeployment(context.Background(), &apiv1.GetDeploymentReq{ID: "dep-web"}); err != nil || resp.Deployment.ID != "dep-web" {
		t.Fatalf("GetDeployment mismatch: resp=%+v err=%v", resp, err)
	}
	if resp, err := cp.ListDeployments(context.Background(), &apiv1.ListDeploymentsReq{}); err != nil || len(resp.Deployments) != 1 {
		t.Fatalf("ListDeployments mismatch: resp=%+v err=%v", resp, err)
	}
	if resp, err := cp.UpdateDeployment(context.Background(), &apiv1.UpdateDeploymentReq{
		ID:                   "dep-web",
		Template:             tmpl,
		Strategy:             nil,
		RevisionHistoryLimit: 5,
		ChangeReason:         "bump",
		ExpectedVersion:      2,
	}); err != nil || !gotUpdateStrategyNil || resp.Deployment.Version != 3 {
		t.Fatalf("UpdateDeployment mismatch: resp=%+v strategyNil=%v err=%v", resp, gotUpdateStrategyNil, err)
	}
	if resp, err := cp.ScaleDeployment(context.Background(), &apiv1.ScaleDeploymentReq{ID: "dep-web", Replicas: 0}); err != nil || gotScaleReplicas != 0 || resp.Deployment.Replicas != 0 {
		t.Fatalf("ScaleDeployment(0) mismatch: resp=%+v got=%d err=%v", resp, gotScaleReplicas, err)
	}
	if resp, err := cp.RollbackDeployment(context.Background(), &apiv1.RollbackDeploymentReq{ID: "dep-web", Revision: 1, ExpectedVersion: 4}); err != nil || gotRollbackVer != 4 || resp.Deployment.CurrentRevision != 3 {
		t.Fatalf("RollbackDeployment mismatch: resp=%+v gotVer=%d err=%v", resp, gotRollbackVer, err)
	}
	if resp, err := cp.PauseDeployment(context.Background(), &apiv1.PauseDeploymentReq{ID: "dep-web"}); err != nil || !resp.Deployment.Paused {
		t.Fatalf("PauseDeployment mismatch: resp=%+v err=%v", resp, err)
	}
	if resp, err := cp.ResumeDeployment(context.Background(), &apiv1.ResumeDeploymentReq{ID: "dep-web"}); err != nil || resp.Deployment.Paused {
		t.Fatalf("ResumeDeployment mismatch: resp=%+v err=%v", resp, err)
	}
	if resp, err := cp.DeleteDeployment(context.Background(), &apiv1.DeleteDeploymentReq{ID: "dep-web"}); err != nil || !resp.Deployment.Deleting {
		t.Fatalf("DeleteDeployment mismatch: resp=%+v err=%v", resp, err)
	}

	wantMethods := []string{
		apiv1.ControlPlaneService_SetNodeTaints_FullMethodName,
		apiv1.ControlPlaneService_CreateDeployment_FullMethodName,
		apiv1.ControlPlaneService_GetDeployment_FullMethodName,
		apiv1.ControlPlaneService_ListDeployments_FullMethodName,
		apiv1.ControlPlaneService_UpdateDeployment_FullMethodName,
		apiv1.ControlPlaneService_ScaleDeployment_FullMethodName,
		apiv1.ControlPlaneService_RollbackDeployment_FullMethodName,
		apiv1.ControlPlaneService_PauseDeployment_FullMethodName,
		apiv1.ControlPlaneService_ResumeDeployment_FullMethodName,
		apiv1.ControlPlaneService_DeleteDeployment_FullMethodName,
	}
	wantProtoPaths := []string{
		"/provisioner.v1.ControlPlaneService/SetNodeTaints",
		"/provisioner.v1.ControlPlaneService/CreateDeployment",
		"/provisioner.v1.ControlPlaneService/GetDeployment",
		"/provisioner.v1.ControlPlaneService/ListDeployments",
		"/provisioner.v1.ControlPlaneService/UpdateDeployment",
		"/provisioner.v1.ControlPlaneService/ScaleDeployment",
		"/provisioner.v1.ControlPlaneService/RollbackDeployment",
		"/provisioner.v1.ControlPlaneService/PauseDeployment",
		"/provisioner.v1.ControlPlaneService/ResumeDeployment",
		"/provisioner.v1.ControlPlaneService/DeleteDeployment",
	}
	if !reflect.DeepEqual(wantMethods, wantProtoPaths) {
		t.Fatalf("method constants mismatch: got %v want %v", wantMethods, wantProtoPaths)
	}
	if !reflect.DeepEqual(seenMethods, wantProtoPaths) {
		t.Fatalf("interceptor observed methods %v, want %v", seenMethods, wantProtoPaths)
	}

	// 4. 验证 Replayed=false 在 JSON 线上契约中显式保留（不被 omitempty 吞没）。
	codec := encoding.GetCodec(apiv1.CodecName)
	rawResp, err := codec.Marshal(&apiv1.DeploymentResp{Deployment: domain.DeploymentRecord{ID: "d1"}, Replayed: false})
	if err != nil {
		t.Fatalf("marshal DeploymentResp failed: %v", err)
	}
	if !bytes.Contains(rawResp, []byte(`"replayed":false`)) {
		t.Fatalf("expected explicit replayed:false in DeploymentResp JSON, got %s", string(rawResp))
	}

	// 5. 验证既有 ControlPlaneService 前缀 mTLS ACL：OU=agent 被拒，OU=cli 与 OU=master 放行。
	caPath, masterKP, cliKP, agentKP := generatePhase6RolePKI(t)
	srvOpt, err := tlsx.NewGRPCServerOption(tlsx.Config{
		CAFile:            caPath,
		CertFile:          masterKP.CertPath,
		KeyFile:           masterKP.KeyPath,
		RequireClientCert: true,
		AllowedClientOUs:  []string{tlsx.RoleMaster, tlsx.RoleCLI, tlsx.RoleAgent},
	})
	if err != nil {
		t.Fatalf("NewGRPCServerOption: %v", err)
	}
	unaryAuth, streamAuth := tlsx.NewAuthInterceptors([]tlsx.MethodAuthRule{
		{Prefix: "/provisioner.v1.ControlPlaneService/", AllowedOUs: []string{tlsx.RoleCLI, tlsx.RoleMaster}},
		{Prefix: "/", AllowedOUs: []string{tlsx.RoleMaster}},
	})
	tlsLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mTLS: %v", err)
	}
	tlsSrv := apiv1.NewServer(srvOpt, grpc.ChainUnaryInterceptor(unaryAuth), grpc.ChainStreamInterceptor(streamAuth))
	apiv1.RegisterControlPlaneServiceServer(tlsSrv, stub)
	go func() { _ = tlsSrv.Serve(tlsLis) }()
	t.Cleanup(func() {
		tlsSrv.Stop()
		_ = tlsLis.Close()
	})

	dialAsRole := func(kp tlsx.CertKeyPair) apiv1.ControlPlaneServiceClient {
		t.Helper()
		opt, err := tlsx.NewGRPCDialOption(tlsx.Config{
			CAFile:   caPath,
			CertFile: kp.CertPath,
			KeyFile:  kp.KeyPath,
		}, tlsLis.Addr().String())
		if err != nil {
			t.Fatalf("NewGRPCDialOption: %v", err)
		}
		cc, err := apiv1.Dial(context.Background(), tlsLis.Addr().String(), opt)
		if err != nil {
			t.Fatalf("dial mTLS: %v", err)
		}
		t.Cleanup(func() { _ = cc.Close() })
		return apiv1.NewControlPlaneServiceClient(cc)
	}

	agentCP := dialAsRole(agentKP)
	if _, err := agentCP.CreateDeployment(context.Background(), &apiv1.CreateDeploymentReq{Name: "denied"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected OU=agent CreateDeployment PermissionDenied, got %v", err)
	}
	if _, err := agentCP.SetNodeTaints(context.Background(), &apiv1.SetNodeTaintsReq{NodeID: "n1"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected OU=agent SetNodeTaints PermissionDenied, got %v", err)
	}

	for name, roleCP := range map[string]apiv1.ControlPlaneServiceClient{
		"cli":    dialAsRole(cliKP),
		"master": dialAsRole(masterKP),
	} {
		if _, err := roleCP.CreateDeployment(context.Background(), &apiv1.CreateDeploymentReq{Name: "ok-" + name}); err != nil {
			t.Fatalf("expected OU=%s CreateDeployment allowed, got %v", name, err)
		}
		if _, err := roleCP.SetNodeTaints(context.Background(), &apiv1.SetNodeTaintsReq{NodeID: "n1"}); err != nil {
			t.Fatalf("expected OU=%s SetNodeTaints allowed, got %v", name, err)
		}
	}

	// 6. 验证 Phase 1-5 零值对象序列化不泄露 Phase 6 字段（omitempty 兼容性）。
	zeroSpec, err := codec.Marshal(&domain.ContainerSpec{Image: "alpine:3.20"})
	if err != nil {
		t.Fatalf("marshal zero ContainerSpec: %v", err)
	}
	for _, field := range []string{`"labels"`, `"affinity"`, `"tolerations"`} {
		if bytes.Contains(zeroSpec, []byte(field)) {
			t.Fatalf("zero ContainerSpec leaked field %s: %s", field, string(zeroSpec))
		}
	}
	zeroNode, err := codec.Marshal(&domain.NodeRecord{ID: "n1"})
	if err != nil {
		t.Fatalf("marshal zero NodeRecord: %v", err)
	}
	if bytes.Contains(zeroNode, []byte(`"taints"`)) {
		t.Fatalf("zero NodeRecord leaked taints: %s", string(zeroNode))
	}
	zeroCtr, err := codec.Marshal(&domain.ContainerRecord{ID: "c1"})
	if err != nil {
		t.Fatalf("marshal zero ContainerRecord: %v", err)
	}
	for _, field := range []string{`"deployment_id"`, `"deployment_revision"`, `"deployment_spec_hash"`, `"taint_evict_after"`} {
		if bytes.Contains(zeroCtr, []byte(field)) {
			t.Fatalf("zero ContainerRecord leaked field %s: %s", field, string(zeroCtr))
		}
	}
}

// TestLeaderPoolDeploymentWriteRetryMatrix 严格验证 Phase 6 全部 10 个 LeaderPool 包装方法的重定向与重试矩阵：
//   - 未带 ExpectedVersion（==0）的 UpdateDeployment/RollbackDeployment 与未带幂等键的 CreateDeployment
//     在遇 Unavailable 时必须仅调用 1 次且不重试（防止重复递增 Revision 或重复创建）；
//   - 携带 ExpectedVersion > 0 或非空 IdempotencyKey，以及其余 7 个幂等/只读 RPC 必须同时支持 LeaderHint 重定向与 Unavailable 故障切换。
func TestLeaderPoolDeploymentWriteRetryMatrix(t *testing.T) {
	newPairPool := func(t *testing.T, node1Stub, node2Stub *stubControlPlaneServer) *apiv1.LeaderPool {
		t.Helper()
		lis1 := startBufconnServer(t, false, func(srv *grpc.Server) {
			apiv1.RegisterControlPlaneServiceServer(srv, node1Stub)
		})
		lis2 := startBufconnServer(t, false, func(srv *grpc.Server) {
			apiv1.RegisterControlPlaneServiceServer(srv, node2Stub)
		})
		listeners := map[string]*bufconn.Listener{"n1": lis1, "n2": lis2}
		pool, err := apiv1.NewLeaderPool([]string{"n1", "n2"}, nil, nil, func(ctx context.Context, addr string) (*grpc.ClientConn, error) {
			lis := listeners[addr]
			return apiv1.Dial(ctx, addr,
				grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
				grpc.WithTransportCredentials(insecure.NewCredentials()),
			)
		})
		if err != nil {
			t.Fatalf("NewLeaderPool failed: %v", err)
		}
		t.Cleanup(func() { _ = pool.Close() })
		return pool
	}

	// A. 不可重试矩阵：Unavailable 必须仅调用 1 次（node2 零命中）。
	t.Run("non_retryable_on_unavailable", func(t *testing.T) {
		cases := []struct {
			name string
			call func(*apiv1.LeaderPool) error
		}{
			{
				name: "CreateDeployment_unkeyed",
				call: func(p *apiv1.LeaderPool) error {
					_, err := p.CreateDeployment(context.Background(), &apiv1.CreateDeploymentReq{Name: "unkeyed"})
					return err
				},
			},
			{
				name: "CreateDeployment_whitespace_key",
				call: func(p *apiv1.LeaderPool) error {
					_, err := p.CreateDeployment(context.Background(), &apiv1.CreateDeploymentReq{IdempotencyKey: "   ", Name: "ws"})
					return err
				},
			},
			{
				name: "CreateDeployment_nil_req",
				call: func(p *apiv1.LeaderPool) error {
					_, err := p.CreateDeployment(context.Background(), nil)
					return err
				},
			},
			{
				name: "UpdateDeployment_zero_expected_version",
				call: func(p *apiv1.LeaderPool) error {
					_, err := p.UpdateDeployment(context.Background(), &apiv1.UpdateDeploymentReq{ID: "dep-1", ExpectedVersion: 0})
					return err
				},
			},
			{
				name: "UpdateDeployment_nil_req",
				call: func(p *apiv1.LeaderPool) error {
					_, err := p.UpdateDeployment(context.Background(), nil)
					return err
				},
			},
			{
				name: "RollbackDeployment_zero_expected_version",
				call: func(p *apiv1.LeaderPool) error {
					_, err := p.RollbackDeployment(context.Background(), &apiv1.RollbackDeploymentReq{ID: "dep-1", Revision: 1, ExpectedVersion: 0})
					return err
				},
			},
			{
				name: "RollbackDeployment_nil_req",
				call: func(p *apiv1.LeaderPool) error {
					_, err := p.RollbackDeployment(context.Background(), nil)
					return err
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var n1Hits, n2Hits atomic.Int32
				unavail := func() error {
					n1Hits.Add(1)
					return status.Error(codes.Unavailable, "leader crashed")
				}
				hit2 := func() {
					n2Hits.Add(1)
				}
				pool := newPairPool(t, &stubControlPlaneServer{
					createDeploymentFn: func(context.Context, *apiv1.CreateDeploymentReq) (*apiv1.DeploymentResp, error) {
						return nil, unavail()
					},
					updateDeploymentFn: func(context.Context, *apiv1.UpdateDeploymentReq) (*apiv1.DeploymentResp, error) {
						return nil, unavail()
					},
					rollbackDeployFn: func(context.Context, *apiv1.RollbackDeploymentReq) (*apiv1.DeploymentResp, error) {
						return nil, unavail()
					},
				}, &stubControlPlaneServer{
					createDeploymentFn: func(context.Context, *apiv1.CreateDeploymentReq) (*apiv1.DeploymentResp, error) {
						hit2()
						return &apiv1.DeploymentResp{}, nil
					},
					updateDeploymentFn: func(context.Context, *apiv1.UpdateDeploymentReq) (*apiv1.DeploymentResp, error) {
						hit2()
						return &apiv1.DeploymentResp{}, nil
					},
					rollbackDeployFn: func(context.Context, *apiv1.RollbackDeploymentReq) (*apiv1.DeploymentResp, error) {
						hit2()
						return &apiv1.DeploymentResp{}, nil
					},
				})
				err := tc.call(pool)
				if status.Code(err) != codes.Unavailable || n1Hits.Load() != 1 || n2Hits.Load() != 0 {
					t.Fatalf("%s must invoke n1 once and never retry n2: err=%v n1=%d n2=%d",
						tc.name, err, n1Hits.Load(), n2Hits.Load())
				}
			})
		}
	})

	// B. 可重试矩阵：先测 Unavailable 故障转移到 n2 成功，再测 FailedPrecondition+LeaderHint 定向跳转。
	retryCases := []struct {
		name string
		call func(*apiv1.LeaderPool) error
	}{
		{
			name: "CreateDeployment_keyed",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.CreateDeployment(context.Background(), &apiv1.CreateDeploymentReq{IdempotencyKey: "k-dep", Name: "web"})
				if err == nil && resp.Deployment.ID != "dep-n2" {
					return errors.New("unexpected deployment id")
				}
				return err
			},
		},
		{
			name: "UpdateDeployment_cas",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.UpdateDeployment(context.Background(), &apiv1.UpdateDeploymentReq{ID: "dep-1", ExpectedVersion: 3})
				if err == nil && resp.Deployment.ID != "dep-n2" {
					return errors.New("unexpected deployment id")
				}
				return err
			},
		},
		{
			name: "RollbackDeployment_cas",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.RollbackDeployment(context.Background(), &apiv1.RollbackDeploymentReq{ID: "dep-1", Revision: 1, ExpectedVersion: 4})
				if err == nil && resp.Deployment.ID != "dep-n2" {
					return errors.New("unexpected deployment id")
				}
				return err
			},
		},
		{
			name: "GetDeployment",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.GetDeployment(context.Background(), &apiv1.GetDeploymentReq{ID: "dep-1"})
				if err == nil && resp.Deployment.ID != "dep-n2" {
					return errors.New("unexpected deployment id")
				}
				return err
			},
		},
		{
			name: "ListDeployments",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.ListDeployments(context.Background(), &apiv1.ListDeploymentsReq{})
				if err == nil && (len(resp.Deployments) != 1 || resp.Deployments[0].ID != "dep-n2") {
					return errors.New("unexpected deployments list")
				}
				return err
			},
		},
		{
			name: "ScaleDeployment",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.ScaleDeployment(context.Background(), &apiv1.ScaleDeploymentReq{ID: "dep-1", Replicas: 5})
				if err == nil && resp.Deployment.ID != "dep-n2" {
					return errors.New("unexpected deployment id")
				}
				return err
			},
		},
		{
			name: "PauseDeployment",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.PauseDeployment(context.Background(), &apiv1.PauseDeploymentReq{ID: "dep-1"})
				if err == nil && resp.Deployment.ID != "dep-n2" {
					return errors.New("unexpected deployment id")
				}
				return err
			},
		},
		{
			name: "ResumeDeployment",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.ResumeDeployment(context.Background(), &apiv1.ResumeDeploymentReq{ID: "dep-1"})
				if err == nil && resp.Deployment.ID != "dep-n2" {
					return errors.New("unexpected deployment id")
				}
				return err
			},
		},
		{
			name: "DeleteDeployment",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.DeleteDeployment(context.Background(), &apiv1.DeleteDeploymentReq{ID: "dep-1"})
				if err == nil && resp.Deployment.ID != "dep-n2" {
					return errors.New("unexpected deployment id")
				}
				return err
			},
		},
		{
			name: "SetNodeTaints",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.SetNodeTaints(context.Background(), &apiv1.SetNodeTaintsReq{NodeID: "node-1"})
				if err == nil && resp.Node.ID != "node-n2" {
					return errors.New("unexpected node id")
				}
				return err
			},
		},
	}

	makeStubs := func(n1Hits, n2Hits *atomic.Int32, redirect bool) (*stubControlPlaneServer, *stubControlPlaneServer) {
		n1Err := func(ctx context.Context) error {
			n1Hits.Add(1)
			if redirect {
				apiv1.AttachLeaderHint(ctx, "m2", "n2")
				return apiv1.NewNotLeaderError("m2", "n2")
			}
			return status.Error(codes.Unavailable, "n1 unavailable")
		}
		depOK := func() (*apiv1.DeploymentResp, error) {
			n2Hits.Add(1)
			return &apiv1.DeploymentResp{Deployment: domain.DeploymentRecord{ID: "dep-n2"}}, nil
		}
		s1 := &stubControlPlaneServer{
			setNodeTaintsFn: func(ctx context.Context, _ *apiv1.SetNodeTaintsReq) (*apiv1.NodeResp, error) { return nil, n1Err(ctx) },
			createDeploymentFn: func(ctx context.Context, _ *apiv1.CreateDeploymentReq) (*apiv1.DeploymentResp, error) {
				return nil, n1Err(ctx)
			},
			getDeploymentFn: func(ctx context.Context, _ *apiv1.GetDeploymentReq) (*apiv1.DeploymentResp, error) {
				return nil, n1Err(ctx)
			},
			listDeploymentsFn: func(ctx context.Context, _ *apiv1.ListDeploymentsReq) (*apiv1.ListDeploymentsResp, error) {
				return nil, n1Err(ctx)
			},
			updateDeploymentFn: func(ctx context.Context, _ *apiv1.UpdateDeploymentReq) (*apiv1.DeploymentResp, error) {
				return nil, n1Err(ctx)
			},
			scaleDeploymentFn: func(ctx context.Context, _ *apiv1.ScaleDeploymentReq) (*apiv1.DeploymentResp, error) {
				return nil, n1Err(ctx)
			},
			rollbackDeployFn: func(ctx context.Context, _ *apiv1.RollbackDeploymentReq) (*apiv1.DeploymentResp, error) {
				return nil, n1Err(ctx)
			},
			pauseDeploymentFn: func(ctx context.Context, _ *apiv1.PauseDeploymentReq) (*apiv1.DeploymentResp, error) {
				return nil, n1Err(ctx)
			},
			resumeDeploymentFn: func(ctx context.Context, _ *apiv1.ResumeDeploymentReq) (*apiv1.DeploymentResp, error) {
				return nil, n1Err(ctx)
			},
			deleteDeploymentFn: func(ctx context.Context, _ *apiv1.DeleteDeploymentReq) (*apiv1.DeploymentResp, error) {
				return nil, n1Err(ctx)
			},
		}
		s2 := &stubControlPlaneServer{
			setNodeTaintsFn: func(context.Context, *apiv1.SetNodeTaintsReq) (*apiv1.NodeResp, error) {
				n2Hits.Add(1)
				return &apiv1.NodeResp{Node: domain.NodeRecord{ID: "node-n2"}}, nil
			},
			createDeploymentFn: func(context.Context, *apiv1.CreateDeploymentReq) (*apiv1.DeploymentResp, error) { return depOK() },
			getDeploymentFn:    func(context.Context, *apiv1.GetDeploymentReq) (*apiv1.DeploymentResp, error) { return depOK() },
			listDeploymentsFn: func(context.Context, *apiv1.ListDeploymentsReq) (*apiv1.ListDeploymentsResp, error) {
				n2Hits.Add(1)
				return &apiv1.ListDeploymentsResp{Deployments: []domain.DeploymentRecord{{ID: "dep-n2"}}}, nil
			},
			updateDeploymentFn: func(context.Context, *apiv1.UpdateDeploymentReq) (*apiv1.DeploymentResp, error) { return depOK() },
			scaleDeploymentFn:  func(context.Context, *apiv1.ScaleDeploymentReq) (*apiv1.DeploymentResp, error) { return depOK() },
			rollbackDeployFn:   func(context.Context, *apiv1.RollbackDeploymentReq) (*apiv1.DeploymentResp, error) { return depOK() },
			pauseDeploymentFn:  func(context.Context, *apiv1.PauseDeploymentReq) (*apiv1.DeploymentResp, error) { return depOK() },
			resumeDeploymentFn: func(context.Context, *apiv1.ResumeDeploymentReq) (*apiv1.DeploymentResp, error) { return depOK() },
			deleteDeploymentFn: func(context.Context, *apiv1.DeleteDeploymentReq) (*apiv1.DeploymentResp, error) { return depOK() },
		}
		return s1, s2
	}

	for _, mode := range []struct {
		name     string
		redirect bool
	}{
		{name: "retry_on_unavailable", redirect: false},
		{name: "redirect_on_leader_hint", redirect: true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			for _, tc := range retryCases {
				t.Run(tc.name, func(t *testing.T) {
					var n1Hits, n2Hits atomic.Int32
					s1, s2 := makeStubs(&n1Hits, &n2Hits, mode.redirect)
					pool := newPairPool(t, s1, s2)
					if err := tc.call(pool); err != nil {
						t.Fatalf("%s (%s) failed: %v", tc.name, mode.name, err)
					}
					if n1Hits.Load() != 1 || n2Hits.Load() != 1 || pool.PreferredLeader() != "n2" {
						t.Fatalf("%s (%s) unexpected stats: n1=%d n2=%d preferred=%q",
							tc.name, mode.name, n1Hits.Load(), n2Hits.Load(), pool.PreferredLeader())
					}
				})
			}
		})
	}
}

// TestGRPCContractsPhase8NamespacesAndRBAC 验证 Phase 8 新增的 13 个 ControlPlaneService RPC 及多租户 Namespace 线协议：
// 1) 方法全限定路径与 provisioner.proto 一致且 Streams 索引 0/1/2 未移位；
// 2) NamespaceRecord/HardQuota/RoleRecord/RoleBindingRecord 及 19 个既存请求结构体 Namespace 字段完整往返；
// 3) JSON omitempty 边界（Namespace 空值省略，Replayed=false 与 Accepted=false 显式输出）；
// 4) 既有 ControlPlaneService 前缀 mTLS ACL 自动拒绝 OU=agent 并放行 OU=cli。
func TestGRPCContractsPhase8NamespacesAndRBAC(t *testing.T) {
	now := time.Date(2027, 1, 2, 15, 0, 0, 0, time.UTC)
	var seenMethods []string
	var mu sync.Mutex
	methodRecorder := func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		mu.Lock()
		seenMethods = append(seenMethods, info.FullMethod)
		mu.Unlock()
		return handler(ctx, req)
	}

	var gotRoleReq *apiv1.GetRoleReq
	var gotBindingReq *apiv1.GetRoleBindingReq
	var gotDeleteRoleReq *apiv1.DeleteRoleReq
	var gotDeleteBindingReq *apiv1.DeleteRoleBindingReq
	var gotListRolesReq *apiv1.ListRolesReq
	var gotListBindingsReq *apiv1.ListRoleBindingsReq

	stub := &stubControlPlaneServer{
		createNamespaceFn: func(_ context.Context, req *apiv1.CreateNamespaceReq) (*apiv1.NamespaceResp, error) {
			return &apiv1.NamespaceResp{
				Namespace: domain.NamespaceRecord{
					Name:      req.Name,
					Labels:    req.Labels,
					HardQuota: req.HardQuota,
					Version:   1,
					CreatedAt: now,
					UpdatedAt: now,
				},
				Replayed: req.IdempotencyKey == "replay",
			}, nil
		},
		getNamespaceFn: func(_ context.Context, req *apiv1.GetNamespaceReq) (*apiv1.NamespaceResp, error) {
			return &apiv1.NamespaceResp{
				Namespace: domain.NamespaceRecord{Name: req.Name, Version: 2},
			}, nil
		},
		listNamespacesFn: func(_ context.Context, _ *apiv1.ListNamespacesReq) (*apiv1.ListNamespacesResp, error) {
			return &apiv1.ListNamespacesResp{
				Namespaces: []domain.NamespaceRecord{{Name: "default"}, {Name: "team-a"}},
			}, nil
		},
		updateNamespaceQuotaFn: func(_ context.Context, req *apiv1.UpdateNamespaceQuotaReq) (*apiv1.NamespaceResp, error) {
			return &apiv1.NamespaceResp{
				Namespace: domain.NamespaceRecord{
					Name:      req.Name,
					Labels:    req.Labels,
					HardQuota: req.HardQuota,
					Version:   req.ExpectedVersion + 1,
				},
			}, nil
		},
		deleteNamespaceFn: func(_ context.Context, req *apiv1.DeleteNamespaceReq) (*apiv1.NamespaceResp, error) {
			return &apiv1.NamespaceResp{
				Namespace: domain.NamespaceRecord{Name: req.Name, Deleting: true, Version: 3},
			}, nil
		},
		applyRoleFn: func(_ context.Context, req *apiv1.ApplyRoleReq) (*apiv1.RoleResp, error) {
			r := req.Role
			r.Version = req.ExpectedVersion + 1
			r.CreatedAt = now
			r.UpdatedAt = now
			return &apiv1.RoleResp{Role: r}, nil
		},
		getRoleFn: func(_ context.Context, req *apiv1.GetRoleReq) (*apiv1.RoleResp, error) {
			gotRoleReq = req
			return &apiv1.RoleResp{
				Role: domain.RoleRecord{ID: req.ID, Namespace: req.Namespace, IsClusterRole: req.IsClusterRole},
			}, nil
		},
		listRolesFn: func(_ context.Context, req *apiv1.ListRolesReq) (*apiv1.ListRolesResp, error) {
			gotListRolesReq = req
			return &apiv1.ListRolesResp{
				Roles: []domain.RoleRecord{{ID: "r-1", Namespace: req.Namespace, Name: "dev"}},
			}, nil
		},
		deleteRoleFn: func(_ context.Context, req *apiv1.DeleteRoleReq) (*apiv1.AckResp, error) {
			gotDeleteRoleReq = req
			return &apiv1.AckResp{Accepted: false, Message: "pending"}, nil
		},
		applyRoleBindingFn: func(_ context.Context, req *apiv1.ApplyRoleBindingReq) (*apiv1.RoleBindingResp, error) {
			b := req.RoleBinding
			b.Version = req.ExpectedVersion + 1
			b.CreatedAt = now
			b.UpdatedAt = now
			return &apiv1.RoleBindingResp{RoleBinding: b}, nil
		},
		getRoleBindingFn: func(_ context.Context, req *apiv1.GetRoleBindingReq) (*apiv1.RoleBindingResp, error) {
			gotBindingReq = req
			return &apiv1.RoleBindingResp{
				RoleBinding: domain.RoleBindingRecord{ID: req.ID, Namespace: req.Namespace, IsClusterBinding: req.IsClusterBinding},
			}, nil
		},
		listRoleBindingsFn: func(_ context.Context, req *apiv1.ListRoleBindingsReq) (*apiv1.ListRoleBindingsResp, error) {
			gotListBindingsReq = req
			return &apiv1.ListRoleBindingsResp{
				RoleBindings: []domain.RoleBindingRecord{{ID: "rb-1", Namespace: req.Namespace, Name: "dev-bind"}},
			}, nil
		},
		deleteRoleBindingFn: func(_ context.Context, req *apiv1.DeleteRoleBindingReq) (*apiv1.AckResp, error) {
			gotDeleteBindingReq = req
			return &apiv1.AckResp{Accepted: true, Message: req.ID}, nil
		},
	}

	lis := startBufconnServer(t, false, func(srv *grpc.Server) {
		apiv1.RegisterControlPlaneServiceServer(srv, stub)
	}, grpc.UnaryInterceptor(methodRecorder))
	conn := dialBufconn(t, lis, true)
	cp := apiv1.NewControlPlaneServiceClient(conn)

	// 1. 13 个新增 Unary RPC 完整往返。
	quota := &domain.ResourceQuotaSpec{CPUMillis: 4000, MemoryMB: 8192, DiskMB: 20480, MaxContainers: 10, MaxDeployments: 0}
	nsResp, err := cp.CreateNamespace(context.Background(), &apiv1.CreateNamespaceReq{
		IdempotencyKey: "ns-k1",
		Name:           "team-a",
		Labels:         map[string]string{"env": "prod"},
		HardQuota:      quota,
	})
	if err != nil {
		t.Fatalf("CreateNamespace failed: %v", err)
	}
	if nsResp.Replayed || nsResp.Namespace.Name != "team-a" || nsResp.Namespace.HardQuota == nil ||
		nsResp.Namespace.HardQuota.CPUMillis != 4000 || nsResp.Namespace.HardQuota.MaxContainers != 10 || nsResp.Namespace.HardQuota.MaxDeployments != 0 {
		t.Fatalf("CreateNamespace response mismatch: %+v", nsResp)
	}
	if resp, err := cp.GetNamespace(context.Background(), &apiv1.GetNamespaceReq{Name: "team-a"}); err != nil || resp.Namespace.Version != 2 {
		t.Fatalf("GetNamespace mismatch: resp=%+v err=%v", resp, err)
	}
	if resp, err := cp.ListNamespaces(context.Background(), &apiv1.ListNamespacesReq{}); err != nil || len(resp.Namespaces) != 2 {
		t.Fatalf("ListNamespaces mismatch: resp=%+v err=%v", resp, err)
	}
	if resp, err := cp.UpdateNamespaceQuota(context.Background(), &apiv1.UpdateNamespaceQuotaReq{
		Name:            "team-a",
		Labels:          map[string]string{"tier": "gold"},
		HardQuota:       quota,
		ExpectedVersion: 2,
	}); err != nil || resp.Namespace.Version != 3 || resp.Namespace.Labels["tier"] != "gold" {
		t.Fatalf("UpdateNamespaceQuota mismatch: resp=%+v err=%v", resp, err)
	}
	if resp, err := cp.DeleteNamespace(context.Background(), &apiv1.DeleteNamespaceReq{Name: "team-a"}); err != nil || !resp.Namespace.Deleting {
		t.Fatalf("DeleteNamespace mismatch: resp=%+v err=%v", resp, err)
	}

	roleResp, err := cp.ApplyRole(context.Background(), &apiv1.ApplyRoleReq{
		Role: domain.RoleRecord{
			ID:        "r-dev",
			Namespace: "team-a",
			Name:      "developer",
			Rules: []domain.PolicyRule{
				{APIGroups: []string{""}, Resources: []string{domain.ResourceContainers}, Verbs: []string{domain.VerbGet, domain.VerbList}, ResourceNames: []string{"web"}},
			},
		},
		ExpectedVersion: 4,
	})
	if err != nil || roleResp.Role.Version != 5 || len(roleResp.Role.Rules) != 1 || roleResp.Role.Rules[0].ResourceNames[0] != "web" {
		t.Fatalf("ApplyRole mismatch: resp=%+v err=%v", roleResp, err)
	}
	if resp, err := cp.GetRole(context.Background(), &apiv1.GetRoleReq{ID: "r-cluster", IsClusterRole: true}); err != nil || !resp.Role.IsClusterRole || gotRoleReq.ID != "r-cluster" {
		t.Fatalf("GetRole mismatch: resp=%+v req=%+v err=%v", resp, gotRoleReq, err)
	}
	if resp, err := cp.ListRoles(context.Background(), &apiv1.ListRolesReq{Namespace: "team-a", IncludeCluster: true}); err != nil || len(resp.Roles) != 1 || !gotListRolesReq.IncludeCluster {
		t.Fatalf("ListRoles mismatch: resp=%+v req=%+v err=%v", resp, gotListRolesReq, err)
	}
	if ack, err := cp.DeleteRole(context.Background(), &apiv1.DeleteRoleReq{ID: "r-dev", Namespace: "team-a", IsClusterRole: false}); err != nil || ack.Accepted || ack.Message != "pending" || gotDeleteRoleReq.Namespace != "team-a" {
		t.Fatalf("DeleteRole mismatch: ack=%+v req=%+v err=%v", ack, gotDeleteRoleReq, err)
	}

	bindResp, err := cp.ApplyRoleBinding(context.Background(), &apiv1.ApplyRoleBindingReq{
		RoleBinding: domain.RoleBindingRecord{
			ID:               "rb-admin",
			Name:             "cluster-admins",
			RoleRef:          "admin",
			RoleIsCluster:    true,
			IsClusterBinding: true,
			Subjects:         []domain.SubjectRef{{Kind: domain.SubjectOU, Name: tlsx.RoleCLI}, {Kind: domain.SubjectUser, Name: "alice"}},
		},
		ExpectedVersion: 7,
	})
	if err != nil || bindResp.RoleBinding.Version != 8 || !bindResp.RoleBinding.IsClusterBinding || len(bindResp.RoleBinding.Subjects) != 2 {
		t.Fatalf("ApplyRoleBinding mismatch: resp=%+v err=%v", bindResp, err)
	}
	if resp, err := cp.GetRoleBinding(context.Background(), &apiv1.GetRoleBindingReq{ID: "rb-admin", IsClusterBinding: true}); err != nil || !resp.RoleBinding.IsClusterBinding || gotBindingReq.ID != "rb-admin" {
		t.Fatalf("GetRoleBinding mismatch: resp=%+v req=%+v err=%v", resp, gotBindingReq, err)
	}
	if resp, err := cp.ListRoleBindings(context.Background(), &apiv1.ListRoleBindingsReq{Namespace: "team-a", IncludeCluster: true}); err != nil || len(resp.RoleBindings) != 1 || !gotListBindingsReq.IncludeCluster {
		t.Fatalf("ListRoleBindings mismatch: resp=%+v req=%+v err=%v", resp, gotListBindingsReq, err)
	}
	if ack, err := cp.DeleteRoleBinding(context.Background(), &apiv1.DeleteRoleBindingReq{ID: "rb-admin", IsClusterBinding: true}); err != nil || !ack.Accepted || !gotDeleteBindingReq.IsClusterBinding {
		t.Fatalf("DeleteRoleBinding mismatch: ack=%+v req=%+v err=%v", ack, gotDeleteBindingReq, err)
	}

	wantMethods := []string{
		apiv1.ControlPlaneService_CreateNamespace_FullMethodName,
		apiv1.ControlPlaneService_GetNamespace_FullMethodName,
		apiv1.ControlPlaneService_ListNamespaces_FullMethodName,
		apiv1.ControlPlaneService_UpdateNamespaceQuota_FullMethodName,
		apiv1.ControlPlaneService_DeleteNamespace_FullMethodName,
		apiv1.ControlPlaneService_ApplyRole_FullMethodName,
		apiv1.ControlPlaneService_GetRole_FullMethodName,
		apiv1.ControlPlaneService_ListRoles_FullMethodName,
		apiv1.ControlPlaneService_DeleteRole_FullMethodName,
		apiv1.ControlPlaneService_ApplyRoleBinding_FullMethodName,
		apiv1.ControlPlaneService_GetRoleBinding_FullMethodName,
		apiv1.ControlPlaneService_ListRoleBindings_FullMethodName,
		apiv1.ControlPlaneService_DeleteRoleBinding_FullMethodName,
	}
	wantProtoPaths := []string{
		"/provisioner.v1.ControlPlaneService/CreateNamespace",
		"/provisioner.v1.ControlPlaneService/GetNamespace",
		"/provisioner.v1.ControlPlaneService/ListNamespaces",
		"/provisioner.v1.ControlPlaneService/UpdateNamespaceQuota",
		"/provisioner.v1.ControlPlaneService/DeleteNamespace",
		"/provisioner.v1.ControlPlaneService/ApplyRole",
		"/provisioner.v1.ControlPlaneService/GetRole",
		"/provisioner.v1.ControlPlaneService/ListRoles",
		"/provisioner.v1.ControlPlaneService/DeleteRole",
		"/provisioner.v1.ControlPlaneService/ApplyRoleBinding",
		"/provisioner.v1.ControlPlaneService/GetRoleBinding",
		"/provisioner.v1.ControlPlaneService/ListRoleBindings",
		"/provisioner.v1.ControlPlaneService/DeleteRoleBinding",
	}
	if !reflect.DeepEqual(wantMethods, wantProtoPaths) {
		t.Fatalf("method constants mismatch: got %v want %v", wantMethods, wantProtoPaths)
	}
	if !reflect.DeepEqual(seenMethods, wantProtoPaths) {
		t.Fatalf("interceptor observed methods %v, want %v", seenMethods, wantProtoPaths)
	}

	// 2. 校验 Streams 索引 0/1/2 保持不变，防止流式 RPC 客户端错位。
	wantStreams := []string{"StreamContainerLogs", "StreamEvents", "ExecContainer"}
	if len(apiv1.ControlPlaneService_ServiceDesc.Streams) != len(wantStreams) {
		t.Fatalf("unexpected Streams count: %d", len(apiv1.ControlPlaneService_ServiceDesc.Streams))
	}
	for i, name := range wantStreams {
		if apiv1.ControlPlaneService_ServiceDesc.Streams[i].StreamName != name {
			t.Fatalf("Streams[%d] = %q, want %q", i, apiv1.ControlPlaneService_ServiceDesc.Streams[i].StreamName, name)
		}
	}

	// 3. 校验全部 19 个既有请求结构体支持 Namespace 序列化/反序列化且空值 omitempty。
	codec := encoding.GetCodec(apiv1.CodecName)
	nsCases := []struct {
		name string
		zero any
		set  any
		get  func(raw []byte) (string, error)
	}{
		{"CreateContainerReq", &apiv1.CreateContainerReq{}, &apiv1.CreateContainerReq{Namespace: "ns-1"}, func(b []byte) (string, error) {
			var v apiv1.CreateContainerReq
			return v.Namespace, codec.Unmarshal(b, &v)
		}},
		{"GetContainerReq", &apiv1.GetContainerReq{}, &apiv1.GetContainerReq{Namespace: "ns-1"}, func(b []byte) (string, error) {
			var v apiv1.GetContainerReq
			return v.Namespace, codec.Unmarshal(b, &v)
		}},
		{"ListContainersReq", &apiv1.ListContainersReq{}, &apiv1.ListContainersReq{Namespace: "ns-1"}, func(b []byte) (string, error) {
			var v apiv1.ListContainersReq
			return v.Namespace, codec.Unmarshal(b, &v)
		}},
		{"StopContainerReq", &apiv1.StopContainerReq{}, &apiv1.StopContainerReq{Namespace: "ns-1"}, func(b []byte) (string, error) {
			var v apiv1.StopContainerReq
			return v.Namespace, codec.Unmarshal(b, &v)
		}},
		{"StartContainerReq", &apiv1.StartContainerReq{}, &apiv1.StartContainerReq{Namespace: "ns-1"}, func(b []byte) (string, error) {
			var v apiv1.StartContainerReq
			return v.Namespace, codec.Unmarshal(b, &v)
		}},
		{"DeleteContainerReq", &apiv1.DeleteContainerReq{}, &apiv1.DeleteContainerReq{Namespace: "ns-1"}, func(b []byte) (string, error) {
			var v apiv1.DeleteContainerReq
			return v.Namespace, codec.Unmarshal(b, &v)
		}},
		{"StreamLogsReq", &apiv1.StreamLogsReq{}, &apiv1.StreamLogsReq{Namespace: "ns-1"}, func(b []byte) (string, error) {
			var v apiv1.StreamLogsReq
			return v.Namespace, codec.Unmarshal(b, &v)
		}},
		{"ExecInit", &apiv1.ExecInit{}, &apiv1.ExecInit{Namespace: "ns-1"}, func(b []byte) (string, error) {
			var v apiv1.ExecInit
			return v.Namespace, codec.Unmarshal(b, &v)
		}},
		{"CreateDeploymentReq", &apiv1.CreateDeploymentReq{}, &apiv1.CreateDeploymentReq{Namespace: "ns-1"}, func(b []byte) (string, error) {
			var v apiv1.CreateDeploymentReq
			return v.Namespace, codec.Unmarshal(b, &v)
		}},
		{"GetDeploymentReq", &apiv1.GetDeploymentReq{}, &apiv1.GetDeploymentReq{Namespace: "ns-1"}, func(b []byte) (string, error) {
			var v apiv1.GetDeploymentReq
			return v.Namespace, codec.Unmarshal(b, &v)
		}},
		{"ListDeploymentsReq", &apiv1.ListDeploymentsReq{}, &apiv1.ListDeploymentsReq{Namespace: "ns-1"}, func(b []byte) (string, error) {
			var v apiv1.ListDeploymentsReq
			return v.Namespace, codec.Unmarshal(b, &v)
		}},
		{"UpdateDeploymentReq", &apiv1.UpdateDeploymentReq{}, &apiv1.UpdateDeploymentReq{Namespace: "ns-1"}, func(b []byte) (string, error) {
			var v apiv1.UpdateDeploymentReq
			return v.Namespace, codec.Unmarshal(b, &v)
		}},
		{"ScaleDeploymentReq", &apiv1.ScaleDeploymentReq{}, &apiv1.ScaleDeploymentReq{Namespace: "ns-1"}, func(b []byte) (string, error) {
			var v apiv1.ScaleDeploymentReq
			return v.Namespace, codec.Unmarshal(b, &v)
		}},
		{"RollbackDeploymentReq", &apiv1.RollbackDeploymentReq{}, &apiv1.RollbackDeploymentReq{Namespace: "ns-1"}, func(b []byte) (string, error) {
			var v apiv1.RollbackDeploymentReq
			return v.Namespace, codec.Unmarshal(b, &v)
		}},
		{"PauseDeploymentReq", &apiv1.PauseDeploymentReq{}, &apiv1.PauseDeploymentReq{Namespace: "ns-1"}, func(b []byte) (string, error) {
			var v apiv1.PauseDeploymentReq
			return v.Namespace, codec.Unmarshal(b, &v)
		}},
		{"ResumeDeploymentReq", &apiv1.ResumeDeploymentReq{}, &apiv1.ResumeDeploymentReq{Namespace: "ns-1"}, func(b []byte) (string, error) {
			var v apiv1.ResumeDeploymentReq
			return v.Namespace, codec.Unmarshal(b, &v)
		}},
		{"DeleteDeploymentReq", &apiv1.DeleteDeploymentReq{}, &apiv1.DeleteDeploymentReq{Namespace: "ns-1"}, func(b []byte) (string, error) {
			var v apiv1.DeleteDeploymentReq
			return v.Namespace, codec.Unmarshal(b, &v)
		}},
		{"ListEventsReq", &apiv1.ListEventsReq{}, &apiv1.ListEventsReq{Namespace: "ns-1"}, func(b []byte) (string, error) {
			var v apiv1.ListEventsReq
			return v.Namespace, codec.Unmarshal(b, &v)
		}},
		{"GetContainerStatsReq", &apiv1.GetContainerStatsReq{}, &apiv1.GetContainerStatsReq{Namespace: "ns-1"}, func(b []byte) (string, error) {
			var v apiv1.GetContainerStatsReq
			return v.Namespace, codec.Unmarshal(b, &v)
		}},
	}
	for _, tc := range nsCases {
		zeroRaw, err := codec.Marshal(tc.zero)
		if err != nil {
			t.Fatalf("%s marshal zero failed: %v", tc.name, err)
		}
		if bytes.Contains(zeroRaw, []byte(`"namespace"`)) {
			t.Fatalf("%s zero value leaked namespace field: %s", tc.name, string(zeroRaw))
		}
		setRaw, err := codec.Marshal(tc.set)
		if err != nil {
			t.Fatalf("%s marshal namespace failed: %v", tc.name, err)
		}
		got, err := tc.get(setRaw)
		if err != nil || got != "ns-1" {
			t.Fatalf("%s namespace roundtrip mismatch: got=%q err=%v raw=%s", tc.name, got, err, string(setRaw))
		}
	}

	// 4. 验证 NamespaceResp.Replayed=false 与 AckResp.Accepted=false 显式序列化。
	rawNSResp, err := codec.Marshal(&apiv1.NamespaceResp{Namespace: domain.NamespaceRecord{Name: "default"}, Replayed: false})
	if err != nil {
		t.Fatalf("marshal NamespaceResp failed: %v", err)
	}
	if !bytes.Contains(rawNSResp, []byte(`"replayed":false`)) {
		t.Fatalf("expected explicit replayed:false in NamespaceResp JSON, got %s", string(rawNSResp))
	}
	rawAckResp, err := codec.Marshal(&apiv1.AckResp{Accepted: false})
	if err != nil {
		t.Fatalf("marshal AckResp failed: %v", err)
	}
	if !bytes.Contains(rawAckResp, []byte(`"accepted":false`)) {
		t.Fatalf("expected explicit accepted:false in AckResp JSON, got %s", string(rawAckResp))
	}

	// 5. 验证 mTLS ACL：OU=agent 被拒绝（PermissionDenied），OU=cli 与 OU=master 放行。
	caPath, masterKP, cliKP, agentKP := generatePhase6RolePKI(t)
	srvOpt, err := tlsx.NewGRPCServerOption(tlsx.Config{
		CAFile:            caPath,
		CertFile:          masterKP.CertPath,
		KeyFile:           masterKP.KeyPath,
		RequireClientCert: true,
		AllowedClientOUs:  []string{tlsx.RoleMaster, tlsx.RoleCLI, tlsx.RoleAgent},
	})
	if err != nil {
		t.Fatalf("NewGRPCServerOption: %v", err)
	}
	unaryAuth, streamAuth := tlsx.NewAuthInterceptors([]tlsx.MethodAuthRule{
		{Prefix: "/provisioner.v1.ControlPlaneService/", AllowedOUs: []string{tlsx.RoleCLI, tlsx.RoleMaster}},
		{Prefix: "/", AllowedOUs: []string{tlsx.RoleMaster}},
	})
	tlsLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mTLS: %v", err)
	}
	tlsSrv := apiv1.NewServer(srvOpt, grpc.ChainUnaryInterceptor(unaryAuth), grpc.ChainStreamInterceptor(streamAuth))
	apiv1.RegisterControlPlaneServiceServer(tlsSrv, stub)
	go func() { _ = tlsSrv.Serve(tlsLis) }()
	t.Cleanup(func() {
		tlsSrv.Stop()
		_ = tlsLis.Close()
	})

	dialAsRole := func(kp tlsx.CertKeyPair) apiv1.ControlPlaneServiceClient {
		t.Helper()
		opt, err := tlsx.NewGRPCDialOption(tlsx.Config{
			CAFile:   caPath,
			CertFile: kp.CertPath,
			KeyFile:  kp.KeyPath,
		}, tlsLis.Addr().String())
		if err != nil {
			t.Fatalf("NewGRPCDialOption: %v", err)
		}
		cc, err := apiv1.Dial(context.Background(), tlsLis.Addr().String(), opt)
		if err != nil {
			t.Fatalf("dial mTLS: %v", err)
		}
		t.Cleanup(func() { _ = cc.Close() })
		return apiv1.NewControlPlaneServiceClient(cc)
	}

	agentCP := dialAsRole(agentKP)
	if _, err := agentCP.CreateNamespace(context.Background(), &apiv1.CreateNamespaceReq{Name: "denied"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected OU=agent CreateNamespace PermissionDenied, got %v", err)
	}
	if _, err := agentCP.ApplyRole(context.Background(), &apiv1.ApplyRoleReq{Role: domain.RoleRecord{Name: "r"}}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected OU=agent ApplyRole PermissionDenied, got %v", err)
	}
	if _, err := agentCP.DeleteRoleBinding(context.Background(), &apiv1.DeleteRoleBindingReq{ID: "rb-1"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected OU=agent DeleteRoleBinding PermissionDenied, got %v", err)
	}

	cliCP := dialAsRole(cliKP)
	if _, err := cliCP.CreateNamespace(context.Background(), &apiv1.CreateNamespaceReq{Name: "ok-cli"}); err != nil {
		t.Fatalf("expected OU=cli CreateNamespace allowed, got %v", err)
	}
	if _, err := cliCP.ApplyRole(context.Background(), &apiv1.ApplyRoleReq{Role: domain.RoleRecord{Name: "ok-cli"}}); err != nil {
		t.Fatalf("expected OU=cli ApplyRole allowed, got %v", err)
	}
	if _, err := cliCP.DeleteRoleBinding(context.Background(), &apiv1.DeleteRoleBindingReq{ID: "rb-1"}); err != nil {
		t.Fatalf("expected OU=cli DeleteRoleBinding allowed, got %v", err)
	}
}

// TestLeaderPoolPhase8RetryMatrix 严格验证 Phase 8 全部 13 个 LeaderPool 包装方法的重定向与重试边界：
//   - 未带幂等键的 CreateNamespace、ExpectedVersion==0 的 UpdateNamespaceQuota、DeleteRole 与 DeleteRoleBinding
//     遇 Unavailable 时必须仅调用 1 次且不重试（防止重复创建、覆盖并发配额或把已提交删除误报为 NotFound）；
//   - 带幂等键 CreateNamespace、ExpectedVersion>0 UpdateNamespaceQuota、读操作、DeleteNamespace、ApplyRole 与 ApplyRoleBinding
//     支持 Unavailable 故障转移重试；全部 13 个方法均支持 FailedPrecondition+LeaderHint 定向跳转。
func TestLeaderPoolPhase8RetryMatrix(t *testing.T) {
	newPairPool := func(t *testing.T, node1Stub, node2Stub *stubControlPlaneServer) *apiv1.LeaderPool {
		t.Helper()
		lis1 := startBufconnServer(t, false, func(srv *grpc.Server) {
			apiv1.RegisterControlPlaneServiceServer(srv, node1Stub)
		})
		lis2 := startBufconnServer(t, false, func(srv *grpc.Server) {
			apiv1.RegisterControlPlaneServiceServer(srv, node2Stub)
		})
		listeners := map[string]*bufconn.Listener{"n1": lis1, "n2": lis2}
		pool, err := apiv1.NewLeaderPool([]string{"n1", "n2"}, nil, nil, func(ctx context.Context, addr string) (*grpc.ClientConn, error) {
			lis := listeners[addr]
			return apiv1.Dial(ctx, addr,
				grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
				grpc.WithTransportCredentials(insecure.NewCredentials()),
			)
		})
		if err != nil {
			t.Fatalf("NewLeaderPool failed: %v", err)
		}
		t.Cleanup(func() { _ = pool.Close() })
		return pool
	}

	makeStubs := func(n1Hits, n2Hits *atomic.Int32, redirect bool) (*stubControlPlaneServer, *stubControlPlaneServer) {
		n1Err := func(ctx context.Context) error {
			n1Hits.Add(1)
			if redirect {
				apiv1.AttachLeaderHint(ctx, "m2", "n2")
				return apiv1.NewNotLeaderError("m2", "n2")
			}
			return status.Error(codes.Unavailable, "n1 unavailable")
		}
		nsOK := func() (*apiv1.NamespaceResp, error) {
			n2Hits.Add(1)
			return &apiv1.NamespaceResp{Namespace: domain.NamespaceRecord{Name: "ns-n2"}}, nil
		}
		roleOK := func() (*apiv1.RoleResp, error) {
			n2Hits.Add(1)
			return &apiv1.RoleResp{Role: domain.RoleRecord{ID: "role-n2"}}, nil
		}
		rbOK := func() (*apiv1.RoleBindingResp, error) {
			n2Hits.Add(1)
			return &apiv1.RoleBindingResp{RoleBinding: domain.RoleBindingRecord{ID: "rb-n2"}}, nil
		}
		s1 := &stubControlPlaneServer{
			createNamespaceFn: func(ctx context.Context, _ *apiv1.CreateNamespaceReq) (*apiv1.NamespaceResp, error) {
				return nil, n1Err(ctx)
			},
			getNamespaceFn: func(ctx context.Context, _ *apiv1.GetNamespaceReq) (*apiv1.NamespaceResp, error) {
				return nil, n1Err(ctx)
			},
			listNamespacesFn: func(ctx context.Context, _ *apiv1.ListNamespacesReq) (*apiv1.ListNamespacesResp, error) {
				return nil, n1Err(ctx)
			},
			updateNamespaceQuotaFn: func(ctx context.Context, _ *apiv1.UpdateNamespaceQuotaReq) (*apiv1.NamespaceResp, error) {
				return nil, n1Err(ctx)
			},
			deleteNamespaceFn: func(ctx context.Context, _ *apiv1.DeleteNamespaceReq) (*apiv1.NamespaceResp, error) {
				return nil, n1Err(ctx)
			},
			applyRoleFn:  func(ctx context.Context, _ *apiv1.ApplyRoleReq) (*apiv1.RoleResp, error) { return nil, n1Err(ctx) },
			getRoleFn:    func(ctx context.Context, _ *apiv1.GetRoleReq) (*apiv1.RoleResp, error) { return nil, n1Err(ctx) },
			listRolesFn:  func(ctx context.Context, _ *apiv1.ListRolesReq) (*apiv1.ListRolesResp, error) { return nil, n1Err(ctx) },
			deleteRoleFn: func(ctx context.Context, _ *apiv1.DeleteRoleReq) (*apiv1.AckResp, error) { return nil, n1Err(ctx) },
			applyRoleBindingFn: func(ctx context.Context, _ *apiv1.ApplyRoleBindingReq) (*apiv1.RoleBindingResp, error) {
				return nil, n1Err(ctx)
			},
			getRoleBindingFn: func(ctx context.Context, _ *apiv1.GetRoleBindingReq) (*apiv1.RoleBindingResp, error) {
				return nil, n1Err(ctx)
			},
			listRoleBindingsFn: func(ctx context.Context, _ *apiv1.ListRoleBindingsReq) (*apiv1.ListRoleBindingsResp, error) {
				return nil, n1Err(ctx)
			},
			deleteRoleBindingFn: func(ctx context.Context, _ *apiv1.DeleteRoleBindingReq) (*apiv1.AckResp, error) {
				return nil, n1Err(ctx)
			},
		}
		s2 := &stubControlPlaneServer{
			createNamespaceFn: func(context.Context, *apiv1.CreateNamespaceReq) (*apiv1.NamespaceResp, error) { return nsOK() },
			getNamespaceFn:    func(context.Context, *apiv1.GetNamespaceReq) (*apiv1.NamespaceResp, error) { return nsOK() },
			listNamespacesFn: func(context.Context, *apiv1.ListNamespacesReq) (*apiv1.ListNamespacesResp, error) {
				n2Hits.Add(1)
				return &apiv1.ListNamespacesResp{Namespaces: []domain.NamespaceRecord{{Name: "ns-n2"}}}, nil
			},
			updateNamespaceQuotaFn: func(context.Context, *apiv1.UpdateNamespaceQuotaReq) (*apiv1.NamespaceResp, error) { return nsOK() },
			deleteNamespaceFn:      func(context.Context, *apiv1.DeleteNamespaceReq) (*apiv1.NamespaceResp, error) { return nsOK() },
			applyRoleFn:            func(context.Context, *apiv1.ApplyRoleReq) (*apiv1.RoleResp, error) { return roleOK() },
			getRoleFn:              func(context.Context, *apiv1.GetRoleReq) (*apiv1.RoleResp, error) { return roleOK() },
			listRolesFn: func(context.Context, *apiv1.ListRolesReq) (*apiv1.ListRolesResp, error) {
				n2Hits.Add(1)
				return &apiv1.ListRolesResp{Roles: []domain.RoleRecord{{ID: "role-n2"}}}, nil
			},
			deleteRoleFn: func(context.Context, *apiv1.DeleteRoleReq) (*apiv1.AckResp, error) {
				n2Hits.Add(1)
				return &apiv1.AckResp{Accepted: true, Message: "role-n2"}, nil
			},
			applyRoleBindingFn: func(context.Context, *apiv1.ApplyRoleBindingReq) (*apiv1.RoleBindingResp, error) { return rbOK() },
			getRoleBindingFn:   func(context.Context, *apiv1.GetRoleBindingReq) (*apiv1.RoleBindingResp, error) { return rbOK() },
			listRoleBindingsFn: func(context.Context, *apiv1.ListRoleBindingsReq) (*apiv1.ListRoleBindingsResp, error) {
				n2Hits.Add(1)
				return &apiv1.ListRoleBindingsResp{RoleBindings: []domain.RoleBindingRecord{{ID: "rb-n2"}}}, nil
			},
			deleteRoleBindingFn: func(context.Context, *apiv1.DeleteRoleBindingReq) (*apiv1.AckResp, error) {
				n2Hits.Add(1)
				return &apiv1.AckResp{Accepted: true, Message: "rb-n2"}, nil
			},
		}
		return s1, s2
	}

	nonRetryableCases := []struct {
		name string
		call func(*apiv1.LeaderPool) error
	}{
		{
			name: "CreateNamespace_unkeyed",
			call: func(p *apiv1.LeaderPool) error {
				_, err := p.CreateNamespace(context.Background(), &apiv1.CreateNamespaceReq{Name: "unkeyed"})
				return err
			},
		},
		{
			name: "CreateNamespace_whitespace_key",
			call: func(p *apiv1.LeaderPool) error {
				_, err := p.CreateNamespace(context.Background(), &apiv1.CreateNamespaceReq{IdempotencyKey: "   ", Name: "ws"})
				return err
			},
		},
		{
			name: "CreateNamespace_nil_req",
			call: func(p *apiv1.LeaderPool) error {
				_, err := p.CreateNamespace(context.Background(), nil)
				return err
			},
		},
		{
			name: "UpdateNamespaceQuota_zero_expected_version",
			call: func(p *apiv1.LeaderPool) error {
				_, err := p.UpdateNamespaceQuota(context.Background(), &apiv1.UpdateNamespaceQuotaReq{Name: "ns-1", ExpectedVersion: 0})
				return err
			},
		},
		{
			name: "UpdateNamespaceQuota_nil_req",
			call: func(p *apiv1.LeaderPool) error {
				_, err := p.UpdateNamespaceQuota(context.Background(), nil)
				return err
			},
		},
		{
			name: "DeleteRole",
			call: func(p *apiv1.LeaderPool) error {
				_, err := p.DeleteRole(context.Background(), &apiv1.DeleteRoleReq{ID: "r-1"})
				return err
			},
		},
		{
			name: "DeleteRoleBinding",
			call: func(p *apiv1.LeaderPool) error {
				_, err := p.DeleteRoleBinding(context.Background(), &apiv1.DeleteRoleBindingReq{ID: "rb-1"})
				return err
			},
		},
	}

	t.Run("non_retryable_on_unavailable", func(t *testing.T) {
		for _, tc := range nonRetryableCases {
			t.Run(tc.name, func(t *testing.T) {
				var n1Hits, n2Hits atomic.Int32
				s1, s2 := makeStubs(&n1Hits, &n2Hits, false)
				pool := newPairPool(t, s1, s2)
				err := tc.call(pool)
				if status.Code(err) != codes.Unavailable || n1Hits.Load() != 1 || n2Hits.Load() != 0 {
					t.Fatalf("%s must invoke n1 once and never retry n2: err=%v n1=%d n2=%d",
						tc.name, err, n1Hits.Load(), n2Hits.Load())
				}
			})
		}
	})

	retryCases := []struct {
		name string
		call func(*apiv1.LeaderPool) error
	}{
		{
			name: "CreateNamespace_keyed",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.CreateNamespace(context.Background(), &apiv1.CreateNamespaceReq{IdempotencyKey: "ns-k", Name: "team-a"})
				if err == nil && resp.Namespace.Name != "ns-n2" {
					return errors.New("unexpected namespace name")
				}
				return err
			},
		},
		{
			name: "GetNamespace",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.GetNamespace(context.Background(), &apiv1.GetNamespaceReq{Name: "team-a"})
				if err == nil && resp.Namespace.Name != "ns-n2" {
					return errors.New("unexpected namespace name")
				}
				return err
			},
		},
		{
			name: "ListNamespaces",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.ListNamespaces(context.Background(), &apiv1.ListNamespacesReq{})
				if err == nil && (len(resp.Namespaces) != 1 || resp.Namespaces[0].Name != "ns-n2") {
					return errors.New("unexpected namespaces list")
				}
				return err
			},
		},
		{
			name: "UpdateNamespaceQuota_cas",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.UpdateNamespaceQuota(context.Background(), &apiv1.UpdateNamespaceQuotaReq{Name: "team-a", ExpectedVersion: 2})
				if err == nil && resp.Namespace.Name != "ns-n2" {
					return errors.New("unexpected namespace name")
				}
				return err
			},
		},
		{
			name: "DeleteNamespace",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.DeleteNamespace(context.Background(), &apiv1.DeleteNamespaceReq{Name: "team-a"})
				if err == nil && resp.Namespace.Name != "ns-n2" {
					return errors.New("unexpected namespace name")
				}
				return err
			},
		},
		{
			name: "ApplyRole_upsert",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.ApplyRole(context.Background(), &apiv1.ApplyRoleReq{Role: domain.RoleRecord{Name: "dev"}})
				if err == nil && resp.Role.ID != "role-n2" {
					return errors.New("unexpected role id")
				}
				return err
			},
		},
		{
			name: "ApplyRole_cas",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.ApplyRole(context.Background(), &apiv1.ApplyRoleReq{Role: domain.RoleRecord{Name: "dev"}, ExpectedVersion: 3})
				if err == nil && resp.Role.ID != "role-n2" {
					return errors.New("unexpected role id")
				}
				return err
			},
		},
		{
			name: "GetRole",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.GetRole(context.Background(), &apiv1.GetRoleReq{ID: "r-1"})
				if err == nil && resp.Role.ID != "role-n2" {
					return errors.New("unexpected role id")
				}
				return err
			},
		},
		{
			name: "ListRoles",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.ListRoles(context.Background(), &apiv1.ListRolesReq{Namespace: "team-a"})
				if err == nil && (len(resp.Roles) != 1 || resp.Roles[0].ID != "role-n2") {
					return errors.New("unexpected roles list")
				}
				return err
			},
		},
		{
			name: "ApplyRoleBinding_upsert",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.ApplyRoleBinding(context.Background(), &apiv1.ApplyRoleBindingReq{RoleBinding: domain.RoleBindingRecord{Name: "b-1"}})
				if err == nil && resp.RoleBinding.ID != "rb-n2" {
					return errors.New("unexpected role binding id")
				}
				return err
			},
		},
		{
			name: "ApplyRoleBinding_cas",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.ApplyRoleBinding(context.Background(), &apiv1.ApplyRoleBindingReq{RoleBinding: domain.RoleBindingRecord{Name: "b-1"}, ExpectedVersion: 5})
				if err == nil && resp.RoleBinding.ID != "rb-n2" {
					return errors.New("unexpected role binding id")
				}
				return err
			},
		},
		{
			name: "GetRoleBinding",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.GetRoleBinding(context.Background(), &apiv1.GetRoleBindingReq{ID: "rb-1"})
				if err == nil && resp.RoleBinding.ID != "rb-n2" {
					return errors.New("unexpected role binding id")
				}
				return err
			},
		},
		{
			name: "ListRoleBindings",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.ListRoleBindings(context.Background(), &apiv1.ListRoleBindingsReq{Namespace: "team-a"})
				if err == nil && (len(resp.RoleBindings) != 1 || resp.RoleBindings[0].ID != "rb-n2") {
					return errors.New("unexpected role bindings list")
				}
				return err
			},
		},
	}

	redirectOnlyCases := []struct {
		name string
		call func(*apiv1.LeaderPool) error
	}{
		{
			name: "DeleteRole_redirect",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.DeleteRole(context.Background(), &apiv1.DeleteRoleReq{ID: "r-1"})
				if err == nil && (!resp.Accepted || resp.Message != "role-n2") {
					return errors.New("unexpected delete role ack")
				}
				return err
			},
		},
		{
			name: "DeleteRoleBinding_redirect",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.DeleteRoleBinding(context.Background(), &apiv1.DeleteRoleBindingReq{ID: "rb-1"})
				if err == nil && (!resp.Accepted || resp.Message != "rb-n2") {
					return errors.New("unexpected delete role binding ack")
				}
				return err
			},
		},
	}

	for _, mode := range []struct {
		name     string
		redirect bool
	}{
		{name: "retry_on_unavailable", redirect: false},
		{name: "redirect_on_leader_hint", redirect: true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			cases := retryCases
			if mode.redirect {
				cases = append(append([]struct {
					name string
					call func(*apiv1.LeaderPool) error
				}{}, retryCases...), redirectOnlyCases...)
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					var n1Hits, n2Hits atomic.Int32
					s1, s2 := makeStubs(&n1Hits, &n2Hits, mode.redirect)
					pool := newPairPool(t, s1, s2)
					if err := tc.call(pool); err != nil {
						t.Fatalf("%s (%s) failed: %v", tc.name, mode.name, err)
					}
					if n1Hits.Load() != 1 || n2Hits.Load() != 1 || pool.PreferredLeader() != "n2" {
						t.Fatalf("%s (%s) unexpected stats: n1=%d n2=%d preferred=%q",
							tc.name, mode.name, n1Hits.Load(), n2Hits.Load(), pool.PreferredLeader())
					}
				})
			}
		})
	}
}

// TestServiceAndEndpointsContracts 验证 Phase 9.2a 新增的 Service/Endpoints 6 个 RPC、Heartbeat 服务快照同步字段、
// ServiceResp.Replayed 显式 false 序列化、Streams[0..2] 索引不变性以及 mTLS 角色权限边界。
func TestServiceAndEndpointsContracts(t *testing.T) {
	now := time.Date(2027, 1, 2, 16, 0, 0, 0, time.UTC)
	var seenMethods []string
	var mu sync.Mutex
	methodRecorder := func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		mu.Lock()
		seenMethods = append(seenMethods, info.FullMethod)
		mu.Unlock()
		return handler(ctx, req)
	}

	stub := &stubControlPlaneServer{
		createServiceFn: func(_ context.Context, req *apiv1.CreateServiceReq) (*apiv1.ServiceResp, error) {
			return &apiv1.ServiceResp{
				Service: domain.ServiceRecord{
					ID:              "svc-web",
					Namespace:       req.Namespace,
					Name:            req.Name,
					ClusterIP:       req.ClusterIP,
					Ports:           req.Ports,
					Selector:        req.Selector,
					SessionAffinity: req.SessionAffinity,
					Version:         1,
					CreatedAt:       now,
					UpdatedAt:       now,
				},
				Replayed: req.IdempotencyKey == "replay",
			}, nil
		},
		getServiceFn: func(_ context.Context, req *apiv1.GetServiceReq) (*apiv1.ServiceResp, error) {
			return &apiv1.ServiceResp{
				Service: domain.ServiceRecord{ID: req.ID, Namespace: req.Namespace, Name: "web", Version: 2},
			}, nil
		},
		listServicesFn: func(_ context.Context, req *apiv1.ListServicesReq) (*apiv1.ListServicesResp, error) {
			return &apiv1.ListServicesResp{
				Services: []domain.ServiceRecord{{ID: "svc-web", Namespace: req.Namespace, Name: "web"}},
			}, nil
		},
		updateServiceFn: func(_ context.Context, req *apiv1.UpdateServiceReq) (*apiv1.ServiceResp, error) {
			return &apiv1.ServiceResp{
				Service: domain.ServiceRecord{
					ID:              req.ID,
					Namespace:       req.Namespace,
					Ports:           req.Ports,
					Selector:        req.Selector,
					SessionAffinity: req.SessionAffinity,
					Version:         req.ExpectedVersion + 1,
				},
			}, nil
		},
		deleteServiceFn: func(_ context.Context, req *apiv1.DeleteServiceReq) (*apiv1.ServiceResp, error) {
			return &apiv1.ServiceResp{
				Service: domain.ServiceRecord{ID: req.ID, Namespace: req.Namespace, Deleting: true, Version: 4},
			}, nil
		},
		getEndpointsFn: func(_ context.Context, req *apiv1.GetEndpointsReq) (*apiv1.EndpointsResp, error) {
			return &apiv1.EndpointsResp{
				Endpoints: domain.EndpointsRecord{
					ServiceID: req.ServiceID,
					Namespace: req.Namespace,
					Name:      "web",
					ReadyAddresses: []domain.EndpointAddress{
						{ContainerID: "ctr-1", NodeID: "node-1", PodIP: "10.244.1.2", HostIP: "192.168.1.10", HostPort: 30080, TargetPort: 8080},
					},
					NotReadyAddresses: []domain.EndpointAddress{
						{ContainerID: "ctr-2", NodeID: "node-2", PodIP: "10.244.2.3", TargetPort: 8080},
					},
					Version:   5,
					UpdatedAt: now,
				},
			}, nil
		},
	}

	var gotHBReq *apiv1.HeartbeatReq
	lis := startBufconnServer(t, false, func(srv *grpc.Server) {
		apiv1.RegisterControlPlaneServiceServer(srv, stub)
		apiv1.RegisterAgentControlServiceServer(srv, &serviceAwareAgentStub{
			onHeartbeat: func(req *apiv1.HeartbeatReq) (*apiv1.HeartbeatResp, error) {
				gotHBReq = req
				return &apiv1.HeartbeatResp{
					LeaseExpiresAt:   now.Add(10 * time.Second),
					ServicesRevision: 42,
					ClusterServices: []apiv1.ServiceEndpointsSnapshot{
						{
							Service: domain.ServiceRecord{
								ID:              "svc-web",
								Namespace:       "team-a",
								Name:            "web",
								ClusterIP:       "10.96.0.10",
								Ports:           []domain.ServicePort{{Name: "http", Protocol: "tcp", Port: 80, TargetPort: 8080}},
								Selector:        map[string]string{"app": "web"},
								SessionAffinity: domain.SessionAffinityClientIP,
								Version:         2,
							},
							ReadyAddresses: []domain.EndpointAddress{
								{ContainerID: "ctr-1", NodeID: "node-1", PodIP: "10.244.1.2", HostIP: "192.168.1.10", HostPort: 30080, TargetPort: 8080},
							},
							EndpointsVersion: 9,
						},
					},
				}, nil
			},
		})
	}, grpc.UnaryInterceptor(methodRecorder))
	conn := dialBufconn(t, lis, true)
	cp := apiv1.NewControlPlaneServiceClient(conn)
	ac := apiv1.NewAgentControlServiceClient(conn)

	// 1. 验证 6 个 Service/Endpoints RPC 完整往返。
	createResp, err := cp.CreateService(context.Background(), &apiv1.CreateServiceReq{
		IdempotencyKey:  "svc-k1",
		Namespace:       "team-a",
		Name:            "web",
		ClusterIP:       "10.96.0.10",
		Ports:           []domain.ServicePort{{Name: "http", Protocol: "tcp", Port: 80, TargetPort: 8080}},
		Selector:        map[string]string{"app": "web"},
		SessionAffinity: domain.SessionAffinityClientIP,
	})
	if err != nil {
		t.Fatalf("CreateService failed: %v", err)
	}
	if createResp.Replayed || createResp.Service.ID != "svc-web" || createResp.Service.ClusterIP != "10.96.0.10" ||
		len(createResp.Service.Ports) != 1 || createResp.Service.Ports[0].TargetPort != 8080 ||
		createResp.Service.SessionAffinity != domain.SessionAffinityClientIP {
		t.Fatalf("CreateService mismatch: %+v", createResp)
	}
	if resp, err := cp.GetService(context.Background(), &apiv1.GetServiceReq{Namespace: "team-a", ID: "svc-web"}); err != nil || resp.Service.Version != 2 || resp.Service.Namespace != "team-a" {
		t.Fatalf("GetService mismatch: resp=%+v err=%v", resp, err)
	}
	if resp, err := cp.ListServices(context.Background(), &apiv1.ListServicesReq{Namespace: "team-a"}); err != nil || len(resp.Services) != 1 || resp.Services[0].Name != "web" {
		t.Fatalf("ListServices mismatch: resp=%+v err=%v", resp, err)
	}
	if resp, err := cp.UpdateService(context.Background(), &apiv1.UpdateServiceReq{
		Namespace:       "team-a",
		ID:              "svc-web",
		Ports:           []domain.ServicePort{{Name: "http", Protocol: "tcp", Port: 80, TargetPort: 9090}},
		Selector:        map[string]string{"app": "web", "tier": "backend"},
		SessionAffinity: domain.SessionAffinityNone,
		ExpectedVersion: 2,
	}); err != nil || resp.Service.Version != 3 || resp.Service.Ports[0].TargetPort != 9090 {
		t.Fatalf("UpdateService mismatch: resp=%+v err=%v", resp, err)
	}
	if resp, err := cp.DeleteService(context.Background(), &apiv1.DeleteServiceReq{Namespace: "team-a", ID: "svc-web"}); err != nil || !resp.Service.Deleting || resp.Service.Version != 4 {
		t.Fatalf("DeleteService mismatch: resp=%+v err=%v", resp, err)
	}
	if resp, err := cp.GetEndpoints(context.Background(), &apiv1.GetEndpointsReq{Namespace: "team-a", ServiceID: "svc-web"}); err != nil ||
		resp.Endpoints.Version != 5 || len(resp.Endpoints.ReadyAddresses) != 1 || resp.Endpoints.ReadyAddresses[0].PodIP != "10.244.1.2" ||
		len(resp.Endpoints.NotReadyAddresses) != 1 {
		t.Fatalf("GetEndpoints mismatch: resp=%+v err=%v", resp, err)
	}

	// 2. 验证方法名常量、拦截器观测路径以及 Streams[0..2] 保持不变。
	wantMethods := []string{
		apiv1.ControlPlaneService_CreateService_FullMethodName,
		apiv1.ControlPlaneService_GetService_FullMethodName,
		apiv1.ControlPlaneService_ListServices_FullMethodName,
		apiv1.ControlPlaneService_UpdateService_FullMethodName,
		apiv1.ControlPlaneService_DeleteService_FullMethodName,
		apiv1.ControlPlaneService_GetEndpoints_FullMethodName,
	}
	wantProtoPaths := []string{
		"/provisioner.v1.ControlPlaneService/CreateService",
		"/provisioner.v1.ControlPlaneService/GetService",
		"/provisioner.v1.ControlPlaneService/ListServices",
		"/provisioner.v1.ControlPlaneService/UpdateService",
		"/provisioner.v1.ControlPlaneService/DeleteService",
		"/provisioner.v1.ControlPlaneService/GetEndpoints",
	}
	if !reflect.DeepEqual(wantMethods, wantProtoPaths) {
		t.Fatalf("method constants mismatch: got %v want %v", wantMethods, wantProtoPaths)
	}
	if !reflect.DeepEqual(seenMethods, wantProtoPaths) {
		t.Fatalf("interceptor observed methods %v, want %v", seenMethods, wantProtoPaths)
	}

	wantStreams := []string{"StreamContainerLogs", "StreamEvents", "ExecContainer"}
	if len(apiv1.ControlPlaneService_ServiceDesc.Streams) != len(wantStreams) {
		t.Fatalf("unexpected Streams count: %d", len(apiv1.ControlPlaneService_ServiceDesc.Streams))
	}
	for i, name := range wantStreams {
		if apiv1.ControlPlaneService_ServiceDesc.Streams[i].StreamName != name {
			t.Fatalf("Streams[%d] = %q, want %q", i, apiv1.ControlPlaneService_ServiceDesc.Streams[i].StreamName, name)
		}
	}

	// 3. 验证 HeartbeatReq.KnownServicesRevision / HeartbeatResp.ServicesRevision / ClusterServices 线协议往返。
	hbResp, err := ac.Heartbeat(context.Background(), &apiv1.HeartbeatReq{
		NodeID:                "node-1",
		KnownServicesRevision: 41,
	})
	if err != nil {
		t.Fatalf("Heartbeat failed: %v", err)
	}
	if gotHBReq == nil || gotHBReq.KnownServicesRevision != 41 {
		t.Fatalf("HeartbeatReq.KnownServicesRevision mismatch: %+v", gotHBReq)
	}
	if hbResp.ServicesRevision != 42 || len(hbResp.ClusterServices) != 1 ||
		hbResp.ClusterServices[0].Service.ClusterIP != "10.96.0.10" ||
		hbResp.ClusterServices[0].EndpointsVersion != 9 ||
		len(hbResp.ClusterServices[0].ReadyAddresses) != 1 ||
		hbResp.ClusterServices[0].ReadyAddresses[0].HostPort != 30080 {
		t.Fatalf("HeartbeatResp service snapshot mismatch: %+v", hbResp)
	}

	// 4. 验证 JSON 契约细节：ServiceResp.Replayed=false 显式输出，omitempty 字段零值省略。
	codec := encoding.GetCodec(apiv1.CodecName)
	rawSvcResp, err := codec.Marshal(&apiv1.ServiceResp{Service: domain.ServiceRecord{ID: "svc-1", Name: "web"}, Replayed: false})
	if err != nil {
		t.Fatalf("marshal ServiceResp failed: %v", err)
	}
	if !bytes.Contains(rawSvcResp, []byte(`"replayed":false`)) {
		t.Fatalf("expected explicit replayed:false in ServiceResp JSON, got %s", string(rawSvcResp))
	}
	rawHBReqZero, err := codec.Marshal(&apiv1.HeartbeatReq{NodeID: "node-1"})
	if err != nil {
		t.Fatalf("marshal zero HeartbeatReq failed: %v", err)
	}
	if bytes.Contains(rawHBReqZero, []byte(`"known_services_revision"`)) {
		t.Fatalf("expected known_services_revision omitempty when zero, got %s", string(rawHBReqZero))
	}
	rawHBRespZero, err := codec.Marshal(&apiv1.HeartbeatResp{LeaseExpiresAt: now})
	if err != nil {
		t.Fatalf("marshal zero HeartbeatResp failed: %v", err)
	}
	if bytes.Contains(rawHBRespZero, []byte(`"services_revision"`)) || bytes.Contains(rawHBRespZero, []byte(`"cluster_services"`)) {
		t.Fatalf("expected services_revision/cluster_services omitempty when empty, got %s", string(rawHBRespZero))
	}

	// 5. 验证 mTLS ACL：OU=agent 被拒绝（PermissionDenied），OU=cli 与 OU=master 放行。
	caPath, masterKP, cliKP, agentKP := generatePhase6RolePKI(t)
	srvOpt, err := tlsx.NewGRPCServerOption(tlsx.Config{
		CAFile:            caPath,
		CertFile:          masterKP.CertPath,
		KeyFile:           masterKP.KeyPath,
		RequireClientCert: true,
		AllowedClientOUs:  []string{tlsx.RoleMaster, tlsx.RoleCLI, tlsx.RoleAgent},
	})
	if err != nil {
		t.Fatalf("NewGRPCServerOption: %v", err)
	}
	unaryAuth, streamAuth := tlsx.NewAuthInterceptors([]tlsx.MethodAuthRule{
		{Prefix: "/provisioner.v1.ControlPlaneService/", AllowedOUs: []string{tlsx.RoleCLI, tlsx.RoleMaster}},
		{Prefix: "/", AllowedOUs: []string{tlsx.RoleMaster}},
	})
	tlsLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mTLS: %v", err)
	}
	tlsSrv := apiv1.NewServer(srvOpt, grpc.ChainUnaryInterceptor(unaryAuth), grpc.ChainStreamInterceptor(streamAuth))
	apiv1.RegisterControlPlaneServiceServer(tlsSrv, stub)
	go func() { _ = tlsSrv.Serve(tlsLis) }()
	t.Cleanup(func() {
		tlsSrv.Stop()
		_ = tlsLis.Close()
	})

	dialAsRole := func(kp tlsx.CertKeyPair) apiv1.ControlPlaneServiceClient {
		t.Helper()
		opt, err := tlsx.NewGRPCDialOption(tlsx.Config{
			CAFile:   caPath,
			CertFile: kp.CertPath,
			KeyFile:  kp.KeyPath,
		}, tlsLis.Addr().String())
		if err != nil {
			t.Fatalf("NewGRPCDialOption: %v", err)
		}
		cc, err := apiv1.Dial(context.Background(), tlsLis.Addr().String(), opt)
		if err != nil {
			t.Fatalf("dial mTLS: %v", err)
		}
		t.Cleanup(func() { _ = cc.Close() })
		return apiv1.NewControlPlaneServiceClient(cc)
	}

	agentCP := dialAsRole(agentKP)
	if _, err := agentCP.CreateService(context.Background(), &apiv1.CreateServiceReq{Name: "web"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected OU=agent CreateService PermissionDenied, got %v", err)
	}
	if _, err := agentCP.GetService(context.Background(), &apiv1.GetServiceReq{ID: "svc-1"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected OU=agent GetService PermissionDenied, got %v", err)
	}
	if _, err := agentCP.ListServices(context.Background(), &apiv1.ListServicesReq{}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected OU=agent ListServices PermissionDenied, got %v", err)
	}
	if _, err := agentCP.UpdateService(context.Background(), &apiv1.UpdateServiceReq{ID: "svc-1"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected OU=agent UpdateService PermissionDenied, got %v", err)
	}
	if _, err := agentCP.DeleteService(context.Background(), &apiv1.DeleteServiceReq{ID: "svc-1"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected OU=agent DeleteService PermissionDenied, got %v", err)
	}
	if _, err := agentCP.GetEndpoints(context.Background(), &apiv1.GetEndpointsReq{ServiceID: "svc-1"}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected OU=agent GetEndpoints PermissionDenied, got %v", err)
	}

	for role, roleCP := range map[string]apiv1.ControlPlaneServiceClient{
		"cli":    dialAsRole(cliKP),
		"master": dialAsRole(masterKP),
	} {
		if _, err := roleCP.CreateService(context.Background(), &apiv1.CreateServiceReq{Name: "web"}); err != nil {
			t.Fatalf("expected OU=%s CreateService allowed, got %v", role, err)
		}
		if _, err := roleCP.GetService(context.Background(), &apiv1.GetServiceReq{ID: "svc-1"}); err != nil {
			t.Fatalf("expected OU=%s GetService allowed, got %v", role, err)
		}
		if _, err := roleCP.ListServices(context.Background(), &apiv1.ListServicesReq{}); err != nil {
			t.Fatalf("expected OU=%s ListServices allowed, got %v", role, err)
		}
		if _, err := roleCP.UpdateService(context.Background(), &apiv1.UpdateServiceReq{ID: "svc-1"}); err != nil {
			t.Fatalf("expected OU=%s UpdateService allowed, got %v", role, err)
		}
		if _, err := roleCP.DeleteService(context.Background(), &apiv1.DeleteServiceReq{ID: "svc-1"}); err != nil {
			t.Fatalf("expected OU=%s DeleteService allowed, got %v", role, err)
		}
		if _, err := roleCP.GetEndpoints(context.Background(), &apiv1.GetEndpointsReq{ServiceID: "svc-1"}); err != nil {
			t.Fatalf("expected OU=%s GetEndpoints allowed, got %v", role, err)
		}
	}
}

type serviceAwareAgentStub struct {
	stubAgentControlServer
	onHeartbeat func(*apiv1.HeartbeatReq) (*apiv1.HeartbeatResp, error)
}

func (s *serviceAwareAgentStub) Heartbeat(_ context.Context, req *apiv1.HeartbeatReq) (*apiv1.HeartbeatResp, error) {
	return s.onHeartbeat(req)
}

// TestServiceLeaderPoolRetryMatrix 验证 Service/Endpoints 6 个 LeaderPool 辅助方法的重试与重定向安全矩阵：
//   - 未带幂等键的 CreateService 与 ExpectedVersion==0 的 UpdateService 遇 Unavailable 绝不重试；
//   - 带幂等键 CreateService、ExpectedVersion>0 UpdateService、GetService、ListServices、DeleteService、GetEndpoints
//     在 Unavailable 下故障转移并支持 LeaderHint 定向跳转；
//   - 全部 6 个方法在非 Leader 返回 FailedPrecondition+LeaderHint 时均可安全定向跳转。
func TestServiceLeaderPoolRetryMatrix(t *testing.T) {
	newPairPool := func(t *testing.T, node1Stub, node2Stub *stubControlPlaneServer) *apiv1.LeaderPool {
		t.Helper()
		lis1 := startBufconnServer(t, false, func(srv *grpc.Server) {
			apiv1.RegisterControlPlaneServiceServer(srv, node1Stub)
		})
		lis2 := startBufconnServer(t, false, func(srv *grpc.Server) {
			apiv1.RegisterControlPlaneServiceServer(srv, node2Stub)
		})
		listeners := map[string]*bufconn.Listener{"n1": lis1, "n2": lis2}
		pool, err := apiv1.NewLeaderPool([]string{"n1", "n2"}, nil, nil, func(ctx context.Context, addr string) (*grpc.ClientConn, error) {
			lis := listeners[addr]
			return apiv1.Dial(ctx, addr,
				grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
				grpc.WithTransportCredentials(insecure.NewCredentials()),
			)
		})
		if err != nil {
			t.Fatalf("NewLeaderPool failed: %v", err)
		}
		t.Cleanup(func() { _ = pool.Close() })
		return pool
	}

	makeStubs := func(n1Hits, n2Hits *atomic.Int32, redirect bool) (*stubControlPlaneServer, *stubControlPlaneServer) {
		n1Err := func(ctx context.Context) error {
			n1Hits.Add(1)
			if redirect {
				apiv1.AttachLeaderHint(ctx, "m2", "n2")
				return apiv1.NewNotLeaderError("m2", "n2")
			}
			return status.Error(codes.Unavailable, "n1 unavailable")
		}
		svcOK := func() (*apiv1.ServiceResp, error) {
			n2Hits.Add(1)
			return &apiv1.ServiceResp{Service: domain.ServiceRecord{ID: "svc-n2", Name: "web"}}, nil
		}
		s1 := &stubControlPlaneServer{
			createServiceFn: func(ctx context.Context, _ *apiv1.CreateServiceReq) (*apiv1.ServiceResp, error) {
				return nil, n1Err(ctx)
			},
			getServiceFn: func(ctx context.Context, _ *apiv1.GetServiceReq) (*apiv1.ServiceResp, error) {
				return nil, n1Err(ctx)
			},
			listServicesFn: func(ctx context.Context, _ *apiv1.ListServicesReq) (*apiv1.ListServicesResp, error) {
				return nil, n1Err(ctx)
			},
			updateServiceFn: func(ctx context.Context, _ *apiv1.UpdateServiceReq) (*apiv1.ServiceResp, error) {
				return nil, n1Err(ctx)
			},
			deleteServiceFn: func(ctx context.Context, _ *apiv1.DeleteServiceReq) (*apiv1.ServiceResp, error) {
				return nil, n1Err(ctx)
			},
			getEndpointsFn: func(ctx context.Context, _ *apiv1.GetEndpointsReq) (*apiv1.EndpointsResp, error) {
				return nil, n1Err(ctx)
			},
		}
		s2 := &stubControlPlaneServer{
			createServiceFn: func(context.Context, *apiv1.CreateServiceReq) (*apiv1.ServiceResp, error) { return svcOK() },
			getServiceFn:    func(context.Context, *apiv1.GetServiceReq) (*apiv1.ServiceResp, error) { return svcOK() },
			listServicesFn: func(context.Context, *apiv1.ListServicesReq) (*apiv1.ListServicesResp, error) {
				n2Hits.Add(1)
				return &apiv1.ListServicesResp{Services: []domain.ServiceRecord{{ID: "svc-n2"}}}, nil
			},
			updateServiceFn: func(context.Context, *apiv1.UpdateServiceReq) (*apiv1.ServiceResp, error) { return svcOK() },
			deleteServiceFn: func(context.Context, *apiv1.DeleteServiceReq) (*apiv1.ServiceResp, error) { return svcOK() },
			getEndpointsFn: func(context.Context, *apiv1.GetEndpointsReq) (*apiv1.EndpointsResp, error) {
				n2Hits.Add(1)
				return &apiv1.EndpointsResp{Endpoints: domain.EndpointsRecord{ServiceID: "svc-n2"}}, nil
			},
		}
		return s1, s2
	}

	nonRetryableCases := []struct {
		name string
		call func(*apiv1.LeaderPool) error
	}{
		{
			name: "CreateService_unkeyed",
			call: func(p *apiv1.LeaderPool) error {
				_, err := p.CreateService(context.Background(), &apiv1.CreateServiceReq{Name: "web"})
				return err
			},
		},
		{
			name: "CreateService_whitespace_key",
			call: func(p *apiv1.LeaderPool) error {
				_, err := p.CreateService(context.Background(), &apiv1.CreateServiceReq{IdempotencyKey: " \t ", Name: "web"})
				return err
			},
		},
		{
			name: "CreateService_nil_req",
			call: func(p *apiv1.LeaderPool) error {
				_, err := p.CreateService(context.Background(), nil)
				return err
			},
		},
		{
			name: "UpdateService_zero_expected_version",
			call: func(p *apiv1.LeaderPool) error {
				_, err := p.UpdateService(context.Background(), &apiv1.UpdateServiceReq{ID: "svc-1", ExpectedVersion: 0})
				return err
			},
		},
		{
			name: "UpdateService_nil_req",
			call: func(p *apiv1.LeaderPool) error {
				_, err := p.UpdateService(context.Background(), nil)
				return err
			},
		},
	}

	t.Run("non_retryable_on_unavailable", func(t *testing.T) {
		for _, tc := range nonRetryableCases {
			t.Run(tc.name, func(t *testing.T) {
				var n1Hits, n2Hits atomic.Int32
				s1, s2 := makeStubs(&n1Hits, &n2Hits, false)
				pool := newPairPool(t, s1, s2)
				err := tc.call(pool)
				if status.Code(err) != codes.Unavailable || n1Hits.Load() != 1 || n2Hits.Load() != 0 {
					t.Fatalf("%s must invoke n1 once and never retry n2: err=%v n1=%d n2=%d",
						tc.name, err, n1Hits.Load(), n2Hits.Load())
				}
			})
		}
	})

	retryCases := []struct {
		name string
		call func(*apiv1.LeaderPool) error
	}{
		{
			name: "CreateService_keyed",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.CreateService(context.Background(), &apiv1.CreateServiceReq{IdempotencyKey: "svc-k", Name: "web"})
				if err == nil && resp.Service.ID != "svc-n2" {
					return errors.New("unexpected service id")
				}
				return err
			},
		},
		{
			name: "GetService",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.GetService(context.Background(), &apiv1.GetServiceReq{ID: "svc-1"})
				if err == nil && resp.Service.ID != "svc-n2" {
					return errors.New("unexpected service id")
				}
				return err
			},
		},
		{
			name: "ListServices",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.ListServices(context.Background(), &apiv1.ListServicesReq{Namespace: "team-a"})
				if err == nil && (len(resp.Services) != 1 || resp.Services[0].ID != "svc-n2") {
					return errors.New("unexpected services list")
				}
				return err
			},
		},
		{
			name: "UpdateService_cas",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.UpdateService(context.Background(), &apiv1.UpdateServiceReq{ID: "svc-1", ExpectedVersion: 2})
				if err == nil && resp.Service.ID != "svc-n2" {
					return errors.New("unexpected service id")
				}
				return err
			},
		},
		{
			name: "DeleteService",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.DeleteService(context.Background(), &apiv1.DeleteServiceReq{ID: "svc-1"})
				if err == nil && resp.Service.ID != "svc-n2" {
					return errors.New("unexpected service id")
				}
				return err
			},
		},
		{
			name: "GetEndpoints",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.GetEndpoints(context.Background(), &apiv1.GetEndpointsReq{ServiceID: "svc-1"})
				if err == nil && resp.Endpoints.ServiceID != "svc-n2" {
					return errors.New("unexpected endpoints service id")
				}
				return err
			},
		},
	}

	redirectOnlyCases := []struct {
		name string
		call func(*apiv1.LeaderPool) error
	}{
		{
			name: "CreateService_unkeyed_redirect",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.CreateService(context.Background(), &apiv1.CreateServiceReq{Name: "web"})
				if err == nil && resp.Service.ID != "svc-n2" {
					return errors.New("unexpected service id")
				}
				return err
			},
		},
		{
			name: "UpdateService_unversioned_redirect",
			call: func(p *apiv1.LeaderPool) error {
				resp, err := p.UpdateService(context.Background(), &apiv1.UpdateServiceReq{ID: "svc-1"})
				if err == nil && resp.Service.ID != "svc-n2" {
					return errors.New("unexpected service id")
				}
				return err
			},
		},
	}

	for _, mode := range []struct {
		name     string
		redirect bool
	}{
		{name: "retry_on_unavailable", redirect: false},
		{name: "redirect_on_leader_hint", redirect: true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			cases := retryCases
			if mode.redirect {
				cases = append(append([]struct {
					name string
					call func(*apiv1.LeaderPool) error
				}{}, retryCases...), redirectOnlyCases...)
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					var n1Hits, n2Hits atomic.Int32
					s1, s2 := makeStubs(&n1Hits, &n2Hits, mode.redirect)
					pool := newPairPool(t, s1, s2)
					if err := tc.call(pool); err != nil {
						t.Fatalf("%s (%s) failed: %v", tc.name, mode.name, err)
					}
					if n1Hits.Load() != 1 || n2Hits.Load() != 1 || pool.PreferredLeader() != "n2" {
						t.Fatalf("%s (%s) unexpected stats: n1=%d n2=%d preferred=%q",
							tc.name, mode.name, n1Hits.Load(), n2Hits.Load(), pool.PreferredLeader())
					}
				})
			}
		})
	}
}

func TestPhase10WireContractsAndLeaderPoolReset(t *testing.T) {
	codec := encoding.GetCodec(apiv1.CodecName)

	// 1. HeartbeatReq.DiskPressure 三态（nil 省略、false 显式输出、true 显式输出）与 DiskPressureNoExecute JSON 往返。
	t.Run("heartbeat_disk_pressure_tristate_json", func(t *testing.T) {
		rawNil, err := codec.Marshal(&apiv1.HeartbeatReq{NodeID: "n1"})
		if err != nil {
			t.Fatalf("marshal nil DiskPressure: %v", err)
		}
		if bytes.Contains(rawNil, []byte(`"disk_pressure"`)) || bytes.Contains(rawNil, []byte(`"disk_pressure_no_execute"`)) {
			t.Fatalf("expected nil/false DiskPressure fields omitted, got %s", rawNil)
		}
		var decNil apiv1.HeartbeatReq
		if err := codec.Unmarshal(rawNil, &decNil); err != nil {
			t.Fatalf("unmarshal nil DiskPressure: %v", err)
		}
		if decNil.DiskPressure != nil || decNil.DiskPressureNoExecute {
			t.Fatalf("unexpected decoded nil DiskPressure: %+v", decNil)
		}

		dpFalse := false
		rawFalse, err := codec.Marshal(&apiv1.HeartbeatReq{NodeID: "n1", DiskPressure: &dpFalse})
		if err != nil {
			t.Fatalf("marshal false DiskPressure: %v", err)
		}
		if !bytes.Contains(rawFalse, []byte(`"disk_pressure":false`)) {
			t.Fatalf("expected explicit disk_pressure:false, got %s", rawFalse)
		}
		var decFalse apiv1.HeartbeatReq
		if err := codec.Unmarshal(rawFalse, &decFalse); err != nil {
			t.Fatalf("unmarshal false DiskPressure: %v", err)
		}
		if decFalse.DiskPressure == nil || *decFalse.DiskPressure {
			t.Fatalf("expected decoded DiskPressure=&false, got %+v", decFalse.DiskPressure)
		}

		dpTrue := true
		rawTrue, err := codec.Marshal(&apiv1.HeartbeatReq{NodeID: "n1", DiskPressure: &dpTrue, DiskPressureNoExecute: true})
		if err != nil {
			t.Fatalf("marshal true DiskPressure: %v", err)
		}
		if !bytes.Contains(rawTrue, []byte(`"disk_pressure":true`)) || !bytes.Contains(rawTrue, []byte(`"disk_pressure_no_execute":true`)) {
			t.Fatalf("expected explicit disk_pressure:true and disk_pressure_no_execute:true, got %s", rawTrue)
		}
		var decTrue apiv1.HeartbeatReq
		if err := codec.Unmarshal(rawTrue, &decTrue); err != nil {
			t.Fatalf("unmarshal true DiskPressure: %v", err)
		}
		if decTrue.DiskPressure == nil || !*decTrue.DiskPressure || !decTrue.DiskPressureNoExecute {
			t.Fatalf("unexpected decoded true DiskPressure: %+v", decTrue)
		}
	})

	// 2. InstallSnapshotReq.Peers JSON 往返与空值省略。
	t.Run("install_snapshot_peers_json", func(t *testing.T) {
		rawEmpty, err := codec.Marshal(&apiv1.InstallSnapshotReq{Term: 3, LeaderID: "m1"})
		if err != nil {
			t.Fatalf("marshal empty peers: %v", err)
		}
		if bytes.Contains(rawEmpty, []byte(`"peers"`)) {
			t.Fatalf("expected empty peers omitted, got %s", rawEmpty)
		}

		wantPeers := []apiv1.RaftPeerStatus{
			{ID: "m1", Address: "127.0.0.1:9001", MatchIndex: 10, NextIndex: 11, Healthy: true},
			{ID: "m2", Address: "127.0.0.1:9002", MatchIndex: 9, NextIndex: 10, Healthy: false},
		}
		raw, err := codec.Marshal(&apiv1.InstallSnapshotReq{
			Term:              3,
			LeaderID:          "m1",
			LastIncludedIndex: 10,
			LastIncludedTerm:  2,
			Done:              true,
			Peers:             wantPeers,
		})
		if err != nil {
			t.Fatalf("marshal peers: %v", err)
		}
		var got apiv1.InstallSnapshotReq
		if err := codec.Unmarshal(raw, &got); err != nil {
			t.Fatalf("unmarshal peers: %v", err)
		}
		if !reflect.DeepEqual(got.Peers, wantPeers) {
			t.Fatalf("InstallSnapshotReq.Peers mismatch: got %+v want %+v", got.Peers, wantPeers)
		}
	})

	// 3. AddClusterMember / RemoveClusterMember 线协议分派、Streams[0..2] 不变与 LeaderPool Unavailable 不重试。
	t.Run("cluster_member_rpc_dispatch_and_non_retry", func(t *testing.T) {
		var seenMethods []string
		var n1AddHits, n2AddHits, n1RmHits, n2RmHits atomic.Int32
		methodRecorder := func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
			seenMethods = append(seenMethods, info.FullMethod)
			return handler(ctx, req)
		}

		var gotAddReq *apiv1.AddClusterMemberReq
		var gotRmReq *apiv1.RemoveClusterMemberReq
		lis := startBufconnServer(t, false, func(srv *grpc.Server) {
			apiv1.RegisterControlPlaneServiceServer(srv, &stubControlPlaneServer{
				addClusterMemberFn: func(_ context.Context, req *apiv1.AddClusterMemberReq) (*apiv1.ClusterStatusResp, error) {
					gotAddReq = req
					return &apiv1.ClusterStatusResp{
						NodeID: "m1",
						Role:   "leader",
						Peers:  []apiv1.RaftPeerStatus{{ID: req.NodeID, Address: req.Address, Healthy: true}},
					}, nil
				},
				removeClusterMemberFn: func(_ context.Context, req *apiv1.RemoveClusterMemberReq) (*apiv1.ClusterStatusResp, error) {
					gotRmReq = req
					return &apiv1.ClusterStatusResp{NodeID: "m1", Role: "leader", Term: 7}, nil
				},
			})
		}, grpc.UnaryInterceptor(methodRecorder))
		conn := dialBufconn(t, lis, true)
		cp := apiv1.NewControlPlaneServiceClient(conn)

		addResp, err := cp.AddClusterMember(context.Background(), &apiv1.AddClusterMemberReq{NodeID: "m4", Address: "127.0.0.1:9004"})
		if err != nil {
			t.Fatalf("AddClusterMember failed: %v", err)
		}
		if gotAddReq == nil || gotAddReq.NodeID != "m4" || gotAddReq.Address != "127.0.0.1:9004" || len(addResp.Peers) != 1 || addResp.Peers[0].ID != "m4" {
			t.Fatalf("AddClusterMember roundtrip mismatch: req=%+v resp=%+v", gotAddReq, addResp)
		}
		rmResp, err := cp.RemoveClusterMember(context.Background(), &apiv1.RemoveClusterMemberReq{NodeID: "m4"})
		if err != nil {
			t.Fatalf("RemoveClusterMember failed: %v", err)
		}
		if gotRmReq == nil || gotRmReq.NodeID != "m4" || rmResp.Term != 7 {
			t.Fatalf("RemoveClusterMember roundtrip mismatch: req=%+v resp=%+v", gotRmReq, rmResp)
		}

		wantPaths := []string{
			"/provisioner.v1.ControlPlaneService/AddClusterMember",
			"/provisioner.v1.ControlPlaneService/RemoveClusterMember",
		}
		if !reflect.DeepEqual(seenMethods, wantPaths) {
			t.Fatalf("observed methods %v, want %v", seenMethods, wantPaths)
		}
		if apiv1.ControlPlaneService_AddClusterMember_FullMethodName != wantPaths[0] ||
			apiv1.ControlPlaneService_RemoveClusterMember_FullMethodName != wantPaths[1] {
			t.Fatalf("full method constants mismatch")
		}
		wantStreams := []string{"StreamContainerLogs", "StreamEvents", "ExecContainer"}
		if len(apiv1.ControlPlaneService_ServiceDesc.Streams) != len(wantStreams) {
			t.Fatalf("unexpected Streams count: %d", len(apiv1.ControlPlaneService_ServiceDesc.Streams))
		}
		for i, name := range wantStreams {
			if apiv1.ControlPlaneService_ServiceDesc.Streams[i].StreamName != name {
				t.Fatalf("Streams[%d] = %q, want %q", i, apiv1.ControlPlaneService_ServiceDesc.Streams[i].StreamName, name)
			}
		}

		// 验证 LeaderPool 在 Unavailable 下绝不重试 AddClusterMember / RemoveClusterMember。
		lis1 := startBufconnServer(t, false, func(srv *grpc.Server) {
			apiv1.RegisterControlPlaneServiceServer(srv, &stubControlPlaneServer{
				addClusterMemberFn: func(context.Context, *apiv1.AddClusterMemberReq) (*apiv1.ClusterStatusResp, error) {
					n1AddHits.Add(1)
					return nil, status.Error(codes.Unavailable, "n1 down")
				},
				removeClusterMemberFn: func(context.Context, *apiv1.RemoveClusterMemberReq) (*apiv1.ClusterStatusResp, error) {
					n1RmHits.Add(1)
					return nil, status.Error(codes.Unavailable, "n1 down")
				},
			})
		})
		lis2 := startBufconnServer(t, false, func(srv *grpc.Server) {
			apiv1.RegisterControlPlaneServiceServer(srv, &stubControlPlaneServer{
				addClusterMemberFn: func(context.Context, *apiv1.AddClusterMemberReq) (*apiv1.ClusterStatusResp, error) {
					n2AddHits.Add(1)
					return &apiv1.ClusterStatusResp{NodeID: "m2", Role: "leader"}, nil
				},
				removeClusterMemberFn: func(context.Context, *apiv1.RemoveClusterMemberReq) (*apiv1.ClusterStatusResp, error) {
					n2RmHits.Add(1)
					return &apiv1.ClusterStatusResp{NodeID: "m2", Role: "leader"}, nil
				},
			})
		})
		listeners := map[string]*bufconn.Listener{"n1": lis1, "n2": lis2}
		pool, err := apiv1.NewLeaderPool([]string{"n1", "n2"}, nil, nil, func(ctx context.Context, addr string) (*grpc.ClientConn, error) {
			l := listeners[addr]
			return apiv1.Dial(ctx, addr,
				grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return l.Dial() }),
				grpc.WithTransportCredentials(insecure.NewCredentials()),
			)
		})
		if err != nil {
			t.Fatalf("NewLeaderPool failed: %v", err)
		}
		t.Cleanup(func() { _ = pool.Close() })

		if _, err := pool.AddClusterMember(context.Background(), &apiv1.AddClusterMemberReq{NodeID: "m4", Address: "127.0.0.1:9004"}); status.Code(err) != codes.Unavailable || n1AddHits.Load() != 1 || n2AddHits.Load() != 0 {
			t.Fatalf("AddClusterMember must not retry on Unavailable: err=%v n1=%d n2=%d", err, n1AddHits.Load(), n2AddHits.Load())
		}
		if _, err := pool.RemoveClusterMember(context.Background(), &apiv1.RemoveClusterMemberReq{NodeID: "m4"}); status.Code(err) != codes.Unavailable || n1RmHits.Load() != 1 || n2RmHits.Load() != 0 {
			t.Fatalf("RemoveClusterMember must not retry on Unavailable: err=%v n1=%d n2=%d", err, n1RmHits.Load(), n2RmHits.Load())
		}
	})

	// 4. LeaderPool.ResetConns() 关闭已缓存连接但不置 closed，后续请求触发重新拨号。
	t.Run("leader_pool_reset_conns_redials", func(t *testing.T) {
		lis := startBufconnServer(t, false, func(srv *grpc.Server) {
			apiv1.RegisterControlPlaneServiceServer(srv, &stubControlPlaneServer{})
		})
		var dialCount atomic.Int32
		var firstConn *grpc.ClientConn
		pool, err := apiv1.NewLeaderPool([]string{"n1"}, nil, nil, func(ctx context.Context, addr string) (*grpc.ClientConn, error) {
			n := dialCount.Add(1)
			cc, dialErr := apiv1.Dial(ctx, addr,
				grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
				grpc.WithTransportCredentials(insecure.NewCredentials()),
			)
			if n == 1 {
				firstConn = cc
			}
			return cc, dialErr
		})
		if err != nil {
			t.Fatalf("NewLeaderPool failed: %v", err)
		}
		t.Cleanup(func() { _ = pool.Close() })

		callStatus := func() {
			t.Helper()
			if err := pool.CallControlPlane(context.Background(), true, func(ctx context.Context, c apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
				_, err := c.GetClusterStatus(ctx, &apiv1.ClusterStatusReq{}, opts...)
				return err
			}); err != nil {
				t.Fatalf("GetClusterStatus failed: %v", err)
			}
		}

		callStatus()
		callStatus()
		if dialCount.Load() != 1 {
			t.Fatalf("expected cached conn reused (dialCount=1), got %d", dialCount.Load())
		}

		if err := pool.ResetConns(); err != nil {
			t.Fatalf("ResetConns failed: %v", err)
		}
		if firstConn == nil {
			t.Fatal("expected first cached conn to be non-nil")
		}
		if firstConn.GetState().String() != "SHUTDOWN" {
			t.Fatalf("expected first cached conn to be SHUTDOWN after ResetConns, got %v", firstConn.GetState())
		}
		// 空缓存再次调用 ResetConns 应安全幂等。
		if err := pool.ResetConns(); err != nil {
			t.Fatalf("second ResetConns failed: %v", err)
		}

		// ResetConns 不得标记 pool 为 closed，后续调用应懒加载新建连接。
		callStatus()
		if dialCount.Load() != 2 {
			t.Fatalf("expected fresh re-dial after ResetConns (dialCount=2), got %d", dialCount.Load())
		}
	})
}

func TestPhase11WorkloadsContractAndLeaderPoolRetryMatrix(t *testing.T) {
	// 1. 验证 ControlPlaneService_ServiceDesc.Streams[0..2] 保持不变且新 RPC 路径完整注册。
	if len(apiv1.ControlPlaneService_ServiceDesc.Streams) != 3 {
		t.Fatalf("expected 3 streams preserved, got %d", len(apiv1.ControlPlaneService_ServiceDesc.Streams))
	}
	wantStreams := []struct {
		name          string
		clientStreams bool
		serverStreams bool
	}{
		{"StreamContainerLogs", false, true},
		{"StreamEvents", false, true},
		{"ExecContainer", true, true},
	}
	for i, ws := range wantStreams {
		got := apiv1.ControlPlaneService_ServiceDesc.Streams[i]
		if got.StreamName != ws.name || got.ClientStreams != ws.clientStreams || got.ServerStreams != ws.serverStreams {
			t.Fatalf("Streams[%d] mismatch: got=%+v want=%+v", i, got, ws)
		}
	}
	wantMethods := map[string]bool{
		"CreateHPA": false, "GetHPA": false, "ListHPAs": false, "UpdateHPA": false, "DeleteHPA": false,
		"CreateDaemonSet": false, "GetDaemonSet": false, "ListDaemonSets": false, "UpdateDaemonSet": false, "DeleteDaemonSet": false,
		"CreateJob": false, "GetJob": false, "ListJobs": false, "DeleteJob": false,
		"CreateCronJob": false, "GetCronJob": false, "ListCronJobs": false, "UpdateCronJob": false, "SuspendCronJob": false, "TriggerCronJob": false, "DeleteCronJob": false,
		"CreateStatefulSet": false, "GetStatefulSet": false, "ListStatefulSets": false, "UpdateStatefulSet": false, "ScaleStatefulSet": false, "ForceDeleteStatefulSetPod": false, "DeleteStatefulSet": false,
	}
	for _, m := range apiv1.ControlPlaneService_ServiceDesc.Methods {
		if _, ok := wantMethods[m.MethodName]; ok {
			wantMethods[m.MethodName] = true
		}
	}
	for name, found := range wantMethods {
		if !found {
			t.Fatalf("missing RPC method %q in ControlPlaneService_ServiceDesc", name)
		}
	}

	// 2. 验证 ContainerAssignment.Hostname 与 EndpointAddress.Hostname 编解码不丢失。
	assign := apiv1.ContainerAssignment{ContainerID: "c-sts-0", Epoch: 2, Hostname: "pg-0", Namespace: "team-a"}
	rawAssign, err := encoding.GetCodec("json").Marshal(assign)
	if err != nil {
		t.Fatalf("marshal assignment: %v", err)
	}
	var decAssign apiv1.ContainerAssignment
	if err := encoding.GetCodec("json").Unmarshal(rawAssign, &decAssign); err != nil {
		t.Fatalf("unmarshal assignment: %v", err)
	}
	if decAssign.Hostname != "pg-0" {
		t.Fatalf("expected Hostname pg-0, got %+v", decAssign)
	}
	// 验证 EndpointAddress.Hostname 及指针零值/nil 语义往返保真。
	ep := domain.EndpointAddress{ContainerID: "c-sts-0", NodeID: "n1", PodIP: "10.0.0.3", Hostname: "pg-0"}
	rawEP, err := encoding.GetCodec("json").Marshal(ep)
	if err != nil {
		t.Fatalf("marshal endpoint: %v", err)
	}
	var decEP domain.EndpointAddress
	if err := encoding.GetCodec("json").Unmarshal(rawEP, &decEP); err != nil || decEP.Hostname != "pg-0" {
		t.Fatalf("endpoint hostname roundtrip failed: dec=%+v err=%v", decEP, err)
	}
	zeroInt := int32(0)
	falseBool := false
	rawJobNil, _ := encoding.GetCodec("json").Marshal(apiv1.CreateJobReq{Name: "j1"})
	rawJobZero, _ := encoding.GetCodec("json").Marshal(apiv1.CreateJobReq{Name: "j1", BackoffLimit: &zeroInt})
	var decJobNil, decJobZero apiv1.CreateJobReq
	_ = encoding.GetCodec("json").Unmarshal(rawJobNil, &decJobNil)
	_ = encoding.GetCodec("json").Unmarshal(rawJobZero, &decJobZero)
	if decJobNil.BackoffLimit != nil || decJobZero.BackoffLimit == nil || *decJobZero.BackoffLimit != 0 {
		t.Fatalf("CreateJobReq.BackoffLimit nil/0 mismatch: nil=%v zero=%v", decJobNil.BackoffLimit, decJobZero.BackoffLimit)
	}
	rawCJNil, _ := encoding.GetCodec("json").Marshal(apiv1.UpdateCronJobReq{ID: "cj"})
	rawCJFalse, _ := encoding.GetCodec("json").Marshal(apiv1.UpdateCronJobReq{ID: "cj", Suspend: &falseBool})
	var decCJNil, decCJFalse apiv1.UpdateCronJobReq
	_ = encoding.GetCodec("json").Unmarshal(rawCJNil, &decCJNil)
	_ = encoding.GetCodec("json").Unmarshal(rawCJFalse, &decCJFalse)
	if decCJNil.Suspend != nil || decCJFalse.Suspend == nil || *decCJFalse.Suspend != false {
		t.Fatalf("UpdateCronJobReq.Suspend nil/false mismatch: nil=%v false=%v", decCJNil.Suspend, decCJFalse.Suspend)
	}
	rawSTSNil, _ := encoding.GetCodec("json").Marshal(apiv1.UpdateStatefulSetReq{ID: "sts"})
	rawSTSZero, _ := encoding.GetCodec("json").Marshal(apiv1.UpdateStatefulSetReq{ID: "sts", Replicas: &zeroInt})
	var decSTSNil, decSTSZero apiv1.UpdateStatefulSetReq
	_ = encoding.GetCodec("json").Unmarshal(rawSTSNil, &decSTSNil)
	_ = encoding.GetCodec("json").Unmarshal(rawSTSZero, &decSTSZero)
	if decSTSNil.Replicas != nil || decSTSZero.Replicas == nil || *decSTSZero.Replicas != 0 {
		t.Fatalf("UpdateStatefulSetReq.Replicas nil/0 mismatch: nil=%v zero=%v", decSTSNil.Replicas, decSTSZero.Replicas)
	}

	// 3. 验证 LeaderPool 故障转移重试矩阵：
	//    - 无 IdempotencyKey 的 Create*/TriggerCronJob 与 ExpectedVersion==0 的 Update* 遇 Unavailable 禁止重试；
	//    - 带 IdempotencyKey / ExpectedVersion>0、Get*/List*/Suspend/Scale/Delete 允许切换重试；
	//    - ForceDeleteStatefulSetPod 遇 Unavailable 严禁重试。
	var n1Hits, n2Hits atomic.Int32
	unavail := func() error {
		n1Hits.Add(1)
		return status.Error(codes.Unavailable, "leader down")
	}
	makeOk := func(srv *stubControlPlaneServer) {
		srv.createHPAFn = func(context.Context, *apiv1.CreateHPAReq) (*apiv1.HPAResp, error) {
			n2Hits.Add(1)
			return &apiv1.HPAResp{HPA: domain.HPARecord{ID: "hpa-ok"}}, nil
		}
		srv.updateHPAFn = func(context.Context, *apiv1.UpdateHPAReq) (*apiv1.HPAResp, error) {
			n2Hits.Add(1)
			return &apiv1.HPAResp{HPA: domain.HPARecord{ID: "hpa-ok"}}, nil
		}
		srv.triggerCronJobFn = func(context.Context, *apiv1.TriggerCronJobReq) (*apiv1.JobResp, error) {
			n2Hits.Add(1)
			return &apiv1.JobResp{Job: domain.JobRecord{ID: "job-ok"}}, nil
		}
		srv.suspendCronJobFn = func(context.Context, *apiv1.SuspendCronJobReq) (*apiv1.CronJobResp, error) {
			n2Hits.Add(1)
			return &apiv1.CronJobResp{CronJob: domain.CronJobRecord{ID: "cj-ok", Suspend: true}}, nil
		}
		srv.scaleStatefulSetFn = func(context.Context, *apiv1.ScaleStatefulSetReq) (*apiv1.StatefulSetResp, error) {
			n2Hits.Add(1)
			return &apiv1.StatefulSetResp{StatefulSet: domain.StatefulSetRecord{ID: "sts-ok", Replicas: 0}}, nil
		}
		srv.forceDeleteStatefulSetPodFn = func(context.Context, *apiv1.ForceDeleteStatefulSetPodReq) (*apiv1.ContainerResp, error) {
			n2Hits.Add(1)
			return &apiv1.ContainerResp{Container: domain.ContainerRecord{ID: "c-0"}}, nil
		}
		srv.deleteDaemonSetFn = func(context.Context, *apiv1.DeleteDaemonSetReq) (*apiv1.DaemonSetResp, error) {
			n2Hits.Add(1)
			return &apiv1.DaemonSetResp{DaemonSet: domain.DaemonSetRecord{ID: "ds-ok", Deleting: true}}, nil
		}
		srv.createDaemonSetFn = func(context.Context, *apiv1.CreateDaemonSetReq) (*apiv1.DaemonSetResp, error) {
			n2Hits.Add(1)
			return &apiv1.DaemonSetResp{DaemonSet: domain.DaemonSetRecord{ID: "ds-ok"}}, nil
		}
		srv.updateDaemonSetFn = func(context.Context, *apiv1.UpdateDaemonSetReq) (*apiv1.DaemonSetResp, error) {
			n2Hits.Add(1)
			return &apiv1.DaemonSetResp{DaemonSet: domain.DaemonSetRecord{ID: "ds-ok"}}, nil
		}
		srv.createJobFn = func(context.Context, *apiv1.CreateJobReq) (*apiv1.JobResp, error) {
			n2Hits.Add(1)
			return &apiv1.JobResp{Job: domain.JobRecord{ID: "j-ok"}}, nil
		}
		srv.deleteJobFn = func(context.Context, *apiv1.DeleteJobReq) (*apiv1.JobResp, error) {
			n2Hits.Add(1)
			return &apiv1.JobResp{Job: domain.JobRecord{ID: "j-ok", Deleting: true}}, nil
		}
		srv.createCronJobFn = func(context.Context, *apiv1.CreateCronJobReq) (*apiv1.CronJobResp, error) {
			n2Hits.Add(1)
			return &apiv1.CronJobResp{CronJob: domain.CronJobRecord{ID: "cj-ok"}}, nil
		}
		srv.updateCronJobFn = func(context.Context, *apiv1.UpdateCronJobReq) (*apiv1.CronJobResp, error) {
			n2Hits.Add(1)
			return &apiv1.CronJobResp{CronJob: domain.CronJobRecord{ID: "cj-ok"}}, nil
		}
		srv.deleteCronJobFn = func(context.Context, *apiv1.DeleteCronJobReq) (*apiv1.CronJobResp, error) {
			n2Hits.Add(1)
			return &apiv1.CronJobResp{CronJob: domain.CronJobRecord{ID: "cj-ok", Deleting: true}}, nil
		}
		srv.createStatefulSetFn = func(context.Context, *apiv1.CreateStatefulSetReq) (*apiv1.StatefulSetResp, error) {
			n2Hits.Add(1)
			return &apiv1.StatefulSetResp{StatefulSet: domain.StatefulSetRecord{ID: "sts-ok"}}, nil
		}
		srv.updateStatefulSetFn = func(context.Context, *apiv1.UpdateStatefulSetReq) (*apiv1.StatefulSetResp, error) {
			n2Hits.Add(1)
			return &apiv1.StatefulSetResp{StatefulSet: domain.StatefulSetRecord{ID: "sts-ok"}}, nil
		}
		srv.deleteStatefulSetFn = func(context.Context, *apiv1.DeleteStatefulSetReq) (*apiv1.StatefulSetResp, error) {
			n2Hits.Add(1)
			return &apiv1.StatefulSetResp{StatefulSet: domain.StatefulSetRecord{ID: "sts-ok", Deleting: true}}, nil
		}
	}
	lis1 := startBufconnServer(t, false, func(srv *grpc.Server) {
		apiv1.RegisterControlPlaneServiceServer(srv, &stubControlPlaneServer{
			createHPAFn:       func(context.Context, *apiv1.CreateHPAReq) (*apiv1.HPAResp, error) { return nil, unavail() },
			updateHPAFn:       func(context.Context, *apiv1.UpdateHPAReq) (*apiv1.HPAResp, error) { return nil, unavail() },
			createDaemonSetFn: func(context.Context, *apiv1.CreateDaemonSetReq) (*apiv1.DaemonSetResp, error) { return nil, unavail() },
			updateDaemonSetFn: func(context.Context, *apiv1.UpdateDaemonSetReq) (*apiv1.DaemonSetResp, error) { return nil, unavail() },
			createJobFn:       func(context.Context, *apiv1.CreateJobReq) (*apiv1.JobResp, error) { return nil, unavail() },
			deleteJobFn:       func(context.Context, *apiv1.DeleteJobReq) (*apiv1.JobResp, error) { return nil, unavail() },
			createCronJobFn:   func(context.Context, *apiv1.CreateCronJobReq) (*apiv1.CronJobResp, error) { return nil, unavail() },
			updateCronJobFn:   func(context.Context, *apiv1.UpdateCronJobReq) (*apiv1.CronJobResp, error) { return nil, unavail() },
			deleteCronJobFn:   func(context.Context, *apiv1.DeleteCronJobReq) (*apiv1.CronJobResp, error) { return nil, unavail() },
			createStatefulSetFn: func(context.Context, *apiv1.CreateStatefulSetReq) (*apiv1.StatefulSetResp, error) {
				return nil, unavail()
			},
			updateStatefulSetFn: func(context.Context, *apiv1.UpdateStatefulSetReq) (*apiv1.StatefulSetResp, error) {
				return nil, unavail()
			},
			deleteStatefulSetFn: func(context.Context, *apiv1.DeleteStatefulSetReq) (*apiv1.StatefulSetResp, error) {
				return nil, unavail()
			},
			triggerCronJobFn: func(context.Context, *apiv1.TriggerCronJobReq) (*apiv1.JobResp, error) { return nil, unavail() },
			suspendCronJobFn: func(context.Context, *apiv1.SuspendCronJobReq) (*apiv1.CronJobResp, error) { return nil, unavail() },
			scaleStatefulSetFn: func(context.Context, *apiv1.ScaleStatefulSetReq) (*apiv1.StatefulSetResp, error) {
				return nil, unavail()
			},
			forceDeleteStatefulSetPodFn: func(context.Context, *apiv1.ForceDeleteStatefulSetPodReq) (*apiv1.ContainerResp, error) {
				return nil, unavail()
			},
			deleteDaemonSetFn: func(context.Context, *apiv1.DeleteDaemonSetReq) (*apiv1.DaemonSetResp, error) { return nil, unavail() },
		})
	})
	lis2 := startBufconnServer(t, false, func(srv *grpc.Server) {
		s2 := &stubControlPlaneServer{}
		makeOk(s2)
		apiv1.RegisterControlPlaneServiceServer(srv, s2)
	})
	listeners := map[string]*bufconn.Listener{"n1": lis1, "n2": lis2}
	pool, err := apiv1.NewLeaderPool([]string{"n1", "n2"}, nil, nil, func(ctx context.Context, addr string) (*grpc.ClientConn, error) {
		l := listeners[addr]
		return apiv1.Dial(ctx, addr,
			grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return l.Dial() }),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
	})
	if err != nil {
		t.Fatalf("NewLeaderPool: %v", err)
	}
	t.Cleanup(func() { _ = pool.Close() })

	reset := func() { n1Hits.Store(0); n2Hits.Store(0) }

	// 不允许重试的调用。
	reset()
	if _, err := pool.CreateHPA(context.Background(), &apiv1.CreateHPAReq{Name: "h"}); status.Code(err) != codes.Unavailable || n1Hits.Load() != 1 || n2Hits.Load() != 0 {
		t.Fatalf("CreateHPA without key must not retry: err=%v n1=%d n2=%d", err, n1Hits.Load(), n2Hits.Load())
	}
	reset()
	if _, err := pool.UpdateHPA(context.Background(), &apiv1.UpdateHPAReq{ID: "h"}); status.Code(err) != codes.Unavailable || n1Hits.Load() != 1 || n2Hits.Load() != 0 {
		t.Fatalf("UpdateHPA without CAS must not retry: err=%v n1=%d n2=%d", err, n1Hits.Load(), n2Hits.Load())
	}
	reset()
	if _, err := pool.TriggerCronJob(context.Background(), &apiv1.TriggerCronJobReq{ID: "cj"}); status.Code(err) != codes.Unavailable || n1Hits.Load() != 1 || n2Hits.Load() != 0 {
		t.Fatalf("TriggerCronJob without key must not retry: err=%v n1=%d n2=%d", err, n1Hits.Load(), n2Hits.Load())
	}
	reset()
	if _, err := pool.ForceDeleteStatefulSetPod(context.Background(), &apiv1.ForceDeleteStatefulSetPodReq{ID: "sts", Ordinal: 0}); status.Code(err) != codes.Unavailable || n1Hits.Load() != 1 || n2Hits.Load() != 0 {
		t.Fatalf("ForceDeleteStatefulSetPod must not retry: err=%v n1=%d n2=%d", err, n1Hits.Load(), n2Hits.Load())
	}

	// 允许故障转移重试的调用。
	reset()
	if _, err := pool.CreateHPA(context.Background(), &apiv1.CreateHPAReq{IdempotencyKey: "k1", Name: "h"}); err != nil || n2Hits.Load() != 1 {
		t.Fatalf("CreateHPA with key must retry: err=%v n2=%d", err, n2Hits.Load())
	}
	// Reset pool preference by using a fresh pool starting at n1 for each retry case.
	newPool := func() *apiv1.LeaderPool {
		p, err := apiv1.NewLeaderPool([]string{"n1", "n2"}, nil, nil, func(ctx context.Context, addr string) (*grpc.ClientConn, error) {
			l := listeners[addr]
			return apiv1.Dial(ctx, addr,
				grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return l.Dial() }),
				grpc.WithTransportCredentials(insecure.NewCredentials()),
			)
		})
		if err != nil {
			t.Fatalf("newPool: %v", err)
		}
		t.Cleanup(func() { _ = p.Close() })
		return p
	}
	reset()
	if _, err := newPool().UpdateHPA(context.Background(), &apiv1.UpdateHPAReq{ID: "h", ExpectedVersion: 2}); err != nil || n2Hits.Load() != 1 {
		t.Fatalf("UpdateHPA with CAS must retry: err=%v n2=%d", err, n2Hits.Load())
	}
	reset()
	if _, err := newPool().TriggerCronJob(context.Background(), &apiv1.TriggerCronJobReq{IdempotencyKey: "tk1", ID: "cj"}); err != nil || n2Hits.Load() != 1 {
		t.Fatalf("TriggerCronJob with key must retry: err=%v n2=%d", err, n2Hits.Load())
	}
	reset()
	if _, err := newPool().SuspendCronJob(context.Background(), &apiv1.SuspendCronJobReq{ID: "cj", Suspend: true}); err != nil || n2Hits.Load() != 1 {
		t.Fatalf("SuspendCronJob must retry: err=%v n2=%d", err, n2Hits.Load())
	}
	reset()
	if _, err := newPool().ScaleStatefulSet(context.Background(), &apiv1.ScaleStatefulSetReq{ID: "sts", Replicas: 0}); err != nil || n2Hits.Load() != 1 {
		t.Fatalf("ScaleStatefulSet must retry: err=%v n2=%d", err, n2Hits.Load())
	}
	reset()
	if _, err := newPool().DeleteDaemonSet(context.Background(), &apiv1.DeleteDaemonSetReq{ID: "ds"}); err != nil || n2Hits.Load() != 1 {
		t.Fatalf("DeleteDaemonSet must retry: err=%v n2=%d", err, n2Hits.Load())
	}
	reset()
	if _, err := newPool().CreateDaemonSet(context.Background(), &apiv1.CreateDaemonSetReq{Name: "ds"}); status.Code(err) != codes.Unavailable || n1Hits.Load() != 1 || n2Hits.Load() != 0 {
		t.Fatalf("CreateDaemonSet without key must not retry: err=%v n1=%d n2=%d", err, n1Hits.Load(), n2Hits.Load())
	}
	reset()
	if _, err := newPool().CreateDaemonSet(context.Background(), &apiv1.CreateDaemonSetReq{IdempotencyKey: "dk", Name: "ds"}); err != nil || n2Hits.Load() != 1 {
		t.Fatalf("CreateDaemonSet with key must retry: err=%v n2=%d", err, n2Hits.Load())
	}
	reset()
	if _, err := newPool().UpdateDaemonSet(context.Background(), &apiv1.UpdateDaemonSetReq{ID: "ds"}); status.Code(err) != codes.Unavailable || n1Hits.Load() != 1 || n2Hits.Load() != 0 {
		t.Fatalf("UpdateDaemonSet without CAS must not retry: err=%v n1=%d n2=%d", err, n1Hits.Load(), n2Hits.Load())
	}
	reset()
	if _, err := newPool().UpdateDaemonSet(context.Background(), &apiv1.UpdateDaemonSetReq{ID: "ds", ExpectedVersion: 1}); err != nil || n2Hits.Load() != 1 {
		t.Fatalf("UpdateDaemonSet with CAS must retry: err=%v n2=%d", err, n2Hits.Load())
	}
	reset()
	if _, err := newPool().CreateJob(context.Background(), &apiv1.CreateJobReq{Name: "j"}); status.Code(err) != codes.Unavailable || n1Hits.Load() != 1 || n2Hits.Load() != 0 {
		t.Fatalf("CreateJob without key must not retry: err=%v n1=%d n2=%d", err, n1Hits.Load(), n2Hits.Load())
	}
	reset()
	if _, err := newPool().CreateJob(context.Background(), &apiv1.CreateJobReq{IdempotencyKey: "jk", Name: "j"}); err != nil || n2Hits.Load() != 1 {
		t.Fatalf("CreateJob with key must retry: err=%v n2=%d", err, n2Hits.Load())
	}
	reset()
	if _, err := newPool().DeleteJob(context.Background(), &apiv1.DeleteJobReq{ID: "j"}); err != nil || n2Hits.Load() != 1 {
		t.Fatalf("DeleteJob must retry: err=%v n2=%d", err, n2Hits.Load())
	}
	reset()
	if _, err := newPool().CreateCronJob(context.Background(), &apiv1.CreateCronJobReq{Name: "cj"}); status.Code(err) != codes.Unavailable || n1Hits.Load() != 1 || n2Hits.Load() != 0 {
		t.Fatalf("CreateCronJob without key must not retry: err=%v n1=%d n2=%d", err, n1Hits.Load(), n2Hits.Load())
	}
	reset()
	if _, err := newPool().CreateCronJob(context.Background(), &apiv1.CreateCronJobReq{IdempotencyKey: "ck", Name: "cj"}); err != nil || n2Hits.Load() != 1 {
		t.Fatalf("CreateCronJob with key must retry: err=%v n2=%d", err, n2Hits.Load())
	}
	reset()
	if _, err := newPool().UpdateCronJob(context.Background(), &apiv1.UpdateCronJobReq{ID: "cj"}); status.Code(err) != codes.Unavailable || n1Hits.Load() != 1 || n2Hits.Load() != 0 {
		t.Fatalf("UpdateCronJob without CAS must not retry: err=%v n1=%d n2=%d", err, n1Hits.Load(), n2Hits.Load())
	}
	reset()
	if _, err := newPool().UpdateCronJob(context.Background(), &apiv1.UpdateCronJobReq{ID: "cj", ExpectedVersion: 1}); err != nil || n2Hits.Load() != 1 {
		t.Fatalf("UpdateCronJob with CAS must retry: err=%v n2=%d", err, n2Hits.Load())
	}
	reset()
	if _, err := newPool().DeleteCronJob(context.Background(), &apiv1.DeleteCronJobReq{ID: "cj"}); err != nil || n2Hits.Load() != 1 {
		t.Fatalf("DeleteCronJob must retry: err=%v n2=%d", err, n2Hits.Load())
	}
	reset()
	if _, err := newPool().CreateStatefulSet(context.Background(), &apiv1.CreateStatefulSetReq{Name: "sts"}); status.Code(err) != codes.Unavailable || n1Hits.Load() != 1 || n2Hits.Load() != 0 {
		t.Fatalf("CreateStatefulSet without key must not retry: err=%v n1=%d n2=%d", err, n1Hits.Load(), n2Hits.Load())
	}
	reset()
	if _, err := newPool().CreateStatefulSet(context.Background(), &apiv1.CreateStatefulSetReq{IdempotencyKey: "sk", Name: "sts"}); err != nil || n2Hits.Load() != 1 {
		t.Fatalf("CreateStatefulSet with key must retry: err=%v n2=%d", err, n2Hits.Load())
	}
	reset()
	if _, err := newPool().UpdateStatefulSet(context.Background(), &apiv1.UpdateStatefulSetReq{ID: "sts"}); status.Code(err) != codes.Unavailable || n1Hits.Load() != 1 || n2Hits.Load() != 0 {
		t.Fatalf("UpdateStatefulSet without CAS must not retry: err=%v n1=%d n2=%d", err, n1Hits.Load(), n2Hits.Load())
	}
	reset()
	if _, err := newPool().UpdateStatefulSet(context.Background(), &apiv1.UpdateStatefulSetReq{ID: "sts", ExpectedVersion: 1}); err != nil || n2Hits.Load() != 1 {
		t.Fatalf("UpdateStatefulSet with CAS must retry: err=%v n2=%d", err, n2Hits.Load())
	}
	reset()
	if _, err := newPool().DeleteStatefulSet(context.Background(), &apiv1.DeleteStatefulSetReq{ID: "sts"}); err != nil || n2Hits.Load() != 1 {
		t.Fatalf("DeleteStatefulSet must retry: err=%v n2=%d", err, n2Hits.Load())
	}
}
