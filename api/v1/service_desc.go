package apiv1

import (
	"context"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"google.golang.org/grpc"
)

// 服务全限定名称与方法路径常量，必须与 api/proto/v1/provisioner.proto 中的声明保持 100% 一致。
const (
	ControlPlaneService_CreateContainer_FullMethodName           = "/provisioner.v1.ControlPlaneService/CreateContainer"
	ControlPlaneService_GetContainer_FullMethodName              = "/provisioner.v1.ControlPlaneService/GetContainer"
	ControlPlaneService_ListContainers_FullMethodName            = "/provisioner.v1.ControlPlaneService/ListContainers"
	ControlPlaneService_StopContainer_FullMethodName             = "/provisioner.v1.ControlPlaneService/StopContainer"
	ControlPlaneService_StartContainer_FullMethodName            = "/provisioner.v1.ControlPlaneService/StartContainer"
	ControlPlaneService_DeleteContainer_FullMethodName           = "/provisioner.v1.ControlPlaneService/DeleteContainer"
	ControlPlaneService_StreamContainerLogs_FullMethodName       = "/provisioner.v1.ControlPlaneService/StreamContainerLogs"
	ControlPlaneService_ListNodes_FullMethodName                 = "/provisioner.v1.ControlPlaneService/ListNodes"
	ControlPlaneService_DrainNode_FullMethodName                 = "/provisioner.v1.ControlPlaneService/DrainNode"
	ControlPlaneService_UncordonNode_FullMethodName              = "/provisioner.v1.ControlPlaneService/UncordonNode"
	ControlPlaneService_ListEvents_FullMethodName                = "/provisioner.v1.ControlPlaneService/ListEvents"
	ControlPlaneService_StreamEvents_FullMethodName              = "/provisioner.v1.ControlPlaneService/StreamEvents"
	ControlPlaneService_GetContainerStats_FullMethodName         = "/provisioner.v1.ControlPlaneService/GetContainerStats"
	ControlPlaneService_ExecContainer_FullMethodName             = "/provisioner.v1.ControlPlaneService/ExecContainer"
	ControlPlaneService_GetClusterStatus_FullMethodName          = "/provisioner.v1.ControlPlaneService/GetClusterStatus"
	ControlPlaneService_SetNodeTaints_FullMethodName             = "/provisioner.v1.ControlPlaneService/SetNodeTaints"
	ControlPlaneService_CreateDeployment_FullMethodName          = "/provisioner.v1.ControlPlaneService/CreateDeployment"
	ControlPlaneService_GetDeployment_FullMethodName             = "/provisioner.v1.ControlPlaneService/GetDeployment"
	ControlPlaneService_ListDeployments_FullMethodName           = "/provisioner.v1.ControlPlaneService/ListDeployments"
	ControlPlaneService_UpdateDeployment_FullMethodName          = "/provisioner.v1.ControlPlaneService/UpdateDeployment"
	ControlPlaneService_ScaleDeployment_FullMethodName           = "/provisioner.v1.ControlPlaneService/ScaleDeployment"
	ControlPlaneService_RollbackDeployment_FullMethodName        = "/provisioner.v1.ControlPlaneService/RollbackDeployment"
	ControlPlaneService_PauseDeployment_FullMethodName           = "/provisioner.v1.ControlPlaneService/PauseDeployment"
	ControlPlaneService_ResumeDeployment_FullMethodName          = "/provisioner.v1.ControlPlaneService/ResumeDeployment"
	ControlPlaneService_DeleteDeployment_FullMethodName          = "/provisioner.v1.ControlPlaneService/DeleteDeployment"
	ControlPlaneService_CreateNamespace_FullMethodName           = "/provisioner.v1.ControlPlaneService/CreateNamespace"
	ControlPlaneService_GetNamespace_FullMethodName              = "/provisioner.v1.ControlPlaneService/GetNamespace"
	ControlPlaneService_ListNamespaces_FullMethodName            = "/provisioner.v1.ControlPlaneService/ListNamespaces"
	ControlPlaneService_UpdateNamespaceQuota_FullMethodName      = "/provisioner.v1.ControlPlaneService/UpdateNamespaceQuota"
	ControlPlaneService_DeleteNamespace_FullMethodName           = "/provisioner.v1.ControlPlaneService/DeleteNamespace"
	ControlPlaneService_ApplyRole_FullMethodName                 = "/provisioner.v1.ControlPlaneService/ApplyRole"
	ControlPlaneService_GetRole_FullMethodName                   = "/provisioner.v1.ControlPlaneService/GetRole"
	ControlPlaneService_ListRoles_FullMethodName                 = "/provisioner.v1.ControlPlaneService/ListRoles"
	ControlPlaneService_DeleteRole_FullMethodName                = "/provisioner.v1.ControlPlaneService/DeleteRole"
	ControlPlaneService_ApplyRoleBinding_FullMethodName          = "/provisioner.v1.ControlPlaneService/ApplyRoleBinding"
	ControlPlaneService_GetRoleBinding_FullMethodName            = "/provisioner.v1.ControlPlaneService/GetRoleBinding"
	ControlPlaneService_ListRoleBindings_FullMethodName          = "/provisioner.v1.ControlPlaneService/ListRoleBindings"
	ControlPlaneService_DeleteRoleBinding_FullMethodName         = "/provisioner.v1.ControlPlaneService/DeleteRoleBinding"
	ControlPlaneService_CreateService_FullMethodName             = "/provisioner.v1.ControlPlaneService/CreateService"
	ControlPlaneService_GetService_FullMethodName                = "/provisioner.v1.ControlPlaneService/GetService"
	ControlPlaneService_ListServices_FullMethodName              = "/provisioner.v1.ControlPlaneService/ListServices"
	ControlPlaneService_UpdateService_FullMethodName             = "/provisioner.v1.ControlPlaneService/UpdateService"
	ControlPlaneService_DeleteService_FullMethodName             = "/provisioner.v1.ControlPlaneService/DeleteService"
	ControlPlaneService_GetEndpoints_FullMethodName              = "/provisioner.v1.ControlPlaneService/GetEndpoints"
	ControlPlaneService_AddClusterMember_FullMethodName          = "/provisioner.v1.ControlPlaneService/AddClusterMember"
	ControlPlaneService_RemoveClusterMember_FullMethodName       = "/provisioner.v1.ControlPlaneService/RemoveClusterMember"
	ControlPlaneService_CreateHPA_FullMethodName                 = "/provisioner.v1.ControlPlaneService/CreateHPA"
	ControlPlaneService_GetHPA_FullMethodName                    = "/provisioner.v1.ControlPlaneService/GetHPA"
	ControlPlaneService_ListHPAs_FullMethodName                  = "/provisioner.v1.ControlPlaneService/ListHPAs"
	ControlPlaneService_UpdateHPA_FullMethodName                 = "/provisioner.v1.ControlPlaneService/UpdateHPA"
	ControlPlaneService_DeleteHPA_FullMethodName                 = "/provisioner.v1.ControlPlaneService/DeleteHPA"
	ControlPlaneService_CreateDaemonSet_FullMethodName           = "/provisioner.v1.ControlPlaneService/CreateDaemonSet"
	ControlPlaneService_GetDaemonSet_FullMethodName              = "/provisioner.v1.ControlPlaneService/GetDaemonSet"
	ControlPlaneService_ListDaemonSets_FullMethodName            = "/provisioner.v1.ControlPlaneService/ListDaemonSets"
	ControlPlaneService_UpdateDaemonSet_FullMethodName           = "/provisioner.v1.ControlPlaneService/UpdateDaemonSet"
	ControlPlaneService_DeleteDaemonSet_FullMethodName           = "/provisioner.v1.ControlPlaneService/DeleteDaemonSet"
	ControlPlaneService_CreateJob_FullMethodName                 = "/provisioner.v1.ControlPlaneService/CreateJob"
	ControlPlaneService_GetJob_FullMethodName                    = "/provisioner.v1.ControlPlaneService/GetJob"
	ControlPlaneService_ListJobs_FullMethodName                  = "/provisioner.v1.ControlPlaneService/ListJobs"
	ControlPlaneService_DeleteJob_FullMethodName                 = "/provisioner.v1.ControlPlaneService/DeleteJob"
	ControlPlaneService_CreateCronJob_FullMethodName             = "/provisioner.v1.ControlPlaneService/CreateCronJob"
	ControlPlaneService_GetCronJob_FullMethodName                = "/provisioner.v1.ControlPlaneService/GetCronJob"
	ControlPlaneService_ListCronJobs_FullMethodName              = "/provisioner.v1.ControlPlaneService/ListCronJobs"
	ControlPlaneService_UpdateCronJob_FullMethodName             = "/provisioner.v1.ControlPlaneService/UpdateCronJob"
	ControlPlaneService_SuspendCronJob_FullMethodName            = "/provisioner.v1.ControlPlaneService/SuspendCronJob"
	ControlPlaneService_TriggerCronJob_FullMethodName            = "/provisioner.v1.ControlPlaneService/TriggerCronJob"
	ControlPlaneService_DeleteCronJob_FullMethodName             = "/provisioner.v1.ControlPlaneService/DeleteCronJob"
	ControlPlaneService_CreateStatefulSet_FullMethodName         = "/provisioner.v1.ControlPlaneService/CreateStatefulSet"
	ControlPlaneService_GetStatefulSet_FullMethodName            = "/provisioner.v1.ControlPlaneService/GetStatefulSet"
	ControlPlaneService_ListStatefulSets_FullMethodName          = "/provisioner.v1.ControlPlaneService/ListStatefulSets"
	ControlPlaneService_UpdateStatefulSet_FullMethodName         = "/provisioner.v1.ControlPlaneService/UpdateStatefulSet"
	ControlPlaneService_ScaleStatefulSet_FullMethodName          = "/provisioner.v1.ControlPlaneService/ScaleStatefulSet"
	ControlPlaneService_ForceDeleteStatefulSetPod_FullMethodName = "/provisioner.v1.ControlPlaneService/ForceDeleteStatefulSetPod"
	ControlPlaneService_DeleteStatefulSet_FullMethodName         = "/provisioner.v1.ControlPlaneService/DeleteStatefulSet"

	RaftService_RequestVote_FullMethodName     = "/provisioner.v1.RaftService/RequestVote"
	RaftService_AppendEntries_FullMethodName   = "/provisioner.v1.RaftService/AppendEntries"
	RaftService_InstallSnapshot_FullMethodName = "/provisioner.v1.RaftService/InstallSnapshot"

	AgentControlService_RegisterNode_FullMethodName   = "/provisioner.v1.AgentControlService/RegisterNode"
	AgentControlService_Heartbeat_FullMethodName      = "/provisioner.v1.AgentControlService/Heartbeat"
	AgentControlService_DeregisterNode_FullMethodName = "/provisioner.v1.AgentControlService/DeregisterNode"

	NodeAgentService_DispatchContainer_FullMethodName = "/provisioner.v1.NodeAgentService/DispatchContainer"
	NodeAgentService_StopContainer_FullMethodName     = "/provisioner.v1.NodeAgentService/StopContainer"
	NodeAgentService_StreamLogs_FullMethodName        = "/provisioner.v1.NodeAgentService/StreamLogs"
	NodeAgentService_Exec_FullMethodName              = "/provisioner.v1.NodeAgentService/Exec"
	NodeAgentService_GetStats_FullMethodName          = "/provisioner.v1.NodeAgentService/GetStats"
)

// ControlPlaneServiceClient 定义控制面面向 CLI/外部调用方的 gRPC 客户端接口。
type ControlPlaneServiceClient interface {
	CreateContainer(ctx context.Context, in *CreateContainerReq, opts ...grpc.CallOption) (*CreateContainerResp, error)
	GetContainer(ctx context.Context, in *GetContainerReq, opts ...grpc.CallOption) (*ContainerResp, error)
	ListContainers(ctx context.Context, in *ListContainersReq, opts ...grpc.CallOption) (*ListContainersResp, error)
	StopContainer(ctx context.Context, in *StopContainerReq, opts ...grpc.CallOption) (*ContainerResp, error)
	StartContainer(ctx context.Context, in *StartContainerReq, opts ...grpc.CallOption) (*ContainerResp, error)
	DeleteContainer(ctx context.Context, in *DeleteContainerReq, opts ...grpc.CallOption) (*ContainerResp, error)
	StreamContainerLogs(ctx context.Context, in *StreamLogsReq, opts ...grpc.CallOption) (ControlPlaneService_StreamContainerLogsClient, error)
	ListNodes(ctx context.Context, in *ListNodesReq, opts ...grpc.CallOption) (*ListNodesResp, error)
	DrainNode(ctx context.Context, in *DrainNodeReq, opts ...grpc.CallOption) (*NodeResp, error)
	UncordonNode(ctx context.Context, in *UncordonNodeReq, opts ...grpc.CallOption) (*NodeResp, error)
	ListEvents(ctx context.Context, in *ListEventsReq, opts ...grpc.CallOption) (*ListEventsResp, error)
	StreamEvents(ctx context.Context, in *ListEventsReq, opts ...grpc.CallOption) (ControlPlaneService_StreamEventsClient, error)
	GetContainerStats(ctx context.Context, in *GetContainerStatsReq, opts ...grpc.CallOption) (*GetContainerStatsResp, error)
	ExecContainer(ctx context.Context, opts ...grpc.CallOption) (ControlPlaneService_ExecContainerClient, error)
	GetClusterStatus(ctx context.Context, in *ClusterStatusReq, opts ...grpc.CallOption) (*ClusterStatusResp, error)
	SetNodeTaints(ctx context.Context, in *SetNodeTaintsReq, opts ...grpc.CallOption) (*NodeResp, error)
	CreateDeployment(ctx context.Context, in *CreateDeploymentReq, opts ...grpc.CallOption) (*DeploymentResp, error)
	GetDeployment(ctx context.Context, in *GetDeploymentReq, opts ...grpc.CallOption) (*DeploymentResp, error)
	ListDeployments(ctx context.Context, in *ListDeploymentsReq, opts ...grpc.CallOption) (*ListDeploymentsResp, error)
	UpdateDeployment(ctx context.Context, in *UpdateDeploymentReq, opts ...grpc.CallOption) (*DeploymentResp, error)
	ScaleDeployment(ctx context.Context, in *ScaleDeploymentReq, opts ...grpc.CallOption) (*DeploymentResp, error)
	RollbackDeployment(ctx context.Context, in *RollbackDeploymentReq, opts ...grpc.CallOption) (*DeploymentResp, error)
	PauseDeployment(ctx context.Context, in *PauseDeploymentReq, opts ...grpc.CallOption) (*DeploymentResp, error)
	ResumeDeployment(ctx context.Context, in *ResumeDeploymentReq, opts ...grpc.CallOption) (*DeploymentResp, error)
	DeleteDeployment(ctx context.Context, in *DeleteDeploymentReq, opts ...grpc.CallOption) (*DeploymentResp, error)
	CreateNamespace(ctx context.Context, in *CreateNamespaceReq, opts ...grpc.CallOption) (*NamespaceResp, error)
	GetNamespace(ctx context.Context, in *GetNamespaceReq, opts ...grpc.CallOption) (*NamespaceResp, error)
	ListNamespaces(ctx context.Context, in *ListNamespacesReq, opts ...grpc.CallOption) (*ListNamespacesResp, error)
	UpdateNamespaceQuota(ctx context.Context, in *UpdateNamespaceQuotaReq, opts ...grpc.CallOption) (*NamespaceResp, error)
	DeleteNamespace(ctx context.Context, in *DeleteNamespaceReq, opts ...grpc.CallOption) (*NamespaceResp, error)
	ApplyRole(ctx context.Context, in *ApplyRoleReq, opts ...grpc.CallOption) (*RoleResp, error)
	GetRole(ctx context.Context, in *GetRoleReq, opts ...grpc.CallOption) (*RoleResp, error)
	ListRoles(ctx context.Context, in *ListRolesReq, opts ...grpc.CallOption) (*ListRolesResp, error)
	DeleteRole(ctx context.Context, in *DeleteRoleReq, opts ...grpc.CallOption) (*AckResp, error)
	ApplyRoleBinding(ctx context.Context, in *ApplyRoleBindingReq, opts ...grpc.CallOption) (*RoleBindingResp, error)
	GetRoleBinding(ctx context.Context, in *GetRoleBindingReq, opts ...grpc.CallOption) (*RoleBindingResp, error)
	ListRoleBindings(ctx context.Context, in *ListRoleBindingsReq, opts ...grpc.CallOption) (*ListRoleBindingsResp, error)
	DeleteRoleBinding(ctx context.Context, in *DeleteRoleBindingReq, opts ...grpc.CallOption) (*AckResp, error)
	CreateService(ctx context.Context, in *CreateServiceReq, opts ...grpc.CallOption) (*ServiceResp, error)
	GetService(ctx context.Context, in *GetServiceReq, opts ...grpc.CallOption) (*ServiceResp, error)
	ListServices(ctx context.Context, in *ListServicesReq, opts ...grpc.CallOption) (*ListServicesResp, error)
	UpdateService(ctx context.Context, in *UpdateServiceReq, opts ...grpc.CallOption) (*ServiceResp, error)
	DeleteService(ctx context.Context, in *DeleteServiceReq, opts ...grpc.CallOption) (*ServiceResp, error)
	GetEndpoints(ctx context.Context, in *GetEndpointsReq, opts ...grpc.CallOption) (*EndpointsResp, error)
	AddClusterMember(ctx context.Context, in *AddClusterMemberReq, opts ...grpc.CallOption) (*ClusterStatusResp, error)
	RemoveClusterMember(ctx context.Context, in *RemoveClusterMemberReq, opts ...grpc.CallOption) (*ClusterStatusResp, error)
	CreateHPA(ctx context.Context, in *CreateHPAReq, opts ...grpc.CallOption) (*HPAResp, error)
	GetHPA(ctx context.Context, in *GetHPAReq, opts ...grpc.CallOption) (*HPAResp, error)
	ListHPAs(ctx context.Context, in *ListHPAsReq, opts ...grpc.CallOption) (*ListHPAsResp, error)
	UpdateHPA(ctx context.Context, in *UpdateHPAReq, opts ...grpc.CallOption) (*HPAResp, error)
	DeleteHPA(ctx context.Context, in *DeleteHPAReq, opts ...grpc.CallOption) (*HPAResp, error)
	CreateDaemonSet(ctx context.Context, in *CreateDaemonSetReq, opts ...grpc.CallOption) (*DaemonSetResp, error)
	GetDaemonSet(ctx context.Context, in *GetDaemonSetReq, opts ...grpc.CallOption) (*DaemonSetResp, error)
	ListDaemonSets(ctx context.Context, in *ListDaemonSetsReq, opts ...grpc.CallOption) (*ListDaemonSetsResp, error)
	UpdateDaemonSet(ctx context.Context, in *UpdateDaemonSetReq, opts ...grpc.CallOption) (*DaemonSetResp, error)
	DeleteDaemonSet(ctx context.Context, in *DeleteDaemonSetReq, opts ...grpc.CallOption) (*DaemonSetResp, error)
	CreateJob(ctx context.Context, in *CreateJobReq, opts ...grpc.CallOption) (*JobResp, error)
	GetJob(ctx context.Context, in *GetJobReq, opts ...grpc.CallOption) (*JobResp, error)
	ListJobs(ctx context.Context, in *ListJobsReq, opts ...grpc.CallOption) (*ListJobsResp, error)
	DeleteJob(ctx context.Context, in *DeleteJobReq, opts ...grpc.CallOption) (*JobResp, error)
	CreateCronJob(ctx context.Context, in *CreateCronJobReq, opts ...grpc.CallOption) (*CronJobResp, error)
	GetCronJob(ctx context.Context, in *GetCronJobReq, opts ...grpc.CallOption) (*CronJobResp, error)
	ListCronJobs(ctx context.Context, in *ListCronJobsReq, opts ...grpc.CallOption) (*ListCronJobsResp, error)
	UpdateCronJob(ctx context.Context, in *UpdateCronJobReq, opts ...grpc.CallOption) (*CronJobResp, error)
	SuspendCronJob(ctx context.Context, in *SuspendCronJobReq, opts ...grpc.CallOption) (*CronJobResp, error)
	TriggerCronJob(ctx context.Context, in *TriggerCronJobReq, opts ...grpc.CallOption) (*JobResp, error)
	DeleteCronJob(ctx context.Context, in *DeleteCronJobReq, opts ...grpc.CallOption) (*CronJobResp, error)
	CreateStatefulSet(ctx context.Context, in *CreateStatefulSetReq, opts ...grpc.CallOption) (*StatefulSetResp, error)
	GetStatefulSet(ctx context.Context, in *GetStatefulSetReq, opts ...grpc.CallOption) (*StatefulSetResp, error)
	ListStatefulSets(ctx context.Context, in *ListStatefulSetsReq, opts ...grpc.CallOption) (*ListStatefulSetsResp, error)
	UpdateStatefulSet(ctx context.Context, in *UpdateStatefulSetReq, opts ...grpc.CallOption) (*StatefulSetResp, error)
	ScaleStatefulSet(ctx context.Context, in *ScaleStatefulSetReq, opts ...grpc.CallOption) (*StatefulSetResp, error)
	ForceDeleteStatefulSetPod(ctx context.Context, in *ForceDeleteStatefulSetPodReq, opts ...grpc.CallOption) (*ContainerResp, error)
	DeleteStatefulSet(ctx context.Context, in *DeleteStatefulSetReq, opts ...grpc.CallOption) (*StatefulSetResp, error)
}

type controlPlaneServiceClient struct {
	cc grpc.ClientConnInterface
}

// NewControlPlaneServiceClient 基于已有 gRPC 连接构造 ControlPlaneService 客户端。
func NewControlPlaneServiceClient(cc grpc.ClientConnInterface) ControlPlaneServiceClient {
	return &controlPlaneServiceClient{cc: cc}
}

func (c *controlPlaneServiceClient) CreateContainer(ctx context.Context, in *CreateContainerReq, opts ...grpc.CallOption) (*CreateContainerResp, error) {
	out := new(CreateContainerResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_CreateContainer_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) GetContainer(ctx context.Context, in *GetContainerReq, opts ...grpc.CallOption) (*ContainerResp, error) {
	out := new(ContainerResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_GetContainer_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) ListContainers(ctx context.Context, in *ListContainersReq, opts ...grpc.CallOption) (*ListContainersResp, error) {
	out := new(ListContainersResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_ListContainers_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) StopContainer(ctx context.Context, in *StopContainerReq, opts ...grpc.CallOption) (*ContainerResp, error) {
	out := new(ContainerResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_StopContainer_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) StartContainer(ctx context.Context, in *StartContainerReq, opts ...grpc.CallOption) (*ContainerResp, error) {
	out := new(ContainerResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_StartContainer_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) DeleteContainer(ctx context.Context, in *DeleteContainerReq, opts ...grpc.CallOption) (*ContainerResp, error) {
	out := new(ContainerResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_DeleteContainer_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) StreamContainerLogs(ctx context.Context, in *StreamLogsReq, opts ...grpc.CallOption) (ControlPlaneService_StreamContainerLogsClient, error) {
	stream, err := c.cc.NewStream(ctx, &ControlPlaneService_ServiceDesc.Streams[0], ControlPlaneService_StreamContainerLogs_FullMethodName, opts...)
	if err != nil {
		return nil, err
	}
	x := &controlPlaneServiceStreamContainerLogsClient{stream}
	if err := x.ClientStream.SendMsg(in); err != nil {
		return nil, err
	}
	// 服务端流式 RPC 需立即关闭发送方向，向服务端明确不会再有后续请求消息。
	if err := x.ClientStream.CloseSend(); err != nil {
		return nil, err
	}
	return x, nil
}

// ControlPlaneService_StreamContainerLogsClient 封装控制面日志流接收端。
type ControlPlaneService_StreamContainerLogsClient interface {
	Recv() (*LogEntry, error)
	grpc.ClientStream
}

type controlPlaneServiceStreamContainerLogsClient struct {
	grpc.ClientStream
}

func (x *controlPlaneServiceStreamContainerLogsClient) Recv() (*LogEntry, error) {
	m := new(LogEntry)
	if err := x.ClientStream.RecvMsg(m); err != nil {
		return nil, err
	}
	return m, nil
}

func (c *controlPlaneServiceClient) ListNodes(ctx context.Context, in *ListNodesReq, opts ...grpc.CallOption) (*ListNodesResp, error) {
	out := new(ListNodesResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_ListNodes_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) DrainNode(ctx context.Context, in *DrainNodeReq, opts ...grpc.CallOption) (*NodeResp, error) {
	out := new(NodeResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_DrainNode_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) UncordonNode(ctx context.Context, in *UncordonNodeReq, opts ...grpc.CallOption) (*NodeResp, error) {
	out := new(NodeResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_UncordonNode_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) ListEvents(ctx context.Context, in *ListEventsReq, opts ...grpc.CallOption) (*ListEventsResp, error) {
	out := new(ListEventsResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_ListEvents_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) StreamEvents(ctx context.Context, in *ListEventsReq, opts ...grpc.CallOption) (ControlPlaneService_StreamEventsClient, error) {
	stream, err := c.cc.NewStream(ctx, &ControlPlaneService_ServiceDesc.Streams[1], ControlPlaneService_StreamEvents_FullMethodName, opts...)
	if err != nil {
		return nil, err
	}
	x := &controlPlaneServiceStreamEventsClient{stream}
	if err := x.ClientStream.SendMsg(in); err != nil {
		return nil, err
	}
	// 服务端流发送完过滤请求后立即半关闭，告知服务端不会再有后续请求帧。
	if err := x.ClientStream.CloseSend(); err != nil {
		return nil, err
	}
	return x, nil
}

// ControlPlaneService_StreamEventsClient 封装控制面事件流接收端。
type ControlPlaneService_StreamEventsClient interface {
	Recv() (*domain.EventRecord, error)
	grpc.ClientStream
}

type controlPlaneServiceStreamEventsClient struct {
	grpc.ClientStream
}

func (x *controlPlaneServiceStreamEventsClient) Recv() (*domain.EventRecord, error) {
	m := new(domain.EventRecord)
	if err := x.ClientStream.RecvMsg(m); err != nil {
		return nil, err
	}
	return m, nil
}

func (c *controlPlaneServiceClient) GetContainerStats(ctx context.Context, in *GetContainerStatsReq, opts ...grpc.CallOption) (*GetContainerStatsResp, error) {
	out := new(GetContainerStatsResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_GetContainerStats_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) ExecContainer(ctx context.Context, opts ...grpc.CallOption) (ControlPlaneService_ExecContainerClient, error) {
	// 双向流不得在建流时 CloseSend，调用方需继续发送 Init、stdin 与 Resize 帧。
	stream, err := c.cc.NewStream(ctx, &ControlPlaneService_ServiceDesc.Streams[2], ControlPlaneService_ExecContainer_FullMethodName, opts...)
	if err != nil {
		return nil, err
	}
	return &controlPlaneServiceExecContainerClient{stream}, nil
}

func (c *controlPlaneServiceClient) GetClusterStatus(ctx context.Context, in *ClusterStatusReq, opts ...grpc.CallOption) (*ClusterStatusResp, error) {
	out := new(ClusterStatusResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_GetClusterStatus_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) SetNodeTaints(ctx context.Context, in *SetNodeTaintsReq, opts ...grpc.CallOption) (*NodeResp, error) {
	out := new(NodeResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_SetNodeTaints_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) CreateDeployment(ctx context.Context, in *CreateDeploymentReq, opts ...grpc.CallOption) (*DeploymentResp, error) {
	out := new(DeploymentResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_CreateDeployment_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) GetDeployment(ctx context.Context, in *GetDeploymentReq, opts ...grpc.CallOption) (*DeploymentResp, error) {
	out := new(DeploymentResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_GetDeployment_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) ListDeployments(ctx context.Context, in *ListDeploymentsReq, opts ...grpc.CallOption) (*ListDeploymentsResp, error) {
	out := new(ListDeploymentsResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_ListDeployments_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) UpdateDeployment(ctx context.Context, in *UpdateDeploymentReq, opts ...grpc.CallOption) (*DeploymentResp, error) {
	out := new(DeploymentResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_UpdateDeployment_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) ScaleDeployment(ctx context.Context, in *ScaleDeploymentReq, opts ...grpc.CallOption) (*DeploymentResp, error) {
	out := new(DeploymentResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_ScaleDeployment_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) RollbackDeployment(ctx context.Context, in *RollbackDeploymentReq, opts ...grpc.CallOption) (*DeploymentResp, error) {
	out := new(DeploymentResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_RollbackDeployment_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) PauseDeployment(ctx context.Context, in *PauseDeploymentReq, opts ...grpc.CallOption) (*DeploymentResp, error) {
	out := new(DeploymentResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_PauseDeployment_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) ResumeDeployment(ctx context.Context, in *ResumeDeploymentReq, opts ...grpc.CallOption) (*DeploymentResp, error) {
	out := new(DeploymentResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_ResumeDeployment_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) DeleteDeployment(ctx context.Context, in *DeleteDeploymentReq, opts ...grpc.CallOption) (*DeploymentResp, error) {
	out := new(DeploymentResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_DeleteDeployment_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) CreateNamespace(ctx context.Context, in *CreateNamespaceReq, opts ...grpc.CallOption) (*NamespaceResp, error) {
	out := new(NamespaceResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_CreateNamespace_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) GetNamespace(ctx context.Context, in *GetNamespaceReq, opts ...grpc.CallOption) (*NamespaceResp, error) {
	out := new(NamespaceResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_GetNamespace_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) ListNamespaces(ctx context.Context, in *ListNamespacesReq, opts ...grpc.CallOption) (*ListNamespacesResp, error) {
	out := new(ListNamespacesResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_ListNamespaces_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) UpdateNamespaceQuota(ctx context.Context, in *UpdateNamespaceQuotaReq, opts ...grpc.CallOption) (*NamespaceResp, error) {
	out := new(NamespaceResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_UpdateNamespaceQuota_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) DeleteNamespace(ctx context.Context, in *DeleteNamespaceReq, opts ...grpc.CallOption) (*NamespaceResp, error) {
	out := new(NamespaceResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_DeleteNamespace_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) ApplyRole(ctx context.Context, in *ApplyRoleReq, opts ...grpc.CallOption) (*RoleResp, error) {
	out := new(RoleResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_ApplyRole_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) GetRole(ctx context.Context, in *GetRoleReq, opts ...grpc.CallOption) (*RoleResp, error) {
	out := new(RoleResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_GetRole_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) ListRoles(ctx context.Context, in *ListRolesReq, opts ...grpc.CallOption) (*ListRolesResp, error) {
	out := new(ListRolesResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_ListRoles_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) DeleteRole(ctx context.Context, in *DeleteRoleReq, opts ...grpc.CallOption) (*AckResp, error) {
	out := new(AckResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_DeleteRole_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) ApplyRoleBinding(ctx context.Context, in *ApplyRoleBindingReq, opts ...grpc.CallOption) (*RoleBindingResp, error) {
	out := new(RoleBindingResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_ApplyRoleBinding_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) GetRoleBinding(ctx context.Context, in *GetRoleBindingReq, opts ...grpc.CallOption) (*RoleBindingResp, error) {
	out := new(RoleBindingResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_GetRoleBinding_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) ListRoleBindings(ctx context.Context, in *ListRoleBindingsReq, opts ...grpc.CallOption) (*ListRoleBindingsResp, error) {
	out := new(ListRoleBindingsResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_ListRoleBindings_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) DeleteRoleBinding(ctx context.Context, in *DeleteRoleBindingReq, opts ...grpc.CallOption) (*AckResp, error) {
	out := new(AckResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_DeleteRoleBinding_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) CreateService(ctx context.Context, in *CreateServiceReq, opts ...grpc.CallOption) (*ServiceResp, error) {
	out := new(ServiceResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_CreateService_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) GetService(ctx context.Context, in *GetServiceReq, opts ...grpc.CallOption) (*ServiceResp, error) {
	out := new(ServiceResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_GetService_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) ListServices(ctx context.Context, in *ListServicesReq, opts ...grpc.CallOption) (*ListServicesResp, error) {
	out := new(ListServicesResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_ListServices_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) UpdateService(ctx context.Context, in *UpdateServiceReq, opts ...grpc.CallOption) (*ServiceResp, error) {
	out := new(ServiceResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_UpdateService_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) DeleteService(ctx context.Context, in *DeleteServiceReq, opts ...grpc.CallOption) (*ServiceResp, error) {
	out := new(ServiceResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_DeleteService_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) GetEndpoints(ctx context.Context, in *GetEndpointsReq, opts ...grpc.CallOption) (*EndpointsResp, error) {
	out := new(EndpointsResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_GetEndpoints_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) AddClusterMember(ctx context.Context, in *AddClusterMemberReq, opts ...grpc.CallOption) (*ClusterStatusResp, error) {
	out := new(ClusterStatusResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_AddClusterMember_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) RemoveClusterMember(ctx context.Context, in *RemoveClusterMemberReq, opts ...grpc.CallOption) (*ClusterStatusResp, error) {
	out := new(ClusterStatusResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_RemoveClusterMember_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) CreateHPA(ctx context.Context, in *CreateHPAReq, opts ...grpc.CallOption) (*HPAResp, error) {
	out := new(HPAResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_CreateHPA_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) GetHPA(ctx context.Context, in *GetHPAReq, opts ...grpc.CallOption) (*HPAResp, error) {
	out := new(HPAResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_GetHPA_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) ListHPAs(ctx context.Context, in *ListHPAsReq, opts ...grpc.CallOption) (*ListHPAsResp, error) {
	out := new(ListHPAsResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_ListHPAs_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) UpdateHPA(ctx context.Context, in *UpdateHPAReq, opts ...grpc.CallOption) (*HPAResp, error) {
	out := new(HPAResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_UpdateHPA_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) DeleteHPA(ctx context.Context, in *DeleteHPAReq, opts ...grpc.CallOption) (*HPAResp, error) {
	out := new(HPAResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_DeleteHPA_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) CreateDaemonSet(ctx context.Context, in *CreateDaemonSetReq, opts ...grpc.CallOption) (*DaemonSetResp, error) {
	out := new(DaemonSetResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_CreateDaemonSet_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) GetDaemonSet(ctx context.Context, in *GetDaemonSetReq, opts ...grpc.CallOption) (*DaemonSetResp, error) {
	out := new(DaemonSetResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_GetDaemonSet_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) ListDaemonSets(ctx context.Context, in *ListDaemonSetsReq, opts ...grpc.CallOption) (*ListDaemonSetsResp, error) {
	out := new(ListDaemonSetsResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_ListDaemonSets_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) UpdateDaemonSet(ctx context.Context, in *UpdateDaemonSetReq, opts ...grpc.CallOption) (*DaemonSetResp, error) {
	out := new(DaemonSetResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_UpdateDaemonSet_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) DeleteDaemonSet(ctx context.Context, in *DeleteDaemonSetReq, opts ...grpc.CallOption) (*DaemonSetResp, error) {
	out := new(DaemonSetResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_DeleteDaemonSet_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) CreateJob(ctx context.Context, in *CreateJobReq, opts ...grpc.CallOption) (*JobResp, error) {
	out := new(JobResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_CreateJob_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) GetJob(ctx context.Context, in *GetJobReq, opts ...grpc.CallOption) (*JobResp, error) {
	out := new(JobResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_GetJob_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) ListJobs(ctx context.Context, in *ListJobsReq, opts ...grpc.CallOption) (*ListJobsResp, error) {
	out := new(ListJobsResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_ListJobs_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) DeleteJob(ctx context.Context, in *DeleteJobReq, opts ...grpc.CallOption) (*JobResp, error) {
	out := new(JobResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_DeleteJob_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) CreateCronJob(ctx context.Context, in *CreateCronJobReq, opts ...grpc.CallOption) (*CronJobResp, error) {
	out := new(CronJobResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_CreateCronJob_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) GetCronJob(ctx context.Context, in *GetCronJobReq, opts ...grpc.CallOption) (*CronJobResp, error) {
	out := new(CronJobResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_GetCronJob_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) ListCronJobs(ctx context.Context, in *ListCronJobsReq, opts ...grpc.CallOption) (*ListCronJobsResp, error) {
	out := new(ListCronJobsResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_ListCronJobs_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) UpdateCronJob(ctx context.Context, in *UpdateCronJobReq, opts ...grpc.CallOption) (*CronJobResp, error) {
	out := new(CronJobResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_UpdateCronJob_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) SuspendCronJob(ctx context.Context, in *SuspendCronJobReq, opts ...grpc.CallOption) (*CronJobResp, error) {
	out := new(CronJobResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_SuspendCronJob_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) TriggerCronJob(ctx context.Context, in *TriggerCronJobReq, opts ...grpc.CallOption) (*JobResp, error) {
	out := new(JobResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_TriggerCronJob_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) DeleteCronJob(ctx context.Context, in *DeleteCronJobReq, opts ...grpc.CallOption) (*CronJobResp, error) {
	out := new(CronJobResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_DeleteCronJob_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) CreateStatefulSet(ctx context.Context, in *CreateStatefulSetReq, opts ...grpc.CallOption) (*StatefulSetResp, error) {
	out := new(StatefulSetResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_CreateStatefulSet_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) GetStatefulSet(ctx context.Context, in *GetStatefulSetReq, opts ...grpc.CallOption) (*StatefulSetResp, error) {
	out := new(StatefulSetResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_GetStatefulSet_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) ListStatefulSets(ctx context.Context, in *ListStatefulSetsReq, opts ...grpc.CallOption) (*ListStatefulSetsResp, error) {
	out := new(ListStatefulSetsResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_ListStatefulSets_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) UpdateStatefulSet(ctx context.Context, in *UpdateStatefulSetReq, opts ...grpc.CallOption) (*StatefulSetResp, error) {
	out := new(StatefulSetResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_UpdateStatefulSet_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) ScaleStatefulSet(ctx context.Context, in *ScaleStatefulSetReq, opts ...grpc.CallOption) (*StatefulSetResp, error) {
	out := new(StatefulSetResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_ScaleStatefulSet_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) ForceDeleteStatefulSetPod(ctx context.Context, in *ForceDeleteStatefulSetPodReq, opts ...grpc.CallOption) (*ContainerResp, error) {
	out := new(ContainerResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_ForceDeleteStatefulSetPod_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *controlPlaneServiceClient) DeleteStatefulSet(ctx context.Context, in *DeleteStatefulSetReq, opts ...grpc.CallOption) (*StatefulSetResp, error) {
	out := new(StatefulSetResp)
	if err := c.cc.Invoke(ctx, ControlPlaneService_DeleteStatefulSet_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

// ControlPlaneService_ExecContainerClient 封装控制面双向流式 Exec 客户端读写通道。
type ControlPlaneService_ExecContainerClient interface {
	Send(*ExecFrame) error
	Recv() (*ExecFrame, error)
	grpc.ClientStream
}

type controlPlaneServiceExecContainerClient struct {
	grpc.ClientStream
}

func (x *controlPlaneServiceExecContainerClient) Send(m *ExecFrame) error {
	return x.ClientStream.SendMsg(m)
}

func (x *controlPlaneServiceExecContainerClient) Recv() (*ExecFrame, error) {
	m := new(ExecFrame)
	if err := x.ClientStream.RecvMsg(m); err != nil {
		return nil, err
	}
	return m, nil
}

// ControlPlaneServiceServer 定义控制面服务端必须实现的全部 RPC 接口。
type ControlPlaneServiceServer interface {
	CreateContainer(context.Context, *CreateContainerReq) (*CreateContainerResp, error)
	GetContainer(context.Context, *GetContainerReq) (*ContainerResp, error)
	ListContainers(context.Context, *ListContainersReq) (*ListContainersResp, error)
	StopContainer(context.Context, *StopContainerReq) (*ContainerResp, error)
	StartContainer(context.Context, *StartContainerReq) (*ContainerResp, error)
	DeleteContainer(context.Context, *DeleteContainerReq) (*ContainerResp, error)
	StreamContainerLogs(*StreamLogsReq, ControlPlaneService_StreamContainerLogsServer) error
	ListNodes(context.Context, *ListNodesReq) (*ListNodesResp, error)
	DrainNode(context.Context, *DrainNodeReq) (*NodeResp, error)
	UncordonNode(context.Context, *UncordonNodeReq) (*NodeResp, error)
	ListEvents(context.Context, *ListEventsReq) (*ListEventsResp, error)
	StreamEvents(*ListEventsReq, ControlPlaneService_StreamEventsServer) error
	GetContainerStats(context.Context, *GetContainerStatsReq) (*GetContainerStatsResp, error)
	ExecContainer(ControlPlaneService_ExecContainerServer) error
	GetClusterStatus(context.Context, *ClusterStatusReq) (*ClusterStatusResp, error)
	SetNodeTaints(context.Context, *SetNodeTaintsReq) (*NodeResp, error)
	CreateDeployment(context.Context, *CreateDeploymentReq) (*DeploymentResp, error)
	GetDeployment(context.Context, *GetDeploymentReq) (*DeploymentResp, error)
	ListDeployments(context.Context, *ListDeploymentsReq) (*ListDeploymentsResp, error)
	UpdateDeployment(context.Context, *UpdateDeploymentReq) (*DeploymentResp, error)
	ScaleDeployment(context.Context, *ScaleDeploymentReq) (*DeploymentResp, error)
	RollbackDeployment(context.Context, *RollbackDeploymentReq) (*DeploymentResp, error)
	PauseDeployment(context.Context, *PauseDeploymentReq) (*DeploymentResp, error)
	ResumeDeployment(context.Context, *ResumeDeploymentReq) (*DeploymentResp, error)
	DeleteDeployment(context.Context, *DeleteDeploymentReq) (*DeploymentResp, error)
	CreateNamespace(context.Context, *CreateNamespaceReq) (*NamespaceResp, error)
	GetNamespace(context.Context, *GetNamespaceReq) (*NamespaceResp, error)
	ListNamespaces(context.Context, *ListNamespacesReq) (*ListNamespacesResp, error)
	UpdateNamespaceQuota(context.Context, *UpdateNamespaceQuotaReq) (*NamespaceResp, error)
	DeleteNamespace(context.Context, *DeleteNamespaceReq) (*NamespaceResp, error)
	ApplyRole(context.Context, *ApplyRoleReq) (*RoleResp, error)
	GetRole(context.Context, *GetRoleReq) (*RoleResp, error)
	ListRoles(context.Context, *ListRolesReq) (*ListRolesResp, error)
	DeleteRole(context.Context, *DeleteRoleReq) (*AckResp, error)
	ApplyRoleBinding(context.Context, *ApplyRoleBindingReq) (*RoleBindingResp, error)
	GetRoleBinding(context.Context, *GetRoleBindingReq) (*RoleBindingResp, error)
	ListRoleBindings(context.Context, *ListRoleBindingsReq) (*ListRoleBindingsResp, error)
	DeleteRoleBinding(context.Context, *DeleteRoleBindingReq) (*AckResp, error)
	CreateService(context.Context, *CreateServiceReq) (*ServiceResp, error)
	GetService(context.Context, *GetServiceReq) (*ServiceResp, error)
	ListServices(context.Context, *ListServicesReq) (*ListServicesResp, error)
	UpdateService(context.Context, *UpdateServiceReq) (*ServiceResp, error)
	DeleteService(context.Context, *DeleteServiceReq) (*ServiceResp, error)
	GetEndpoints(context.Context, *GetEndpointsReq) (*EndpointsResp, error)
	AddClusterMember(context.Context, *AddClusterMemberReq) (*ClusterStatusResp, error)
	RemoveClusterMember(context.Context, *RemoveClusterMemberReq) (*ClusterStatusResp, error)
	CreateHPA(context.Context, *CreateHPAReq) (*HPAResp, error)
	GetHPA(context.Context, *GetHPAReq) (*HPAResp, error)
	ListHPAs(context.Context, *ListHPAsReq) (*ListHPAsResp, error)
	UpdateHPA(context.Context, *UpdateHPAReq) (*HPAResp, error)
	DeleteHPA(context.Context, *DeleteHPAReq) (*HPAResp, error)
	CreateDaemonSet(context.Context, *CreateDaemonSetReq) (*DaemonSetResp, error)
	GetDaemonSet(context.Context, *GetDaemonSetReq) (*DaemonSetResp, error)
	ListDaemonSets(context.Context, *ListDaemonSetsReq) (*ListDaemonSetsResp, error)
	UpdateDaemonSet(context.Context, *UpdateDaemonSetReq) (*DaemonSetResp, error)
	DeleteDaemonSet(context.Context, *DeleteDaemonSetReq) (*DaemonSetResp, error)
	CreateJob(context.Context, *CreateJobReq) (*JobResp, error)
	GetJob(context.Context, *GetJobReq) (*JobResp, error)
	ListJobs(context.Context, *ListJobsReq) (*ListJobsResp, error)
	DeleteJob(context.Context, *DeleteJobReq) (*JobResp, error)
	CreateCronJob(context.Context, *CreateCronJobReq) (*CronJobResp, error)
	GetCronJob(context.Context, *GetCronJobReq) (*CronJobResp, error)
	ListCronJobs(context.Context, *ListCronJobsReq) (*ListCronJobsResp, error)
	UpdateCronJob(context.Context, *UpdateCronJobReq) (*CronJobResp, error)
	SuspendCronJob(context.Context, *SuspendCronJobReq) (*CronJobResp, error)
	TriggerCronJob(context.Context, *TriggerCronJobReq) (*JobResp, error)
	DeleteCronJob(context.Context, *DeleteCronJobReq) (*CronJobResp, error)
	CreateStatefulSet(context.Context, *CreateStatefulSetReq) (*StatefulSetResp, error)
	GetStatefulSet(context.Context, *GetStatefulSetReq) (*StatefulSetResp, error)
	ListStatefulSets(context.Context, *ListStatefulSetsReq) (*ListStatefulSetsResp, error)
	UpdateStatefulSet(context.Context, *UpdateStatefulSetReq) (*StatefulSetResp, error)
	ScaleStatefulSet(context.Context, *ScaleStatefulSetReq) (*StatefulSetResp, error)
	ForceDeleteStatefulSetPod(context.Context, *ForceDeleteStatefulSetPodReq) (*ContainerResp, error)
	DeleteStatefulSet(context.Context, *DeleteStatefulSetReq) (*StatefulSetResp, error)
}

// RegisterControlPlaneServiceServer 将 ControlPlaneService 实现注册到 gRPC Server。
func RegisterControlPlaneServiceServer(s grpc.ServiceRegistrar, srv ControlPlaneServiceServer) {
	s.RegisterService(&ControlPlaneService_ServiceDesc, srv)
}

// ControlPlaneService_StreamContainerLogsServer 封装控制面日志流发送端。
type ControlPlaneService_StreamContainerLogsServer interface {
	Send(*LogEntry) error
	grpc.ServerStream
}

type controlPlaneServiceStreamContainerLogsServer struct {
	grpc.ServerStream
}

func (x *controlPlaneServiceStreamContainerLogsServer) Send(m *LogEntry) error {
	return x.ServerStream.SendMsg(m)
}

// ControlPlaneService_StreamEventsServer 封装控制面事件流发送端。
type ControlPlaneService_StreamEventsServer interface {
	Send(*domain.EventRecord) error
	grpc.ServerStream
}

type controlPlaneServiceStreamEventsServer struct {
	grpc.ServerStream
}

func (x *controlPlaneServiceStreamEventsServer) Send(m *domain.EventRecord) error {
	return x.ServerStream.SendMsg(m)
}

// ControlPlaneService_ExecContainerServer 封装控制面双向流式 Exec 服务端读写通道。
type ControlPlaneService_ExecContainerServer interface {
	Send(*ExecFrame) error
	Recv() (*ExecFrame, error)
	grpc.ServerStream
}

type controlPlaneServiceExecContainerServer struct {
	grpc.ServerStream
}

func (x *controlPlaneServiceExecContainerServer) Send(m *ExecFrame) error {
	return x.ServerStream.SendMsg(m)
}

func (x *controlPlaneServiceExecContainerServer) Recv() (*ExecFrame, error) {
	m := new(ExecFrame)
	if err := x.ServerStream.RecvMsg(m); err != nil {
		return nil, err
	}
	return m, nil
}

func _ControlPlaneService_CreateContainer_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(CreateContainerReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).CreateContainer(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_CreateContainer_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).CreateContainer(ctx, req.(*CreateContainerReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_GetContainer_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(GetContainerReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).GetContainer(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_GetContainer_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).GetContainer(ctx, req.(*GetContainerReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_ListContainers_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ListContainersReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).ListContainers(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_ListContainers_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).ListContainers(ctx, req.(*ListContainersReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_StopContainer_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(StopContainerReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).StopContainer(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_StopContainer_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).StopContainer(ctx, req.(*StopContainerReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_StartContainer_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(StartContainerReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).StartContainer(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_StartContainer_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).StartContainer(ctx, req.(*StartContainerReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_DeleteContainer_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(DeleteContainerReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).DeleteContainer(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_DeleteContainer_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).DeleteContainer(ctx, req.(*DeleteContainerReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_StreamContainerLogs_Handler(srv interface{}, stream grpc.ServerStream) error {
	m := new(StreamLogsReq)
	if err := stream.RecvMsg(m); err != nil {
		return err
	}
	return srv.(ControlPlaneServiceServer).StreamContainerLogs(m, &controlPlaneServiceStreamContainerLogsServer{stream})
}

func _ControlPlaneService_ListNodes_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ListNodesReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).ListNodes(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_ListNodes_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).ListNodes(ctx, req.(*ListNodesReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_DrainNode_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(DrainNodeReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).DrainNode(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_DrainNode_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).DrainNode(ctx, req.(*DrainNodeReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_UncordonNode_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(UncordonNodeReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).UncordonNode(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_UncordonNode_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).UncordonNode(ctx, req.(*UncordonNodeReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_ListEvents_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ListEventsReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).ListEvents(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_ListEvents_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).ListEvents(ctx, req.(*ListEventsReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_StreamEvents_Handler(srv interface{}, stream grpc.ServerStream) error {
	m := new(ListEventsReq)
	if err := stream.RecvMsg(m); err != nil {
		return err
	}
	return srv.(ControlPlaneServiceServer).StreamEvents(m, &controlPlaneServiceStreamEventsServer{stream})
}

func _ControlPlaneService_GetContainerStats_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(GetContainerStatsReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).GetContainerStats(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_GetContainerStats_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).GetContainerStats(ctx, req.(*GetContainerStatsReq))
	}
	return interceptor(ctx, in, info, handler)
}

// _ControlPlaneService_ExecContainer_Handler 不预读首帧，将握手校验（首帧必含 Init）留给业务实现统一返回 InvalidArgument。
func _ControlPlaneService_ExecContainer_Handler(srv interface{}, stream grpc.ServerStream) error {
	return srv.(ControlPlaneServiceServer).ExecContainer(&controlPlaneServiceExecContainerServer{stream})
}

func _ControlPlaneService_GetClusterStatus_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ClusterStatusReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).GetClusterStatus(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_GetClusterStatus_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).GetClusterStatus(ctx, req.(*ClusterStatusReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_SetNodeTaints_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(SetNodeTaintsReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).SetNodeTaints(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_SetNodeTaints_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).SetNodeTaints(ctx, req.(*SetNodeTaintsReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_CreateDeployment_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(CreateDeploymentReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).CreateDeployment(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_CreateDeployment_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).CreateDeployment(ctx, req.(*CreateDeploymentReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_GetDeployment_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(GetDeploymentReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).GetDeployment(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_GetDeployment_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).GetDeployment(ctx, req.(*GetDeploymentReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_ListDeployments_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ListDeploymentsReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).ListDeployments(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_ListDeployments_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).ListDeployments(ctx, req.(*ListDeploymentsReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_UpdateDeployment_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(UpdateDeploymentReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).UpdateDeployment(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_UpdateDeployment_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).UpdateDeployment(ctx, req.(*UpdateDeploymentReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_ScaleDeployment_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ScaleDeploymentReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).ScaleDeployment(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_ScaleDeployment_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).ScaleDeployment(ctx, req.(*ScaleDeploymentReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_RollbackDeployment_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(RollbackDeploymentReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).RollbackDeployment(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_RollbackDeployment_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).RollbackDeployment(ctx, req.(*RollbackDeploymentReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_PauseDeployment_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(PauseDeploymentReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).PauseDeployment(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_PauseDeployment_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).PauseDeployment(ctx, req.(*PauseDeploymentReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_ResumeDeployment_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ResumeDeploymentReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).ResumeDeployment(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_ResumeDeployment_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).ResumeDeployment(ctx, req.(*ResumeDeploymentReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_DeleteDeployment_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(DeleteDeploymentReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).DeleteDeployment(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_DeleteDeployment_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).DeleteDeployment(ctx, req.(*DeleteDeploymentReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_CreateNamespace_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(CreateNamespaceReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).CreateNamespace(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_CreateNamespace_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).CreateNamespace(ctx, req.(*CreateNamespaceReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_GetNamespace_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(GetNamespaceReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).GetNamespace(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_GetNamespace_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).GetNamespace(ctx, req.(*GetNamespaceReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_ListNamespaces_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ListNamespacesReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).ListNamespaces(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_ListNamespaces_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).ListNamespaces(ctx, req.(*ListNamespacesReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_UpdateNamespaceQuota_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(UpdateNamespaceQuotaReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).UpdateNamespaceQuota(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_UpdateNamespaceQuota_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).UpdateNamespaceQuota(ctx, req.(*UpdateNamespaceQuotaReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_DeleteNamespace_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(DeleteNamespaceReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).DeleteNamespace(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_DeleteNamespace_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).DeleteNamespace(ctx, req.(*DeleteNamespaceReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_ApplyRole_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ApplyRoleReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).ApplyRole(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_ApplyRole_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).ApplyRole(ctx, req.(*ApplyRoleReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_GetRole_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(GetRoleReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).GetRole(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_GetRole_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).GetRole(ctx, req.(*GetRoleReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_ListRoles_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ListRolesReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).ListRoles(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_ListRoles_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).ListRoles(ctx, req.(*ListRolesReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_DeleteRole_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(DeleteRoleReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).DeleteRole(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_DeleteRole_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).DeleteRole(ctx, req.(*DeleteRoleReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_ApplyRoleBinding_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ApplyRoleBindingReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).ApplyRoleBinding(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_ApplyRoleBinding_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).ApplyRoleBinding(ctx, req.(*ApplyRoleBindingReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_GetRoleBinding_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(GetRoleBindingReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).GetRoleBinding(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_GetRoleBinding_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).GetRoleBinding(ctx, req.(*GetRoleBindingReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_ListRoleBindings_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ListRoleBindingsReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).ListRoleBindings(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_ListRoleBindings_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).ListRoleBindings(ctx, req.(*ListRoleBindingsReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_DeleteRoleBinding_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(DeleteRoleBindingReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).DeleteRoleBinding(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_DeleteRoleBinding_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).DeleteRoleBinding(ctx, req.(*DeleteRoleBindingReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_CreateService_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(CreateServiceReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).CreateService(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_CreateService_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).CreateService(ctx, req.(*CreateServiceReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_GetService_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(GetServiceReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).GetService(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_GetService_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).GetService(ctx, req.(*GetServiceReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_ListServices_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(ListServicesReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).ListServices(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_ListServices_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).ListServices(ctx, req.(*ListServicesReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_UpdateService_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(UpdateServiceReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).UpdateService(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_UpdateService_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).UpdateService(ctx, req.(*UpdateServiceReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_DeleteService_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(DeleteServiceReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).DeleteService(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_DeleteService_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).DeleteService(ctx, req.(*DeleteServiceReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_GetEndpoints_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(GetEndpointsReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).GetEndpoints(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_GetEndpoints_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).GetEndpoints(ctx, req.(*GetEndpointsReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_AddClusterMember_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(AddClusterMemberReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).AddClusterMember(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_AddClusterMember_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).AddClusterMember(ctx, req.(*AddClusterMemberReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_RemoveClusterMember_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(RemoveClusterMemberReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(ControlPlaneServiceServer).RemoveClusterMember(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: ControlPlaneService_RemoveClusterMember_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(ControlPlaneServiceServer).RemoveClusterMember(ctx, req.(*RemoveClusterMemberReq))
	}
	return interceptor(ctx, in, info, handler)
}

func unaryControlPlaneHandler[Req any, Resp any](
	srv interface{},
	ctx context.Context,
	dec func(interface{}) error,
	interceptor grpc.UnaryServerInterceptor,
	fullMethod string,
	call func(ControlPlaneServiceServer, context.Context, *Req) (*Resp, error),
) (interface{}, error) {
	in := new(Req)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return call(srv.(ControlPlaneServiceServer), ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: fullMethod}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return call(srv.(ControlPlaneServiceServer), ctx, req.(*Req))
	}
	return interceptor(ctx, in, info, handler)
}

func _ControlPlaneService_CreateHPA_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_CreateHPA_FullMethodName, ControlPlaneServiceServer.CreateHPA)
}
func _ControlPlaneService_GetHPA_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_GetHPA_FullMethodName, ControlPlaneServiceServer.GetHPA)
}
func _ControlPlaneService_ListHPAs_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_ListHPAs_FullMethodName, ControlPlaneServiceServer.ListHPAs)
}
func _ControlPlaneService_UpdateHPA_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_UpdateHPA_FullMethodName, ControlPlaneServiceServer.UpdateHPA)
}
func _ControlPlaneService_DeleteHPA_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_DeleteHPA_FullMethodName, ControlPlaneServiceServer.DeleteHPA)
}
func _ControlPlaneService_CreateDaemonSet_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_CreateDaemonSet_FullMethodName, ControlPlaneServiceServer.CreateDaemonSet)
}
func _ControlPlaneService_GetDaemonSet_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_GetDaemonSet_FullMethodName, ControlPlaneServiceServer.GetDaemonSet)
}
func _ControlPlaneService_ListDaemonSets_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_ListDaemonSets_FullMethodName, ControlPlaneServiceServer.ListDaemonSets)
}
func _ControlPlaneService_UpdateDaemonSet_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_UpdateDaemonSet_FullMethodName, ControlPlaneServiceServer.UpdateDaemonSet)
}
func _ControlPlaneService_DeleteDaemonSet_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_DeleteDaemonSet_FullMethodName, ControlPlaneServiceServer.DeleteDaemonSet)
}
func _ControlPlaneService_CreateJob_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_CreateJob_FullMethodName, ControlPlaneServiceServer.CreateJob)
}
func _ControlPlaneService_GetJob_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_GetJob_FullMethodName, ControlPlaneServiceServer.GetJob)
}
func _ControlPlaneService_ListJobs_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_ListJobs_FullMethodName, ControlPlaneServiceServer.ListJobs)
}
func _ControlPlaneService_DeleteJob_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_DeleteJob_FullMethodName, ControlPlaneServiceServer.DeleteJob)
}
func _ControlPlaneService_CreateCronJob_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_CreateCronJob_FullMethodName, ControlPlaneServiceServer.CreateCronJob)
}
func _ControlPlaneService_GetCronJob_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_GetCronJob_FullMethodName, ControlPlaneServiceServer.GetCronJob)
}
func _ControlPlaneService_ListCronJobs_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_ListCronJobs_FullMethodName, ControlPlaneServiceServer.ListCronJobs)
}
func _ControlPlaneService_UpdateCronJob_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_UpdateCronJob_FullMethodName, ControlPlaneServiceServer.UpdateCronJob)
}
func _ControlPlaneService_SuspendCronJob_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_SuspendCronJob_FullMethodName, ControlPlaneServiceServer.SuspendCronJob)
}
func _ControlPlaneService_TriggerCronJob_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_TriggerCronJob_FullMethodName, ControlPlaneServiceServer.TriggerCronJob)
}
func _ControlPlaneService_DeleteCronJob_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_DeleteCronJob_FullMethodName, ControlPlaneServiceServer.DeleteCronJob)
}
func _ControlPlaneService_CreateStatefulSet_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_CreateStatefulSet_FullMethodName, ControlPlaneServiceServer.CreateStatefulSet)
}
func _ControlPlaneService_GetStatefulSet_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_GetStatefulSet_FullMethodName, ControlPlaneServiceServer.GetStatefulSet)
}
func _ControlPlaneService_ListStatefulSets_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_ListStatefulSets_FullMethodName, ControlPlaneServiceServer.ListStatefulSets)
}
func _ControlPlaneService_UpdateStatefulSet_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_UpdateStatefulSet_FullMethodName, ControlPlaneServiceServer.UpdateStatefulSet)
}
func _ControlPlaneService_ScaleStatefulSet_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_ScaleStatefulSet_FullMethodName, ControlPlaneServiceServer.ScaleStatefulSet)
}
func _ControlPlaneService_ForceDeleteStatefulSetPod_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_ForceDeleteStatefulSetPod_FullMethodName, ControlPlaneServiceServer.ForceDeleteStatefulSetPod)
}
func _ControlPlaneService_DeleteStatefulSet_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	return unaryControlPlaneHandler(srv, ctx, dec, interceptor, ControlPlaneService_DeleteStatefulSet_FullMethodName, ControlPlaneServiceServer.DeleteStatefulSet)
}

// ControlPlaneService_ServiceDesc 是 ControlPlaneService 的 gRPC 路由描述表。
// ServiceName 与方法名同 api/proto/v1/provisioner.proto 保持一致。
var ControlPlaneService_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "provisioner.v1.ControlPlaneService",
	HandlerType: (*ControlPlaneServiceServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "CreateContainer",
			Handler:    _ControlPlaneService_CreateContainer_Handler,
		},
		{
			MethodName: "GetContainer",
			Handler:    _ControlPlaneService_GetContainer_Handler,
		},
		{
			MethodName: "ListContainers",
			Handler:    _ControlPlaneService_ListContainers_Handler,
		},
		{
			MethodName: "StopContainer",
			Handler:    _ControlPlaneService_StopContainer_Handler,
		},
		{
			MethodName: "StartContainer",
			Handler:    _ControlPlaneService_StartContainer_Handler,
		},
		{
			MethodName: "DeleteContainer",
			Handler:    _ControlPlaneService_DeleteContainer_Handler,
		},
		{
			MethodName: "ListNodes",
			Handler:    _ControlPlaneService_ListNodes_Handler,
		},
		{
			MethodName: "DrainNode",
			Handler:    _ControlPlaneService_DrainNode_Handler,
		},
		{
			MethodName: "UncordonNode",
			Handler:    _ControlPlaneService_UncordonNode_Handler,
		},
		{
			MethodName: "ListEvents",
			Handler:    _ControlPlaneService_ListEvents_Handler,
		},
		{
			MethodName: "GetContainerStats",
			Handler:    _ControlPlaneService_GetContainerStats_Handler,
		},
		{
			MethodName: "GetClusterStatus",
			Handler:    _ControlPlaneService_GetClusterStatus_Handler,
		},
		{
			MethodName: "SetNodeTaints",
			Handler:    _ControlPlaneService_SetNodeTaints_Handler,
		},
		{
			MethodName: "CreateDeployment",
			Handler:    _ControlPlaneService_CreateDeployment_Handler,
		},
		{
			MethodName: "GetDeployment",
			Handler:    _ControlPlaneService_GetDeployment_Handler,
		},
		{
			MethodName: "ListDeployments",
			Handler:    _ControlPlaneService_ListDeployments_Handler,
		},
		{
			MethodName: "UpdateDeployment",
			Handler:    _ControlPlaneService_UpdateDeployment_Handler,
		},
		{
			MethodName: "ScaleDeployment",
			Handler:    _ControlPlaneService_ScaleDeployment_Handler,
		},
		{
			MethodName: "RollbackDeployment",
			Handler:    _ControlPlaneService_RollbackDeployment_Handler,
		},
		{
			MethodName: "PauseDeployment",
			Handler:    _ControlPlaneService_PauseDeployment_Handler,
		},
		{
			MethodName: "ResumeDeployment",
			Handler:    _ControlPlaneService_ResumeDeployment_Handler,
		},
		{
			MethodName: "DeleteDeployment",
			Handler:    _ControlPlaneService_DeleteDeployment_Handler,
		},
		{
			MethodName: "CreateNamespace",
			Handler:    _ControlPlaneService_CreateNamespace_Handler,
		},
		{
			MethodName: "GetNamespace",
			Handler:    _ControlPlaneService_GetNamespace_Handler,
		},
		{
			MethodName: "ListNamespaces",
			Handler:    _ControlPlaneService_ListNamespaces_Handler,
		},
		{
			MethodName: "UpdateNamespaceQuota",
			Handler:    _ControlPlaneService_UpdateNamespaceQuota_Handler,
		},
		{
			MethodName: "DeleteNamespace",
			Handler:    _ControlPlaneService_DeleteNamespace_Handler,
		},
		{
			MethodName: "ApplyRole",
			Handler:    _ControlPlaneService_ApplyRole_Handler,
		},
		{
			MethodName: "GetRole",
			Handler:    _ControlPlaneService_GetRole_Handler,
		},
		{
			MethodName: "ListRoles",
			Handler:    _ControlPlaneService_ListRoles_Handler,
		},
		{
			MethodName: "DeleteRole",
			Handler:    _ControlPlaneService_DeleteRole_Handler,
		},
		{
			MethodName: "ApplyRoleBinding",
			Handler:    _ControlPlaneService_ApplyRoleBinding_Handler,
		},
		{
			MethodName: "GetRoleBinding",
			Handler:    _ControlPlaneService_GetRoleBinding_Handler,
		},
		{
			MethodName: "ListRoleBindings",
			Handler:    _ControlPlaneService_ListRoleBindings_Handler,
		},
		{
			MethodName: "DeleteRoleBinding",
			Handler:    _ControlPlaneService_DeleteRoleBinding_Handler,
		},
		{
			MethodName: "CreateService",
			Handler:    _ControlPlaneService_CreateService_Handler,
		},
		{
			MethodName: "GetService",
			Handler:    _ControlPlaneService_GetService_Handler,
		},
		{
			MethodName: "ListServices",
			Handler:    _ControlPlaneService_ListServices_Handler,
		},
		{
			MethodName: "UpdateService",
			Handler:    _ControlPlaneService_UpdateService_Handler,
		},
		{
			MethodName: "DeleteService",
			Handler:    _ControlPlaneService_DeleteService_Handler,
		},
		{
			MethodName: "GetEndpoints",
			Handler:    _ControlPlaneService_GetEndpoints_Handler,
		},
		{
			MethodName: "AddClusterMember",
			Handler:    _ControlPlaneService_AddClusterMember_Handler,
		},
		{
			MethodName: "RemoveClusterMember",
			Handler:    _ControlPlaneService_RemoveClusterMember_Handler,
		},
		{MethodName: "CreateHPA", Handler: _ControlPlaneService_CreateHPA_Handler},
		{MethodName: "GetHPA", Handler: _ControlPlaneService_GetHPA_Handler},
		{MethodName: "ListHPAs", Handler: _ControlPlaneService_ListHPAs_Handler},
		{MethodName: "UpdateHPA", Handler: _ControlPlaneService_UpdateHPA_Handler},
		{MethodName: "DeleteHPA", Handler: _ControlPlaneService_DeleteHPA_Handler},
		{MethodName: "CreateDaemonSet", Handler: _ControlPlaneService_CreateDaemonSet_Handler},
		{MethodName: "GetDaemonSet", Handler: _ControlPlaneService_GetDaemonSet_Handler},
		{MethodName: "ListDaemonSets", Handler: _ControlPlaneService_ListDaemonSets_Handler},
		{MethodName: "UpdateDaemonSet", Handler: _ControlPlaneService_UpdateDaemonSet_Handler},
		{MethodName: "DeleteDaemonSet", Handler: _ControlPlaneService_DeleteDaemonSet_Handler},
		{MethodName: "CreateJob", Handler: _ControlPlaneService_CreateJob_Handler},
		{MethodName: "GetJob", Handler: _ControlPlaneService_GetJob_Handler},
		{MethodName: "ListJobs", Handler: _ControlPlaneService_ListJobs_Handler},
		{MethodName: "DeleteJob", Handler: _ControlPlaneService_DeleteJob_Handler},
		{MethodName: "CreateCronJob", Handler: _ControlPlaneService_CreateCronJob_Handler},
		{MethodName: "GetCronJob", Handler: _ControlPlaneService_GetCronJob_Handler},
		{MethodName: "ListCronJobs", Handler: _ControlPlaneService_ListCronJobs_Handler},
		{MethodName: "UpdateCronJob", Handler: _ControlPlaneService_UpdateCronJob_Handler},
		{MethodName: "SuspendCronJob", Handler: _ControlPlaneService_SuspendCronJob_Handler},
		{MethodName: "TriggerCronJob", Handler: _ControlPlaneService_TriggerCronJob_Handler},
		{MethodName: "DeleteCronJob", Handler: _ControlPlaneService_DeleteCronJob_Handler},
		{MethodName: "CreateStatefulSet", Handler: _ControlPlaneService_CreateStatefulSet_Handler},
		{MethodName: "GetStatefulSet", Handler: _ControlPlaneService_GetStatefulSet_Handler},
		{MethodName: "ListStatefulSets", Handler: _ControlPlaneService_ListStatefulSets_Handler},
		{MethodName: "UpdateStatefulSet", Handler: _ControlPlaneService_UpdateStatefulSet_Handler},
		{MethodName: "ScaleStatefulSet", Handler: _ControlPlaneService_ScaleStatefulSet_Handler},
		{MethodName: "ForceDeleteStatefulSetPod", Handler: _ControlPlaneService_ForceDeleteStatefulSetPod_Handler},
		{MethodName: "DeleteStatefulSet", Handler: _ControlPlaneService_DeleteStatefulSet_Handler},
	},
	Streams: []grpc.StreamDesc{
		{
			StreamName:    "StreamContainerLogs",
			Handler:       _ControlPlaneService_StreamContainerLogs_Handler,
			ServerStreams: true,
		},
		{
			StreamName:    "StreamEvents",
			Handler:       _ControlPlaneService_StreamEvents_Handler,
			ServerStreams: true,
		},
		{
			StreamName:    "ExecContainer",
			Handler:       _ControlPlaneService_ExecContainer_Handler,
			ClientStreams: true,
			ServerStreams: true,
		},
	},
	Metadata: "api/proto/v1/provisioner.proto",
}

// AgentControlServiceClient 定义 Node Agent 调用控制面的注册、心跳与下线客户端接口。
type AgentControlServiceClient interface {
	RegisterNode(ctx context.Context, in *RegisterNodeReq, opts ...grpc.CallOption) (*RegisterNodeResp, error)
	Heartbeat(ctx context.Context, in *HeartbeatReq, opts ...grpc.CallOption) (*HeartbeatResp, error)
	DeregisterNode(ctx context.Context, in *DeregisterNodeReq, opts ...grpc.CallOption) (*DeregisterNodeResp, error)
}

type agentControlServiceClient struct {
	cc grpc.ClientConnInterface
}

// NewAgentControlServiceClient 基于已有 gRPC 连接构造 AgentControlService 客户端。
func NewAgentControlServiceClient(cc grpc.ClientConnInterface) AgentControlServiceClient {
	return &agentControlServiceClient{cc: cc}
}

func (c *agentControlServiceClient) RegisterNode(ctx context.Context, in *RegisterNodeReq, opts ...grpc.CallOption) (*RegisterNodeResp, error) {
	out := new(RegisterNodeResp)
	if err := c.cc.Invoke(ctx, AgentControlService_RegisterNode_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *agentControlServiceClient) Heartbeat(ctx context.Context, in *HeartbeatReq, opts ...grpc.CallOption) (*HeartbeatResp, error) {
	out := new(HeartbeatResp)
	if err := c.cc.Invoke(ctx, AgentControlService_Heartbeat_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *agentControlServiceClient) DeregisterNode(ctx context.Context, in *DeregisterNodeReq, opts ...grpc.CallOption) (*DeregisterNodeResp, error) {
	out := new(DeregisterNodeResp)
	if err := c.cc.Invoke(ctx, AgentControlService_DeregisterNode_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

// AgentControlServiceServer 定义控制面承接节点 Agent 通信的 RPC 接口。
type AgentControlServiceServer interface {
	RegisterNode(context.Context, *RegisterNodeReq) (*RegisterNodeResp, error)
	Heartbeat(context.Context, *HeartbeatReq) (*HeartbeatResp, error)
	DeregisterNode(context.Context, *DeregisterNodeReq) (*DeregisterNodeResp, error)
}

// RegisterAgentControlServiceServer 将 AgentControlService 实现注册到 gRPC Server。
func RegisterAgentControlServiceServer(s grpc.ServiceRegistrar, srv AgentControlServiceServer) {
	s.RegisterService(&AgentControlService_ServiceDesc, srv)
}

func _AgentControlService_RegisterNode_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(RegisterNodeReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(AgentControlServiceServer).RegisterNode(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: AgentControlService_RegisterNode_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(AgentControlServiceServer).RegisterNode(ctx, req.(*RegisterNodeReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _AgentControlService_Heartbeat_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(HeartbeatReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(AgentControlServiceServer).Heartbeat(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: AgentControlService_Heartbeat_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(AgentControlServiceServer).Heartbeat(ctx, req.(*HeartbeatReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _AgentControlService_DeregisterNode_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(DeregisterNodeReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(AgentControlServiceServer).DeregisterNode(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: AgentControlService_DeregisterNode_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(AgentControlServiceServer).DeregisterNode(ctx, req.(*DeregisterNodeReq))
	}
	return interceptor(ctx, in, info, handler)
}

// AgentControlService_ServiceDesc 是 AgentControlService 的 gRPC 路由描述表。
var AgentControlService_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "provisioner.v1.AgentControlService",
	HandlerType: (*AgentControlServiceServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "RegisterNode",
			Handler:    _AgentControlService_RegisterNode_Handler,
		},
		{
			MethodName: "Heartbeat",
			Handler:    _AgentControlService_Heartbeat_Handler,
		},
		{
			MethodName: "DeregisterNode",
			Handler:    _AgentControlService_DeregisterNode_Handler,
		},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "api/proto/v1/provisioner.proto",
}

// NodeAgentServiceClient 定义控制面主动调用节点 Agent 的客户端接口。
type NodeAgentServiceClient interface {
	DispatchContainer(ctx context.Context, in *DispatchReq, opts ...grpc.CallOption) (*AckResp, error)
	StopContainer(ctx context.Context, in *StopReq, opts ...grpc.CallOption) (*AckResp, error)
	StreamLogs(ctx context.Context, in *StreamLogsReq, opts ...grpc.CallOption) (NodeAgentService_StreamLogsClient, error)
	Exec(ctx context.Context, opts ...grpc.CallOption) (NodeAgentService_ExecClient, error)
	GetStats(ctx context.Context, in *GetStatsReq, opts ...grpc.CallOption) (*GetStatsResp, error)
}

type nodeAgentServiceClient struct {
	cc grpc.ClientConnInterface
}

// NewNodeAgentServiceClient 基于已有 gRPC 连接构造 NodeAgentService 客户端。
func NewNodeAgentServiceClient(cc grpc.ClientConnInterface) NodeAgentServiceClient {
	return &nodeAgentServiceClient{cc: cc}
}

func (c *nodeAgentServiceClient) DispatchContainer(ctx context.Context, in *DispatchReq, opts ...grpc.CallOption) (*AckResp, error) {
	out := new(AckResp)
	if err := c.cc.Invoke(ctx, NodeAgentService_DispatchContainer_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeAgentServiceClient) StopContainer(ctx context.Context, in *StopReq, opts ...grpc.CallOption) (*AckResp, error) {
	out := new(AckResp)
	if err := c.cc.Invoke(ctx, NodeAgentService_StopContainer_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *nodeAgentServiceClient) StreamLogs(ctx context.Context, in *StreamLogsReq, opts ...grpc.CallOption) (NodeAgentService_StreamLogsClient, error) {
	stream, err := c.cc.NewStream(ctx, &NodeAgentService_ServiceDesc.Streams[0], NodeAgentService_StreamLogs_FullMethodName, opts...)
	if err != nil {
		return nil, err
	}
	x := &nodeAgentServiceStreamLogsClient{stream}
	if err := x.ClientStream.SendMsg(in); err != nil {
		return nil, err
	}
	// 服务端流式 RPC 发送完请求参数后立即半关闭，便于服务端感知输入结束。
	if err := x.ClientStream.CloseSend(); err != nil {
		return nil, err
	}
	return x, nil
}

// NodeAgentService_StreamLogsClient 封装节点 Agent 日志流接收端。
type NodeAgentService_StreamLogsClient interface {
	Recv() (*LogEntry, error)
	grpc.ClientStream
}

type nodeAgentServiceStreamLogsClient struct {
	grpc.ClientStream
}

func (x *nodeAgentServiceStreamLogsClient) Recv() (*LogEntry, error) {
	m := new(LogEntry)
	if err := x.ClientStream.RecvMsg(m); err != nil {
		return nil, err
	}
	return m, nil
}

func (c *nodeAgentServiceClient) Exec(ctx context.Context, opts ...grpc.CallOption) (NodeAgentService_ExecClient, error) {
	// 双向流不得在建流时 CloseSend，调用方需持续发送 Init、stdin 与 Resize 帧。
	stream, err := c.cc.NewStream(ctx, &NodeAgentService_ServiceDesc.Streams[1], NodeAgentService_Exec_FullMethodName, opts...)
	if err != nil {
		return nil, err
	}
	return &nodeAgentServiceExecClient{stream}, nil
}

// NodeAgentService_ExecClient 封装节点 Agent 双向流式 Exec 客户端读写通道。
type NodeAgentService_ExecClient interface {
	Send(*ExecFrame) error
	Recv() (*ExecFrame, error)
	grpc.ClientStream
}

type nodeAgentServiceExecClient struct {
	grpc.ClientStream
}

func (x *nodeAgentServiceExecClient) Send(m *ExecFrame) error {
	return x.ClientStream.SendMsg(m)
}

func (x *nodeAgentServiceExecClient) Recv() (*ExecFrame, error) {
	m := new(ExecFrame)
	if err := x.ClientStream.RecvMsg(m); err != nil {
		return nil, err
	}
	return m, nil
}

func (c *nodeAgentServiceClient) GetStats(ctx context.Context, in *GetStatsReq, opts ...grpc.CallOption) (*GetStatsResp, error) {
	out := new(GetStatsResp)
	if err := c.cc.Invoke(ctx, NodeAgentService_GetStats_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

// NodeAgentServiceServer 定义节点 Agent 服务端必须实现的 RPC 接口。
type NodeAgentServiceServer interface {
	DispatchContainer(context.Context, *DispatchReq) (*AckResp, error)
	StopContainer(context.Context, *StopReq) (*AckResp, error)
	StreamLogs(*StreamLogsReq, NodeAgentService_StreamLogsServer) error
	Exec(NodeAgentService_ExecServer) error
	GetStats(context.Context, *GetStatsReq) (*GetStatsResp, error)
}

// RegisterNodeAgentServiceServer 将 NodeAgentService 实现注册到 gRPC Server。
func RegisterNodeAgentServiceServer(s grpc.ServiceRegistrar, srv NodeAgentServiceServer) {
	s.RegisterService(&NodeAgentService_ServiceDesc, srv)
}

// NodeAgentService_StreamLogsServer 封装节点 Agent 日志流发送端。
type NodeAgentService_StreamLogsServer interface {
	Send(*LogEntry) error
	grpc.ServerStream
}

type nodeAgentServiceStreamLogsServer struct {
	grpc.ServerStream
}

func (x *nodeAgentServiceStreamLogsServer) Send(m *LogEntry) error {
	return x.ServerStream.SendMsg(m)
}

// NodeAgentService_ExecServer 封装节点 Agent 双向流式 Exec 服务端读写通道。
type NodeAgentService_ExecServer interface {
	Send(*ExecFrame) error
	Recv() (*ExecFrame, error)
	grpc.ServerStream
}

type nodeAgentServiceExecServer struct {
	grpc.ServerStream
}

func (x *nodeAgentServiceExecServer) Send(m *ExecFrame) error {
	return x.ServerStream.SendMsg(m)
}

func (x *nodeAgentServiceExecServer) Recv() (*ExecFrame, error) {
	m := new(ExecFrame)
	if err := x.ServerStream.RecvMsg(m); err != nil {
		return nil, err
	}
	return m, nil
}

func _NodeAgentService_DispatchContainer_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(DispatchReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeAgentServiceServer).DispatchContainer(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: NodeAgentService_DispatchContainer_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeAgentServiceServer).DispatchContainer(ctx, req.(*DispatchReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _NodeAgentService_StopContainer_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(StopReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeAgentServiceServer).StopContainer(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: NodeAgentService_StopContainer_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeAgentServiceServer).StopContainer(ctx, req.(*StopReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _NodeAgentService_StreamLogs_Handler(srv interface{}, stream grpc.ServerStream) error {
	m := new(StreamLogsReq)
	if err := stream.RecvMsg(m); err != nil {
		return err
	}
	return srv.(NodeAgentServiceServer).StreamLogs(m, &nodeAgentServiceStreamLogsServer{stream})
}

// _NodeAgentService_Exec_Handler 不预读首帧，将握手校验（首帧必含 Init）留给节点 Agent 实现统一处理。
func _NodeAgentService_Exec_Handler(srv interface{}, stream grpc.ServerStream) error {
	return srv.(NodeAgentServiceServer).Exec(&nodeAgentServiceExecServer{stream})
}

func _NodeAgentService_GetStats_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(GetStatsReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(NodeAgentServiceServer).GetStats(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: NodeAgentService_GetStats_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(NodeAgentServiceServer).GetStats(ctx, req.(*GetStatsReq))
	}
	return interceptor(ctx, in, info, handler)
}

// NodeAgentService_ServiceDesc 是 NodeAgentService 的 gRPC 路由描述表。
var NodeAgentService_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "provisioner.v1.NodeAgentService",
	HandlerType: (*NodeAgentServiceServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "DispatchContainer",
			Handler:    _NodeAgentService_DispatchContainer_Handler,
		},
		{
			MethodName: "StopContainer",
			Handler:    _NodeAgentService_StopContainer_Handler,
		},
		{
			MethodName: "GetStats",
			Handler:    _NodeAgentService_GetStats_Handler,
		},
	},
	Streams: []grpc.StreamDesc{
		{
			StreamName:    "StreamLogs",
			Handler:       _NodeAgentService_StreamLogs_Handler,
			ServerStreams: true,
		},
		{
			StreamName:    "Exec",
			Handler:       _NodeAgentService_Exec_Handler,
			ClientStreams: true,
			ServerStreams: true,
		},
	},
	Metadata: "api/proto/v1/provisioner.proto",
}

// RaftServiceClient 定义控制面 Raft 节点间共识复制与快照传输客户端接口。
type RaftServiceClient interface {
	RequestVote(ctx context.Context, in *RequestVoteReq, opts ...grpc.CallOption) (*RequestVoteResp, error)
	AppendEntries(ctx context.Context, in *AppendEntriesReq, opts ...grpc.CallOption) (*AppendEntriesResp, error)
	InstallSnapshot(ctx context.Context, in *InstallSnapshotReq, opts ...grpc.CallOption) (*InstallSnapshotResp, error)
}

type raftServiceClient struct {
	cc grpc.ClientConnInterface
}

// NewRaftServiceClient 基于已有 gRPC 连接构造 RaftService 客户端。
func NewRaftServiceClient(cc grpc.ClientConnInterface) RaftServiceClient {
	return &raftServiceClient{cc: cc}
}

func (c *raftServiceClient) RequestVote(ctx context.Context, in *RequestVoteReq, opts ...grpc.CallOption) (*RequestVoteResp, error) {
	out := new(RequestVoteResp)
	if err := c.cc.Invoke(ctx, RaftService_RequestVote_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *raftServiceClient) AppendEntries(ctx context.Context, in *AppendEntriesReq, opts ...grpc.CallOption) (*AppendEntriesResp, error) {
	out := new(AppendEntriesResp)
	if err := c.cc.Invoke(ctx, RaftService_AppendEntries_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *raftServiceClient) InstallSnapshot(ctx context.Context, in *InstallSnapshotReq, opts ...grpc.CallOption) (*InstallSnapshotResp, error) {
	out := new(InstallSnapshotResp)
	if err := c.cc.Invoke(ctx, RaftService_InstallSnapshot_FullMethodName, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

// RaftServiceServer 定义控制面节点承接 Raft 内部共识 RPC 的接口。
type RaftServiceServer interface {
	RequestVote(context.Context, *RequestVoteReq) (*RequestVoteResp, error)
	AppendEntries(context.Context, *AppendEntriesReq) (*AppendEntriesResp, error)
	InstallSnapshot(context.Context, *InstallSnapshotReq) (*InstallSnapshotResp, error)
}

// RegisterRaftServiceServer 将 RaftService 实现注册到 gRPC Server。
func RegisterRaftServiceServer(s grpc.ServiceRegistrar, srv RaftServiceServer) {
	s.RegisterService(&RaftService_ServiceDesc, srv)
}

func _RaftService_RequestVote_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(RequestVoteReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RaftServiceServer).RequestVote(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: RaftService_RequestVote_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RaftServiceServer).RequestVote(ctx, req.(*RequestVoteReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _RaftService_AppendEntries_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(AppendEntriesReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RaftServiceServer).AppendEntries(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: RaftService_AppendEntries_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RaftServiceServer).AppendEntries(ctx, req.(*AppendEntriesReq))
	}
	return interceptor(ctx, in, info, handler)
}

func _RaftService_InstallSnapshot_Handler(srv interface{}, ctx context.Context, dec func(interface{}) error, interceptor grpc.UnaryServerInterceptor) (interface{}, error) {
	in := new(InstallSnapshotReq)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RaftServiceServer).InstallSnapshot(ctx, in)
	}
	info := &grpc.UnaryServerInfo{
		Server:     srv,
		FullMethod: RaftService_InstallSnapshot_FullMethodName,
	}
	handler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return srv.(RaftServiceServer).InstallSnapshot(ctx, req.(*InstallSnapshotReq))
	}
	return interceptor(ctx, in, info, handler)
}

// RaftService_ServiceDesc 是 RaftService 的 gRPC 路由描述表。
var RaftService_ServiceDesc = grpc.ServiceDesc{
	ServiceName: "provisioner.v1.RaftService",
	HandlerType: (*RaftServiceServer)(nil),
	Methods: []grpc.MethodDesc{
		{
			MethodName: "RequestVote",
			Handler:    _RaftService_RequestVote_Handler,
		},
		{
			MethodName: "AppendEntries",
			Handler:    _RaftService_AppendEntries_Handler,
		},
		{
			MethodName: "InstallSnapshot",
			Handler:    _RaftService_InstallSnapshot_Handler,
		},
	},
	Streams:  []grpc.StreamDesc{},
	Metadata: "api/proto/v1/provisioner.proto",
}
