package controlplane

import (
	"context"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// 本文件仅提供 Phase 11 新增 ControlPlaneService RPC 的编译期占位桩（codes.Unimplemented），
// 保证在 Wave 2 控制器与业务 handler 落地前全仓所有包均可完整编译通过。

func (s *Server) CreateHPA(context.Context, *apiv1.CreateHPAReq) (*apiv1.HPAResp, error) {
	return nil, status.Error(codes.Unimplemented, "CreateHPA not implemented yet")
}

func (s *Server) GetHPA(context.Context, *apiv1.GetHPAReq) (*apiv1.HPAResp, error) {
	return nil, status.Error(codes.Unimplemented, "GetHPA not implemented yet")
}

func (s *Server) ListHPAs(context.Context, *apiv1.ListHPAsReq) (*apiv1.ListHPAsResp, error) {
	return nil, status.Error(codes.Unimplemented, "ListHPAs not implemented yet")
}

func (s *Server) UpdateHPA(context.Context, *apiv1.UpdateHPAReq) (*apiv1.HPAResp, error) {
	return nil, status.Error(codes.Unimplemented, "UpdateHPA not implemented yet")
}

func (s *Server) DeleteHPA(context.Context, *apiv1.DeleteHPAReq) (*apiv1.HPAResp, error) {
	return nil, status.Error(codes.Unimplemented, "DeleteHPA not implemented yet")
}

func (s *Server) CreateDaemonSet(context.Context, *apiv1.CreateDaemonSetReq) (*apiv1.DaemonSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "CreateDaemonSet not implemented yet")
}

func (s *Server) GetDaemonSet(context.Context, *apiv1.GetDaemonSetReq) (*apiv1.DaemonSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "GetDaemonSet not implemented yet")
}

func (s *Server) ListDaemonSets(context.Context, *apiv1.ListDaemonSetsReq) (*apiv1.ListDaemonSetsResp, error) {
	return nil, status.Error(codes.Unimplemented, "ListDaemonSets not implemented yet")
}

func (s *Server) UpdateDaemonSet(context.Context, *apiv1.UpdateDaemonSetReq) (*apiv1.DaemonSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "UpdateDaemonSet not implemented yet")
}

func (s *Server) DeleteDaemonSet(context.Context, *apiv1.DeleteDaemonSetReq) (*apiv1.DaemonSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "DeleteDaemonSet not implemented yet")
}

func (s *Server) CreateJob(context.Context, *apiv1.CreateJobReq) (*apiv1.JobResp, error) {
	return nil, status.Error(codes.Unimplemented, "CreateJob not implemented yet")
}

func (s *Server) GetJob(context.Context, *apiv1.GetJobReq) (*apiv1.JobResp, error) {
	return nil, status.Error(codes.Unimplemented, "GetJob not implemented yet")
}

func (s *Server) ListJobs(context.Context, *apiv1.ListJobsReq) (*apiv1.ListJobsResp, error) {
	return nil, status.Error(codes.Unimplemented, "ListJobs not implemented yet")
}

func (s *Server) DeleteJob(context.Context, *apiv1.DeleteJobReq) (*apiv1.JobResp, error) {
	return nil, status.Error(codes.Unimplemented, "DeleteJob not implemented yet")
}

func (s *Server) CreateCronJob(context.Context, *apiv1.CreateCronJobReq) (*apiv1.CronJobResp, error) {
	return nil, status.Error(codes.Unimplemented, "CreateCronJob not implemented yet")
}

func (s *Server) GetCronJob(context.Context, *apiv1.GetCronJobReq) (*apiv1.CronJobResp, error) {
	return nil, status.Error(codes.Unimplemented, "GetCronJob not implemented yet")
}

func (s *Server) ListCronJobs(context.Context, *apiv1.ListCronJobsReq) (*apiv1.ListCronJobsResp, error) {
	return nil, status.Error(codes.Unimplemented, "ListCronJobs not implemented yet")
}

func (s *Server) UpdateCronJob(context.Context, *apiv1.UpdateCronJobReq) (*apiv1.CronJobResp, error) {
	return nil, status.Error(codes.Unimplemented, "UpdateCronJob not implemented yet")
}

func (s *Server) SuspendCronJob(context.Context, *apiv1.SuspendCronJobReq) (*apiv1.CronJobResp, error) {
	return nil, status.Error(codes.Unimplemented, "SuspendCronJob not implemented yet")
}

func (s *Server) TriggerCronJob(context.Context, *apiv1.TriggerCronJobReq) (*apiv1.JobResp, error) {
	return nil, status.Error(codes.Unimplemented, "TriggerCronJob not implemented yet")
}

func (s *Server) DeleteCronJob(context.Context, *apiv1.DeleteCronJobReq) (*apiv1.CronJobResp, error) {
	return nil, status.Error(codes.Unimplemented, "DeleteCronJob not implemented yet")
}

func (s *Server) CreateStatefulSet(context.Context, *apiv1.CreateStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "CreateStatefulSet not implemented yet")
}

func (s *Server) GetStatefulSet(context.Context, *apiv1.GetStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "GetStatefulSet not implemented yet")
}

func (s *Server) ListStatefulSets(context.Context, *apiv1.ListStatefulSetsReq) (*apiv1.ListStatefulSetsResp, error) {
	return nil, status.Error(codes.Unimplemented, "ListStatefulSets not implemented yet")
}

func (s *Server) UpdateStatefulSet(context.Context, *apiv1.UpdateStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "UpdateStatefulSet not implemented yet")
}

func (s *Server) ScaleStatefulSet(context.Context, *apiv1.ScaleStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "ScaleStatefulSet not implemented yet")
}

func (s *Server) ForceDeleteStatefulSetPod(context.Context, *apiv1.ForceDeleteStatefulSetPodReq) (*apiv1.ContainerResp, error) {
	return nil, status.Error(codes.Unimplemented, "ForceDeleteStatefulSetPod not implemented yet")
}

func (s *Server) DeleteStatefulSet(context.Context, *apiv1.DeleteStatefulSetReq) (*apiv1.StatefulSetResp, error) {
	return nil, status.Error(codes.Unimplemented, "DeleteStatefulSet not implemented yet")
}
