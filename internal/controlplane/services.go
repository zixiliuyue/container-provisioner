package controlplane

import (
	"context"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// 本文件在 Task 9.2a 阶段仅提供 ControlPlaneServiceServer 新增 Service/Endpoints 接口的编译占位桩，
// 保证整个仓库可编译通过，具体控制面业务逻辑与 Endpoints 对账将由 Track 9-ControlPlane 补齐实现。

// CreateService 占位实现，等待控制面 Service 管理逻辑合入后替换。
func (s *Server) CreateService(context.Context, *apiv1.CreateServiceReq) (*apiv1.ServiceResp, error) {
	return nil, status.Error(codes.Unimplemented, "CreateService not implemented")
}

// GetService 占位实现，等待控制面 Service 查询逻辑合入后替换。
func (s *Server) GetService(context.Context, *apiv1.GetServiceReq) (*apiv1.ServiceResp, error) {
	return nil, status.Error(codes.Unimplemented, "GetService not implemented")
}

// ListServices 占位实现，等待控制面 Service 列表逻辑合入后替换。
func (s *Server) ListServices(context.Context, *apiv1.ListServicesReq) (*apiv1.ListServicesResp, error) {
	return nil, status.Error(codes.Unimplemented, "ListServices not implemented")
}

// UpdateService 占位实现，等待控制面 Service 更新逻辑合入后替换。
func (s *Server) UpdateService(context.Context, *apiv1.UpdateServiceReq) (*apiv1.ServiceResp, error) {
	return nil, status.Error(codes.Unimplemented, "UpdateService not implemented")
}

// DeleteService 占位实现，等待控制面 Service 删除逻辑合入后替换。
func (s *Server) DeleteService(context.Context, *apiv1.DeleteServiceReq) (*apiv1.ServiceResp, error) {
	return nil, status.Error(codes.Unimplemented, "DeleteService not implemented")
}

// GetEndpoints 占位实现，等待控制面 Endpoints 查询逻辑合入后替换。
func (s *Server) GetEndpoints(context.Context, *apiv1.GetEndpointsReq) (*apiv1.EndpointsResp, error) {
	return nil, status.Error(codes.Unimplemented, "GetEndpoints not implemented")
}
