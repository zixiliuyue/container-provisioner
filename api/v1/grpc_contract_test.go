package apiv1_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

const testBufSize = 1024 * 1024

type stubControlPlaneServer struct {
	createFn func(context.Context, *apiv1.CreateContainerReq) (*apiv1.CreateContainerResp, error)
	streamFn func(*apiv1.StreamLogsReq, apiv1.ControlPlaneService_StreamContainerLogsServer) error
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
