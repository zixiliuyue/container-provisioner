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
