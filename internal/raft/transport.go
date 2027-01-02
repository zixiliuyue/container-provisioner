package raft

import (
	"context"
	"sync"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"google.golang.org/grpc"
)

// Transport 抽象节点间 Raft RPC 传输能力，默认由 GRPCTransport 实现，测试可注入分区/丢包包装器。
type Transport interface {
	RequestVote(ctx context.Context, peer Peer, req *apiv1.RequestVoteReq) (*apiv1.RequestVoteResp, error)
	AppendEntries(ctx context.Context, peer Peer, req *apiv1.AppendEntriesReq) (*apiv1.AppendEntriesResp, error)
	InstallSnapshot(ctx context.Context, peer Peer, req *apiv1.InstallSnapshotReq) (*apiv1.InstallSnapshotResp, error)
	Close() error
}

// GRPCTransport 复用 api/v1.Dial 与 RaftServiceClient 维护按 Peer 复用的长连接池。
// 内部 mu 仅保护连接映射读写，绝不在执行网络 RPC 时持有。
type GRPCTransport struct {
	mu       sync.Mutex
	dialOpts []grpc.DialOption
	conns    map[string]*grpc.ClientConn
	clients  map[string]apiv1.RaftServiceClient
	closed   bool
}

// NewGRPCTransport 构造默认 gRPC Raft 传输层；调用方需通过 dialOpts 显式传入 TLS 或测试凭据。
func NewGRPCTransport(dialOpts []grpc.DialOption) *GRPCTransport {
	optsCopy := make([]grpc.DialOption, len(dialOpts))
	copy(optsCopy, dialOpts)
	return &GRPCTransport{
		dialOpts: optsCopy,
		conns:    make(map[string]*grpc.ClientConn),
		clients:  make(map[string]apiv1.RaftServiceClient),
	}
}

func (t *GRPCTransport) getClient(peer Peer) (apiv1.RaftServiceClient, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return nil, ErrStopped
	}
	if cli, ok := t.clients[peer.ID]; ok {
		return cli, nil
	}
	// api/v1.Dial 采用非阻塞建连，网络波动或对端重启后由 gRPC 内部状态机自动重连。
	conn, err := apiv1.Dial(context.Background(), peer.Address, t.dialOpts...)
	if err != nil {
		return nil, err
	}
	cli := apiv1.NewRaftServiceClient(conn)
	t.conns[peer.ID] = conn
	t.clients[peer.ID] = cli
	return cli, nil
}

// RequestVote 向指定成员发送预投票或正式拉票 RPC。
func (t *GRPCTransport) RequestVote(ctx context.Context, peer Peer, req *apiv1.RequestVoteReq) (*apiv1.RequestVoteResp, error) {
	cli, err := t.getClient(peer)
	if err != nil {
		return nil, err
	}
	return cli.RequestVote(ctx, req)
}

// AppendEntries 向指定成员发送日志复制或心跳保活 RPC。
func (t *GRPCTransport) AppendEntries(ctx context.Context, peer Peer, req *apiv1.AppendEntriesReq) (*apiv1.AppendEntriesResp, error) {
	cli, err := t.getClient(peer)
	if err != nil {
		return nil, err
	}
	return cli.AppendEntries(ctx, req)
}

// InstallSnapshot 向指定成员发送单块状态机快照 RPC。
func (t *GRPCTransport) InstallSnapshot(ctx context.Context, peer Peer, req *apiv1.InstallSnapshotReq) (*apiv1.InstallSnapshotResp, error) {
	cli, err := t.getClient(peer)
	if err != nil {
		return nil, err
	}
	return cli.InstallSnapshot(ctx, req)
}

// Close 幂等关闭连接池中全部 gRPC 客户端连接，释放底层 HTTP/2 传输与 goroutine。
func (t *GRPCTransport) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	conns := make([]*grpc.ClientConn, 0, len(t.conns))
	for _, conn := range t.conns {
		conns = append(conns, conn)
	}
	t.conns = make(map[string]*grpc.ClientConn)
	t.clients = make(map[string]apiv1.RaftServiceClient)
	t.mu.Unlock()

	var firstErr error
	for _, conn := range conns {
		if err := conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
