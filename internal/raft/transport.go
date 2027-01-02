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
	// EvictPeer 摘除并关闭指定成员的缓存连接，供成员移除或地址变更时释放过期通道。
	EvictPeer(peerID string)
	// ResetConns 清空并关闭全部缓存连接但不永久关闭传输层，供 TLS 证书轮换等场景触发按需重拨。
	ResetConns() error
	Close() error
}

// GRPCTransport 复用 api/v1.Dial 与 RaftServiceClient 维护按 Peer 复用的长连接池。
// 内部 mu 仅保护连接映射读写，绝不在执行网络 RPC 或关闭 ClientConn 时持有。
type GRPCTransport struct {
	mu       sync.Mutex
	dialOpts []grpc.DialOption
	conns    map[string]*grpc.ClientConn
	clients  map[string]apiv1.RaftServiceClient
	addrs    map[string]string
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
		addrs:    make(map[string]string),
	}
}

func (t *GRPCTransport) getClient(peer Peer) (apiv1.RaftServiceClient, error) {
	var oldConn *grpc.ClientConn
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil, ErrStopped
	}
	if cli, ok := t.clients[peer.ID]; ok {
		// 缓存地址为空时不复用潜在过期连接，强制按当前目标地址重拨。
		if t.addrs[peer.ID] != "" && t.addrs[peer.ID] == peer.Address {
			t.mu.Unlock()
			return cli, nil
		}
		// 同一 NodeID 变更地址重入集群时，先摘除旧连接并在锁外关闭，防止继续向旧地址发包或持锁阻塞。
		oldConn = t.conns[peer.ID]
		delete(t.conns, peer.ID)
		delete(t.clients, peer.ID)
		delete(t.addrs, peer.ID)
	}
	t.mu.Unlock()

	if oldConn != nil {
		_ = oldConn.Close()
	}

	// api/v1.Dial 采用非阻塞建连，网络波动或对端重启后由 gRPC 内部状态机自动重连。
	conn, err := apiv1.Dial(context.Background(), peer.Address, t.dialOpts...)
	if err != nil {
		return nil, err
	}
	cli := apiv1.NewRaftServiceClient(conn)

	var staleConn *grpc.ClientConn
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		_ = conn.Close()
		return nil, ErrStopped
	}
	if existingCli, ok := t.clients[peer.ID]; ok {
		if t.addrs[peer.ID] == peer.Address {
			t.mu.Unlock()
			_ = conn.Close()
			return existingCli, nil
		}
		staleConn = t.conns[peer.ID]
	}
	t.conns[peer.ID] = conn
	t.clients[peer.ID] = cli
	t.addrs[peer.ID] = peer.Address
	t.mu.Unlock()

	if staleConn != nil {
		_ = staleConn.Close()
	}
	return cli, nil
}

// RequestVote 向指定成员发送预投票或正式拉票 RPC。
func (t *GRPCTransport) RequestVote(ctx context.Context, peer Peer, req *apiv1.RequestVoteReq) (*apiv1.RequestVoteResp, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cli, err := t.getClient(peer)
	if err != nil {
		return nil, err
	}
	return cli.RequestVote(ctx, req)
}

// AppendEntries 向指定成员发送日志复制或心跳保活 RPC。
func (t *GRPCTransport) AppendEntries(ctx context.Context, peer Peer, req *apiv1.AppendEntriesReq) (*apiv1.AppendEntriesResp, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cli, err := t.getClient(peer)
	if err != nil {
		return nil, err
	}
	return cli.AppendEntries(ctx, req)
}

// InstallSnapshot 向指定成员发送单块状态机快照 RPC。
func (t *GRPCTransport) InstallSnapshot(ctx context.Context, peer Peer, req *apiv1.InstallSnapshotReq) (*apiv1.InstallSnapshotResp, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cli, err := t.getClient(peer)
	if err != nil {
		return nil, err
	}
	return cli.InstallSnapshot(ctx, req)
}

// EvictPeer 仅在互斥锁内交换删除目标连接映射，并在释放锁后关闭底层连接避免阻塞其他 RPC 查表。
func (t *GRPCTransport) EvictPeer(peerID string) {
	t.mu.Lock()
	conn := t.conns[peerID]
	delete(t.conns, peerID)
	delete(t.clients, peerID)
	delete(t.addrs, peerID)
	t.mu.Unlock()
	if conn != nil {
		_ = conn.Close()
	}
}

// ResetConns 清空当前全部连接缓存并在锁外关闭；不置位 closed，使后续 RPC 可按最新拨号选项重建连接。
func (t *GRPCTransport) ResetConns() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	conns := make([]*grpc.ClientConn, 0, len(t.conns))
	for _, conn := range t.conns {
		conns = append(conns, conn)
	}
	t.conns = make(map[string]*grpc.ClientConn)
	t.clients = make(map[string]apiv1.RaftServiceClient)
	t.addrs = make(map[string]string)
	t.mu.Unlock()

	var firstErr error
	for _, conn := range conns {
		if err := conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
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
	t.addrs = make(map[string]string)
	t.mu.Unlock()

	var firstErr error
	for _, conn := range conns {
		if err := conn.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
