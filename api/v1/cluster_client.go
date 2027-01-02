package apiv1

import (
	"context"
	"errors"
	"math/rand"
	"strings"
	"sync"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// LeaderHint 响应元数据键：非 Leader 控制面节点通过 gRPC Trailer（优先）或 Header
// 向 Agent 与 CLI 返回当前已知 Leader 的客户端可达地址与节点 ID。
const (
	HeaderLeaderAddr = "x-rail-leader-addr"
	HeaderLeaderID   = "x-rail-leader-id"
)

const (
	leaderRetryBaseBackoff = 30 * time.Millisecond
	leaderRetryMaxBackoff  = 300 * time.Millisecond
)

// ErrLeaderPoolClosed 表示 LeaderPool 已被 Close() 关闭，不再接受新请求或新建连接。
var ErrLeaderPoolClosed = errors.New("apiv1: leader pool closed")

// ParseMasterAddrs 解析逗号分隔的控制面地址列表，去除首尾空白、忽略空项并保持首次出现顺序去重。
// 结果为空时显式报错，防止客户端带着空地址列表启动。
func ParseMasterAddrs(raw string) ([]string, error) {
	parts := strings.Split(raw, ",")
	seen := make(map[string]struct{}, len(parts))
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		addr := strings.TrimSpace(part)
		if addr == "" {
			continue
		}
		if _, ok := seen[addr]; ok {
			continue
		}
		seen[addr] = struct{}{}
		out = append(out, addr)
	}
	if len(out) == 0 {
		return nil, errors.New("apiv1: master address list must not be empty")
	}
	return out, nil
}

// NewNotLeaderError 构造非 Leader 错误：
// 已知 leaderAddr 时返回 FailedPrecondition（调用方据此安全定向跳转，因旧节点保证零提交）；
// 未知 leaderAddr（选主空档）时返回 Unavailable，提示幂等调用方轮询其他候选节点。
func NewNotLeaderError(leaderID, leaderAddr string) error {
	id := strings.TrimSpace(leaderID)
	addr := strings.TrimSpace(leaderAddr)
	if addr == "" {
		return status.Error(codes.Unavailable, "raft leader election in progress")
	}
	if id == "" {
		return status.Errorf(codes.FailedPrecondition, "not leader; current leader is %s", addr)
	}
	return status.Errorf(codes.FailedPrecondition, "not leader; current leader is %s (%s)", id, addr)
}

// AttachLeaderHint 将已知 Leader 地址与 ID 写入当前 gRPC RPC 的 Trailer 元数据。
// Unary 错误响应也会随 Trailer 一并下发；非 gRPC ctx 或两者皆空时安全跳过。
func AttachLeaderHint(ctx context.Context, leaderID, leaderAddr string) {
	if ctx == nil {
		return
	}
	pairs := make([]string, 0, 4)
	if addr := strings.TrimSpace(leaderAddr); addr != "" {
		pairs = append(pairs, HeaderLeaderAddr, addr)
	}
	if id := strings.TrimSpace(leaderID); id != "" {
		pairs = append(pairs, HeaderLeaderID, id)
	}
	if len(pairs) == 0 {
		return
	}
	_ = grpc.SetTrailer(ctx, metadata.Pairs(pairs...))
}

// ExtractLeaderHint 从 gRPC Header/Trailer 中提取 Leader 地址与节点 ID。
// Trailer 优先于 Header（对齐错误响应携带 Trailer 的约定）；仅当 addr 非空时 ok 为 true。
func ExtractLeaderHint(header, trailer metadata.MD) (addr, id string, ok bool) {
	addr = firstMetadataValue(trailer, HeaderLeaderAddr)
	if addr == "" {
		addr = firstMetadataValue(header, HeaderLeaderAddr)
	}
	id = firstMetadataValue(trailer, HeaderLeaderID)
	if id == "" {
		id = firstMetadataValue(header, HeaderLeaderID)
	}
	return addr, id, addr != ""
}

func firstMetadataValue(md metadata.MD, key string) string {
	if len(md) == 0 {
		return ""
	}
	for _, v := range md.Get(key) {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

// LeaderDialFunc 允许测试（如 bufconn）或自定义传输层按目标地址创建 gRPC 连接。
type LeaderDialFunc func(ctx context.Context, addr string) (*grpc.ClientConn, error)

// LeaderPool 维护多控制面节点长连接缓存、当前偏好 Leader 与带幂等守卫的重试重定向逻辑。
// 所有共享状态（conns / preferred / closed）由 mu 保护，且拨号、RPC 与关闭连接均在锁外执行以避免死锁与长阻塞。
type LeaderPool struct {
	addrs    []string
	tlsCfg   *tlsx.Config
	dialOpts []grpc.DialOption
	dialFn   LeaderDialFunc

	mu        sync.Mutex
	conns     map[string]*grpc.ClientConn
	preferred string
	closed    bool
}

// NewLeaderPool 创建多 Master 自动寻主连接池。
// tlsCfg 非空时会在构造阶段执行 Fail-Closed Validate() 并深拷贝，拨号时按各目标 addr 独立生成
// tlsx.NewGRPCDialOption，避免多主机集群共享同一 ServerName 导致 SAN 校验失败。
// 仅当 tlsCfg 为空（或未启用）且调用方 dialOpts 未覆盖凭据时，默认回退到 insecure.NewCredentials()。
func NewLeaderPool(addrs []string, tlsCfg *tlsx.Config, dialOpts []grpc.DialOption, dialFn LeaderDialFunc) (*LeaderPool, error) {
	normalized, err := normalizeAddrSlice(addrs)
	if err != nil {
		return nil, err
	}
	var tlsCopy *tlsx.Config
	if tlsCfg != nil {
		if err := tlsCfg.Validate(); err != nil {
			return nil, err
		}
		if tlsCfg.Enabled() {
			copied := *tlsCfg
			if len(tlsCfg.AllowedClientOUs) > 0 {
				copied.AllowedClientOUs = append([]string(nil), tlsCfg.AllowedClientOUs...)
			}
			tlsCopy = &copied
		}
	}
	var optsCopy []grpc.DialOption
	if len(dialOpts) > 0 {
		optsCopy = append([]grpc.DialOption(nil), dialOpts...)
	}
	return &LeaderPool{
		addrs:    normalized,
		tlsCfg:   tlsCopy,
		dialOpts: optsCopy,
		dialFn:   dialFn,
		conns:    make(map[string]*grpc.ClientConn, len(normalized)),
	}, nil
}

func normalizeAddrSlice(addrs []string) ([]string, error) {
	if len(addrs) == 0 {
		return nil, errors.New("apiv1: leader pool address list must not be empty")
	}
	seen := make(map[string]struct{}, len(addrs))
	out := make([]string, 0, len(addrs))
	for _, raw := range addrs {
		addr := strings.TrimSpace(raw)
		if addr == "" {
			continue
		}
		if _, ok := seen[addr]; ok {
			continue
		}
		seen[addr] = struct{}{}
		out = append(out, addr)
	}
	if len(out) == 0 {
		return nil, errors.New("apiv1: leader pool address list must not be empty")
	}
	return out, nil
}

// PreferredLeader 返回当前缓存的 Leader 地址快照；尚未学习到时返回空字符串。
func (p *LeaderPool) PreferredLeader() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.preferred
}

func (p *LeaderPool) setPreferred(addr string) {
	trimmed := strings.TrimSpace(addr)
	if trimmed == "" {
		return
	}
	p.mu.Lock()
	p.preferred = trimmed
	p.mu.Unlock()
}

func (p *LeaderPool) clearPreferredIf(addr string) {
	p.mu.Lock()
	if p.preferred == addr {
		p.preferred = ""
	}
	p.mu.Unlock()
}

func (p *LeaderPool) initialTarget() (target string, nextIdx int) {
	p.mu.Lock()
	preferred := p.preferred
	p.mu.Unlock()
	if preferred != "" {
		for i, a := range p.addrs {
			if a == preferred {
				// 下一候选跳过当前偏好节点，确保首选失败后立即切换到不同副本。
				return preferred, (i + 1) % len(p.addrs)
			}
		}
		return preferred, 0
	}
	return p.addrs[0], 1 % len(p.addrs)
}

// nextCandidate 从轮询游标选取下一候选地址；若集群包含多个去重地址且命中刚失败的 failed，
// 则再推进一位，避免经 LeaderHint 重定向到故障节点后又紧接着重复重试同一节点。
func (p *LeaderPool) nextCandidate(failed string, nextIdx int) (string, int) {
	cand := p.addrs[nextIdx%len(p.addrs)]
	nextIdx++
	if len(p.addrs) > 1 && cand == failed {
		cand = p.addrs[nextIdx%len(p.addrs)]
		nextIdx++
	}
	return cand, nextIdx
}

func (p *LeaderPool) getConn(ctx context.Context, addr string) (*grpc.ClientConn, error) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil, ErrLeaderPoolClosed
	}
	if cc, ok := p.conns[addr]; ok {
		p.mu.Unlock()
		return cc, nil
	}
	p.mu.Unlock()

	cc, err := p.dialTarget(ctx, addr)
	if err != nil {
		return nil, err
	}

	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		_ = cc.Close()
		return nil, ErrLeaderPoolClosed
	}
	// 若并发协程已先完成同地址拨号，复用既有连接并关闭多建连接以防句柄泄漏。
	if existing, ok := p.conns[addr]; ok {
		p.mu.Unlock()
		_ = cc.Close()
		return existing, nil
	}
	p.conns[addr] = cc
	p.mu.Unlock()
	return cc, nil
}

// tlsDialConfigError 标记拨号前 TLS 凭据构造失败，以便 Invoke 精准区分配置错误与网络不可达并立即 fail-closed 返回。
type tlsDialConfigError struct {
	err error
}

func (e tlsDialConfigError) Error() string { return e.err.Error() }
func (e tlsDialConfigError) Unwrap() error { return e.err }

func (p *LeaderPool) dialTarget(ctx context.Context, addr string) (*grpc.ClientConn, error) {
	if p.dialFn != nil {
		return p.dialFn(ctx, addr)
	}
	opts := make([]grpc.DialOption, 0, len(p.dialOpts)+1)
	if p.tlsCfg != nil {
		tlsOpt, err := tlsx.NewGRPCDialOption(*p.tlsCfg, addr)
		if err != nil {
			return nil, tlsDialConfigError{err: err}
		}
		// 显式启用 tlsCfg 时将 TLS 凭据置后，防止调用方 dialOpts 中的旧凭据误降级为明文。
		opts = append(opts, p.dialOpts...)
		opts = append(opts, tlsOpt)
	} else {
		// 默认前置 insecure，使调用方在 dialOpts 中显式传入的自定义传输凭据能按 gRPC 后者覆盖规则生效。
		opts = append(opts, grpc.WithTransportCredentials(insecure.NewCredentials()))
		opts = append(opts, p.dialOpts...)
	}
	return Dial(ctx, addr, opts...)
}

// ResetConns 关闭并清空全部已缓存的底层 gRPC 连接，但不标记 closed，
// 以便后续 RPC 在证书轮换或凭据刷新后按需重新拨号；关闭操作在锁外执行避免阻塞并发请求。
func (p *LeaderPool) ResetConns() error {
	p.mu.Lock()
	if len(p.conns) == 0 {
		p.mu.Unlock()
		return nil
	}
	oldConns := p.conns
	p.conns = make(map[string]*grpc.ClientConn, len(p.addrs))
	p.mu.Unlock()

	var errs []error
	for _, cc := range oldConns {
		if cc != nil {
			if err := cc.Close(); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// Close 关闭所有已缓存的底层 gRPC 连接并拒绝后续请求。
func (p *LeaderPool) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	toClose := make([]*grpc.ClientConn, 0, len(p.conns))
	for addr, cc := range p.conns {
		toClose = append(toClose, cc)
		delete(p.conns, addr)
	}
	p.mu.Unlock()

	var errs []error
	for _, cc := range toClose {
		if cc != nil {
			if err := cc.Close(); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

// Invoke 对目标控制面发起单次逻辑 RPC，并按幂等安全边界执行 LeaderHint 定向跳转或故障轮询重试：
//   - FailedPrecondition 且响应 Header/Trailer 携带 x-rail-leader-addr 时：说明非 Leader 保证零提交，更新偏好并重定向；
//   - Unavailable / DeadlineExceeded：仅当 retryOnUnavailable == true 时切换候选地址并做 30ms..300ms 指数抖动退避重试；
//     retryOnUnavailable == false（如无幂等键的 CreateContainer）绝不重试，防止旧 Leader 已提交造成重复创建。
func (p *LeaderPool) Invoke(
	ctx context.Context,
	retryOnUnavailable bool,
	fn func(ctx context.Context, cc *grpc.ClientConn, setHeaderTrailer func(*metadata.MD, *metadata.MD) []grpc.CallOption) error,
) error {
	if ctx == nil {
		ctx = context.Background()
	}
	maxAttempts := len(p.addrs) * 2
	if maxAttempts < 4 {
		maxAttempts = 4
	}
	target, nextIdx := p.initialTarget()
	backoffAttempt := 0

	for attempt := 0; attempt < maxAttempts; attempt++ {
		cc, err := p.getConn(ctx, target)
		if err != nil {
			if errors.Is(err, ErrLeaderPoolClosed) || ctx.Err() != nil || !retryOnUnavailable {
				return err
			}
			// 拨号阶段若遇到运行时 TLS 证书/配置错误（非网络不可达），立即 fail-closed 返回，不做无效重试。
			var tlsErr tlsDialConfigError
			if errors.As(err, &tlsErr) {
				return err
			}
			if attempt+1 >= maxAttempts {
				return err
			}
			p.clearPreferredIf(target)
			target, nextIdx = p.nextCandidate(target, nextIdx)
			if waitErr := waitLeaderBackoff(ctx, backoffAttempt); waitErr != nil {
				return waitErr
			}
			backoffAttempt++
			continue
		}

		// 捕获单次尝试中调用方挂载的 header/trailer 指针，确保直接调用 Invoke 时同样能提取 LeaderHint。
		var headerPtr, trailerPtr *metadata.MD
		setHeaderTrailer := func(hdr, trl *metadata.MD) []grpc.CallOption {
			headerPtr = hdr
			trailerPtr = trl
			opts := make([]grpc.CallOption, 0, 2)
			if hdr != nil {
				opts = append(opts, grpc.Header(hdr))
			}
			if trl != nil {
				opts = append(opts, grpc.Trailer(trl))
			}
			return opts
		}

		callErr := fn(ctx, cc, setHeaderTrailer)
		if callErr == nil {
			p.setPreferred(target)
			return nil
		}

		var header, trailer metadata.MD
		if headerPtr != nil {
			header = *headerPtr
		}
		if trailerPtr != nil {
			trailer = *trailerPtr
		}
		hintAddr, _, hasHint := ExtractLeaderHint(header, trailer)
		code := status.Code(callErr)

		// 非 Leader 明确返回 FailedPrecondition + x-rail-leader-addr，无论是否幂等均安全定向跳转。
		if code == codes.FailedPrecondition && hasHint {
			p.setPreferred(hintAddr)
			if attempt+1 >= maxAttempts {
				return callErr
			}
			// 若节点指向自身，非幂等模式直接放弃防止死循环；幂等模式短退避后再试一次。
			if hintAddr == target {
				if !retryOnUnavailable {
					return callErr
				}
				if waitErr := waitLeaderBackoff(ctx, backoffAttempt); waitErr != nil {
					return waitErr
				}
				backoffAttempt++
			}
			target = hintAddr
			continue
		}

		// 调用方 ctx 已取消或超时、或不允许在结果不确定时重试（retryOnUnavailable == false），直接返回错误。
		if ctx.Err() != nil || !retryOnUnavailable || (code != codes.Unavailable && code != codes.DeadlineExceeded) {
			return callErr
		}
		if attempt+1 >= maxAttempts {
			return callErr
		}
		p.clearPreferredIf(target)
		if hasHint && hintAddr != target {
			p.setPreferred(hintAddr)
			target = hintAddr
		} else {
			target, nextIdx = p.nextCandidate(target, nextIdx)
		}
		if waitErr := waitLeaderBackoff(ctx, backoffAttempt); waitErr != nil {
			return waitErr
		}
		backoffAttempt++
	}
	return status.Error(codes.Unavailable, "exhausted master failover attempts")
}

// CallControlPlane 是 Invoke 面向 ControlPlaneServiceClient 的类型安全封装，自动挂载 header/trailer 采集选项。
func (p *LeaderPool) CallControlPlane(
	ctx context.Context,
	retryOnUnavailable bool,
	fn func(ctx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error,
) error {
	return p.Invoke(ctx, retryOnUnavailable, func(ctx context.Context, cc *grpc.ClientConn, setHeaderTrailer func(*metadata.MD, *metadata.MD) []grpc.CallOption) error {
		var header, trailer metadata.MD
		return fn(ctx, NewControlPlaneServiceClient(cc), setHeaderTrailer(&header, &trailer)...)
	})
}

// SetNodeTaints 原子更新节点污点集合；服务端按 CAS/幂等合并语义执行，允许在 Unavailable 下重试切主。
func (p *LeaderPool) SetNodeTaints(ctx context.Context, req *SetNodeTaintsReq) (*NodeResp, error) {
	var resp *NodeResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.SetNodeTaints(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// CreateDeployment 创建多副本 Deployment；仅当携带非空白 IdempotencyKey 时才在 Unavailable 下重试，
// 防止未带幂等键的请求因旧 Leader 已提交而产生重复对象。
func (p *LeaderPool) CreateDeployment(ctx context.Context, req *CreateDeploymentReq) (*DeploymentResp, error) {
	retry := req != nil && strings.TrimSpace(req.IdempotencyKey) != ""
	var resp *DeploymentResp
	err := p.CallControlPlane(ctx, retry, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.CreateDeployment(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// GetDeployment 查询单个 Deployment 详情；只读操作始终允许在 Unavailable 下故障转移重试。
func (p *LeaderPool) GetDeployment(ctx context.Context, req *GetDeploymentReq) (*DeploymentResp, error) {
	var resp *DeploymentResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.GetDeployment(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// ListDeployments 查询全部 Deployment 列表；只读操作始终允许在 Unavailable 下故障转移重试。
func (p *LeaderPool) ListDeployments(ctx context.Context, req *ListDeploymentsReq) (*ListDeploymentsResp, error) {
	var resp *ListDeploymentsResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.ListDeployments(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// UpdateDeployment 更新 Deployment 模板或策略；仅当携带 ExpectedVersion > 0（CAS 版本锁）时才允许在
// Unavailable 下重试，防止无版本锁请求在网络超时后重复递增 Revision。
func (p *LeaderPool) UpdateDeployment(ctx context.Context, req *UpdateDeploymentReq) (*DeploymentResp, error) {
	retry := req != nil && req.ExpectedVersion > 0
	var resp *DeploymentResp
	err := p.CallControlPlane(ctx, retry, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.UpdateDeployment(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// ScaleDeployment 调整期望副本数；目标值为幂等绝对量，允许在 Unavailable 下安全重试。
func (p *LeaderPool) ScaleDeployment(ctx context.Context, req *ScaleDeploymentReq) (*DeploymentResp, error) {
	var resp *DeploymentResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.ScaleDeployment(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// RollbackDeployment 回滚至指定或上一历史版本；仅当携带 ExpectedVersion > 0（CAS 版本锁）时才允许在
// Unavailable 下重试，防止无版本锁请求在网络超时后触发连续回滚。
func (p *LeaderPool) RollbackDeployment(ctx context.Context, req *RollbackDeploymentReq) (*DeploymentResp, error) {
	retry := req != nil && req.ExpectedVersion > 0
	var resp *DeploymentResp
	err := p.CallControlPlane(ctx, retry, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.RollbackDeployment(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// PauseDeployment 暂停 Deployment 对账；幂等状态置位，允许在 Unavailable 下安全重试。
func (p *LeaderPool) PauseDeployment(ctx context.Context, req *PauseDeploymentReq) (*DeploymentResp, error) {
	var resp *DeploymentResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.PauseDeployment(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// ResumeDeployment 恢复 Deployment 对账；幂等状态清除，允许在 Unavailable 下安全重试。
func (p *LeaderPool) ResumeDeployment(ctx context.Context, req *ResumeDeploymentReq) (*DeploymentResp, error) {
	var resp *DeploymentResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.ResumeDeployment(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// DeleteDeployment 标记 Deployment 级联删除；幂等删除置位，允许在 Unavailable 下安全重试。
func (p *LeaderPool) DeleteDeployment(ctx context.Context, req *DeleteDeploymentReq) (*DeploymentResp, error) {
	var resp *DeploymentResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.DeleteDeployment(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// CreateNamespace 创建多租户命名空间；仅当携带非空白 IdempotencyKey 时才在 Unavailable 下重试，
// 防止未带幂等键的请求在旧 Leader 已提交后产生重复或误报冲突。
func (p *LeaderPool) CreateNamespace(ctx context.Context, req *CreateNamespaceReq) (*NamespaceResp, error) {
	retry := req != nil && strings.TrimSpace(req.IdempotencyKey) != ""
	var resp *NamespaceResp
	err := p.CallControlPlane(ctx, retry, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.CreateNamespace(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// GetNamespace 查询单个命名空间详情；只读操作始终允许在 Unavailable 下故障转移重试。
func (p *LeaderPool) GetNamespace(ctx context.Context, req *GetNamespaceReq) (*NamespaceResp, error) {
	var resp *NamespaceResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.GetNamespace(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// ListNamespaces 查询全部命名空间列表；只读操作始终允许在 Unavailable 下故障转移重试。
func (p *LeaderPool) ListNamespaces(ctx context.Context, req *ListNamespacesReq) (*ListNamespacesResp, error) {
	var resp *ListNamespacesResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.ListNamespaces(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// UpdateNamespaceQuota 更新命名空间标签与硬配额；仅当携带 ExpectedVersion > 0（CAS 版本锁）时才允许在
// Unavailable 下重试，防止无版本锁请求在超时后覆盖并发写入。
func (p *LeaderPool) UpdateNamespaceQuota(ctx context.Context, req *UpdateNamespaceQuotaReq) (*NamespaceResp, error) {
	retry := req != nil && req.ExpectedVersion > 0
	var resp *NamespaceResp
	err := p.CallControlPlane(ctx, retry, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.UpdateNamespaceQuota(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// DeleteNamespace 将命名空间置为 Deleting 状态；该状态转移幂等，允许在 Unavailable 下安全重试。
func (p *LeaderPool) DeleteNamespace(ctx context.Context, req *DeleteNamespaceReq) (*NamespaceResp, error) {
	var resp *NamespaceResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.DeleteNamespace(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// ApplyRole 创建或更新 Role/ClusterRole；ExpectedVersion==0 时按 (Namespace, Name) 幂等 upsert，
// ExpectedVersion>0 时由 CAS 守卫（过期版本返回 Aborted），因此在 Unavailable 下均允许安全重试。
func (p *LeaderPool) ApplyRole(ctx context.Context, req *ApplyRoleReq) (*RoleResp, error) {
	var resp *RoleResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.ApplyRole(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// GetRole 查询指定 Role 或 ClusterRole；只读操作始终允许在 Unavailable 下故障转移重试。
func (p *LeaderPool) GetRole(ctx context.Context, req *GetRoleReq) (*RoleResp, error) {
	var resp *RoleResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.GetRole(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// ListRoles 查询 Role/ClusterRole 列表；只读操作始终允许在 Unavailable 下故障转移重试。
func (p *LeaderPool) ListRoles(ctx context.Context, req *ListRolesReq) (*ListRolesResp, error) {
	var resp *ListRolesResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.ListRoles(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// DeleteRole 删除指定 Role/ClusterRole；禁止在 Unavailable 下重试，避免已提交删除断连后重试把成功掩盖为 NotFound。
func (p *LeaderPool) DeleteRole(ctx context.Context, req *DeleteRoleReq) (*AckResp, error) {
	var resp *AckResp
	err := p.CallControlPlane(ctx, false, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.DeleteRole(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// ApplyRoleBinding 创建或更新 RoleBinding/ClusterRoleBinding；ExpectedVersion==0 时按 (Namespace, Name) 幂等 upsert，
// ExpectedVersion>0 时由 CAS 守卫，因此在 Unavailable 下允许安全重试。
func (p *LeaderPool) ApplyRoleBinding(ctx context.Context, req *ApplyRoleBindingReq) (*RoleBindingResp, error) {
	var resp *RoleBindingResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.ApplyRoleBinding(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// GetRoleBinding 查询指定 RoleBinding 或 ClusterRoleBinding；只读操作始终允许在 Unavailable 下故障转移重试。
func (p *LeaderPool) GetRoleBinding(ctx context.Context, req *GetRoleBindingReq) (*RoleBindingResp, error) {
	var resp *RoleBindingResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.GetRoleBinding(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// ListRoleBindings 查询 RoleBinding/ClusterRoleBinding 列表；只读操作始终允许在 Unavailable 下故障转移重试。
func (p *LeaderPool) ListRoleBindings(ctx context.Context, req *ListRoleBindingsReq) (*ListRoleBindingsResp, error) {
	var resp *ListRoleBindingsResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.ListRoleBindings(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// DeleteRoleBinding 删除指定 RoleBinding/ClusterRoleBinding；禁止在 Unavailable 下重试，避免已提交删除断连后重试把成功掩盖为 NotFound。
func (p *LeaderPool) DeleteRoleBinding(ctx context.Context, req *DeleteRoleBindingReq) (*AckResp, error) {
	var resp *AckResp
	err := p.CallControlPlane(ctx, false, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.DeleteRoleBinding(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// CreateService 创建 Service；仅当携带非空白 IdempotencyKey 时才允许在 Unavailable 下故障转移重试，
// 防止未带幂等键的请求在旧 Leader 已提交后因超时重试触发重复 ClusterIP 分配或冲突；
// 遇 FailedPrecondition+LeaderHint 时无论是否带幂等键均安全定向跳转（非 Leader 保证零提交）。
func (p *LeaderPool) CreateService(ctx context.Context, req *CreateServiceReq) (*ServiceResp, error) {
	retry := req != nil && strings.TrimSpace(req.IdempotencyKey) != ""
	var resp *ServiceResp
	err := p.CallControlPlane(ctx, retry, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.CreateService(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// GetService 查询单个 Service 详情；纯只读操作始终允许在 Unavailable 下切主重试与定向跳转。
func (p *LeaderPool) GetService(ctx context.Context, req *GetServiceReq) (*ServiceResp, error) {
	var resp *ServiceResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.GetService(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// ListServices 查询 Service 列表；纯只读操作始终允许在 Unavailable 下切主重试与定向跳转。
func (p *LeaderPool) ListServices(ctx context.Context, req *ListServicesReq) (*ListServicesResp, error) {
	var resp *ListServicesResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.ListServices(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// UpdateService 更新 Service 端口/选择器/亲和性；仅当 ExpectedVersion > 0（CAS 版本锁）时才允许在
// Unavailable 下重试，防止无版本锁请求在超时后盲目覆盖并发修改；非 Leader 重定向始终安全放行。
func (p *LeaderPool) UpdateService(ctx context.Context, req *UpdateServiceReq) (*ServiceResp, error) {
	retry := req != nil && req.ExpectedVersion > 0
	var resp *ServiceResp
	err := p.CallControlPlane(ctx, retry, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.UpdateService(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// DeleteService 标记 Service 进入删除流程（幂等置位 Deleting=true，对齐 DeleteDeployment/DeleteNamespace），
// 因此在 Unavailable 下允许安全重试与切主跳转。
func (p *LeaderPool) DeleteService(ctx context.Context, req *DeleteServiceReq) (*ServiceResp, error) {
	var resp *ServiceResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.DeleteService(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// GetEndpoints 查询指定 Service 的当前端点快照；纯只读操作始终允许在 Unavailable 下切主重试与定向跳转。
func (p *LeaderPool) GetEndpoints(ctx context.Context, req *GetEndpointsReq) (*EndpointsResp, error) {
	var resp *EndpointsResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.GetEndpoints(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// AddClusterMember 请求加入 Raft 集群成员；成员变更属于高危状态机配置操作，
// 禁止在 Unavailable 下自动重试（避免旧 Leader 已提交后引发重复变更或掩盖结果），仅在 Follower 返回 LeaderHint 时定向跳转。
func (p *LeaderPool) AddClusterMember(ctx context.Context, req *AddClusterMemberReq) (*ClusterStatusResp, error) {
	var resp *ClusterStatusResp
	err := p.CallControlPlane(ctx, false, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.AddClusterMember(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// RemoveClusterMember 请求移除 Raft 集群成员；与 AddClusterMember 同理禁止在 Unavailable 下盲目重试，
// 防止成员移出已提交但断连后误将成功掩盖为错误。
func (p *LeaderPool) RemoveClusterMember(ctx context.Context, req *RemoveClusterMemberReq) (*ClusterStatusResp, error) {
	var resp *ClusterStatusResp
	err := p.CallControlPlane(ctx, false, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.RemoveClusterMember(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// CreateHPA 创建 HPA；仅当携带非空 IdempotencyKey 时允许 Unavailable 切主重试。
func (p *LeaderPool) CreateHPA(ctx context.Context, req *CreateHPAReq) (*HPAResp, error) {
	retry := req != nil && strings.TrimSpace(req.IdempotencyKey) != ""
	var resp *HPAResp
	err := p.CallControlPlane(ctx, retry, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.CreateHPA(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

func (p *LeaderPool) GetHPA(ctx context.Context, req *GetHPAReq) (*HPAResp, error) {
	var resp *HPAResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.GetHPA(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

func (p *LeaderPool) ListHPAs(ctx context.Context, req *ListHPAsReq) (*ListHPAsResp, error) {
	var resp *ListHPAsResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.ListHPAs(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// UpdateHPA 更新 HPA；仅当携带 ExpectedVersion > 0 时允许 Unavailable 切主重试。
func (p *LeaderPool) UpdateHPA(ctx context.Context, req *UpdateHPAReq) (*HPAResp, error) {
	retry := req != nil && req.ExpectedVersion > 0
	var resp *HPAResp
	err := p.CallControlPlane(ctx, retry, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.UpdateHPA(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

func (p *LeaderPool) DeleteHPA(ctx context.Context, req *DeleteHPAReq) (*HPAResp, error) {
	var resp *HPAResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.DeleteHPA(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// CreateDaemonSet 创建 DaemonSet；仅当携带非空 IdempotencyKey 时允许 Unavailable 切主重试。
func (p *LeaderPool) CreateDaemonSet(ctx context.Context, req *CreateDaemonSetReq) (*DaemonSetResp, error) {
	retry := req != nil && strings.TrimSpace(req.IdempotencyKey) != ""
	var resp *DaemonSetResp
	err := p.CallControlPlane(ctx, retry, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.CreateDaemonSet(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

func (p *LeaderPool) GetDaemonSet(ctx context.Context, req *GetDaemonSetReq) (*DaemonSetResp, error) {
	var resp *DaemonSetResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.GetDaemonSet(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

func (p *LeaderPool) ListDaemonSets(ctx context.Context, req *ListDaemonSetsReq) (*ListDaemonSetsResp, error) {
	var resp *ListDaemonSetsResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.ListDaemonSets(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// UpdateDaemonSet 更新 DaemonSet；仅当携带 ExpectedVersion > 0 时允许 Unavailable 切主重试。
func (p *LeaderPool) UpdateDaemonSet(ctx context.Context, req *UpdateDaemonSetReq) (*DaemonSetResp, error) {
	retry := req != nil && req.ExpectedVersion > 0
	var resp *DaemonSetResp
	err := p.CallControlPlane(ctx, retry, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.UpdateDaemonSet(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

func (p *LeaderPool) DeleteDaemonSet(ctx context.Context, req *DeleteDaemonSetReq) (*DaemonSetResp, error) {
	var resp *DaemonSetResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.DeleteDaemonSet(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// CreateJob 创建 Job；仅当携带非空 IdempotencyKey 时允许 Unavailable 切主重试。
func (p *LeaderPool) CreateJob(ctx context.Context, req *CreateJobReq) (*JobResp, error) {
	retry := req != nil && strings.TrimSpace(req.IdempotencyKey) != ""
	var resp *JobResp
	err := p.CallControlPlane(ctx, retry, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.CreateJob(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

func (p *LeaderPool) GetJob(ctx context.Context, req *GetJobReq) (*JobResp, error) {
	var resp *JobResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.GetJob(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

func (p *LeaderPool) ListJobs(ctx context.Context, req *ListJobsReq) (*ListJobsResp, error) {
	var resp *ListJobsResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.ListJobs(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

func (p *LeaderPool) DeleteJob(ctx context.Context, req *DeleteJobReq) (*JobResp, error) {
	var resp *JobResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.DeleteJob(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// CreateCronJob 创建 CronJob；仅当携带非空 IdempotencyKey 时允许 Unavailable 切主重试。
func (p *LeaderPool) CreateCronJob(ctx context.Context, req *CreateCronJobReq) (*CronJobResp, error) {
	retry := req != nil && strings.TrimSpace(req.IdempotencyKey) != ""
	var resp *CronJobResp
	err := p.CallControlPlane(ctx, retry, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.CreateCronJob(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

func (p *LeaderPool) GetCronJob(ctx context.Context, req *GetCronJobReq) (*CronJobResp, error) {
	var resp *CronJobResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.GetCronJob(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

func (p *LeaderPool) ListCronJobs(ctx context.Context, req *ListCronJobsReq) (*ListCronJobsResp, error) {
	var resp *ListCronJobsResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.ListCronJobs(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// UpdateCronJob 更新 CronJob；仅当携带 ExpectedVersion > 0 时允许 Unavailable 切主重试。
func (p *LeaderPool) UpdateCronJob(ctx context.Context, req *UpdateCronJobReq) (*CronJobResp, error) {
	retry := req != nil && req.ExpectedVersion > 0
	var resp *CronJobResp
	err := p.CallControlPlane(ctx, retry, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.UpdateCronJob(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// SuspendCronJob 幂等切换 Suspend 状态，允许在 Unavailable 下故障转移重试。
func (p *LeaderPool) SuspendCronJob(ctx context.Context, req *SuspendCronJobReq) (*CronJobResp, error) {
	var resp *CronJobResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.SuspendCronJob(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// TriggerCronJob 手工触发一次 CronJob；仅当携带非空 IdempotencyKey 时允许切主重试以免重复派生 Job。
func (p *LeaderPool) TriggerCronJob(ctx context.Context, req *TriggerCronJobReq) (*JobResp, error) {
	retry := req != nil && strings.TrimSpace(req.IdempotencyKey) != ""
	var resp *JobResp
	err := p.CallControlPlane(ctx, retry, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.TriggerCronJob(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

func (p *LeaderPool) DeleteCronJob(ctx context.Context, req *DeleteCronJobReq) (*CronJobResp, error) {
	var resp *CronJobResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.DeleteCronJob(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// CreateStatefulSet 创建 StatefulSet；仅当携带非空 IdempotencyKey 时允许 Unavailable 切主重试。
func (p *LeaderPool) CreateStatefulSet(ctx context.Context, req *CreateStatefulSetReq) (*StatefulSetResp, error) {
	retry := req != nil && strings.TrimSpace(req.IdempotencyKey) != ""
	var resp *StatefulSetResp
	err := p.CallControlPlane(ctx, retry, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.CreateStatefulSet(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

func (p *LeaderPool) GetStatefulSet(ctx context.Context, req *GetStatefulSetReq) (*StatefulSetResp, error) {
	var resp *StatefulSetResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.GetStatefulSet(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

func (p *LeaderPool) ListStatefulSets(ctx context.Context, req *ListStatefulSetsReq) (*ListStatefulSetsResp, error) {
	var resp *ListStatefulSetsResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.ListStatefulSets(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// UpdateStatefulSet 更新 StatefulSet；仅当携带 ExpectedVersion > 0 时允许 Unavailable 切主重试。
func (p *LeaderPool) UpdateStatefulSet(ctx context.Context, req *UpdateStatefulSetReq) (*StatefulSetResp, error) {
	retry := req != nil && req.ExpectedVersion > 0
	var resp *StatefulSetResp
	err := p.CallControlPlane(ctx, retry, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.UpdateStatefulSet(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// ScaleStatefulSet 幂等设置期望副本数，允许在 Unavailable 下故障转移重试。
func (p *LeaderPool) ScaleStatefulSet(ctx context.Context, req *ScaleStatefulSetReq) (*StatefulSetResp, error) {
	var resp *StatefulSetResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.ScaleStatefulSet(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// ForceDeleteStatefulSetPod 强制终结有状态副本；禁止在 Unavailable 下自动重试，防止已提交强删断连后被误报 NotFound。
func (p *LeaderPool) ForceDeleteStatefulSetPod(ctx context.Context, req *ForceDeleteStatefulSetPodReq) (*ContainerResp, error) {
	var resp *ContainerResp
	err := p.CallControlPlane(ctx, false, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.ForceDeleteStatefulSetPod(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

func (p *LeaderPool) DeleteStatefulSet(ctx context.Context, req *DeleteStatefulSetReq) (*StatefulSetResp, error) {
	var resp *StatefulSetResp
	err := p.CallControlPlane(ctx, true, func(callCtx context.Context, client ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var callErr error
		resp, callErr = client.DeleteStatefulSet(callCtx, req, opts...)
		return callErr
	})
	return resp, err
}

// waitLeaderBackoff 执行受 ctx 取消控制的指数抖动退避（严格收敛在 [30ms, 300ms]），避免切主瞬间全量 Agent 同步惊群。
func waitLeaderBackoff(ctx context.Context, attempt int) error {
	limit := leaderRetryBaseBackoff
	if attempt > 0 {
		if attempt >= 4 {
			limit = leaderRetryMaxBackoff
		} else {
			limit = leaderRetryBaseBackoff << attempt
			if limit > leaderRetryMaxBackoff {
				limit = leaderRetryMaxBackoff
			}
		}
	}
	half := limit / 2
	delay := half + time.Duration(rand.Int63n(int64(half)+1))
	if delay < leaderRetryBaseBackoff {
		delay = leaderRetryBaseBackoff
	} else if delay > leaderRetryMaxBackoff {
		delay = leaderRetryMaxBackoff
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
