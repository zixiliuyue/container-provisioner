package tlsx

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"google.golang.org/grpc/credentials"
)

// reloadedBundle 保存单次原子切换的已校验 TLS 凭据快照与源文件摘要。
// 结构体发布后视为只读，保证并发握手读取 atomic.Pointer 无锁且无数据竞争。
type reloadedBundle struct {
	cert   tls.Certificate
	caPool *x509.CertPool
	digest [sha256.Size]byte
}

type onChangeEntry struct {
	id uint64
	fn func()
}

type onErrorEntry struct {
	id uint64
	fn func(error)
}

// CertReloader 管理 CA、证书与私钥文件的零重启热轮换。
// Reload 阶段先完整读取并校验新凭据再原子替换快照，确保损坏或半写入文件不会中断现有连接与后续合法握手。
type CertReloader struct {
	caFile            string
	certFile          string
	keyFile           string
	serverName        string
	requireClientCert bool
	allowedOUs        []string

	bundle atomic.Pointer[reloadedBundle]

	// reloadMu 仅串行化写侧 Reload，防止并发轮换发生旧快照覆盖新快照；握手读路径完全无锁。
	reloadMu sync.Mutex

	cbMu         sync.Mutex
	nextCBID     uint64
	callbacks    []onChangeEntry
	errCallbacks []onErrorEntry

	watchMu     sync.Mutex
	closed      bool
	watching    bool
	watchCancel context.CancelFunc
	wg          sync.WaitGroup
}

// NewCertReloader 按 fail-closed 原则创建并完成首次凭据加载。
// CertFile 与 KeyFile 必须同时非空；仅当 RequireClientCert=false（如纯服务端 HTTPS）时允许 CAFile 为空。
func NewCertReloader(cfg Config) (*CertReloader, error) {
	caFile := strings.TrimSpace(cfg.CAFile)
	certFile := strings.TrimSpace(cfg.CertFile)
	keyFile := strings.TrimSpace(cfg.KeyFile)
	serverName := strings.TrimSpace(cfg.ServerName)

	if certFile == "" || keyFile == "" {
		return nil, errors.New("tlsx: CertReloader 必须同时配置 cert_file 与 key_file")
	}
	if cfg.RequireClientCert && caFile == "" {
		return nil, errors.New("tlsx: 启用 RequireClientCert 时必须配置 ca_file")
	}
	allowedOUs, err := normalizeOUs(cfg.AllowedClientOUs)
	if err != nil {
		return nil, err
	}
	if len(allowedOUs) > 0 && !cfg.RequireClientCert {
		return nil, errors.New("tlsx: 配置 AllowedClientOUs 时必须启用 RequireClientCert")
	}

	r := &CertReloader{
		caFile:            caFile,
		certFile:          certFile,
		keyFile:           keyFile,
		serverName:        serverName,
		requireClientCert: cfg.RequireClientCert,
		allowedOUs:        allowedOUs,
	}
	bundle, _, err := r.readAndBuildBundle(nil)
	if err != nil {
		return nil, err
	}
	r.bundle.Store(bundle)
	return r, nil
}

// Reload 读取当前磁盘上的 CA/证书/私钥并计算 SHA256 摘要。
// 内容未变化时返回 (false, nil) 并跳过重建；任何读取或校验失败均保留上一份有效凭据并原样返回错误；
// 切换成功后在锁外依次触发已注册的 onChange 回调，避免回调内操作 reloader 引发死锁。
func (r *CertReloader) Reload() (bool, error) {
	r.reloadMu.Lock()
	cur := r.bundle.Load()
	next, changed, err := r.readAndBuildBundle(cur)
	if err != nil || !changed {
		r.reloadMu.Unlock()
		return false, err
	}
	r.bundle.Store(next)

	// 先在 cbMu 下复制回调列表，再释放 reloadMu 与 cbMu 后执行，确保回调看到新快照且不阻塞或死锁。
	r.cbMu.Lock()
	cbs := make([]func(), len(r.callbacks))
	for i, entry := range r.callbacks {
		cbs[i] = entry.fn
	}
	r.cbMu.Unlock()
	r.reloadMu.Unlock()

	for _, fn := range cbs {
		fn()
	}
	return true, nil
}

// readAndBuildBundle 单次读取全部 PEM 原文再做摘要与解析，消除“先哈希再 LoadX509KeyPair”的 TOCTOU 窗口。
func (r *CertReloader) readAndBuildBundle(cur *reloadedBundle) (*reloadedBundle, bool, error) {
	var caBytes []byte
	var err error
	if r.caFile != "" {
		caBytes, err = os.ReadFile(r.caFile)
		if err != nil {
			return nil, false, fmt.Errorf("tlsx: 读取 CA 文件失败: %w", err)
		}
	}
	certBytes, err := os.ReadFile(r.certFile)
	if err != nil {
		return nil, false, fmt.Errorf("tlsx: 读取证书文件失败: %w", err)
	}
	keyBytes, err := os.ReadFile(r.keyFile)
	if err != nil {
		return nil, false, fmt.Errorf("tlsx: 读取私钥文件失败: %w", err)
	}

	digest := computeBundleDigest(caBytes, certBytes, keyBytes)
	if cur != nil && digest == cur.digest {
		return nil, false, nil
	}

	cert, err := tls.X509KeyPair(certBytes, keyBytes)
	if err != nil {
		return nil, false, fmt.Errorf("tlsx: 校验轮换证书私钥失败: %w", err)
	}
	var pool *x509.CertPool
	if r.caFile != "" {
		pool, err = parseCertPool(caBytes, r.caFile)
		if err != nil {
			return nil, false, err
		}
	}
	return &reloadedBundle{
		cert:   cert,
		caPool: pool,
		digest: digest,
	}, true, nil
}

// computeBundleDigest 对 CA/Cert/Key 原文做长度前缀 SHA256，防止不同文件边界拼接产生摘要碰撞。
func computeBundleDigest(caBytes, certBytes, keyBytes []byte) [sha256.Size]byte {
	h := sha256.New()
	writePart := func(b []byte) {
		var lenBuf [8]byte
		binary.BigEndian.PutUint64(lenBuf[:], uint64(len(b)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write(b)
	}
	writePart(caBytes)
	writePart(certBytes)
	writePart(keyBytes)

	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return sum
}

// AddOnChange 注册凭据实际切换后的通知回调（如重置长连接池），返回幂等注销函数。
func (r *CertReloader) AddOnChange(fn func()) (unregister func()) {
	if fn == nil {
		return func() {}
	}
	r.cbMu.Lock()
	r.nextCBID++
	id := r.nextCBID
	r.callbacks = append(r.callbacks, onChangeEntry{id: id, fn: fn})
	r.cbMu.Unlock()

	return func() {
		r.cbMu.Lock()
		defer r.cbMu.Unlock()
		for i, entry := range r.callbacks {
			if entry.id == id {
				copy(r.callbacks[i:], r.callbacks[i+1:])
				// 显式置零尾槽，避免底层数组继续持有已注销闭包的引用导致内存滞留。
				r.callbacks[len(r.callbacks)-1] = onChangeEntry{}
				r.callbacks = r.callbacks[:len(r.callbacks)-1]
				return
			}
		}
	}
}

// AddOnError 注册后台 StartWatch 触发 Reload 失败时的错误观测回调，返回幂等注销函数。
// 回调在锁外按注册顺序执行，便于上层记录日志或上报指标而不阻塞后续握手与轮换重试。
func (r *CertReloader) AddOnError(fn func(error)) (unregister func()) {
	if fn == nil {
		return func() {}
	}
	r.cbMu.Lock()
	r.nextCBID++
	id := r.nextCBID
	r.errCallbacks = append(r.errCallbacks, onErrorEntry{id: id, fn: fn})
	r.cbMu.Unlock()

	return func() {
		r.cbMu.Lock()
		defer r.cbMu.Unlock()
		for i, entry := range r.errCallbacks {
			if entry.id == id {
				copy(r.errCallbacks[i:], r.errCallbacks[i+1:])
				// 显式置零尾槽，避免底层数组继续持有已注销闭包的引用导致内存滞留。
				r.errCallbacks[len(r.errCallbacks)-1] = onErrorEntry{}
				r.errCallbacks = r.errCallbacks[:len(r.errCallbacks)-1]
				return
			}
		}
	}
}

func (r *CertReloader) notifyError(err error) {
	r.cbMu.Lock()
	cbs := make([]func(error), len(r.errCallbacks))
	for i, entry := range r.errCallbacks {
		cbs[i] = entry.fn
	}
	r.cbMu.Unlock()

	for _, fn := range cbs {
		fn(err)
	}
}

// validateConfigMatch 校验 Config 附带的非空静态路径或策略字段与 Reloader 自身配置一致，
// 且不重新读取磁盘 PEM，避免文件临时损坏期间破坏 Fail-Safe Keep-Last-Good。
func (r *CertReloader) validateConfigMatch(cfg Config) error {
	if r.bundle.Load() == nil {
		return errors.New("tlsx: CertReloader 尚未初始化凭据")
	}
	certFile := strings.TrimSpace(cfg.CertFile)
	keyFile := strings.TrimSpace(cfg.KeyFile)
	caFile := strings.TrimSpace(cfg.CAFile)

	if (certFile == "") != (keyFile == "") {
		return errors.New("tlsx: cert_file 与 key_file 必须同时配置")
	}
	if certFile != "" && (r.certFile == "" || filepath.Clean(certFile) != filepath.Clean(r.certFile)) {
		return errors.New("tlsx: Config.CertFile 与 Reloader 配置不一致")
	}
	if keyFile != "" && (r.keyFile == "" || filepath.Clean(keyFile) != filepath.Clean(r.keyFile)) {
		return errors.New("tlsx: Config.KeyFile 与 Reloader 配置不一致")
	}
	if caFile != "" && (r.caFile == "" || filepath.Clean(caFile) != filepath.Clean(r.caFile)) {
		return errors.New("tlsx: Config.CAFile 与 Reloader 配置不一致")
	}

	allowedOUs, err := normalizeOUs(cfg.AllowedClientOUs)
	if err != nil {
		return err
	}
	if len(allowedOUs) > 0 && !cfg.RequireClientCert {
		return errors.New("tlsx: 配置 AllowedClientOUs 时必须启用 RequireClientCert")
	}
	if cfg.RequireClientCert && (!r.requireClientCert || r.caFile == "") {
		return errors.New("tlsx: Config.RequireClientCert 与 Reloader 策略不一致")
	}
	if len(allowedOUs) > 0 && !sameOUSet(allowedOUs, r.allowedOUs) {
		return errors.New("tlsx: Config.AllowedClientOUs 与 Reloader 策略不一致")
	}
	return nil
}

func sameOUSet(a, b []string) bool {
	setA := make(map[string]struct{}, len(a))
	for _, ou := range a {
		setA[ou] = struct{}{}
	}
	setB := make(map[string]struct{}, len(b))
	for _, ou := range b {
		setB[ou] = struct{}{}
	}
	if len(setA) != len(setB) {
		return false
	}
	for ou := range setA {
		if _, ok := setB[ou]; !ok {
			return false
		}
	}
	return true
}

// StartWatch 启动后台轮询与/或 SIGHUP 信号监听 goroutine。
// signal.Notify 在函数返回前同步完成注册，避免刚返回即收到 SIGHUP 时信号丢失；
// 若 ctx 已取消、已处于监听或已 Close 则直接返回，watch 触发的 Reload 失败时保留旧快照并通过 onError 回调上报。
func (r *CertReloader) StartWatch(ctx context.Context, interval time.Duration, withSIGHUP bool) {
	if interval <= 0 && !withSIGHUP {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	// 前置检查取消状态，避免对已结束的 ctx 注册信号处理器或启动多余 goroutine。
	if ctx.Err() != nil {
		return
	}

	r.watchMu.Lock()
	if r.closed || r.watching {
		r.watchMu.Unlock()
		return
	}
	watchCtx, cancel := context.WithCancel(ctx)
	r.watching = true
	r.watchCancel = cancel

	var sigCh chan os.Signal
	if withSIGHUP {
		sigCh = make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGHUP)
	}
	var ticker *time.Ticker
	var tickCh <-chan time.Time
	if interval > 0 {
		ticker = time.NewTicker(interval)
		tickCh = ticker.C
	}
	r.wg.Add(1)
	r.watchMu.Unlock()

	go func() {
		defer func() {
			// 在 wg.Done 之前停止信号与定时器，保证 Close() 返回后无残留订阅与 goroutine 泄漏。
			if withSIGHUP {
				signal.Stop(sigCh)
			}
			if ticker != nil {
				ticker.Stop()
			}
			cancel()
			r.watchMu.Lock()
			if !r.closed {
				r.watching = false
				r.watchCancel = nil
			}
			r.watchMu.Unlock()
			r.wg.Done()
		}()

		for {
			select {
			case <-watchCtx.Done():
				return
			case <-sigCh:
				// watcher 遇到坏文件时保持 last-good 不变，在锁外通过 onError 回调暴露失败原因以便观测告警。
				if _, err := r.Reload(); err != nil {
					r.notifyError(err)
				}
			case <-tickCh:
				if _, err := r.Reload(); err != nil {
					r.notifyError(err)
				}
			}
		}
	}()
}

// Close 幂等停止后台监听并等待 watcher goroutine 完全退出（包括完成 signal.Stop 与 ticker.Stop）。
func (r *CertReloader) Close() error {
	r.watchMu.Lock()
	r.closed = true
	cancel := r.watchCancel
	r.watchCancel = nil
	r.watching = false
	r.watchMu.Unlock()

	if cancel != nil {
		cancel()
	}
	r.wg.Wait()
	return nil
}

// ServerTLSConfig 返回面向 gRPC 服务端的动态 *tls.Config（强制 h2 ALPN）。
func (r *CertReloader) ServerTLSConfig() *tls.Config {
	return r.serverTLSConfig([]string{"h2"})
}

// HTTPServerTLSConfig 返回面向 HTTP 服务端的动态 *tls.Config，不强行覆盖 NextProtos。
func (r *CertReloader) HTTPServerTLSConfig() *tls.Config {
	return r.serverTLSConfig(nil)
}

func (r *CertReloader) serverTLSConfig(nextProtos []string) *tls.Config {
	protos := append([]string(nil), nextProtos...)
	base := &tls.Config{
		MinVersion: tls.VersionTLS12,
	}
	if snap := r.bundle.Load(); snap != nil {
		base = r.buildServerTLSConfig(snap, protos)
	}
	// crypto/tls 在 GetConfigForClient 返回非 nil 配置时不会继承外层字段，因此每次握手返回完整克隆配置。
	base.GetConfigForClient = func(_ *tls.ClientHelloInfo) (*tls.Config, error) {
		snap := r.bundle.Load()
		if snap == nil {
			return nil, errors.New("tlsx: CertReloader 尚未初始化凭据")
		}
		return r.buildServerTLSConfig(snap, protos), nil
	}
	return base
}

func (r *CertReloader) buildServerTLSConfig(snap *reloadedBundle, nextProtos []string) *tls.Config {
	cfg := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{snap.cert},
	}
	if len(nextProtos) > 0 {
		cfg.NextProtos = append([]string(nil), nextProtos...)
	}
	if r.requireClientCert {
		cfg.ClientCAs = snap.caPool
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
		// 动态轮换 ClientCAs / AllowedClientOUs 时禁用 TLS session ticket，
		// 防止已被撤销的 CA 或被移除 OU 的客户端借旧会话票据跳过重新校验恢复连接。
		cfg.SessionTicketsDisabled = true
		if len(r.allowedOUs) > 0 {
			cfg.VerifyConnection = verifyAllowedClientOUs(r.allowedOUs)
		}
	}
	return cfg
}

func (r *CertReloader) buildClientTLSConfig(serverNameOverride, authority string) (*tls.Config, error) {
	snap := r.bundle.Load()
	if snap == nil {
		return nil, errors.New("tlsx: CertReloader 尚未初始化凭据")
	}
	serverName := strings.TrimSpace(serverNameOverride)
	if serverName == "" {
		serverName = strings.TrimSpace(r.serverName)
	}
	if serverName == "" {
		serverName = resolveServerName(authority)
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{snap.cert},
		RootCAs:      snap.caPool,
		ServerName:   serverName,
	}, nil
}

// ClientTransportCredentials 返回可在每次 gRPC 建连/重连时无锁读取最新证书与根 CA 的传输凭据。
func (r *CertReloader) ClientTransportCredentials(targetAddr string) credentials.TransportCredentials {
	serverName := r.serverName
	if serverName == "" {
		serverName = resolveServerName(targetAddr)
	}
	creds := &reloadingTransportCreds{reloader: r}
	creds.setServerNameOverride(serverName)
	return creds
}

// NewHTTPServerTLSConfigWithReloader 基于 CertReloader 构建支持零重启热轮换的 HTTPS 服务端配置。
func NewHTTPServerTLSConfigWithReloader(r *CertReloader) (*tls.Config, error) {
	if r == nil {
		return nil, errors.New("tlsx: CertReloader 不能为空")
	}
	return r.HTTPServerTLSConfig(), nil
}

type reloadingTransportCreds struct {
	reloader *CertReloader
	// 使用 atomic.Pointer 保护 serverNameOverride，保证并发 OverrideServerName 与 ClientHandshake/Info/Clone 无数据竞争。
	serverNameOverride atomic.Pointer[string]
}

func (c *reloadingTransportCreds) setServerNameOverride(name string) {
	trimmed := strings.TrimSpace(name)
	c.serverNameOverride.Store(&trimmed)
}

func (c *reloadingTransportCreds) getServerNameOverride() string {
	if p := c.serverNameOverride.Load(); p != nil {
		return *p
	}
	return ""
}

// ClientHandshake 每次握手按最新快照构造独立 *tls.Config 并委托标准 credentials.NewTLS，
// 完整保留原生 h2 ALPN、SAN/EKU、URI/SPIFFE 与 VerifiedChains 校验行为。
func (c *reloadingTransportCreds) ClientHandshake(ctx context.Context, authority string, rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	tlsCfg, err := c.reloader.buildClientTLSConfig(c.getServerNameOverride(), authority)
	if err != nil {
		return nil, nil, err
	}
	return credentials.NewTLS(tlsCfg).ClientHandshake(ctx, authority, rawConn)
}

func (c *reloadingTransportCreds) ServerHandshake(rawConn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return credentials.NewTLS(c.reloader.ServerTLSConfig()).ServerHandshake(rawConn)
}

func (c *reloadingTransportCreds) Info() credentials.ProtocolInfo {
	return credentials.ProtocolInfo{
		SecurityProtocol: "tls",
		SecurityVersion:  "1.2",
		ServerName:       c.getServerNameOverride(),
	}
}

func (c *reloadingTransportCreds) Clone() credentials.TransportCredentials {
	clone := &reloadingTransportCreds{reloader: c.reloader}
	clone.setServerNameOverride(c.getServerNameOverride())
	return clone
}

func (c *reloadingTransportCreds) OverrideServerName(serverNameOverride string) error {
	c.setServerNameOverride(serverNameOverride)
	return nil
}
