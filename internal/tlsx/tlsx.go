// Package tlsx 提供全链路 mTLS 凭据构建、证书角色/NodeID 绑定鉴权拦截器及可复用的测试 PKI 生成工具。
package tlsx

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// 角色 OU 常量：用于在 X.509 证书 OrganizationalUnit 字段中声明主体最小权限身份。
const (
	RoleMaster = "master"
	RoleAgent  = "agent"
	RoleCLI    = "cli"

	// roleAdmin 不属于受信默认角色，除非同时持有 master 或 cli OU，否则鉴权拦截器显式拒绝。
	roleAdmin = "admin"
)

// Config 定义 gRPC/HTTP 服务端与客户端共用的 TLS/mTLS 文件与策略配置。
// 当 Reloader 非空时优先走动态热轮换凭据，静态路径字段可留空或按需保留以继续参与校验。
type Config struct {
	CAFile            string
	CertFile          string
	KeyFile           string
	ServerName        string
	RequireClientCert bool
	AllowedClientOUs  []string
	Reloader          *CertReloader
}

// Enabled 判断配置是否显式启用了任一 TLS/mTLS 项。
// 将 ServerName、AllowedClientOUs 与 Reloader 一并纳入判断，确保半配置或动态模式不会静默退化为明文传输。
func (c Config) Enabled() bool {
	return c.Reloader != nil ||
		strings.TrimSpace(c.CAFile) != "" ||
		strings.TrimSpace(c.CertFile) != "" ||
		strings.TrimSpace(c.KeyFile) != "" ||
		strings.TrimSpace(c.ServerName) != "" ||
		c.RequireClientCert ||
		len(c.AllowedClientOUs) > 0
}

// Validate 对 TLS/mTLS 配置执行 fail-closed 校验：
// 空配置允许明文模式；一旦配置任意字段，则校验成对性、CA/RequireClientCert/AllowedClientOUs 约束、
// 禁止仅配 ServerName 回退系统根 CA（未提供 Reloader 时），并校验 PEM 可解析性。
func (c Config) Validate() error {
	if !c.Enabled() {
		return nil
	}
	certFile := strings.TrimSpace(c.CertFile)
	keyFile := strings.TrimSpace(c.KeyFile)
	caFile := strings.TrimSpace(c.CAFile)
	serverName := strings.TrimSpace(c.ServerName)

	// Reloader 已完成底层 PEM 校验；若调用方未附加任何静态路径/策略字段则直接放行，
	// 附加了非空字段时继续执行下方的严格校验以防半配置被忽略。
	if c.Reloader != nil && caFile == "" && certFile == "" && keyFile == "" &&
		serverName == "" && !c.RequireClientCert && len(c.AllowedClientOUs) == 0 {
		return nil
	}

	// 证书与私钥必须同时提供，防止半配置启动后运行期握手失败或误以为已启用 TLS。
	if (certFile == "") != (keyFile == "") {
		return errors.New("tlsx: cert_file 与 key_file 必须同时配置")
	}
	if c.RequireClientCert && caFile == "" {
		return errors.New("tlsx: 启用 RequireClientCert 时必须配置 ca_file")
	}
	allowedOUs, err := normalizeOUs(c.AllowedClientOUs)
	if err != nil {
		return err
	}
	// 上移到 Validate()，防止仅调用 Validate() 或客户端路径静默忽略 AllowedClientOUs。
	if len(allowedOUs) > 0 && !c.RequireClientCert {
		return errors.New("tlsx: 配置 AllowedClientOUs 时必须启用 RequireClientCert")
	}
	// 私有 CA 模型下禁止仅设置 ServerName 而缺失全部证书/CA 路径，防止静默回退到系统根 CA。
	if c.Reloader == nil && serverName != "" && caFile == "" && certFile == "" && keyFile == "" {
		return errors.New("tlsx: 仅配置 ServerName 而未提供 ca_file/cert_file/key_file")
	}
	if caFile != "" {
		if _, err := loadCertPool(caFile); err != nil {
			return err
		}
	}
	if certFile != "" {
		if _, err := tls.LoadX509KeyPair(certFile, keyFile); err != nil {
			return fmt.Errorf("tlsx: 加载证书私钥失败: %w", err)
		}
	}
	return nil
}

// NewServerTLSConfig 构建服务端 *tls.Config（最低 TLS 1.2）。
// 全空配置返回 (nil, nil) 以显式放行明文模式；设置 Reloader 时直接委托动态 GetConfigForClient 配置。
func NewServerTLSConfig(cfg Config) (*tls.Config, error) {
	if !cfg.Enabled() {
		return nil, nil
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.Reloader != nil {
		return cfg.Reloader.ServerTLSConfig(), nil
	}
	certFile := strings.TrimSpace(cfg.CertFile)
	keyFile := strings.TrimSpace(cfg.KeyFile)
	if certFile == "" || keyFile == "" {
		return nil, errors.New("tlsx: 服务端启用 TLS 时必须同时配置 cert_file 与 key_file")
	}
	allowedOUs, err := normalizeOUs(cfg.AllowedClientOUs)
	if err != nil {
		return nil, err
	}

	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("tlsx: 加载服务端证书私钥失败: %w", err)
	}
	tlsCfg := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{cert},
	}
	if cfg.RequireClientCert {
		pool, err := loadCertPool(strings.TrimSpace(cfg.CAFile))
		if err != nil {
			return nil, err
		}
		tlsCfg.ClientCAs = pool
		tlsCfg.ClientAuth = tls.RequireAndVerifyClientCert
		if len(allowedOUs) > 0 {
			// 使用 VerifyConnection 而非仅依赖首次握手的回调，确保会话恢复场景同样校验客户端 OU。
			tlsCfg.VerifyConnection = verifyAllowedClientOUs(allowedOUs)
		}
	}
	return tlsCfg, nil
}

// NewClientTLSConfig 构建客户端 *tls.Config（最低 TLS 1.2）。
// 全空配置返回 (nil, nil)；ServerName 优先取 cfg.ServerName，否则从 targetAddr 提取主机或 IP 以校验 SAN。
// 若设置 Reloader，此函数返回调用时刻的凭据快照；gRPC 需每次重连热切换时请使用 NewGRPCDialOption 或 ClientTransportCredentials。
func NewClientTLSConfig(cfg Config, targetAddr string) (*tls.Config, error) {
	if !cfg.Enabled() {
		return nil, nil
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.Reloader != nil {
		return cfg.Reloader.buildClientTLSConfig(cfg.ServerName, targetAddr)
	}
	tlsCfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
	}
	if caFile := strings.TrimSpace(cfg.CAFile); caFile != "" {
		pool, err := loadCertPool(caFile)
		if err != nil {
			return nil, err
		}
		tlsCfg.RootCAs = pool
	}
	if certFile := strings.TrimSpace(cfg.CertFile); certFile != "" {
		cert, err := tls.LoadX509KeyPair(certFile, strings.TrimSpace(cfg.KeyFile))
		if err != nil {
			return nil, fmt.Errorf("tlsx: 加载客户端证书私钥失败: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}
	serverName := strings.TrimSpace(cfg.ServerName)
	if serverName == "" {
		serverName = resolveServerName(targetAddr)
	}
	tlsCfg.ServerName = serverName
	return tlsCfg, nil
}

// NewHTTPServerTLSConfig 构建 HTTPS 服务端 *tls.Config；传入 clientCAFile 时启用强制 mTLS 与可选 OU 白名单。
// 调用此函数代表明确要求 HTTPS，因此缺少服务端证书私钥或未配 clientCA 却传 allowedOUs 均 fail-closed 报错。
func NewHTTPServerTLSConfig(certFile, keyFile, clientCAFile string, allowedOUs ...string) (*tls.Config, error) {
	certFile = strings.TrimSpace(certFile)
	keyFile = strings.TrimSpace(keyFile)
	clientCAFile = strings.TrimSpace(clientCAFile)
	if certFile == "" || keyFile == "" {
		return nil, errors.New("tlsx: HTTPS 服务端必须同时配置 cert_file 与 key_file")
	}
	if len(allowedOUs) > 0 && clientCAFile == "" {
		return nil, errors.New("tlsx: 指定 allowedOUs 时必须配置 clientCAFile")
	}
	return NewServerTLSConfig(Config{
		CAFile:            clientCAFile,
		CertFile:          certFile,
		KeyFile:           keyFile,
		RequireClientCert: clientCAFile != "",
		AllowedClientOUs:  allowedOUs,
	})
}

// NewGRPCServerOption 构建 gRPC 服务端 TLS 凭据选项；未启用 TLS 时返回 (nil, nil)。
func NewGRPCServerOption(cfg Config) (grpc.ServerOption, error) {
	tlsCfg, err := NewServerTLSConfig(cfg)
	if err != nil || tlsCfg == nil {
		return nil, err
	}
	return grpc.Creds(credentials.NewTLS(tlsCfg)), nil
}

// NewGRPCDialOption 构建 gRPC 客户端 TLS 拨号选项；未启用 TLS 时返回 (nil, nil)。
// 设置 Reloader 时委托动态 TransportCredentials，保证每次建连/重连自动读取最新凭据与根 CA。
func NewGRPCDialOption(cfg Config, targetAddr string) (grpc.DialOption, error) {
	if cfg.Reloader != nil {
		if err := cfg.Validate(); err != nil {
			return nil, err
		}
		creds := cfg.Reloader.ClientTransportCredentials(targetAddr)
		if sn := strings.TrimSpace(cfg.ServerName); sn != "" {
			if err := creds.OverrideServerName(sn); err != nil {
				return nil, err
			}
		}
		return grpc.WithTransportCredentials(creds), nil
	}
	tlsCfg, err := NewClientTLSConfig(cfg, targetAddr)
	if err != nil || tlsCfg == nil {
		return nil, err
	}
	return grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)), nil
}

// MethodAuthRule 定义按 gRPC FullMethod 前缀匹配的角色与节点身份绑定规则。
// AllowedOUs 为空时仅校验客户端证书有效且不含未授权的 admin OU；
// VerifyNodeID 返回 (nodeID, true) 且对端不具备 master OU 时，强制校验 nodeID 与证书身份一致。
type MethodAuthRule struct {
	Prefix       string
	AllowedOUs   []string
	VerifyNodeID func(ctx context.Context, req any) (string, bool)
}

// NewAuthInterceptors 返回覆盖 Unary 与 Stream 的 gRPC mTLS 鉴权拦截器。
// 规则切片在构造时做防御性拷贝，避免外部后续修改削弱安全策略。
// 注意：未命中任何 Prefix 规则的方法会被放行，需默认拒绝的调用方应在末尾追加 Prefix: "/" 的规则。
func NewAuthInterceptors(rules []MethodAuthRule) (grpc.UnaryServerInterceptor, grpc.StreamServerInterceptor) {
	copied := make([]MethodAuthRule, len(rules))
	for i, r := range rules {
		copied[i] = MethodAuthRule{
			Prefix:       r.Prefix,
			AllowedOUs:   append([]string(nil), r.AllowedOUs...),
			VerifyNodeID: r.VerifyNodeID,
		}
	}

	unary := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		rule, ok := matchRule(copied, info.FullMethod)
		if !ok {
			return handler(ctx, req)
		}
		cert, isTLS, err := peerCertForAuth(ctx)
		if err != nil {
			return nil, err
		}
		if isTLS {
			if err := authorizeCert(cert, rule); err != nil {
				return nil, err
			}
			if err := authorizeNodeID(ctx, cert, rule, req); err != nil {
				return nil, err
			}
		}
		return handler(ctx, req)
	}

	stream := func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		rule, ok := matchRule(copied, info.FullMethod)
		if !ok {
			return handler(srv, ss)
		}
		cert, isTLS, err := peerCertForAuth(ss.Context())
		if err != nil {
			return err
		}
		if isTLS {
			if err := authorizeCert(cert, rule); err != nil {
				return err
			}
			// 对 Stream RPC 包装 RecvMsg，防止流式 AgentControlService 调用绕过 NodeID 绑定校验。
			if rule.VerifyNodeID != nil && !CertHasAnyOU(cert, RoleMaster) {
				ss = &authServerStream{
					ServerStream: ss,
					cert:         cert,
					rule:         rule,
				}
			}
		}
		return handler(srv, ss)
	}

	return unary, stream
}

type authServerStream struct {
	grpc.ServerStream
	cert *x509.Certificate
	rule MethodAuthRule
}

func (s *authServerStream) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	return authorizeNodeID(s.Context(), s.cert, s.rule, m)
}

func matchRule(rules []MethodAuthRule, fullMethod string) (MethodAuthRule, bool) {
	for _, r := range rules {
		if strings.HasPrefix(fullMethod, r.Prefix) {
			return r, true
		}
	}
	return MethodAuthRule{}, false
}

// peerCertForAuth 区分明文传输与 TLS 传输的安全边界：
// 仅当 peer 不存在 credentials.TLSInfo 且 AuthInfo 为空或 insecure 时视为未启用 mTLS 而跳过检查；
// 一旦存在 TLSInfo（包括单向 TLS 服务端），必须携带非空的 VerifiedChains，否则 fail-closed 返回 Unauthenticated。
func peerCertForAuth(ctx context.Context) (*x509.Certificate, bool, error) {
	p, ok := peer.FromContext(ctx)
	if !ok || p == nil || p.AuthInfo == nil {
		return nil, false, nil
	}
	tlsInfo, isTLS := p.AuthInfo.(credentials.TLSInfo)
	if !isTLS {
		if p.AuthInfo.AuthType() == "insecure" {
			return nil, false, nil
		}
		return nil, true, status.Error(codes.Unauthenticated, "无法识别的传输层认证信息")
	}
	if len(tlsInfo.State.VerifiedChains) == 0 || len(tlsInfo.State.VerifiedChains[0]) == 0 {
		return nil, true, status.Error(codes.Unauthenticated, "客户端未提供经 CA 校验的 TLS 证书")
	}
	return tlsInfo.State.VerifiedChains[0][0], true, nil
}

func authorizeCert(cert *x509.Certificate, rule MethodAuthRule) error {
	// 安全边界：显式拒绝仅含 admin OU（缺少 master/cli）的证书，防止非预期或误签证书被隐式信任。
	if CertHasAnyOU(cert, roleAdmin) && !CertHasAnyOU(cert, RoleMaster, RoleCLI) {
		return status.Error(codes.PermissionDenied, "admin OU 证书必须同时具备 master 或 cli 角色")
	}
	if len(rule.AllowedOUs) > 0 && !CertHasAnyOU(cert, rule.AllowedOUs...) {
		return status.Errorf(codes.PermissionDenied, "证书角色无权访问 %s", rule.Prefix)
	}
	return nil
}

func authorizeNodeID(ctx context.Context, cert *x509.Certificate, rule MethodAuthRule, req any) error {
	if rule.VerifyNodeID == nil || CertHasAnyOU(cert, RoleMaster) {
		return nil
	}
	nodeID, hasNodeID := rule.VerifyNodeID(ctx, req)
	if !hasNodeID {
		return nil
	}
	// 请求声明包含 NodeID 时，必须与对端叶子证书 CN/SAN 精确匹配，避免被攻陷节点冒充其他节点。
	if !CertMatchesIdentity(cert, nodeID) {
		return status.Errorf(codes.PermissionDenied, "证书身份与目标节点 %q 不匹配", nodeID)
	}
	return nil
}

// PeerCert 从 gRPC context 中提取经 CA 验证的对端叶子证书。
// 严禁回退读取未校验的 PeerCertificates，避免信任伪造或过期证书链。
func PeerCert(ctx context.Context) (*x509.Certificate, error) {
	p, ok := peer.FromContext(ctx)
	if !ok || p == nil || p.AuthInfo == nil {
		return nil, errors.New("tlsx: context 中缺少 peer TLS 信息")
	}
	tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return nil, errors.New("tlsx: 当前连接未使用 TLS 传输")
	}
	if len(tlsInfo.State.VerifiedChains) == 0 || len(tlsInfo.State.VerifiedChains[0]) == 0 {
		return nil, errors.New("tlsx: 对端证书未通过 CA 链校验")
	}
	return tlsInfo.State.VerifiedChains[0][0], nil
}

// PrincipalFromCert 从 X.509 证书 Subject 提取 RBAC 主体身份快照。
// 对 CN/O/OU 执行首尾空白裁剪、剔除空项并保序去重（保留大小写敏感）；
// 证书为 nil 或三个身份字段均为空时返回 (零值, false)，防止下游误将空证书当作合法主体。
func PrincipalFromCert(cert *x509.Certificate) (domain.Principal, bool) {
	if cert == nil {
		return domain.Principal{}, false
	}
	name := strings.TrimSpace(cert.Subject.CommonName)
	ous := dedupTrimmedStrings(cert.Subject.OrganizationalUnit)
	groups := dedupTrimmedStrings(cert.Subject.Organization)
	if name == "" && len(ous) == 0 && len(groups) == 0 {
		return domain.Principal{}, false
	}
	return domain.Principal{
		Name:   name,
		OUs:    ous,
		Groups: groups,
	}, true
}

// ExtractPrincipal 从 gRPC context 中提取经 CA 验证的对端证书 Principal。
// 严格复用 PeerCert 只读取 VerifiedChains[0][0]，绝不回退读取未校验的 PeerCertificates。
func ExtractPrincipal(ctx context.Context) (domain.Principal, bool) {
	cert, err := PeerCert(ctx)
	if err != nil {
		return domain.Principal{}, false
	}
	return PrincipalFromCert(cert)
}

// CertHasAnyOU 判断证书 Subject.OrganizationalUnit 是否命中 allowed 中的任一角色。
func CertHasAnyOU(cert *x509.Certificate, allowed ...string) bool {
	if cert == nil || len(allowed) == 0 {
		return false
	}
	for _, ou := range cert.Subject.OrganizationalUnit {
		for _, want := range allowed {
			if ou == want {
				return true
			}
		}
	}
	return false
}

// CertMatchesIdentity 判断证书是否精确匹配指定身份（CN 严格区分大小写，DNS SAN 大小写不敏感，IP SAN 按值比较，URI SAN 全串精确匹配）。
// 对身份字符串执行 fail-closed 严格校验：空串或包含首尾空白字符时直接拒绝，防止异常输入被静默裁剪后绕过身份校验。
func CertMatchesIdentity(cert *x509.Certificate, identity string) bool {
	if cert == nil || identity == "" || strings.TrimSpace(identity) != identity {
		return false
	}
	if cert.Subject.CommonName == identity {
		return true
	}
	for _, dns := range cert.DNSNames {
		if strings.EqualFold(dns, identity) {
			return true
		}
	}
	if ip := net.ParseIP(identity); ip != nil {
		for _, certIP := range cert.IPAddresses {
			if ip.Equal(certIP) {
				return true
			}
		}
	}
	// URI SAN 必须全串精确相等，严禁按路径后缀或子串匹配以防跨命名空间身份绕过。
	for _, u := range cert.URIs {
		if u != nil && u.String() == identity {
			return true
		}
	}
	return false
}

// CertKeyPair 保存一对落盘的 PEM 证书与私钥文件路径。
type CertKeyPair struct {
	CertPath string
	KeyPath  string
}

// TestPKI 持有由 GenerateTestPKI 生成的自签 CA 与各角色证书路径，供跨包集成测试直接复用。
type TestPKI struct {
	CACertPath  string
	MasterCerts map[string]CertKeyPair
	AgentCerts  map[string]CertKeyPair
	CLICert     CertKeyPair

	caCert *x509.Certificate
	caKey  *ecdsa.PrivateKey
}

// GenerateTestPKI 在 t.TempDir() 中生成真实的 ECDSA P-256 自签 CA 与 master/agent/cli 叶子证书。
// 叶子证书均默认包含 127.0.0.1、localhost 及自定义 hosts SAN，并同时启用 ServerAuth/ClientAuth 扩展用途。
func GenerateTestPKI(t testing.TB, masterIDs, agentIDs []string, hosts []string) *TestPKI {
	t.Helper()
	return GenerateRotatedTestPKI(t, "provisioner-test-ca", masterIDs, agentIDs, hosts)
}

// GenerateRotatedTestPKI 使用指定 CA CommonName 生成全新的自签根 CA 与对应角色叶子证书，
// 供证书与根 CA 热轮换、混沌测试直接签发互不信任的新信任根，避免重复编写 x509 模板代码。
func GenerateRotatedTestPKI(t testing.TB, caCommonName string, masterIDs, agentIDs []string, hosts []string) *TestPKI {
	t.Helper()
	dir := t.TempDir()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("tlsx: 生成测试 CA 私钥失败: %v", err)
	}
	caSerial, err := randSerial()
	if err != nil {
		t.Fatalf("tlsx: 生成测试 CA 序列号失败: %v", err)
	}
	now := time.Now()
	cn := strings.TrimSpace(caCommonName)
	if cn == "" {
		cn = "provisioner-test-ca"
	}
	caTmpl := &x509.Certificate{
		SerialNumber: caSerial,
		Subject: pkix.Name{
			CommonName:   cn,
			Organization: []string{"container-provisioner-test"},
		},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("tlsx: 签发测试 CA 证书失败: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("tlsx: 解析测试 CA 证书失败: %v", err)
	}
	caCertPath := filepath.Join(dir, "ca.crt")
	if err := os.WriteFile(caCertPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o644); err != nil {
		t.Fatalf("tlsx: 写入测试 CA 证书失败: %v", err)
	}

	issueLeaf := func(id, role string, extraHosts []string) CertKeyPair {
		t.Helper()
		// 用 role 前缀隔离文件名，防止 masterIDs 与 agentIDs 同名时相互覆盖。
		base := role + "-" + sanitizeFilename(id)
		return issueTestLeafCert(
			t, dir, caCert, caKey, now,
			base, id, nil, []string{role}, extraHosts,
			fmt.Sprintf("%s(%s)", role, id),
		)
	}

	pki := &TestPKI{
		CACertPath:  caCertPath,
		MasterCerts: make(map[string]CertKeyPair, len(masterIDs)),
		AgentCerts:  make(map[string]CertKeyPair, len(agentIDs)),
		caCert:      caCert,
		caKey:       caKey,
	}
	for _, id := range masterIDs {
		pki.MasterCerts[id] = issueLeaf(id, RoleMaster, hosts)
	}
	for _, id := range agentIDs {
		pki.AgentCerts[id] = issueLeaf(id, RoleAgent, hosts)
	}
	pki.CLICert = issueLeaf("cli", RoleCLI, nil)
	return pki
}

// ReissueLeaf 使用当前 TestPKI 的 CA 在独立临时目录重新签发携带自定义 SAN、OU 与 O 的叶子证书，
// 方便热轮换测试在不覆盖初始凭据文件的前提下生成新版本证书对。
func (p *TestPKI) ReissueLeaf(t testing.TB, name string, sanHosts, ous, orgs []string) CertKeyPair {
	t.Helper()
	if p == nil || p.caCert == nil || p.caKey == nil {
		t.Fatalf("tlsx: ReissueLeaf 需要由 GenerateTestPKI 生成的有效 TestPKI")
	}
	safeName := sanitizeFilename(name)
	if safeName == "" {
		safeName = "empty"
	}
	return issueTestLeafCert(
		t,
		t.TempDir(),
		p.caCert,
		p.caKey,
		time.Now(),
		"leaf-"+safeName,
		name,
		orgs,
		ous,
		sanHosts,
		fmt.Sprintf("leaf(%s)", name),
	)
}

// IssueTenantTestCert 使用已有 TestPKI 的 CA 签发携带自定义 O(groups) 与 OU(roleOUs) 的测试叶子证书。
// 每次调用写入独立的 t.TempDir() 目录，避免同一 id 在不同租户组/角色用例中互相覆盖。
func IssueTenantTestCert(t testing.TB, pki *TestPKI, id string, groups []string, roleOUs []string, extraHosts ...string) (certFile, keyFile string) {
	t.Helper()
	if pki == nil || pki.caCert == nil || pki.caKey == nil {
		t.Fatalf("tlsx: IssueTenantTestCert 需要由 GenerateTestPKI 生成的有效 TestPKI")
	}
	safeID := sanitizeFilename(id)
	if safeID == "" {
		safeID = "empty"
	}
	pair := issueTestLeafCert(
		t,
		t.TempDir(),
		pki.caCert,
		pki.caKey,
		time.Now(),
		"tenant-"+safeID,
		id,
		groups,
		roleOUs,
		extraHosts,
		fmt.Sprintf("tenant(%s)", id),
	)
	return pair.CertPath, pair.KeyPath
}

// issueTestLeafCert 集中封装测试叶子证书的 ECDSA P-256 生成、双端 ExtKeyUsage、SAN 与私钥权限(0600)落盘，
// 供 GenerateTestPKI 与 IssueTenantTestCert 复用，避免签发模板与安全参数分叉。
func issueTestLeafCert(
	t testing.TB,
	dir string,
	caCert *x509.Certificate,
	caKey *ecdsa.PrivateKey,
	now time.Time,
	fileBase string,
	id string,
	groups []string,
	roleOUs []string,
	extraHosts []string,
	label string,
) CertKeyPair {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("tlsx: 生成 %s 私钥失败: %v", label, err)
	}
	serial, err := randSerial()
	if err != nil {
		t.Fatalf("tlsx: 生成 %s 序列号失败: %v", label, err)
	}
	dnsNames, ips := collectSANs(id, extraHosts)
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:         id,
			Organization:       append([]string(nil), groups...),
			OrganizationalUnit: append([]string(nil), roleOUs...),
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
		t.Fatalf("tlsx: 签发 %s 证书失败: %v", label, err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("tlsx: 序列化 %s 私钥失败: %v", label, err)
	}
	certPath := filepath.Join(dir, fileBase+".crt")
	keyPath := filepath.Join(dir, fileBase+".key")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o644); err != nil {
		t.Fatalf("tlsx: 写入 %s 证书失败: %v", label, err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatalf("tlsx: 写入 %s 私钥失败: %v", label, err)
	}
	return CertKeyPair{CertPath: certPath, KeyPath: keyPath}
}

func loadCertPool(caFile string) (*x509.CertPool, error) {
	data, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("tlsx: 读取 CA 文件失败: %w", err)
	}
	return parseCertPool(data, caFile)
}

func parseCertPool(data []byte, source string) (*x509.CertPool, error) {
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(data) {
		return nil, fmt.Errorf("tlsx: CA 文件 %s 不包含有效 PEM 证书", source)
	}
	return pool, nil
}

// verifyAllowedClientOUs 统一构造基于 VerifiedChains[0][0] 的 OU 白名单校验器，
// 供静态与动态热轮换服务端复用，避免鉴权语义分叉。
func verifyAllowedClientOUs(allowedOUs []string) func(tls.ConnectionState) error {
	allowed := append([]string(nil), allowedOUs...)
	return func(cs tls.ConnectionState) error {
		if len(cs.VerifiedChains) == 0 || len(cs.VerifiedChains[0]) == 0 {
			return errors.New("tlsx: 缺少经 CA 验证的客户端证书链")
		}
		if !CertHasAnyOU(cs.VerifiedChains[0][0], allowed...) {
			return errors.New("tlsx: 客户端证书 OU 不在允许列表中")
		}
		return nil
	}
}

func normalizeOUs(raw []string) ([]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(raw))
	for _, ou := range raw {
		trimmed := strings.TrimSpace(ou)
		if trimmed == "" {
			return nil, errors.New("tlsx: AllowedClientOUs 不能包含空字符串")
		}
		out = append(out, trimmed)
	}
	return out, nil
}

// dedupTrimmedStrings 对证书 DN 切片字段裁剪首尾空白、跳过空项并保序去重（大小写敏感）。
// 全部元素为空白时返回 nil，保证历史无 O 字段证书提取出的 Groups 保持 nil 而非空切片。
func dedupTrimmedStrings(raw []string) []string {
	if len(raw) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(raw))
	var out []string
	for _, item := range raw {
		trimmed := strings.TrimSpace(item)
		if trimmed == "" {
			continue
		}
		if _, exists := seen[trimmed]; exists {
			continue
		}
		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}
	return out
}

func resolveServerName(targetAddr string) string {
	addr := strings.TrimSpace(targetAddr)
	if addr == "" {
		return ""
	}
	if host, _, err := net.SplitHostPort(addr); err == nil {
		return strings.Trim(host, "[]")
	}
	return strings.Trim(addr, "[]")
}

func randSerial() (*big.Int, error) {
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	return rand.Int(rand.Reader, limit)
}

func collectSANs(id string, extraHosts []string) ([]string, []net.IP) {
	dnsSeen := make(map[string]struct{})
	ipSeen := make(map[string]struct{})
	var dnsNames []string
	var ips []net.IP

	addHost := func(h string) {
		h = strings.TrimSpace(h)
		if h == "" {
			return
		}
		if ip := net.ParseIP(h); ip != nil {
			key := ip.String()
			if _, ok := ipSeen[key]; !ok {
				ipSeen[key] = struct{}{}
				ips = append(ips, ip)
			}
			return
		}
		lower := strings.ToLower(h)
		if _, ok := dnsSeen[lower]; !ok {
			dnsSeen[lower] = struct{}{}
			dnsNames = append(dnsNames, h)
		}
	}

	addHost("127.0.0.1")
	addHost("localhost")
	addHost(id)
	for _, h := range extraHosts {
		addHost(h)
	}
	return dnsNames, ips
}

func sanitizeFilename(id string) string {
	r := strings.NewReplacer("/", "_", "\\", "_", ":", "_", " ", "_")
	return r.Replace(strings.TrimSpace(id))
}
