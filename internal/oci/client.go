package oci

import (
	"context"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

const (
	mediaTypeOCIManifest       = "application/vnd.oci.image.manifest.v1+json"
	mediaTypeOCIIndex          = "application/vnd.oci.image.index.v1+json"
	mediaTypeDockerManifest    = "application/vnd.docker.distribution.manifest.v2+json"
	mediaTypeDockerManifestLst = "application/vnd.docker.distribution.manifest.list.v2+json"

	defaultMaxManifestBytes      int64 = 4 << 20   // 4 MiB
	defaultMaxBlobBytes          int64 = 512 << 20 // 512 MiB
	defaultTokenMaxBytes         int64 = 1 << 20   // 1 MiB
	defaultDialTimeout                 = 15 * time.Second
	defaultDialKeepAlive               = 30 * time.Second
	defaultTLSHandshakeTimeout         = 15 * time.Second
	defaultResponseHeaderTimeout       = 30 * time.Second
	defaultIdleConnTimeout             = 90 * time.Second
	maxRedirects                       = 10
)

var manifestAcceptHeader = strings.Join([]string{
	mediaTypeOCIIndex,
	mediaTypeDockerManifestLst,
	mediaTypeOCIManifest,
	mediaTypeDockerManifest,
}, ", ")

// Descriptor 描述 OCI manifest、config 或 layer blob 的内容寻址元数据。
type Descriptor struct {
	MediaType string    `json:"mediaType,omitempty"`
	Digest    string    `json:"digest"`
	Size      int64     `json:"size"`
	Platform  *Platform `json:"platform,omitempty"`
}

// Platform 描述多架构镜像索引中的目标操作系统与 CPU 架构。
type Platform struct {
	OS           string `json:"os"`
	Architecture string `json:"architecture"`
	Variant      string `json:"variant,omitempty"`
}

// Manifest 表示解析后的单架构镜像清单（OCI v1 或 Docker v2 Schema 2）。
type Manifest struct {
	SchemaVersion int          `json:"schemaVersion"`
	MediaType     string       `json:"mediaType,omitempty"`
	Config        Descriptor   `json:"config"`
	Layers        []Descriptor `json:"layers"`
}

// ImageConfig 仅提取容器启动所需的 OCI 镜像配置子集。
type ImageConfig struct {
	Entrypoint []string `json:"Entrypoint,omitempty"`
	Cmd        []string `json:"Cmd,omitempty"`
	Env        []string `json:"Env,omitempty"`
	WorkingDir string   `json:"WorkingDir,omitempty"`
	User       string   `json:"User,omitempty"`
}

type manifestEnvelope struct {
	SchemaVersion int          `json:"schemaVersion"`
	MediaType     string       `json:"mediaType,omitempty"`
	Config        Descriptor   `json:"config"`
	Layers        []Descriptor `json:"layers"`
	Manifests     []Descriptor `json:"manifests"`
}

type ociImageConfigEnvelope struct {
	Config ImageConfig `json:"config"`
}

// ClientConfig 定义纯 Go OCI Distribution v2 客户端的网络、TLS 与鉴权策略。
type ClientConfig struct {
	InsecureRegistries []string
	TLSCAFile          string
	AuthFile           string
	HTTPClient         *http.Client
	MaxManifestBytes   int64
	MaxBlobBytes       int64
}

type basicCreds struct {
	username string
	password string
}

// Client 实现纯 Go 标准库的 OCI Distribution v2 只读拉取客户端。
type Client struct {
	httpClient         *http.Client
	insecureExact      map[string]struct{}
	insecureHostOnly   map[string]struct{}
	auths              map[string]basicCreds
	maxManifestBytes   int64
	maxBlobBytes       int64
	mu                 sync.Mutex
	bearerTokenCache   map[string]string
	fallbackHTTPOnLoop bool
}

// NewClient 构造并校验 OCI Distribution v2 客户端（加载自定义 CA、auth.json 与 HTTP/TLS 安全策略）。
func NewClient(cfg ClientConfig) (*Client, error) {
	c := &Client{
		insecureExact:      make(map[string]struct{}),
		insecureHostOnly:   make(map[string]struct{}),
		auths:              make(map[string]basicCreds),
		maxManifestBytes:   cfg.MaxManifestBytes,
		maxBlobBytes:       cfg.MaxBlobBytes,
		bearerTokenCache:   make(map[string]string),
		fallbackHTTPOnLoop: true,
	}
	if c.maxManifestBytes <= 0 {
		c.maxManifestBytes = defaultMaxManifestBytes
	}
	if c.maxBlobBytes <= 0 {
		c.maxBlobBytes = defaultMaxBlobBytes
	}

	for _, raw := range cfg.InsecureRegistries {
		entry := normalizeInsecureRegistry(raw)
		if entry == "" {
			continue
		}
		if _, _, err := net.SplitHostPort(entry); err == nil {
			// 带端口条目仅精确匹配该 host:port，防止放宽同主机其他端口的 TLS 要求。
			c.insecureExact[entry] = struct{}{}
		} else {
			c.insecureHostOnly[entry] = struct{}{}
		}
	}

	if strings.TrimSpace(cfg.AuthFile) != "" {
		auths, err := loadAuthFile(cfg.AuthFile)
		if err != nil {
			return nil, err
		}
		c.auths = auths
	}

	hc, err := buildHTTPClient(cfg, c.validateURLPolicy)
	if err != nil {
		return nil, err
	}
	c.httpClient = hc
	return c, nil
}

func buildHTTPClient(cfg ClientConfig, validateURL func(*url.URL) error) (*http.Client, error) {
	var rootCAs *x509.CertPool
	if strings.TrimSpace(cfg.TLSCAFile) != "" {
		pemBytes, err := os.ReadFile(cfg.TLSCAFile)
		if err != nil {
			return nil, fmt.Errorf("read TLSCAFile %s: %w", cfg.TLSCAFile, err)
		}
		pool, err := x509.SystemCertPool()
		if err != nil || pool == nil {
			pool = x509.NewCertPool()
		}
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("parse custom CA certificate from %s failed", cfg.TLSCAFile)
		}
		rootCAs = pool
	}

	var hc http.Client
	var origCheckRedirect func(req *http.Request, via []*http.Request) error
	if cfg.HTTPClient != nil {
		// 浅拷贝调用方传入的 Client，避免原地改写 CheckRedirect/Transport 产生副作用。
		hc = *cfg.HTTPClient
		origCheckRedirect = cfg.HTTPClient.CheckRedirect
		if hc.Transport == nil {
			hc.Transport = newTLSTransport(rootCAs)
		} else if base, ok := hc.Transport.(*http.Transport); ok {
			cloned := base.Clone()
			// 无论是否配置自定义 CA，均克隆并禁用透明 gzip 解压，避免 CDN Content-Encoding 破坏内容寻址摘要校验或污染调用方 Transport。
			cloned.DisableCompression = true
			if rootCAs != nil {
				if cloned.TLSClientConfig == nil {
					cloned.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
				} else {
					cloned.TLSClientConfig = cloned.TLSClientConfig.Clone()
				}
				cloned.TLSClientConfig.RootCAs = rootCAs
			}
			hc.Transport = cloned
		} else if rootCAs != nil {
			return nil, errors.New("TLSCAFile cannot be applied to custom non-*http.Transport")
		}
	} else {
		// 不在 http.Client.Timeout 上限制整包响应体下载耗时（以免误杀默认 512 MiB 大层下载）；
		// 仅在 Transport 层保留建连、TLS 握手、响应头与空闲连接超时，整包超时交由调用方 ctx 或自定义 HTTPClient 控制。
		hc.Transport = newTLSTransport(rootCAs)
	}

	hc.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if len(via) >= maxRedirects {
			return domain.MarkPermanent(fmt.Errorf("stopped after %d redirects", maxRedirects))
		}
		// 每次重定向都必须再次满足 HTTPS 或白名单/回环策略，阻断 HTTPS -> HTTP 降级劫持。
		if err := validateURL(req.URL); err != nil {
			return err
		}
		// 跨主机重定向（例如跳转 CDN/S3 预签名地址）或协议降级（https -> http，含同主机回环/白名单）强制剥离 Authorization 头。
		if len(via) > 0 {
			schemeDowngraded := strings.EqualFold(req.URL.Scheme, "http") &&
				(strings.EqualFold(via[0].URL.Scheme, "https") || strings.EqualFold(via[len(via)-1].URL.Scheme, "https"))
			if !strings.EqualFold(req.URL.Host, via[0].URL.Host) || schemeDowngraded {
				req.Header.Del("Authorization")
			}
		}
		if origCheckRedirect != nil {
			return origCheckRedirect(req, via)
		}
		return nil
	}
	return &hc, nil
}

func newTLSTransport(rootCAs *x509.CertPool) *http.Transport {
	var tr *http.Transport
	if def, ok := http.DefaultTransport.(*http.Transport); ok {
		tr = def.Clone()
	} else {
		tr = &http.Transport{}
	}
	dialer := &net.Dialer{
		Timeout:   defaultDialTimeout,
		KeepAlive: defaultDialKeepAlive,
	}
	tr.DialContext = dialer.DialContext
	tr.TLSHandshakeTimeout = defaultTLSHandshakeTimeout
	tr.ResponseHeaderTimeout = defaultResponseHeaderTimeout
	tr.IdleConnTimeout = defaultIdleConnTimeout
	// 禁用透明 Content-Encoding: gzip 自动解压，保证流式读取的字节与 Registry 摘要完全一致。
	tr.DisableCompression = true
	if rootCAs != nil {
		tr.TLSClientConfig = &tls.Config{
			MinVersion: tls.VersionTLS12,
			RootCAs:    rootCAs,
		}
	}
	return tr
}

// FetchManifestAndConfig 拉取并校验镜像 manifest（支持多架构 Index 自动选择 linux/<GOARCH>）及 config blob。
// 返回的 manifestDigest 为顶层被引用清单的已校验摘要，cfgBytes 为原始 config JSON 字节。
func (c *Client) FetchManifestAndConfig(ctx context.Context, ref Reference) (string, Manifest, ImageConfig, []byte, error) {
	if ref.Registry == "" {
		return "", Manifest{}, ImageConfig{}, nil, domain.MarkPermanent(fmt.Errorf("reference %q is not a remote registry image", ref.String()))
	}
	identifier := ref.Identifier()
	if identifier == "" {
		return "", Manifest{}, ImageConfig{}, nil, domain.MarkPermanent(fmt.Errorf("reference %q missing tag or digest", ref.String()))
	}

	topPath := "/v2/" + ref.Repository + "/manifests/" + identifier
	resp, err := c.doRegistryGet(ctx, ref, topPath, manifestAcceptHeader)
	if err != nil {
		return "", Manifest{}, ImageConfig{}, nil, err
	}
	topBytes, err := readCheckedBody(resp, c.maxManifestBytes, "manifest", "fetch manifest", ref.Registry, ref.Repository, identifier)
	if err != nil {
		return "", Manifest{}, ImageConfig{}, nil, err
	}

	topDigest, err := verifyOrComputeDigest(topBytes, ref.Digest, resp.Header.Get("Docker-Content-Digest"))
	if err != nil {
		return "", Manifest{}, ImageConfig{}, nil, domain.MarkPermanent(fmt.Errorf("verify manifest digest for %s: %w", ref.String(), err))
	}

	var env manifestEnvelope
	if err := json.Unmarshal(topBytes, &env); err != nil {
		return "", Manifest{}, ImageConfig{}, nil, domain.MarkPermanent(fmt.Errorf("decode manifest JSON for %s: %w", ref.String(), err))
	}
	respCT := strings.TrimSpace(strings.Split(resp.Header.Get("Content-Type"), ";")[0])
	isIndex := len(env.Manifests) > 0 || env.MediaType == mediaTypeOCIIndex || env.MediaType == mediaTypeDockerManifestLst ||
		respCT == mediaTypeOCIIndex || respCT == mediaTypeDockerManifestLst

	manifest := Manifest{
		SchemaVersion: env.SchemaVersion,
		MediaType:     env.MediaType,
		Config:        env.Config,
		Layers:        env.Layers,
	}
	if isIndex {
		selected, err := selectPlatformManifest(env.Manifests, "linux", runtime.GOARCH)
		if err != nil {
			return "", Manifest{}, ImageConfig{}, nil, err
		}
		if err := validateDigest(selected.Digest); err != nil {
			return "", Manifest{}, ImageConfig{}, nil, domain.MarkPermanent(fmt.Errorf("invalid platform manifest digest: %w", err))
		}
		if selected.Size < 0 {
			return "", Manifest{}, ImageConfig{}, nil, domain.MarkPermanent(fmt.Errorf("invalid negative platform manifest size %d", selected.Size))
		}
		if selected.Size > c.maxManifestBytes {
			return "", Manifest{}, ImageConfig{}, nil, domain.MarkPermanent(fmt.Errorf("platform manifest exceeds max bytes (%d > %d)", selected.Size, c.maxManifestBytes))
		}
		childPath := "/v2/" + ref.Repository + "/manifests/" + selected.Digest
		childResp, err := c.doRegistryGet(ctx, ref, childPath, mediaTypeOCIManifest+", "+mediaTypeDockerManifest)
		if err != nil {
			return "", Manifest{}, ImageConfig{}, nil, err
		}
		childBytes, err := readCheckedBody(childResp, c.maxManifestBytes, "platform manifest", "fetch platform manifest", ref.Registry, ref.Repository, selected.Digest)
		if err != nil {
			return "", Manifest{}, ImageConfig{}, nil, err
		}
		if _, err := verifyOrComputeDigest(childBytes, selected.Digest, ""); err != nil {
			return "", Manifest{}, ImageConfig{}, nil, domain.MarkPermanent(fmt.Errorf("verify platform manifest digest %s: %w", selected.Digest, err))
		}
		var childEnv manifestEnvelope
		if err := json.Unmarshal(childBytes, &childEnv); err != nil {
			return "", Manifest{}, ImageConfig{}, nil, domain.MarkPermanent(fmt.Errorf("decode platform manifest JSON: %w", err))
		}
		// 禁止嵌套多架构索引，防止恶意清单构造循环引用。
		if len(childEnv.Manifests) > 0 || childEnv.MediaType == mediaTypeOCIIndex || childEnv.MediaType == mediaTypeDockerManifestLst {
			return "", Manifest{}, ImageConfig{}, nil, domain.MarkPermanent(errors.New("nested image index is not supported"))
		}
		manifest = Manifest{
			SchemaVersion: childEnv.SchemaVersion,
			MediaType:     childEnv.MediaType,
			Config:        childEnv.Config,
			Layers:        childEnv.Layers,
		}
	}

	if err := validateDigest(manifest.Config.Digest); err != nil {
		return "", Manifest{}, ImageConfig{}, nil, domain.MarkPermanent(fmt.Errorf("invalid image config digest: %w", err))
	}
	if manifest.Config.Size < 0 {
		return "", Manifest{}, ImageConfig{}, nil, domain.MarkPermanent(fmt.Errorf("invalid negative image config size %d", manifest.Config.Size))
	}
	if manifest.Config.Size > c.maxManifestBytes {
		return "", Manifest{}, ImageConfig{}, nil, domain.MarkPermanent(fmt.Errorf("image config exceeds max bytes (%d > %d)", manifest.Config.Size, c.maxManifestBytes))
	}

	cfgPath := "/v2/" + ref.Repository + "/blobs/" + manifest.Config.Digest
	cfgResp, err := c.doRegistryGet(ctx, ref, cfgPath, "")
	if err != nil {
		return "", Manifest{}, ImageConfig{}, nil, err
	}
	cfgBytes, err := readCheckedBody(cfgResp, c.maxManifestBytes, "image config", "fetch image config", ref.Registry, ref.Repository, manifest.Config.Digest)
	if err != nil {
		return "", Manifest{}, ImageConfig{}, nil, err
	}
	if manifest.Config.Size > 0 && int64(len(cfgBytes)) != manifest.Config.Size {
		return "", Manifest{}, ImageConfig{}, nil, domain.MarkPermanent(fmt.Errorf("image config size mismatch: got %d want %d", len(cfgBytes), manifest.Config.Size))
	}
	if _, err := verifyOrComputeDigest(cfgBytes, manifest.Config.Digest, ""); err != nil {
		return "", Manifest{}, ImageConfig{}, nil, domain.MarkPermanent(fmt.Errorf("verify image config digest %s: %w", manifest.Config.Digest, err))
	}

	var cfgEnv ociImageConfigEnvelope
	if err := json.Unmarshal(cfgBytes, &cfgEnv); err != nil {
		return "", Manifest{}, ImageConfig{}, nil, domain.MarkPermanent(fmt.Errorf("decode image config JSON: %w", err))
	}
	return topDigest, manifest, cfgEnv.Config, cfgBytes, nil
}

// DownloadBlobToFile 流式下载指定 layer blob 并边写边校验 SHA-256/SHA-512 摘要与大小上限；
// 仅在校验全部通过后原子 rename 到 dstFile，避免在磁盘留下损坏的半成品层文件。
func (c *Client) DownloadBlobToFile(ctx context.Context, ref Reference, desc Descriptor, dstFile string) error {
	if ref.Registry == "" {
		return domain.MarkPermanent(fmt.Errorf("reference %q is not a remote registry image", ref.String()))
	}
	if strings.TrimSpace(dstFile) == "" {
		return domain.MarkPermanent(errors.New("dstFile must not be empty"))
	}
	if err := validateDigest(desc.Digest); err != nil {
		return domain.MarkPermanent(fmt.Errorf("invalid blob digest: %w", err))
	}
	if desc.Size < 0 {
		return domain.MarkPermanent(fmt.Errorf("invalid negative blob size %d", desc.Size))
	}
	if desc.Size > c.maxBlobBytes {
		return domain.MarkPermanent(fmt.Errorf("blob %s exceeds max allowed bytes (%d > %d)", desc.Digest, desc.Size, c.maxBlobBytes))
	}

	algo, _, _ := strings.Cut(desc.Digest, ":")
	hasher, err := newHasher(algo)
	if err != nil {
		return domain.MarkPermanent(err)
	}

	blobPath := "/v2/" + ref.Repository + "/blobs/" + desc.Digest
	resp, err := c.doRegistryGet(ctx, ref, blobPath, "")
	if err != nil {
		return err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()
	if err := checkHTTPStatus(resp.StatusCode, "download blob", ref.Registry, ref.Repository, desc.Digest); err != nil {
		return err
	}
	if resp.ContentLength > c.maxBlobBytes {
		return domain.MarkPermanent(fmt.Errorf("blob %s content-length exceeds max allowed bytes (%d > %d)", desc.Digest, resp.ContentLength, c.maxBlobBytes))
	}

	dir := filepath.Dir(dstFile)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create blob directory %s: %w", dir, err)
	}
	tmpFile, err := os.CreateTemp(dir, ".oci-blob-*")
	if err != nil {
		return fmt.Errorf("create temp blob file in %s: %w", dir, err)
	}
	tmpPath := tmpFile.Name()
	committed := false
	defer func() {
		if !committed {
			_ = os.Remove(tmpPath)
		}
	}()

	written, err := io.Copy(io.MultiWriter(tmpFile, hasher), io.LimitReader(resp.Body, c.maxBlobBytes+1))
	if err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("stream blob %s: %w", desc.Digest, err)
	}
	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("close temp blob file %s: %w", tmpPath, err)
	}
	if written > c.maxBlobBytes {
		return domain.MarkPermanent(fmt.Errorf("blob %s exceeds max allowed bytes (%d)", desc.Digest, c.maxBlobBytes))
	}
	if desc.Size > 0 && written != desc.Size {
		return domain.MarkPermanent(fmt.Errorf("blob %s size mismatch: got %d want %d", desc.Digest, written, desc.Size))
	}
	gotDigest := algo + ":" + hex.EncodeToString(hasher.Sum(nil))
	if gotDigest != desc.Digest {
		return domain.MarkPermanent(fmt.Errorf("blob digest mismatch: got %s want %s", gotDigest, desc.Digest))
	}
	if err := os.Rename(tmpPath, dstFile); err != nil {
		return fmt.Errorf("commit blob file %s: %w", dstFile, err)
	}
	committed = true
	return nil
}

func (c *Client) doRegistryGet(ctx context.Context, ref Reference, reqPath, accept string) (*http.Response, error) {
	cacheKey := tokenCacheKey(ref.Registry, ref.Repository)
	scheme := c.initialScheme(ref.Registry)
	usedBearer := c.getCachedToken(cacheKey)
	usedBasic := false

	for attempt := 0; attempt < 2; attempt++ {
		authHeader := ""
		if usedBearer != "" {
			authHeader = "Bearer " + usedBearer
		} else if usedBasic {
			if creds, ok := c.lookupAuth(ref.Registry); ok {
				authHeader = formatBasicHeader(creds)
			}
		}

		resp, usedScheme, err := c.doGetWithLoopbackFallback(ctx, ref.Registry, scheme, reqPath, accept, authHeader)
		if err != nil {
			return nil, err
		}
		scheme = usedScheme

		if resp.StatusCode != http.StatusUnauthorized || attempt == 1 {
			return resp, nil
		}

		wwwAuth := resp.Header.Values("Www-Authenticate")
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()

		if challenge, ok := parseBearerChallenge(wwwAuth); ok {
			// 仅在失效 token 仍与当前缓存一致时清理，避免并发刷新时误删其他协程刚写入的新 token。
			c.evictCachedToken(cacheKey, usedBearer)
			newToken, err := c.exchangeBearerToken(ctx, ref.Registry, challenge)
			if err != nil {
				return nil, err
			}
			c.setCachedToken(cacheKey, newToken)
			usedBearer = newToken
			continue
		}
		if hasBasicChallenge(wwwAuth) && !usedBasic {
			if _, ok := c.lookupAuth(ref.Registry); ok {
				usedBearer = ""
				usedBasic = true
				continue
			}
		}
		return nil, domain.MarkPermanent(fmt.Errorf("registry authentication failed for %s/%s (status 401)", ref.Registry, ref.Repository))
	}
	return nil, domain.MarkPermanent(fmt.Errorf("registry authentication retry exhausted for %s/%s", ref.Registry, ref.Repository))
}

func (c *Client) doGetWithLoopbackFallback(ctx context.Context, host, scheme, reqPath, accept, authHeader string) (*http.Response, string, error) {
	doOnce := func(s string) (*http.Response, error) {
		rawURL := (&url.URL{
			Scheme: s,
			Host:   host,
			Path:   reqPath,
		}).String()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
		if err != nil {
			return nil, domain.MarkPermanent(fmt.Errorf("build registry request for %s: %w", host, sanitizeURLError(err)))
		}
		if accept != "" {
			req.Header.Set("Accept", accept)
		}
		if authHeader != "" {
			req.Header.Set("Authorization", authHeader)
		}
		resp, err := c.httpClient.Do(req)
		if err != nil {
			return nil, sanitizeURLError(err)
		}
		return resp, nil
	}

	resp, err := doOnce(scheme)
	// 仅对回环地址且对端明确返回明文 HTTP 响应时回退到 HTTP；TLS 证书校验失败绝不降级。
	if err != nil && scheme == "https" && c.fallbackHTTPOnLoop && isLoopbackHost(host) && isPlainHTTPServerError(err) {
		resp2, err2 := doOnce("http")
		if err2 != nil {
			return nil, "http", err2
		}
		return resp2, "http", nil
	}
	return resp, scheme, err
}

func (c *Client) exchangeBearerToken(ctx context.Context, registryHost string, ch bearerChallenge) (string, error) {
	realmURL, err := url.Parse(ch.realm)
	if err != nil || realmURL.Host == "" {
		return "", domain.MarkPermanent(errors.New("invalid bearer auth realm URL"))
	}
	if err := c.validateURLPolicy(realmURL); err != nil {
		return "", err
	}

	q := realmURL.Query()
	if ch.service != "" {
		q.Set("service", ch.service)
	}
	if ch.scope != "" {
		q.Set("scope", ch.scope)
	}
	realmURL.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, realmURL.String(), nil)
	if err != nil {
		return "", domain.MarkPermanent(fmt.Errorf("build token request for %s: %w", realmURL.Host, sanitizeURLError(err)))
	}
	// 先按 realm 主机查找凭据，未命中时回退至目标 Registry 凭据（匹配 Docker Hub auth.docker.io 惯例）。
	if creds, ok := c.lookupAuth(realmURL.Host); ok {
		req.Header.Set("Authorization", formatBasicHeader(creds))
	} else if creds, ok := c.lookupAuth(registryHost); ok {
		req.Header.Set("Authorization", formatBasicHeader(creds))
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("token request to %s failed: %w", realmURL.Host, sanitizeURLError(err))
	}
	body, readErr := readCheckedBody(resp, defaultTokenMaxBytes, "token response", "exchange bearer token", realmURL.Host, "", "")
	if readErr != nil {
		return "", readErr
	}

	var tokenResp struct {
		Token       string `json:"token"`
		AccessToken string `json:"access_token"`
	}
	if err := json.Unmarshal(body, &tokenResp); err != nil {
		return "", domain.MarkPermanent(fmt.Errorf("decode token response from %s failed", realmURL.Host))
	}
	tok := tokenResp.Token
	if tok == "" {
		tok = tokenResp.AccessToken
	}
	if tok == "" {
		return "", domain.MarkPermanent(fmt.Errorf("empty bearer token returned from %s", realmURL.Host))
	}
	return tok, nil
}

func (c *Client) initialScheme(registryHost string) string {
	if c.isExplicitInsecure(registryHost) {
		return "http"
	}
	return "https"
}

func (c *Client) isExplicitInsecure(hostPort string) bool {
	hp := strings.ToLower(strings.TrimSpace(hostPort))
	if _, ok := c.insecureExact[hp]; ok {
		return true
	}
	host := extractHost(hp)
	_, ok := c.insecureHostOnly[host]
	return ok
}

func (c *Client) validateURLPolicy(u *url.URL) error {
	if u == nil {
		return domain.MarkPermanent(errors.New("URL must not be nil"))
	}
	switch strings.ToLower(u.Scheme) {
	case "https":
		return nil
	case "http":
		if isLoopbackHost(u.Host) || c.isExplicitInsecure(u.Host) {
			return nil
		}
		return domain.MarkPermanent(fmt.Errorf("insecure HTTP registry endpoint rejected: %s", u.Host))
	default:
		return domain.MarkPermanent(fmt.Errorf("unsupported registry URL scheme %q", u.Scheme))
	}
}

func (c *Client) lookupAuth(host string) (basicCreds, bool) {
	key := normalizeAuthHost(host)
	creds, ok := c.auths[key]
	if ok {
		return creds, true
	}
	// 带端口查询未命中时尝试无端口主机名（仅当 auth.json 中配置了无端口主机）。
	hostOnly := extractHost(key)
	creds, ok = c.auths[hostOnly]
	return creds, ok
}

func (c *Client) getCachedToken(key string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.bearerTokenCache[key]
}

func (c *Client) setCachedToken(key, tok string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.bearerTokenCache[key] = tok
}

func (c *Client) evictCachedToken(key, stale string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cur, ok := c.bearerTokenCache[key]; ok && cur == stale {
		delete(c.bearerTokenCache, key)
	}
}

func tokenCacheKey(registry, repo string) string {
	return strings.ToLower(registry) + "\x00" + repo
}

func formatBasicHeader(creds basicCreds) string {
	raw := creds.username + ":" + creds.password
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(raw))
}

func normalizeInsecureRegistry(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = strings.TrimPrefix(s, "http://")
	s = strings.TrimSuffix(s, "/")
	return s
}

func normalizeAuthHost(raw string) string {
	s := strings.ToLower(strings.TrimSpace(raw))
	s = strings.TrimPrefix(s, "https://")
	s = strings.TrimPrefix(s, "http://")
	if idx := strings.IndexByte(s, '/'); idx >= 0 {
		s = s[:idx]
	}
	return normalizeRegistryHost(s)
}

func extractHost(hostPort string) string {
	if h, _, err := net.SplitHostPort(hostPort); err == nil {
		return strings.ToLower(strings.Trim(h, "[]"))
	}
	return strings.ToLower(strings.Trim(hostPort, "[]"))
}

func isLoopbackHost(hostPort string) bool {
	host := extractHost(hostPort)
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func isPlainHTTPServerError(err error) bool {
	var recErr tls.RecordHeaderError
	if errors.As(err, &recErr) {
		return true
	}
	return strings.Contains(err.Error(), "server gave HTTP response to HTTPS client")
}

func loadAuthFile(path string) (map[string]basicCreds, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read auth file %s: %w", path, err)
	}
	var parsed struct {
		Auths map[string]struct {
			Auth     string `json:"auth"`
			Username string `json:"username"`
			Password string `json:"password"`
		} `json:"auths"`
	}
	if err := json.Unmarshal(data, &parsed); err != nil {
		return nil, fmt.Errorf("parse auth file %s: invalid JSON", path)
	}
	out := make(map[string]basicCreds, len(parsed.Auths))
	for rawKey, entry := range parsed.Auths {
		key := normalizeAuthHost(rawKey)
		if key == "" {
			continue
		}
		if entry.Auth != "" {
			decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(entry.Auth))
			if err != nil {
				// 严禁把原始 auth 字段或解码片段写入错误信息。
				return nil, fmt.Errorf("invalid base64 auth entry for registry %q", key)
			}
			user, pass, ok := strings.Cut(string(decoded), ":")
			if !ok {
				return nil, fmt.Errorf("invalid decoded auth entry for registry %q", key)
			}
			out[key] = basicCreds{username: user, password: pass}
			continue
		}
		if entry.Username != "" || entry.Password != "" {
			out[key] = basicCreds{username: entry.Username, password: entry.Password}
		}
	}
	return out, nil
}

type bearerChallenge struct {
	realm   string
	service string
	scope   string
}

// parseBearerChallenge 按引号边界安全解析 RFC 6750 `WWW-Authenticate: Bearer ...` 参数，
// 避免朴素按逗号分割破坏 `scope="repository:app:pull,push"` 这类含逗号的参数值。
func parseBearerChallenge(headers []string) (bearerChallenge, bool) {
	for _, h := range headers {
		trimmed := strings.TrimSpace(h)
		if len(trimmed) < len("bearer ") || !strings.EqualFold(trimmed[:len("bearer ")], "bearer ") {
			continue
		}
		params := parseAuthParams(trimmed[len("bearer "):])
		realm := params["realm"]
		if realm == "" {
			continue
		}
		return bearerChallenge{
			realm:   realm,
			service: params["service"],
			scope:   params["scope"],
		}, true
	}
	return bearerChallenge{}, false
}

func hasBasicChallenge(headers []string) bool {
	for _, h := range headers {
		trimmed := strings.TrimSpace(h)
		if strings.EqualFold(trimmed, "basic") || (len(trimmed) >= 6 && strings.EqualFold(trimmed[:6], "basic ")) {
			return true
		}
	}
	return false
}

func parseAuthParams(s string) map[string]string {
	out := make(map[string]string)
	i := 0
	n := len(s)
	for i < n {
		for i < n && (s[i] == ' ' || s[i] == '\t' || s[i] == ',') {
			i++
		}
		keyStart := i
		for i < n && s[i] != '=' && s[i] != ',' {
			i++
		}
		key := strings.ToLower(strings.TrimSpace(s[keyStart:i]))
		if i >= n || s[i] != '=' {
			continue
		}
		i++ // skip '='
		var val string
		if i < n && s[i] == '"' {
			i++ // skip opening '"'
			var b strings.Builder
			for i < n && s[i] != '"' {
				if s[i] == '\\' && i+1 < n {
					i++
				}
				b.WriteByte(s[i])
				i++
			}
			if i < n && s[i] == '"' {
				i++
			}
			val = b.String()
		} else {
			valStart := i
			for i < n && s[i] != ',' {
				i++
			}
			val = strings.TrimSpace(s[valStart:i])
		}
		if key != "" {
			out[key] = val
		}
	}
	return out
}

func selectPlatformManifest(manifests []Descriptor, wantOS, wantArch string) (Descriptor, error) {
	var fallback *Descriptor
	for i := range manifests {
		m := &manifests[i]
		if m.Platform == nil {
			continue
		}
		if !strings.EqualFold(m.Platform.OS, wantOS) || !strings.EqualFold(m.Platform.Architecture, wantArch) {
			continue
		}
		if m.Platform.Variant == "" || (wantArch == "arm64" && strings.EqualFold(m.Platform.Variant, "v8")) {
			return *m, nil
		}
		if fallback == nil {
			fallback = m
		}
	}
	if fallback != nil {
		return *fallback, nil
	}
	return Descriptor{}, domain.MarkPermanent(fmt.Errorf("no matching %s/%s manifest in image index", wantOS, wantArch))
}

// readCheckedBody 必须先判定 HTTP 状态码再按上限读取响应体，防止 429/5xx 超大网关错误页被误判为 ErrPermanent。
func readCheckedBody(resp *http.Response, limit int64, label, op, host, repo, ref string) ([]byte, error) {
	if err := checkHTTPStatus(resp.StatusCode, op, host, repo, ref); err != nil {
		drainAndClose(resp.Body)
		return nil, err
	}
	data, err := readBodyWithLimit(resp.Body, limit, label)
	_ = resp.Body.Close()
	return data, err
}

func drainAndClose(body io.ReadCloser) {
	_, _ = io.Copy(io.Discard, io.LimitReader(body, 4096))
	_ = body.Close()
}

func readBodyWithLimit(r io.Reader, limit int64, label string) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, fmt.Errorf("read %s body: %w", label, err)
	}
	if int64(len(data)) > limit {
		return nil, domain.MarkPermanent(fmt.Errorf("%s exceeds max allowed bytes (%d)", label, limit))
	}
	return data, nil
}

func verifyOrComputeDigest(data []byte, expected, headerDigest string) (string, error) {
	if expected != "" {
		if err := validateDigest(expected); err != nil {
			return "", err
		}
		got, err := computeDigest(data, expected)
		if err != nil {
			return "", err
		}
		if got != expected {
			return "", fmt.Errorf("digest mismatch: got %s want %s", got, expected)
		}
		return got, nil
	}
	if headerDigest != "" {
		hdr := strings.TrimSpace(headerDigest)
		if err := validateDigest(hdr); err == nil {
			got, err := computeDigest(data, hdr)
			if err != nil {
				return "", err
			}
			if got != hdr {
				return "", fmt.Errorf("header digest mismatch: got %s want %s", got, hdr)
			}
			return got, nil
		}
	}
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:]), nil
}

func computeDigest(data []byte, targetDigest string) (string, error) {
	algo, _, _ := strings.Cut(targetDigest, ":")
	h, err := newHasher(algo)
	if err != nil {
		return "", err
	}
	_, _ = h.Write(data)
	return algo + ":" + hex.EncodeToString(h.Sum(nil)), nil
}

func newHasher(algo string) (hash.Hash, error) {
	switch algo {
	case "sha256":
		return sha256.New(), nil
	case "sha512":
		return sha512.New(), nil
	default:
		return nil, fmt.Errorf("unsupported digest algorithm %q", algo)
	}
}

// checkHTTPStatus 区分可重试错误（408/429/5xx）与确定性永久错误（其余 4xx），
// 且仅返回状态码与资源定位信息，绝不拼入可能含敏感回显的响应体。
func checkHTTPStatus(code int, op, host, repo, ref string) error {
	if code >= 200 && code < 300 {
		return nil
	}
	target := host
	if repo != "" {
		target += "/" + repo
	}
	if ref != "" {
		target += "@" + ref
	}
	err := fmt.Errorf("%s %s failed with HTTP status %d", op, target, code)
	if code >= 400 && code < 500 && code != http.StatusRequestTimeout && code != http.StatusTooManyRequests {
		return domain.MarkPermanent(err)
	}
	return err
}

// sanitizeURLError 去除 *url.Error 中可能携带 query token 或 userinfo 的完整 URL，
// 同时保留底层错误语义（包括 ErrPermanent 与 context.DeadlineExceeded）。
func sanitizeURLError(err error) error {
	var urlErr *url.Error
	if !errors.As(err, &urlErr) {
		return err
	}
	safeTarget := urlErr.URL
	if parsed, parseErr := url.Parse(urlErr.URL); parseErr == nil {
		safeTarget = parsed.Scheme + "://" + parsed.Host + parsed.Path
	}
	if domain.IsPermanent(urlErr.Err) {
		return domain.MarkPermanent(fmt.Errorf("%s %s: %w", urlErr.Op, safeTarget, urlErr.Err))
	}
	return fmt.Errorf("%s %s: %w", urlErr.Op, safeTarget, urlErr.Err)
}
