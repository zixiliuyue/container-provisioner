package oci

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

func digestOf(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func TestParseReferenceAndIsLocalRootfs(t *testing.T) {
	localCases := []struct {
		raw  string
		want bool
	}{
		{raw: "./rootfs.tar", want: true},
		{raw: "/tmp/rootfs", want: true},
		{raw: "foo.tgz", want: true},
		{raw: "bar.tar.gz", want: true},
		{raw: "oci:///tmp/rootfs", want: false},
		{raw: "nginx:alpine", want: false},
		{raw: "127.0.0.1:5000/app@sha256:" + strings.Repeat("a", 64), want: false},
		{raw: "", want: false},
	}
	for _, tc := range localCases {
		if got := IsLocalRootfs(tc.raw); got != tc.want {
			t.Errorf("IsLocalRootfs(%q) = %v, want %v", tc.raw, got, tc.want)
		}
	}

	hex64 := strings.Repeat("a", 64)
	validCases := []struct {
		raw        string
		registry   string
		repository string
		tag        string
		digest     string
		identifier string
	}{
		{
			raw:        "nginx:alpine",
			registry:   "registry-1.docker.io",
			repository: "library/nginx",
			tag:        "alpine",
			identifier: "alpine",
		},
		{
			raw:        "127.0.0.1:5000/app@sha256:" + hex64,
			registry:   "127.0.0.1:5000",
			repository: "app",
			digest:     "sha256:" + hex64,
			identifier: "sha256:" + hex64,
		},
		{
			raw:        "localhost:5000/team/svc",
			registry:   "localhost:5000",
			repository: "team/svc",
			tag:        "latest",
			identifier: "latest",
		},
		{
			raw:        "oci:///tmp/rootfs",
			registry:   "",
			repository: "/tmp/rootfs",
			identifier: "",
		},
		{
			raw:        "oci://127.0.0.1:5000/team/svc:v2",
			registry:   "127.0.0.1:5000",
			repository: "team/svc",
			tag:        "v2",
			identifier: "v2",
		},
	}
	for _, tc := range validCases {
		ref, err := ParseReference(tc.raw)
		if err != nil {
			t.Fatalf("ParseReference(%q) failed: %v", tc.raw, err)
		}
		if ref.Registry != tc.registry || ref.Repository != tc.repository || ref.Tag != tc.tag || ref.Digest != tc.digest {
			t.Errorf("ParseReference(%q) = %+v, want registry=%q repo=%q tag=%q digest=%q",
				tc.raw, ref, tc.registry, tc.repository, tc.tag, tc.digest)
		}
		if ref.Identifier() != tc.identifier {
			t.Errorf("ParseReference(%q).Identifier() = %q, want %q", tc.raw, ref.Identifier(), tc.identifier)
		}
		if tc.raw == "oci:///tmp/rootfs" && ref.String() != "oci:///tmp/rootfs" {
			t.Errorf("ref.String() = %q, want oci:///tmp/rootfs", ref.String())
		}
	}

	invalidRefs := []string{
		"",
		"http://127.0.0.1:5000/app:v1",
		"https://registry.example.com/app:v1",
		"/tmp/rootfs",
		"oci://",
		"app@md5:1234",
		"app@sha256:short",
		"app:",
	}
	for _, raw := range invalidRefs {
		if _, err := ParseReference(raw); err == nil {
			t.Errorf("ParseReference(%q): expected error", raw)
		} else if !domain.IsPermanent(err) {
			t.Errorf("ParseReference(%q): expected permanent error, got %v", raw, err)
		}
	}
}

func TestClientManifestListBearerAuthDigestAndPermanentErrors(t *testing.T) {
	const (
		secretPass  = "super-secret-password-xyz"
		staleToken  = "stale-bearer-token-111"
		freshToken  = "fresh-bearer-token-222"
		repoName    = "demo/app"
		basicHeader = "Basic "
	)
	wantBasic := base64.StdEncoding.EncodeToString([]byte("alice:" + secretPass))

	configBlob := []byte(`{"architecture":"` + runtime.GOARCH + `","os":"linux","config":{"Entrypoint":["/bin/app"],"Cmd":["-listen",":8080"],"Env":["FOO=bar"],"WorkingDir":"/app","User":"1000:1000"}}`)
	configDigest := digestOf(configBlob)
	layerBlob := []byte("hello-oci-layer-payload")
	layerDigest := digestOf(layerBlob)
	badDigest := "sha256:" + strings.Repeat("0", 64)

	archManifestObj := map[string]any{
		"schemaVersion": 2,
		"mediaType":     mediaTypeOCIManifest,
		"config": map[string]any{
			"mediaType": "application/vnd.oci.image.config.v1+json",
			"digest":    configDigest,
			"size":      len(configBlob),
		},
		"layers": []map[string]any{
			{
				"mediaType": "application/vnd.oci.image.layer.v1.tar",
				"digest":    layerDigest,
				"size":      len(layerBlob),
			},
		},
	}
	archManifestBytes, err := json.Marshal(archManifestObj)
	if err != nil {
		t.Fatal(err)
	}
	archManifestDigest := digestOf(archManifestBytes)

	otherArch := "arm64"
	if runtime.GOARCH == "arm64" {
		otherArch = "amd64"
	}
	indexObj := map[string]any{
		"schemaVersion": 2,
		"mediaType":     mediaTypeOCIIndex,
		"manifests": []map[string]any{
			{
				"mediaType": mediaTypeOCIManifest,
				"digest":    "sha256:" + strings.Repeat("f", 64),
				"size":      100,
				"platform":  map[string]any{"os": "linux", "architecture": otherArch},
			},
			{
				"mediaType": mediaTypeOCIManifest,
				"digest":    archManifestDigest,
				"size":      len(archManifestBytes),
				"platform":  map[string]any{"os": "linux", "architecture": runtime.GOARCH},
			},
		},
	}
	indexBytes, err := json.Marshal(indexObj)
	if err != nil {
		t.Fatal(err)
	}
	indexDigest := digestOf(indexBytes)

	var tokenCalls atomic.Int32
	var forceExpiredOnce atomic.Bool
	var force503 atomic.Bool
	var badRealm atomic.Bool

	mux := http.NewServeMux()
	mux.HandleFunc("/token", func(w http.ResponseWriter, r *http.Request) {
		gotAuth := r.Header.Get("Authorization")
		if gotAuth != basicHeader+wantBasic {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		n := tokenCalls.Add(1)
		tok := staleToken
		if n >= 2 {
			tok = freshToken
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"token": tok})
	})

	var tlsServerURL string
	mux.HandleFunc("/v2/", func(w http.ResponseWriter, r *http.Request) {
		if force503.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if badRealm.Load() {
			w.Header().Set("WWW-Authenticate", `Bearer realm="http://evil.example.com/token",service="reg",scope="repository:demo/app:pull"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		auth := r.Header.Get("Authorization")
		wantTok := staleToken
		if tokenCalls.Load() >= 2 {
			wantTok = freshToken
		}
		// 首次拉取若要求强制过期一次，则返回 401 驱动客户端刷新 token 并重试一次。
		if auth != "Bearer "+wantTok || (forceExpiredOnce.CompareAndSwap(true, false) && auth == "Bearer "+staleToken) {
			w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm="%s/token",service="test-reg",scope="repository:%s:pull"`, tlsServerURL, repoName))
			w.WriteHeader(http.StatusUnauthorized)
			return
		}

		switch r.URL.Path {
		case "/v2/" + repoName + "/manifests/v1":
			w.Header().Set("Content-Type", mediaTypeOCIIndex)
			w.Header().Set("Docker-Content-Digest", indexDigest)
			_, _ = w.Write(indexBytes)
		case "/v2/" + repoName + "/manifests/" + archManifestDigest:
			w.Header().Set("Content-Type", mediaTypeOCIManifest)
			w.Header().Set("Docker-Content-Digest", archManifestDigest)
			_, _ = w.Write(archManifestBytes)
		case "/v2/" + repoName + "/manifests/missing":
			w.WriteHeader(http.StatusNotFound)
		case "/v2/" + repoName + "/blobs/" + configDigest:
			w.Header().Set("Content-Type", "application/vnd.oci.image.config.v1+json")
			_, _ = w.Write(configBlob)
		case "/v2/" + repoName + "/blobs/" + layerDigest:
			w.Header().Set("Content-Type", "application/vnd.oci.image.layer.v1.tar")
			_, _ = w.Write(layerBlob)
		case "/v2/" + repoName + "/blobs/" + badDigest:
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write([]byte("tampered-data"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	})

	ts := httptest.NewTLSServer(mux)
	defer ts.Close()
	tlsServerURL = ts.URL

	parsedTS, err := url.Parse(ts.URL)
	if err != nil {
		t.Fatal(err)
	}
	registryHost := parsedTS.Host

	tmpDir := t.TempDir()
	caPath := filepath.Join(tmpDir, "ca.pem")
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ts.Certificate().Raw})
	if err := os.WriteFile(caPath, caPEM, 0o600); err != nil {
		t.Fatal(err)
	}

	authPath := filepath.Join(tmpDir, "auth.json")
	authJSON := fmt.Sprintf(`{"auths":{"%s":{"auth":"%s"}}}`, registryHost, wantBasic)
	if err := os.WriteFile(authPath, []byte(authJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	client, err := NewClient(ClientConfig{
		TLSCAFile: caPath,
		AuthFile:  authPath,
	})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}

	ctx := context.Background()
	ref, err := ParseReference(registryHost + "/" + repoName + ":v1")
	if err != nil {
		t.Fatal(err)
	}

	// 1. Multi-arch index + Bearer auth + custom CA。
	gotDigest, manifest, cfg, rawCfg, err := client.FetchManifestAndConfig(ctx, ref)
	if err != nil {
		t.Fatalf("FetchManifestAndConfig failed: %v", err)
	}
	if gotDigest != indexDigest {
		t.Fatalf("manifestDigest mismatch: got %q want %q", gotDigest, indexDigest)
	}
	if len(manifest.Layers) != 1 || manifest.Layers[0].Digest != layerDigest {
		t.Fatalf("unexpected manifest layers: %+v", manifest.Layers)
	}
	if len(cfg.Entrypoint) != 1 || cfg.Entrypoint[0] != "/bin/app" || cfg.User != "1000:1000" || cfg.WorkingDir != "/app" {
		t.Fatalf("unexpected image config: %+v", cfg)
	}
	if digestOf(rawCfg) != configDigest {
		t.Fatalf("raw config digest mismatch")
	}

	// 2. 401 token 过期刷新重试（应成功刷新至 freshToken）。
	forceExpiredOnce.Store(true)
	blobDst := filepath.Join(tmpDir, "layer.tar")
	if err := client.DownloadBlobToFile(ctx, ref, manifest.Layers[0], blobDst); err != nil {
		t.Fatalf("DownloadBlobToFile with token refresh failed: %v", err)
	}
	gotLayer, err := os.ReadFile(blobDst)
	if err != nil || string(gotLayer) != string(layerBlob) {
		t.Fatalf("downloaded blob mismatch: %q err=%v", string(gotLayer), err)
	}
	if tokenCalls.Load() < 2 {
		t.Fatalf("expected token refresh (>=2 calls), got %d", tokenCalls.Load())
	}

	// 3. Digest 校验失败 -> permanent error 且不留脏文件。
	badDst := filepath.Join(tmpDir, "bad.tar")
	err = client.DownloadBlobToFile(ctx, ref, Descriptor{Digest: badDigest, Size: int64(len("tampered-data"))}, badDst)
	if err == nil || !domain.IsPermanent(err) {
		t.Fatalf("expected permanent digest error, got: %v", err)
	}
	if _, statErr := os.Stat(badDst); !os.IsNotExist(statErr) {
		t.Fatalf("bad blob dst should not exist after digest mismatch")
	}

	// 4. HTTP 404 -> permanent error。
	missingRef, _ := ParseReference(registryHost + "/" + repoName + ":missing")
	_, _, _, _, err = client.FetchManifestAndConfig(ctx, missingRef)
	if err == nil || !domain.IsPermanent(err) {
		t.Fatalf("expected permanent error for 404, got: %v", err)
	}

	// 5. HTTP 503 -> 非 permanent（可重试）。
	force503.Store(true)
	_, _, _, _, err = client.FetchManifestAndConfig(ctx, ref)
	force503.Store(false)
	if err == nil || domain.IsPermanent(err) {
		t.Fatalf("expected retryable (non-permanent) error for 503, got: %v", err)
	}

	// 6. 非 loopback / 未配置 InsecureRegistries 的 http:// realm 必须被拒绝且不泄露凭据。
	badRealm.Store(true)
	clientBadRealm, err := NewClient(ClientConfig{
		TLSCAFile: caPath,
		AuthFile:  authPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, _, _, _, err = clientBadRealm.FetchManifestAndConfig(ctx, ref)
	badRealm.Store(false)
	if err == nil || !domain.IsPermanent(err) {
		t.Fatalf("expected permanent error for insecure HTTP realm, got: %v", err)
	}
	assertNoSecretLeak(t, err, secretPass, wantBasic, staleToken, freshToken)

	// 7. Token 失败不得泄露 Basic/Bearer 凭据。
	badAuthPath := filepath.Join(tmpDir, "bad-auth.json")
	wrongBasic := base64.StdEncoding.EncodeToString([]byte("alice:" + secretPass))
	if err := os.WriteFile(badAuthPath, []byte(fmt.Sprintf(`{"auths":{"%s":{"auth":"%s"}}}`, registryHost, wrongBasic)), 0o600); err != nil {
		t.Fatal(err)
	}
	wrongTokenTS := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte("denied " + secretPass + " " + wrongBasic))
			return
		}
		w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm="https://%s/token",service="s",scope="repository:%s:pull"`, r.Host, repoName))
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer wrongTokenTS.Close()
	wrongCAPath := filepath.Join(tmpDir, "wrong-ca.pem")
	wrongCAPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: wrongTokenTS.Certificate().Raw})
	if err := os.WriteFile(wrongCAPath, wrongCAPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	wrongParsed, _ := url.Parse(wrongTokenTS.URL)
	if err := os.WriteFile(badAuthPath, []byte(fmt.Sprintf(`{"auths":{"%s":{"auth":"%s"}}}`, wrongParsed.Host, wrongBasic)), 0o600); err != nil {
		t.Fatal(err)
	}
	wrongClient, err := NewClient(ClientConfig{
		TLSCAFile: wrongCAPath,
		AuthFile:  badAuthPath,
	})
	if err != nil {
		t.Fatal(err)
	}
	wrongRef, _ := ParseReference(wrongParsed.Host + "/" + repoName + ":v1")
	_, _, _, _, err = wrongClient.FetchManifestAndConfig(ctx, wrongRef)
	if err == nil || !domain.IsPermanent(err) {
		t.Fatalf("expected permanent error for token 401, got: %v", err)
	}
	assertNoSecretLeak(t, err, secretPass, wrongBasic, staleToken, freshToken)

	// 8. 网络超时 -> 非 permanent（可重试）。
	slowTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(500 * time.Millisecond):
		case <-r.Context().Done():
		}
	}))
	defer slowTS.Close()
	slowParsed, _ := url.Parse(slowTS.URL)
	loopbackClient, err := NewClient(ClientConfig{
		HTTPClient: &http.Client{Timeout: 50 * time.Millisecond},
	})
	if err != nil {
		t.Fatal(err)
	}
	slowRef, _ := ParseReference(slowParsed.Host + "/" + repoName + ":v1")
	_, _, _, _, err = loopbackClient.FetchManifestAndConfig(ctx, slowRef)
	if err == nil || domain.IsPermanent(err) {
		t.Fatalf("expected retryable timeout error, got: %v", err)
	}

	// 9. loopback 明文 httptest.NewServer 在不配置 InsecureRegistries 时可正常工作；
	// 且未配置 InsecureRegistries 时重定向到非 loopback http:// 必须被拒绝。
	plainTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/" + repoName + "/manifests/v1":
			w.Header().Set("Content-Type", mediaTypeOCIManifest)
			_, _ = w.Write(archManifestBytes)
		case "/v2/" + repoName + "/blobs/" + configDigest:
			w.Header().Set("Content-Type", "application/vnd.oci.image.config.v1+json")
			_, _ = w.Write(configBlob)
		case "/v2/" + repoName + "/blobs/" + layerDigest:
			http.Redirect(w, r, "http://nonloopback.example.invalid/blob", http.StatusTemporaryRedirect)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer plainTS.Close()
	plainParsed, _ := url.Parse(plainTS.URL)
	plainRef, _ := ParseReference(plainParsed.Host + "/" + repoName + ":v1")
	_, plainManifest, _, _, err := loopbackClient.FetchManifestAndConfig(ctx, plainRef)
	if err != nil {
		t.Fatalf("loopback HTTP FetchManifestAndConfig failed: %v", err)
	}
	err = loopbackClient.DownloadBlobToFile(ctx, plainRef, plainManifest.Layers[0], filepath.Join(tmpDir, "redir.tar"))
	if err == nil || !domain.IsPermanent(err) {
		t.Fatalf("expected permanent error for redirect to non-loopback HTTP, got: %v", err)
	}
}

func assertNoSecretLeak(t *testing.T, err error, secrets ...string) {
	t.Helper()
	msg := err.Error()
	for _, s := range secrets {
		if s != "" && strings.Contains(msg, s) {
			t.Fatalf("secret leaked in error message: %q", msg)
		}
	}
}

func TestClientOversizedErrorStatusAndLimitsAndTransport(t *testing.T) {
	const (
		repoName       = "demo/limits"
		maxManifestCap = int64(512)
		maxBlobCap     = int64(64)
	)
	oversizedBody := strings.Repeat("E", int(maxManifestCap)+128)
	oversizedTokenBody := strings.Repeat("T", int(defaultTokenMaxBytes)+128)

	cfgBytes := []byte(`{"config":{"Entrypoint":["/bin/app"]}}`)
	cfgDigest := digestOf(cfgBytes)
	manifestBytes := []byte(fmt.Sprintf(`{"schemaVersion":2,"mediaType":%q,"config":{"digest":%q,"size":%d},"layers":[]}`,
		mediaTypeOCIManifest, cfgDigest, len(cfgBytes)))
	manifestDigest := digestOf(manifestBytes)
	indexBytes := []byte(fmt.Sprintf(`{"schemaVersion":2,"mediaType":%q,"manifests":[{"mediaType":%q,"digest":%q,"size":%d,"platform":{"os":"linux","architecture":%q}}]}`,
		mediaTypeOCIIndex, mediaTypeOCIManifest, manifestDigest, len(manifestBytes), runtime.GOARCH))
	indexDigest := digestOf(indexBytes)

	// 验证默认 client 不设置整包 body 超时，并启用 DisableCompression 与连接/响应头超时。
	defClient, err := NewClient(ClientConfig{})
	if err != nil {
		t.Fatalf("NewClient default failed: %v", err)
	}
	if defClient.httpClient.Timeout != 0 {
		t.Fatalf("expected default http.Client.Timeout == 0 to allow large blobs, got %v", defClient.httpClient.Timeout)
	}
	defTR, ok := defClient.httpClient.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("expected default *http.Transport, got %T", defClient.httpClient.Transport)
	}
	if !defTR.DisableCompression {
		t.Fatal("expected DisableCompression=true on default transport")
	}
	if defTR.ResponseHeaderTimeout <= 0 || defTR.TLSHandshakeTimeout <= 0 || defTR.IdleConnTimeout <= 0 {
		t.Fatalf("expected positive transport timeouts, got %+v", defTR)
	}

	// 1. 429 / 503 超大错误页在 top manifest、child manifest、config、token 兑换四个位置均应判定为可重试。
	for _, status := range []int{http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		t.Run(fmt.Sprintf("oversized_%d_is_retryable", status), func(t *testing.T) {
			var mode string
			var tsURL string
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch mode {
				case "top":
					w.WriteHeader(status)
					_, _ = w.Write([]byte(oversizedBody))
				case "child":
					if r.URL.Path == "/v2/"+repoName+"/manifests/idx" {
						w.Header().Set("Content-Type", mediaTypeOCIIndex)
						w.Header().Set("Docker-Content-Digest", indexDigest)
						_, _ = w.Write(indexBytes)
						return
					}
					w.WriteHeader(status)
					_, _ = w.Write([]byte(oversizedBody))
				case "config":
					if r.URL.Path == "/v2/"+repoName+"/manifests/idx" {
						w.Header().Set("Content-Type", mediaTypeOCIManifest)
						w.Header().Set("Docker-Content-Digest", manifestDigest)
						_, _ = w.Write(manifestBytes)
						return
					}
					w.WriteHeader(status)
					_, _ = w.Write([]byte(oversizedBody))
				case "token":
					if r.URL.Path == "/token" {
						w.WriteHeader(status)
						_, _ = w.Write([]byte(oversizedTokenBody))
						return
					}
					w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer realm="%s/token",service="s",scope="repository:%s:pull"`, tsURL, repoName))
					w.WriteHeader(http.StatusUnauthorized)
				}
			}))
			defer ts.Close()
			tsURL = ts.URL
			parsed, err := url.Parse(ts.URL)
			if err != nil {
				t.Fatal(err)
			}
			cli, err := NewClient(ClientConfig{MaxManifestBytes: maxManifestCap, MaxBlobBytes: maxBlobCap})
			if err != nil {
				t.Fatal(err)
			}
			ref, err := ParseReference(parsed.Host + "/" + repoName + ":idx")
			if err != nil {
				t.Fatal(err)
			}

			for _, m := range []string{"top", "child", "config", "token"} {
				mode = m
				_, _, _, _, err := cli.FetchManifestAndConfig(context.Background(), ref)
				if err == nil {
					t.Fatalf("mode=%s status=%d: expected error", m, status)
				}
				if domain.IsPermanent(err) {
					t.Fatalf("mode=%s status=%d: expected retryable error, got permanent: %v", m, status, err)
				}
				if !strings.Contains(err.Error(), fmt.Sprintf("HTTP status %d", status)) {
					t.Fatalf("mode=%s status=%d: expected HTTP status in error, got: %v", m, status, err)
				}
			}
		})
	}

	// 2. 200 OK 超出 MaxManifestBytes / MaxBlobBytes 边界应返回 permanent 错误。
	blobData := bytes.Repeat([]byte("B"), int(maxBlobCap)+10)
	blobDigest := digestOf(blobData)
	limitTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/" + repoName + "/manifests/big":
			w.Header().Set("Content-Type", mediaTypeOCIManifest)
			_, _ = w.Write([]byte(oversizedBody))
		case "/v2/" + repoName + "/blobs/" + blobDigest:
			w.Header().Set("Content-Type", "application/octet-stream")
			_, _ = w.Write(blobData)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer limitTS.Close()
	limitParsed, _ := url.Parse(limitTS.URL)
	limitCli, err := NewClient(ClientConfig{MaxManifestBytes: maxManifestCap, MaxBlobBytes: maxBlobCap})
	if err != nil {
		t.Fatal(err)
	}
	bigRef, _ := ParseReference(limitParsed.Host + "/" + repoName + ":big")
	if _, _, _, _, err := limitCli.FetchManifestAndConfig(context.Background(), bigRef); err == nil || !domain.IsPermanent(err) {
		t.Fatalf("expected permanent error for oversized 200 manifest, got: %v", err)
	}
	tmpDir := t.TempDir()
	// desc.Size == 0 时也必须在流式写入阶段截断并拒绝超出 MaxBlobBytes 的 200 响应。
	if err := limitCli.DownloadBlobToFile(context.Background(), bigRef, Descriptor{Digest: blobDigest, Size: 0}, filepath.Join(tmpDir, "big.blob")); err == nil || !domain.IsPermanent(err) {
		t.Fatalf("expected permanent error for oversized 200 blob stream, got: %v", err)
	}

	// 3. InsecureRegistries 显式允许非回环 HTTP Registry。
	insecureHost := "plain.internal.test:5000"
	insecureTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/" + repoName + "/manifests/ok":
			w.Header().Set("Content-Type", mediaTypeOCIManifest)
			w.Header().Set("Docker-Content-Digest", manifestDigest)
			_, _ = w.Write(manifestBytes)
		case "/v2/" + repoName + "/blobs/" + cfgDigest:
			w.Header().Set("Content-Type", "application/vnd.oci.image.config.v1+json")
			_, _ = w.Write(cfgBytes)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer insecureTS.Close()
	insecureParsed, _ := url.Parse(insecureTS.URL)
	routeTR := http.DefaultTransport.(*http.Transport).Clone()
	routeTR.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if strings.EqualFold(addr, insecureHost) {
			addr = insecureParsed.Host
		}
		return (&net.Dialer{}).DialContext(ctx, network, addr)
	}
	insecureCli, err := NewClient(ClientConfig{
		InsecureRegistries: []string{insecureHost},
		HTTPClient:         &http.Client{Transport: routeTR},
	})
	if err != nil {
		t.Fatal(err)
	}
	insecureRef, err := ParseReference(insecureHost + "/" + repoName + ":ok")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, _, err := insecureCli.FetchManifestAndConfig(context.Background(), insecureRef); err != nil {
		t.Fatalf("expected InsecureRegistries HTTP allow to succeed, got: %v", err)
	}

	// 4. CheckRedirect 在 HTTPS -> HTTP 同主机降级（目标在回环白名单内）时也必须剥离 Authorization 头。
	var gotRedirectAuth atomic.Value
	gotRedirectAuth.Store("unset")
	httpTargetTS := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotRedirectAuth.Store(r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusOK)
	}))
	defer httpTargetTS.Close()
	httpTargetParsed, _ := url.Parse(httpTargetTS.URL)
	httpsSrcTS := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://"+httpTargetParsed.Host+"/landed", http.StatusTemporaryRedirect)
	}))
	defer httpsSrcTS.Close()
	caPath := filepath.Join(tmpDir, "redir-ca.pem")
	if err := os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: httpsSrcTS.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	redirCli, err := NewClient(ClientConfig{TLSCAFile: caPath})
	if err != nil {
		t.Fatal(err)
	}
	redirReq, _ := http.NewRequest(http.MethodGet, httpsSrcTS.URL+"/start", nil)
	redirReq.Header.Set("Authorization", "Bearer top-secret-token")
	redirResp, err := redirCli.httpClient.Do(redirReq)
	if err != nil {
		t.Fatalf("redirect test request failed: %v", err)
	}
	_ = redirResp.Body.Close()
	if got := gotRedirectAuth.Load().(string); got != "" {
		t.Fatalf("expected Authorization stripped on https->http redirect, got %q", got)
	}
	// 直接验证同主机 https -> http 降级时 CheckRedirect 同样剥离 Authorization。
	sameHostPrev, _ := http.NewRequest(http.MethodGet, "https://127.0.0.1:5000/v2/a", nil)
	sameHostNext, _ := http.NewRequest(http.MethodGet, "http://127.0.0.1:5000/v2/b", nil)
	sameHostNext.Header.Set("Authorization", "Bearer top-secret-token")
	if err := redirCli.httpClient.CheckRedirect(sameHostNext, []*http.Request{sameHostPrev}); err != nil {
		t.Fatalf("expected same-host loopback redirect allowed, got: %v", err)
	}
	if got := sameHostNext.Header.Get("Authorization"); got != "" {
		t.Fatalf("expected Authorization stripped on same-host https->http downgrade, got %q", got)
	}
}

func TestNewClientForcesDisableCompressionWithoutCAAndRejectsNegativePlatformManifestSize(t *testing.T) {
	// 1. 即使 TLSCAFile 为空，传入自定义 *http.Transport 也必须克隆并强制 DisableCompression=true，且不污染原对象。
	origTR := &http.Transport{DisableCompression: false}
	origClient := &http.Client{Transport: origTR}
	cli, err := NewClient(ClientConfig{HTTPClient: origClient})
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	gotTR, ok := cli.httpClient.Transport.(*http.Transport)
	if !ok {
		t.Fatalf("expected *http.Transport, got %T", cli.httpClient.Transport)
	}
	if gotTR == origTR {
		t.Fatal("expected Transport to be cloned rather than reusing caller pointer")
	}
	if !gotTR.DisableCompression {
		t.Fatal("expected cloned Transport DisableCompression=true even when TLSCAFile is empty")
	}
	if origTR.DisableCompression {
		t.Fatal("caller original Transport must not be mutated")
	}

	// 2. 多架构 Index 子 manifest 描述符若声明负数 Size，必须以 ErrPermanent 拒绝。
	indexObj := map[string]any{
		"schemaVersion": 2,
		"mediaType":     mediaTypeOCIIndex,
		"manifests": []map[string]any{
			{
				"mediaType": mediaTypeOCIManifest,
				"digest":    "sha256:" + strings.Repeat("b", 64),
				"size":      -1,
				"platform":  map[string]any{"os": "linux", "architecture": runtime.GOARCH},
			},
		},
	}
	indexBytes, err := json.Marshal(indexObj)
	if err != nil {
		t.Fatal(err)
	}
	indexDigest := digestOf(indexBytes)
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", mediaTypeOCIIndex)
		w.Header().Set("Docker-Content-Digest", indexDigest)
		_, _ = w.Write(indexBytes)
	}))
	defer ts.Close()
	parsed, _ := url.Parse(ts.URL)
	negCli, err := NewClient(ClientConfig{InsecureRegistries: []string{parsed.Host}})
	if err != nil {
		t.Fatal(err)
	}
	ref, err := ParseReference(parsed.Host + "/demo/neg:v1")
	if err != nil {
		t.Fatal(err)
	}
	_, _, _, _, err = negCli.FetchManifestAndConfig(context.Background(), ref)
	if err == nil || !domain.IsPermanent(err) {
		t.Fatalf("expected permanent error for negative platform manifest size, got %v", err)
	}
}
