package oci

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

func buildTarGzBytes(t *testing.T, entries []tarEntrySpec) []byte {
	t.Helper()
	rawTar := buildTarBytes(t, entries)
	var gzBuf bytes.Buffer
	gw := gzip.NewWriter(&gzBuf)
	if _, err := gw.Write(rawTar); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	return gzBuf.Bytes()
}

type fakeOCIRegistry struct {
	server        *httptest.Server
	host          string
	manifestHits  atomic.Int64
	configHits    atomic.Int64
	blobHits      map[string]*atomic.Int64
	manifestBytes []byte
	manifestHash  string
	configBytes   []byte
	configHash    string
	blobs         map[string][]byte
	onManifest    func(r *http.Request)
}

func newFakeOCIRegistry(t *testing.T, repo, tag string, cfg ImageConfig, layers [][]byte, layerMediaTypes []string, onManifest func(r *http.Request)) *fakeOCIRegistry {
	t.Helper()
	cfgPayload, err := json.Marshal(struct {
		Config ImageConfig `json:"config"`
	}{Config: cfg})
	if err != nil {
		t.Fatalf("marshal config: %v", err)
	}
	cfgHash := digestOf(cfgPayload)

	var layerDescs []Descriptor
	blobs := make(map[string][]byte, len(layers)+1)
	blobHits := make(map[string]*atomic.Int64, len(layers))
	blobs[cfgHash] = cfgPayload

	for i, data := range layers {
		d := digestOf(data)
		mt := "application/vnd.oci.image.layer.v1.tar+gzip"
		if i < len(layerMediaTypes) && layerMediaTypes[i] != "" {
			mt = layerMediaTypes[i]
		}
		blobs[d] = data
		blobHits[d] = &atomic.Int64{}
		layerDescs = append(layerDescs, Descriptor{
			MediaType: mt,
			Digest:    d,
			Size:      int64(len(data)),
		})
	}

	manifest := Manifest{
		SchemaVersion: 2,
		MediaType:     mediaTypeOCIManifest,
		Config: Descriptor{
			MediaType: "application/vnd.oci.image.config.v1+json",
			Digest:    cfgHash,
			Size:      int64(len(cfgPayload)),
		},
		Layers: layerDescs,
	}
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	manifestHash := digestOf(manifestBytes)

	reg := &fakeOCIRegistry{
		manifestBytes: manifestBytes,
		manifestHash:  manifestHash,
		configBytes:   cfgPayload,
		configHash:    cfgHash,
		blobs:         blobs,
		blobHits:      blobHits,
		onManifest:    onManifest,
	}

	manifestPath := "/v2/" + repo + "/manifests/" + tag
	blobPrefix := "/v2/" + repo + "/blobs/"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == manifestPath || r.URL.Path == "/v2/"+repo+"/manifests/"+manifestHash:
			reg.manifestHits.Add(1)
			if reg.onManifest != nil {
				reg.onManifest(r)
				if r.Context().Err() != nil {
					return
				}
			}
			w.Header().Set("Content-Type", mediaTypeOCIManifest)
			w.Header().Set("Docker-Content-Digest", reg.manifestHash)
			_, _ = w.Write(reg.manifestBytes)
		case strings.HasPrefix(r.URL.Path, blobPrefix):
			digest := strings.TrimPrefix(r.URL.Path, blobPrefix)
			data, ok := reg.blobs[digest]
			if !ok {
				http.NotFound(w, r)
				return
			}
			if digest == reg.configHash {
				reg.configHits.Add(1)
			} else if cnt, exists := reg.blobHits[digest]; exists {
				cnt.Add(1)
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Docker-Content-Digest", digest)
			_, _ = w.Write(data)
		default:
			http.NotFound(w, r)
		}
	}))
	u, err := url.Parse(srv.URL)
	if err != nil {
		srv.Close()
		t.Fatalf("parse httptest url: %v", err)
	}
	reg.server = srv
	reg.host = u.Host
	return reg
}

func newTestStore(t *testing.T, rootDir, insecureHost string) *Store {
	t.Helper()
	var insecure []string
	if insecureHost != "" {
		insecure = []string{insecureHost}
	}
	client, err := NewClient(ClientConfig{
		InsecureRegistries: insecure,
	})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	store, err := NewStore(StoreConfig{
		RootDir: rootDir,
		Client:  client,
	})
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	return store
}

func TestStoreSingleFlightPullAndCachedOfflineRead(t *testing.T) {
	layer0 := buildTarGzBytes(t, []tarEntrySpec{
		{name: "bin/", typeflag: tar.TypeDir, mode: 0o755},
		{name: "bin/app", typeflag: tar.TypeReg, body: "hello-v1", mode: 0o755},
	})
	layer1 := buildTarGzBytes(t, []tarEntrySpec{
		{name: "etc/", typeflag: tar.TypeDir, mode: 0o755},
		{name: "etc/conf", typeflag: tar.TypeReg, body: "k=v\n", mode: 0o644},
	})
	cfg := ImageConfig{
		Entrypoint: []string{"/bin/app"},
		Cmd:        []string{"--serve"},
		Env:        []string{"MODE=prod"},
		WorkingDir: "/app",
		User:       "1000:1000",
	}
	reg := newFakeOCIRegistry(t, "team/demo", "v1", cfg, [][]byte{layer0, layer1}, nil, func(r *http.Request) {
		// 短暂延迟让并发 waiter 稳定汇合到同一 single-flight。
		time.Sleep(60 * time.Millisecond)
	})
	defer reg.server.Close()

	rootDir := t.TempDir()
	store := newTestStore(t, rootDir, reg.host)
	ref := reg.host + "/team/demo:v1"

	if store.IsCached(ref) {
		t.Fatalf("expected ref %q not cached before pull", ref)
	}

	const waiters = 8
	start := make(chan struct{})
	results := make([]CachedImage, waiters)
	errs := make([]error, waiters)
	var wg sync.WaitGroup
	for i := 0; i < waiters; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			results[idx], errs[idx] = store.EnsureImage(context.Background(), ref)
		}(i)
	}
	close(start)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("waiter %d EnsureImage failed: %v", i, err)
		}
	}

	if got := reg.manifestHits.Load(); got != 1 {
		t.Fatalf("manifestHits = %d, want 1", got)
	}
	if got := reg.configHits.Load(); got != 1 {
		t.Fatalf("configHits = %d, want 1", got)
	}
	for d, cnt := range reg.blobHits {
		if got := cnt.Load(); got != 1 {
			t.Fatalf("blobHits[%s] = %d, want 1", d, got)
		}
	}

	first := results[0]
	if first.Ref != ref {
		t.Fatalf("CachedImage.Ref = %q, want %q", first.Ref, ref)
	}
	if first.ManifestDigest != reg.manifestHash {
		t.Fatalf("ManifestDigest = %q, want %q", first.ManifestDigest, reg.manifestHash)
	}
	if len(first.LayerDirs) != 2 || len(first.LayerWhiteouts) != 2 {
		t.Fatalf("unexpected layers count: dirs=%d whiteouts=%d", len(first.LayerDirs), len(first.LayerWhiteouts))
	}
	if !reflect.DeepEqual(first.Config, cfg) {
		t.Fatalf("Config = %+v, want %+v", first.Config, cfg)
	}

	// 验证磁盘 CAS 布局、根目录遍历权限与侧车隔离：layers/<hex>/ 须为 0755 且绝不能出现 .meta.json。
	for _, layerDir := range first.LayerDirs {
		hexName := filepath.Base(layerDir)
		wantLayerDir := filepath.Join(rootDir, "images", "layers", hexName)
		if layerDir != wantLayerDir {
			t.Fatalf("layerDir = %q, want %q", layerDir, wantLayerDir)
		}
		dirInfo, err := os.Lstat(layerDir)
		if err != nil {
			t.Fatalf("stat layerDir %s: %v", layerDir, err)
		}
		if dirInfo.Mode().Perm() != 0o755 {
			t.Fatalf("layerDir %s mode = %04o, want 0755", layerDir, dirInfo.Mode().Perm())
		}
		metaPath := layerDir + ".meta.json"
		if _, err := os.Stat(metaPath); err != nil {
			t.Fatalf("expected sidecar meta %s to exist: %v", metaPath, err)
		}
		blobPath := filepath.Join(rootDir, "images", "blobs", "sha256", hexName)
		if _, err := os.Stat(blobPath); err != nil {
			t.Fatalf("expected CAS blob %s to exist: %v", blobPath, err)
		}
		if err := filepath.WalkDir(layerDir, func(p string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if strings.HasSuffix(d.Name(), ".meta.json") || strings.HasPrefix(d.Name(), ".wh.") {
				t.Errorf("metadata leaked into layerDir: %s", p)
			}
			return nil
		}); err != nil {
			t.Fatalf("walk layerDir %s: %v", layerDir, err)
		}
	}
	sum := sha256.Sum256([]byte(ref))
	refIndexPath := filepath.Join(rootDir, "images", "refs", hex.EncodeToString(sum[:])+".json")
	if _, err := os.Stat(refIndexPath); err != nil {
		t.Fatalf("expected ref index %s to exist: %v", refIndexPath, err)
	}

	// 校验返回结果深拷贝隔离：修改 waiter 0 返回切片不应污染其他 waiter 或后续缓存读取。
	results[0].LayerDirs[0] = "mutated"
	results[0].Config.Env[0] = "MUTATED=1"
	if results[1].LayerDirs[0] == "mutated" || results[1].Config.Env[0] == "MUTATED=1" {
		t.Fatalf("single-flight results share mutable backing slices")
	}

	if !store.IsCached(ref) {
		t.Fatalf("expected IsCached(%q) == true", ref)
	}

	// 关闭 Registry 后依然能够完全离线命中缓存（包括只传 RootDir、不传 Client 的离线 Store）。
	reg.server.Close()
	offlineImg, err := store.EnsureImage(context.Background(), ref)
	if err != nil {
		t.Fatalf("offline EnsureImage failed: %v", err)
	}
	if offlineImg.ManifestDigest != reg.manifestHash || len(offlineImg.LayerDirs) != 2 {
		t.Fatalf("unexpected offline image: %+v", offlineImg)
	}

	offlineStore, err := NewStore(StoreConfig{RootDir: rootDir})
	if err != nil {
		t.Fatalf("NewStore offline: %v", err)
	}
	if !offlineStore.IsCached(ref) {
		t.Fatalf("expected offlineStore.IsCached == true")
	}
	if _, err := offlineStore.EnsureImage(context.Background(), ref); err != nil {
		t.Fatalf("offlineStore.EnsureImage failed: %v", err)
	}

	// 删除任意一层 .meta.json 侧车文件后，IsCached 必须返回 false。
	if err := os.Remove(offlineImg.LayerDirs[1] + ".meta.json"); err != nil {
		t.Fatalf("remove meta sidecar: %v", err)
	}
	if store.IsCached(ref) {
		t.Fatalf("expected IsCached == false when layer .meta.json is missing")
	}
}

func TestStoreSingleFlightWaiterCancellation(t *testing.T) {
	layer0 := buildTarGzBytes(t, []tarEntrySpec{
		{name: "hello.txt", typeflag: tar.TypeReg, mode: 0o644, body: "ok"},
	})

	var attempt atomic.Int64
	firstEntered := make(chan struct{})
	firstRelease := make(chan struct{})
	firstUpstreamCanceled := make(chan struct{}, 1)

	reg := newFakeOCIRegistry(t, "team/cancel", "v1", ImageConfig{Cmd: []string{"/bin/true"}}, [][]byte{layer0}, nil, func(r *http.Request) {
		n := attempt.Add(1)
		if n == 1 {
			close(firstEntered)
			select {
			case <-firstRelease:
			case <-r.Context().Done():
				select {
				case firstUpstreamCanceled <- struct{}{}:
				default:
				}
			}
		}
	})
	defer reg.server.Close()

	store := newTestStore(t, t.TempDir(), reg.host)
	ref := reg.host + "/team/cancel:v1"

	ctx1, cancel1 := context.WithCancel(context.Background())
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()

	errCh1 := make(chan error, 1)
	go func() {
		_, err := store.EnsureImage(ctx1, ref)
		errCh1 <- err
	}()
	<-firstEntered

	imgCh2 := make(chan CachedImage, 1)
	errCh2 := make(chan error, 1)
	go func() {
		img, err := store.EnsureImage(ctx2, ref)
		if err != nil {
			errCh2 <- err
			return
		}
		imgCh2 <- img
	}()
	// 等待第二个 waiter 注册到同一个 flight。
	time.Sleep(30 * time.Millisecond)

	// 取消 waiter 1 不应中断共享上游拉取，waiter 2 仍能正常完成。
	cancel1()
	if err := <-errCh1; !errors.Is(err, context.Canceled) {
		t.Fatalf("waiter1 err = %v, want context.Canceled", err)
	}
	select {
	case <-firstUpstreamCanceled:
		t.Fatalf("upstream pull canceled even though waiter2 is still active")
	case <-time.After(40 * time.Millisecond):
	}

	close(firstRelease)
	select {
	case img := <-imgCh2:
		if img.ManifestDigest != reg.manifestHash {
			t.Fatalf("waiter2 got unexpected digest %q", img.ManifestDigest)
		}
	case err := <-errCh2:
		t.Fatalf("waiter2 failed unexpectedly: %v", err)
	case <-time.After(3 * time.Second):
		t.Fatalf("waiter2 timed out")
	}
	if got := reg.manifestHits.Load(); got != 1 {
		t.Fatalf("manifestHits = %d, want 1", got)
	}

	// 验证全部 waiter 都取消时，共享上游请求立即被取消，且后续新请求可重新拉取成功。
	allCanceledEntered := make(chan struct{})
	allCanceledSeen := make(chan struct{}, 1)
	var attempt2 atomic.Int64
	reg2 := newFakeOCIRegistry(t, "team/cancelall", "v1", ImageConfig{Cmd: []string{"/bin/true"}}, [][]byte{layer0}, nil, func(r *http.Request) {
		if attempt2.Add(1) == 1 {
			close(allCanceledEntered)
			<-r.Context().Done()
			select {
			case allCanceledSeen <- struct{}{}:
			default:
			}
		}
	})
	defer reg2.server.Close()

	store2 := newTestStore(t, t.TempDir(), reg2.host)
	ref2 := reg2.host + "/team/cancelall:v1"

	c1, stop1 := context.WithCancel(context.Background())
	c2, stop2 := context.WithCancel(context.Background())
	e1 := make(chan error, 1)
	e2 := make(chan error, 1)
	go func() {
		_, err := store2.EnsureImage(c1, ref2)
		e1 <- err
	}()
	<-allCanceledEntered
	go func() {
		_, err := store2.EnsureImage(c2, ref2)
		e2 <- err
	}()
	time.Sleep(30 * time.Millisecond)

	stop1()
	stop2()
	if err := <-e1; !errors.Is(err, context.Canceled) {
		t.Fatalf("e1 = %v, want context.Canceled", err)
	}
	if err := <-e2; !errors.Is(err, context.Canceled) {
		t.Fatalf("e2 = %v, want context.Canceled", err)
	}
	select {
	case <-allCanceledSeen:
	case <-time.After(3 * time.Second):
		t.Fatalf("expected upstream pull context to cancel after all waiters canceled")
	}

	if _, err := store2.EnsureImage(context.Background(), ref2); err != nil {
		t.Fatalf("retry EnsureImage after all-cancel failed: %v", err)
	}
	if got := attempt2.Load(); got != 2 {
		t.Fatalf("attempt2 = %d, want 2", got)
	}
}

func TestStoreWhiteoutsAndVFSMerge(t *testing.T) {
	layer0 := buildTarGzBytes(t, []tarEntrySpec{
		{name: "dir/", typeflag: tar.TypeDir, mode: 0o555},
		{name: "dir/keep.txt", typeflag: tar.TypeReg, mode: 0o644, body: "keep"},
		{name: "dir/remove.txt", typeflag: tar.TypeReg, mode: 0o644, body: "gone"},
		{name: "sub/", typeflag: tar.TypeDir, mode: 0o755},
		{name: "sub/old.txt", typeflag: tar.TypeReg, mode: 0o644, body: "old"},
	})
	layer1 := buildTarGzBytes(t, []tarEntrySpec{
		{name: "dir/.wh.remove.txt", typeflag: tar.TypeReg, mode: 0o644, body: ""},
		{name: "sub/.wh..wh..opq", typeflag: tar.TypeReg, mode: 0o644, body: ""},
		{name: "sub/new.txt", typeflag: tar.TypeReg, mode: 0o644, body: "new"},
	})

	reg := newFakeOCIRegistry(t, "team/whiteout", "v1", ImageConfig{Cmd: []string{"/bin/true"}}, [][]byte{layer0, layer1}, nil, nil)
	defer reg.server.Close()

	store := newTestStore(t, t.TempDir(), reg.host)
	img, err := store.EnsureImage(context.Background(), reg.host+"/team/whiteout:v1")
	if err != nil {
		t.Fatalf("EnsureImage failed: %v", err)
	}
	if len(img.LayerWhiteouts) != 2 {
		t.Fatalf("len(LayerWhiteouts) = %d, want 2", len(img.LayerWhiteouts))
	}
	if !reflect.DeepEqual(img.LayerWhiteouts[1].Deleted, []string{"dir/remove.txt"}) {
		t.Fatalf("layer1 Deleted = %v, want [dir/remove.txt]", img.LayerWhiteouts[1].Deleted)
	}
	if !reflect.DeepEqual(img.LayerWhiteouts[1].OpaqueDirs, []string{"sub"}) {
		t.Fatalf("layer1 OpaqueDirs = %v, want [sub]", img.LayerWhiteouts[1].OpaqueDirs)
	}

	// 验证磁盘层目录中未残留 .wh.* 文件。
	for _, ld := range img.LayerDirs {
		if err := filepath.WalkDir(ld, func(p string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if strings.HasPrefix(d.Name(), ".wh.") {
				t.Errorf("whiteout marker leaked into layer dir: %s", p)
			}
			return nil
		}); err != nil {
			t.Fatalf("walk %s: %v", ld, err)
		}
	}

	dstDir := t.TempDir()
	if err := MergeVFSLayers(img.LayerDirs, img.LayerWhiteouts, dstDir); err != nil {
		t.Fatalf("MergeVFSLayers failed: %v", err)
	}

	gotKeep, err := os.ReadFile(filepath.Join(dstDir, "dir/keep.txt"))
	if err != nil || string(gotKeep) != "keep" {
		t.Fatalf("dir/keep.txt = %q (err=%v), want keep", string(gotKeep), err)
	}
	if _, err := os.Lstat(filepath.Join(dstDir, "dir/remove.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected dir/remove.txt deleted, err=%v", err)
	}
	if _, err := os.Lstat(filepath.Join(dstDir, "sub/old.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected sub/old.txt deleted, err=%v", err)
	}
	gotNew, err := os.ReadFile(filepath.Join(dstDir, "sub/new.txt"))
	if err != nil || string(gotNew) != "new" {
		t.Fatalf("sub/new.txt = %q (err=%v), want new", string(gotNew), err)
	}

	// 恢复目录权限为可写，避免 t.TempDir 清理只读目录告警。
	_ = os.Chmod(filepath.Join(dstDir, "dir"), 0o755)
	for _, ld := range img.LayerDirs {
		_ = os.Chmod(filepath.Join(ld, "dir"), 0o755)
	}
}

func TestStoreUncompressedTarLayer(t *testing.T) {
	rawLayer := buildTarBytes(t, []tarEntrySpec{
		{name: "data/", typeflag: tar.TypeDir, mode: 0o755},
		{name: "data/raw.txt", typeflag: tar.TypeReg, mode: 0o644, body: "plain-tar"},
	})
	reg := newFakeOCIRegistry(t, "team/raw", "v1", ImageConfig{Cmd: []string{"/bin/true"}}, [][]byte{rawLayer}, []string{"application/vnd.oci.image.layer.v1.tar"}, nil)
	defer reg.server.Close()

	store := newTestStore(t, t.TempDir(), reg.host)
	img, err := store.EnsureImage(context.Background(), reg.host+"/team/raw:v1")
	if err != nil {
		t.Fatalf("EnsureImage raw tar failed: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(img.LayerDirs[0], "data/raw.txt"))
	if err != nil || string(got) != "plain-tar" {
		t.Fatalf("raw.txt = %q (err=%v), want plain-tar", string(got), err)
	}
}

func TestMergeVFSLayersRejectsSymlinkEscape(t *testing.T) {
	outsideDir := t.TempDir()
	victimPath := filepath.Join(outsideDir, "victim.txt")
	if err := os.WriteFile(victimPath, []byte("must-survive"), 0o644); err != nil {
		t.Fatalf("write victim: %v", err)
	}

	layer0 := t.TempDir()
	if err := os.Symlink(outsideDir, filepath.Join(layer0, "escape")); err != nil {
		t.Fatalf("symlink escape: %v", err)
	}
	layer1 := t.TempDir()

	// 场景 1：Deleted 尝试穿透 dstDir 内已存在的 symlink 删除 dstDir 外文件（直接验证 whiteout 路径解析拒绝跟随 symlink）。
	dst1 := t.TempDir()
	if err := os.Symlink(outsideDir, filepath.Join(dst1, "escape")); err != nil {
		t.Fatalf("pre-seed dst1 symlink: %v", err)
	}
	err := MergeVFSLayers(
		[]string{layer1},
		[]LayerWhiteouts{{Deleted: []string{"escape/victim.txt"}}},
		dst1,
	)
	if !domain.IsPermanent(err) {
		t.Fatalf("expected permanent error for Deleted symlink traversal, got %v", err)
	}
	if data, rerr := os.ReadFile(victimPath); rerr != nil || string(data) != "must-survive" {
		t.Fatalf("victim file altered or deleted: data=%q err=%v", string(data), rerr)
	}

	// 场景 2：OpaqueDirs 尝试穿透 dstDir 内已存在的 symlink 清空 dstDir 外目录。
	dst2 := t.TempDir()
	if err := os.Symlink(outsideDir, filepath.Join(dst2, "escape")); err != nil {
		t.Fatalf("pre-seed dst2 symlink: %v", err)
	}
	err = MergeVFSLayers(
		[]string{layer1},
		[]LayerWhiteouts{{OpaqueDirs: []string{"escape"}}},
		dst2,
	)
	if !domain.IsPermanent(err) {
		t.Fatalf("expected permanent error for OpaqueDirs symlink traversal, got %v", err)
	}
	if data, rerr := os.ReadFile(victimPath); rerr != nil || string(data) != "must-survive" {
		t.Fatalf("victim file altered or deleted after opaque: data=%q err=%v", string(data), rerr)
	}

	// 场景 2b：相对 symlink 同样在 whiteout 阶段被拒绝（即使其目标位于 dstDir 内，防止绕过目录语义）。
	relL0 := t.TempDir()
	if err := os.MkdirAll(filepath.Join(relL0, "real"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(relL0, "real", "keep.txt"), []byte("keep-rel"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("real", filepath.Join(relL0, "alias")); err != nil {
		t.Fatal(err)
	}
	dst2b := t.TempDir()
	if err := MergeVFSLayers(
		[]string{relL0, layer1},
		[]LayerWhiteouts{{}, {Deleted: []string{"alias/keep.txt"}}},
		dst2b,
	); !domain.IsPermanent(err) {
		t.Fatalf("expected permanent error for relative symlink parent during whiteout, got %v", err)
	}
	if data, rerr := os.ReadFile(filepath.Join(dst2b, "real", "keep.txt")); rerr != nil || string(data) != "keep-rel" {
		t.Fatalf("real/keep.txt altered through relative symlink: data=%q err=%v", string(data), rerr)
	}

	// 场景 2c：lower layer 含绝对 symlink 时在拷贝阶段即被拒绝。
	dst2c := t.TempDir()
	if err := MergeVFSLayers([]string{layer0, layer1}, nil, dst2c); !domain.IsPermanent(err) {
		t.Fatalf("expected permanent error for absolute symlink in layer0, got %v", err)
	}

	// 场景 3：跨层多级相对软链接组合逃逸（单层各自合法）。
	chainL0 := t.TempDir()
	if err := os.MkdirAll(filepath.Join(chainL0, "a"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("..", filepath.Join(chainL0, "a", "sub")); err != nil {
		t.Fatal(err)
	}
	chainL1 := t.TempDir()
	if err := os.Symlink("a/sub/..", filepath.Join(chainL1, "esc")); err != nil {
		t.Fatal(err)
	}
	dst3 := t.TempDir()
	err = MergeVFSLayers([]string{chainL0, chainL1}, nil, dst3)
	if !domain.IsPermanent(err) {
		t.Fatalf("expected permanent error for cross-layer symlink chain escape, got %v", err)
	}

	// 场景 4：whiteout 删除安全符号链接本身，不影响其目标文件。
	safeL0 := t.TempDir()
	if err := os.MkdirAll(filepath.Join(safeL0, "dir"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(safeL0, "dir", "real.txt"), []byte("keep-real"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("real.txt", filepath.Join(safeL0, "dir", "link.txt")); err != nil {
		t.Fatal(err)
	}
	safeL1 := t.TempDir()
	dst4 := t.TempDir()
	if err := MergeVFSLayers(
		[]string{safeL0, safeL1},
		[]LayerWhiteouts{{}, {Deleted: []string{"dir/link.txt"}}},
		dst4,
	); err != nil {
		t.Fatalf("whiteout remove symlink itself failed: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(dst4, "dir", "link.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected symlink dir/link.txt removed, err=%v", err)
	}
	if data, err := os.ReadFile(filepath.Join(dst4, "dir", "real.txt")); err != nil || string(data) != "keep-real" {
		t.Fatalf("target dir/real.txt altered: data=%q err=%v", string(data), err)
	}
}

func TestMergeVFSLayersDirModesSkipsSymlinkAncestors(t *testing.T) {
	// lower 层创建只读目录 aaa/x(0555) 与真实目录 zzz/x(0755)（zzz/x 字典序大于 aaa/x，确保逆序时先恢复 zzz/x 再处理 aaa/x）；
	// upper 层将 aaa 替换为指向 zzz 的根内符号链接，恢复目录权限时绝不能穿过 aaa 篡改 zzz/x 权限。
	layer0 := t.TempDir()
	aaaX := filepath.Join(layer0, "aaa", "x")
	zzzX := filepath.Join(layer0, "zzz", "x")
	if err := os.MkdirAll(aaaX, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(aaaX, 0o555); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(zzzX, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(zzzX, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(aaaX, 0o755)
	})

	layer1 := t.TempDir()
	if err := os.Symlink("zzz", filepath.Join(layer1, "aaa")); err != nil {
		t.Fatal(err)
	}

	dst := t.TempDir()
	if err := MergeVFSLayers([]string{layer0, layer1}, nil, dst); err != nil {
		t.Fatalf("MergeVFSLayers failed: %v", err)
	}

	aaaInfo, err := os.Lstat(filepath.Join(dst, "aaa"))
	if err != nil {
		t.Fatalf("lstat dst/aaa: %v", err)
	}
	if aaaInfo.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("expected dst/aaa to be a symlink, got mode %v", aaaInfo.Mode())
	}

	zzzXInfo, err := os.Lstat(filepath.Join(dst, "zzz", "x"))
	if err != nil {
		t.Fatalf("lstat dst/zzz/x: %v", err)
	}
	if zzzXInfo.Mode().Perm() != 0o755 {
		t.Fatalf("dst/zzz/x mode = %04o, want 0755 (must not be mutated via replaced symlink aaa)", zzzXInfo.Mode().Perm())
	}
}

func TestResolveLaunchSpec(t *testing.T) {
	baseCfg := ImageConfig{
		Entrypoint: []string{"/bin/app"},
		Cmd:        []string{"--port=8080"},
		Env:        []string{"FOO=img", "BAR=1", "DSN=a=b=c", "NOEQUALS", "=emptykey"},
		WorkingDir: "/app",
		User:       "1000:2000",
	}

	t.Run("inherit and merge env", func(t *testing.T) {
		in := LaunchSpec{
			Env: map[string]string{"FOO": "override", "EXTRA": "x"},
		}
		got, err := ResolveLaunchSpec(in, baseCfg)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := LaunchSpec{
			Command: []string{"/bin/app"},
			Args:    []string{"--port=8080"},
			Env:     map[string]string{"FOO": "override", "BAR": "1", "DSN": "a=b=c", "EXTRA": "x"},
			WorkDir: "/app",
			User:    "1000:2000",
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("got %+v, want %+v", got, want)
		}
		// 深拷贝隔离校验。
		got.Command[0] = "mutated"
		got.Args[0] = "mutated"
		got.Env["FOO"] = "mutated"
		if baseCfg.Entrypoint[0] != "/bin/app" || baseCfg.Cmd[0] != "--port=8080" || in.Env["FOO"] != "override" {
			t.Fatalf("ResolveLaunchSpec mutated or shared caller slices/maps")
		}
	})

	t.Run("command overrides entrypoint and ignores cmd", func(t *testing.T) {
		got, err := ResolveLaunchSpec(LaunchSpec{Command: []string{"/bin/sh"}}, baseCfg)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !reflect.DeepEqual(got.Command, []string{"/bin/sh"}) || len(got.Args) != 0 {
			t.Fatalf("got cmd=%v args=%v, want [/bin/sh] []", got.Command, got.Args)
		}
	})

	t.Run("args override cmd while keeping entrypoint", func(t *testing.T) {
		got, err := ResolveLaunchSpec(LaunchSpec{Args: []string{"--port=9090"}}, baseCfg)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !reflect.DeepEqual(got.Command, []string{"/bin/app"}) || !reflect.DeepEqual(got.Args, []string{"--port=9090"}) {
			t.Fatalf("got cmd=%v args=%v", got.Command, got.Args)
		}
	})

	t.Run("cmd only splits into command and args", func(t *testing.T) {
		got, err := ResolveLaunchSpec(LaunchSpec{}, ImageConfig{Cmd: []string{"/bin/echo", "hello"}})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !reflect.DeepEqual(got.Command, []string{"/bin/echo"}) || !reflect.DeepEqual(got.Args, []string{"hello"}) {
			t.Fatalf("got cmd=%v args=%v", got.Command, got.Args)
		}
	})

	t.Run("non-numeric image user fails permanent unless overridden", func(t *testing.T) {
		cfg := ImageConfig{Entrypoint: []string{"/bin/app"}, User: "appuser"}
		if _, err := ResolveLaunchSpec(LaunchSpec{}, cfg); !domain.IsPermanent(err) {
			t.Fatalf("expected permanent error for non-numeric image user, got %v", err)
		}
		got, err := ResolveLaunchSpec(LaunchSpec{User: "1000"}, cfg)
		if err != nil {
			t.Fatalf("expected numeric user override to succeed, got %v", err)
		}
		if got.User != "1000" {
			t.Fatalf("got User = %q, want 1000", got.User)
		}
	})

	t.Run("missing command entrypoint and cmd fails permanent", func(t *testing.T) {
		if _, err := ResolveLaunchSpec(LaunchSpec{}, ImageConfig{}); !domain.IsPermanent(err) {
			t.Fatalf("expected permanent error for empty command/entrypoint/cmd, got %v", err)
		}
	})
}

func TestStoreCorruptDigestValidGzipLayerIsPermanent(t *testing.T) {
	// 1. 构造不含 tar 尾随双零块的 gzip 流并翻转尾部 CRC32 字节：
	// tar.Reader 会读至 gzip 流结尾并触发 gzip.ErrChecksum（若带双零块则 tar 会提前返回 io.EOF 漏过 trailer），
	// 且该损坏字节流本身与 manifest 摘要一致，用来验证摘要通过后的损坏载荷仍被判为永久错误。
	var rawNoEOF bytes.Buffer
	tw := tar.NewWriter(&rawNoEOF)
	body := []byte("hello-corrupt-test")
	if err := tw.WriteHeader(&tar.Header{
		Name:     "app.txt",
		Typeflag: tar.TypeReg,
		Mode:     0o644,
		Size:     int64(len(body)),
	}); err != nil {
		t.Fatalf("write tar header: %v", err)
	}
	if _, err := tw.Write(body); err != nil {
		t.Fatalf("write tar body: %v", err)
	}
	if err := tw.Flush(); err != nil {
		t.Fatalf("flush tar: %v", err)
	}
	var noEOFGz bytes.Buffer
	gw := gzip.NewWriter(&noEOFGz)
	if _, err := gw.Write(rawNoEOF.Bytes()); err != nil {
		t.Fatalf("gzip write: %v", err)
	}
	if err := gw.Close(); err != nil {
		t.Fatalf("gzip close: %v", err)
	}
	badChecksumGz := append([]byte(nil), noEOFGz.Bytes()...)
	badChecksumGz[len(badChecksumGz)-5] ^= 0xff

	// 2. 截断 gzip 流：触发 io.ErrUnexpectedEOF，同样属于摘要通过后的确定性损坏载荷。
	validGz := buildTarGzBytes(t, []tarEntrySpec{
		{name: "app.txt", typeflag: tar.TypeReg, mode: 0o644, body: "hello-corrupt-test"},
	})
	truncatedGz := append([]byte(nil), validGz[:len(validGz)/2]...)

	for _, tc := range []struct {
		name    string
		layer   []byte
		wantErr error
	}{
		{name: "bad_gzip_checksum", layer: badChecksumGz, wantErr: gzip.ErrChecksum},
		{name: "truncated_gzip_stream", layer: truncatedGz, wantErr: io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reg := newFakeOCIRegistry(t, "team/"+tc.name, "v1", ImageConfig{Cmd: []string{"/bin/true"}}, [][]byte{tc.layer}, nil, nil)
			defer reg.server.Close()

			store := newTestStore(t, t.TempDir(), reg.host)
			_, err := store.EnsureImage(context.Background(), reg.host+"/team/"+tc.name+":v1")
			if err == nil {
				t.Fatalf("expected EnsureImage to fail for %s", tc.name)
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected error wrapping %v for %s, got: %v", tc.wantErr, tc.name, err)
			}
			if !domain.IsPermanent(err) {
				t.Fatalf("expected permanent error for digest-valid corrupt layer (%s), got: %v", tc.name, err)
			}
		})
	}
}

// newMultiImageFakeRegistry 构造支持多个 repo:tag 与共享层 blob 的测试 Registry。
func newMultiImageFakeRegistry(t *testing.T, onBlob func(repo, digest string)) (host string, addImage func(repo, tag string, cfg ImageConfig, layers [][]byte) (ref, manifestDigest, cfgDigest string, layerDigests []string)) {
	t.Helper()
	var mu sync.Mutex
	manifests := make(map[string][]byte)
	manifestDigests := make(map[string]string)
	blobs := make(map[string][]byte)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, "/v2/")
		if idx := strings.Index(path, "/manifests/"); idx > 0 {
			repo := path[:idx]
			tagOrDigest := path[idx+len("/manifests/"):]
			key := repo + "@" + tagOrDigest
			mu.Lock()
			data, ok := manifests[key]
			md := manifestDigests[key]
			mu.Unlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", mediaTypeOCIManifest)
			w.Header().Set("Docker-Content-Digest", md)
			_, _ = w.Write(data)
			return
		}
		if idx := strings.Index(path, "/blobs/"); idx > 0 {
			repo := path[:idx]
			digest := path[idx+len("/blobs/"):]
			if onBlob != nil {
				onBlob(repo, digest)
			}
			mu.Lock()
			data, ok := blobs[digest]
			mu.Unlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Docker-Content-Digest", digest)
			_, _ = w.Write(data)
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)

	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatalf("parse registry url: %v", err)
	}
	host = u.Host
	addImage = func(repo, tag string, cfg ImageConfig, layers [][]byte) (string, string, string, []string) {
		cfgPayload, err := json.Marshal(struct {
			Config ImageConfig `json:"config"`
		}{Config: cfg})
		if err != nil {
			t.Fatalf("marshal config: %v", err)
		}
		cfgDigest := digestOf(cfgPayload)
		descs := make([]Descriptor, 0, len(layers))
		layerDigests := make([]string, 0, len(layers))

		mu.Lock()
		blobs[cfgDigest] = cfgPayload
		for _, data := range layers {
			d := digestOf(data)
			blobs[d] = data
			layerDigests = append(layerDigests, d)
			descs = append(descs, Descriptor{
				MediaType: "application/vnd.oci.image.layer.v1.tar+gzip",
				Digest:    d,
				Size:      int64(len(data)),
			})
		}
		manifest := Manifest{
			SchemaVersion: 2,
			MediaType:     mediaTypeOCIManifest,
			Config: Descriptor{
				MediaType: "application/vnd.oci.image.config.v1+json",
				Digest:    cfgDigest,
				Size:      int64(len(cfgPayload)),
			},
			Layers: descs,
		}
		manifestBytes, err := json.Marshal(manifest)
		if err != nil {
			mu.Unlock()
			t.Fatalf("marshal manifest: %v", err)
		}
		md := digestOf(manifestBytes)
		manifests[repo+"@"+tag] = manifestBytes
		manifestDigests[repo+"@"+tag] = md
		manifests[repo+"@"+md] = manifestBytes
		manifestDigests[repo+"@"+md] = md
		mu.Unlock()
		return host + "/" + repo + ":" + tag, md, cfgDigest, layerDigests
	}
	return host, addImage
}

func TestOCIStoreGCCannotDeletePinnedOrPullingLayer(t *testing.T) {
	t.Run("pinned_and_shared_layers", func(t *testing.T) {
		host, addImage := newMultiImageFakeRegistry(t, nil)
		sharedLayer := buildTarGzBytes(t, []tarEntrySpec{
			{name: "shared.txt", typeflag: tar.TypeReg, mode: 0o644, body: "shared-content"},
		})
		layerA := buildTarGzBytes(t, []tarEntrySpec{
			{name: "a.txt", typeflag: tar.TypeReg, mode: 0o644, body: "image-a-only"},
		})
		layerB := buildTarGzBytes(t, []tarEntrySpec{
			{name: "b.txt", typeflag: tar.TypeReg, mode: 0o644, body: "image-b-only"},
		})

		refA, _, cfgA, digestsA := addImage("team/a", "v1", ImageConfig{Cmd: []string{"/bin/a"}}, [][]byte{sharedLayer, layerA})
		refB, _, cfgB, digestsB := addImage("team/b", "v1", ImageConfig{Cmd: []string{"/bin/b"}}, [][]byte{sharedLayer, layerB})
		sharedHex := strings.TrimPrefix(digestsA[0], "sha256:")
		hexA := strings.TrimPrefix(digestsA[1], "sha256:")
		hexB := strings.TrimPrefix(digestsB[1], "sha256:")

		rootDir := t.TempDir()
		store := newTestStore(t, rootDir, host)

		if _, err := store.EnsureImage(context.Background(), refA); err != nil {
			t.Fatalf("EnsureImage refA: %v", err)
		}
		if _, err := store.EnsureImage(context.Background(), refB); err != nil {
			t.Fatalf("EnsureImage refB: %v", err)
		}

		// 使用 oci:// 别名 pin，验证 PinRef 规范化后可保护对应引用且 unpin 幂等。
		unpinA, err := store.PinRef("oci://" + refA)
		if err != nil {
			t.Fatalf("PinRef refA: %v", err)
		}

		res, err := store.CollectGarbage(nil, 0)
		if err != nil {
			t.Fatalf("CollectGarbage failed: %v", err)
		}
		if !store.IsCached(refA) {
			t.Fatalf("expected pinned refA to remain cached")
		}
		if store.IsCached(refB) {
			t.Fatalf("expected unpinned refB to be evicted")
		}
		if res.ReclaimedBytes <= 0 {
			t.Fatalf("expected ReclaimedBytes > 0, got %d", res.ReclaimedBytes)
		}
		if len(res.RemovedRefs) != 1 || res.RemovedRefs[0] != refB {
			t.Fatalf("RemovedRefs = %v, want [%s]", res.RemovedRefs, refB)
		}
		for _, wantSurvive := range []string{
			filepath.Join(rootDir, "images", "layers", sharedHex),
			filepath.Join(rootDir, "images", "layers", sharedHex+".meta.json"),
			filepath.Join(rootDir, "images", "blobs", "sha256", sharedHex),
			filepath.Join(rootDir, "images", "layers", hexA),
			filepath.Join(rootDir, "images", "layers", hexA+".meta.json"),
			filepath.Join(rootDir, "images", "blobs", "sha256", hexA),
			filepath.Join(rootDir, "images", "blobs", "sha256", strings.TrimPrefix(cfgA, "sha256:")),
		} {
			if _, err := os.Lstat(wantSurvive); err != nil {
				t.Fatalf("expected pinned/shared artifact %s to survive GC: %v", wantSurvive, err)
			}
		}
		for _, wantGone := range []string{
			filepath.Join(rootDir, "images", "layers", hexB),
			filepath.Join(rootDir, "images", "layers", hexB+".meta.json"),
			filepath.Join(rootDir, "images", "blobs", "sha256", hexB),
			filepath.Join(rootDir, "images", "blobs", "sha256", strings.TrimPrefix(cfgB, "sha256:")),
		} {
			if _, err := os.Lstat(wantGone); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("expected unreferenced artifact %s to be deleted, err=%v", wantGone, err)
			}
		}

		keys, err := store.CachedLayerKeys([]string{refA})
		if err != nil {
			t.Fatalf("CachedLayerKeys failed: %v", err)
		}
		if !keys[sharedHex] || !keys[hexA] || keys[hexB] {
			t.Fatalf("unexpected CachedLayerKeys: %v", keys)
		}

		// 重复调用 unpin 必须幂等且不引发异常计数下溢。
		unpinA()
		unpinA()
		if _, err := store.CollectGarbage(nil, 0); err != nil {
			t.Fatalf("second CollectGarbage failed: %v", err)
		}
		if store.IsCached(refA) {
			t.Fatalf("expected refA evicted after unpin")
		}
		if _, err := os.Lstat(filepath.Join(rootDir, "images", "layers", sharedHex)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected shared layer deleted after all refs evicted, err=%v", err)
		}
	})

	t.Run("mid_flight_multilayer_pull_protected", func(t *testing.T) {
		layer0 := buildTarGzBytes(t, []tarEntrySpec{
			{name: "base.txt", typeflag: tar.TypeReg, mode: 0o644, body: "layer0-ok"},
		})
		layer1 := buildTarGzBytes(t, []tarEntrySpec{
			{name: "top.txt", typeflag: tar.TypeReg, mode: 0o644, body: "layer1-ok"},
		})
		junkLayer := buildTarGzBytes(t, []tarEntrySpec{
			{name: "junk.txt", typeflag: tar.TypeReg, mode: 0o644, body: "remove-me"},
		})

		layer1Digest := digestOf(layer1)
		layer1Entered := make(chan struct{})
		releaseLayer1 := make(chan struct{})
		var enteredOnce sync.Once

		host, addImage := newMultiImageFakeRegistry(t, func(repo, digest string) {
			if repo == "team/slow" && digest == layer1Digest {
				enteredOnce.Do(func() { close(layer1Entered) })
				<-releaseLayer1
			}
		})
		refSlow, _, slowCfgDigest, slowDigests := addImage("team/slow", "v1", ImageConfig{Cmd: []string{"/bin/slow"}}, [][]byte{layer0, layer1})
		refJunk, _, _, _ := addImage("team/junk", "v1", ImageConfig{Cmd: []string{"/bin/junk"}}, [][]byte{junkLayer})
		hex0 := strings.TrimPrefix(slowDigests[0], "sha256:")
		slowCfgHex := strings.TrimPrefix(slowCfgDigest, "sha256:")

		rootDir := t.TempDir()
		store := newTestStore(t, rootDir, host)

		if _, err := store.EnsureImage(context.Background(), refJunk); err != nil {
			t.Fatalf("EnsureImage refJunk: %v", err)
		}

		pullErrCh := make(chan error, 1)
		go func() {
			_, err := store.EnsureImage(context.Background(), refSlow)
			pullErrCh <- err
		}()

		select {
		case <-layer1Entered:
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for slow pull to reach layer1")
		}

		// 此时 layer0 已完整解包落盘，layer1 仍阻塞在屏障；并发 GC 绝不能删掉 layer0 或 config blob。
		if _, err := os.Lstat(filepath.Join(rootDir, "images", "layers", hex0)); err != nil {
			t.Fatalf("expected layer0 already extracted before layer1 barrier: %v", err)
		}

		res, err := store.CollectGarbage(nil, 0)
		if err != nil {
			close(releaseLayer1)
			t.Fatalf("concurrent CollectGarbage failed: %v", err)
		}
		if len(res.RemovedRefs) != 1 || res.RemovedRefs[0] != refJunk {
			t.Fatalf("expected only refJunk removed, got %v", res.RemovedRefs)
		}
		for _, wantAlive := range []string{
			filepath.Join(rootDir, "images", "layers", hex0),
			filepath.Join(rootDir, "images", "layers", hex0+".meta.json"),
			filepath.Join(rootDir, "images", "blobs", "sha256", hex0),
			filepath.Join(rootDir, "images", "blobs", "sha256", slowCfgHex),
		} {
			if _, err := os.Lstat(wantAlive); err != nil {
				close(releaseLayer1)
				t.Fatalf("concurrent GC deleted in-flight artifact %s: %v", wantAlive, err)
			}
		}

		close(releaseLayer1)
		if err := <-pullErrCh; err != nil {
			t.Fatalf("slow EnsureImage failed after GC: %v", err)
		}
		if !store.IsCached(refSlow) {
			t.Fatalf("expected refSlow cached after pull finished")
		}
	})

	t.Run("max_unused_bytes_retains_newest_within_budget", func(t *testing.T) {
		host, addImage := newMultiImageFakeRegistry(t, nil)
		mkLayer := func(tag, payload string) []byte {
			return buildTarGzBytes(t, []tarEntrySpec{
				{name: tag + ".txt", typeflag: tar.TypeReg, mode: 0o644, body: payload},
			})
		}
		payload := strings.Repeat("x", 4096)
		refOld, _, _, oldDigests := addImage("team/old", "v1", ImageConfig{Cmd: []string{"/bin/old"}}, [][]byte{mkLayer("old", payload)})
		refMid, _, _, midDigests := addImage("team/mid", "v1", ImageConfig{Cmd: []string{"/bin/mid"}}, [][]byte{mkLayer("mid", payload)})
		refNew, _, _, newDigests := addImage("team/new", "v1", ImageConfig{Cmd: []string{"/bin/new"}}, [][]byte{mkLayer("new", payload)})

		rootDir := t.TempDir()
		store := newTestStore(t, rootDir, host)
		for _, r := range []string{refOld, refMid, refNew} {
			if _, err := store.EnsureImage(context.Background(), r); err != nil {
				t.Fatalf("EnsureImage(%s): %v", r, err)
			}
		}

		baseTime := time.Now().Add(-time.Minute)
		setRefMtime := func(rawRef string, mt time.Time) {
			ref, _ := ParseReference(rawRef)
			p := store.refIndexPath(ref)
			if err := os.Chtimes(p, mt, mt); err != nil {
				t.Fatalf("Chtimes(%s): %v", p, err)
			}
		}
		setRefMtime(refOld, baseTime)
		setRefMtime(refMid, baseTime.Add(10*time.Second))
		setRefMtime(refNew, baseTime.Add(20*time.Second))

		// 计算 refNew 的实际独占字节预算（仅保留 newest，淘汰 mid 与 old）。
		newRefObj, _ := ParseReference(refNew)
		newRefSize := mustPathBytes(t, store.refIndexPath(newRefObj))
		newLayerDir, newMetaPath, _ := store.layerPaths(newDigests[0])
		newBlobPath, _ := store.blobPath(newDigests[0])
		budget := newRefSize + mustPathBytes(t, newLayerDir) + mustPathBytes(t, newMetaPath) + mustPathBytes(t, newBlobPath) + 4096

		res, err := store.CollectGarbage(nil, budget)
		if err != nil {
			t.Fatalf("CollectGarbage with budget failed: %v", err)
		}
		if !store.IsCached(refNew) {
			t.Fatalf("expected newest refNew to survive within budget %d", budget)
		}
		if store.IsCached(refMid) || store.IsCached(refOld) {
			t.Fatalf("expected older refMid and refOld evicted, removed=%v", res.RemovedRefs)
		}
		for _, evictedHex := range []string{
			strings.TrimPrefix(oldDigests[0], "sha256:"),
			strings.TrimPrefix(midDigests[0], "sha256:"),
		} {
			if _, err := os.Lstat(filepath.Join(rootDir, "images", "layers", evictedHex)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("expected evicted layer %s deleted, err=%v", evictedHex, err)
			}
		}
		if _, err := os.Lstat(filepath.Join(rootDir, "images", "layers", strings.TrimPrefix(newDigests[0], "sha256:"))); err != nil {
			t.Fatalf("expected refNew layer preserved: %v", err)
		}
	})

	t.Run("malformed_ref_skipped_and_orphan_meta_cleaned", func(t *testing.T) {
		rootDir := t.TempDir()
		store := newTestStore(t, rootDir, "")

		corruptRef := filepath.Join(rootDir, "images", "refs", "corrupt.json")
		if err := os.WriteFile(corruptRef, []byte("{bad-json"), 0o644); err != nil {
			t.Fatalf("write corrupt ref: %v", err)
		}
		orphanHex := strings.Repeat("a", 64)
		orphanMeta := filepath.Join(rootDir, "images", "layers", orphanHex+".meta.json")
		if err := os.WriteFile(orphanMeta, []byte(`{}`), 0o644); err != nil {
			t.Fatalf("write orphan meta: %v", err)
		}
		tmpLayerDir := filepath.Join(rootDir, "images", "layers", ".layer-tmp-active")
		if err := os.MkdirAll(tmpLayerDir, 0o755); err != nil {
			t.Fatalf("mkdir tmpLayerDir: %v", err)
		}

		if _, err := store.CollectGarbage(nil, 0); err != nil {
			t.Fatalf("CollectGarbage failed: %v", err)
		}
		if _, err := os.Lstat(corruptRef); err != nil {
			t.Fatalf("expected malformed ref file left untouched: %v", err)
		}
		if _, err := os.Lstat(orphanMeta); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected orphan meta removed, err=%v", err)
		}
		if _, err := os.Lstat(tmpLayerDir); err != nil {
			t.Fatalf("expected in-progress .layer-tmp-* dir untouched: %v", err)
		}
	})
}

func mustPathBytes(t *testing.T, p string) int64 {
	t.Helper()
	var total int64
	if err := filepath.WalkDir(p, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		if !info.IsDir() {
			total += info.Size()
		}
		return nil
	}); err != nil {
		t.Fatalf("walk %s: %v", p, err)
	}
	return total
}
