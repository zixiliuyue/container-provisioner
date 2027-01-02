package oci

import (
	"bufio"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

const (
	layerMetaSuffix = ".meta.json"
)

var (
	gzipMagic           = []byte{0x1f, 0x8b}
	zstdMagic           = []byte{0x28, 0xb5, 0x2f, 0xfd}
	errSymlinkComponent = errors.New("symlink component encountered")
)

// LayerWhiteouts 记录单个 OCI 镜像层解包时提取出的 whiteout 元数据。
// 该数据写入层目录外的兄弟侧车文件 layers/<hex>.meta.json，保证 OverlayFS lowerdir 仅包含纯净 rootfs 内容。
type LayerWhiteouts struct {
	Deleted    []string `json:"deleted,omitempty"`
	OpaqueDirs []string `json:"opaque_dirs,omitempty"`
}

func (w LayerWhiteouts) clone() LayerWhiteouts {
	return LayerWhiteouts{
		Deleted:    cloneStrings(w.Deleted),
		OpaqueDirs: cloneStrings(w.OpaqueDirs),
	}
}

// CachedImage 表示已完整落盘校验的 OCI 镜像及按 bottom-up 顺序排列的只读层目录。
type CachedImage struct {
	Ref            string           `json:"ref"`
	ManifestDigest string           `json:"manifest_digest"`
	Config         ImageConfig      `json:"config"`
	LayerDirs      []string         `json:"layer_dirs"`
	LayerWhiteouts []LayerWhiteouts `json:"layer_whiteouts"`
}

func (c CachedImage) clone() CachedImage {
	out := CachedImage{
		Ref:            c.Ref,
		ManifestDigest: c.ManifestDigest,
		Config: ImageConfig{
			Entrypoint: cloneStrings(c.Config.Entrypoint),
			Cmd:        cloneStrings(c.Config.Cmd),
			Env:        cloneStrings(c.Config.Env),
			WorkingDir: c.Config.WorkingDir,
			User:       c.Config.User,
		},
		LayerDirs: cloneStrings(c.LayerDirs),
	}
	if len(c.LayerWhiteouts) > 0 {
		out.LayerWhiteouts = make([]LayerWhiteouts, len(c.LayerWhiteouts))
		for i, w := range c.LayerWhiteouts {
			out.LayerWhiteouts[i] = w.clone()
		}
	}
	return out
}

// GCResult 描述一次本地 OCI 镜像垃圾回收移除的引用、层、blob 及释放的总字节数。
type GCResult struct {
	RemovedRefs    []string
	RemovedLayers  []string
	RemovedBlobs   []string
	ReclaimedBytes int64
}

// refIndex 为 refs/<safe-hash>.json 的持久化结构，通过内容寻址 layer digest 关联层目录与侧车元数据。
type refIndex struct {
	Ref            string      `json:"ref"`
	ManifestDigest string      `json:"manifest_digest"`
	Config         ImageConfig `json:"config"`
	ConfigDigest   string      `json:"config_digest,omitempty"`
	Layers         []string    `json:"layers"`
}

// StoreConfig 定义本地 OCI 内容寻址缓存的配置参数。
type StoreConfig struct {
	RootDir       string
	Client        *Client
	MaxLayerBytes int64
}

type flight struct {
	done     chan struct{}
	cancel   context.CancelFunc
	waiters  int
	finished bool
	img      CachedImage
	err      error
}

type refCountMutex struct {
	mu   sync.Mutex
	refs int
}

// Store 管理 `<RootDir>/images/{blobs,layers,refs}` 本地内容寻址缓存与并发 Single-Flight 拉取去重。
type Store struct {
	rootDir       string
	blobsDir      string
	layersDir     string
	refsDir       string
	client        *Client
	maxLayerBytes int64

	// gcMu 协调 refs 索引读写/提交与 CollectGarbage 独占清理，避免 GC 在加载或提交 ref 瞬间撕裂状态。
	// 严格锁序：gcMu -> mu；gcMu -> pinsMu；gcMu -> layerLocks[d] -> pinsMu；layerMu 仅作为获取/释放锁的叶子锁。
	gcMu              sync.RWMutex
	mu                sync.Mutex
	flights           map[string]*flight
	pinsMu            sync.Mutex
	pinnedRefs        map[string]int
	activePullDigests map[string]int
	layerMu           sync.Mutex
	layerLocks        map[string]*refCountMutex
}

// NewStore 初始化本地 OCI 镜像缓存目录结构。
// Client 允许为 nil（纯离线读缓存场景）；未命中缓存且需要拉取时才返回 ErrPermanent。
func NewStore(cfg StoreConfig) (*Store, error) {
	rootDir := strings.TrimSpace(cfg.RootDir)
	if rootDir == "" {
		return nil, domain.MarkPermanent(errors.New("oci store RootDir must not be empty"))
	}
	maxLayerBytes := cfg.MaxLayerBytes
	if maxLayerBytes <= 0 {
		maxLayerBytes = defaultMaxTotalBytes
	}

	imagesDir := filepath.Join(rootDir, "images")
	blobsDir := filepath.Join(imagesDir, "blobs")
	layersDir := filepath.Join(imagesDir, "layers")
	refsDir := filepath.Join(imagesDir, "refs")
	for _, dir := range []string{blobsDir, layersDir, refsDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("create oci store dir %s: %w", dir, err)
		}
	}

	return &Store{
		rootDir:           rootDir,
		blobsDir:          blobsDir,
		layersDir:         layersDir,
		refsDir:           refsDir,
		client:            cfg.Client,
		maxLayerBytes:     maxLayerBytes,
		flights:           make(map[string]*flight),
		pinnedRefs:        make(map[string]int),
		activePullDigests: make(map[string]int),
		layerLocks:        make(map[string]*refCountMutex),
	}, nil
}

// PinRef 规整化并锁定指定镜像引用，防止其索引、层与 blob 在拉取前或拉取到挂载之间被 CollectGarbage 回收。
// 返回的 unpin 闭包通过 sync.Once 保证并发与重复调用均幂等。
func (s *Store) PinRef(rawRef string) (func(), error) {
	ref, err := ParseReference(rawRef)
	if err != nil {
		return nil, err
	}
	key := ref.String()
	s.pinsMu.Lock()
	s.pinnedRefs[key]++
	s.pinsMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			s.pinsMu.Lock()
			if cnt := s.pinnedRefs[key]; cnt <= 1 {
				delete(s.pinnedRefs, key)
			} else {
				s.pinnedRefs[key] = cnt - 1
			}
			s.pinsMu.Unlock()
		})
	}, nil
}

func (s *Store) trackActivePullDigests(digests []string) {
	if len(digests) == 0 {
		return
	}
	s.pinsMu.Lock()
	for _, d := range digests {
		s.activePullDigests[d]++
	}
	s.pinsMu.Unlock()
}

func (s *Store) untrackActivePullDigests(digests []string) {
	if len(digests) == 0 {
		return
	}
	s.pinsMu.Lock()
	for _, d := range digests {
		if cnt := s.activePullDigests[d]; cnt <= 1 {
			delete(s.activePullDigests, d)
		} else {
			s.activePullDigests[d] = cnt - 1
		}
	}
	s.pinsMu.Unlock()
}

func (s *Store) isDigestActivePull(digest string) bool {
	if digest == "" {
		return false
	}
	s.pinsMu.Lock()
	active := s.activePullDigests[digest] > 0
	s.pinsMu.Unlock()
	return active
}

// IsCached 检查规整化引用索引及其全部依赖层目录和 `.meta.json` 侧车文件是否完整存在于本地磁盘。
func (s *Store) IsCached(rawRef string) bool {
	ref, err := ParseReference(rawRef)
	if err != nil || ref.Registry == "" {
		return false
	}
	s.gcMu.RLock()
	_, err = s.loadCachedImage(ref)
	s.gcMu.RUnlock()
	return err == nil
}

// EnsureImage 保证指定 OCI 镜像完整缓存于本地并返回只读层路径与元数据。
// 并发请求同一规整化引用时通过 Single-Flight 复用同一次上游拉取；仅当全部等待方均取消时才会取消共享拉取。
func (s *Store) EnsureImage(ctx context.Context, rawRef string) (CachedImage, error) {
	ref, err := ParseReference(rawRef)
	if err != nil {
		return CachedImage{}, err
	}
	if ref.Registry == "" {
		return CachedImage{}, domain.MarkPermanent(fmt.Errorf("local oci reference %q is not supported by remote store", ref.String()))
	}
	if err := ctx.Err(); err != nil {
		return CachedImage{}, err
	}
	s.gcMu.RLock()
	if img, err := s.loadCachedImage(ref); err == nil {
		s.gcMu.RUnlock()
		return img, nil
	}

	key := ref.String()
	s.mu.Lock()
	if img, err := s.loadCachedImage(ref); err == nil {
		s.mu.Unlock()
		s.gcMu.RUnlock()
		return img, nil
	}
	f, ok := s.flights[key]
	if !ok {
		if s.client == nil {
			s.mu.Unlock()
			s.gcMu.RUnlock()
			return CachedImage{}, domain.MarkPermanent(fmt.Errorf("oci image %q is not cached and no registry client is configured", key))
		}
		// 共享拉取使用独立根 context，避免单个 waiter 提前取消误杀其余并发等待方。
		pullCtx, cancel := context.WithCancel(context.Background())
		f = &flight{
			done:    make(chan struct{}),
			cancel:  cancel,
			waiters: 1,
		}
		s.flights[key] = f
		go s.runFlight(key, ref, pullCtx, f)
	} else {
		f.waiters++
	}
	s.mu.Unlock()
	// 在释放 gcMu.RLock 之前完成 flight 登记，杜绝缓存未命中到 flight 注册之间的 GC 空窗。
	s.gcMu.RUnlock()

	select {
	case <-f.done:
		return f.img.clone(), f.err
	case <-ctx.Done():
		s.releaseWaiter(key, f)
		return CachedImage{}, ctx.Err()
	}
}

func (s *Store) runFlight(key string, ref Reference, pullCtx context.Context, f *flight) {
	img, err := s.pullAndCache(pullCtx, ref)
	f.cancel()

	s.mu.Lock()
	f.img = img
	f.err = err
	f.finished = true
	// 仅在 map 仍指向当前 flight 时移除，防止全取消后新起的 flight 被旧协程误删。
	if s.flights[key] == f {
		delete(s.flights, key)
	}
	s.mu.Unlock()
	close(f.done)
}

func (s *Store) releaseWaiter(key string, f *flight) {
	s.mu.Lock()
	f.waiters--
	shouldCancel := f.waiters == 0 && !f.finished
	if shouldCancel {
		// 立即从 map 摘除即将取消的 flight，确保后续新调用方创建全新拉取而不挂载到已取消实例。
		if s.flights[key] == f {
			delete(s.flights, key)
		}
	}
	s.mu.Unlock()
	if shouldCancel {
		f.cancel()
	}
}

func (s *Store) pullAndCache(ctx context.Context, ref Reference) (CachedImage, error) {
	manifestDigest, manifest, imgCfg, cfgBytes, err := s.client.FetchManifestAndConfig(ctx, ref)
	if err != nil {
		return CachedImage{}, err
	}

	// 在写入 config blob 与逐层下载解包之前预先登记所有 manifest/config/layer digest；
	// 配合下方 gcMu.RLock() 提交 refIndex 完成后再 defer 释放计数，保证多阶段拉取早落盘层不被并发 GC 误删。
	tracked := make([]string, 0, len(manifest.Layers)+2)
	if validateDigest(manifestDigest) == nil {
		tracked = append(tracked, manifestDigest)
	}
	if validateDigest(manifest.Config.Digest) == nil {
		tracked = append(tracked, manifest.Config.Digest)
	}
	for _, desc := range manifest.Layers {
		if validateDigest(desc.Digest) == nil {
			tracked = append(tracked, desc.Digest)
		}
	}
	s.trackActivePullDigests(tracked)
	defer s.untrackActivePullDigests(tracked)

	// 顺带将原始 config blob 存入 CAS 目录，保持 blobs 仓库完整性（读取离线缓存不强依赖该文件）。
	if len(cfgBytes) > 0 && manifest.Config.Digest != "" {
		cfgBlobPath, pathErr := s.blobPath(manifest.Config.Digest)
		if pathErr == nil {
			if _, statErr := os.Lstat(cfgBlobPath); errors.Is(statErr, os.ErrNotExist) {
				_ = writeFileAtomic(cfgBlobPath, cfgBytes, 0o644)
			}
		}
	}

	layerDigests := make([]string, 0, len(manifest.Layers))
	layerDirs := make([]string, 0, len(manifest.Layers))
	layerWhiteouts := make([]LayerWhiteouts, 0, len(manifest.Layers))
	for _, desc := range manifest.Layers {
		layerDir, meta, err := s.ensureLayer(ctx, ref, desc)
		if err != nil {
			return CachedImage{}, err
		}
		layerDigests = append(layerDigests, desc.Digest)
		layerDirs = append(layerDirs, layerDir)
		layerWhiteouts = append(layerWhiteouts, meta)
	}

	idx := refIndex{
		Ref:            ref.String(),
		ManifestDigest: manifestDigest,
		Config:         imgCfg,
		ConfigDigest:   manifest.Config.Digest,
		Layers:         layerDigests,
	}
	idxBytes, err := json.Marshal(idx)
	if err != nil {
		return CachedImage{}, fmt.Errorf("marshal ref index for %s: %w", ref.String(), err)
	}
	// 在 gcMu.RLock 内检查取消并原子落盘 refs/<hash>.json，且先于 defer untrackActivePullDigests 释放读锁，
	// 确保后续获取 gcMu.Lock 的 CollectGarbage 必然能看到新提交的 ref 索引。
	if err := func() error {
		s.gcMu.RLock()
		defer s.gcMu.RUnlock()
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := writeFileAtomic(s.refIndexPath(ref), idxBytes, 0o644); err != nil {
			return fmt.Errorf("write ref index for %s: %w", ref.String(), err)
		}
		return nil
	}(); err != nil {
		return CachedImage{}, err
	}

	return CachedImage{
		Ref:            ref.String(),
		ManifestDigest: manifestDigest,
		Config:         imgCfg,
		LayerDirs:      layerDirs,
		LayerWhiteouts: layerWhiteouts,
	}.clone(), nil
}

func (s *Store) ensureLayer(ctx context.Context, ref Reference, desc Descriptor) (string, LayerWhiteouts, error) {
	if err := validateDigest(desc.Digest); err != nil {
		return "", LayerWhiteouts{}, domain.MarkPermanent(fmt.Errorf("invalid layer digest %q: %w", desc.Digest, err))
	}
	// 不同镜像引用可能共享同一层 digest，按 digest 加细粒度锁避免并发重复解包或提交冲突。
	unlock := s.acquireLayerLock(desc.Digest)
	defer unlock()

	layerDir, metaPath, err := s.layerPaths(desc.Digest)
	if err != nil {
		return "", LayerWhiteouts{}, err
	}
	if meta, ok := loadValidLayer(layerDir, metaPath); ok {
		return layerDir, meta, nil
	}

	// 若目录或侧车文件残缺（如上次进程崩溃），先清理再重新解包提交。
	if err := removeEntryNoFollow(layerDir); err != nil {
		return "", LayerWhiteouts{}, fmt.Errorf("clean partial layer dir %s: %w", layerDir, err)
	}
	if err := os.Remove(metaPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", LayerWhiteouts{}, fmt.Errorf("clean partial layer meta %s: %w", metaPath, err)
	}

	blobPath, err := s.blobPath(desc.Digest)
	if err != nil {
		return "", LayerWhiteouts{}, err
	}
	if err := verifyExistingBlob(blobPath, desc); err != nil {
		_ = os.Remove(blobPath)
		if s.client == nil {
			return "", LayerWhiteouts{}, domain.MarkPermanent(fmt.Errorf("layer blob %s missing or corrupted and no client configured", desc.Digest))
		}
		if err := s.client.DownloadBlobToFile(ctx, ref, desc, blobPath); err != nil {
			return "", LayerWhiteouts{}, err
		}
	}

	tmpDir, err := os.MkdirTemp(s.layersDir, ".layer-tmp-*")
	if err != nil {
		return "", LayerWhiteouts{}, fmt.Errorf("create temp layer dir: %w", err)
	}
	committedDir := false
	defer func() {
		if !committedDir {
			_ = os.RemoveAll(tmpDir)
		}
	}()

	meta, err := s.extractLayerBlob(blobPath, desc, tmpDir)
	if err != nil {
		return "", LayerWhiteouts{}, err
	}
	// os.MkdirTemp 默认权限为 0700，且 ExtractTarSafe 会跳过 "."/"./" 条目；
	// 提交前恢复为 0755，避免非 root 容器或只读 OverlayFS 遍历层根目录时触发 EACCES。
	if err := os.Chmod(tmpDir, 0o755); err != nil {
		return "", LayerWhiteouts{}, fmt.Errorf("chmod layer root dir %s: %w", layerDir, err)
	}
	metaBytes, err := json.Marshal(meta)
	if err != nil {
		return "", LayerWhiteouts{}, fmt.Errorf("marshal layer meta for %s: %w", desc.Digest, err)
	}
	// 先原子落盘兄弟侧车 .meta.json，再提交层目录；若两者间崩溃，下次校验因层目录缺失会自动重解包覆盖。
	if err := writeFileAtomic(metaPath, metaBytes, 0o644); err != nil {
		return "", LayerWhiteouts{}, fmt.Errorf("commit layer meta %s: %w", metaPath, err)
	}
	if err := os.Rename(tmpDir, layerDir); err != nil {
		_ = os.Remove(metaPath)
		return "", LayerWhiteouts{}, fmt.Errorf("commit layer dir %s: %w", layerDir, err)
	}
	committedDir = true
	return layerDir, meta, nil
}

func (s *Store) extractLayerBlob(blobPath string, desc Descriptor, dstDir string) (LayerWhiteouts, error) {
	f, err := os.Open(blobPath)
	if err != nil {
		return LayerWhiteouts{}, fmt.Errorf("open layer blob %s: %w", blobPath, err)
	}
	defer func() { _ = f.Close() }()

	br := bufio.NewReader(f)
	magic, _ := br.Peek(4)
	mtLower := strings.ToLower(desc.MediaType)

	if strings.Contains(mtLower, "+zstd") || strings.HasSuffix(mtLower, ".zstd") ||
		(len(magic) >= len(zstdMagic) && string(magic[:4]) == string(zstdMagic)) {
		return LayerWhiteouts{}, domain.MarkPermanent(fmt.Errorf("unsupported zstd layer compression for %s", desc.Digest))
	}

	isGzip := (len(magic) >= len(gzipMagic) && magic[0] == gzipMagic[0] && magic[1] == gzipMagic[1]) ||
		strings.Contains(mtLower, "+gzip") || strings.HasSuffix(mtLower, ".gzip")

	var reader io.Reader = br
	if isGzip {
		gzr, err := gzip.NewReader(br)
		if err != nil {
			return LayerWhiteouts{}, domain.MarkPermanent(fmt.Errorf("open gzip stream for layer %s: %w", desc.Digest, err))
		}
		defer func() { _ = gzr.Close() }()
		reader = gzr
	}

	res, err := ExtractTarSafe(reader, dstDir, ArchiveLimits{
		MaxTotalBytes:   s.maxLayerBytes,
		MaxFileBytes:    s.maxLayerBytes,
		HandleWhiteouts: true,
	})
	if err != nil {
		// 本地 blob 已在解包前通过 sha256/sha512 摘要校验；此处出现 gzip 校验/头错误或意外 EOF 属确定性损坏载荷，
		// 标记为永久失败避免无限重试；磁盘 ENOSPC/EIO 等瞬态 I/O 错误保持可重试。
		if errors.Is(err, gzip.ErrChecksum) || errors.Is(err, gzip.ErrHeader) || errors.Is(err, io.ErrUnexpectedEOF) {
			return LayerWhiteouts{}, domain.MarkPermanent(err)
		}
		return LayerWhiteouts{}, err
	}
	return LayerWhiteouts{
		Deleted:    dedupCleanStrings(res.Whiteouts),
		OpaqueDirs: dedupCleanStrings(res.OpaqueDirs),
	}, nil
}

func (s *Store) loadCachedImage(ref Reference) (CachedImage, error) {
	idxPath := s.refIndexPath(ref)
	data, err := os.ReadFile(idxPath)
	if err != nil {
		return CachedImage{}, err
	}
	var idx refIndex
	if err := json.Unmarshal(data, &idx); err != nil {
		return CachedImage{}, err
	}
	if idx.Ref != ref.String() || idx.ManifestDigest == "" {
		return CachedImage{}, errors.New("invalid cached ref index")
	}
	if err := validateDigest(idx.ManifestDigest); err != nil {
		return CachedImage{}, err
	}

	layerDirs := make([]string, 0, len(idx.Layers))
	layerWhiteouts := make([]LayerWhiteouts, 0, len(idx.Layers))
	for _, digest := range idx.Layers {
		layerDir, metaPath, err := s.layerPaths(digest)
		if err != nil {
			return CachedImage{}, err
		}
		meta, ok := loadValidLayer(layerDir, metaPath)
		if !ok {
			return CachedImage{}, fmt.Errorf("cached layer %s incomplete", digest)
		}
		layerDirs = append(layerDirs, layerDir)
		layerWhiteouts = append(layerWhiteouts, meta)
	}

	return CachedImage{
		Ref:            idx.Ref,
		ManifestDigest: idx.ManifestDigest,
		Config:         idx.Config,
		LayerDirs:      layerDirs,
		LayerWhiteouts: layerWhiteouts,
	}.clone(), nil
}

func loadValidLayer(layerDir, metaPath string) (LayerWhiteouts, bool) {
	dirInfo, err := os.Lstat(layerDir)
	if err != nil || dirInfo.Mode()&os.ModeSymlink != 0 || !dirInfo.IsDir() {
		return LayerWhiteouts{}, false
	}
	metaInfo, err := os.Lstat(metaPath)
	if err != nil || !metaInfo.Mode().IsRegular() {
		return LayerWhiteouts{}, false
	}
	raw, err := os.ReadFile(metaPath)
	if err != nil {
		return LayerWhiteouts{}, false
	}
	var meta LayerWhiteouts
	if err := json.Unmarshal(raw, &meta); err != nil {
		return LayerWhiteouts{}, false
	}
	for _, del := range meta.Deleted {
		if _, err := validateMergeRelPath(del, false); err != nil {
			return LayerWhiteouts{}, false
		}
	}
	for _, opq := range meta.OpaqueDirs {
		if _, err := validateMergeRelPath(opq, true); err != nil {
			return LayerWhiteouts{}, false
		}
	}
	return meta, true
}

func (s *Store) refIndexPath(ref Reference) string {
	sum := sha256.Sum256([]byte(ref.String()))
	return filepath.Join(s.refsDir, hex.EncodeToString(sum[:])+".json")
}

func (s *Store) blobPath(digest string) (string, error) {
	if err := validateDigest(digest); err != nil {
		return "", domain.MarkPermanent(err)
	}
	algo, hexPart, _ := strings.Cut(digest, ":")
	return filepath.Join(s.blobsDir, algo, hexPart), nil
}

func layerKeyForDigest(digest string) (string, error) {
	if err := validateDigest(digest); err != nil {
		return "", domain.MarkPermanent(err)
	}
	algo, hexPart, _ := strings.Cut(digest, ":")
	// sha256 直接使用 <hex> 以匹配标准 CAS 布局；其他算法加前缀避免跨算法目录碰撞。
	if algo != "sha256" {
		return algo + "-" + hexPart, nil
	}
	return hexPart, nil
}

func digestFromLayerKey(key string) (string, bool) {
	if algo, hexPart, ok := strings.Cut(key, "-"); ok {
		d := algo + ":" + hexPart
		if validateDigest(d) == nil {
			return d, true
		}
	}
	d := "sha256:" + key
	if validateDigest(d) == nil {
		return d, true
	}
	return "", false
}

func (s *Store) layerPaths(digest string) (layerDir string, metaPath string, err error) {
	key, err := layerKeyForDigest(digest)
	if err != nil {
		return "", "", err
	}
	layerDir = filepath.Join(s.layersDir, key)
	metaPath = layerDir + layerMetaSuffix
	return layerDir, metaPath, nil
}

type refRecord struct {
	path    string
	normRef string
	size    int64
	modTime int64
	idx     refIndex
}

// CollectGarbage 基于可达性回收未被引用的 OCI 引用索引、只读层与 CAS blob。
// - protected 集合包含 pinnedRefs、活跃 flights 与规整化后的 keepRefs（自动跳过本地 rootfs 路径与空串）；
// - maxUnusedBytes <= 0 时淘汰全部未引用镜像；> 0 时按 mtime 从新到旧保留预算内的未引用镜像及独占层/blob；
// - 清理阶段二次扫描剩余 refs/*.json 与 activePullDigests，保证共享层及在途多层拉取的早落盘层绝不被误删。
func (s *Store) CollectGarbage(keepRefs []string, maxUnusedBytes int64) (GCResult, error) {
	var res GCResult

	s.gcMu.Lock()
	defer s.gcMu.Unlock()

	protectedRefs := make(map[string]bool, len(keepRefs))
	for _, raw := range keepRefs {
		if norm, ok := normalizeGCRef(raw); ok {
			protectedRefs[norm] = true
		}
	}

	s.mu.Lock()
	for key := range s.flights {
		protectedRefs[key] = true
	}
	s.mu.Unlock()

	s.pinsMu.Lock()
	for key, cnt := range s.pinnedRefs {
		if cnt > 0 {
			protectedRefs[key] = true
		}
	}
	activeDigests := make(map[string]bool, len(s.activePullDigests))
	for d, cnt := range s.activePullDigests {
		if cnt > 0 {
			activeDigests[d] = true
		}
	}
	s.pinsMu.Unlock()

	records, err := s.readRefRecords()
	if err != nil {
		return res, err
	}

	protectedDigests := make(map[string]bool, len(activeDigests))
	for d := range activeDigests {
		protectedDigests[d] = true
	}
	var unused []refRecord
	for _, rec := range records {
		if protectedRefs[rec.normRef] {
			markRefDigests(rec.idx, protectedDigests, nil)
			continue
		}
		unused = append(unused, rec)
	}

	evict := selectRefsToEvict(s, unused, protectedDigests, maxUnusedBytes)
	for _, rec := range evict {
		if err := os.Remove(rec.path); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return res, fmt.Errorf("remove unused ref index %s: %w", rec.path, err)
		}
		res.RemovedRefs = append(res.RemovedRefs, rec.normRef)
		res.ReclaimedBytes += rec.size
	}

	// 删除未引用索引后重新全量扫描剩余 refs/*.json 与在途 pull digest，防止误删共享层或刚登记的在途层。
	surviving, err := s.readRefRecords()
	if err != nil {
		return res, err
	}
	reachableDigests := make(map[string]bool)
	reachableLayerKeys := make(map[string]bool)
	for _, rec := range surviving {
		markRefDigests(rec.idx, reachableDigests, reachableLayerKeys)
	}
	s.pinsMu.Lock()
	for d, cnt := range s.activePullDigests {
		if cnt > 0 {
			reachableDigests[d] = true
			if key, keyErr := layerKeyForDigest(d); keyErr == nil {
				reachableLayerKeys[key] = true
			}
		}
	}
	s.pinsMu.Unlock()

	if err := s.pruneUnreachableLayers(reachableLayerKeys, &res); err != nil {
		return res, err
	}
	if err := s.pruneUnreachableBlobs(reachableDigests, &res); err != nil {
		return res, err
	}
	sort.Strings(res.RemovedRefs)
	sort.Strings(res.RemovedLayers)
	sort.Strings(res.RemovedBlobs)
	return res, nil
}

// CachedLayerKeys 返回当前本地已缓存镜像索引及在途拉取所引用的全部 `images/layers/<key>` 目录基名集合，
// 供上层驱动安全清理 `<StateDir>/overlay-layers/<key>` 孤儿目录。
func (s *Store) CachedLayerKeys(refs []string) (map[string]bool, error) {
	s.gcMu.RLock()
	defer s.gcMu.RUnlock()

	keys := make(map[string]bool)
	records, err := s.readRefRecords()
	if err != nil {
		return nil, err
	}
	for _, rec := range records {
		markRefDigests(rec.idx, nil, keys)
	}
	for _, raw := range refs {
		if _, ok := normalizeGCRef(raw); !ok {
			continue
		}
		if ref, err := ParseReference(raw); err == nil {
			if rec, ok := readSingleRefRecord(s.refIndexPath(ref)); ok {
				markRefDigests(rec.idx, nil, keys)
			}
		}
	}
	s.pinsMu.Lock()
	for d, cnt := range s.activePullDigests {
		if cnt > 0 {
			if key, keyErr := layerKeyForDigest(d); keyErr == nil {
				keys[key] = true
			}
		}
	}
	s.pinsMu.Unlock()
	return keys, nil
}

func normalizeGCRef(raw string) (string, bool) {
	if strings.TrimSpace(raw) == "" || IsLocalRootfs(raw) {
		return "", false
	}
	ref, err := ParseReference(raw)
	if err != nil || ref.Registry == "" {
		return "", false
	}
	return ref.String(), true
}

func (s *Store) readRefRecords() ([]refRecord, error) {
	entries, err := os.ReadDir(s.refsDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read oci refs dir %s: %w", s.refsDir, err)
	}
	records := make([]refRecord, 0, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		if strings.HasPrefix(name, ".") || !strings.HasSuffix(name, ".json") {
			continue
		}
		rec, ok := readSingleRefRecord(filepath.Join(s.refsDir, name))
		if !ok {
			// 损坏或非普通文件的索引直接跳过并保留现场，避免阻塞正常引用 GC。
			continue
		}
		records = append(records, rec)
	}
	return records, nil
}

func readSingleRefRecord(p string) (refRecord, bool) {
	info, err := os.Lstat(p)
	if err != nil || !info.Mode().IsRegular() {
		return refRecord{}, false
	}
	data, err := os.ReadFile(p)
	if err != nil {
		return refRecord{}, false
	}
	var idx refIndex
	if err := json.Unmarshal(data, &idx); err != nil || strings.TrimSpace(idx.Ref) == "" {
		return refRecord{}, false
	}
	normRef := idx.Ref
	if parsed, err := ParseReference(idx.Ref); err == nil && parsed.Registry != "" {
		normRef = parsed.String()
	}
	return refRecord{
		path:    p,
		normRef: normRef,
		size:    info.Size(),
		modTime: info.ModTime().UnixNano(),
		idx:     idx,
	}, true
}

func markRefDigests(idx refIndex, digests map[string]bool, layerKeys map[string]bool) {
	if digests != nil {
		if validateDigest(idx.ManifestDigest) == nil {
			digests[idx.ManifestDigest] = true
		}
		if validateDigest(idx.ConfigDigest) == nil {
			digests[idx.ConfigDigest] = true
		}
	}
	for _, d := range idx.Layers {
		if validateDigest(d) != nil {
			continue
		}
		if digests != nil {
			digests[d] = true
		}
		if layerKeys != nil {
			if key, err := layerKeyForDigest(d); err == nil {
				layerKeys[key] = true
			}
		}
	}
}

func selectRefsToEvict(s *Store, unused []refRecord, protectedDigests map[string]bool, maxUnusedBytes int64) []refRecord {
	if len(unused) == 0 {
		return nil
	}
	if maxUnusedBytes <= 0 {
		return unused
	}
	// 按 mtime 从新到旧排序，保留最新且独占总大小不超预算的前缀，其余较旧引用整体淘汰。
	sort.Slice(unused, func(i, j int) bool {
		if unused[i].modTime != unused[j].modTime {
			return unused[i].modTime > unused[j].modTime
		}
		return unused[i].normRef < unused[j].normRef
	})
	retainedDigests := make(map[string]bool, len(protectedDigests))
	for d := range protectedDigests {
		retainedDigests[d] = true
	}
	var retainedBytes int64
	for i, rec := range unused {
		delta := rec.size
		seenInRec := make(map[string]bool, len(rec.idx.Layers)+1)
		if cfg := rec.idx.ConfigDigest; validateDigest(cfg) == nil && !retainedDigests[cfg] && !seenInRec[cfg] {
			seenInRec[cfg] = true
			if bp, err := s.blobPath(cfg); err == nil {
				delta += pathSizeNoFollow(bp)
			}
		}
		for _, d := range rec.idx.Layers {
			if validateDigest(d) != nil || retainedDigests[d] || seenInRec[d] {
				continue
			}
			seenInRec[d] = true
			if layerDir, metaPath, err := s.layerPaths(d); err == nil {
				delta += pathSizeNoFollow(layerDir)
				delta += pathSizeNoFollow(metaPath)
			}
			if bp, err := s.blobPath(d); err == nil {
				delta += pathSizeNoFollow(bp)
			}
		}
		if retainedBytes+delta > maxUnusedBytes {
			return unused[i:]
		}
		retainedBytes += delta
		for d := range seenInRec {
			retainedDigests[d] = true
		}
	}
	return nil
}

func (s *Store) pruneUnreachableLayers(reachableKeys map[string]bool, res *GCResult) error {
	entries, err := os.ReadDir(s.layersDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read oci layers dir %s: %w", s.layersDir, err)
	}
	candidates := make(map[string]struct{}, len(entries))
	for _, entry := range entries {
		name := entry.Name()
		// 跳过解包与原子写入临时项（如 .layer-tmp-*、.oci-tmp-*），避免干扰在途解包。
		if strings.HasPrefix(name, ".") {
			continue
		}
		key := strings.TrimSuffix(name, layerMetaSuffix)
		if key != "" {
			candidates[key] = struct{}{}
		}
	}
	keys := make([]string, 0, len(candidates))
	for k := range candidates {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, key := range keys {
		if reachableKeys[key] {
			continue
		}
		digest, validDigest := digestFromLayerKey(key)
		lockKey := "key:" + key
		if validDigest {
			lockKey = digest
		}
		unlock := s.acquireLayerLock(lockKey)
		// 获取层锁后复核 activePullDigests，防止并发刚完成 manifest 获取并登记 digest 的拉取被误清。
		if validDigest && s.isDigestActivePull(digest) {
			unlock()
			continue
		}

		layerDir := filepath.Join(s.layersDir, key)
		metaPath := layerDir + layerMetaSuffix
		var freed int64
		removed := false
		if _, err := os.Lstat(layerDir); err == nil {
			freed += pathSizeNoFollow(layerDir)
			if rmErr := removeEntryNoFollow(layerDir); rmErr != nil {
				unlock()
				return fmt.Errorf("remove unreachable layer dir %s: %w", layerDir, rmErr)
			}
			removed = true
		}
		if info, err := os.Lstat(metaPath); err == nil {
			if rmErr := os.Remove(metaPath); rmErr != nil {
				if !errors.Is(rmErr, os.ErrNotExist) {
					unlock()
					return fmt.Errorf("remove unreachable layer meta %s: %w", metaPath, rmErr)
				}
			} else {
				freed += info.Size()
				removed = true
			}
		}
		unlock()
		if removed {
			res.RemovedLayers = append(res.RemovedLayers, key)
			res.ReclaimedBytes += freed
		}
	}
	return nil
}

func (s *Store) pruneUnreachableBlobs(reachableDigests map[string]bool, res *GCResult) error {
	algoEntries, err := os.ReadDir(s.blobsDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read oci blobs dir %s: %w", s.blobsDir, err)
	}
	for _, algoEntry := range algoEntries {
		algo := algoEntry.Name()
		if strings.HasPrefix(algo, ".") || !algoEntry.IsDir() {
			continue
		}
		algoDir := filepath.Join(s.blobsDir, algo)
		blobEntries, err := os.ReadDir(algoDir)
		if err != nil {
			return fmt.Errorf("read oci blobs subdir %s: %w", algoDir, err)
		}
		for _, blobEntry := range blobEntries {
			name := blobEntry.Name()
			if strings.HasPrefix(name, ".") {
				continue
			}
			digest := algo + ":" + name
			if validateDigest(digest) != nil || reachableDigests[digest] {
				continue
			}
			unlock := s.acquireLayerLock(digest)
			if s.isDigestActivePull(digest) {
				unlock()
				continue
			}
			blobPath := filepath.Join(algoDir, name)
			info, err := os.Lstat(blobPath)
			if errors.Is(err, os.ErrNotExist) || err != nil || !info.Mode().IsRegular() {
				unlock()
				continue
			}
			if rmErr := os.Remove(blobPath); rmErr != nil {
				unlock()
				if errors.Is(rmErr, os.ErrNotExist) {
					continue
				}
				return fmt.Errorf("remove unreachable blob %s: %w", blobPath, rmErr)
			}
			unlock()
			res.RemovedBlobs = append(res.RemovedBlobs, digest)
			res.ReclaimedBytes += info.Size()
		}
	}
	return nil
}

func pathSizeNoFollow(root string) int64 {
	info, err := os.Lstat(root)
	if err != nil {
		return 0
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return info.Size()
	}
	var total int64
	_ = filepath.WalkDir(root, func(p string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return nil
		}
		fi, err := os.Lstat(p)
		if err != nil {
			return nil
		}
		if fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
			total += fi.Size()
		}
		return nil
	})
	return total
}

func (s *Store) acquireLayerLock(digest string) func() {
	s.layerMu.Lock()
	entry, ok := s.layerLocks[digest]
	if !ok {
		entry = &refCountMutex{}
		s.layerLocks[digest] = entry
	}
	entry.refs++
	s.layerMu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		s.layerMu.Lock()
		entry.refs--
		if entry.refs == 0 {
			delete(s.layerLocks, digest)
		}
		s.layerMu.Unlock()
	}
}

func verifyExistingBlob(blobPath string, desc Descriptor) error {
	info, err := os.Lstat(blobPath)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("blob path is not a regular file")
	}
	if desc.Size > 0 && info.Size() != desc.Size {
		return fmt.Errorf("blob size mismatch: got %d want %d", info.Size(), desc.Size)
	}
	algo, _, _ := strings.Cut(desc.Digest, ":")
	h, err := newHasher(algo)
	if err != nil {
		return err
	}
	f, err := os.Open(blobPath)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	if _, err := io.Copy(h, f); err != nil {
		return err
	}
	got := algo + ":" + hex.EncodeToString(h.Sum(nil))
	if got != desc.Digest {
		return fmt.Errorf("blob digest mismatch: got %s want %s", got, desc.Digest)
	}
	return nil
}

func writeFileAtomic(dst string, data []byte, mode os.FileMode) error {
	dir := filepath.Dir(dst)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".oci-tmp-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	committed := false
	defer func() {
		if !committed {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(mode); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, dst); err != nil {
		return err
	}
	committed = true
	return nil
}

func removeEntryNoFollow(path string) error {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return os.Remove(path)
	}
	return os.RemoveAll(path)
}

func dedupCleanStrings(items []string) []string {
	if len(items) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, len(items))
	for _, raw := range items {
		clean := filepath.Clean(raw)
		if _, dup := seen[clean]; dup {
			continue
		}
		seen[clean] = struct{}{}
		out = append(out, clean)
	}
	return out
}

// MergeVFSLayers 按 bottom-up 顺序将多个只读层合并至 dstDir（用于不支持 OverlayFS 时的回退路径）。
// 每次执行 OpaqueDirs 与 Deleted 清理时均逐级 Lstat 拒绝穿过 dstDir 内已有符号链接，防止上层 whiteout 误删宿主机文件。
func MergeVFSLayers(layers []string, whiteouts []LayerWhiteouts, dstDir string) error {
	if strings.TrimSpace(dstDir) == "" {
		return domain.MarkPermanent(errors.New("merge destination directory must not be empty"))
	}
	if len(whiteouts) > 0 && len(whiteouts) != len(layers) {
		return domain.MarkPermanent(fmt.Errorf("whiteouts length %d does not match layers length %d", len(whiteouts), len(layers)))
	}
	if err := ensureRealDir(dstDir); err != nil {
		return err
	}

	// 合并过程中统一保持新建/修改目录至少 0700，全部层及 whiteout 应用完成后再按深度逆序恢复真实权限。
	dirModes := make(map[string]os.FileMode)
	symlinkSet := make(map[string]struct{})

	for i, layerDir := range layers {
		info, err := os.Lstat(layerDir)
		if err != nil {
			return fmt.Errorf("stat layer %d (%s): %w", i, layerDir, err)
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return domain.MarkPermanent(fmt.Errorf("layer %d (%s) is not a real directory", i, layerDir))
		}

		if len(whiteouts) > 0 {
			if err := applyLayerWhiteouts(dstDir, whiteouts[i]); err != nil {
				return err
			}
		}
		if err := copyLayerTree(layerDir, dstDir, "", dirModes, symlinkSet); err != nil {
			return err
		}
	}

	// 跨层全部落地后再沿虚拟根复核仍存在的符号链接链，拦截单层合法但跨层组合越界的软链接逃逸。
	var liveSymlinks []string
	for rel := range symlinkSet {
		p := filepath.Join(dstDir, rel)
		info, err := os.Lstat(p)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("lstat merged symlink %s: %w", rel, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			liveSymlinks = append(liveSymlinks, rel)
		}
	}
	sort.Strings(liveSymlinks)
	if err := VerifySymlinksWithinRoot(dstDir, liveSymlinks); err != nil {
		return err
	}

	return applyMergedDirModes(dstDir, dirModes)
}

func ensureRealDir(dir string) error {
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		return os.MkdirAll(dir, 0o755)
	}
	if err != nil {
		return fmt.Errorf("lstat merge dstDir %s: %w", dir, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return domain.MarkPermanent(fmt.Errorf("merge dstDir %s must not be a symlink", dir))
	}
	if !info.IsDir() {
		return domain.MarkPermanent(fmt.Errorf("merge dstDir %s is not a directory", dir))
	}
	return nil
}

func applyLayerWhiteouts(dstDir string, wo LayerWhiteouts) error {
	for _, rawOpaque := range wo.OpaqueDirs {
		cleanRel, err := validateMergeRelPath(rawOpaque, true)
		if err != nil {
			return err
		}
		targetPath, exists, isDir, err := resolveNoSymlinkPath(dstDir, cleanRel)
		if err != nil {
			return err
		}
		if !exists || !isDir {
			continue
		}
		entries, err := os.ReadDir(targetPath)
		if err != nil {
			return fmt.Errorf("read opaque dir %s: %w", cleanRel, err)
		}
		for _, entry := range entries {
			if err := os.RemoveAll(filepath.Join(targetPath, entry.Name())); err != nil {
				return fmt.Errorf("remove opaque entry %s/%s: %w", cleanRel, entry.Name(), err)
			}
		}
	}

	for _, rawDel := range wo.Deleted {
		cleanRel, err := validateMergeRelPath(rawDel, false)
		if err != nil {
			return err
		}
		parentRel := filepath.Dir(cleanRel)
		parentPath, exists, isDir, err := resolveNoSymlinkPath(dstDir, parentRel)
		if err != nil {
			return err
		}
		if !exists || !isDir {
			continue
		}
		// 父目录已逐级确认不含符号链接，os.RemoveAll 对目标自身为符号链接时仅 unlink 链接本身而不跟随目标。
		targetPath := filepath.Join(parentPath, filepath.Base(cleanRel))
		if err := os.RemoveAll(targetPath); err != nil {
			return fmt.Errorf("remove whiteout target %s: %w", cleanRel, err)
		}
	}
	return nil
}

func validateMergeRelPath(raw string, allowRoot bool) (string, error) {
	if raw == "" || strings.ContainsRune(raw, 0) {
		return "", domain.MarkPermanent(fmt.Errorf("invalid whiteout path %q", raw))
	}
	if strings.HasPrefix(raw, "/") || filepath.IsAbs(raw) {
		return "", domain.MarkPermanent(fmt.Errorf("whiteout path must be relative: %q", raw))
	}
	trimmed := strings.TrimSuffix(raw, "/")
	for _, seg := range strings.Split(filepath.ToSlash(trimmed), "/") {
		if seg == ".." {
			return "", domain.MarkPermanent(fmt.Errorf("whiteout path traversal rejected: %q", raw))
		}
	}
	cleaned := filepath.Clean(trimmed)
	if cleaned == ".." || strings.HasPrefix(cleaned, ".."+string(filepath.Separator)) || filepath.IsAbs(cleaned) {
		return "", domain.MarkPermanent(fmt.Errorf("whiteout path escapes rootfs: %q", raw))
	}
	if cleaned == "." && !allowRoot {
		return "", domain.MarkPermanent(fmt.Errorf("whiteout target must not be root directory: %q", raw))
	}
	return cleaned, nil
}

// resolveNoSymlinkPath 逐段 Lstat 解析 dstDir 下的相对路径，任一祖先或目标本身为符号链接立即拒绝，
// 防止上层 whiteout 借由下层符号链接越界删除宿主机文件或目录。
func resolveNoSymlinkPath(dstDir, cleanRel string) (fullPath string, exists bool, isDir bool, err error) {
	if cleanRel == "" || cleanRel == "." {
		return dstDir, true, true, nil
	}
	cur := dstDir
	for _, seg := range strings.Split(cleanRel, string(filepath.Separator)) {
		if seg == "" || seg == "." {
			continue
		}
		if seg == ".." {
			return "", false, false, domain.MarkPermanent(fmt.Errorf("whiteout path traversal rejected: %q", cleanRel))
		}
		cur = filepath.Join(cur, seg)
		info, err := os.Lstat(cur)
		if errors.Is(err, os.ErrNotExist) {
			return "", false, false, nil
		}
		if err != nil {
			return "", false, false, fmt.Errorf("lstat %s: %w", cur, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return "", false, false, domain.MarkPermanent(fmt.Errorf("refusing to follow symlink (%w): %s", errSymlinkComponent, cleanRel))
		}
		if !info.IsDir() {
			return cur, true, false, nil
		}
	}
	return cur, true, true, nil
}

func copyLayerTree(srcRoot, dstRoot, relDir string, dirModes map[string]os.FileMode, symlinkSet map[string]struct{}) error {
	srcDir := srcRoot
	if relDir != "" {
		srcDir = filepath.Join(srcRoot, relDir)
	}
	entries, err := os.ReadDir(srcDir)
	if err != nil {
		return fmt.Errorf("read layer dir %s: %w", srcDir, err)
	}
	for _, entry := range entries {
		name := entry.Name()
		rel := name
		if relDir != "" {
			rel = filepath.Join(relDir, name)
		}
		srcPath := filepath.Join(srcRoot, rel)
		dstPath := filepath.Join(dstRoot, rel)

		info, err := os.Lstat(srcPath)
		if err != nil {
			return fmt.Errorf("lstat layer entry %s: %w", srcPath, err)
		}
		mode := info.Mode() & (os.ModePerm | os.ModeSticky)

		switch {
		case info.IsDir():
			if err := prepareMergeDir(dstPath, mode); err != nil {
				return err
			}
			dirModes[rel] = mode
			if err := copyLayerTree(srcRoot, dstRoot, rel, dirModes, symlinkSet); err != nil {
				return err
			}
		case info.Mode()&os.ModeSymlink != 0:
			target, err := os.Readlink(srcPath)
			if err != nil {
				return fmt.Errorf("readlink %s: %w", srcPath, err)
			}
			if err := ValidateSymlinkTarget(rel, target); err != nil {
				return err
			}
			if err := removeEntryNoFollow(dstPath); err != nil {
				return fmt.Errorf("replace entry for symlink %s: %w", rel, err)
			}
			if err := os.Symlink(target, dstPath); err != nil {
				return fmt.Errorf("create symlink %s -> %s: %w", dstPath, target, err)
			}
			symlinkSet[rel] = struct{}{}
		case info.Mode().IsRegular():
			if err := removeEntryNoFollow(dstPath); err != nil {
				return fmt.Errorf("replace entry for file %s: %w", rel, err)
			}
			srcFile, err := os.Open(srcPath)
			if err != nil {
				return fmt.Errorf("open layer file %s: %w", srcPath, err)
			}
			writeErr := WriteRegularFileFromReader(dstPath, srcFile, mode)
			_ = srcFile.Close()
			if writeErr != nil {
				return writeErr
			}
		default:
			return domain.MarkPermanent(fmt.Errorf("unsupported entry type %s in layer at %s", info.Mode().Type(), rel))
		}
	}
	return nil
}

func prepareMergeDir(dstPath string, mode os.FileMode) error {
	info, err := os.Lstat(dstPath)
	if errors.Is(err, os.ErrNotExist) {
		return os.Mkdir(dstPath, mode|0o700)
	}
	if err != nil {
		return fmt.Errorf("lstat merge dir %s: %w", dstPath, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		if err := removeEntryNoFollow(dstPath); err != nil {
			return fmt.Errorf("replace non-dir %s: %w", dstPath, err)
		}
		return os.Mkdir(dstPath, mode|0o700)
	}
	if info.Mode()&0o700 != 0o700 {
		return os.Chmod(dstPath, (info.Mode()&(os.ModePerm|os.ModeSticky))|0o700)
	}
	return nil
}

func applyMergedDirModes(dstDir string, dirModes map[string]os.FileMode) error {
	rels := make([]string, 0, len(dirModes))
	for rel := range dirModes {
		rels = append(rels, rel)
	}
	// 按路径深度从深到浅逆序恢复权限，避免只读父目录阻断子目录 chmod。
	sort.Slice(rels, func(i, j int) bool {
		di := strings.Count(rels[i], string(filepath.Separator))
		dj := strings.Count(rels[j], string(filepath.Separator))
		if di != dj {
			return di > dj
		}
		return rels[i] > rels[j]
	})
	for _, rel := range rels {
		// 逐段校验祖先与叶节点不含符号链接，防止上层将祖先目录替换为符号链接后穿过其篡改目标目录权限。
		targetPath, exists, isDir, err := resolveNoSymlinkPath(dstDir, rel)
		if errors.Is(err, errSymlinkComponent) {
			continue
		}
		if err != nil {
			return fmt.Errorf("resolve merged dir %s: %w", rel, err)
		}
		if !exists || !isDir {
			continue
		}
		if err := os.Chmod(targetPath, dirModes[rel]); err != nil {
			return fmt.Errorf("chmod merged dir %s: %w", rel, err)
		}
	}
	return nil
}
