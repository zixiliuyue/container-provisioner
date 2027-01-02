package oci

import (
	"fmt"
	"path"
	"regexp"
	"strings"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

const (
	defaultDockerRegistry = "registry-1.docker.io"
	ociSchemePrefix       = "oci://"
)

var (
	repoPattern = regexp.MustCompile(`^[a-z0-9]+([._-][a-z0-9]+)*(/[a-z0-9]+([._-][a-z0-9]+)*)*$`)
	tagPattern  = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9._-]{0,127}$`)
	hexPattern  = regexp.MustCompile(`^[0-9a-f]+$`)
)

// Reference 表示规整化后的 OCI 镜像引用。
// 对于 `oci:///path/to/layout` 形式的本地 OCI 布局，Registry 为空、Repository 保存绝对路径。
type Reference struct {
	Registry   string
	Repository string
	Tag        string
	Digest     string
}

// Identifier 返回用于向 Registry v2 `/manifests/<ref>` 寻址的不可变 digest 或 tag。
// 若同时指定 Tag 与 Digest，优先返回 Digest 以保证内容寻址不可变性。
func (r Reference) Identifier() string {
	if r.Digest != "" {
		return r.Digest
	}
	if r.Tag != "" {
		return r.Tag
	}
	if r.Registry == "" {
		return ""
	}
	return "latest"
}

// String 返回规整化后的镜像引用字符串。
func (r Reference) String() string {
	if r.Registry == "" && strings.HasPrefix(r.Repository, "/") {
		return ociSchemePrefix + r.Repository
	}
	base := r.Repository
	if r.Registry != "" {
		base = r.Registry + "/" + r.Repository
	}
	if r.Tag != "" {
		base += ":" + r.Tag
	}
	if r.Digest != "" {
		base += "@" + r.Digest
	}
	return base
}

// IsLocalRootfs 判断镜像源是否指向本地普通 rootfs 目录或 tar/tar.gz/tgz 归档。
// `oci://` 前缀（包括 `oci:///tmp/rootfs`）一律返回 false，交由 OCI 管线处理。
func IsLocalRootfs(raw string) bool {
	s := strings.TrimSpace(raw)
	if s == "" {
		return false
	}
	if strings.HasPrefix(s, ociSchemePrefix) {
		return false
	}
	if s == "." || s == ".." || strings.HasPrefix(s, "/") || strings.HasPrefix(s, "./") || strings.HasPrefix(s, "../") {
		return true
	}
	lower := strings.ToLower(s)
	return strings.HasSuffix(lower, ".tar") || strings.HasSuffix(lower, ".tar.gz") || strings.HasSuffix(lower, ".tgz")
}

// ParseReference 解析并规整 OCI 镜像引用（支持短名补全 Docker Hub library/、带端口 Registry、digest 及 oci:// 前缀）。
// 所有格式非法均标记为 ErrPermanent，避免上层对坏引用做无意义重试。
func ParseReference(raw string) (Reference, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return Reference{}, domain.MarkPermanent(fmt.Errorf("image reference must not be empty"))
	}
	if strings.ContainsAny(s, " \t\r\n\x00") {
		return Reference{}, domain.MarkPermanent(fmt.Errorf("image reference %q contains invalid whitespace or control character", raw))
	}

	if strings.HasPrefix(s, ociSchemePrefix) {
		rest := strings.TrimPrefix(s, ociSchemePrefix)
		if rest == "" {
			return Reference{}, domain.MarkPermanent(fmt.Errorf("oci reference %q missing path or registry", raw))
		}
		if strings.HasPrefix(rest, "/") {
			clean := path.Clean(rest)
			if clean == "/" || clean == "." {
				return Reference{}, domain.MarkPermanent(fmt.Errorf("invalid local oci layout path %q", raw))
			}
			return Reference{Repository: clean}, nil
		}
		s = rest
	}

	if strings.Contains(s, "://") {
		return Reference{}, domain.MarkPermanent(fmt.Errorf("unsupported scheme in image reference %q", raw))
	}
	if strings.HasPrefix(s, "/") {
		return Reference{}, domain.MarkPermanent(fmt.Errorf("local rootfs path %q is not an OCI reference", raw))
	}

	var digest string
	namePart := s
	if idx := strings.IndexByte(s, '@'); idx >= 0 {
		namePart = s[:idx]
		digest = s[idx+1:]
		if strings.ContainsRune(digest, '@') {
			return Reference{}, domain.MarkPermanent(fmt.Errorf("multiple '@' separators in image reference %q", raw))
		}
		if err := validateDigest(digest); err != nil {
			return Reference{}, domain.MarkPermanent(fmt.Errorf("invalid digest in %q: %w", raw, err))
		}
	}

	var tag string
	lastColon := strings.LastIndexByte(namePart, ':')
	lastSlash := strings.LastIndexByte(namePart, '/')
	// 仅当最后一个 ':' 位于最后一个 '/' 之后时才视为 tag，避免把 registry:5000 中的端口误拆为 tag。
	if lastColon > lastSlash {
		tag = namePart[lastColon+1:]
		namePart = namePart[:lastColon]
		if !tagPattern.MatchString(tag) {
			return Reference{}, domain.MarkPermanent(fmt.Errorf("invalid tag %q in image reference %q", tag, raw))
		}
	}

	if namePart == "" {
		return Reference{}, domain.MarkPermanent(fmt.Errorf("missing repository name in image reference %q", raw))
	}

	var registry, repo string
	if firstSlash := strings.IndexByte(namePart, '/'); firstSlash >= 0 {
		first := namePart[:firstSlash]
		rest := namePart[firstSlash+1:]
		// 与 Docker/OCI 惯例保持一致：首段含 '.' / ':' 或等于 "localhost" 视为 Registry 域名。
		if strings.ContainsAny(first, ".:") || strings.EqualFold(first, "localhost") {
			registry = strings.ToLower(first)
			repo = rest
		} else {
			repo = namePart
		}
	} else {
		repo = namePart
	}

	registry = normalizeRegistryHost(registry)
	if registry == "" || registry == defaultDockerRegistry {
		registry = defaultDockerRegistry
		if !strings.ContainsRune(repo, '/') {
			repo = "library/" + repo
		}
	}
	if strings.ContainsAny(registry, "?#\\") {
		return Reference{}, domain.MarkPermanent(fmt.Errorf("invalid registry host %q in image reference %q", registry, raw))
	}
	if !repoPattern.MatchString(repo) {
		return Reference{}, domain.MarkPermanent(fmt.Errorf("invalid repository %q in image reference %q", repo, raw))
	}
	if digest == "" && tag == "" {
		tag = "latest"
	}

	return Reference{
		Registry:   registry,
		Repository: repo,
		Tag:        tag,
		Digest:     digest,
	}, nil
}

func normalizeRegistryHost(host string) string {
	h := strings.ToLower(strings.TrimSpace(host))
	switch h {
	case "", "docker.io", "index.docker.io":
		return defaultDockerRegistry
	default:
		return h
	}
}

func validateDigest(d string) error {
	algo, hexPart, ok := strings.Cut(d, ":")
	if !ok || algo == "" || hexPart == "" {
		return fmt.Errorf("expected algorithm:hex")
	}
	var wantLen int
	switch algo {
	case "sha256":
		wantLen = 64
	case "sha512":
		wantLen = 128
	default:
		return fmt.Errorf("unsupported digest algorithm %q", algo)
	}
	if len(hexPart) != wantLen || !hexPattern.MatchString(hexPart) {
		return fmt.Errorf("invalid %s hex digest length or characters", algo)
	}
	return nil
}
