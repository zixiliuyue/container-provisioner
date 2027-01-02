package domain

import (
	"errors"
	"fmt"
	"path"
	"regexp"
	"strconv"
	"strings"
)

// ErrPermanent 标记不可通过本地重启或控制面重试恢复的容器永久错误（如非法用户、缺失入口点、镜像/挂载校验失败）。
// Agent 据此跳过退避重试并直接将容器推进至 ActualFailed。
var ErrPermanent = errors.New("permanent container error")

// MarkPermanent 将底层错误包装为永久错误；对 nil 保持 nil，对已标记错误避免重复嵌套。
func MarkPermanent(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrPermanent) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrPermanent, err)
}

// IsPermanent 判断错误链中是否包含 ErrPermanent；nil 或普通错误返回 false。
func IsPermanent(err error) bool {
	return errors.Is(err, ErrPermanent)
}

// VolumeType 定义容器卷挂载类型。
type VolumeType string

const (
	// VolumeTypeVolume 表示由节点 Agent 卷目录托管的命名持久化卷。
	VolumeTypeVolume VolumeType = "volume"
	// VolumeTypeBind 表示直接绑定挂载宿主机绝对路径。
	VolumeTypeBind VolumeType = "bind"
)

// VolumeMount 描述容器单条挂载声明。
// Target 在挂载与去重前会经由 path.Clean 规整，但 ".." 逃逸段校验必须在原始字符串上先执行。
type VolumeMount struct {
	Type     VolumeType `json:"type"`
	Name     string     `json:"name,omitempty"`
	Source   string     `json:"source,omitempty"`
	Target   string     `json:"target"`
	ReadOnly bool       `json:"read_only,omitempty"`
}

// inferVolumeType 在未显式指定 Type 时按 Name/Source 互斥关系推断默认挂载类型（Spec §3.1.A）：
// 仅填 Name 推断为 volume，仅填 Source 推断为 bind；两者全空或全填返回空串由校验逻辑拒绝。
func inferVolumeType(v VolumeMount) VolumeType {
	vType := VolumeType(strings.ToLower(strings.TrimSpace(string(v.Type))))
	if vType != "" {
		return vType
	}
	hasName := strings.TrimSpace(v.Name) != ""
	hasSource := strings.TrimSpace(v.Source) != ""
	switch {
	case hasName && !hasSource:
		return VolumeTypeVolume
	case hasSource && !hasName:
		return VolumeTypeBind
	default:
		return ""
	}
}

// Normalized 返回字段已去空白、类型转为小写且路径已清理的 VolumeMount 副本。
// 注意：空字符串经 path.Clean 会变成 "."，因此仅在 Source/Target 非空时执行 path.Clean。
func (v VolumeMount) Normalized() VolumeMount {
	out := v
	out.Type = inferVolumeType(v)
	out.Name = strings.TrimSpace(v.Name)
	out.Source = strings.TrimSpace(v.Source)
	if out.Source != "" {
		out.Source = path.Clean(out.Source)
	}
	out.Target = strings.TrimSpace(v.Target)
	if out.Target != "" {
		out.Target = path.Clean(out.Target)
	}
	return out
}

const (
	// SeccompDefault 表示启用运行时默认安全系统调用白名单（强制要求 no_new_privs=true）。
	SeccompDefault = "default"
	// SeccompUnconfined 表示显式关闭 seccomp 过滤，仅在受控排障或兼容场景使用。
	SeccompUnconfined = "unconfined"

	// maxNumericID 限制容器数值 UID/GID 上界，避开 nobody(65535) 特殊语义及异常大整数。
	maxNumericID = 65534
)

// volumeNamePattern 仅允许字母数字开头的常规安全字符，从源头杜绝路径穿越与隐藏目录名。
var volumeNamePattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}$`)

// safeCapabilities 枚举允许容器启用的 10 项最小必要 Linux capability 及其内核位号（源自 linux/capability.h）。
var safeCapabilities = map[string]uint{
	"CHOWN":            0,
	"DAC_OVERRIDE":     1,
	"FOWNER":           3,
	"FSETID":           4,
	"KILL":             5,
	"SETGID":           6,
	"SETUID":           7,
	"SETPCAP":          8,
	"NET_BIND_SERVICE": 10,
	"SYS_CHROOT":       18,
}

// highRiskCapabilities 显式登记禁止通过 CapAdd 开启的高危提权/逃逸能力，便于返回清晰拒因。
// CapDrop 允许出现这些已知高危名（作为无副作用的纵深防御 drop），避免拒绝用户显式声明的加固配置。
var highRiskCapabilities = map[string]struct{}{
	"SYS_ADMIN":  {},
	"SYS_MODULE": {},
	"SYS_PTRACE": {},
	"SYS_RAWIO":  {},
	"SYS_BOOT":   {},
	"NET_ADMIN":  {},
	"BPF":        {},
	"PERFMON":    {},
	"MKNOD":      {},
}

var defaultSafeCapabilitiesMask = func() uint64 {
	var mask uint64
	for _, bit := range safeCapabilities {
		mask |= uint64(1) << bit
	}
	return mask
}()

// SecuritySpec 描述容器安全加固配置。
// NoNewPrivs 使用 *bool 以区分“未指定（默认 true）”与“显式设为 false（配合 default seccomp 时需拒绝）”。
type SecuritySpec struct {
	User           string   `json:"user,omitempty"`
	NoNewPrivs     *bool    `json:"no_new_privs,omitempty"`
	CapDrop        []string `json:"cap_drop,omitempty"`
	CapAdd         []string `json:"cap_add,omitempty"`
	SeccompProfile string   `json:"seccomp_profile,omitempty"`
	ReadOnlyRootfs bool     `json:"read_only_rootfs,omitempty"`
}

// Normalized 返回深拷贝指针与切片并规整字段大小写/空白后的 SecuritySpec 副本，避免污染调用方对象。
func (s SecuritySpec) Normalized() SecuritySpec {
	out := s
	out.User = strings.TrimSpace(s.User)
	out.SeccompProfile = strings.ToLower(strings.TrimSpace(s.SeccompProfile))
	if s.NoNewPrivs != nil {
		v := *s.NoNewPrivs
		out.NoNewPrivs = &v
	}
	if s.CapDrop != nil {
		out.CapDrop = make([]string, len(s.CapDrop))
		for i, c := range s.CapDrop {
			out.CapDrop[i] = normalizeCapName(c)
		}
	}
	if s.CapAdd != nil {
		out.CapAdd = make([]string, len(s.CapAdd))
		for i, c := range s.CapAdd {
			out.CapAdd[i] = normalizeCapName(c)
		}
	}
	return out
}

// HasOverrides 判断安全配置是否偏离默认基线（默认：未指定用户、no_new_privs=true、seccomp=default、无自定义能力变更）。
func (s SecuritySpec) HasOverrides() bool {
	if strings.TrimSpace(s.User) != "" {
		return true
	}
	if s.NoNewPrivs != nil && !*s.NoNewPrivs {
		return true
	}
	profile := strings.ToLower(strings.TrimSpace(s.SeccompProfile))
	if profile != "" && profile != SeccompDefault {
		return true
	}
	if s.ReadOnlyRootfs {
		return true
	}
	return len(s.CapDrop) > 0 || len(s.CapAdd) > 0
}

// EffectiveSecurity 返回补齐安全默认值的规范化 SecuritySpec（nil 或缺省时 no_new_privs=true、seccomp=default）。
func EffectiveSecurity(sec *SecuritySpec) SecuritySpec {
	if sec == nil {
		nnp := true
		return SecuritySpec{
			NoNewPrivs:     &nnp,
			SeccompProfile: SeccompDefault,
		}
	}
	out := sec.Normalized()
	if out.NoNewPrivs == nil {
		nnp := true
		out.NoNewPrivs = &nnp
	}
	if out.SeccompProfile == "" {
		out.SeccompProfile = SeccompDefault
	}
	return out
}

// ParseNumericUser 解析形如 "uid" 或 "uid:gid" 的纯数值用户标识（范围 [0, 65534]）。
// 仅指定单 UID（如 "1000"）时必须将 gid 默认为 uid（1000:1000），严禁回落至 root gid 0。
func ParseNumericUser(spec string) (uid int, gid int, hasUser bool, err error) {
	s := strings.TrimSpace(spec)
	if s == "" {
		return 0, 0, false, nil
	}
	parts := strings.Split(s, ":")
	if len(parts) > 2 {
		return 0, 0, false, fmt.Errorf("invalid numeric user %q: expected uid or uid:gid", spec)
	}
	uid, err = parseBoundedID(parts[0])
	if err != nil {
		return 0, 0, false, fmt.Errorf("invalid uid in user %q: %w", spec, err)
	}
	if len(parts) == 1 {
		return uid, uid, true, nil
	}
	gid, err = parseBoundedID(parts[1])
	if err != nil {
		return 0, 0, false, fmt.Errorf("invalid gid in user %q: %w", spec, err)
	}
	return uid, gid, true, nil
}

// EffectiveCapabilities 计算容器最终生效的 Linux capability 位掩码：
//   - 先解析数值用户：uid == 0 时初始基线为 10 项安全默认能力；uid > 0 时初始基线为 0（即使 CapDrop 未写 "ALL" 也不授予 root 默认能力）；
//   - uid == 0 按“基线 -> CapDrop(ALL/具名) -> CapAdd”计算；
//   - uid > 0 仅授予安全 CapAdd 并扣除具名 CapDrop（"ALL" 仅清空 0 基线，使 user=1000 + drop ALL + add NET_BIND_SERVICE 符合直觉）；
//   - CapAdd 严格拒绝高危能力与未知名称，CapDrop 拒绝未知名称。
func EffectiveCapabilities(sec *SecuritySpec) (uint64, error) {
	if sec == nil {
		return defaultSafeCapabilitiesMask, nil
	}
	uid, _, _, err := ParseNumericUser(sec.User)
	if err != nil {
		return 0, err
	}

	var dropAll bool
	var namedDropMask uint64
	for i, raw := range sec.CapDrop {
		name := normalizeCapName(raw)
		if name == "ALL" {
			dropAll = true
			continue
		}
		if bit, ok := safeCapabilities[name]; ok {
			namedDropMask |= uint64(1) << bit
			continue
		}
		if _, isHighRisk := highRiskCapabilities[name]; isHighRisk {
			// 高危能力本不在默认基线内，允许显式 CapDrop 作为无害加固声明。
			continue
		}
		return 0, fmt.Errorf("security.cap_drop[%d] unknown capability %q", i, raw)
	}

	var addMask uint64
	for i, raw := range sec.CapAdd {
		name := normalizeCapName(raw)
		if _, isHighRisk := highRiskCapabilities[name]; isHighRisk {
			return 0, fmt.Errorf("security.cap_add[%d] capability %q is forbidden", i, raw)
		}
		bit, ok := safeCapabilities[name]
		if !ok {
			return 0, fmt.Errorf("security.cap_add[%d] unknown or unsupported capability %q", i, raw)
		}
		addMask |= uint64(1) << bit
	}

	if uid > 0 {
		return addMask &^ namedDropMask, nil
	}
	mask := defaultSafeCapabilitiesMask
	if dropAll {
		mask = 0
	}
	mask &^= namedDropMask
	mask |= addMask
	return mask, nil
}

// validateVolumes 在规范化前对卷挂载原始字段执行路径逃逸、受保护系统路径与目标去重校验。
func validateVolumes(volumes []VolumeMount) error {
	seenTargets := make(map[string]struct{}, len(volumes))
	for i, raw := range volumes {
		vType := inferVolumeType(raw)
		name := strings.TrimSpace(raw.Name)
		src := strings.TrimSpace(raw.Source)
		target := strings.TrimSpace(raw.Target)

		switch vType {
		case VolumeTypeVolume:
			if !volumeNamePattern.MatchString(name) {
				return fmt.Errorf("volumes[%d].name %q is invalid", i, raw.Name)
			}
			if src != "" {
				return fmt.Errorf("volumes[%d].source must be empty for volume mount", i)
			}
		case VolumeTypeBind:
			if name != "" {
				return fmt.Errorf("volumes[%d].name must be empty for bind mount", i)
			}
			if src == "" || strings.ContainsRune(src, 0) || !strings.HasPrefix(src, "/") {
				return fmt.Errorf("volumes[%d].source %q must be an absolute path", i, raw.Source)
			}
			if hasDotDotSegment(src) {
				return fmt.Errorf("volumes[%d].source %q must not contain '..'", i, raw.Source)
			}
			if path.Clean(src) == "/" {
				return fmt.Errorf("volumes[%d].source must not be '/'", i)
			}
		default:
			return fmt.Errorf("volumes[%d].type %q must be volume or bind", i, raw.Type)
		}

		if target == "" || strings.ContainsRune(target, 0) || !strings.HasPrefix(target, "/") {
			return fmt.Errorf("volumes[%d].target %q must be an absolute path", i, raw.Target)
		}
		if hasDotDotSegment(target) {
			return fmt.Errorf("volumes[%d].target %q must not contain '..'", i, raw.Target)
		}
		cleanTarget := path.Clean(target)
		if isForbiddenMountTarget(cleanTarget) {
			return fmt.Errorf("volumes[%d].target %q is a forbidden mount target", i, raw.Target)
		}
		if _, dup := seenTargets[cleanTarget]; dup {
			return fmt.Errorf("duplicate volume target %q", cleanTarget)
		}
		seenTargets[cleanTarget] = struct{}{}
	}
	return nil
}

// isForbiddenMountTarget 拦截根路径、内核伪文件系统及精确 /tmp 根挂载（允许 /tmp/<subdir>）。
func isForbiddenMountTarget(cleanTarget string) bool {
	if cleanTarget == "/" || cleanTarget == "/tmp" {
		return true
	}
	for _, prefix := range []string{"/proc", "/sys", "/dev"} {
		if cleanTarget == prefix || strings.HasPrefix(cleanTarget, prefix+"/") {
			return true
		}
	}
	return false
}

// validateSecuritySpec 校验安全配置的用户标识、seccomp 组合约束及 capability 合法性。
func validateSecuritySpec(sec *SecuritySpec) error {
	if sec == nil {
		return nil
	}
	if _, _, _, err := ParseNumericUser(sec.User); err != nil {
		return err
	}
	profile := strings.ToLower(strings.TrimSpace(sec.SeccompProfile))
	if profile == "" {
		profile = SeccompDefault
	}
	switch profile {
	case SeccompDefault, SeccompUnconfined:
	default:
		return fmt.Errorf("security.seccomp_profile %q must be %q or %q", sec.SeccompProfile, SeccompDefault, SeccompUnconfined)
	}
	// Linux seccomp(2) 在非特权下加载过滤规则依赖 PR_SET_NO_NEW_PRIVS，default 策略强制禁止关闭。
	if profile == SeccompDefault && sec.NoNewPrivs != nil && !*sec.NoNewPrivs {
		return fmt.Errorf("security.seccomp_profile %q requires no_new_privs=true", SeccompDefault)
	}
	if _, err := EffectiveCapabilities(sec); err != nil {
		return err
	}
	return nil
}

func normalizeCapName(raw string) string {
	name := strings.ToUpper(strings.TrimSpace(raw))
	return strings.TrimPrefix(name, "CAP_")
}

func parseBoundedID(raw string) (int, error) {
	if raw == "" {
		return 0, errors.New("empty id")
	}
	for i := 0; i < len(raw); i++ {
		// 仅接受纯 ASCII 十进制数字，拦截 "+1000"、"-1" 或前导空白等非规范输入。
		if raw[i] < '0' || raw[i] > '9' {
			return 0, fmt.Errorf("id %q must be non-negative decimal integer", raw)
		}
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("id %q out of range: %w", raw, err)
	}
	if v < 0 || v > maxNumericID {
		return 0, fmt.Errorf("id %d out of range [0, %d]", v, maxNumericID)
	}
	return v, nil
}

func hasDotDotSegment(p string) bool {
	for _, seg := range strings.Split(p, "/") {
		if seg == ".." {
			return true
		}
	}
	return false
}
