package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"
	"unicode"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"google.golang.org/grpc"
)

const deployUsage = `用法: railctl deploy <subcommand> [flags/args]
子命令: create, get, list, update, scale, pause, resume, history, rollback, delete`

// containerSpecFlags 封装单容器 create 与 Deployment create/update 共享的模板参数集合，
// 避免在 main.go 与 deploy.go 间重复注册与解析端口、卷、探针、安全策略等旗标。
type containerSpecFlags struct {
	image                 *string
	cmdRaw                *string
	cpu                   *int64
	mem                   *int64
	disk                  *int64
	ports                 multiStringFlag
	volumes               multiStringFlag
	seccompProfile        *string
	readOnlyRootfs        *bool
	userSpec              *string
	capDrop               multiStringFlag
	capAdd                multiStringFlag
	noNewPrivs            *bool
	restartRaw            *string
	maxRestarts           *int
	selectors             multiStringFlag
	livenessHTTP          *string
	livenessTCP           *string
	livenessCmd           *string
	readinessHTTP         *string
	readinessTCP          *string
	readinessCmd          *string
	probeInitialDelay     *time.Duration
	probePeriod           *time.Duration
	probeTimeout          *time.Duration
	probeFailureThreshold *int
	probeSuccessThreshold *int
}

// register 向指定 FlagSet 注册容器模板公共旗标。
// defaultRestart/defaultMaxRestarts 区分单容器默认（OnFailure/3）与 Deployment 默认（""/0，交服务端补全 Always）。
func (f *containerSpecFlags) register(fs *flag.FlagSet, defaultRestart string, defaultMaxRestarts int) {
	f.image = fs.String("image", "", "镜像名称（必填）")
	f.cmdRaw = fs.String("cmd", "", "启动命令（可选，OCI 镜像可留空使用默认 Entrypoint/Cmd；支持单/双引号切分）")
	f.cpu = fs.Int64("cpu", 500, "CPU 请求（毫核）")
	f.mem = fs.Int64("mem", 256, "内存请求（MB）")
	f.disk = fs.Int64("disk", 512, "磁盘请求（MB）")
	fs.Var(&f.ports, "port", "端口映射，支持 containerPort 或 hostPort:containerPort[/tcp|udp]（可重复或逗号分隔）")
	fs.Var(&f.volumes, "volume", "卷挂载，格式 vol-name:/container/path[:ro|rw] 或 /host/path:/container/path:bind[:ro|rw]（可重复传入）")
	f.seccompProfile = fs.String("seccomp", "", "seccomp 策略: default 或 unconfined（仅在显式指定任一安全参数时生效，默认 default）")
	f.readOnlyRootfs = fs.Bool("read-only-rootfs", false, "以只读模式挂载容器根文件系统")
	f.userSpec = fs.String("user", "", "容器运行用户（纯数值格式 uid 或 uid:gid）")
	fs.Var(&f.capDrop, "cap-drop", "丢弃 Linux capability，如 ALL、CHOWN（可重复传入）")
	fs.Var(&f.capAdd, "cap-add", "添加允许的安全 Linux capability，如 NET_BIND_SERVICE（可重复传入）")
	f.noNewPrivs = fs.Bool("no-new-privs", true, "禁止进程通过 setuid/file capability 提权（default seccomp 要求为 true）")
	f.restartRaw = fs.String("restart", defaultRestart, "重启策略: OnFailure, Always, Never")
	f.maxRestarts = fs.Int("max-restarts", defaultMaxRestarts, "最大重启次数（Always 下 <=0 表示不限）")
	fs.Var(&f.selectors, "selector", "节点标签选择器，格式 k=v（可重复或逗号分隔）")
	f.livenessHTTP = fs.String("liveness-http", "", "存活 HTTP 探针，格式 [:port][/path]")
	f.livenessTCP = fs.String("liveness-tcp", "", "存活 TCP 探针，格式 [:port]")
	f.livenessCmd = fs.String("liveness-cmd", "", "存活 Exec 探针命令（支持引号切分）")
	f.readinessHTTP = fs.String("readiness-http", "", "就绪 HTTP 探针，格式 [:port][/path]")
	f.readinessTCP = fs.String("readiness-tcp", "", "就绪 TCP 探针，格式 [:port]")
	f.readinessCmd = fs.String("readiness-cmd", "", "就绪 Exec 探针命令（支持引号切分）")
	f.probeInitialDelay = fs.Duration("probe-initial-delay", 0, "探针首次延迟时间（>=0）")
	f.probePeriod = fs.Duration("probe-period", 0, "探针执行周期（0 使用服务端默认 5s）")
	f.probeTimeout = fs.Duration("probe-timeout", 0, "单次探针超时时间（0 使用服务端默认 1s）")
	f.probeFailureThreshold = fs.Int("probe-failure-threshold", 0, "探针连续失败判定阈值（0 使用服务端默认 3）")
	f.probeSuccessThreshold = fs.Int("probe-success-threshold", 0, "探针连续成功判定阈值（0 使用服务端默认 1）")
}

// build 解析全量容器模板旗标并构建 domain.ContainerSpec。
// allowEmptyRestart=true 时保留空字符串重启策略，使 Deployment 模板由服务端统一补全为 Always/0；
// 未显式指定任何安全参数时必须保持 Security==nil，确保 Phase 1-5 SpecHash 向后兼容。
func (f *containerSpecFlags) build(fs *flag.FlagSet, allowEmptyRestart bool) (domain.ContainerSpec, error) {
	if strings.TrimSpace(*f.image) == "" {
		return domain.ContainerSpec{}, errors.New("-image is required")
	}
	cmdSlice, err := splitCommand(*f.cmdRaw)
	if err != nil {
		return domain.ContainerSpec{}, fmt.Errorf("parse -cmd: %w", err)
	}
	ports, err := parsePorts(f.ports)
	if err != nil {
		return domain.ContainerSpec{}, err
	}
	volumes, err := parseVolumes(f.volumes)
	if err != nil {
		return domain.ContainerSpec{}, err
	}
	capDrop, err := copyNonEmptyTrimmed("cap-drop", f.capDrop)
	if err != nil {
		return domain.ContainerSpec{}, err
	}
	capAdd, err := copyNonEmptyTrimmed("cap-add", f.capAdd)
	if err != nil {
		return domain.ContainerSpec{}, err
	}
	selector, err := parseKVList(f.selectors)
	if err != nil {
		return domain.ContainerSpec{}, fmt.Errorf("parse -selector: %w", err)
	}

	var policy domain.RestartPolicy
	if allowEmptyRestart && strings.TrimSpace(*f.restartRaw) == "" {
		policy = ""
	} else {
		policy, err = parseRestartPolicy(*f.restartRaw)
		if err != nil {
			return domain.ContainerSpec{}, err
		}
	}

	livenessProbe, err := buildProbeSpec(
		"liveness",
		*f.livenessHTTP, *f.livenessTCP, *f.livenessCmd,
		*f.probeInitialDelay, *f.probePeriod, *f.probeTimeout,
		*f.probeFailureThreshold, *f.probeSuccessThreshold,
	)
	if err != nil {
		return domain.ContainerSpec{}, err
	}
	readinessProbe, err := buildProbeSpec(
		"readiness",
		*f.readinessHTTP, *f.readinessTCP, *f.readinessCmd,
		*f.probeInitialDelay, *f.probePeriod, *f.probeTimeout,
		*f.probeFailureThreshold, *f.probeSuccessThreshold,
	)
	if err != nil {
		return domain.ContainerSpec{}, err
	}

	visited := collectVisitedFlags(fs)
	probeFlagsSet := hasAnyVisited(visited,
		"probe-initial-delay", "probe-period", "probe-timeout", "probe-failure-threshold", "probe-success-threshold",
	)
	securityFlagsSet := hasAnyVisited(visited,
		"seccomp", "read-only-rootfs", "user", "cap-drop", "cap-add", "no-new-privs",
	)
	if probeFlagsSet && livenessProbe == nil && readinessProbe == nil {
		return domain.ContainerSpec{}, errors.New("-probe-* flags require at least one of -liveness-http/-liveness-tcp/-liveness-cmd or -readiness-http/-readiness-tcp/-readiness-cmd")
	}

	resolvedMaxRestarts := *f.maxRestarts
	if (policy == domain.RestartAlways || policy == "") && !visited["max-restarts"] {
		resolvedMaxRestarts = 0
	}

	var securitySpec *domain.SecuritySpec
	if securityFlagsSet {
		nnp := *f.noNewPrivs
		profile := strings.TrimSpace(*f.seccompProfile)
		if profile == "" {
			profile = domain.SeccompDefault
		}
		securitySpec = &domain.SecuritySpec{
			User:           strings.TrimSpace(*f.userSpec),
			NoNewPrivs:     &nnp,
			CapDrop:        capDrop,
			CapAdd:         capAdd,
			SeccompProfile: profile,
			ReadOnlyRootfs: *f.readOnlyRootfs,
		}
	}

	return domain.ContainerSpec{
		Image:          *f.image,
		Command:        cmdSlice,
		Resources:      domain.ResourceSpec{CPUMillis: *f.cpu, MemoryMB: *f.mem, DiskMB: *f.disk},
		Ports:          ports,
		NodeSelector:   selector,
		RestartPolicy:  policy,
		MaxRestarts:    resolvedMaxRestarts,
		LivenessProbe:  livenessProbe,
		ReadinessProbe: readinessProbe,
		Volumes:        volumes,
		Security:       securitySpec,
	}, nil
}

// containerSpecPatch 保存 deploy update 中仅针对 fs.Visit 命中的局部字段变更，
// 在发起任何远程 GetDeployment/UpdateDeployment 拨号前即完成全部本地语法校验。
type containerSpecPatch struct {
	visited           map[string]bool
	cmdSlice          []string
	ports             []domain.PortMapping
	volumes           []domain.VolumeMount
	capDrop           []string
	capAdd            []string
	selectors         map[string]string
	policy            domain.RestartPolicy
	livenessSet       bool
	livenessProbe     *domain.ProbeSpec
	readinessSet      bool
	readinessProbe    *domain.ProbeSpec
	probeModifiersSet bool
	securityFlagsSet  bool
	flags             *containerSpecFlags
}

func (f *containerSpecFlags) parsePatch(visited map[string]bool) (*containerSpecPatch, error) {
	p := &containerSpecPatch{visited: visited, flags: f}
	var err error
	if visited["image"] && strings.TrimSpace(*f.image) == "" {
		return nil, errors.New("-image must not be empty")
	}
	if visited["cmd"] {
		p.cmdSlice, err = splitCommand(*f.cmdRaw)
		if err != nil {
			return nil, fmt.Errorf("parse -cmd: %w", err)
		}
	}
	if visited["cpu"] && *f.cpu <= 0 {
		return nil, fmt.Errorf("invalid -cpu %d (must be > 0)", *f.cpu)
	}
	if visited["mem"] && *f.mem <= 0 {
		return nil, fmt.Errorf("invalid -mem %d (must be > 0)", *f.mem)
	}
	if visited["disk"] && *f.disk <= 0 {
		return nil, fmt.Errorf("invalid -disk %d (must be > 0)", *f.disk)
	}
	if visited["port"] {
		p.ports, err = parsePorts(f.ports)
		if err != nil {
			return nil, err
		}
	}
	if visited["volume"] {
		p.volumes, err = parseVolumes(f.volumes)
		if err != nil {
			return nil, err
		}
	}
	if visited["cap-drop"] {
		p.capDrop, err = copyNonEmptyTrimmed("cap-drop", f.capDrop)
		if err != nil {
			return nil, err
		}
	}
	if visited["cap-add"] {
		p.capAdd, err = copyNonEmptyTrimmed("cap-add", f.capAdd)
		if err != nil {
			return nil, err
		}
	}
	if visited["selector"] {
		p.selectors, err = parseKVList(f.selectors)
		if err != nil {
			return nil, fmt.Errorf("parse -selector: %w", err)
		}
	}
	if visited["restart"] {
		if strings.TrimSpace(*f.restartRaw) == "" {
			p.policy = ""
		} else {
			p.policy, err = parseRestartPolicy(*f.restartRaw)
			if err != nil {
				return nil, err
			}
		}
	}
	p.probeModifiersSet = hasAnyVisited(visited,
		"probe-initial-delay", "probe-period", "probe-timeout", "probe-failure-threshold", "probe-success-threshold",
	)
	if p.probeModifiersSet {
		// 仅调整探针周期/阈值时也必须在拨号前拦下负数与 int32 溢出。
		if err := validateProbeModifierValues(*f.probeInitialDelay, *f.probePeriod, *f.probeTimeout, *f.probeFailureThreshold, *f.probeSuccessThreshold); err != nil {
			return nil, err
		}
	}
	p.livenessSet = hasAnyVisited(visited, "liveness-http", "liveness-tcp", "liveness-cmd")
	if p.livenessSet {
		p.livenessProbe, err = buildProbeSpec(
			"liveness",
			*f.livenessHTTP, *f.livenessTCP, *f.livenessCmd,
			*f.probeInitialDelay, *f.probePeriod, *f.probeTimeout,
			*f.probeFailureThreshold, *f.probeSuccessThreshold,
		)
		if err != nil {
			return nil, err
		}
	}
	p.readinessSet = hasAnyVisited(visited, "readiness-http", "readiness-tcp", "readiness-cmd")
	if p.readinessSet {
		p.readinessProbe, err = buildProbeSpec(
			"readiness",
			*f.readinessHTTP, *f.readinessTCP, *f.readinessCmd,
			*f.probeInitialDelay, *f.probePeriod, *f.probeTimeout,
			*f.probeFailureThreshold, *f.probeSuccessThreshold,
		)
		if err != nil {
			return nil, err
		}
	}
	p.securityFlagsSet = hasAnyVisited(visited,
		"seccomp", "read-only-rootfs", "user", "cap-drop", "cap-add", "no-new-privs",
	)
	return p, nil
}

// apply 将显式传入的字段增量合入已深拷贝的旧 Template，保证未触及的字段原样保留。
func (p *containerSpecPatch) apply(tmpl *domain.ContainerSpec) error {
	v := p.visited
	f := p.flags
	if v["image"] {
		tmpl.Image = *f.image
	}
	if v["cmd"] {
		tmpl.Command = p.cmdSlice
	}
	if v["cpu"] {
		tmpl.Resources.CPUMillis = *f.cpu
	}
	if v["mem"] {
		tmpl.Resources.MemoryMB = *f.mem
	}
	if v["disk"] {
		tmpl.Resources.DiskMB = *f.disk
	}
	if v["port"] {
		tmpl.Ports = p.ports
	}
	if v["volume"] {
		tmpl.Volumes = p.volumes
	}
	if v["selector"] {
		if tmpl.NodeSelector == nil && len(p.selectors) > 0 {
			tmpl.NodeSelector = make(map[string]string, len(p.selectors))
		}
		for k, val := range p.selectors {
			tmpl.NodeSelector[k] = val
		}
	}
	if v["restart"] {
		tmpl.RestartPolicy = p.policy
		if (p.policy == domain.RestartAlways || p.policy == "") && !v["max-restarts"] {
			tmpl.MaxRestarts = 0
		}
	}
	if v["max-restarts"] {
		tmpl.MaxRestarts = *f.maxRestarts
	}
	if p.livenessSet {
		tmpl.LivenessProbe = p.livenessProbe
	}
	if p.readinessSet {
		tmpl.ReadinessProbe = p.readinessProbe
	}
	if p.probeModifiersSet && !p.livenessSet && !p.readinessSet {
		if tmpl.LivenessProbe == nil && tmpl.ReadinessProbe == nil {
			return errors.New("-probe-* flags require an existing probe or at least one of -liveness-*/-readiness-* flags")
		}
		applyProbeModifiers(tmpl.LivenessProbe, v, f)
		applyProbeModifiers(tmpl.ReadinessProbe, v, f)
	}
	if p.securityFlagsSet {
		// 既无历史安全配置时补齐默认基线（default seccomp + no_new_privs=true），
		// 已有安全配置时仅覆盖显式传入的字段，避免误清空用户原配 User/CapDrop。
		if tmpl.Security == nil {
			defaultNNP := true
			tmpl.Security = &domain.SecuritySpec{
				NoNewPrivs:     &defaultNNP,
				SeccompProfile: domain.SeccompDefault,
			}
		}
		if v["seccomp"] {
			profile := strings.TrimSpace(*f.seccompProfile)
			if profile == "" {
				profile = domain.SeccompDefault
			}
			tmpl.Security.SeccompProfile = profile
		}
		if v["read-only-rootfs"] {
			tmpl.Security.ReadOnlyRootfs = *f.readOnlyRootfs
		}
		if v["user"] {
			tmpl.Security.User = strings.TrimSpace(*f.userSpec)
		}
		if v["cap-drop"] {
			tmpl.Security.CapDrop = p.capDrop
		}
		if v["cap-add"] {
			tmpl.Security.CapAdd = p.capAdd
		}
		if v["no-new-privs"] {
			nnp := *f.noNewPrivs
			tmpl.Security.NoNewPrivs = &nnp
		}
	}
	return nil
}

func applyProbeModifiers(probe *domain.ProbeSpec, visited map[string]bool, f *containerSpecFlags) {
	if probe == nil {
		return
	}
	if visited["probe-initial-delay"] {
		probe.InitialDelay = *f.probeInitialDelay
	}
	if visited["probe-period"] {
		probe.Period = *f.probePeriod
	}
	if visited["probe-timeout"] {
		probe.Timeout = *f.probeTimeout
	}
	if visited["probe-failure-threshold"] {
		probe.FailureThreshold = int32(*f.probeFailureThreshold)
	}
	if visited["probe-success-threshold"] {
		probe.SuccessThreshold = int32(*f.probeSuccessThreshold)
	}
}

func validateProbeModifierValues(initialDelay, period, timeout time.Duration, failureThreshold, successThreshold int) error {
	if initialDelay < 0 {
		return fmt.Errorf("invalid -probe-initial-delay %v (must be >= 0)", initialDelay)
	}
	if period < 0 {
		return fmt.Errorf("invalid -probe-period %v (must be >= 0)", period)
	}
	if timeout < 0 {
		return fmt.Errorf("invalid -probe-timeout %v (must be >= 0)", timeout)
	}
	if failureThreshold < 0 || int64(failureThreshold) > math.MaxInt32 {
		return fmt.Errorf("invalid -probe-failure-threshold %d (must be in [0, %d])", failureThreshold, math.MaxInt32)
	}
	if successThreshold < 0 || int64(successThreshold) > math.MaxInt32 {
		return fmt.Errorf("invalid -probe-success-threshold %d (must be in [0, %d])", successThreshold, math.MaxInt32)
	}
	return nil
}

func collectVisitedFlags(fs *flag.FlagSet) map[string]bool {
	visited := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		visited[f.Name] = true
	})
	return visited
}

func hasAnyVisited(visited map[string]bool, names ...string) bool {
	for _, n := range names {
		if visited[n] {
			return true
		}
	}
	return false
}

// validateCLIKey 与 domain 键规则保持一致，用于在纯解析函数及拨号前立即拦截非法键名。
func validateCLIKey(key, field string) error {
	if strings.TrimSpace(key) == "" {
		return fmt.Errorf("%s must not be empty", field)
	}
	for _, r := range key {
		if unicode.IsSpace(r) || unicode.IsControl(r) || r == '=' || r == ':' {
			return fmt.Errorf("%s %q contains invalid character %q", field, key, r)
		}
	}
	return nil
}

func isValidCLITaintEffect(effect domain.TaintEffect) bool {
	switch effect {
	case domain.TaintEffectNoSchedule, domain.TaintEffectPreferNoSchedule, domain.TaintEffectNoExecute:
		return true
	default:
		return false
	}
}

func parseAffinityWeight(raw string) (int32, error) {
	w, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil {
		return 0, fmt.Errorf("invalid preferred weight %q: %w", raw, err)
	}
	if w < 1 || w > 100 {
		return 0, fmt.Errorf("preferred weight %d out of range [1, 100]", w)
	}
	return int32(w), nil
}

func parseDeploymentStrategyType(raw string) (domain.DeploymentStrategyType, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "rollingupdate":
		return domain.StrategyRollingUpdate, nil
	case "recreate":
		return domain.StrategyRecreate, nil
	default:
		return "", fmt.Errorf("invalid -strategy %q (supported: RollingUpdate, Recreate)", raw)
	}
}

func validateNonNegInt32Flag(name string, val int) (int32, error) {
	if val < 0 || int64(val) > math.MaxInt32 {
		return 0, fmt.Errorf("invalid -%s %d (must be in [0, %d])", name, val, math.MaxInt32)
	}
	return int32(val), nil
}

// parseTaintExprs 解析污点增删表达式列表并拦截同命令内的矛盾或重复写入操作：
//   - 删除: <key>- (清空该 key 全部 effect) 或 <key>:<Effect>- (精确移除 (key, effect))
//   - 新增/更新: <key>=<val>:<Effect> 或 <key>:<Effect> (空 value)
func parseTaintExprs(exprs []string) (upserts []domain.Taint, removes []domain.Taint, err error) {
	if len(exprs) == 0 {
		return nil, nil, errors.New("at least one taint expression is required")
	}

	type taintPair struct {
		key    string
		effect domain.TaintEffect
	}
	upsertSeen := make(map[taintPair]bool)
	removeSeen := make(map[taintPair]bool)
	removeAllKeys := make(map[string]bool)

	for _, raw := range exprs {
		s := strings.TrimSpace(raw)
		if s == "" {
			return nil, nil, errors.New("taint expression must not be empty")
		}
		if strings.HasSuffix(s, "-") {
			body := strings.TrimSuffix(s, "-")
			if body == "" {
				return nil, nil, fmt.Errorf("invalid taint removal %q: key must not be empty", raw)
			}
			// 删除语法只允许 <key>- 或 <key>:<Effect>-，拒绝携带 "=value" 避免误以为按值删除。
			if strings.Contains(body, "=") {
				return nil, nil, fmt.Errorf("invalid taint removal %q: value is not allowed when removing taint", raw)
			}
			var key string
			var effect domain.TaintEffect
			if idx := strings.LastIndex(body, ":"); idx >= 0 {
				key = body[:idx]
				effStr := body[idx+1:]
				if effStr == "" {
					return nil, nil, fmt.Errorf("invalid taint removal %q: effect must not be empty after ':'", raw)
				}
				effect = domain.TaintEffect(effStr)
				if !isValidCLITaintEffect(effect) {
					return nil, nil, fmt.Errorf("invalid taint effect %q in %q (supported: NoSchedule, PreferNoSchedule, NoExecute)", effStr, raw)
				}
			} else {
				key = body
			}
			if err := validateCLIKey(key, "taint.key"); err != nil {
				return nil, nil, fmt.Errorf("invalid taint removal %q: %w", raw, err)
			}
			if effect == "" {
				removeAllKeys[key] = true
			} else {
				removeSeen[taintPair{key: key, effect: effect}] = true
			}
			removes = append(removes, domain.Taint{Key: key, Effect: effect})
			continue
		}

		// 新增/更新语法：最后一个 ':' 分隔 effect，左侧若含 '=' 则首个 '=' 分隔 key 与 value。
		colonIdx := strings.LastIndex(s, ":")
		if colonIdx < 0 {
			return nil, nil, fmt.Errorf("invalid taint %q (expected key[=val]:Effect or key[:Effect]-)", raw)
		}
		left := s[:colonIdx]
		effect := domain.TaintEffect(s[colonIdx+1:])
		var key, val string
		if k, v, hasEq := strings.Cut(left, "="); hasEq {
			key = k
			val = v
		} else {
			key = left
		}
		t := domain.Taint{Key: key, Value: val, Effect: effect}
		if err := domain.ValidateTaint(t); err != nil {
			return nil, nil, fmt.Errorf("invalid taint %q: %w", raw, err)
		}
		pair := taintPair{key: key, effect: effect}
		if upsertSeen[pair] {
			return nil, nil, fmt.Errorf("conflicting duplicate taint upsert for %s:%s", key, effect)
		}
		upsertSeen[pair] = true
		upserts = append(upserts, t)
	}

	// 同条命令内拒绝互相矛盾的增删组合，避免依赖执行顺序导致运维误判结果。
	for pair := range upsertSeen {
		if removeAllKeys[pair.key] {
			return nil, nil, fmt.Errorf("conflicting taint operations for key %q: cannot upsert %s:%s and remove all effects in one command", pair.key, pair.key, pair.effect)
		}
		if removeSeen[pair] {
			return nil, nil, fmt.Errorf("conflicting taint operations for %s:%s: cannot upsert and remove in one command", pair.key, pair.effect)
		}
	}
	if _, err := domain.ApplyNodeTaints(nil, upserts, removes); err != nil {
		return nil, nil, err
	}
	return upserts, removes, nil
}

// parseNodeAffinityExprs 按 Spec §3.5(2) 解析节点亲和表达式列表：
//   - [required:]<key> <In|NotIn|Exists|DoesNotExist>[ <v1,v2>]
//   - preferred:<weight>:<key> <In|NotIn|Exists|DoesNotExist>[ <v1,v2>]
//
// 多条 required 表达式合并为单个 NodeSelectorTerm 的 AND 条件。
func parseNodeAffinityExprs(exprs []string) (*domain.NodeAffinitySpec, error) {
	if len(exprs) == 0 {
		return nil, nil
	}
	var (
		requiredReqs []domain.LabelSelectorRequirement
		preferred    []domain.PreferredSchedulingTerm
	)
	for _, raw := range exprs {
		s := strings.TrimSpace(raw)
		if s == "" {
			return nil, errors.New("node affinity expression must not be empty")
		}
		var (
			isPreferred bool
			weight      int32
			exprPart    string
		)
		switch {
		case strings.HasPrefix(s, "preferred:"):
			rest := strings.TrimPrefix(s, "preferred:")
			wStr, body, ok := strings.Cut(rest, ":")
			if !ok {
				return nil, fmt.Errorf("invalid preferred node affinity %q (expected preferred:<weight>:<key> <op>[ <v1,v2>])", raw)
			}
			var err error
			weight, err = parseAffinityWeight(wStr)
			if err != nil {
				return nil, fmt.Errorf("invalid node affinity %q: %w", raw, err)
			}
			isPreferred = true
			exprPart = strings.TrimSpace(body)
		case strings.HasPrefix(s, "required:"):
			exprPart = strings.TrimSpace(strings.TrimPrefix(s, "required:"))
		default:
			exprPart = s
		}

		fields := strings.Fields(exprPart)
		if len(fields) < 2 || len(fields) > 3 {
			return nil, fmt.Errorf("invalid node affinity expression %q (expected <key> <In|NotIn|Exists|DoesNotExist>[ <v1,v2>], no spaces in values)", raw)
		}
		key := fields[0]
		if err := validateCLIKey(key, "node_affinity.key"); err != nil {
			return nil, fmt.Errorf("invalid node affinity %q: %w", raw, err)
		}
		op := domain.LabelSelectorOperator(fields[1])
		req := domain.LabelSelectorRequirement{Key: key, Operator: op}
		switch op {
		case domain.LabelOpIn, domain.LabelOpNotIn:
			if len(fields) != 3 {
				return nil, fmt.Errorf("node affinity operator %s requires comma-separated values in %q", op, raw)
			}
			parts := strings.Split(fields[2], ",")
			values := make([]string, 0, len(parts))
			for _, part := range parts {
				v := strings.TrimSpace(part)
				if v == "" {
					return nil, fmt.Errorf("node affinity %q contains empty value in %q", raw, fields[2])
				}
				values = append(values, v)
			}
			req.Values = values
		case domain.LabelOpExists, domain.LabelOpDoesNotExist:
			if len(fields) != 2 {
				return nil, fmt.Errorf("node affinity operator %s must not specify values in %q", op, raw)
			}
		default:
			return nil, fmt.Errorf("invalid node affinity operator %q in %q (supported: In, NotIn, Exists, DoesNotExist)", op, raw)
		}

		if isPreferred {
			preferred = append(preferred, domain.PreferredSchedulingTerm{
				Weight:     weight,
				Preference: domain.NodeSelectorTerm{MatchExpressions: []domain.LabelSelectorRequirement{req}},
			})
		} else {
			requiredReqs = append(requiredReqs, req)
		}
	}

	out := &domain.NodeAffinitySpec{}
	if len(requiredReqs) > 0 {
		out.RequiredDuringScheduling = []domain.NodeSelectorTerm{{MatchExpressions: requiredReqs}}
	}
	if len(preferred) > 0 {
		out.PreferredDuringScheduling = preferred
	}
	return out, nil
}

// parseContainerAffinityExprs 按 Spec §3.5(2) 解析容器亲和或反亲和表达式：
// [required|preferred:<weight>:]<topoKey>:<k1=v1,k2=v2>
func parseContainerAffinityExprs(exprs []string) (*domain.ContainerAffinityRule, error) {
	if len(exprs) == 0 {
		return nil, nil
	}
	out := &domain.ContainerAffinityRule{}
	for _, raw := range exprs {
		s := strings.TrimSpace(raw)
		if s == "" {
			return nil, errors.New("container affinity expression must not be empty")
		}
		var (
			isPreferred bool
			weight      int32
			body        string
		)
		switch {
		case strings.HasPrefix(s, "preferred:"):
			rest := strings.TrimPrefix(s, "preferred:")
			wStr, after, ok := strings.Cut(rest, ":")
			if !ok {
				return nil, fmt.Errorf("invalid preferred container affinity %q (expected preferred:<weight>:<topoKey>:<k1=v1,...>)", raw)
			}
			var err error
			weight, err = parseAffinityWeight(wStr)
			if err != nil {
				return nil, fmt.Errorf("invalid container affinity %q: %w", raw, err)
			}
			isPreferred = true
			body = strings.TrimSpace(after)
		case strings.HasPrefix(s, "required:"):
			body = strings.TrimSpace(strings.TrimPrefix(s, "required:"))
		default:
			body = s
		}

		topoKey, selStr, ok := strings.Cut(body, ":")
		if !ok {
			return nil, fmt.Errorf("invalid container affinity %q (expected [required|preferred:<weight>:]<topoKey>:<k1=v1,...>)", raw)
		}
		topoKey = strings.TrimSpace(topoKey)
		if err := validateCLIKey(topoKey, "topology_key"); err != nil {
			return nil, fmt.Errorf("invalid container affinity %q: %w", raw, err)
		}
		selStr = strings.TrimSpace(selStr)
		if selStr == "" {
			return nil, fmt.Errorf("invalid container affinity %q: label selector must not be empty", raw)
		}
		// parseKVList 会跳过空逗号项，此处预先拦截尾随逗号或空段以确保表达式严格无歧义。
		for _, seg := range strings.Split(selStr, ",") {
			if strings.TrimSpace(seg) == "" {
				return nil, fmt.Errorf("invalid container affinity %q: empty selector item", raw)
			}
		}
		labels, err := parseKVList([]string{selStr})
		if err != nil {
			return nil, fmt.Errorf("invalid container affinity %q: %w", raw, err)
		}
		if len(labels) == 0 {
			return nil, fmt.Errorf("invalid container affinity %q: label selector must not be empty", raw)
		}
		for k := range labels {
			if err := validateCLIKey(k, "label_selector.key"); err != nil {
				return nil, fmt.Errorf("invalid container affinity %q: %w", raw, err)
			}
		}

		term := domain.ContainerAffinityTerm{
			TopologyKey:   topoKey,
			LabelSelector: domain.LabelSelector{MatchLabels: labels},
		}
		if isPreferred {
			out.PreferredDuringScheduling = append(out.PreferredDuringScheduling, domain.WeightedContainerAffinityTerm{
				Weight: weight,
				Term:   term,
			})
		} else {
			out.RequiredDuringScheduling = append(out.RequiredDuringScheduling, term)
		}
	}
	return out, nil
}

// parseTolerationExprs 按 Spec §3.5(2) 解析污点容忍表达式：
//   - *[:Effect][:tolSec]      -> Key="", Operator=Exists
//   - key=val[:Effect][:tolSec] -> Operator=Equal
//   - key[:Effect][:tolSec]     -> Operator=Exists
func parseTolerationExprs(exprs []string) ([]domain.Toleration, error) {
	if len(exprs) == 0 {
		return nil, nil
	}
	out := make([]domain.Toleration, 0, len(exprs))
	for _, raw := range exprs {
		s := strings.TrimSpace(raw)
		if s == "" {
			return nil, errors.New("toleration expression must not be empty")
		}
		parts := strings.Split(s, ":")
		if len(parts) > 3 {
			return nil, fmt.Errorf("invalid toleration %q (expected *|key|key=val[:Effect][:tolSec])", raw)
		}
		head := parts[0]
		if head == "" {
			return nil, fmt.Errorf("invalid toleration %q: key must not be empty (use '*' for wildcard)", raw)
		}

		var tol domain.Toleration
		switch {
		case head == "*":
			tol.Operator = domain.TolerationOpExists
		case strings.Contains(head, "="):
			k, v, _ := strings.Cut(head, "=")
			if err := validateCLIKey(k, "toleration.key"); err != nil {
				return nil, fmt.Errorf("invalid toleration %q: %w", raw, err)
			}
			tol.Key = k
			tol.Operator = domain.TolerationOpEqual
			tol.Value = v
		default:
			if err := validateCLIKey(head, "toleration.key"); err != nil {
				return nil, fmt.Errorf("invalid toleration %q: %w", raw, err)
			}
			tol.Key = head
			tol.Operator = domain.TolerationOpExists
		}

		if len(parts) >= 2 {
			effStr := strings.TrimSpace(parts[1])
			if effStr == "" {
				// 仅允许 "key::30" 形式省略 Effect；"key:" 尾部空冒号视为输入错误。
				if len(parts) == 2 {
					return nil, fmt.Errorf("invalid toleration %q: empty effect", raw)
				}
			} else {
				effect := domain.TaintEffect(effStr)
				if !isValidCLITaintEffect(effect) {
					return nil, fmt.Errorf("invalid toleration effect %q in %q (supported: NoSchedule, PreferNoSchedule, NoExecute)", effStr, raw)
				}
				tol.Effect = effect
			}
		}

		if len(parts) == 3 {
			secStr := strings.TrimSpace(parts[2])
			if secStr == "" {
				return nil, fmt.Errorf("invalid toleration %q: toleration seconds must not be empty", raw)
			}
			sec, err := strconv.ParseInt(secStr, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("invalid toleration seconds %q in %q: %w", secStr, raw, err)
			}
			if sec < 0 {
				return nil, fmt.Errorf("toleration seconds must be >= 0 in %q", raw)
			}
			// NoSchedule/PreferNoSchedule 无驱逐宽限语义，提前在客户端拒绝以防误解。
			if tol.Effect != "" && tol.Effect != domain.TaintEffectNoExecute {
				return nil, fmt.Errorf("toleration seconds is only allowed for NoExecute or empty effect in %q", raw)
			}
			tol.TolerationSeconds = &sec
		}

		out = append(out, tol)
	}
	return out, nil
}

// cmdTaint 执行节点污点原子增删（railctl taint [-output json|table] <node-id> <expr>...）。
// 兼容将 -output 置于节点参数之前或污点表达式之后两种调用习惯。
func cmdTaint(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	const usage = "usage: railctl taint [-output json|table] <node-id> <key[=val]:Effect|key[:Effect]->..."
	fs := flag.NewFlagSet("taint", flag.ContinueOnError)
	fs.SetOutput(stderr)
	output := fs.String("output", "json", "输出格式: json 或 table")
	if len(args) == 0 {
		return errors.New(usage)
	}

	var (
		nodeID string
		exprs  []string
	)
	if strings.HasPrefix(args[0], "-") {
		if err := fs.Parse(args); err != nil {
			return err
		}
		rest := fs.Args()
		if len(rest) < 2 {
			return errors.New(usage)
		}
		nodeID = rest[0]
		exprs = rest[1:]
	} else {
		nodeID = args[0]
		for i := 1; i < len(args); i++ {
			tok := args[i]
			switch {
			case tok == "-h" || tok == "--help" || tok == "-help":
				return fs.Parse([]string{"-h"})
			case tok == "-output" || tok == "--output":
				if i+1 >= len(args) {
					return errors.New("flag needs an argument: -output")
				}
				*output = args[i+1]
				i++
			case strings.HasPrefix(tok, "-output="):
				*output = strings.TrimPrefix(tok, "-output=")
			case strings.HasPrefix(tok, "--output="):
				*output = strings.TrimPrefix(tok, "--output=")
			default:
				exprs = append(exprs, tok)
			}
		}
		if len(exprs) == 0 {
			return errors.New(usage)
		}
	}

	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	upserts, removes, err := parseTaintExprs(exprs)
	if err != nil {
		return err
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		var resp *apiv1.NodeResp
		if err := pool.CallControlPlane(rpcCtx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = client.SetNodeTaints(callCtx, &apiv1.SetNodeTaintsReq{
				NodeID: nodeID,
				Upsert: upserts,
				Remove: removes,
			}, opts...)
			return e
		}); err != nil {
			return err
		}
		if format == "table" {
			return renderNodeTaintsTable(stdout, resp.Node)
		}
		return printJSON(stdout, resp.Node)
	})
}

func cmdDeploy(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		fmt.Fprintln(stderr, deployUsage)
		return errors.New("missing deploy subcommand")
	}
	sub := args[0]
	subArgs := args[1:]
	switch sub {
	case "-h", "--help", "-help":
		fmt.Fprintln(stderr, deployUsage)
		return flag.ErrHelp
	case "create":
		return cmdDeployCreate(ctx, dial, subArgs, stdout, stderr)
	case "get":
		return cmdDeployGet(ctx, dial, subArgs, stdout, stderr)
	case "list":
		return cmdDeployList(ctx, dial, subArgs, stdout, stderr)
	case "update":
		return cmdDeployUpdate(ctx, dial, subArgs, stdout, stderr)
	case "scale":
		return cmdDeployScale(ctx, dial, subArgs, stdout, stderr)
	case "pause":
		return cmdDeployPause(ctx, dial, subArgs, stdout, stderr)
	case "resume":
		return cmdDeployResume(ctx, dial, subArgs, stdout, stderr)
	case "history":
		return cmdDeployHistory(ctx, dial, subArgs, stdout, stderr)
	case "rollback":
		return cmdDeployRollback(ctx, dial, subArgs, stdout, stderr)
	case "delete":
		return cmdDeployDelete(ctx, dial, subArgs, stdout, stderr)
	default:
		fmt.Fprintln(stderr, deployUsage)
		return fmt.Errorf("unknown deploy subcommand %q", sub)
	}
}

func cmdDeployCreate(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("deploy create", flag.ContinueOnError)
	fs.SetOutput(stderr)
	name := fs.String("name", "", "Deployment 唯一名称（必填）")
	replicas := fs.Int("replicas", 1, "期望副本数（>=0）")
	strategyRaw := fs.String("strategy", string(domain.StrategyRollingUpdate), "发布策略: RollingUpdate 或 Recreate")
	maxSurge := fs.Int("max-surge", 0, "滚动升级最大激增副本数（不传由服务端按默认规则补全）")
	maxUnavailable := fs.Int("max-unavailable", 0, "滚动升级最大不可用副本数（不传由服务端按默认规则补全）")
	revLimit := fs.Int("revision-history-limit", 0, "历史修订保留上限（0 使用默认 10，非零范围 [2, 50]）")
	idempotencyKey := fs.String("idempotency-key", "", "请求幂等键（未传自动生成 UUIDv4）")
	output := fs.String("output", "json", "输出格式: json 或 table")

	var (
		specFlags    containerSpecFlags
		labels       multiStringFlag
		nodeAffinity multiStringFlag
		affinity     multiStringFlag
		antiAffinity multiStringFlag
		tolerations  multiStringFlag
	)
	// Deployment 默认重启策略留空交服务端补全 Always，最大重启次数默认 0（不封顶）。
	specFlags.register(fs, "", 0)
	fs.Var(&labels, "label", "容器标签，格式 k=v（可重复或逗号分隔）")
	fs.Var(&nodeAffinity, "node-affinity", "节点亲和表达式（可重复）：[required|preferred:<weight>:]<key> <In|NotIn|Exists|DoesNotExist>[ <v1,v2>]")
	fs.Var(&affinity, "affinity", "容器间亲和表达式（可重复）：[required|preferred:<weight>:]<topoKey>:<k1=v1,...>")
	fs.Var(&antiAffinity, "anti-affinity", "容器间反亲和表达式（可重复）：[required|preferred:<weight>:]<topoKey>:<k1=v1,...>")
	fs.Var(&tolerations, "toleration", "污点容忍表达式（可重复）：*|key|key=val[:Effect][:tolSec]")

	if err := fs.Parse(args); err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	if strings.TrimSpace(*name) == "" {
		return errors.New("-name is required")
	}
	replicas32, err := validateNonNegInt32Flag("replicas", *replicas)
	if err != nil {
		return err
	}
	revLimit32, err := validateNonNegInt32Flag("revision-history-limit", *revLimit)
	if err != nil {
		return err
	}
	strategyType, err := parseDeploymentStrategyType(*strategyRaw)
	if err != nil {
		return err
	}
	visited := collectVisitedFlags(fs)
	strategy := domain.DeploymentStrategy{Type: strategyType}
	if visited["max-surge"] || visited["max-unavailable"] {
		ru := &domain.RollingUpdateStrategy{}
		if visited["max-surge"] {
			v, vErr := validateNonNegInt32Flag("max-surge", *maxSurge)
			if vErr != nil {
				return vErr
			}
			ru.MaxSurge = &v
		}
		if visited["max-unavailable"] {
			v, vErr := validateNonNegInt32Flag("max-unavailable", *maxUnavailable)
			if vErr != nil {
				return vErr
			}
			ru.MaxUnavailable = &v
		}
		strategy.RollingUpdate = ru
	}

	tmpl, err := specFlags.build(fs, true)
	if err != nil {
		return err
	}
	tmpl.Labels, err = parseKVList(labels)
	if err != nil {
		return fmt.Errorf("parse -label: %w", err)
	}
	nodeAff, err := parseNodeAffinityExprs(nodeAffinity)
	if err != nil {
		return fmt.Errorf("parse -node-affinity: %w", err)
	}
	contAff, err := parseContainerAffinityExprs(affinity)
	if err != nil {
		return fmt.Errorf("parse -affinity: %w", err)
	}
	contAntiAff, err := parseContainerAffinityExprs(antiAffinity)
	if err != nil {
		return fmt.Errorf("parse -anti-affinity: %w", err)
	}
	if nodeAff != nil || contAff != nil || contAntiAff != nil {
		tmpl.Affinity = &domain.AffinitySpec{
			NodeAffinity:          nodeAff,
			ContainerAffinity:     contAff,
			ContainerAntiAffinity: contAntiAff,
		}
	}
	tmpl.Tolerations, err = parseTolerationExprs(tolerations)
	if err != nil {
		return fmt.Errorf("parse -toleration: %w", err)
	}

	// 拨号前复用领域层创建校验拦截非法名称、max_surge=max_unavailable=0、历史上限与模板错误。
	if _, _, _, err := domain.ValidateDeploymentCreate(*name, replicas32, strategy, revLimit32, tmpl); err != nil {
		return err
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		resolvedKey := strings.TrimSpace(*idempotencyKey)
		if resolvedKey == "" {
			var genErr error
			resolvedKey, genErr = newUUIDv4()
			if genErr != nil {
				return genErr
			}
		}
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		var resp *apiv1.DeploymentResp
		if err := pool.CallControlPlane(rpcCtx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = client.CreateDeployment(callCtx, &apiv1.CreateDeploymentReq{
				IdempotencyKey:       resolvedKey,
				Name:                 *name,
				Replicas:             replicas32,
				Strategy:             strategy,
				RevisionHistoryLimit: revLimit32,
				Template:             tmpl,
			}, opts...)
			return e
		}); err != nil {
			return err
		}
		if format == "table" {
			return renderDeploymentsTable(stdout, []domain.DeploymentRecord{resp.Deployment})
		}
		return printJSON(stdout, resp.Deployment)
	})
}

func cmdDeployGet(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("deploy get", flag.ContinueOnError)
	fs.SetOutput(stderr)
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, err := parseSubcommandWithID(fs, args, "usage: railctl deploy get <id|name> [-output json|table]")
	if err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := callGetDeployment(rpcCtx, pool, target)
		if err != nil {
			return err
		}
		if format == "table" {
			return renderDeploymentsTable(stdout, []domain.DeploymentRecord{resp.Deployment})
		}
		return printJSON(stdout, resp.Deployment)
	})
}

func cmdDeployList(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("deploy list", flag.ContinueOnError)
	fs.SetOutput(stderr)
	output := fs.String("output", "json", "输出格式: json 或 table")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("usage: railctl deploy list [-output json|table]")
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		var resp *apiv1.ListDeploymentsResp
		if err := pool.CallControlPlane(rpcCtx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = client.ListDeployments(callCtx, &apiv1.ListDeploymentsReq{}, opts...)
			return e
		}); err != nil {
			return err
		}
		items := resp.Deployments
		if items == nil {
			items = []domain.DeploymentRecord{}
		}
		if format == "table" {
			return renderDeploymentsTable(stdout, items)
		}
		return printJSON(stdout, items)
	})
}

func cmdDeployHistory(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("deploy history", flag.ContinueOnError)
	fs.SetOutput(stderr)
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, err := parseSubcommandWithID(fs, args, "usage: railctl deploy history <id|name> [-output json|table]")
	if err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := callGetDeployment(rpcCtx, pool, target)
		if err != nil {
			return err
		}
		revs := append([]domain.DeploymentRevision(nil), resp.Deployment.Revisions...)
		if revs == nil {
			revs = []domain.DeploymentRevision{}
		}
		sort.Slice(revs, func(i, j int) bool {
			return revs[i].Revision < revs[j].Revision
		})
		if format == "table" {
			return renderDeploymentHistoryTable(stdout, revs)
		}
		return printJSON(stdout, revs)
	})
}

// cmdDeployUpdate 先拉取远端 Deployment 并读取 Version，再仅把 fs.Visit 命中的旗标合入克隆模板，
// 最终携带 ExpectedVersion=dep.Version 执行 CAS 更新，防止并发覆盖或网络重试重复递增 Revision。
func cmdDeployUpdate(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	const usage = "usage: railctl deploy update <id|name> [template/strategy flags] [-change-reason text] [-output json|table]"
	fs := flag.NewFlagSet("deploy update", flag.ContinueOnError)
	fs.SetOutput(stderr)

	// 显式注册 -replicas 并在访问时立即拒绝并引导使用 deploy scale，避免报错信息含糊。
	_ = fs.Int("replicas", 0, "不支持在 update 中修改，请使用 railctl deploy scale <id|name> -replicas <N>")
	strategyRaw := fs.String("strategy", "", "发布策略: RollingUpdate 或 Recreate")
	maxSurge := fs.Int("max-surge", 0, "滚动升级最大激增副本数")
	maxUnavailable := fs.Int("max-unavailable", 0, "滚动升级最大不可用副本数")
	revLimit := fs.Int("revision-history-limit", 0, "历史修订保留上限（范围 [2, 50]）")
	changeReason := fs.String("change-reason", "", "本次变更说明（写入 Revision 快照）")
	clearAffinity := fs.Bool("clear-affinity", false, "清空现有全部亲和/反亲和规则")
	clearTolerations := fs.Bool("clear-tolerations", false, "清空现有全部污点容忍规则")
	output := fs.String("output", "json", "输出格式: json 或 table")

	var (
		specFlags    containerSpecFlags
		labels       multiStringFlag
		nodeAffinity multiStringFlag
		affinity     multiStringFlag
		antiAffinity multiStringFlag
		tolerations  multiStringFlag
	)
	specFlags.register(fs, "", 0)
	fs.Var(&labels, "label", "合并更新容器标签，格式 k=v（可重复或逗号分隔）")
	fs.Var(&nodeAffinity, "node-affinity", "替换节点亲和规则（可重复）")
	fs.Var(&affinity, "affinity", "替换容器间亲和规则（可重复）")
	fs.Var(&antiAffinity, "anti-affinity", "替换容器间反亲和规则（可重复）")
	fs.Var(&tolerations, "toleration", "替换污点容忍列表（可重复）")

	target, err := parseSubcommandWithID(fs, args, usage)
	if err != nil {
		return err
	}
	visited := collectVisitedFlags(fs)
	if visited["replicas"] {
		return errors.New("-replicas is not supported on 'deploy update'; use 'railctl deploy scale <id|name> -replicas <N>'")
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}

	patch, err := specFlags.parsePatch(visited)
	if err != nil {
		return err
	}
	var parsedLabels map[string]string
	if visited["label"] {
		parsedLabels, err = parseKVList(labels)
		if err != nil {
			return fmt.Errorf("parse -label: %w", err)
		}
	}
	var parsedNodeAff *domain.NodeAffinitySpec
	if visited["node-affinity"] {
		parsedNodeAff, err = parseNodeAffinityExprs(nodeAffinity)
		if err != nil {
			return fmt.Errorf("parse -node-affinity: %w", err)
		}
	}
	var parsedAff *domain.ContainerAffinityRule
	if visited["affinity"] {
		parsedAff, err = parseContainerAffinityExprs(affinity)
		if err != nil {
			return fmt.Errorf("parse -affinity: %w", err)
		}
	}
	var parsedAntiAff *domain.ContainerAffinityRule
	if visited["anti-affinity"] {
		parsedAntiAff, err = parseContainerAffinityExprs(antiAffinity)
		if err != nil {
			return fmt.Errorf("parse -anti-affinity: %w", err)
		}
	}
	var parsedTols []domain.Toleration
	if visited["toleration"] {
		parsedTols, err = parseTolerationExprs(tolerations)
		if err != nil {
			return fmt.Errorf("parse -toleration: %w", err)
		}
	}
	var (
		parsedStrategyType domain.DeploymentStrategyType
		parsedMaxSurge     int32
		parsedMaxUnavail   int32
		parsedRevLimit     int32
	)
	if visited["strategy"] {
		parsedStrategyType, err = parseDeploymentStrategyType(*strategyRaw)
		if err != nil {
			return err
		}
	}
	if visited["max-surge"] {
		parsedMaxSurge, err = validateNonNegInt32Flag("max-surge", *maxSurge)
		if err != nil {
			return err
		}
	}
	if visited["max-unavailable"] {
		parsedMaxUnavail, err = validateNonNegInt32Flag("max-unavailable", *maxUnavailable)
		if err != nil {
			return err
		}
	}
	if visited["revision-history-limit"] {
		parsedRevLimit, err = validateNonNegInt32Flag("revision-history-limit", *revLimit)
		if err != nil {
			return err
		}
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		getResp, err := callGetDeployment(rpcCtx, pool, target)
		if err != nil {
			return err
		}
		dep := domain.CloneDeploymentRecord(getResp.Deployment)
		tmpl := dep.Template
		if err := patch.apply(&tmpl); err != nil {
			return err
		}
		if visited["label"] {
			if tmpl.Labels == nil && len(parsedLabels) > 0 {
				tmpl.Labels = make(map[string]string, len(parsedLabels))
			}
			for k, val := range parsedLabels {
				tmpl.Labels[k] = val
			}
		}
		if visited["clear-affinity"] && *clearAffinity {
			tmpl.Affinity = nil
		}
		if visited["node-affinity"] || visited["affinity"] || visited["anti-affinity"] {
			if tmpl.Affinity == nil {
				tmpl.Affinity = &domain.AffinitySpec{}
			}
			if visited["node-affinity"] {
				tmpl.Affinity.NodeAffinity = parsedNodeAff
			}
			if visited["affinity"] {
				tmpl.Affinity.ContainerAffinity = parsedAff
			}
			if visited["anti-affinity"] {
				tmpl.Affinity.ContainerAntiAffinity = parsedAntiAff
			}
		}
		if visited["clear-tolerations"] && *clearTolerations {
			tmpl.Tolerations = nil
		}
		if visited["toleration"] {
			tmpl.Tolerations = parsedTols
		}

		// 仅当显式传入任一策略旗标时才下发 Strategy 指针，否则传 nil 保留服务端现有策略。
		var strategyPtr *domain.DeploymentStrategy
		effectiveStrategy := dep.Strategy
		if visited["strategy"] || visited["max-surge"] || visited["max-unavailable"] {
			next := dep.Strategy
			if visited["strategy"] {
				next.Type = parsedStrategyType
				if next.Type == domain.StrategyRecreate {
					next.RollingUpdate = nil
				}
			}
			if visited["max-surge"] || visited["max-unavailable"] {
				if next.Type == domain.StrategyRecreate {
					return errors.New("-max-surge and -max-unavailable are only valid for RollingUpdate strategy")
				}
				if next.RollingUpdate == nil {
					next.RollingUpdate = &domain.RollingUpdateStrategy{}
				}
				if visited["max-surge"] {
					v := parsedMaxSurge
					next.RollingUpdate.MaxSurge = &v
				}
				if visited["max-unavailable"] {
					v := parsedMaxUnavail
					next.RollingUpdate.MaxUnavailable = &v
				}
			}
			effectiveStrategy = next
			strategyPtr = &next
		}

		effectiveLimit := dep.RevisionHistoryLimit
		if visited["revision-history-limit"] {
			effectiveLimit = parsedRevLimit
		}
		if _, _, _, err := domain.ValidateDeploymentUpdate(dep.Name, effectiveStrategy, effectiveLimit, tmpl); err != nil {
			return err
		}

		// 仅当 ExpectedVersion > 0（启用 CAS 锁）时允许 LeaderPool 在 Unavailable 下安全重试。
		retryOnUnavail := dep.Version > 0
		var updateResp *apiv1.DeploymentResp
		if err := pool.CallControlPlane(rpcCtx, retryOnUnavail, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			updateResp, e = client.UpdateDeployment(callCtx, &apiv1.UpdateDeploymentReq{
				ID:                   dep.ID,
				Template:             tmpl,
				Strategy:             strategyPtr,
				RevisionHistoryLimit: parsedRevLimit,
				ChangeReason:         *changeReason,
				ExpectedVersion:      dep.Version,
			}, opts...)
			return e
		}); err != nil {
			return err
		}
		if format == "table" {
			return renderDeploymentsTable(stdout, []domain.DeploymentRecord{updateResp.Deployment})
		}
		return printJSON(stdout, updateResp.Deployment)
	})
}

func cmdDeployScale(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("deploy scale", flag.ContinueOnError)
	fs.SetOutput(stderr)
	replicas := fs.Int("replicas", -1, "目标期望副本数（必填，>=0）")
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, err := parseSubcommandWithID(fs, args, "usage: railctl deploy scale <id|name> -replicas <N> [-output json|table]")
	if err != nil {
		return err
	}
	visited := collectVisitedFlags(fs)
	if !visited["replicas"] {
		return errors.New("-replicas is required for 'deploy scale'")
	}
	replicas32, err := validateNonNegInt32Flag("replicas", *replicas)
	if err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		var resp *apiv1.DeploymentResp
		if err := pool.CallControlPlane(rpcCtx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = client.ScaleDeployment(callCtx, &apiv1.ScaleDeploymentReq{
				ID:       target,
				Replicas: replicas32,
			}, opts...)
			return e
		}); err != nil {
			return err
		}
		if format == "table" {
			return renderDeploymentsTable(stdout, []domain.DeploymentRecord{resp.Deployment})
		}
		return printJSON(stdout, resp.Deployment)
	})
}

func cmdDeployPause(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("deploy pause", flag.ContinueOnError)
	fs.SetOutput(stderr)
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, err := parseSubcommandWithID(fs, args, "usage: railctl deploy pause <id|name> [-output json|table]")
	if err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		var resp *apiv1.DeploymentResp
		if err := pool.CallControlPlane(rpcCtx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = client.PauseDeployment(callCtx, &apiv1.PauseDeploymentReq{ID: target}, opts...)
			return e
		}); err != nil {
			return err
		}
		if format == "table" {
			return renderDeploymentsTable(stdout, []domain.DeploymentRecord{resp.Deployment})
		}
		return printJSON(stdout, resp.Deployment)
	})
}

func cmdDeployResume(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("deploy resume", flag.ContinueOnError)
	fs.SetOutput(stderr)
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, err := parseSubcommandWithID(fs, args, "usage: railctl deploy resume <id|name> [-output json|table]")
	if err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		var resp *apiv1.DeploymentResp
		if err := pool.CallControlPlane(rpcCtx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = client.ResumeDeployment(callCtx, &apiv1.ResumeDeploymentReq{ID: target}, opts...)
			return e
		}); err != nil {
			return err
		}
		if format == "table" {
			return renderDeploymentsTable(stdout, []domain.DeploymentRecord{resp.Deployment})
		}
		return printJSON(stdout, resp.Deployment)
	})
}

// cmdDeployRollback 先查询目标 Deployment 获取最新 Version，再携带 ExpectedVersion 执行 CAS 回滚，
// 避免网络抖动重放导致连续回滚多个修订。
func cmdDeployRollback(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("deploy rollback", flag.ContinueOnError)
	fs.SetOutput(stderr)
	revision := fs.Uint64("revision", 0, "目标历史修订号（0 表示回退至上一修订）")
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, err := parseSubcommandWithID(fs, args, "usage: railctl deploy rollback <id|name> [-revision N] [-output json|table]")
	if err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		getResp, err := callGetDeployment(rpcCtx, pool, target)
		if err != nil {
			return err
		}
		dep := getResp.Deployment
		retryOnUnavail := dep.Version > 0
		var resp *apiv1.DeploymentResp
		if err := pool.CallControlPlane(rpcCtx, retryOnUnavail, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = client.RollbackDeployment(callCtx, &apiv1.RollbackDeploymentReq{
				ID:              dep.ID,
				Revision:        *revision,
				ExpectedVersion: dep.Version,
			}, opts...)
			return e
		}); err != nil {
			return err
		}
		if format == "table" {
			return renderDeploymentsTable(stdout, []domain.DeploymentRecord{resp.Deployment})
		}
		return printJSON(stdout, resp.Deployment)
	})
}

func cmdDeployDelete(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("deploy delete", flag.ContinueOnError)
	fs.SetOutput(stderr)
	output := fs.String("output", "json", "输出格式: json 或 table")
	target, err := parseSubcommandWithID(fs, args, "usage: railctl deploy delete <id|name> [-output json|table]")
	if err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		var resp *apiv1.DeploymentResp
		if err := pool.CallControlPlane(rpcCtx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = client.DeleteDeployment(callCtx, &apiv1.DeleteDeploymentReq{ID: target}, opts...)
			return e
		}); err != nil {
			return err
		}
		if format == "table" {
			return renderDeploymentsTable(stdout, []domain.DeploymentRecord{resp.Deployment})
		}
		return printJSON(stdout, resp.Deployment)
	})
}

func callGetDeployment(ctx context.Context, pool *apiv1.LeaderPool, target string) (*apiv1.DeploymentResp, error) {
	var resp *apiv1.DeploymentResp
	err := pool.CallControlPlane(ctx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
		var e error
		resp, e = client.GetDeployment(callCtx, &apiv1.GetDeploymentReq{ID: target}, opts...)
		return e
	})
	return resp, err
}

func renderNodeTaintsTable(w io.Writer, n domain.NodeRecord) error {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "NODE_ID\tCONNECTIVITY\tDRAINING\tTAINTS")
	fmt.Fprintf(tw, "%s\t%s\t%t\t%s\n", n.ID, n.Connectivity, n.Draining, formatTaints(n.Taints))
	return tw.Flush()
}

func formatTaints(taints []domain.Taint) string {
	if len(taints) == 0 {
		return "-"
	}
	parts := make([]string, 0, len(taints))
	for _, t := range taints {
		if t.Value == "" {
			parts = append(parts, fmt.Sprintf("%s:%s", t.Key, t.Effect))
		} else {
			parts = append(parts, fmt.Sprintf("%s=%s:%s", t.Key, t.Value, t.Effect))
		}
	}
	return strings.Join(parts, ",")
}

func renderDeploymentsTable(w io.Writer, items []domain.DeploymentRecord) error {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tNAME\tDESIRED\tREPLICAS\tUPDATED\tREADY\tAVAILABLE\tUNAVAILABLE\tREV\tSTRATEGY\tSTATE\tIMAGE")
	for _, d := range items {
		state := "Active"
		switch {
		case d.Deleting:
			state = "Deleting"
		case d.Paused:
			state = "Paused"
		}
		image := d.Template.Image
		if image == "" {
			image = "-"
		}
		fmt.Fprintf(tw, "%s\t%s\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%s\t%s\t%s\n",
			d.ID,
			d.Name,
			d.Replicas,
			d.Status.Replicas,
			d.Status.UpdatedReplicas,
			d.Status.ReadyReplicas,
			d.Status.AvailableReplicas,
			d.Status.UnavailableReplicas,
			d.CurrentRevision,
			formatDeploymentStrategy(d.Strategy),
			state,
			image,
		)
	}
	return tw.Flush()
}

func formatDeploymentStrategy(s domain.DeploymentStrategy) string {
	norm := s.Normalized()
	if norm.Type == domain.StrategyRecreate {
		return string(domain.StrategyRecreate)
	}
	if norm.RollingUpdate != nil && norm.RollingUpdate.MaxUnavailable != nil && norm.RollingUpdate.MaxSurge != nil {
		return fmt.Sprintf("%s(%d/%d)", norm.Type, *norm.RollingUpdate.MaxUnavailable, *norm.RollingUpdate.MaxSurge)
	}
	return string(norm.Type)
}

func renderDeploymentHistoryTable(w io.Writer, revs []domain.DeploymentRevision) error {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "REVISION\tSPEC_HASH\tIMAGE\tCHANGE_REASON\tCREATED_AT")
	for _, rev := range revs {
		hash := rev.SpecHash
		if len(hash) > 12 {
			hash = hash[:12]
		}
		if hash == "" {
			hash = "-"
		}
		image := rev.Template.Image
		if image == "" {
			image = "-"
		}
		reason := rev.ChangeReason
		if reason == "" {
			reason = "-"
		}
		createdAt := "-"
		if !rev.CreatedAt.IsZero() {
			createdAt = rev.CreatedAt.Format(time.RFC3339)
		}
		fmt.Fprintf(tw, "%d\t%s\t%s\t%s\t%s\n", rev.Revision, hash, image, reason, createdAt)
	}
	return tw.Flush()
}
