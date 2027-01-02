package main

import (
	"errors"
	"flag"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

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
