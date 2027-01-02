package oci

import (
	"errors"
	"fmt"
	"strings"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

// LaunchSpec 表示与具体容器运行时解耦的启动参数输入/输出契约，
// 避免 internal/oci 反向依赖 internal/runtime 产生循环导入。
type LaunchSpec struct {
	Command []string
	Args    []string
	Env     map[string]string
	WorkDir string
	User    string
}

// ResolveLaunchSpec 按 OCI/Docker 语义合并镜像默认配置与容器覆盖规格，并对最终可执行入口和数值用户做强校验。
// 所有切片与 map 均执行深拷贝，防止返回结果与调用方输入或缓存的 ImageConfig 共享底层内存。
func ResolveLaunchSpec(in LaunchSpec, cfg ImageConfig) (LaunchSpec, error) {
	var out LaunchSpec

	if len(in.Command) > 0 {
		// 显式指定 Command 时按 OCI/K8s 惯例覆盖 Entrypoint 并忽略镜像 Cmd，避免拼接出非预期参数。
		out.Command = cloneStrings(in.Command)
		out.Args = cloneStrings(in.Args)
	} else if len(cfg.Entrypoint) > 0 {
		out.Command = cloneStrings(cfg.Entrypoint)
		if len(in.Args) > 0 {
			out.Args = cloneStrings(in.Args)
		} else {
			out.Args = cloneStrings(cfg.Cmd)
		}
	} else {
		seq := cfg.Cmd
		if len(in.Args) > 0 {
			seq = in.Args
		}
		if len(seq) > 0 {
			out.Command = []string{seq[0]}
			out.Args = cloneStrings(seq[1:])
		}
	}

	if len(out.Command) == 0 || strings.TrimSpace(out.Command[0]) == "" {
		return LaunchSpec{}, domain.MarkPermanent(errors.New("container command is empty after merging image entrypoint and cmd"))
	}

	out.Env = mergeEnv(cfg.Env, in.Env)

	if workDir := strings.TrimSpace(in.WorkDir); workDir != "" {
		out.WorkDir = workDir
	} else {
		out.WorkDir = strings.TrimSpace(cfg.WorkingDir)
	}

	effectiveUser := strings.TrimSpace(in.User)
	if effectiveUser == "" {
		effectiveUser = strings.TrimSpace(cfg.User)
	}
	if effectiveUser != "" {
		// 当前运行时不依赖 /etc/passwd 解析用户名，非数值或越界用户标记为永久错误避免无意义重试。
		if _, _, _, err := domain.ParseNumericUser(effectiveUser); err != nil {
			return LaunchSpec{}, domain.MarkPermanent(fmt.Errorf("invalid container user %q: %w", effectiveUser, err))
		}
		out.User = effectiveUser
	}

	return out, nil
}

// mergeEnv 先解析镜像 Env（KEY=VAL），再用容器显式 Env 覆盖同名键（允许以空值显式覆盖）。
func mergeEnv(imgEnv []string, override map[string]string) map[string]string {
	total := len(imgEnv) + len(override)
	if total == 0 {
		return nil
	}
	merged := make(map[string]string, total)
	for _, entry := range imgEnv {
		key, val, ok := strings.Cut(entry, "=")
		if !ok || key == "" {
			continue
		}
		merged[key] = val
	}
	for k, v := range override {
		if k == "" {
			continue
		}
		merged[k] = v
	}
	if len(merged) == 0 {
		return nil
	}
	return merged
}

func cloneStrings(src []string) []string {
	if len(src) == 0 {
		return nil
	}
	dst := make([]string, len(src))
	copy(dst, src)
	return dst
}
