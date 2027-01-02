//go:build linux

package linux_e2e_test

import (
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/zixiliuyue/container-provisioner/internal/runtime/linux"
)

// TestPrivilegedGateFailsClosedWhenUnprivileged 验证严格模式 RAIL_REQUIRE_PRIVILEGED=1 下：
//   - 无特权宿主机上执行特权 E2E 测试必须以非零退出码 FAIL，输出包含 RAIL_REQUIRE_PRIVILEGED，且严禁出现 --- SKIP:；
//   - 已具备特权时严格门禁必须放行且不产生 SKIP（此处避免递归启动重型集群测试导致端口/网桥碰撞）。
func TestPrivilegedGateFailsClosedWhenUnprivileged(t *testing.T) {
	if linux.HasContainerPrivileges() {
		t.Setenv(linux.RequirePrivilegedEnv, "1")
		linux.RequireContainerPrivilegesOrSkip(t, "requires CAP_SYS_ADMIN and CAP_NET_ADMIN capabilities")
		return
	}

	targets := []string{
		"TestLinuxE2EFullStackProvisionAndFailover",
		"TestPrivilegedOCIOverlayVolumesSeccompClusterE2E",
		"TestPrivilegedProdClusterEndToEndChaos",
	}
	for _, target := range targets {
		t.Run(target, func(t *testing.T) {
			// 直接复用当前已编译测试二进制 os.Args[0]，保证脱离 go 工具链离线运行 linux_e2e.test 时同样生效。
			cmd := exec.Command(os.Args[0], "-test.v", "-test.run=^"+target+"$")
			env := make([]string, 0, len(os.Environ())+1)
			for _, kv := range os.Environ() {
				if strings.HasPrefix(kv, linux.RequirePrivilegedEnv+"=") {
					continue
				}
				env = append(env, kv)
			}
			cmd.Env = append(env, linux.RequirePrivilegedEnv+"=1")
			outBytes, err := cmd.CombinedOutput()
			out := string(outBytes)
			if err == nil {
				t.Fatalf("expected %s to fail closed with %s=1 on unprivileged host, got exit 0:\n%s",
					target, linux.RequirePrivilegedEnv, out)
			}
			if !strings.Contains(out, linux.RequirePrivilegedEnv) {
				t.Fatalf("expected output to mention %s, got:\n%s", linux.RequirePrivilegedEnv, out)
			}
			if !strings.Contains(out, "--- FAIL: "+target) {
				t.Fatalf("expected --- FAIL: %s in output, got:\n%s", target, out)
			}
			if strings.Contains(out, "--- SKIP:") {
				t.Fatalf("unexpected --- SKIP: under %s=1:\n%s", linux.RequirePrivilegedEnv, out)
			}
		})
	}
}
