package domain

import (
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
	"time"
)

func TestValidateContainerSpec(t *testing.T) {
	validSpec := func() ContainerSpec {
		return ContainerSpec{
			Image:   "alpine:3.19",
			Command: []string{"/bin/sh"},
			Args:    []string{"-c", "sleep 10"},
			Resources: ResourceSpec{
				CPUMillis: 500,
				MemoryMB:  256,
				DiskMB:    1024,
			},
			Ports: []PortMapping{
				{ContainerPort: 8080, HostPort: 0, Protocol: "tcp"},
				{ContainerPort: 9090, HostPort: 19090, Protocol: ""},
			},
			RestartPolicy: RestartOnFailure,
			MaxRestarts:   3,
		}
	}

	if err := ValidateContainerSpec(validSpec()); err != nil {
		t.Fatalf("expected valid spec to pass, got error: %v", err)
	}

	// DiskMB == 0 允许（无需额外磁盘限额或仅内存工作负载）
	zeroDisk := validSpec()
	zeroDisk.Resources.DiskMB = 0
	if err := ValidateContainerSpec(zeroDisk); err != nil {
		t.Fatalf("expected DiskMB=0 to pass, got error: %v", err)
	}

	cases := []struct {
		name   string
		mutate func(*ContainerSpec)
	}{
		{
			name:   "empty image",
			mutate: func(s *ContainerSpec) { s.Image = "" },
		},
		{
			name:   "whitespace image",
			mutate: func(s *ContainerSpec) { s.Image = "   " },
		},
		{
			name:   "zero cpu",
			mutate: func(s *ContainerSpec) { s.Resources.CPUMillis = 0 },
		},
		{
			name:   "negative cpu",
			mutate: func(s *ContainerSpec) { s.Resources.CPUMillis = -100 },
		},
		{
			name:   "zero memory",
			mutate: func(s *ContainerSpec) { s.Resources.MemoryMB = 0 },
		},
		{
			name:   "negative memory",
			mutate: func(s *ContainerSpec) { s.Resources.MemoryMB = -64 },
		},
		{
			name:   "negative disk",
			mutate: func(s *ContainerSpec) { s.Resources.DiskMB = -1 },
		},
		{
			name: "container port <= 0",
			mutate: func(s *ContainerSpec) {
				s.Ports = []PortMapping{{ContainerPort: 0, HostPort: 8080}}
			},
		},
		{
			name: "container port > 65535",
			mutate: func(s *ContainerSpec) {
				s.Ports = []PortMapping{{ContainerPort: 65536, HostPort: 0}}
			},
		},
		{
			name: "host port < 0",
			mutate: func(s *ContainerSpec) {
				s.Ports = []PortMapping{{ContainerPort: 80, HostPort: -1}}
			},
		},
		{
			name: "host port > 65535",
			mutate: func(s *ContainerSpec) {
				s.Ports = []PortMapping{{ContainerPort: 80, HostPort: 70000}}
			},
		},
		{
			name: "invalid restart policy",
			mutate: func(s *ContainerSpec) {
				s.RestartPolicy = RestartPolicy("InvalidPolicy")
			},
		},
		{
			name: "empty restart policy",
			mutate: func(s *ContainerSpec) {
				s.RestartPolicy = ""
			},
		},
		{
			name: "invalid protocol",
			mutate: func(s *ContainerSpec) {
				s.Ports = []PortMapping{{ContainerPort: 80, HostPort: 8080, Protocol: "sctp"}}
			},
		},
		{
			name: "duplicate static host port",
			mutate: func(s *ContainerSpec) {
				s.Ports = []PortMapping{
					{ContainerPort: 80, HostPort: 8080, Protocol: "tcp"},
					{ContainerPort: 81, HostPort: 8080, Protocol: "tcp"},
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := validSpec()
			tc.mutate(&s)
			if err := ValidateContainerSpec(s); err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
		})
	}
}

func TestStateTransitions(t *testing.T) {
	validChain := []ActualState{
		ActualPending,
		ActualScheduled,
		ActualStarting,
		ActualRunning,
		ActualStopping,
		ActualStopped,
	}
	for i := 0; i < len(validChain)-1; i++ {
		from, to := validChain[i], validChain[i+1]
		if !CanTransitionActual(from, to) {
			t.Fatalf("expected transition %s -> %s to be valid", from, to)
		}
	}

	// 不可恢复校验或调度失败允许从 Pending 直接转入 Failed
	if !CanTransitionActual(ActualPending, ActualFailed) {
		t.Fatal("expected Pending -> Failed to be valid")
	}

	// 禁止从 Stopped 直接跳变为 Running，必须经过 Pending/Scheduled/Starting
	if CanTransitionActual(ActualStopped, ActualRunning) {
		t.Fatal("expected Stopped -> Running direct transition to be invalid")
	}
	if CanTransitionActual(ActualPending, ActualRunning) {
		t.Fatal("expected Pending -> Running direct transition to be invalid")
	}
	if CanTransitionActual(ActualFailed, ActualRunning) {
		t.Fatal("expected Failed -> Running direct transition to be invalid")
	}
	if CanTransitionActual(ActualState("Unknown"), ActualRunning) {
		t.Fatal("expected unknown state transition to be invalid")
	}
	if !CanTransitionActual(ActualRunning, ActualRunning) {
		t.Fatal("expected idempotent Running -> Running transition to be valid")
	}
}

func TestRestartPolicyAndBackoff(t *testing.T) {
	// RestartNever 无论退出码为何均不重启
	if ShouldRestart(RestartNever, 1, 0, 3) {
		t.Fatal("RestartNever should not restart on failure")
	}
	if ShouldRestart(RestartNever, 0, 0, 3) {
		t.Fatal("RestartNever should not restart on zero exit")
	}

	// RestartOnFailure 仅在非零退出且未达 MaxRestarts 时重启
	if ShouldRestart(RestartOnFailure, 0, 0, 3) {
		t.Fatal("RestartOnFailure should not restart when exitCode == 0")
	}
	if !ShouldRestart(RestartOnFailure, 1, 0, 3) {
		t.Fatal("RestartOnFailure should restart when exitCode == 1 and restartCount < maxRestarts")
	}
	if !ShouldRestart(RestartOnFailure, 137, 2, 3) {
		t.Fatal("RestartOnFailure should restart when restartCount == 2 < 3")
	}
	if ShouldRestart(RestartOnFailure, 1, 3, 3) {
		t.Fatal("RestartOnFailure should not restart when restartCount >= maxRestarts")
	}

	// RestartAlways 在 exitCode == 0 时也重启；maxRestarts <= 0 表示不封顶
	if !ShouldRestart(RestartAlways, 0, 0, 3) {
		t.Fatal("RestartAlways should restart on exitCode == 0 when within maxRestarts")
	}
	if ShouldRestart(RestartAlways, 0, 3, 3) {
		t.Fatal("RestartAlways should stop when maxRestarts > 0 and restartCount >= maxRestarts")
	}
	if !ShouldRestart(RestartAlways, 0, 100, 0) {
		t.Fatal("RestartAlways with maxRestarts <= 0 should allow unlimited restarts")
	}
	if !ShouldRestart(RestartAlways, 1, 100, -1) {
		t.Fatal("RestartAlways with negative maxRestarts should allow unlimited restarts")
	}

	// 退避指数翻倍并被 max 封顶，且大 attempt 不会溢出
	base := 500 * time.Millisecond
	maxWait := 10 * time.Second
	if got := CalcRestartBackoff(0, base, maxWait); got != 500*time.Millisecond {
		t.Fatalf("attempt 0: want 500ms, got %v", got)
	}
	if got := CalcRestartBackoff(1, base, maxWait); got != 1*time.Second {
		t.Fatalf("attempt 1: want 1s, got %v", got)
	}
	if got := CalcRestartBackoff(2, base, maxWait); got != 2*time.Second {
		t.Fatalf("attempt 2: want 2s, got %v", got)
	}
	if got := CalcRestartBackoff(4, base, maxWait); got != 8*time.Second {
		t.Fatalf("attempt 4: want 8s, got %v", got)
	}
	if got := CalcRestartBackoff(5, base, maxWait); got != maxWait {
		t.Fatalf("attempt 5: want %v (capped), got %v", maxWait, got)
	}
	if got := CalcRestartBackoff(1000, base, maxWait); got != maxWait {
		t.Fatalf("attempt 1000: want %v (overflow-safe cap), got %v", maxWait, got)
	}
	if got := CalcRestartBackoff(math.MaxInt, base, maxWait); got != maxWait {
		t.Fatalf("attempt MaxInt: want %v (overflow-safe cap), got %v", maxWait, got)
	}
}

func TestPlacementEpochFencing(t *testing.T) {
	if IsFenced("node-b", 2, "node-b", 2) {
		t.Fatal("matching node and epoch should not be fenced")
	}
	if !IsFenced("node-b", 2, "node-a", 2) {
		t.Fatal("mismatched node should be fenced")
	}
	if !IsFenced("node-b", 2, "node-b", 1) {
		t.Fatal("stale epoch should be fenced")
	}
	if !IsFenced("", 1, "node-a", 1) {
		t.Fatal("unassigned container should be fenced")
	}
}

func TestResourceSpecAndFits(t *testing.T) {
	capRes := ResourceSpec{CPUMillis: 4000, MemoryMB: 4096, DiskMB: 10240}
	alloc := ResourceSpec{CPUMillis: 3000, MemoryMB: 2048, DiskMB: 8192}

	if !ResourceFits(capRes, alloc, ResourceSpec{CPUMillis: 1000, MemoryMB: 2048, DiskMB: 2048}) {
		t.Fatal("exact remaining capacity should fit")
	}
	if ResourceFits(capRes, alloc, ResourceSpec{CPUMillis: 1001, MemoryMB: 512, DiskMB: 512}) {
		t.Fatal("CPU over-allocation should not fit")
	}
	if ResourceFits(capRes, alloc, ResourceSpec{CPUMillis: 500, MemoryMB: 2049, DiskMB: 512}) {
		t.Fatal("Memory over-allocation should not fit")
	}
	if ResourceFits(capRes, alloc, ResourceSpec{CPUMillis: 500, MemoryMB: 512, DiskMB: 2049}) {
		t.Fatal("Disk over-allocation should not fit")
	}

	// Sub 应保护下溢不为负
	sub := ResourceSpec{CPUMillis: 500, MemoryMB: 1024, DiskMB: 2048}.Sub(ResourceSpec{
		CPUMillis: 1000,
		MemoryMB:  512,
		DiskMB:    4096,
	})
	if sub.CPUMillis != 0 || sub.MemoryMB != 512 || sub.DiskMB != 0 {
		t.Fatalf("unexpected Sub result with underflow protection: %+v", sub)
	}

	// PortMapping 默认协议规范化
	pm := (PortMapping{ContainerPort: 80, HostPort: 8080}).Normalized()
	if pm.Protocol != "tcp" {
		t.Fatalf("expected default protocol tcp, got %q", pm.Protocol)
	}
	specNorm := (ContainerSpec{
		Image: "alpine",
		Ports: []PortMapping{{ContainerPort: 80, HostPort: 0, Protocol: " UDP "}},
	}).Normalized()
	if specNorm.Ports[0].Protocol != "udp" {
		t.Fatalf("expected normalized protocol udp, got %q", specNorm.Ports[0].Protocol)
	}
	if ResourceFits(capRes, alloc, ResourceSpec{CPUMillis: -1}) {
		t.Fatal("negative resource request should not fit")
	}
	if ResourceFits(ResourceSpec{CPUMillis: 100}, ResourceSpec{CPUMillis: 200}, ResourceSpec{CPUMillis: 1}) {
		t.Fatal("allocated exceeding capacity should not fit")
	}
}

func TestValidateAndNormalizeProbes(t *testing.T) {
	baseSpec := func() ContainerSpec {
		return ContainerSpec{
			Image: "alpine:3.19",
			Resources: ResourceSpec{
				CPUMillis: 500,
				MemoryMB:  256,
				DiskMB:    512,
			},
			RestartPolicy: RestartOnFailure,
			MaxRestarts:   3,
		}
	}

	// 合法 HTTP 探针允许空路径与零值周期/超时/阈值，Normalized 应补齐默认值且不污染原始切片/指针。
	httpSpec := baseSpec()
	httpSpec.ReadinessProbe = &ProbeSpec{
		Type: ProbeHTTP,
		Port: 8080,
	}
	if err := ValidateContainerSpec(httpSpec); err != nil {
		t.Fatalf("expected valid http probe to pass, got error: %v", err)
	}
	normHTTP := httpSpec.Normalized()
	if normHTTP.ReadinessProbe == nil {
		t.Fatal("expected normalized ReadinessProbe to be non-nil")
	}
	if normHTTP.ReadinessProbe == httpSpec.ReadinessProbe {
		t.Fatal("expected Normalized to clone ReadinessProbe pointer")
	}
	got := normHTTP.ReadinessProbe
	if got.Path != "/" || got.Period != 5*time.Second || got.Timeout != time.Second || got.FailureThreshold != 3 || got.SuccessThreshold != 1 {
		t.Fatalf("unexpected normalized http probe defaults: %+v", got)
	}
	if httpSpec.ReadinessProbe.Path != "" || httpSpec.ReadinessProbe.Period != 0 {
		t.Fatalf("expected original probe spec to remain unchanged, got %+v", httpSpec.ReadinessProbe)
	}

	// 合法 TCP 与 Exec 探针应通过校验，且 Normalized 应深拷贝 Command 切片。
	tcpExecSpec := baseSpec()
	tcpExecSpec.LivenessProbe = &ProbeSpec{
		Type:    ProbeTCP,
		Port:    8080,
		Timeout: 2 * time.Second,
	}
	origCmd := []string{"/bin/app", "-mode=exit"}
	tcpExecSpec.ReadinessProbe = &ProbeSpec{
		Type:             ProbeExec,
		Command:          origCmd,
		InitialDelay:     1 * time.Second,
		Period:           3 * time.Second,
		FailureThreshold: 2,
		SuccessThreshold: 2,
	}
	if err := ValidateContainerSpec(tcpExecSpec); err != nil {
		t.Fatalf("expected valid tcp/exec probes to pass, got error: %v", err)
	}
	normTCPExec := tcpExecSpec.Normalized()
	normTCPExec.ReadinessProbe.Command[0] = "/mutated"
	if origCmd[0] != "/bin/app" {
		t.Fatalf("expected Normalized to clone probe Command slice, original mutated to %q", origCmd[0])
	}

	invalidCases := []struct {
		name   string
		mutate func(*ContainerSpec)
	}{
		{
			name: "invalid probe type icmp",
			mutate: func(s *ContainerSpec) {
				s.LivenessProbe = &ProbeSpec{Type: ProbeType("icmp"), Port: 80}
			},
		},
		{
			name: "http port zero",
			mutate: func(s *ContainerSpec) {
				s.ReadinessProbe = &ProbeSpec{Type: ProbeHTTP, Port: 0}
			},
		},
		{
			name: "http port 65536",
			mutate: func(s *ContainerSpec) {
				s.LivenessProbe = &ProbeSpec{Type: ProbeHTTP, Port: 65536}
			},
		},
		{
			name: "tcp port out of range",
			mutate: func(s *ContainerSpec) {
				s.LivenessProbe = &ProbeSpec{Type: ProbeTCP, Port: -1}
			},
		},
		{
			name: "exec nil command",
			mutate: func(s *ContainerSpec) {
				s.LivenessProbe = &ProbeSpec{Type: ProbeExec, Command: nil}
			},
		},
		{
			name: "exec empty command element",
			mutate: func(s *ContainerSpec) {
				s.ReadinessProbe = &ProbeSpec{Type: ProbeExec, Command: []string{""}}
			},
		},
		{
			name: "exec whitespace command element",
			mutate: func(s *ContainerSpec) {
				s.ReadinessProbe = &ProbeSpec{Type: ProbeExec, Command: []string{"   "}}
			},
		},
		{
			name: "negative initial delay",
			mutate: func(s *ContainerSpec) {
				s.LivenessProbe = &ProbeSpec{Type: ProbeTCP, Port: 8080, InitialDelay: -time.Second}
			},
		},
		{
			name: "negative period",
			mutate: func(s *ContainerSpec) {
				s.LivenessProbe = &ProbeSpec{Type: ProbeTCP, Port: 8080, Period: -time.Second}
			},
		},
		{
			name: "negative timeout",
			mutate: func(s *ContainerSpec) {
				s.ReadinessProbe = &ProbeSpec{Type: ProbeTCP, Port: 8080, Timeout: -time.Millisecond}
			},
		},
		{
			name: "negative failure threshold",
			mutate: func(s *ContainerSpec) {
				s.LivenessProbe = &ProbeSpec{Type: ProbeTCP, Port: 8080, FailureThreshold: -1}
			},
		},
		{
			name: "negative success threshold",
			mutate: func(s *ContainerSpec) {
				s.ReadinessProbe = &ProbeSpec{Type: ProbeTCP, Port: 8080, SuccessThreshold: -1}
			},
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			s := baseSpec()
			tc.mutate(&s)
			if err := ValidateContainerSpec(s); err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
		})
	}
}

func TestValidateContainerSpecVolumes(t *testing.T) {
	baseSpec := func() ContainerSpec {
		return ContainerSpec{
			Image:   "alpine:3.19",
			Command: nil, // 允许空 Command（OCI 镜像 Entrypoint/Cmd 校验下移至运行时）
			Resources: ResourceSpec{
				CPUMillis: 500,
				MemoryMB:  256,
				DiskMB:    512,
			},
			RestartPolicy: RestartOnFailure,
			MaxRestarts:   3,
		}
	}

	// 空 Image 仍应被拒绝，空 Command 在有合法 Image 时允许通过。
	emptyImg := baseSpec()
	emptyImg.Image = ""
	if err := ValidateContainerSpec(emptyImg); err == nil {
		t.Fatal("expected empty image to be rejected")
	}
	if err := ValidateContainerSpec(baseSpec()); err != nil {
		t.Fatalf("expected empty Command with valid Image to pass, got error: %v", err)
	}

	// 合法命名卷、只读绑定挂载与 /tmp 子目录均应通过并完成规范化；
	// 空 Type 按 Spec §3.1.A 仅在 Name/Source 互斥时自动推断为 volume/bind。
	valid := baseSpec()
	valid.Volumes = []VolumeMount{
		{Type: VolumeType(" VOLUME "), Name: " data ", Target: "/var/lib/app/"},
		{Type: VolumeType("BIND"), Source: " /host//data/ ", Target: "/mnt/ro/", ReadOnly: true},
		{Type: VolumeTypeVolume, Name: "scratch-1.0_a", Target: "/tmp/data"},
		{Name: "inferred-vol", Target: "/var/lib/inferred"},
		{Source: "/host/inferred/", Target: "/mnt/inferred"},
	}
	if err := ValidateContainerSpec(valid); err != nil {
		t.Fatalf("expected valid volumes to pass, got error: %v", err)
	}
	norm := valid.Normalized()
	if norm.Volumes[0].Type != VolumeTypeVolume || norm.Volumes[0].Name != "data" || norm.Volumes[0].Target != "/var/lib/app" {
		t.Fatalf("unexpected normalized volume[0]: %+v", norm.Volumes[0])
	}
	if norm.Volumes[1].Type != VolumeTypeBind || norm.Volumes[1].Source != "/host/data" || norm.Volumes[1].Target != "/mnt/ro" || !norm.Volumes[1].ReadOnly {
		t.Fatalf("unexpected normalized volume[1]: %+v", norm.Volumes[1])
	}
	if norm.Volumes[3].Type != VolumeTypeVolume || norm.Volumes[3].Name != "inferred-vol" {
		t.Fatalf("expected inferred volume type, got %+v", norm.Volumes[3])
	}
	if norm.Volumes[4].Type != VolumeTypeBind || norm.Volumes[4].Source != "/host/inferred" {
		t.Fatalf("expected inferred bind type, got %+v", norm.Volumes[4])
	}
	// 原始切片不得被 Normalized 就地修改。
	if valid.Volumes[0].Target != "/var/lib/app/" {
		t.Fatalf("expected Normalized to clone Volumes slice, original mutated to %q", valid.Volumes[0].Target)
	}

	invalidCases := []struct {
		name string
		vols []VolumeMount
	}{
		{name: "unknown type", vols: []VolumeMount{{Type: VolumeType("tmpfs"), Target: "/mnt/a"}}},
		{name: "empty type empty name and source", vols: []VolumeMount{{Target: "/mnt/a"}}},
		{name: "empty type ambiguous both name and source", vols: []VolumeMount{{Name: "data", Source: "/host/data", Target: "/mnt/a"}}},
		{name: "volume empty name", vols: []VolumeMount{{Type: VolumeTypeVolume, Target: "/data"}}},
		{name: "volume dotdot name", vols: []VolumeMount{{Type: VolumeTypeVolume, Name: "../bad", Target: "/data"}}},
		{name: "volume slash name", vols: []VolumeMount{{Type: VolumeTypeVolume, Name: "/slash", Target: "/data"}}},
		{name: "volume with source", vols: []VolumeMount{{Type: VolumeTypeVolume, Name: "data", Source: "/host/data", Target: "/data"}}},
		{name: "bind with name", vols: []VolumeMount{{Type: VolumeTypeBind, Name: "data", Source: "/host/data", Target: "/data"}}},
		{name: "bind empty source", vols: []VolumeMount{{Type: VolumeTypeBind, Target: "/data"}}},
		{name: "bind relative source", vols: []VolumeMount{{Type: VolumeTypeBind, Source: "host/data", Target: "/data"}}},
		{name: "bind dotdot source", vols: []VolumeMount{{Type: VolumeTypeBind, Source: "/host/../etc", Target: "/data"}}},
		{name: "bind root source", vols: []VolumeMount{{Type: VolumeTypeBind, Source: "/", Target: "/data"}}},
		{name: "target relative", vols: []VolumeMount{{Type: VolumeTypeVolume, Name: "data", Target: "var/data"}}},
		{name: "target dotdot", vols: []VolumeMount{{Type: VolumeTypeVolume, Name: "data", Target: "/var/../data"}}},
		{name: "target root", vols: []VolumeMount{{Type: VolumeTypeVolume, Name: "data", Target: "/"}}},
		{name: "target proc", vols: []VolumeMount{{Type: VolumeTypeVolume, Name: "data", Target: "/proc"}}},
		{name: "target proc sys", vols: []VolumeMount{{Type: VolumeTypeVolume, Name: "data", Target: "/proc/sys"}}},
		{name: "target sys", vols: []VolumeMount{{Type: VolumeTypeVolume, Name: "data", Target: "/sys"}}},
		{name: "target sys fs", vols: []VolumeMount{{Type: VolumeTypeVolume, Name: "data", Target: "/sys/fs"}}},
		{name: "target dev", vols: []VolumeMount{{Type: VolumeTypeVolume, Name: "data", Target: "/dev"}}},
		{name: "target dev shm", vols: []VolumeMount{{Type: VolumeTypeVolume, Name: "data", Target: "/dev/shm"}}},
		{name: "target exact tmp", vols: []VolumeMount{{Type: VolumeTypeVolume, Name: "data", Target: "/tmp"}}},
		{
			name: "duplicate clean targets",
			vols: []VolumeMount{
				{Type: VolumeTypeVolume, Name: "v1", Target: "/data"},
				{Type: VolumeTypeVolume, Name: "v2", Target: "/data/"},
			},
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			s := baseSpec()
			s.Volumes = tc.vols
			if err := ValidateContainerSpec(s); err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
		})
	}
}

func TestSecuritySpecAndCapabilities(t *testing.T) {
	// ParseNumericUser 边界用例校验（单 UID 必须将 GID 设为 UID 而非 root 0）。
	userValid := []struct {
		input   string
		wantUID int
		wantGID int
		wantHas bool
	}{
		{"", 0, 0, false},
		{"   ", 0, 0, false},
		{"0", 0, 0, true},
		{"1000", 1000, 1000, true},
		{"1000:2000", 1000, 2000, true},
		{"65534:65534", 65534, 65534, true},
	}
	for _, tc := range userValid {
		uid, gid, has, err := ParseNumericUser(tc.input)
		if err != nil {
			t.Fatalf("ParseNumericUser(%q) unexpected error: %v", tc.input, err)
		}
		if uid != tc.wantUID || gid != tc.wantGID || has != tc.wantHas {
			t.Fatalf("ParseNumericUser(%q) = (%d, %d, %v), want (%d, %d, %v)",
				tc.input, uid, gid, has, tc.wantUID, tc.wantGID, tc.wantHas)
		}
	}
	for _, bad := range []string{"root", "-1:100", "70000", "65535", "1000:", ":1000", "1:2:3", "1000:abc"} {
		if _, _, _, err := ParseNumericUser(bad); err == nil {
			t.Fatalf("ParseNumericUser(%q) expected error, got nil", bad)
		}
	}

	// EffectiveSecurity 默认基线与 HasOverrides 语义校验。
	effDefault := EffectiveSecurity(nil)
	if effDefault.NoNewPrivs == nil || !*effDefault.NoNewPrivs || effDefault.SeccompProfile != SeccompDefault {
		t.Fatalf("unexpected default EffectiveSecurity: %+v", effDefault)
	}
	if effDefault.HasOverrides() {
		t.Fatal("default EffectiveSecurity should report HasOverrides()==false")
	}
	if !(SecuritySpec{User: "1000"}).HasOverrides() {
		t.Fatal("non-empty User should report HasOverrides()==true")
	}
	if !(SecuritySpec{SeccompProfile: SeccompUnconfined}).HasOverrides() {
		t.Fatal("unconfined seccomp should report HasOverrides()==true")
	}
	if !(SecuritySpec{ReadOnlyRootfs: true}).HasOverrides() {
		t.Fatal("ReadOnlyRootfs=true should report HasOverrides()==true")
	}
	if (SecuritySpec{ReadOnlyRootfs: false}).HasOverrides() {
		t.Fatal("ReadOnlyRootfs=false should report HasOverrides()==false")
	}
	roNorm := (SecuritySpec{ReadOnlyRootfs: true}).Normalized()
	if !roNorm.ReadOnlyRootfs {
		t.Fatal("Normalized() must preserve ReadOnlyRootfs=true")
	}
	roEff := EffectiveSecurity(&SecuritySpec{ReadOnlyRootfs: true})
	if !roEff.ReadOnlyRootfs || roEff.SeccompProfile != SeccompDefault || roEff.NoNewPrivs == nil || !*roEff.NoNewPrivs {
		t.Fatalf("EffectiveSecurity must preserve ReadOnlyRootfs=true with defaults, got %+v", roEff)
	}
	rawROTrue, err := json.Marshal(SecuritySpec{ReadOnlyRootfs: true})
	if err != nil {
		t.Fatalf("marshal ReadOnlyRootfs=true: %v", err)
	}
	if !strings.Contains(string(rawROTrue), `"read_only_rootfs":true`) {
		t.Fatalf("expected JSON to include read_only_rootfs:true, got %s", rawROTrue)
	}
	rawROFalse, err := json.Marshal(SecuritySpec{ReadOnlyRootfs: false})
	if err != nil {
		t.Fatalf("marshal ReadOnlyRootfs=false: %v", err)
	}
	if strings.Contains(string(rawROFalse), `"read_only_rootfs"`) {
		t.Fatalf("expected JSON to omit read_only_rootfs when false, got %s", rawROFalse)
	}

	// EffectiveCapabilities 校验：root 默认 10 项安全能力、non-root 默认 0、CapDrop ALL、CapAdd 回加与高危/未知拒绝。
	wantDefaultMask := uint64(1<<0 | 1<<1 | 1<<3 | 1<<4 | 1<<5 | 1<<6 | 1<<7 | 1<<8 | 1<<10 | 1<<18)
	gotNil, err := EffectiveCapabilities(nil)
	if err != nil || gotNil != wantDefaultMask {
		t.Fatalf("EffectiveCapabilities(nil) = (%#x, %v), want (%#x, nil)", gotNil, err, wantDefaultMask)
	}
	gotDropAll, err := EffectiveCapabilities(&SecuritySpec{CapDrop: []string{"ALL"}})
	if err != nil || gotDropAll != 0 {
		t.Fatalf("EffectiveCapabilities(drop ALL) = (%#x, %v), want (0, nil)", gotDropAll, err)
	}
	gotBindOnly, err := EffectiveCapabilities(&SecuritySpec{
		CapDrop: []string{"ALL"},
		CapAdd:  []string{"CAP_NET_BIND_SERVICE"},
	})
	if err != nil || gotBindOnly != (uint64(1)<<10) {
		t.Fatalf("EffectiveCapabilities(drop ALL + NET_BIND_SERVICE) = (%#x, %v), want (%#x, nil)",
			gotBindOnly, err, uint64(1)<<10)
	}
	gotNonRoot, err := EffectiveCapabilities(&SecuritySpec{User: "1000"})
	if err != nil || gotNonRoot != 0 {
		t.Fatalf("EffectiveCapabilities(user=1000) = (%#x, %v), want (0, nil)", gotNonRoot, err)
	}
	gotNonRootAdd, err := EffectiveCapabilities(&SecuritySpec{
		User:   "1000",
		CapAdd: []string{"CAP_NET_BIND_SERVICE"},
	})
	if err != nil || gotNonRootAdd != (uint64(1)<<10) {
		t.Fatalf("EffectiveCapabilities(user=1000 + NET_BIND_SERVICE) = (%#x, %v), want (%#x, nil)",
			gotNonRootAdd, err, uint64(1)<<10)
	}
	gotNonRootDropAdd, err := EffectiveCapabilities(&SecuritySpec{
		User:    "1000",
		CapDrop: []string{"CHOWN"},
		CapAdd:  []string{"CHOWN", "CAP_NET_BIND_SERVICE"},
	})
	if err != nil || gotNonRootDropAdd != (uint64(1)<<10) {
		t.Fatalf("EffectiveCapabilities(user=1000 drop CHOWN + add CHOWN,NET_BIND_SERVICE) = (%#x, %v), want (%#x, nil)",
			gotNonRootDropAdd, err, uint64(1)<<10)
	}
	gotNonRootDropAllAdd, err := EffectiveCapabilities(&SecuritySpec{
		User:    "1000",
		CapDrop: []string{"ALL"},
		CapAdd:  []string{"CAP_NET_BIND_SERVICE"},
	})
	if err != nil || gotNonRootDropAllAdd != (uint64(1)<<10) {
		t.Fatalf("EffectiveCapabilities(user=1000 drop ALL + add NET_BIND_SERVICE) = (%#x, %v), want (%#x, nil)",
			gotNonRootDropAllAdd, err, uint64(1)<<10)
	}

	// ValidateContainerSpec 拒绝非法 seccomp、default+no_new_privs=false、高危 CapAdd 与未知能力名。
	falseVal := false
	baseSpec := func() ContainerSpec {
		return ContainerSpec{
			Image:         "alpine:3.19",
			Resources:     ResourceSpec{CPUMillis: 500, MemoryMB: 256},
			RestartPolicy: RestartOnFailure,
		}
	}
	invalidSec := []struct {
		name string
		sec  *SecuritySpec
	}{
		{name: "unknown seccomp", sec: &SecuritySpec{SeccompProfile: "custom"}},
		{name: "default seccomp with no_new_privs false", sec: &SecuritySpec{SeccompProfile: SeccompDefault, NoNewPrivs: &falseVal}},
		{name: "implicit default seccomp with no_new_privs false", sec: &SecuritySpec{NoNewPrivs: &falseVal}},
		{name: "cap_add SYS_ADMIN", sec: &SecuritySpec{CapAdd: []string{"SYS_ADMIN"}}},
		{name: "cap_add SYS_MODULE", sec: &SecuritySpec{CapAdd: []string{"SYS_MODULE"}}},
		{name: "cap_add SYS_PTRACE", sec: &SecuritySpec{CapAdd: []string{"SYS_PTRACE"}}},
		{name: "cap_add SYS_RAWIO", sec: &SecuritySpec{CapAdd: []string{"SYS_RAWIO"}}},
		{name: "cap_add SYS_BOOT", sec: &SecuritySpec{CapAdd: []string{"SYS_BOOT"}}},
		{name: "cap_add NET_ADMIN", sec: &SecuritySpec{CapAdd: []string{"NET_ADMIN"}}},
		{name: "cap_add BPF", sec: &SecuritySpec{CapAdd: []string{"BPF"}}},
		{name: "cap_add PERFMON", sec: &SecuritySpec{CapAdd: []string{"PERFMON"}}},
		{name: "cap_add MKNOD", sec: &SecuritySpec{CapAdd: []string{"MKNOD"}}},
		{name: "cap_add unknown", sec: &SecuritySpec{CapAdd: []string{"CAP_DOES_NOT_EXIST"}}},
		{name: "cap_drop unknown", sec: &SecuritySpec{CapDrop: []string{"CAP_DOES_NOT_EXIST"}}},
		{name: "invalid user", sec: &SecuritySpec{User: "root"}},
	}
	for _, tc := range invalidSec {
		t.Run(tc.name, func(t *testing.T) {
			s := baseSpec()
			s.Security = tc.sec
			if err := ValidateContainerSpec(s); err == nil {
				t.Fatalf("expected validation error for %s, got nil", tc.name)
			}
		})
	}

	// unconfined 允许显式关闭 NoNewPrivs；Normalized 深拷贝指针与切片。
	unconf := baseSpec()
	nnp := false
	unconf.Security = &SecuritySpec{
		User:           " 1000:2000 ",
		NoNewPrivs:     &nnp,
		CapDrop:        []string{" all "},
		CapAdd:         []string{" cap_net_bind_service "},
		SeccompProfile: " UNCONFINED ",
	}
	if err := ValidateContainerSpec(unconf); err != nil {
		t.Fatalf("expected unconfined with no_new_privs=false to pass, got %v", err)
	}
	norm := unconf.Normalized()
	*norm.Security.NoNewPrivs = true
	norm.Security.CapAdd[0] = "MUTATED"
	if *unconf.Security.NoNewPrivs != false || unconf.Security.CapAdd[0] != " cap_net_bind_service " {
		t.Fatalf("expected Normalized to deep-copy SecuritySpec pointer/slices, original=%+v", unconf.Security)
	}
}

func TestErrPermanentAndBackwardCompatJSON(t *testing.T) {
	if MarkPermanent(nil) != nil {
		t.Fatal("MarkPermanent(nil) must return nil")
	}
	if IsPermanent(nil) {
		t.Fatal("IsPermanent(nil) must be false")
	}
	plain := errors.New("transient")
	if IsPermanent(plain) {
		t.Fatal("plain error must not be permanent")
	}
	wrapped := MarkPermanent(errors.New("x"))
	if !IsPermanent(wrapped) {
		t.Fatal("MarkPermanent error must satisfy IsPermanent")
	}
	if !errors.Is(wrapped, ErrPermanent) {
		t.Fatal("MarkPermanent error must match ErrPermanent via errors.Is")
	}

	// 旧版 ContainerSpec（Volumes == nil && Security == nil）序列化不得包含 volumes/security 键，
	// ContainerRecord（PinnedNodeID == ""）也不得包含 pinned_node_id 键，以保持 SpecHash 严格向后兼容。
	legacySpec := ContainerSpec{
		Image:         "alpine:3.19",
		Resources:     ResourceSpec{CPUMillis: 100, MemoryMB: 64},
		RestartPolicy: RestartOnFailure,
	}
	rawSpec, err := json.Marshal(legacySpec)
	if err != nil {
		t.Fatalf("marshal legacy spec: %v", err)
	}
	if strings.Contains(string(rawSpec), `"volumes"`) || strings.Contains(string(rawSpec), `"security"`) {
		t.Fatalf("legacy ContainerSpec JSON must omit volumes/security, got: %s", rawSpec)
	}
	legacyRec := ContainerRecord{
		ID:           "c-legacy",
		Spec:         legacySpec,
		DesiredState: DesiredRunning,
		ActualState:  ActualPending,
	}
	rawRec, err := json.Marshal(legacyRec)
	if err != nil {
		t.Fatalf("marshal legacy record: %v", err)
	}
	if strings.Contains(string(rawRec), `"pinned_node_id"`) {
		t.Fatalf("legacy ContainerRecord JSON must omit pinned_node_id, got: %s", rawRec)
	}
	// Phase 6 字段同样不得出现在旧版零值序列化输出中，保证既有 SpecHash 字节级稳定。
	for _, key := range []string{`"labels"`, `"affinity"`, `"tolerations"`} {
		if strings.Contains(string(rawSpec), key) {
			t.Fatalf("legacy ContainerSpec JSON must omit %s, got: %s", key, rawSpec)
		}
	}
	for _, key := range []string{`"deployment_id"`, `"deployment_revision"`, `"deployment_spec_hash"`, `"taint_evict_after"`} {
		if strings.Contains(string(rawRec), key) {
			t.Fatalf("legacy ContainerRecord JSON must omit %s, got: %s", key, rawRec)
		}
	}
}
