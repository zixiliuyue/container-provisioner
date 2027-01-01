package agent

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/runtime"
)

const (
	probeKindLiveness      = "liveness"
	probeKindReadiness     = "readiness"
	maxProbeOutputBytes    = 1024
	maxProbeHTTPDrainBytes = 4096
)

// readinessState 追踪当前运行代次的就绪事件边沿状态，
// 区分“尚未完成首次判决(unknown)”与已上报的 Ready/NotReady，
// 确保启动后连续失败也能触发一次 ReadinessFailed，同时避免稳态下每周期重复刷事件。
type readinessState uint8

const (
	readinessUnknown readinessState = iota
	readinessReady
	readinessNotReady
)

// limitedBuffer 截断保存 Exec 探针输出片段，仅用于失败诊断信息，防止异常命令大输出占用内存。
type limitedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
	max int
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	remain := b.max - b.buf.Len()
	if remain > 0 {
		if len(p) <= remain {
			_, _ = b.buf.Write(p)
		} else {
			_, _ = b.buf.Write(p[:remain])
		}
	}
	// 始终返回 len(p) 避免因截断导致子进程 stdout/stderr 收到写错误而提前终止。
	return len(p), nil
}

func (b *limitedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// startProbesLocked 为处于 ActualRunning 的容器启动本运行代次的探针协程。
// 调用方必须已持有 a.mu；probeCtx 派生自 context.Background() 而非单次 Dispatch RPC 上下文，
// 防止 RPC 返回后探针被意外取消。
func (a *Agent) startProbesLocked(entry *managedContainer) {
	if entry == nil || (entry.Spec.LivenessProbe == nil && entry.Spec.ReadinessProbe == nil) {
		return
	}
	// 先失效并取消可能遗留的旧探针，确保新旧代次不会同时修改同一容器状态。
	if entry.probeCancel != nil {
		entry.probeCancel()
		entry.probeCancel = nil
	}

	probeCtx, cancel := context.WithCancel(context.Background())
	entry.probeCancel = cancel

	gen := entry.runGeneration
	epoch := entry.Epoch

	if entry.Spec.LivenessProbe != nil {
		spec := entry.Spec.LivenessProbe.Normalized()
		go a.runProbeLoop(probeCtx, entry, epoch, gen, probeKindLiveness, spec)
	}
	if entry.Spec.ReadinessProbe != nil {
		spec := entry.Spec.ReadinessProbe.Normalized()
		go a.runProbeLoop(probeCtx, entry, epoch, gen, probeKindReadiness, spec)
	}
}

// cancelProbeLocked 在持有 a.mu 时非阻塞取消探针协程，并可选地推进 runGeneration 使滞后结果失效。
// 这里故意不阻塞等待探针协程退出，避免慢/挂起驱动在持有 reconcileMu 期间引发停机或重启死锁。
func (a *Agent) cancelProbeLocked(entry *managedContainer, invalidateGen bool) {
	if entry == nil {
		return
	}
	if entry.probeCancel != nil {
		entry.probeCancel()
		entry.probeCancel = nil
	}
	if invalidateGen {
		entry.runGeneration++
		entry.livenessFailedGen = 0
		entry.livenessFailedMsg = ""
	}
}

func (a *Agent) cancelProbe(entry *managedContainer, invalidateGen bool) {
	a.mu.Lock()
	a.cancelProbeLocked(entry, invalidateGen)
	a.mu.Unlock()
}

// runProbeLoop 对单个探针类型严格串行执行探测：即使 Timeout > Period 也不会并发重叠发包。
// 探针协程严禁获取 a.reconcileMu，所有状态变更均经由短锁 a.mu 并受 (entry, epoch, gen, Running) 守卫。
func (a *Agent) runProbeLoop(
	ctx context.Context,
	entry *managedContainer,
	epoch uint64,
	gen uint64,
	kind string,
	spec domain.ProbeSpec,
) {
	if spec.InitialDelay > 0 {
		if !sleepWithContext(ctx, spec.InitialDelay) {
			return
		}
	}

	var (
		consecutiveSuccesses int32
		consecutiveFailures  int32
		reported             = readinessUnknown
	)

	for {
		if ctx.Err() != nil {
			return
		}

		// 探测前短锁核验代次并读取最新容器 IP，避免对已停机或被替换的旧代次发起无意义请求。
		ipAddr, active := a.probeTargetSnapshot(entry, epoch, gen)
		if !active {
			return
		}

		start := time.Now()
		probeErr := a.executeSingleProbe(ctx, entry.ID, kind, spec, ipAddr)
		if ctx.Err() != nil {
			return
		}

		if probeErr == nil {
			consecutiveSuccesses++
			consecutiveFailures = 0
		} else {
			consecutiveFailures++
			consecutiveSuccesses = 0
		}

		var stopLoop bool
		if kind == probeKindReadiness {
			stopLoop, reported = a.applyReadinessResult(
				entry, epoch, gen, spec, probeErr, consecutiveSuccesses, consecutiveFailures, reported,
			)
		} else {
			stopLoop = a.applyLivenessResult(entry, epoch, gen, spec, probeErr, consecutiveFailures)
		}
		if stopLoop {
			return
		}

		wait := spec.Period - time.Since(start)
		if wait > 0 {
			if !sleepWithContext(ctx, wait) {
				return
			}
		} else {
			// Timeout >= Period 时立即进入下一轮前仍检查一次取消信号，防止高 CPU 空转。
			select {
			case <-ctx.Done():
				return
			default:
			}
		}
	}
}

func (a *Agent) probeTargetSnapshot(entry *managedContainer, epoch, gen uint64) (string, bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.isProbeGenerationCurrentLocked(entry, epoch, gen) {
		return "", false
	}
	return entry.IPAddress, true
}

func (a *Agent) isProbeGenerationCurrentLocked(entry *managedContainer, epoch, gen uint64) bool {
	// 一旦本代次已标记存活失败等待 reconcileWorker 消费，立即屏蔽同代次探针（尤其是就绪探针）继续回写 Ready/ProbeMessage 或发射 ReadinessPassed。
	return a.managed[entry.ID] == entry &&
		entry.Epoch == epoch &&
		entry.runGeneration == gen &&
		entry.State == domain.ActualRunning &&
		!entry.PermanentFail &&
		entry.livenessFailedGen != gen
}

func (a *Agent) applyReadinessResult(
	entry *managedContainer,
	epoch, gen uint64,
	spec domain.ProbeSpec,
	probeErr error,
	successes, failures int32,
	reported readinessState,
) (stopLoop bool, nextReported readinessState) {
	nextReported = reported
	var wake bool

	a.mu.Lock()
	if !a.isProbeGenerationCurrentLocked(entry, epoch, gen) {
		a.mu.Unlock()
		return true, nextReported
	}

	if probeErr == nil && successes >= spec.SuccessThreshold {
		if reported != readinessReady {
			nextReported = readinessReady
			entry.Ready = true
			entry.ProbeMessage = ""
			// 探针状态边沿不属于生命周期/调度变更，不递增 mutationSeq，以免心跳在途时误跳过 Step B 隐式停机。
			a.recordEventLocked(domain.EventNormal, "ReadinessPassed", entry.ID, epoch, "readiness probe passed")
			wake = true
		} else if entry.ProbeMessage != "" {
			entry.ProbeMessage = ""
		}
	} else if probeErr != nil && failures >= spec.FailureThreshold {
		msg := fmt.Sprintf("readiness probe failed: %v", probeErr)
		entry.Ready = false
		entry.ProbeMessage = msg
		if reported != readinessNotReady {
			nextReported = readinessNotReady
			a.recordEventLocked(domain.EventWarning, "ReadinessFailed", entry.ID, epoch, msg)
			wake = true
		}
	}
	a.mu.Unlock()

	if wake {
		a.signalWake()
	}
	return false, nextReported
}

func (a *Agent) applyLivenessResult(
	entry *managedContainer,
	epoch, gen uint64,
	spec domain.ProbeSpec,
	probeErr error,
	failures int32,
) bool {
	if probeErr == nil || failures < spec.FailureThreshold {
		return false
	}

	msg := fmt.Sprintf("liveness probe failed: %v", probeErr)
	a.mu.Lock()
	if !a.isProbeGenerationCurrentLocked(entry, epoch, gen) {
		a.mu.Unlock()
		return true
	}
	// 仅记录待处理的存活失败代次并唤醒 reconcileWorker，绝不在此处获取 reconcileMu 或直接停容器；
	// 也不递增 mutationSeq，保证心跳在途时若控制面移出 DesiredAssignments，Step B 仍优先隐式停机而非误重启。
	entry.Ready = false
	entry.ProbeMessage = msg
	entry.livenessFailedGen = gen
	entry.livenessFailedMsg = msg
	a.mu.Unlock()

	a.signalWake()
	return true
}

func (a *Agent) executeSingleProbe(
	parentCtx context.Context,
	containerID string,
	kind string,
	spec domain.ProbeSpec,
	ipAddr string,
) error {
	probeCtx, cancel := context.WithTimeout(parentCtx, spec.Timeout)
	defer cancel()

	// 若运行时驱动实现 ProbeExecutor（如 SimDriver），优先由其接管以支持无套接字确定性测试。
	if executor, ok := a.drv.(runtime.ProbeExecutor); ok {
		handled, err := executor.ExecuteProbe(probeCtx, containerID, kind, spec)
		if handled {
			return err
		}
	}

	switch spec.Type {
	case domain.ProbeHTTP:
		return a.executeHTTPProbe(probeCtx, spec, ipAddr)
	case domain.ProbeTCP:
		return a.executeTCPProbe(probeCtx, spec, ipAddr)
	case domain.ProbeExec:
		return a.executeExecProbe(probeCtx, containerID, spec)
	default:
		return fmt.Errorf("unsupported probe type %q", spec.Type)
	}
}

func (a *Agent) executeHTTPProbe(ctx context.Context, spec domain.ProbeSpec, ipAddr string) error {
	host := probeTargetHost(ipAddr)
	path := spec.Path
	if path == "" {
		path = "/"
	} else if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	targetURL := "http://" + net.JoinHostPort(host, strconv.Itoa(int(spec.Port))) + path

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return fmt.Errorf("build http probe request: %w", err)
	}

	// 探针使用短连接并禁用自动重定向，防止容器重启复用端口残留旧连接或将 3xx 重定向误转为 404。
	tr := &http.Transport{DisableKeepAlives: true}
	defer tr.CloseIdleConnections()
	client := &http.Client{
		Transport: tr,
		Timeout:   spec.Timeout,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxProbeHTTPDrainBytes))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusBadRequest {
		return fmt.Errorf("unexpected status code %d", resp.StatusCode)
	}
	return nil
}

func (a *Agent) executeTCPProbe(ctx context.Context, spec domain.ProbeSpec, ipAddr string) error {
	addr := net.JoinHostPort(probeTargetHost(ipAddr), strconv.Itoa(int(spec.Port)))
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	_ = conn.Close()
	return nil
}

func (a *Agent) executeExecProbe(ctx context.Context, containerID string, spec domain.ProbeSpec) error {
	out := &limitedBuffer{max: maxProbeOutputBytes}
	exitCode, err := a.drv.Exec(ctx, containerID, runtime.ExecOptions{
		Command: append([]string(nil), spec.Command...),
		Stdout:  out,
		Stderr:  out,
	})
	if err != nil {
		return err
	}
	if exitCode != 0 {
		msg := strings.TrimSpace(out.String())
		if msg != "" {
			return fmt.Errorf("exit code %d: %s", exitCode, msg)
		}
		return fmt.Errorf("exit code %d", exitCode)
	}
	return nil
}

func probeTargetHost(ipAddr string) string {
	host := strings.TrimSpace(ipAddr)
	if host == "" {
		return "127.0.0.1"
	}
	return host
}
