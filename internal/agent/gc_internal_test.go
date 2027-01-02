package agent

import (
	"errors"
	"testing"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/runtime/sim"
)

type pinFailDriver struct {
	*sim.Driver
	pinErr error
}

func (d *pinFailDriver) PinImage(string) (func(), error) {
	return nil, d.pinErr
}

// TestAgentResidualPullUnpinCleanedOnPermanentFailAndStopAll 验证 Minor #1 防御性清理：
// 1. handleStartErrorLocked 进入 PermanentFail 时在 a.mu 锁外释放残余 pullUnpin；
// 2. stopAllManaged 清理已处于 Stopped/Failed 终态但仍残留 pullUnpin 的条目（同样在 a.mu 锁外执行）。
func TestAgentResidualPullUnpinCleanedOnPermanentFailAndStopAll(t *testing.T) {
	drv := &pinFailDriver{
		Driver: sim.NewDriver(sim.SimConfig{}),
		pinErr: domain.MarkPermanent(errors.New("pin denied")),
	}
	ag, err := New(Config{
		NodeID:     "n-residual",
		MasterAddr: "127.0.0.1:9090",
	}, drv)
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}

	var permUnpinCalls int
	permEntry := &managedContainer{
		ID:    "ctr-perm",
		Epoch: 1,
		Spec:  domain.ContainerSpec{Image: "repo/perm:v1", RestartPolicy: domain.RestartAlways},
		State: domain.ActualStarting,
		pullUnpin: func() {
			if !ag.mu.TryLock() {
				t.Error("residual pullUnpin on PermanentFail was called while holding a.mu")
				return
			}
			ag.mu.Unlock()
			permUnpinCalls++
		},
	}
	ag.mu.Lock()
	ag.managed[permEntry.ID] = permEntry
	ag.mu.Unlock()

	ag.handleStartErrorLocked(permEntry, drv.pinErr, time.Now())
	if permUnpinCalls != 1 || permEntry.pullUnpin != nil || !permEntry.PermanentFail {
		t.Fatalf("expected residual pullUnpin released once on PermanentFail, got calls=%d nil=%v perm=%v",
			permUnpinCalls, permEntry.pullUnpin == nil, permEntry.PermanentFail)
	}

	var stopUnpinCalls int
	failedEntry := &managedContainer{
		ID:            "ctr-failed",
		Epoch:         1,
		Spec:          domain.ContainerSpec{Image: "repo/failed:v1", RestartPolicy: domain.RestartNever},
		State:         domain.ActualFailed,
		PermanentFail: true,
		pullUnpin: func() {
			if !ag.mu.TryLock() {
				t.Error("residual pullUnpin on stopAllManaged was called while holding a.mu")
				return
			}
			ag.mu.Unlock()
			stopUnpinCalls++
		},
	}
	stoppedEntry := &managedContainer{
		ID:    "ctr-stopped",
		Epoch: 1,
		Spec:  domain.ContainerSpec{Image: "repo/stopped:v1", RestartPolicy: domain.RestartNever},
		State: domain.ActualStopped,
		pullUnpin: func() {
			if !ag.mu.TryLock() {
				t.Error("residual pullUnpin on stopAllManaged (Stopped) was called while holding a.mu")
				return
			}
			ag.mu.Unlock()
			stopUnpinCalls++
		},
	}
	ag.mu.Lock()
	ag.managed[failedEntry.ID] = failedEntry
	ag.managed[stoppedEntry.ID] = stoppedEntry
	ag.mu.Unlock()

	ag.stopAllManaged()
	if stopUnpinCalls != 2 || failedEntry.pullUnpin != nil || stoppedEntry.pullUnpin != nil {
		t.Fatalf("expected residual pullUnpin released for Failed and Stopped entries in stopAllManaged, got calls=%d failedNil=%v stoppedNil=%v",
			stopUnpinCalls, failedEntry.pullUnpin == nil, stoppedEntry.pullUnpin == nil)
	}
}
