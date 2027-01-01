//go:build linux && cgo

package linux

import (
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
)

func TestCGONsexecEnvValidationUsesCopiedBuffers(t *testing.T) {
	cases := []struct {
		name    string
		env     []string
		wantErr string
	}{
		{
			name: "invalid pid reports copied detail",
			env: []string{
				"_RAIL_EXEC_PID=bad-pid",
				"_RAIL_EXEC_SYNC_FD=3",
				"_RAIL_EXEC_CONFIG_FD=4",
				"_RAIL_EXEC_READY_FD=5",
			},
			wantErr: "nsexec parse pid: bad-pid",
		},
		{
			name: "invalid sync fd reports copied detail",
			env: []string{
				"_RAIL_EXEC_PID=12345",
				"_RAIL_EXEC_SYNC_FD=bad-sync",
				"_RAIL_EXEC_CONFIG_FD=4",
				"_RAIL_EXEC_READY_FD=5",
			},
			wantErr: "nsexec parse sync fd: bad-sync",
		},
		{
			name: "config fd below 3 rejected with copied detail",
			env: []string{
				"_RAIL_EXEC_PID=12345",
				"_RAIL_EXEC_SYNC_FD=3",
				"_RAIL_EXEC_CONFIG_FD=2",
				"_RAIL_EXEC_READY_FD=5",
			},
			wantErr: "nsexec parse config fd: 2",
		},
		{
			name: "overlong pid rejected instead of truncating to valid prefix",
			env: []string{
				"_RAIL_EXEC_PID=" + strings.Repeat("0", 65) + "1",
				"_RAIL_EXEC_SYNC_FD=3",
				"_RAIL_EXEC_CONFIG_FD=4",
				"_RAIL_EXEC_READY_FD=5",
			},
			wantErr: "nsexec parse pid",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pipes, err := openExecPipes()
			if err != nil {
				t.Fatalf("openExecPipes failed: %v", err)
			}
			// 立即关闭 syncW：即便异常情况下子进程误通过 parse_positive_int，也会因 syncPipe EOF 迅速退出而不挂死。
			_ = pipes.syncW.Close()
			_ = pipes.cfgW.Close()

			cmd := exec.Command(os.Args[0], ExecSentinel)
			cmd.Env = tc.env
			cmd.ExtraFiles = []*os.File{pipes.syncR, pipes.cfgR, pipes.readyW}
			if err := cmd.Start(); err != nil {
				pipes.closeAll()
				t.Fatalf("start child: %v", err)
			}
			pipes.closeChildEnds()

			rawErr, readErr := io.ReadAll(pipes.readyR)
			_ = pipes.readyR.Close()
			waitErr := cmd.Wait()
			if readErr != nil {
				t.Fatalf("read ready pipe: %v", readErr)
			}
			if waitErr == nil {
				t.Fatalf("expected non-zero exit for %s, ready=%q", tc.name, string(rawErr))
			}
			if !strings.Contains(string(rawErr), tc.wantErr) {
				t.Fatalf("ready error = %q, want substring %q", string(rawErr), tc.wantErr)
			}
		})
	}
}
