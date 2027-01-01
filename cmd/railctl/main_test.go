package main

import (
	"bytes"
	"errors"
	"flag"
	"strings"
	"testing"
	"time"
)

// TestRunFailsFastWithoutDialingMaster 验证在控制面不可达（-master 127.0.0.1:1）时，
// 无效子命令、-h 帮助查询以及缺参/错参校验会在解析阶段立即返回（< 500ms），不会卡满 5s 拨号超时。
func TestRunFailsFastWithoutDialingMaster(t *testing.T) {
	tests := []struct {
		name        string
		args        []string
		wantErrIs   error
		wantErrSub  string
		wantStderr  string
	}{
		{
			name:       "missing subcommand",
			args:       []string{"-master", "127.0.0.1:1"},
			wantErrSub: "missing subcommand",
			wantStderr: "用法:",
		},
		{
			name:      "root help",
			args:      []string{"-master", "127.0.0.1:1", "-h"},
			wantErrIs: flag.ErrHelp,
		},
		{
			name:       "unknown subcommand",
			args:       []string{"-master", "127.0.0.1:1", "typo"},
			wantErrSub: `unknown subcommand "typo"`,
			wantStderr: "用法:",
		},
		{
			name:      "create help",
			args:      []string{"-master", "127.0.0.1:1", "create", "-h"},
			wantErrIs: flag.ErrHelp,
		},
		{
			name:       "create missing image",
			args:       []string{"-master", "127.0.0.1:1", "create"},
			wantErrSub: "-image is required",
		},
		{
			name:       "create invalid port",
			args:       []string{"-master", "127.0.0.1:1", "create", "-image", "busybox", "-port", "70000"},
			wantErrSub: "out of range",
		},
		{
			name:       "create invalid restart policy",
			args:       []string{"-master", "127.0.0.1:1", "create", "-image", "busybox", "-restart", "invalid"},
			wantErrSub: "invalid restart policy",
		},
		{
			name:       "create invalid selector",
			args:       []string{"-master", "127.0.0.1:1", "create", "-image", "busybox", "-selector", "broken"},
			wantErrSub: "invalid key=value",
		},
		{
			name:       "create invalid cmd",
			args:       []string{"-master", "127.0.0.1:1", "create", "-image", "busybox", "-cmd", "'unterminated"},
			wantErrSub: "unterminated quote",
		},
		{
			name:       "get missing id",
			args:       []string{"-master", "127.0.0.1:1", "get"},
			wantErrSub: "usage: railctl get <container-id>",
		},
		{
			name:      "get help",
			args:      []string{"-master", "127.0.0.1:1", "get", "-h"},
			wantErrIs: flag.ErrHelp,
		},
		{
			name:      "list help",
			args:      []string{"-master", "127.0.0.1:1", "list", "-h"},
			wantErrIs: flag.ErrHelp,
		},
		{
			name:       "stop missing id",
			args:       []string{"-master", "127.0.0.1:1", "stop"},
			wantErrSub: "usage: railctl stop <container-id>",
		},
		{
			name:      "stop help",
			args:      []string{"-master", "127.0.0.1:1", "stop", "-h"},
			wantErrIs: flag.ErrHelp,
		},
		{
			name:       "start missing id",
			args:       []string{"-master", "127.0.0.1:1", "start"},
			wantErrSub: "usage: railctl start <container-id>",
		},
		{
			name:      "start help",
			args:      []string{"-master", "127.0.0.1:1", "start", "-h"},
			wantErrIs: flag.ErrHelp,
		},
		{
			name:       "delete missing id",
			args:       []string{"-master", "127.0.0.1:1", "delete"},
			wantErrSub: "usage: railctl delete <container-id>",
		},
		{
			name:      "delete help",
			args:      []string{"-master", "127.0.0.1:1", "delete", "-h"},
			wantErrIs: flag.ErrHelp,
		},
		{
			name:       "logs missing id",
			args:       []string{"-master", "127.0.0.1:1", "logs"},
			wantErrSub: "usage: railctl logs <container-id>",
		},
		{
			name:      "logs help",
			args:      []string{"-master", "127.0.0.1:1", "logs", "-h"},
			wantErrIs: flag.ErrHelp,
		},
		{
			name:      "nodes help",
			args:      []string{"-master", "127.0.0.1:1", "nodes", "-h"},
			wantErrIs: flag.ErrHelp,
		},
		{
			name:       "drain missing id",
			args:       []string{"-master", "127.0.0.1:1", "drain"},
			wantErrSub: "usage: railctl drain <node-id>",
		},
		{
			name:      "drain help",
			args:      []string{"-master", "127.0.0.1:1", "drain", "-h"},
			wantErrIs: flag.ErrHelp,
		},
		{
			name:       "uncordon missing id",
			args:       []string{"-master", "127.0.0.1:1", "uncordon"},
			wantErrSub: "usage: railctl uncordon <node-id>",
		},
		{
			name:      "uncordon help",
			args:      []string{"-master", "127.0.0.1:1", "uncordon", "-h"},
			wantErrIs: flag.ErrHelp,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			start := time.Now()
			err := run(tc.args, &stdout, &stderr)
			elapsed := time.Since(start)

			if elapsed >= 500*time.Millisecond {
				t.Fatalf("expected fail-fast < 500ms, took %v (err=%v)", elapsed, err)
			}
			if err == nil {
				t.Fatalf("expected non-nil error, got nil (stdout=%q stderr=%q)", stdout.String(), stderr.String())
			}
			if strings.Contains(err.Error(), "dial master") {
				t.Fatalf("unexpected dial attempt before validation: err=%v", err)
			}
			if tc.wantErrIs != nil && !errors.Is(err, tc.wantErrIs) {
				t.Fatalf("expected errors.Is(%v), got %v", tc.wantErrIs, err)
			}
			if tc.wantErrSub != "" && !strings.Contains(err.Error(), tc.wantErrSub) {
				t.Fatalf("expected error containing %q, got %q", tc.wantErrSub, err.Error())
			}
			if tc.wantStderr != "" && !strings.Contains(stderr.String(), tc.wantStderr) {
				t.Fatalf("expected stderr containing %q, got %q", tc.wantStderr, stderr.String())
			}
		})
	}
}
