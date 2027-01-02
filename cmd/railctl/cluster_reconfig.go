package main

import (
	"context"
	"errors"
	"flag"
	"io"
	"strings"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"google.golang.org/grpc"
)

// cmdClusterStatus 查询 Raft 集群角色、日志进度与成员健康摘要（等价于不带子命令的 railctl cluster）。
func cmdClusterStatus(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("cluster", flag.ContinueOnError)
	fs.SetOutput(stderr)
	output := fs.String("output", "table", "输出格式: table 或 json")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("usage: railctl cluster [status] [-output table|json] | add-member -id <node-id> -addr <host:port> [-output table|json] | remove-member [-id] <node-id> [-output table|json]")
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		var resp *apiv1.ClusterStatusResp
		if err := pool.CallControlPlane(rpcCtx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = client.GetClusterStatus(callCtx, &apiv1.ClusterStatusReq{}, opts...)
			return e
		}); err != nil {
			return err
		}
		return renderClusterOutput(stdout, resp, format)
	})
}

// cmdClusterAddMember 向 Raft Leader 发起单步成员扩容，并在拨号/读取 TLS 文件前严格校验 -id、-addr 与 -output。
func cmdClusterAddMember(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("cluster add-member", flag.ContinueOnError)
	fs.SetOutput(stderr)
	nodeID := fs.String("id", "", "待加入的 Raft 节点 ID")
	addr := fs.String("addr", "", "待加入节点的 gRPC 监听地址（host:port）")
	output := fs.String("output", "table", "输出格式: table 或 json")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("usage: railctl cluster add-member -id <node-id> -addr <host:port> [-output table|json]")
	}
	trimmedID := strings.TrimSpace(*nodeID)
	trimmedAddr := strings.TrimSpace(*addr)
	if trimmedID == "" {
		return errors.New("cluster add-member: -id must not be empty")
	}
	if trimmedAddr == "" {
		return errors.New("cluster add-member: -addr must not be empty")
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.AddClusterMember(rpcCtx, &apiv1.AddClusterMemberReq{
			NodeID:  trimmedID,
			Address: trimmedAddr,
		})
		if err != nil {
			return err
		}
		return renderClusterOutput(stdout, resp, format)
	})
}

// cmdClusterRemoveMember 向 Raft Leader 发起单步成员缩容，支持 -id <node-id> 或位置参数 <node-id>（二者互斥）。
func cmdClusterRemoveMember(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("cluster remove-member", flag.ContinueOnError)
	fs.SetOutput(stderr)
	nodeIDFlag := fs.String("id", "", "待移除的 Raft 节点 ID")
	output := fs.String("output", "table", "输出格式: table 或 json")
	flagArgs, posArgs := splitFlagsAndPositionals(fs, args)
	if err := fs.Parse(flagArgs); err != nil {
		return err
	}

	trimmedFlag := strings.TrimSpace(*nodeIDFlag)
	var targetID string
	switch len(posArgs) {
	case 0:
		if trimmedFlag == "" {
			return errors.New("usage: railctl cluster remove-member -id <node-id> | <node-id> [-output table|json]")
		}
		targetID = trimmedFlag
	case 1:
		// 显式拦截同时传 -id 与位置参数，避免静默忽略其中一个造成误删节点。
		if trimmedFlag != "" {
			return errors.New("cluster remove-member: specify either -id or positional <node-id>, not both")
		}
		targetID = strings.TrimSpace(posArgs[0])
		if targetID == "" {
			return errors.New("cluster remove-member: node id must not be empty")
		}
	default:
		return errors.New("usage: railctl cluster remove-member -id <node-id> | <node-id> [-output table|json]")
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.RemoveClusterMember(rpcCtx, &apiv1.RemoveClusterMemberReq{
			NodeID: targetID,
		})
		if err != nil {
			return err
		}
		return renderClusterOutput(stdout, resp, format)
	})
}

// splitFlagsAndPositionals 将任意顺序混合的 flag 与位置参数拆分开，
// 以便 `railctl cluster remove-member m5 -output json` 与 `-output json m5` 两种写法均能正常解析。
func splitFlagsAndPositionals(fs *flag.FlagSet, args []string) (flagArgs, posArgs []string) {
	for i := 0; i < len(args); i++ {
		tok := args[i]
		if tok == "--" {
			posArgs = append(posArgs, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(tok, "-") || tok == "-" {
			posArgs = append(posArgs, tok)
			continue
		}
		flagArgs = append(flagArgs, tok)
		if strings.Contains(tok, "=") {
			continue
		}
		name := strings.TrimPrefix(tok, "--")
		if name == tok {
			name = strings.TrimPrefix(tok, "-")
		}
		f := fs.Lookup(name)
		if f == nil {
			continue
		}
		if bf, ok := f.Value.(interface{ IsBoolFlag() bool }); ok && bf.IsBoolFlag() {
			continue
		}
		if i+1 < len(args) {
			i++
			flagArgs = append(flagArgs, args[i])
		}
	}
	return flagArgs, posArgs
}

func renderClusterOutput(w io.Writer, resp *apiv1.ClusterStatusResp, format string) error {
	if format == "json" {
		return printJSON(w, resp)
	}
	return renderClusterTable(w, resp)
}
