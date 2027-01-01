package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	defaultMasterAddr = "127.0.0.1:9090"
	defaultRPCTimeout = 10 * time.Second
)

// multiStringFlag 支持同一 CLI 参数重复传入（例如多次 -port 或 -selector）。
type multiStringFlag []string

func (m *multiStringFlag) String() string {
	return strings.Join(*m, ",")
}

func (m *multiStringFlag) Set(val string) error {
	*m = append(*m, val)
	return nil
}

func main() {
	if err := run(os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "railctl: %v\n", err)
		os.Exit(1)
	}
}

// clientDialer 封装按需延迟拨号控制面的回调函数，返回 gRPC 客户端与连接关闭函数。
// 将拨号延后到子命令分发、flag 解析和本地参数校验均通过之后执行，
// 避免在控制面不可达时因 typo、-h 帮助查询或缺参/错参白白阻塞 5s 拨号超时。
type clientDialer func() (apiv1.ControlPlaneServiceClient, func(), error)

func run(args []string, stdout, stderr io.Writer) error {
	root := flag.NewFlagSet("railctl", flag.ContinueOnError)
	root.SetOutput(stderr)
	masterAddr := root.String("master", defaultMasterAddr, "控制面 rail-master gRPC 地址")
	if err := root.Parse(args); err != nil {
		return err
	}
	rest := root.Args()
	if len(rest) == 0 {
		printUsage(stderr)
		return errors.New("missing subcommand")
	}
	sub := rest[0]
	subArgs := rest[1:]

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// 延迟构造拨号闭包：先让各子命令完成 flag 解析与参数合法性检查，
	// 仅在真正准备发起 RPC 请求时才建立 gRPC 连接。
	dial := func() (apiv1.ControlPlaneServiceClient, func(), error) {
		dialCtx, dialCancel := context.WithTimeout(ctx, 5*time.Second)
		defer dialCancel()
		cc, err := apiv1.Dial(dialCtx, *masterAddr, grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithBlock())
		if err != nil {
			return nil, nil, fmt.Errorf("dial master %s: %w", *masterAddr, err)
		}
		return apiv1.NewControlPlaneServiceClient(cc), func() { _ = cc.Close() }, nil
	}

	switch sub {
	case "create":
		return cmdCreate(ctx, dial, subArgs, stdout, stderr)
	case "get":
		return cmdGet(ctx, dial, subArgs, stdout, stderr)
	case "list":
		return cmdList(ctx, dial, subArgs, stdout, stderr)
	case "stop":
		return cmdStop(ctx, dial, subArgs, stdout, stderr)
	case "start":
		return cmdStart(ctx, dial, subArgs, stdout, stderr)
	case "delete":
		return cmdDelete(ctx, dial, subArgs, stdout, stderr)
	case "logs":
		return cmdLogs(ctx, dial, subArgs, stdout, stderr)
	case "nodes":
		return cmdNodes(ctx, dial, subArgs, stdout, stderr)
	case "drain":
		return cmdDrain(ctx, dial, subArgs, stdout, stderr)
	case "uncordon":
		return cmdUncordon(ctx, dial, subArgs, stdout, stderr)
	default:
		printUsage(stderr)
		return fmt.Errorf("unknown subcommand %q", sub)
	}
}

// withControlPlaneClient 在本地校验通过后执行延迟拨号，并在回调返回后释放 gRPC 连接。
func withControlPlaneClient(dial clientDialer, fn func(apiv1.ControlPlaneServiceClient) error) error {
	client, cleanup, err := dial()
	if err != nil {
		return err
	}
	if cleanup != nil {
		defer cleanup()
	}
	return fn(client)
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, "用法: railctl [-master host:port] <subcommand> [flags/args]")
	fmt.Fprintln(w, "子命令: create, get, list, stop, start, delete, logs, nodes, drain, uncordon")
}

func cmdCreate(ctx context.Context, dial clientDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("create", flag.ContinueOnError)
	fs.SetOutput(stderr)
	image := fs.String("image", "", "镜像名称（必填）")
	cmdRaw := fs.String("cmd", "", "启动命令（支持单/双引号参数切分）")
	cpu := fs.Int64("cpu", 500, "CPU 请求（毫核）")
	mem := fs.Int64("mem", 256, "内存请求（MB）")
	disk := fs.Int64("disk", 512, "磁盘请求（MB）")
	var portFlags multiStringFlag
	fs.Var(&portFlags, "port", "端口映射，支持 containerPort 或 hostPort:containerPort[/tcp|udp]（可重复或逗号分隔）")
	restartRaw := fs.String("restart", string(domain.RestartOnFailure), "重启策略: OnFailure, Always, Never")
	maxRestarts := fs.Int("max-restarts", 3, "最大重启次数（Always 下 <=0 表示不限）")
	var selectorFlags multiStringFlag
	fs.Var(&selectorFlags, "selector", "节点标签选择器，格式 k=v（可重复或逗号分隔）")
	idempotencyKey := fs.String("idempotency-key", "", "请求幂等键")
	failFast := fs.Bool("fail-fast", false, "无可用容量时立即失败返回 ResourceExhausted")
	name := fs.String("name", "", "容器可读名称")
	if err := fs.Parse(args); err != nil {
		return err
	}

	if strings.TrimSpace(*image) == "" {
		return errors.New("-image is required")
	}
	cmdSlice, err := splitCommand(*cmdRaw)
	if err != nil {
		return fmt.Errorf("parse -cmd: %w", err)
	}
	ports, err := parsePorts(portFlags)
	if err != nil {
		return err
	}
	selector, err := parseKVList(selectorFlags)
	if err != nil {
		return fmt.Errorf("parse -selector: %w", err)
	}
	policy, err := parseRestartPolicy(*restartRaw)
	if err != nil {
		return err
	}

	// 若用户选择 RestartAlways 且未显式传入 -max-restarts，则默认按“不封顶”语义设为 0。
	resolvedMaxRestarts := *maxRestarts
	explicitMaxRestarts := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "max-restarts" {
			explicitMaxRestarts = true
		}
	})
	if policy == domain.RestartAlways && !explicitMaxRestarts {
		resolvedMaxRestarts = 0
	}

	return withControlPlaneClient(dial, func(client apiv1.ControlPlaneServiceClient) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := client.CreateContainer(rpcCtx, &apiv1.CreateContainerReq{
			IdempotencyKey: *idempotencyKey,
			Name:           *name,
			FailFast:       *failFast,
			Spec: domain.ContainerSpec{
				Image:         *image,
				Command:       cmdSlice,
				Resources:     domain.ResourceSpec{CPUMillis: *cpu, MemoryMB: *mem, DiskMB: *disk},
				Ports:         ports,
				NodeSelector:  selector,
				RestartPolicy: policy,
				MaxRestarts:   resolvedMaxRestarts,
			},
		})
		if err != nil {
			return err
		}
		return printJSON(stdout, resp.Container)
	})
}

func cmdGet(ctx context.Context, dial clientDialer, args []string, stdout, stderr io.Writer) error {
	id, err := parseSingleIDSubcommand("get", args, "usage: railctl get <container-id>", stderr)
	if err != nil {
		return err
	}
	return withControlPlaneClient(dial, func(client apiv1.ControlPlaneServiceClient) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := client.GetContainer(rpcCtx, &apiv1.GetContainerReq{ID: id})
		if err != nil {
			return err
		}
		return printJSON(stdout, resp.Container)
	})
}

func cmdList(ctx context.Context, dial clientDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("list", flag.ContinueOnError)
	fs.SetOutput(stderr)
	nodeID := fs.String("node", "", "按节点 ID 过滤")
	desired := fs.String("desired", "", "按期望状态过滤: Running/Stopped/Deleted")
	actual := fs.String("actual", "", "按实际状态过滤: Pending/Scheduled/Starting/Running/Stopping/Stopped/Failed")
	if err := fs.Parse(args); err != nil {
		return err
	}

	return withControlPlaneClient(dial, func(client apiv1.ControlPlaneServiceClient) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := client.ListContainers(rpcCtx, &apiv1.ListContainersReq{
			NodeID:       *nodeID,
			DesiredState: domain.DesiredState(*desired),
			ActualState:  domain.ActualState(*actual),
		})
		if err != nil {
			return err
		}
		items := resp.Containers
		if items == nil {
			items = []domain.ContainerRecord{}
		}
		return printJSON(stdout, items)
	})
}

func cmdStop(ctx context.Context, dial clientDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("stop", flag.ContinueOnError)
	fs.SetOutput(stderr)
	grace := fs.Int64("grace", 0, "优雅停止超时秒数（<=0 使用服务端默认值）")
	id, err := parseSubcommandWithID(fs, args, "usage: railctl stop <container-id> [-grace seconds]")
	if err != nil {
		return err
	}

	return withControlPlaneClient(dial, func(client apiv1.ControlPlaneServiceClient) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := client.StopContainer(rpcCtx, &apiv1.StopContainerReq{ID: id, GracePeriodSec: *grace})
		if err != nil {
			return err
		}
		return printJSON(stdout, resp.Container)
	})
}

func cmdStart(ctx context.Context, dial clientDialer, args []string, stdout, stderr io.Writer) error {
	id, err := parseSingleIDSubcommand("start", args, "usage: railctl start <container-id>", stderr)
	if err != nil {
		return err
	}
	return withControlPlaneClient(dial, func(client apiv1.ControlPlaneServiceClient) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := client.StartContainer(rpcCtx, &apiv1.StartContainerReq{ID: id})
		if err != nil {
			return err
		}
		return printJSON(stdout, resp.Container)
	})
}

func cmdDelete(ctx context.Context, dial clientDialer, args []string, stdout, stderr io.Writer) error {
	id, err := parseSingleIDSubcommand("delete", args, "usage: railctl delete <container-id>", stderr)
	if err != nil {
		return err
	}
	return withControlPlaneClient(dial, func(client apiv1.ControlPlaneServiceClient) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := client.DeleteContainer(rpcCtx, &apiv1.DeleteContainerReq{ID: id})
		if err != nil {
			return err
		}
		return printJSON(stdout, resp.Container)
	})
}

func cmdLogs(ctx context.Context, dial clientDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("logs", flag.ContinueOnError)
	fs.SetOutput(stderr)
	follow := fs.Bool("f", false, "实时追尾日志")
	tail := fs.Int("tail", 0, "仅显示最近 N 行（<=0 返回全部历史缓冲）")
	id, err := parseSubcommandWithID(fs, args, "usage: railctl logs <container-id> [-f] [-tail N]")
	if err != nil {
		return err
	}

	return withControlPlaneClient(dial, func(client apiv1.ControlPlaneServiceClient) error {
		// follow=true 时绑定可被 SIGINT/SIGTERM 取消的父上下文，避免人为超时截断实时日志流。
		streamCtx := ctx
		var cancel context.CancelFunc
		if !*follow {
			streamCtx, cancel = context.WithTimeout(ctx, defaultRPCTimeout)
			defer cancel()
		}

		stream, err := client.StreamContainerLogs(streamCtx, &apiv1.StreamLogsReq{
			ContainerID: id,
			Follow:      *follow,
			Tail:        *tail,
		})
		if err != nil {
			return err
		}
		for {
			entry, recvErr := stream.Recv()
			if errors.Is(recvErr, io.EOF) {
				return nil
			}
			if recvErr != nil {
				if ctx.Err() != nil {
					return nil
				}
				return recvErr
			}
			fmt.Fprintf(stdout, "[%s] [%s] %s\n", entry.Timestamp.Format(time.RFC3339), entry.Stream, entry.Line)
		}
	})
}

func cmdNodes(ctx context.Context, dial clientDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("nodes", flag.ContinueOnError)
	fs.SetOutput(stderr)
	if err := fs.Parse(args); err != nil {
		return err
	}

	return withControlPlaneClient(dial, func(client apiv1.ControlPlaneServiceClient) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := client.ListNodes(rpcCtx, &apiv1.ListNodesReq{})
		if err != nil {
			return err
		}

		tw := tabwriter.NewWriter(stdout, 0, 4, 2, ' ', 0)
		fmt.Fprintln(tw, "NODE_ID\tADDRESS\tCONNECTIVITY\tDRAINING\tCPU(alloc/cap)\tMEM(alloc/cap)\tDISK(alloc/cap)\tPORTS\tLABELS")
		for _, n := range resp.Nodes {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%t\t%d/%d\t%d/%d\t%d/%d\t%d-%d(%d used)\t%s\n",
				n.ID,
				n.Address,
				n.Connectivity,
				n.Draining,
				n.Allocated.CPUMillis, n.Capacity.CPUMillis,
				n.Allocated.MemoryMB, n.Capacity.MemoryMB,
				n.Allocated.DiskMB, n.Capacity.DiskMB,
				n.PortRangeStart, n.PortRangeEnd, len(n.AllocatedPorts),
				formatLabels(n.Labels),
			)
		}
		return tw.Flush()
	})
}

func cmdDrain(ctx context.Context, dial clientDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("drain", flag.ContinueOnError)
	fs.SetOutput(stderr)
	evict := fs.Bool("evict", true, "是否立即驱逐节点上的运行容器并触发迁移重调度")
	nodeID, err := parseSubcommandWithID(fs, args, "usage: railctl drain <node-id> [-evict=true]")
	if err != nil {
		return err
	}

	return withControlPlaneClient(dial, func(client apiv1.ControlPlaneServiceClient) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := client.DrainNode(rpcCtx, &apiv1.DrainNodeReq{NodeID: nodeID, Evict: *evict})
		if err != nil {
			return err
		}
		return printJSON(stdout, resp.Node)
	})
}

func cmdUncordon(ctx context.Context, dial clientDialer, args []string, stdout, stderr io.Writer) error {
	nodeID, err := parseSingleIDSubcommand("uncordon", args, "usage: railctl uncordon <node-id>", stderr)
	if err != nil {
		return err
	}
	return withControlPlaneClient(dial, func(client apiv1.ControlPlaneServiceClient) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := client.UncordonNode(rpcCtx, &apiv1.UncordonNodeReq{NodeID: nodeID})
		if err != nil {
			return err
		}
		return printJSON(stdout, resp.Node)
	})
}

// parseSingleIDSubcommand 为仅接收单个位置参数（<id>）的子命令解析 flag（如 -h）并校验参数个数，
// 防止将 -h 等 flag 当作 ID 直接发起远程拨号。
func parseSingleIDSubcommand(name string, args []string, usage string, stderr io.Writer) (string, error) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprintln(stderr, usage)
	}
	if err := fs.Parse(args); err != nil {
		return "", err
	}
	if fs.NArg() != 1 {
		return "", errors.New(usage)
	}
	return fs.Arg(0), nil
}

// parseSubcommandWithID 兼容 `<id> [flags]` 与 `[flags] <id>` 两种常见 CLI 参数顺序，
// 避免标准库 flag.FlagSet 遇到首个位置参数即终止解析后续 flag。
func parseSubcommandWithID(fs *flag.FlagSet, args []string, usage string) (string, error) {
	if len(args) == 0 {
		return "", errors.New(usage)
	}
	if !strings.HasPrefix(args[0], "-") {
		id := args[0]
		if err := fs.Parse(args[1:]); err != nil {
			return "", err
		}
		if fs.NArg() != 0 {
			return "", errors.New(usage)
		}
		return id, nil
	}
	if err := fs.Parse(args); err != nil {
		return "", err
	}
	if fs.NArg() != 1 {
		return "", errors.New(usage)
	}
	return fs.Arg(0), nil
}

func parseRestartPolicy(raw string) (domain.RestartPolicy, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "onfailure":
		return domain.RestartOnFailure, nil
	case "always":
		return domain.RestartAlways, nil
	case "never":
		return domain.RestartNever, nil
	default:
		return "", fmt.Errorf("invalid restart policy %q (supported: OnFailure, Always, Never)", raw)
	}
}

func parsePorts(rawFlags []string) ([]domain.PortMapping, error) {
	var out []domain.PortMapping
	for _, group := range rawFlags {
		for _, item := range strings.Split(group, ",") {
			spec := strings.TrimSpace(item)
			if spec == "" {
				continue
			}
			proto := "tcp"
			if idx := strings.IndexByte(spec, '/'); idx >= 0 {
				proto = strings.ToLower(strings.TrimSpace(spec[idx+1:]))
				spec = strings.TrimSpace(spec[:idx])
			}
			var hostPort, containerPort int
			var err error
			if strings.Contains(spec, ":") {
				parts := strings.Split(spec, ":")
				if len(parts) != 2 {
					return nil, fmt.Errorf("invalid port mapping %q", item)
				}
				hostPort, err = strconv.Atoi(strings.TrimSpace(parts[0]))
				if err != nil {
					return nil, fmt.Errorf("invalid host port in %q: %w", item, err)
				}
				containerPort, err = strconv.Atoi(strings.TrimSpace(parts[1]))
				if err != nil {
					return nil, fmt.Errorf("invalid container port in %q: %w", item, err)
				}
			} else {
				containerPort, err = strconv.Atoi(spec)
				if err != nil {
					return nil, fmt.Errorf("invalid container port in %q: %w", item, err)
				}
			}
			if containerPort < 1 || containerPort > 65535 {
				return nil, fmt.Errorf("container port %d out of range [1, 65535] in %q", containerPort, item)
			}
			if hostPort < 0 || hostPort > 65535 {
				return nil, fmt.Errorf("host port %d out of range [0, 65535] in %q", hostPort, item)
			}
			out = append(out, domain.PortMapping{
				ContainerPort: int32(containerPort),
				HostPort:      int32(hostPort),
				Protocol:      proto,
			})
		}
	}
	return out, nil
}

func parseKVList(rawFlags []string) (map[string]string, error) {
	if len(rawFlags) == 0 {
		return nil, nil
	}
	out := make(map[string]string)
	for _, group := range rawFlags {
		for _, item := range strings.Split(group, ",") {
			part := strings.TrimSpace(item)
			if part == "" {
				continue
			}
			k, v, ok := strings.Cut(part, "=")
			k = strings.TrimSpace(k)
			v = strings.TrimSpace(v)
			if !ok || k == "" {
				return nil, fmt.Errorf("invalid key=value %q", part)
			}
			out[k] = v
		}
	}
	return out, nil
}

// splitCommand 按单/双引号与反斜杠转义切分命令行字符串，支持如 `/bin/sh -c 'echo hi; sleep 10'`。
func splitCommand(raw string) ([]string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, nil
	}
	var (
		args    []string
		buf     strings.Builder
		quote   rune
		inToken bool
		escaped bool
	)
	for _, r := range s {
		if escaped {
			buf.WriteRune(r)
			escaped = false
			inToken = true
			continue
		}
		if quote == '\'' {
			if r == '\'' {
				quote = 0
			} else {
				buf.WriteRune(r)
			}
			inToken = true
			continue
		}
		if r == '\\' {
			escaped = true
			inToken = true
			continue
		}
		if quote == '"' {
			if r == '"' {
				quote = 0
			} else {
				buf.WriteRune(r)
			}
			inToken = true
			continue
		}
		switch r {
		case '\'', '"':
			quote = r
			inToken = true
		case ' ', '\t', '\n', '\r':
			if inToken {
				args = append(args, buf.String())
				buf.Reset()
				inToken = false
			}
		default:
			buf.WriteRune(r)
			inToken = true
		}
	}
	if escaped {
		return nil, errors.New("trailing backslash escape")
	}
	if quote != 0 {
		return nil, fmt.Errorf("unterminated quote %q", quote)
	}
	if inToken {
		args = append(args, buf.String())
	}
	return args, nil
}

func formatLabels(labels map[string]string) string {
	if len(labels) == 0 {
		return "-"
	}
	parts := make([]string, 0, len(labels))
	for k, v := range labels {
		parts = append(parts, k+"="+v)
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

func printJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}
