package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"text/tabwriter"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	defaultMasterAddr         = "127.0.0.1:9090"
	defaultRPCTimeout         = 10 * time.Second
	defaultFollowEventsReplay = 20
	execStdinBufSize          = 32 * 1024
	followBaseBackoff         = 50 * time.Millisecond
	followMaxBackoff          = 500 * time.Millisecond
	maxFollowIdleRetries      = 20
)

// exitError 将远端容器 exec 的非零退出码透传至 main() 统一调用 os.Exit，
// 避免子命令内部直接终止进程导致单元测试无法断言退出码。
type exitError struct {
	code int
	msg  string
}

func (e exitError) Error() string {
	if e.msg != "" {
		return e.msg
	}
	return fmt.Sprintf("command exited with code %d", e.code)
}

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
		var ee exitError
		if errors.As(err, &ee) {
			if ee.msg != "" {
				fmt.Fprintf(os.Stderr, "railctl: %s\n", ee.msg)
			}
			os.Exit(ee.code)
		}
		fmt.Fprintf(os.Stderr, "railctl: %v\n", err)
		os.Exit(1)
	}
}

// poolDialer 封装按需延迟构造多主 LeaderPool 的闭包（仅校验地址与 TLS 参数，不立即建立连接）。
// 将其延后到子命令分发、flag 解析和本地参数校验均通过之后执行，
// 避免 typo、-h 帮助查询或缺参/错参触发无效 TLS 文件读取或远程拨号。
type poolDialer func() (*apiv1.LeaderPool, error)

// nonRetryableStreamErr 用于在日志流已经向 stdout 输出内容后阻断 LeaderPool 重试，
// 防止重连回放导致终端出现重复日志行。
// 这里故意不实现 Unwrap() 与 GRPCStatus()：因为 grpc/status.FromError 会经 errors.As 沿 Unwrap() 链
// 提取内层 gRPC 状态码（从而重新触发 Unavailable/FailedPrecondition 重试）；
// 省略两者后 LeaderPool.Invoke 仅会看到 codes.Unknown 并立即停止，而 cmdLogs 仍经 errors.As(&nrErr)
// 取回 nrErr.err 向外层调用方原样透传原始 gRPC 错误。
type nonRetryableStreamErr struct {
	err error
}

func (e nonRetryableStreamErr) Error() string { return e.err.Error() }

func run(args []string, stdout, stderr io.Writer) error {
	root := flag.NewFlagSet("railctl", flag.ContinueOnError)
	root.SetOutput(stderr)
	masterAddr := root.String("master", defaultMasterAddr, "控制面 rail-master gRPC 地址（支持逗号分隔多节点列表）")
	tlsCA := root.String("tls-ca", "", "mTLS 根 CA 证书文件路径")
	tlsCert := root.String("tls-cert", "", "客户端 mTLS 证书文件路径")
	tlsKey := root.String("tls-key", "", "客户端 mTLS 私钥文件路径")
	tlsServerName := root.String("tls-server-name", "", "可选覆盖控制面证书 SAN 校验名")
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

	// 延迟解析多主地址与 TLS 配置并构造 LeaderPool：保证先完成子命令本地参数与 -h 校验，
	// 同时保证半配置/非法 TLS 参数在任何拨号动作前 fail-closed 报错。
	buildPool := func() (*apiv1.LeaderPool, error) {
		addrs, err := apiv1.ParseMasterAddrs(*masterAddr)
		if err != nil {
			return nil, fmt.Errorf("invalid -master: %w", err)
		}
		tlsCfg, err := buildClientTLSConfig(*tlsCA, *tlsCert, *tlsKey, *tlsServerName)
		if err != nil {
			return nil, err
		}
		return apiv1.NewLeaderPool(addrs, tlsCfg, nil, nil)
	}
	buildSinglePool := func(targetAddr string) (*apiv1.LeaderPool, error) {
		tlsCfg, err := buildClientTLSConfig(*tlsCA, *tlsCert, *tlsKey, *tlsServerName)
		if err != nil {
			return nil, err
		}
		return apiv1.NewLeaderPool([]string{targetAddr}, tlsCfg, nil, nil)
	}

	switch sub {
	case "create":
		return cmdCreate(ctx, buildPool, subArgs, stdout, stderr)
	case "get":
		return cmdGet(ctx, buildPool, subArgs, stdout, stderr)
	case "list":
		return cmdList(ctx, buildPool, subArgs, stdout, stderr)
	case "stop":
		return cmdStop(ctx, buildPool, subArgs, stdout, stderr)
	case "start":
		return cmdStart(ctx, buildPool, subArgs, stdout, stderr)
	case "delete":
		return cmdDelete(ctx, buildPool, subArgs, stdout, stderr)
	case "logs":
		return cmdLogs(ctx, buildPool, subArgs, stdout, stderr)
	case "nodes":
		return cmdNodes(ctx, buildPool, subArgs, stdout, stderr)
	case "drain":
		return cmdDrain(ctx, buildPool, subArgs, stdout, stderr)
	case "uncordon":
		return cmdUncordon(ctx, buildPool, subArgs, stdout, stderr)
	case "events":
		return cmdEvents(ctx, buildPool, subArgs, stdout, stderr)
	case "exec":
		return cmdExec(ctx, buildPool, buildSinglePool, subArgs, os.Stdin, stdout, stderr)
	case "top":
		return cmdTop(ctx, buildPool, subArgs, stdout, stderr)
	case "cluster":
		return cmdCluster(ctx, buildPool, subArgs, stdout, stderr)
	default:
		printUsage(stderr)
		return fmt.Errorf("unknown subcommand %q", sub)
	}
}

// buildClientTLSConfig 对 CLI TLS 参数执行 fail-closed 校验：
// 全空时返回 nil（明文模式）；一旦传入任一 -tls-* 标志，则必须齐备 CA、证书与私钥并通过 PEM 校验。
func buildClientTLSConfig(caFile, certFile, keyFile, serverName string) (*tlsx.Config, error) {
	caFile = strings.TrimSpace(caFile)
	certFile = strings.TrimSpace(certFile)
	keyFile = strings.TrimSpace(keyFile)
	serverName = strings.TrimSpace(serverName)
	if caFile == "" && certFile == "" && keyFile == "" && serverName == "" {
		return nil, nil
	}
	if caFile == "" || certFile == "" || keyFile == "" {
		return nil, errors.New("TLS enabled: -tls-ca, -tls-cert and -tls-key must all be provided")
	}
	cfg := &tlsx.Config{
		CAFile:     caFile,
		CertFile:   certFile,
		KeyFile:    keyFile,
		ServerName: serverName,
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid tls config: %w", err)
	}
	return cfg, nil
}

// withControlPlanePool 在本地校验通过后延迟构造 LeaderPool，并在回调结束时关闭缓存连接。
func withControlPlanePool(dial poolDialer, fn func(*apiv1.LeaderPool) error) error {
	pool, err := dial()
	if err != nil {
		return err
	}
	defer func() { _ = pool.Close() }()
	return fn(pool)
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, "用法: railctl [-master host1:port,host2:port] [-tls-ca ca -tls-cert cert -tls-key key] <subcommand> [flags/args]")
	fmt.Fprintln(w, "子命令: create（支持卷挂载与安全策略）, get, list, stop, start, delete, logs, nodes, drain, uncordon, events, exec, top, cluster")
}

// newUUIDv4 使用加密安全随机源生成 RFC 4122 v4 UUID，作为 create 未指定 -idempotency-key 时的单次调用幂等键。
func newUUIDv4() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate idempotency key: %w", err)
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		b[0:4], b[4:6], b[6:8], b[8:10], b[10:16]), nil
}

func cmdCreate(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("create", flag.ContinueOnError)
	fs.SetOutput(stderr)
	image := fs.String("image", "", "镜像名称（必填）")
	cmdRaw := fs.String("cmd", "", "启动命令（可选，OCI 镜像可留空使用默认 Entrypoint/Cmd；支持单/双引号切分）")
	cpu := fs.Int64("cpu", 500, "CPU 请求（毫核）")
	mem := fs.Int64("mem", 256, "内存请求（MB）")
	disk := fs.Int64("disk", 512, "磁盘请求（MB）")
	var portFlags multiStringFlag
	fs.Var(&portFlags, "port", "端口映射，支持 containerPort 或 hostPort:containerPort[/tcp|udp]（可重复或逗号分隔）")
	var volumeFlags multiStringFlag
	fs.Var(&volumeFlags, "volume", "卷挂载，格式 vol-name:/container/path[:ro|rw] 或 /host/path:/container/path:bind[:ro|rw]（可重复传入）")
	seccompProfile := fs.String("seccomp", "", "seccomp 策略: default 或 unconfined（仅在显式指定任一安全参数时生效，默认 default）")
	readOnlyRootfs := fs.Bool("read-only-rootfs", false, "以只读模式挂载容器根文件系统")
	userSpec := fs.String("user", "", "容器运行用户（纯数值格式 uid 或 uid:gid）")
	var capDropFlags multiStringFlag
	fs.Var(&capDropFlags, "cap-drop", "丢弃 Linux capability，如 ALL、CHOWN（可重复传入）")
	var capAddFlags multiStringFlag
	fs.Var(&capAddFlags, "cap-add", "添加允许的安全 Linux capability，如 NET_BIND_SERVICE（可重复传入）")
	noNewPrivs := fs.Bool("no-new-privs", true, "禁止进程通过 setuid/file capability 提权（default seccomp 要求为 true）")
	restartRaw := fs.String("restart", string(domain.RestartOnFailure), "重启策略: OnFailure, Always, Never")
	maxRestarts := fs.Int("max-restarts", 3, "最大重启次数（Always 下 <=0 表示不限）")
	var selectorFlags multiStringFlag
	fs.Var(&selectorFlags, "selector", "节点标签选择器，格式 k=v（可重复或逗号分隔）")
	idempotencyKey := fs.String("idempotency-key", "", "请求幂等键")
	failFast := fs.Bool("fail-fast", false, "无可用容量时立即失败返回 ResourceExhausted")
	name := fs.String("name", "", "容器可读名称")
	livenessHTTP := fs.String("liveness-http", "", "存活 HTTP 探针，格式 [:port][/path]")
	livenessTCP := fs.String("liveness-tcp", "", "存活 TCP 探针，格式 [:port]")
	livenessCmd := fs.String("liveness-cmd", "", "存活 Exec 探针命令（支持引号切分）")
	readinessHTTP := fs.String("readiness-http", "", "就绪 HTTP 探针，格式 [:port][/path]")
	readinessTCP := fs.String("readiness-tcp", "", "就绪 TCP 探针，格式 [:port]")
	readinessCmd := fs.String("readiness-cmd", "", "就绪 Exec 探针命令（支持引号切分）")
	probeInitialDelay := fs.Duration("probe-initial-delay", 0, "探针首次延迟时间（>=0）")
	probePeriod := fs.Duration("probe-period", 0, "探针执行周期（0 使用服务端默认 5s）")
	probeTimeout := fs.Duration("probe-timeout", 0, "单次探针超时时间（0 使用服务端默认 1s）")
	probeFailureThreshold := fs.Int("probe-failure-threshold", 0, "探针连续失败判定阈值（0 使用服务端默认 3）")
	probeSuccessThreshold := fs.Int("probe-success-threshold", 0, "探针连续成功判定阈值（0 使用服务端默认 1）")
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
	volumes, err := parseVolumes(volumeFlags)
	if err != nil {
		return err
	}
	capDrop, err := copyNonEmptyTrimmed("cap-drop", capDropFlags)
	if err != nil {
		return err
	}
	capAdd, err := copyNonEmptyTrimmed("cap-add", capAddFlags)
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
	livenessProbe, err := buildProbeSpec(
		"liveness",
		*livenessHTTP, *livenessTCP, *livenessCmd,
		*probeInitialDelay, *probePeriod, *probeTimeout,
		*probeFailureThreshold, *probeSuccessThreshold,
	)
	if err != nil {
		return err
	}
	readinessProbe, err := buildProbeSpec(
		"readiness",
		*readinessHTTP, *readinessTCP, *readinessCmd,
		*probeInitialDelay, *probePeriod, *probeTimeout,
		*probeFailureThreshold, *probeSuccessThreshold,
	)
	if err != nil {
		return err
	}

	// 若用户选择 RestartAlways 且未显式传入 -max-restarts，则默认按“不封顶”语义设为 0；
	// 同时记录是否显式传入任一 -probe-* 或安全策略标志：
	// - 未显式指定任何安全参数时必须保持 Spec.Security == nil，确保 Phase 1-4 SpecHash 与 -driver proc 完全向后兼容。
	resolvedMaxRestarts := *maxRestarts
	explicitMaxRestarts := false
	probeFlagsSet := false
	securityFlagsSet := false
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "max-restarts":
			explicitMaxRestarts = true
		case "probe-initial-delay", "probe-period", "probe-timeout", "probe-failure-threshold", "probe-success-threshold":
			probeFlagsSet = true
		case "seccomp", "read-only-rootfs", "user", "cap-drop", "cap-add", "no-new-privs":
			securityFlagsSet = true
		}
	})
	if probeFlagsSet && livenessProbe == nil && readinessProbe == nil {
		return errors.New("-probe-* flags require at least one of -liveness-http/-liveness-tcp/-liveness-cmd or -readiness-http/-readiness-tcp/-readiness-cmd")
	}
	if policy == domain.RestartAlways && !explicitMaxRestarts {
		resolvedMaxRestarts = 0
	}

	var securitySpec *domain.SecuritySpec
	if securityFlagsSet {
		nnp := *noNewPrivs
		profile := strings.TrimSpace(*seccompProfile)
		if profile == "" {
			profile = domain.SeccompDefault
		}
		securitySpec = &domain.SecuritySpec{
			User:           strings.TrimSpace(*userSpec),
			NoNewPrivs:     &nnp,
			CapDrop:        capDrop,
			CapAdd:         capAdd,
			SeccompProfile: profile,
			ReadOnlyRootfs: *readOnlyRootfs,
		}
	}

	reqSpec := domain.ContainerSpec{
		Image:          *image,
		Command:        cmdSlice,
		Resources:      domain.ResourceSpec{CPUMillis: *cpu, MemoryMB: *mem, DiskMB: *disk},
		Ports:          ports,
		NodeSelector:   selector,
		RestartPolicy:  policy,
		MaxRestarts:    resolvedMaxRestarts,
		LivenessProbe:  livenessProbe,
		ReadinessProbe: readinessProbe,
		Volumes:        volumes,
		Security:       securitySpec,
	}
	// 拨号控制面前先执行完整的领域契约校验，使非法卷路径、安全策略或资源配额立即 fail-fast。
	if err := domain.ValidateContainerSpec(reqSpec); err != nil {
		return err
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		// 未显式传 -idempotency-key 时，单次 create 调用自动生成唯一 UUIDv4，
		// 并在 LeaderPool 的 NotLeader 重定向与 Unavailable 故障重试间复用同一幂等键以杜绝重复创建。
		resolvedKey := strings.TrimSpace(*idempotencyKey)
		if resolvedKey == "" {
			var genErr error
			resolvedKey, genErr = newUUIDv4()
			if genErr != nil {
				return genErr
			}
		}
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		var resp *apiv1.CreateContainerResp
		if err := pool.CallControlPlane(rpcCtx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = client.CreateContainer(callCtx, &apiv1.CreateContainerReq{
				IdempotencyKey: resolvedKey,
				Name:           *name,
				FailFast:       *failFast,
				Spec:           reqSpec,
			}, opts...)
			return e
		}); err != nil {
			return err
		}
		return printJSON(stdout, resp.Container)
	})
}

func cmdGet(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("get", flag.ContinueOnError)
	fs.SetOutput(stderr)
	output := fs.String("output", "json", "输出格式: json 或 table")
	id, err := parseSubcommandWithID(fs, args, "usage: railctl get <container-id> [-output json|table]")
	if err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		var resp *apiv1.ContainerResp
		if err := pool.CallControlPlane(rpcCtx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = client.GetContainer(callCtx, &apiv1.GetContainerReq{ID: id}, opts...)
			return e
		}); err != nil {
			return err
		}
		if format == "table" {
			return renderContainersTable(stdout, []domain.ContainerRecord{resp.Container})
		}
		return printJSON(stdout, resp.Container)
	})
}

func cmdList(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("list", flag.ContinueOnError)
	fs.SetOutput(stderr)
	nodeID := fs.String("node", "", "按节点 ID 过滤")
	desired := fs.String("desired", "", "按期望状态过滤: Running/Stopped/Deleted")
	actual := fs.String("actual", "", "按实际状态过滤: Pending/Scheduled/Starting/Running/Stopping/Stopped/Failed")
	output := fs.String("output", "json", "输出格式: json 或 table")
	if err := fs.Parse(args); err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		var resp *apiv1.ListContainersResp
		if err := pool.CallControlPlane(rpcCtx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = client.ListContainers(callCtx, &apiv1.ListContainersReq{
				NodeID:       *nodeID,
				DesiredState: domain.DesiredState(*desired),
				ActualState:  domain.ActualState(*actual),
			}, opts...)
			return e
		}); err != nil {
			return err
		}
		items := resp.Containers
		if items == nil {
			items = []domain.ContainerRecord{}
		}
		if format == "table" {
			return renderContainersTable(stdout, items)
		}
		return printJSON(stdout, items)
	})
}

func cmdStop(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("stop", flag.ContinueOnError)
	fs.SetOutput(stderr)
	grace := fs.Int64("grace", 0, "优雅停止超时秒数（<=0 使用服务端默认值）")
	id, err := parseSubcommandWithID(fs, args, "usage: railctl stop <container-id> [-grace seconds]")
	if err != nil {
		return err
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		var resp *apiv1.ContainerResp
		if err := pool.CallControlPlane(rpcCtx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = client.StopContainer(callCtx, &apiv1.StopContainerReq{ID: id, GracePeriodSec: *grace}, opts...)
			return e
		}); err != nil {
			return err
		}
		return printJSON(stdout, resp.Container)
	})
}

func cmdStart(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	id, err := parseSingleIDSubcommand("start", args, "usage: railctl start <container-id>", stderr)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		var resp *apiv1.ContainerResp
		if err := pool.CallControlPlane(rpcCtx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = client.StartContainer(callCtx, &apiv1.StartContainerReq{ID: id}, opts...)
			return e
		}); err != nil {
			return err
		}
		return printJSON(stdout, resp.Container)
	})
}

func cmdDelete(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	id, err := parseSingleIDSubcommand("delete", args, "usage: railctl delete <container-id>", stderr)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		var resp *apiv1.ContainerResp
		if err := pool.CallControlPlane(rpcCtx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = client.DeleteContainer(callCtx, &apiv1.DeleteContainerReq{ID: id}, opts...)
			return e
		}); err != nil {
			return err
		}
		return printJSON(stdout, resp.Container)
	})
}

func cmdLogs(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("logs", flag.ContinueOnError)
	fs.SetOutput(stderr)
	follow := fs.Bool("f", false, "实时追尾日志")
	tail := fs.Int("tail", 0, "仅显示最近 N 行（<=0 返回全部历史缓冲）")
	id, err := parseSubcommandWithID(fs, args, "usage: railctl logs <container-id> [-f] [-tail N]")
	if err != nil {
		return err
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		// follow=true 时绑定可被 SIGINT/SIGTERM 取消的父上下文，避免人为超时截断实时日志流。
		streamCtx := ctx
		var cancel context.CancelFunc
		if !*follow {
			streamCtx, cancel = context.WithTimeout(ctx, defaultRPCTimeout)
			defer cancel()
		}

		emitted := false
		err := pool.Invoke(streamCtx, !*follow, func(callCtx context.Context, cc *grpc.ClientConn, setHeaderTrailer func(*metadata.MD, *metadata.MD) []grpc.CallOption) error {
			var hdr, trl metadata.MD
			setHeaderTrailer(&hdr, &trl)
			client := apiv1.NewControlPlaneServiceClient(cc)
			stream, err := client.StreamContainerLogs(callCtx, &apiv1.StreamLogsReq{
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
					if h, hErr := stream.Header(); hErr == nil {
						hdr = h
					}
					trl = stream.Trailer()
					if emitted {
						return nonRetryableStreamErr{err: recvErr}
					}
					return recvErr
				}
				emitted = true
				fmt.Fprintf(stdout, "[%s] [%s] %s\n", entry.Timestamp.Format(time.RFC3339), entry.Stream, entry.Line)
			}
		})
		var nrErr nonRetryableStreamErr
		if errors.As(err, &nrErr) {
			return nrErr.err
		}
		return err
	})
}

func cmdNodes(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("nodes", flag.ContinueOnError)
	fs.SetOutput(stderr)
	if err := fs.Parse(args); err != nil {
		return err
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		var resp *apiv1.ListNodesResp
		if err := pool.CallControlPlane(rpcCtx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = client.ListNodes(callCtx, &apiv1.ListNodesReq{}, opts...)
			return e
		}); err != nil {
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

func cmdCluster(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("cluster", flag.ContinueOnError)
	fs.SetOutput(stderr)
	output := fs.String("output", "table", "输出格式: table 或 json")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("usage: railctl cluster [-output table|json]")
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
		if format == "json" {
			return printJSON(stdout, resp)
		}
		return renderClusterTable(stdout, resp)
	})
}

func renderClusterTable(w io.Writer, st *apiv1.ClusterStatusResp) error {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "NODE_ID\tROLE\tTERM\tLEADER_ID\tLEADER_ADDR\tCOMMIT\tAPPLIED\tLAST_LOG\tSNAPSHOT")
	leaderID := st.LeaderID
	if leaderID == "" {
		leaderID = "-"
	}
	leaderAddr := st.LeaderAddr
	if leaderAddr == "" {
		leaderAddr = "-"
	}
	fmt.Fprintf(tw, "%s\t%s\t%d\t%s\t%s\t%d\t%d\t%d\t%d\n",
		st.NodeID, st.Role, st.Term, leaderID, leaderAddr,
		st.CommitIndex, st.AppliedIndex, st.LastLogIndex, st.SnapshotIndex,
	)
	if err := tw.Flush(); err != nil {
		return err
	}
	if len(st.Peers) == 0 {
		return nil
	}
	fmt.Fprintln(w)
	pw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(pw, "PEER_ID\tADDRESS\tMATCH_INDEX\tNEXT_INDEX\tHEALTHY\tLAST_ACK")
	for _, p := range st.Peers {
		lastAck := "-"
		if !p.LastAckAt.IsZero() {
			lastAck = p.LastAckAt.Format(time.RFC3339)
		}
		fmt.Fprintf(pw, "%s\t%s\t%d\t%d\t%t\t%s\n",
			p.ID, p.Address, p.MatchIndex, p.NextIndex, p.Healthy, lastAck,
		)
	}
	return pw.Flush()
}

func cmdDrain(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("drain", flag.ContinueOnError)
	fs.SetOutput(stderr)
	evict := fs.Bool("evict", true, "是否立即驱逐节点上的运行容器并触发迁移重调度")
	nodeID, err := parseSubcommandWithID(fs, args, "usage: railctl drain <node-id> [-evict=true]")
	if err != nil {
		return err
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		var resp *apiv1.NodeResp
		if err := pool.CallControlPlane(rpcCtx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = client.DrainNode(callCtx, &apiv1.DrainNodeReq{NodeID: nodeID, Evict: *evict}, opts...)
			return e
		}); err != nil {
			return err
		}
		return printJSON(stdout, resp.Node)
	})
}

func cmdUncordon(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	nodeID, err := parseSingleIDSubcommand("uncordon", args, "usage: railctl uncordon <node-id>", stderr)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		var resp *apiv1.NodeResp
		if err := pool.CallControlPlane(rpcCtx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			resp, e = client.UncordonNode(callCtx, &apiv1.UncordonNodeReq{NodeID: nodeID}, opts...)
			return e
		}); err != nil {
			return err
		}
		return printJSON(stdout, resp.Node)
	})
}

func cmdEvents(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("events", flag.ContinueOnError)
	fs.SetOutput(stderr)
	resourceID := fs.String("resource-id", "", "按资源 ID（容器或节点）过滤")
	resourceKind := fs.String("resource-kind", "", "按资源类型过滤: Container/Node/Cluster")
	nodeID := fs.String("node", "", "按节点 ID 过滤")
	reason := fs.String("reason", "", "按事件原因过滤（如 ReadinessPassed/LivenessFailed）")
	follow := fs.Bool("follow", false, "实时追尾集群事件流")
	sinceSeq := fs.Uint64("since-seq", 0, "仅返回 Seq 大于该值的事件（用于前向游标续读）")
	limit := fs.Int("limit", 0, "返回条数上限（follow 未显式指定时默认回放最近 20 条）")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *limit < 0 {
		return fmt.Errorf("invalid -limit %d (must be >= 0)", *limit)
	}

	resolvedLimit := *limit
	explicitLimit := false
	explicitSinceSeq := false
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "limit":
			explicitLimit = true
		case "since-seq":
			explicitSinceSeq = true
		}
	})
	// follow 模式下默认回放最近 20 条事件再转入实时订阅，既能看见近期上下文又避免刷屏。
	if *follow && !explicitLimit && !explicitSinceSeq {
		resolvedLimit = defaultFollowEventsReplay
	}

	req := &apiv1.ListEventsReq{
		ResourceKind: *resourceKind,
		ResourceID:   *resourceID,
		NodeID:       *nodeID,
		Reason:       *reason,
		SinceSeq:     *sinceSeq,
		Limit:        resolvedLimit,
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		if !*follow {
			rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
			defer cancel()
			var resp *apiv1.ListEventsResp
			if err := pool.CallControlPlane(rpcCtx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
				var e error
				resp, e = client.ListEvents(callCtx, req, opts...)
				return e
			}); err != nil {
				return err
			}
			for _, ev := range resp.Events {
				printEventLine(stdout, ev)
			}
			return nil
		}

		// follow=true 绑定可被 SIGINT/SIGTERM 取消的父上下文，并在 Leader 切换/失联后携 lastSeq 无缝续订。
		return followEvents(ctx, pool, req, stdout, stderr)
	})
}

// followEvents 驱动跨 Leader 故障转移的持续事件订阅：
// 服务端 StreamEvents 对 SinceSeq > 0 严格按 Seq > SinceSeq 前向无缺口回放，
// 因此每次断流重连均携带 SinceSeq = lastSeq 且清空 Limit，并叠加本地 ev.Seq <= lastSeq 防重守卫。
func followEvents(ctx context.Context, pool *apiv1.LeaderPool, baseReq *apiv1.ListEventsReq, stdout, stderr io.Writer) error {
	lastSeq := baseReq.SinceSeq
	initialLimit := baseReq.Limit
	idleFailures := 0

	for ctx.Err() == nil {
		receivedInRound := false
		sawEOF := false
		sawLeaderHint := false

		err := pool.Invoke(ctx, true, func(callCtx context.Context, cc *grpc.ClientConn, setHeaderTrailer func(*metadata.MD, *metadata.MD) []grpc.CallOption) error {
			// 每轮尝试重置，确保返回的 sawLeaderHint 严格对应本次最终失败的节点而非前序已重定向节点。
			sawLeaderHint = false
			var hdr, trl metadata.MD
			setHeaderTrailer(&hdr, &trl)

			curReq := *baseReq
			curReq.SinceSeq = lastSeq
			if lastSeq > 0 {
				curReq.Limit = 0
			} else {
				curReq.Limit = initialLimit
			}

			client := apiv1.NewControlPlaneServiceClient(cc)
			stream, err := client.StreamEvents(callCtx, &curReq)
			if err != nil {
				return err
			}
			for {
				ev, recvErr := stream.Recv()
				if errors.Is(recvErr, io.EOF) {
					sawEOF = true
					return nil
				}
				if recvErr != nil {
					if ctx.Err() != nil {
						return nil
					}
					if h, hErr := stream.Header(); hErr == nil {
						hdr = h
					}
					trl = stream.Trailer()
					if _, _, ok := apiv1.ExtractLeaderHint(hdr, trl); ok {
						sawLeaderHint = true
					}
					return recvErr
				}
				receivedInRound = true
				if ev.Seq > 0 && ev.Seq <= lastSeq {
					continue
				}
				if ev.Seq > lastSeq {
					lastSeq = ev.Seq
				}
				printEventLine(stdout, *ev)
			}
		})

		if ctx.Err() != nil || sawEOF || err == nil {
			return nil
		}
		if !isLeaderReconnectableErr(err, sawLeaderHint) {
			return err
		}
		if receivedInRound {
			idleFailures = 0
		} else {
			idleFailures++
			if idleFailures >= maxFollowIdleRetries {
				return err
			}
		}

		fmt.Fprintf(stderr, "railctl: events stream disconnected (%v), reconnecting from seq=%d...\n", err, lastSeq)
		backoff := followBaseBackoff << minInt(idleFailures, 4)
		if backoff > followMaxBackoff {
			backoff = followMaxBackoff
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
	return nil
}

func isLeaderReconnectableErr(err error, sawLeaderHint bool) bool {
	code := status.Code(err)
	if code == codes.Unavailable || code == codes.DeadlineExceeded {
		return true
	}
	if code == codes.FailedPrecondition {
		if sawLeaderHint {
			return true
		}
		return strings.Contains(strings.ToLower(status.Convert(err).Message()), "not leader")
	}
	return false
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func printEventLine(w io.Writer, ev domain.EventRecord) {
	node := ev.NodeID
	if node == "" {
		node = "-"
	}
	fmt.Fprintf(w, "[%s] seq=%d %-7s %-18s %s/%s node=%s epoch=%d %s\n",
		ev.Timestamp.Format(time.RFC3339),
		ev.Seq,
		ev.Type,
		ev.Reason,
		ev.ResourceKind,
		ev.ResourceID,
		node,
		ev.Epoch,
		ev.Message,
	)
}

type execArgs struct {
	containerID string
	command     []string
	env         map[string]string
	workDir     string
	stdin       bool
	tty         bool
}

func cmdExec(ctx context.Context, dial poolDialer, dialSingle func(string) (*apiv1.LeaderPool, error), args []string, stdin io.Reader, stdout, stderr io.Writer) error {
	cfg, err := parseExecArgsWithOutput(args, stderr)
	if err != nil {
		return err
	}
	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		// 预先通过只读 GetClusterStatus 探明当前 Leader 地址，避免把 ExecInit 直接发往 Follower；
		// 一旦 Exec 会话启动后遇到 Leader 失联或切换，绝不静默重放命令。
		targetPool := pool
		var cleanupTarget func()
		preCtx, cancelPre := context.WithTimeout(ctx, defaultRPCTimeout)
		var stResp *apiv1.ClusterStatusResp
		preErr := pool.CallControlPlane(preCtx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
			var e error
			stResp, e = client.GetClusterStatus(callCtx, &apiv1.ClusterStatusReq{}, opts...)
			return e
		})
		cancelPre()
		if preErr != nil && status.Code(preErr) != codes.Unimplemented {
			return preErr
		}
		// 控制面 GetClusterStatus 返回小写 raft.RoleLeader（"leader"），使用 EqualFold 兼容大小写避免误判后多余重连。
		if preErr == nil && stResp != nil && !strings.EqualFold(stResp.Role, string(raft.RoleLeader)) && strings.TrimSpace(stResp.LeaderAddr) != "" {
			lp, lpErr := dialSingle(strings.TrimSpace(stResp.LeaderAddr))
			if lpErr != nil {
				return lpErr
			}
			targetPool = lp
			cleanupTarget = func() { _ = lp.Close() }
		}
		if cleanupTarget != nil {
			defer cleanupTarget()
		}

		// retryOnUnavailable=false 且不自动跟随 FailedPrecondition 重定向，确保 Exec 永不静默重跑命令。
		return targetPool.Invoke(ctx, false, func(callCtx context.Context, cc *grpc.ClientConn, _ func(*metadata.MD, *metadata.MD) []grpc.CallOption) error {
			return runExecSessionWithLeaderNotice(callCtx, apiv1.NewControlPlaneServiceClient(cc), cfg, stdin, stdout, stderr)
		})
	})
}

func parseExecArgs(args []string) (execArgs, error) {
	return parseExecArgsWithOutput(args, io.Discard)
}

// parseExecArgsWithOutput 严格按首个独立 "--" 分隔 railctl 参数与容器内命令：
// 避免标准库 flag.FlagSet 把容器命令自带的 "-c"/"-l" 等参数误解析为 CLI 选项，
// 并支持 flag 写在 <container-id> 之前或之后两种习惯。
func parseExecArgsWithOutput(args []string, stderr io.Writer) (execArgs, error) {
	const usage = "usage: railctl exec [-i] [-t] [-workdir <dir>] [-env K=V] <container-id> -- <command> [args...]"

	fs := flag.NewFlagSet("exec", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		fmt.Fprintln(stderr, usage)
	}
	passStdin := fs.Bool("i", false, "传递标准输入到容器命令")
	allocTTY := fs.Bool("t", false, "分配伪终端 PTY（在真实 TTY 下自动进入 raw 模式）")
	workDir := fs.String("workdir", "", "容器内工作目录")
	var envFlags multiStringFlag
	fs.Var(&envFlags, "env", "注入环境变量 K=V（可重复传入，支持值中包含逗号或 --）")

	// 定位首个非 flag 值位置的 "--"，避免 "-env BAR=--" 被误认为命令分隔符。
	dashIdx := -1
	for i := 0; i < len(args); i++ {
		tok := args[i]
		if tok == "--" {
			dashIdx = i
			break
		}
		if tok == "-workdir" || tok == "--workdir" || tok == "-env" || tok == "--env" {
			i++
		}
	}

	beforeDash := args
	var afterDash []string
	if dashIdx >= 0 {
		beforeDash = args[:dashIdx]
		afterDash = args[dashIdx+1:]
	}

	// 允许 "<id> [flags]" 与 "[flags] <id>"；先执行本地 parse 以便 -h 立即返回 flag.ErrHelp。
	var id string
	if len(beforeDash) == 0 {
		return execArgs{}, errors.New(usage)
	}
	if !strings.HasPrefix(beforeDash[0], "-") {
		id = beforeDash[0]
		if err := fs.Parse(beforeDash[1:]); err != nil {
			return execArgs{}, err
		}
		if fs.NArg() != 0 {
			return execArgs{}, errors.New(usage)
		}
	} else {
		if err := fs.Parse(beforeDash); err != nil {
			return execArgs{}, err
		}
		if fs.NArg() != 1 {
			return execArgs{}, errors.New(usage)
		}
		id = fs.Arg(0)
	}

	envMap, err := parseEnvFlags(envFlags)
	if err != nil {
		return execArgs{}, fmt.Errorf("parse -env: %w", err)
	}
	if dashIdx < 0 || len(afterDash) == 0 || strings.TrimSpace(afterDash[0]) == "" {
		return execArgs{}, errors.New(usage)
	}

	return execArgs{
		containerID: id,
		command:     append([]string(nil), afterDash...),
		env:         envMap,
		workDir:     *workDir,
		stdin:       *passStdin,
		tty:         *allocTTY,
	}, nil
}

// runExecSession 驱动 ControlPlaneService.ExecContainer 双向流：
// 1) 所有 stream.Send / CloseSend 调用统一受 sendMu 与 sendClosed 守卫，杜绝 stdin 与 SIGWINCH 并发写 gRPC 流；
// 2) 仅当 -t 且 stdin 为真实终端时切换 raw termios，清理时先 cancelExec() 并等待 SIGWINCH 协程退出再恢复 termios，管道/测试场景忽略 ENOTTY；
// 3) 远端非零退出码通过 exitError{code} 返回给 main() 映射进程退出状态。
func runExecSession(
	ctx context.Context,
	client apiv1.ControlPlaneServiceClient,
	cfg execArgs,
	stdin io.Reader,
	stdout, stderr io.Writer,
) error {
	return runExecSessionWithLeaderNotice(ctx, client, cfg, stdin, stdout, stderr)
}

func runExecSessionWithLeaderNotice(
	ctx context.Context,
	client apiv1.ControlPlaneServiceClient,
	cfg execArgs,
	stdin io.Reader,
	stdout, stderr io.Writer,
) error {
	var (
		ttyFile   *os.File
		isRealTTY bool
		rows      uint16
		cols      uint16
		restore   = func() {}
	)
	if cfg.tty {
		ttyFile, isRealTTY, rows, cols, restore = setupRawTTY(stdin)
		defer restore()
	}

	execCtx, cancelExec := context.WithCancel(ctx)
	defer cancelExec()

	stream, err := client.ExecContainer(execCtx)
	if err != nil {
		return err
	}

	var (
		sendMu     sync.Mutex
		sendClosed bool
	)
	sendFrame := func(frame *apiv1.ExecFrame) error {
		sendMu.Lock()
		defer sendMu.Unlock()
		if sendClosed {
			return io.ErrClosedPipe
		}
		return stream.Send(frame)
	}
	closeSend := func() error {
		sendMu.Lock()
		defer sendMu.Unlock()
		if sendClosed {
			return nil
		}
		sendClosed = true
		return stream.CloseSend()
	}

	hasStdin := (cfg.stdin || cfg.tty) && stdin != nil
	if err := sendFrame(&apiv1.ExecFrame{
		Init: &apiv1.ExecInit{
			ContainerID: cfg.containerID,
			Command:     cfg.command,
			Env:         cfg.env,
			WorkDir:     cfg.workDir,
			TTY:         cfg.tty,
			Rows:        rows,
			Cols:        cols,
		},
		CloseStdin: !hasStdin,
	}); err != nil && !errors.Is(err, io.EOF) {
		return err
	} else if err == nil && !hasStdin {
		_ = closeSend()
	}

	// 仅在真实终端上监听 SIGWINCH 并推送窗口尺寸变更帧；
	// 退出清理按 LIFO 执行：先停止监听、关闭 stopWinch 并立即 cancelExec() 打断可能阻塞在
	// stream.Send（或被 stdin 发送持有 sendMu）的 resize 发送，再 winchWG.Wait() 确保所有
	// readTTYSize ioctl 结束后，才执行外层更早注册的 defer restore() 恢复 termios。
	stopWinch := make(chan struct{})
	var winchWG sync.WaitGroup
	if isRealTTY && ttyFile != nil {
		winchCh := make(chan os.Signal, 4)
		signal.Notify(winchCh, syscall.SIGWINCH)
		winchWG.Add(1)
		go func() {
			defer winchWG.Done()
			for {
				select {
				case <-stopWinch:
					return
				case <-winchCh:
					if r, c, ok := readTTYSize(ttyFile); ok {
						_ = sendFrame(&apiv1.ExecFrame{
							Resize: &apiv1.ExecResize{Rows: r, Cols: c},
						})
					}
				}
			}
		}()
		defer func() {
			signal.Stop(winchCh)
			close(stopWinch)
			cancelExec()
			winchWG.Wait()
		}()
	}

	// stdin 读取可能阻塞在交互式终端的 read(2) 上，因此不阻塞等待该协程退出，
	// 仅在正常读到 EOF 时主动发送 CloseStdin 并半关闭发送端。
	if hasStdin {
		go func() {
			buf := make([]byte, execStdinBufSize)
			for {
				n, readErr := stdin.Read(buf)
				if n > 0 {
					chunk := append([]byte(nil), buf[:n]...)
					if err := sendFrame(&apiv1.ExecFrame{
						Stream: "stdin",
						Data:   chunk,
					}); err != nil {
						return
					}
				}
				if readErr != nil {
					if errors.Is(readErr, io.EOF) {
						_ = sendFrame(&apiv1.ExecFrame{CloseStdin: true})
						_ = closeSend()
					}
					return
				}
			}
		}()
	}

	sawExit := false
	for {
		frame, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			break
		}
		if recvErr != nil {
			if ctx.Err() != nil {
				return nil
			}
			var hdr metadata.MD
			if h, hErr := stream.Header(); hErr == nil {
				hdr = h
			}
			trl := stream.Trailer()
			hintAddr, hintID, hasHint := apiv1.ExtractLeaderHint(hdr, trl)
			if isLeaderReconnectableErr(recvErr, hasHint) {
				return formatExecDisconnectError(recvErr, hintAddr, hintID, hasHint)
			}
			return recvErr
		}
		if len(frame.Data) > 0 {
			dst := stdout
			if frame.Stream == "stderr" {
				dst = stderr
			}
			if _, werr := dst.Write(frame.Data); werr != nil {
				return werr
			}
		}
		if frame.Exited {
			sawExit = true
			if frame.Error != "" {
				code := int(frame.ExitCode)
				if code == 0 {
					code = 1
				}
				return exitError{code: code, msg: frame.Error}
			}
			if frame.ExitCode != 0 {
				return exitError{code: int(frame.ExitCode)}
			}
			return nil
		}
		if frame.Error != "" {
			return errors.New(frame.Error)
		}
	}
	if !sawExit {
		return errors.New("exec stream closed before exit status received")
	}
	return nil
}

// formatExecDisconnectError 在 Exec 流因 Leader 失联或切换中断时返回显式断开说明，
// 携带已知的新 Leader 提示并明确告知命令未被自动重执行，防止运维误判。
func formatExecDisconnectError(err error, hintAddr, hintID string, hasHint bool) error {
	if hasHint {
		if hintID != "" {
			return fmt.Errorf("exec disconnected due to control-plane leader change (current leader: %s (%s)); command was NOT re-executed automatically: %w", hintID, hintAddr, err)
		}
		return fmt.Errorf("exec disconnected due to control-plane leader change (current leader: %s); command was NOT re-executed automatically: %w", hintAddr, err)
	}
	return fmt.Errorf("exec disconnected due to control-plane leader loss; command was NOT re-executed automatically: %w", err)
}

// setupRawTTY 仅在 stdin 为真实终端设备时切换 raw 模式并返回恢复闭包；
// 通过 SyscallConn().Control 访问 fd 以避免意外改变非阻塞标志，并忽略 ENOTTY/EINVAL。
func setupRawTTY(stdin io.Reader) (*os.File, bool, uint16, uint16, func()) {
	noop := func() {}
	f, ok := stdin.(*os.File)
	if !ok || f == nil {
		return nil, false, 0, 0, noop
	}
	rawConn, err := f.SyscallConn()
	if err != nil {
		return nil, false, 0, 0, noop
	}

	var (
		orig       *unix.Termios
		ioctlErr   error
		setRawErr  error
		rows, cols uint16
	)
	if ctrlErr := rawConn.Control(func(fd uintptr) {
		orig, ioctlErr = unix.IoctlGetTermios(int(fd), unix.TCGETS)
		if ioctlErr != nil {
			return
		}
		if ws, wsErr := unix.IoctlGetWinsize(int(fd), unix.TIOCGWINSZ); wsErr == nil {
			rows, cols = ws.Row, ws.Col
		}
		raw := makeRawTermios(*orig)
		setRawErr = unix.IoctlSetTermios(int(fd), unix.TCSETS, &raw)
	}); ctrlErr != nil || ioctlErr != nil || orig == nil || setRawErr != nil {
		// 非 TTY（管道/文件重定向/测试输入）下忽略 ENOTTY/EINVAL，优雅退回普通输入流。
		return nil, false, 0, 0, noop
	}

	saved := *orig
	restore := func() {
		if rc, err := f.SyscallConn(); err == nil {
			_ = rc.Control(func(fd uintptr) {
				_ = unix.IoctlSetTermios(int(fd), unix.TCSETS, &saved)
			})
		}
	}
	return f, true, rows, cols, restore
}

func readTTYSize(f *os.File) (rows, cols uint16, ok bool) {
	rawConn, err := f.SyscallConn()
	if err != nil {
		return 0, 0, false
	}
	var wsErr error
	if ctrlErr := rawConn.Control(func(fd uintptr) {
		var ws *unix.Winsize
		ws, wsErr = unix.IoctlGetWinsize(int(fd), unix.TIOCGWINSZ)
		if wsErr == nil && ws != nil {
			rows, cols = ws.Row, ws.Col
			ok = true
		}
	}); ctrlErr != nil || wsErr != nil {
		return 0, 0, false
	}
	return rows, cols, ok
}

// makeRawTermios 按 Linux cfmakeraw 语义关闭行缓冲、回显与信号翻译，把按键与 Ctrl-C 原样交给容器 PTY。
func makeRawTermios(orig unix.Termios) unix.Termios {
	raw := orig
	raw.Iflag &^= unix.IGNBRK | unix.BRKINT | unix.PARMRK | unix.ISTRIP | unix.INLCR | unix.IGNCR | unix.ICRNL | unix.IXON
	raw.Oflag &^= unix.OPOST
	raw.Lflag &^= unix.ECHO | unix.ECHONL | unix.ICANON | unix.ISIG | unix.IEXTEN
	raw.Cflag &^= unix.CSIZE | unix.PARENB
	raw.Cflag |= unix.CS8
	raw.Cc[unix.VMIN] = 1
	raw.Cc[unix.VTIME] = 0
	return raw
}

func cmdTop(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("top", flag.ContinueOnError)
	fs.SetOutput(stderr)
	nodeID := fs.String("node", "", "按节点 ID 过滤")
	interval := fs.Duration("interval", 2*time.Second, "刷新周期（>0）")
	once := fs.Bool("once", false, "仅输出一次快照后退出")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *interval <= 0 {
		return fmt.Errorf("invalid -interval %v (must be > 0)", *interval)
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		renderOnce := func() error {
			rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
			defer cancel()
			var ctrsResp *apiv1.ListContainersResp
			if err := pool.CallControlPlane(rpcCtx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
				var e error
				ctrsResp, e = client.ListContainers(callCtx, &apiv1.ListContainersReq{NodeID: *nodeID}, opts...)
				return e
			}); err != nil {
				return err
			}
			var statsResp *apiv1.GetContainerStatsResp
			if err := pool.CallControlPlane(rpcCtx, true, func(callCtx context.Context, client apiv1.ControlPlaneServiceClient, opts ...grpc.CallOption) error {
				var e error
				statsResp, e = client.GetContainerStats(callCtx, &apiv1.GetContainerStatsReq{NodeID: *nodeID}, opts...)
				return e
			}); err != nil {
				return err
			}
			return renderTopTable(stdout, ctrsResp.Containers, statsResp.Stats)
		}

		if err := renderOnce(); err != nil {
			return err
		}
		if *once {
			return nil
		}

		ticker := time.NewTicker(*interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return nil
			case <-ticker.C:
				fmt.Fprintln(stdout)
				if err := renderOnce(); err != nil {
					if ctx.Err() != nil {
						return nil
					}
					return err
				}
			}
		}
	})
}

func renderTopTable(w io.Writer, containers []domain.ContainerRecord, stats []domain.ContainerStats) error {
	statsByID := make(map[string]domain.ContainerStats, len(stats))
	for _, st := range stats {
		statsByID[st.ContainerID] = st
	}
	sorted := append([]domain.ContainerRecord(nil), containers...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].ID < sorted[j].ID
	})

	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "CONTAINER\tNAME\tNODE\tREADY\tCPU%\tMEM\tPIDS\tRESTARTS")
	for _, c := range sorted {
		name := c.Name
		if name == "" {
			name = "-"
		}
		node := c.NodeID
		if node == "" {
			node = "-"
		}
		cpuStr, memStr, pidsStr := "-", "-", "-"
		if st, ok := statsByID[c.ID]; ok {
			cpuStr = fmt.Sprintf("%.1f%%", st.CPUPercent)
			if st.MemoryLimitBytes > 0 {
				memStr = fmt.Sprintf("%s/%s", formatBytes(st.MemoryBytes), formatBytes(st.MemoryLimitBytes))
			} else {
				memStr = formatBytes(st.MemoryBytes)
			}
			if st.PidsLimit > 0 {
				pidsStr = fmt.Sprintf("%d/%d", st.PidsCurrent, st.PidsLimit)
			} else {
				pidsStr = strconv.FormatInt(st.PidsCurrent, 10)
			}
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%t\t%s\t%s\t%s\t%d\n",
			c.ID, name, node, c.Ready, cpuStr, memStr, pidsStr, c.RestartCount)
	}
	return tw.Flush()
}

func formatBytes(b int64) string {
	const (
		kib = 1024.0
		mib = 1024.0 * kib
		gib = 1024.0 * mib
	)
	v := float64(b)
	switch {
	case v >= gib:
		return fmt.Sprintf("%.1fGiB", v/gib)
	case v >= mib:
		return fmt.Sprintf("%.1fMiB", v/mib)
	case v >= kib:
		return fmt.Sprintf("%.1fKiB", v/kib)
	default:
		return fmt.Sprintf("%dB", b)
	}
}

func validateOutputFormat(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "json":
		return "json", nil
	case "table":
		return "table", nil
	default:
		return "", fmt.Errorf("invalid -output %q (supported: json, table)", raw)
	}
}

// renderContainersTable 输出包含 READY 与 RESTARTS 列的紧凑表格，供 list/get -output table 复用。
func renderContainersTable(w io.Writer, containers []domain.ContainerRecord) error {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tNAME\tNODE\tDESIRED\tACTUAL\tREADY\tRESTARTS\tPORTS")
	for _, c := range containers {
		name := c.Name
		if name == "" {
			name = "-"
		}
		node := c.NodeID
		if node == "" {
			node = "-"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%t\t%d\t%s\n",
			c.ID,
			name,
			node,
			c.DesiredState,
			c.ActualState,
			c.Ready,
			c.RestartCount,
			formatPorts(c.AssignedPorts, c.Spec.Ports),
		)
	}
	return tw.Flush()
}

func formatPorts(assigned, requested []domain.PortMapping) string {
	ports := assigned
	if len(ports) == 0 {
		ports = requested
	}
	if len(ports) == 0 {
		return "-"
	}
	parts := make([]string, 0, len(ports))
	for _, raw := range ports {
		p := raw.Normalized()
		if p.HostPort > 0 {
			parts = append(parts, fmt.Sprintf("%d->%d/%s", p.HostPort, p.ContainerPort, p.Protocol))
		} else {
			parts = append(parts, fmt.Sprintf("dyn->%d/%s", p.ContainerPort, p.Protocol))
		}
	}
	return strings.Join(parts, ",")
}

// buildProbeSpec 校验同一探针槽位（liveness/readiness）的 HTTP/TCP/Exec 互斥性与公共时间阈值参数。
func buildProbeSpec(
	slot string,
	httpArg, tcpArg, cmdArg string,
	initialDelay, period, timeout time.Duration,
	failureThreshold, successThreshold int,
) (*domain.ProbeSpec, error) {
	if initialDelay < 0 {
		return nil, fmt.Errorf("invalid -probe-initial-delay %v (must be >= 0)", initialDelay)
	}
	if period < 0 {
		return nil, fmt.Errorf("invalid -probe-period %v (must be >= 0)", period)
	}
	if timeout < 0 {
		return nil, fmt.Errorf("invalid -probe-timeout %v (must be >= 0)", timeout)
	}
	if failureThreshold < 0 || int64(failureThreshold) > math.MaxInt32 {
		return nil, fmt.Errorf("invalid -probe-failure-threshold %d (must be in [0, %d])", failureThreshold, math.MaxInt32)
	}
	if successThreshold < 0 || int64(successThreshold) > math.MaxInt32 {
		return nil, fmt.Errorf("invalid -probe-success-threshold %d (must be in [0, %d])", successThreshold, math.MaxInt32)
	}

	httpTrim := strings.TrimSpace(httpArg)
	tcpTrim := strings.TrimSpace(tcpArg)
	cmdTrim := strings.TrimSpace(cmdArg)
	setCount := 0
	if httpTrim != "" {
		setCount++
	}
	if tcpTrim != "" {
		setCount++
	}
	if cmdTrim != "" {
		setCount++
	}
	if setCount == 0 {
		return nil, nil
	}
	if setCount > 1 {
		return nil, fmt.Errorf("%s probe flags (-%s-http, -%s-tcp, -%s-cmd) are mutually exclusive", slot, slot, slot, slot)
	}

	spec := &domain.ProbeSpec{
		InitialDelay:     initialDelay,
		Period:           period,
		Timeout:          timeout,
		FailureThreshold: int32(failureThreshold),
		SuccessThreshold: int32(successThreshold),
	}
	switch {
	case httpTrim != "":
		port, path, err := parseHTTPProbeArg(httpTrim)
		if err != nil {
			return nil, fmt.Errorf("parse -%s-http: %w", slot, err)
		}
		spec.Type = domain.ProbeHTTP
		spec.Port = port
		spec.Path = path
	case tcpTrim != "":
		port, err := parseTCPProbeArg(tcpTrim)
		if err != nil {
			return nil, fmt.Errorf("parse -%s-tcp: %w", slot, err)
		}
		spec.Type = domain.ProbeTCP
		spec.Port = port
	default:
		cmdSlice, err := splitCommand(cmdTrim)
		if err != nil {
			return nil, fmt.Errorf("parse -%s-cmd: %w", slot, err)
		}
		if len(cmdSlice) == 0 || strings.TrimSpace(cmdSlice[0]) == "" {
			return nil, fmt.Errorf("-%s-cmd must not be empty", slot)
		}
		spec.Type = domain.ProbeExec
		spec.Command = cmdSlice
	}
	return spec, nil
}

// parseHTTPProbeArg 支持 :8080/healthz、8080/healthz、:8080 与 8080 四种简写，
// 拒绝带 URL scheme（如 http://）或主机前缀的地址，保持与容器内目标端口契约一致。
func parseHTTPProbeArg(raw string) (int32, string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, "", errors.New("probe address must not be empty")
	}
	if strings.Contains(s, "://") {
		return 0, "", fmt.Errorf("URL scheme is not allowed in %q (expected [:port][/path])", raw)
	}
	portPart, pathPart, hasSlash := strings.Cut(s, "/")
	port, err := parseProbePort(portPart)
	if err != nil {
		return 0, "", fmt.Errorf("invalid port in %q: %w", raw, err)
	}
	path := "/"
	if hasSlash && pathPart != "" {
		path = "/" + pathPart
	}
	return port, path, nil
}

// parseTCPProbeArg 解析 :8080 或 8080 格式的 TCP 探针端口，拒绝 scheme 与路径后缀。
func parseTCPProbeArg(raw string) (int32, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, errors.New("probe port must not be empty")
	}
	if strings.Contains(s, "://") {
		return 0, fmt.Errorf("URL scheme is not allowed in %q (expected [:port])", raw)
	}
	if strings.Contains(s, "/") {
		return 0, fmt.Errorf("path is not allowed in TCP probe %q (expected [:port])", raw)
	}
	port, err := parseProbePort(s)
	if err != nil {
		return 0, fmt.Errorf("invalid port in %q: %w", raw, err)
	}
	return port, nil
}

func parseProbePort(raw string) (int32, error) {
	s := strings.TrimSpace(raw)
	s = strings.TrimPrefix(s, ":")
	if s == "" || strings.Contains(s, ":") {
		return 0, errors.New("expected numeric port in [1, 65535]")
	}
	port, err := strconv.Atoi(s)
	if err != nil {
		return 0, err
	}
	if port < 1 || port > 65535 {
		return 0, fmt.Errorf("port %d out of range [1, 65535]", port)
	}
	return int32(port), nil
}

// parseEnvFlags 按单条 -env 参数解析 K=V，不做逗号切分以保留环境变量值中的合法逗号。
func parseEnvFlags(rawFlags []string) (map[string]string, error) {
	if len(rawFlags) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(rawFlags))
	for _, item := range rawFlags {
		k, v, ok := strings.Cut(item, "=")
		k = strings.TrimSpace(k)
		if !ok || k == "" {
			return nil, fmt.Errorf("invalid key=value %q", item)
		}
		out[k] = v
	}
	return out, nil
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

// parseVolumes 按单条 -volume 参数逐项解析（不做逗号切分，避免破坏含逗号的路径）。
func parseVolumes(rawFlags []string) ([]domain.VolumeMount, error) {
	if len(rawFlags) == 0 {
		return nil, nil
	}
	out := make([]domain.VolumeMount, 0, len(rawFlags))
	for _, raw := range rawFlags {
		vm, err := parseVolumeFlag(raw)
		if err != nil {
			return nil, fmt.Errorf("parse -volume: %w", err)
		}
		out = append(out, vm)
	}
	return out, nil
}

// parseVolumeFlag 解析单条卷挂载参数：
//   - 命名卷: vol-name:/container/path[:ro|rw]
//   - Bind 挂载: /host/path:/container/path:bind[:ro|rw]
//
// 保留源/目标路径原始字符串交由 domain.ValidateContainerSpec 按原始段拦截 ".." 穿越；
// 对绝对宿主机路径省略 ":bind" 或使用相对路径声明 ":bind" 的歧义输入立即报错。
func parseVolumeFlag(raw string) (domain.VolumeMount, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return domain.VolumeMount{}, errors.New("volume spec must not be empty")
	}
	parts := strings.Split(s, ":")
	if len(parts) < 2 || len(parts) > 4 {
		return domain.VolumeMount{}, fmt.Errorf("invalid volume %q (expected name:/target[:ro|rw] or /host:/target:bind[:ro|rw])", raw)
	}
	first := parts[0]
	target := parts[1]
	if strings.TrimSpace(first) == "" || strings.TrimSpace(target) == "" {
		return domain.VolumeMount{}, fmt.Errorf("invalid volume %q: source/name and target must not be empty", raw)
	}

	if strings.HasPrefix(first, "/") {
		// 宿主机绝对路径必须显式声明 ":bind"，防止与命名卷简写产生歧义。
		if len(parts) < 3 || strings.ToLower(strings.TrimSpace(parts[2])) != string(domain.VolumeTypeBind) {
			return domain.VolumeMount{}, fmt.Errorf("invalid bind volume %q: absolute host path requires ':bind' marker", raw)
		}
		readOnly := false
		if len(parts) == 4 {
			var err error
			readOnly, err = parseVolumeMode(parts[3], raw)
			if err != nil {
				return domain.VolumeMount{}, err
			}
		}
		return domain.VolumeMount{
			Type:     domain.VolumeTypeBind,
			Source:   first,
			Target:   target,
			ReadOnly: readOnly,
		}, nil
	}

	if len(parts) > 3 {
		return domain.VolumeMount{}, fmt.Errorf("invalid volume %q: bind source must be an absolute path", raw)
	}
	readOnly := false
	if len(parts) == 3 {
		if strings.ToLower(strings.TrimSpace(parts[2])) == string(domain.VolumeTypeBind) {
			return domain.VolumeMount{}, fmt.Errorf("invalid bind volume %q: host source must be an absolute path", raw)
		}
		var err error
		readOnly, err = parseVolumeMode(parts[2], raw)
		if err != nil {
			return domain.VolumeMount{}, err
		}
	}
	return domain.VolumeMount{
		Type:     domain.VolumeTypeVolume,
		Name:     first,
		Target:   target,
		ReadOnly: readOnly,
	}, nil
}

func parseVolumeMode(modeRaw, fullRaw string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(modeRaw)) {
	case "ro":
		return true, nil
	case "rw":
		return false, nil
	default:
		return false, fmt.Errorf("invalid volume mode %q in %q (supported: ro, rw)", modeRaw, fullRaw)
	}
}

func copyNonEmptyTrimmed(flagName string, rawFlags []string) ([]string, error) {
	if len(rawFlags) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(rawFlags))
	for _, raw := range rawFlags {
		v := strings.TrimSpace(raw)
		if v == "" {
			return nil, fmt.Errorf("-%s value must not be empty", flagName)
		}
		out = append(out, v)
	}
	return out, nil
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
