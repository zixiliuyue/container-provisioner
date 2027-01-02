package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strconv"
	"strings"
	"text/tabwriter"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

const svcUsage = "usage: railctl svc <create|get|list|update|delete|endpoints> [flags/args]"

// cmdSvc 分发四层 Service 与 Endpoints 管理子命令（create/get/list/update/delete/endpoints）。
func cmdSvc(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		fmt.Fprintln(stderr, svcUsage)
		return errors.New("missing svc subcommand")
	}
	sub := args[0]
	subArgs := args[1:]
	switch sub {
	case "-h", "--help", "-help":
		fmt.Fprintln(stderr, svcUsage)
		return flag.ErrHelp
	case "create":
		return cmdSvcCreate(ctx, dial, subArgs, stdout, stderr)
	case "get":
		return cmdSvcGet(ctx, dial, subArgs, stdout, stderr)
	case "list":
		return cmdSvcList(ctx, dial, subArgs, stdout, stderr)
	case "update":
		return cmdSvcUpdate(ctx, dial, subArgs, stdout, stderr)
	case "delete":
		return cmdSvcDelete(ctx, dial, subArgs, stdout, stderr)
	case "endpoints":
		return cmdSvcEndpoints(ctx, dial, subArgs, stdout, stderr)
	default:
		fmt.Fprintln(stderr, svcUsage)
		return fmt.Errorf("unknown svc subcommand %q", sub)
	}
}

func cmdSvcCreate(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	const usage = "usage: railctl svc create [-n/-namespace ns] -name <svc> -port <[name:]port[:targetPort][/tcp|udp]> [-selector <k=v>] [-cluster-ip <ip|None>] [-session-affinity <None|ClientIP>] [-idempotency-key <key>] [-output json|table]"
	fs := flag.NewFlagSet("svc create", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		ns        string
		portsRaw  multiStringFlag
		selectors multiStringFlag
	)
	registerNamespaceFlag(fs, &ns)
	nameFlag := fs.String("name", "", "Service 名称（必填，DNS-1123 标签）")
	fs.Var(&portsRaw, "port", "服务端口映射，支持 [name:]port[:targetPort][/tcp|udp]（可重复或逗号分隔，必填）")
	fs.Var(&selectors, "selector", "后端容器标签选择器，格式 k=v（可重复或逗号分隔，留空表示无选择器服务）")
	clusterIP := fs.String("cluster-ip", "", "可选 ClusterIP（留空自动分配，传入 None 创建 Headless Service）")
	sessionAffinity := fs.String("session-affinity", "", "会话亲和性: None 或 ClientIP（留空默认为 None）")
	idempotencyKey := fs.String("idempotency-key", "", "请求幂等键（未传自动生成 UUIDv4；禁止使用 dep:/ns:/svc: 保留前缀）")
	output := fs.String("output", "json", "输出格式: json 或 table")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New(usage)
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	validNS, err := validateOptionalNamespace(ns)
	if err != nil {
		return err
	}
	if strings.TrimSpace(*nameFlag) == "" {
		return errors.New("-name is required")
	}
	if len(portsRaw) == 0 {
		return errors.New("at least one -port is required")
	}
	ports, err := parseServicePorts(portsRaw)
	if err != nil {
		return fmt.Errorf("parse -port: %w", err)
	}
	selector, err := parseServiceSelector(selectors)
	if err != nil {
		return fmt.Errorf("parse -selector: %w", err)
	}
	idemKey := strings.TrimSpace(*idempotencyKey)
	if isReservedCLIIdempotencyPrefix(idemKey) {
		return errors.New("idempotency_key must not start with reserved prefix \"dep:\", \"ns:\" or \"svc:\"")
	}

	// 直接携带原始 *nameFlag、*clusterIP 与 *sessionAffinity 进入领域校验，
	// 防止首尾空白或非法值在归一化阶段被静默修补而绕过 fail-closed 预校验。
	rawSvc := domain.ServiceRecord{
		Namespace:       validNS,
		Name:            *nameFlag,
		ClusterIP:       *clusterIP,
		Ports:           ports,
		Selector:        selector,
		SessionAffinity: *sessionAffinity,
	}
	if err := domain.ValidateServiceRecord(rawSvc); err != nil {
		return err
	}
	normSvc := domain.NormalizeServiceRecord(rawSvc)

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		resolvedKey := idemKey
		if resolvedKey == "" {
			var genErr error
			resolvedKey, genErr = newUUIDv4()
			if genErr != nil {
				return genErr
			}
		}
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		// 保留 validNS 原样（未传时为 ""），由服务端统一按 default 归一化；
		// 幂等键非空，LeaderPool.CreateService 会自动在 Unavailable 切主时安全重试。
		resp, err := pool.CreateService(rpcCtx, &apiv1.CreateServiceReq{
			IdempotencyKey:  resolvedKey,
			Namespace:       validNS,
			Name:            normSvc.Name,
			ClusterIP:       normSvc.ClusterIP,
			Ports:           normSvc.Ports,
			Selector:        normSvc.Selector,
			SessionAffinity: normSvc.SessionAffinity,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderServicesTable(stdout, []domain.ServiceRecord{resp.Service})
		}
		return printJSON(stdout, resp.Service)
	})
}

func cmdSvcGet(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("svc get", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	output := fs.String("output", "json", "输出格式: json 或 table")

	target, err := parseSubcommandWithID(fs, args, "usage: railctl svc get [-n/-namespace ns] [-output json|table] <service-id-or-name>")
	if err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	validNS, err := validateOptionalNamespace(ns)
	if err != nil {
		return err
	}
	trimmedTarget := strings.TrimSpace(target)
	if trimmedTarget == "" {
		return errors.New("service id or name must not be empty")
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.GetService(rpcCtx, &apiv1.GetServiceReq{
			Namespace: validNS,
			ID:        trimmedTarget,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderServicesTable(stdout, []domain.ServiceRecord{resp.Service})
		}
		return printJSON(stdout, resp.Service)
	})
}

func cmdSvcList(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("svc list", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	output := fs.String("output", "json", "输出格式: json 或 table")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 0 {
		return errors.New("usage: railctl svc list [-n/-namespace ns] [-output json|table]")
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	validNS, err := validateOptionalNamespace(ns)
	if err != nil {
		return err
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.ListServices(rpcCtx, &apiv1.ListServicesReq{Namespace: validNS})
		if err != nil {
			return err
		}
		// 统一将 nil 切片转为 []，确保 -output json 始终返回 JSON 数组而非 null。
		items := resp.Services
		if items == nil {
			items = []domain.ServiceRecord{}
		}
		if format == "table" {
			return renderServicesTable(stdout, items)
		}
		return printJSON(stdout, items)
	})
}

func cmdSvcUpdate(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	const usage = "usage: railctl svc update [-n/-namespace ns] [-port <[name:]port[:targetPort][/tcp|udp]>] [-selector <k=v>] [-session-affinity <None|ClientIP>] [-expected-version N] [-output json|table] <service-id-or-name>"
	fs := flag.NewFlagSet("svc update", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		ns        string
		portsRaw  multiStringFlag
		selectors multiStringFlag
	)
	registerNamespaceFlag(fs, &ns)
	fs.Var(&portsRaw, "port", "替换全部服务端口映射，支持 [name:]port[:targetPort][/tcp|udp]（可重复或逗号分隔）")
	fs.Var(&selectors, "selector", "替换非空标签选择器，格式 k=v（当前 api/v1 JSON omitempty 不支持清空选择器）")
	sessionAffinity := fs.String("session-affinity", "", "会话亲和性: None 或 ClientIP")
	expectedVersion := fs.Uint64("expected-version", 0, "可选 CAS 期望版本号（>0 时启用并发保护与安全切主重试）")
	output := fs.String("output", "json", "输出格式: json 或 table")

	target, err := parseSubcommandWithID(fs, args, usage)
	if err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	validNS, err := validateOptionalNamespace(ns)
	if err != nil {
		return err
	}
	trimmedTarget := strings.TrimSpace(target)
	if trimmedTarget == "" {
		return errors.New("service id or name must not be empty")
	}

	visited := collectVisitedFlags(fs)
	if !hasAnyVisited(visited, "port", "selector", "session-affinity") {
		return errors.New("at least one of -port, -selector, or -session-affinity is required")
	}

	req := &apiv1.UpdateServiceReq{
		Namespace:       validNS,
		ID:              trimmedTarget,
		ExpectedVersion: *expectedVersion,
	}
	if visited["port"] {
		ports, err := parseServicePorts(portsRaw)
		if err != nil {
			return fmt.Errorf("parse -port: %w", err)
		}
		if err := validateServicePortsOnly(ports); err != nil {
			return err
		}
		req.Ports = ports
	}
	if visited["selector"] {
		selector, err := parseServiceSelector(selectors)
		if err != nil {
			return fmt.Errorf("parse -selector: %w", err)
		}
		// api/v1.UpdateServiceReq.Selector 当前带有 json:"selector,omitempty"，
		// Go encoding/json 会省略非 nil 空 map {}，导致清空语义经 gRPC 传输后退化为静默 no-op；
		// 在协议层去掉 omitempty 前于拨号前显式拒绝空选择器更新。
		if len(selector) == 0 {
			return errors.New("clearing -selector is not supported while api/v1.UpdateServiceReq.Selector uses json omitempty; provide at least one k=v pair")
		}
		req.Selector = selector
	}
	if visited["session-affinity"] {
		// 服务端对空 SessionAffinity 视作未修改，此处显式拒绝空串与非法枚举避免静默 no-op 误导调用方。
		if *sessionAffinity != domain.SessionAffinityNone && *sessionAffinity != domain.SessionAffinityClientIP {
			return fmt.Errorf("service.session_affinity %q must be %q or %q", *sessionAffinity, domain.SessionAffinityNone, domain.SessionAffinityClientIP)
		}
		req.SessionAffinity = *sessionAffinity
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		// 复用 LeaderPool.UpdateService：仅在 ExpectedVersion > 0 时允许 Unavailable 切主重试。
		resp, err := pool.UpdateService(rpcCtx, req)
		if err != nil {
			return err
		}
		if format == "table" {
			return renderServicesTable(stdout, []domain.ServiceRecord{resp.Service})
		}
		return printJSON(stdout, resp.Service)
	})
}

func cmdSvcDelete(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("svc delete", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	output := fs.String("output", "json", "输出格式: json 或 table")

	target, err := parseSubcommandWithID(fs, args, "usage: railctl svc delete [-n/-namespace ns] [-output json|table] <service-id-or-name>")
	if err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	validNS, err := validateOptionalNamespace(ns)
	if err != nil {
		return err
	}
	trimmedTarget := strings.TrimSpace(target)
	if trimmedTarget == "" {
		return errors.New("service id or name must not be empty")
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		// 直接复用既有 LeaderPool.DeleteService 封装（与 deploy/ns delete 一致）；
		// 服务端 DeleteService 仅幂等置位 Deleting=true，因此在 Unavailable 下切主重试是安全的。
		resp, err := pool.DeleteService(rpcCtx, &apiv1.DeleteServiceReq{
			Namespace: validNS,
			ID:        trimmedTarget,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderServicesTable(stdout, []domain.ServiceRecord{resp.Service})
		}
		return printJSON(stdout, resp.Service)
	})
}

func cmdSvcEndpoints(ctx context.Context, dial poolDialer, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("svc endpoints", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var ns string
	registerNamespaceFlag(fs, &ns)
	output := fs.String("output", "json", "输出格式: json 或 table")

	target, err := parseSubcommandWithID(fs, args, "usage: railctl svc endpoints [-n/-namespace ns] [-output json|table] <service-id-or-name>")
	if err != nil {
		return err
	}
	format, err := validateOutputFormat(*output)
	if err != nil {
		return err
	}
	validNS, err := validateOptionalNamespace(ns)
	if err != nil {
		return err
	}
	trimmedTarget := strings.TrimSpace(target)
	if trimmedTarget == "" {
		return errors.New("service id or name must not be empty")
	}

	return withControlPlanePool(dial, func(pool *apiv1.LeaderPool) error {
		rpcCtx, cancel := context.WithTimeout(ctx, defaultRPCTimeout)
		defer cancel()
		resp, err := pool.GetEndpoints(rpcCtx, &apiv1.GetEndpointsReq{
			Namespace: validNS,
			ServiceID: trimmedTarget,
		})
		if err != nil {
			return err
		}
		if format == "table" {
			return renderEndpointsTable(stdout, resp.Endpoints)
		}
		return printJSON(stdout, resp.Endpoints)
	})
}

// validateOptionalNamespace 允许未传入或显式空串原样透传服务端归一化，
// 但一旦传入非空值（包括纯空白或首尾空白），立即执行 DNS-1123 标签校验避免静默回退 default。
func validateOptionalNamespace(raw string) (string, error) {
	if raw == "" {
		return "", nil
	}
	if err := domain.ValidateNamespaceName(raw); err != nil {
		return "", fmt.Errorf("invalid namespace: %w", err)
	}
	return raw, nil
}

// isReservedCLIIdempotencyPrefix 与控制面保持一致，拨号前即拒绝 "dep:"/"ns:"/"svc:" 内部幂等分桶前缀。
func isReservedCLIIdempotencyPrefix(key string) bool {
	return strings.HasPrefix(key, "dep:") ||
		strings.HasPrefix(key, "ns:") ||
		strings.HasPrefix(key, "svc:")
}

// parseServicePorts 解析可重复及逗号分隔的 [name:]port[:targetPort][/tcp|udp] 端口规格。
// 与容器 -port 解析不同，Service 端口严禁空项（如 ""、"80,"、",80"），且支持可选命名前缀与目标端口。
func parseServicePorts(rawFlags []string) ([]domain.ServicePort, error) {
	out := make([]domain.ServicePort, 0, len(rawFlags))
	for _, group := range rawFlags {
		for _, item := range strings.Split(group, ",") {
			spec := strings.TrimSpace(item)
			if spec == "" {
				return nil, fmt.Errorf("empty port spec in %q", group)
			}
			proto := "tcp"
			if strings.Count(spec, "/") > 1 {
				return nil, fmt.Errorf("invalid port spec %q (too many '/' separators)", item)
			}
			if idx := strings.IndexByte(spec, '/'); idx >= 0 {
				proto = strings.ToLower(strings.TrimSpace(spec[idx+1:]))
				spec = strings.TrimSpace(spec[:idx])
				if proto != "tcp" && proto != "udp" {
					return nil, fmt.Errorf("invalid protocol %q in port spec %q (supported: tcp, udp)", proto, item)
				}
			}
			parts := strings.Split(spec, ":")
			var (
				portName   string
				portNum    int32
				targetPort int32
				err        error
			)
			switch len(parts) {
			case 1:
				portNum, err = parseServicePortNumber(parts[0], "service port", item)
				if err != nil {
					return nil, err
				}
				targetPort = portNum
			case 2:
				// 首段可解析为整数时视作 port:targetPort（涵盖 "-1:80" 以便报端口越界），否则视作 name:port。
				if _, convErr := strconv.Atoi(strings.TrimSpace(parts[0])); convErr == nil {
					portNum, err = parseServicePortNumber(parts[0], "service port", item)
					if err != nil {
						return nil, err
					}
					targetPort, err = parseServicePortNumber(parts[1], "target port", item)
					if err != nil {
						return nil, err
					}
				} else {
					portName = parts[0]
					if strings.TrimSpace(portName) == "" {
						return nil, fmt.Errorf("invalid port spec %q (port name or number must not be empty)", item)
					}
					portNum, err = parseServicePortNumber(parts[1], "service port", item)
					if err != nil {
						return nil, err
					}
					targetPort = portNum
				}
			case 3:
				portName = parts[0]
				if strings.TrimSpace(portName) == "" {
					return nil, fmt.Errorf("invalid port spec %q (port name must not be empty)", item)
				}
				portNum, err = parseServicePortNumber(parts[1], "service port", item)
				if err != nil {
					return nil, err
				}
				targetPort, err = parseServicePortNumber(parts[2], "target port", item)
				if err != nil {
					return nil, err
				}
			default:
				return nil, fmt.Errorf("invalid port spec %q (expected [name:]port[:targetPort][/tcp|udp])", item)
			}
			out = append(out, domain.ServicePort{
				Name:       portName,
				Protocol:   proto,
				Port:       portNum,
				TargetPort: targetPort,
			})
		}
	}
	return out, nil
}

func parseServicePortNumber(raw, field, fullSpec string) (int32, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, fmt.Errorf("invalid %s in %q: value must not be empty", field, fullSpec)
	}
	v, err := strconv.Atoi(s)
	if err != nil {
		return 0, fmt.Errorf("invalid %s in %q: %w", field, fullSpec, err)
	}
	if v < 1 || v > 65535 {
		return 0, fmt.Errorf("%s %d out of range [1, 65535] in %q", field, v, fullSpec)
	}
	return int32(v), nil
}

// validateServicePortsOnly 借用 domain.ValidateServiceRecord 校验端口集合的唯一性与 DNS-1123 命名约束，
// 避免在 svc update 仅修改端口时重复维护一套领域校验逻辑。
func validateServicePortsOnly(ports []domain.ServicePort) error {
	return domain.ValidateServiceRecord(domain.ServiceRecord{
		Name:  "svc",
		Ports: ports,
	})
}

// parseServiceSelector 复用 parseKVList 并补充键名字符校验，保证 svc update 拨号前即拦截非法选择器键。
func parseServiceSelector(rawFlags []string) (map[string]string, error) {
	sel, err := parseKVList(rawFlags)
	if err != nil {
		return nil, err
	}
	for k := range sel {
		if err := validateCLIKey(k, "selector"); err != nil {
			return nil, err
		}
	}
	return sel, nil
}

func renderServicesTable(w io.Writer, items []domain.ServiceRecord) error {
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tNAMESPACE\tNAME\tCLUSTER_IP\tPORTS\tAFFINITY\tSELECTOR\tSTATE\tVERSION")
	for _, svc := range items {
		cip := svc.ClusterIP
		if cip == "" {
			cip = "-"
		}
		affinity := svc.SessionAffinity
		if affinity == "" {
			affinity = domain.SessionAffinityNone
		}
		state := "Active"
		if svc.Deleting {
			state = "Deleting"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%d\n",
			svc.ID,
			domain.NormalizeNamespace(svc.Namespace),
			svc.Name,
			cip,
			formatServicePorts(svc.Ports),
			affinity,
			formatLabels(svc.Selector),
			state,
			svc.Version,
		)
	}
	return tw.Flush()
}

func formatServicePorts(ports []domain.ServicePort) string {
	if len(ports) == 0 {
		return "-"
	}
	parts := make([]string, 0, len(ports))
	for _, p := range ports {
		proto := strings.ToLower(strings.TrimSpace(p.Protocol))
		if proto == "" {
			proto = "tcp"
		}
		target := p.TargetPort
		if target == 0 {
			target = p.Port
		}
		entry := fmt.Sprintf("%d->%d/%s", p.Port, target, proto)
		if p.Name != "" {
			entry = p.Name + ":" + entry
		}
		parts = append(parts, entry)
	}
	return strings.Join(parts, ",")
}

func renderEndpointsTable(w io.Writer, ep domain.EndpointsRecord) error {
	fmt.Fprintf(w, "SERVICE_ID: %s  NAMESPACE: %s  NAME: %s  VERSION: %d  READY: %d  NOT_READY: %d\n",
		ep.ServiceID,
		domain.NormalizeNamespace(ep.Namespace),
		ep.Name,
		ep.Version,
		len(ep.ReadyAddresses),
		len(ep.NotReadyAddresses),
	)
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "STATE\tCONTAINER_ID\tNODE_ID\tPOD_IP\tHOST_ENDPOINT\tTARGET_PORT")
	writeRows := func(state string, addrs []domain.EndpointAddress) {
		for _, a := range addrs {
			podIP := a.PodIP
			if podIP == "" {
				podIP = "-"
			}
			targetPort := "-"
			if a.TargetPort > 0 {
				targetPort = strconv.Itoa(int(a.TargetPort))
			}
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n",
				state,
				a.ContainerID,
				a.NodeID,
				podIP,
				formatHostEndpoint(a.HostIP, a.HostPort),
				targetPort,
			)
		}
	}
	writeRows("Ready", ep.ReadyAddresses)
	writeRows("NotReady", ep.NotReadyAddresses)
	return tw.Flush()
}

func formatHostEndpoint(hostIP string, hostPort int32) string {
	if hostIP == "" {
		return "-"
	}
	if hostPort > 0 {
		return fmt.Sprintf("%s:%d", hostIP, hostPort)
	}
	return hostIP
}
