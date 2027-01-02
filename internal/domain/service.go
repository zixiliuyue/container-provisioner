package domain

import (
	"errors"
	"fmt"
	"net"
	"strings"
	"time"
)

const (
	// DefaultServiceCIDR 为服务虚拟 IP（ClusterIP）的默认分配网段，与集群容器默认网段隔离。
	DefaultServiceCIDR = "10.96.0.0/16"

	// ClusterIPNone 显式声明 Headless Service，控制面不分配 ClusterIP，DNS 直接解析全部就绪后端。
	ClusterIPNone = "None"

	// SessionAffinityNone 表示默认按后端集合均衡转发，不绑定客户端源 IP。
	SessionAffinityNone = "None"

	// SessionAffinityClientIP 表示按源 IP 保持会话粘滞性，避免有状态连接在多次请求间漂移。
	SessionAffinityClientIP = "ClientIP"

	// ClusterDomain 定义集群内服务 DNS 的默认根域名后缀。
	ClusterDomain = "cluster.local"
)

// ServicePort 定义单个 Service 暴露的服务端口与容器目标端口映射关系。
// Name 在非空时需满足 DNS-1123 标签且在同一 Service 内唯一，以便后续 SRV DNS 与命名端口解析。
type ServicePort struct {
	Name       string `json:"name,omitempty"`
	Protocol   string `json:"protocol,omitempty"`
	Port       int32  `json:"port"`
	TargetPort int32  `json:"target_port"`
}

// ServiceRecord 表示控制面持久化的四层服务发现与负载均衡声明记录。
// Selector 为空时仅保留手工 Endpoints/Headless 语义，绝不自动选中集群内全部容器。
type ServiceRecord struct {
	ID              string            `json:"id"`
	Namespace       string            `json:"namespace,omitempty"`
	Name            string            `json:"name"`
	ClusterIP       string            `json:"cluster_ip,omitempty"`
	Ports           []ServicePort     `json:"ports"`
	Selector        map[string]string `json:"selector,omitempty"`
	SessionAffinity string            `json:"session_affinity,omitempty"`
	Deleting        bool              `json:"deleting,omitempty"`
	Version         uint64            `json:"version"`
	CreatedAt       time.Time         `json:"created_at"`
	UpdatedAt       time.Time         `json:"updated_at"`
}

// EndpointAddress 描述单个后端容器在某节点上的可达端点快照（同时记录容器 IP 与宿主机映射端口）。
// 将 PodIP 与 HostIP/HostPort 分开保留，便于跨节点转发与主机网络/端口转发模式无缝兼容。
type EndpointAddress struct {
	ContainerID string `json:"container_id"`
	NodeID      string `json:"node_id"`
	PodIP       string `json:"pod_ip,omitempty"`
	HostIP      string `json:"host_ip,omitempty"`
	HostPort    int32  `json:"host_port,omitempty"`
	TargetPort  int32  `json:"target_port,omitempty"`
	// Hostname 用于 Headless Service 派生 <hostname>.<svc>.<ns>.svc.<domain> 记录；omitempty 保持历史 JSON 兼容。
	Hostname string `json:"hostname,omitempty"`
}

// EndpointsRecord 持久化某一 Service 当前计算出的就绪与未就绪后端地址集合。
// 由控制面根据容器生命周期、就绪状态与选择器匹配对账更新，供节点数据面与 DNS 消费。
type EndpointsRecord struct {
	ServiceID         string            `json:"service_id"`
	Namespace         string            `json:"namespace,omitempty"`
	Name              string            `json:"name"`
	ReadyAddresses    []EndpointAddress `json:"ready_addresses"`
	NotReadyAddresses []EndpointAddress `json:"not_ready_addresses"`
	Version           uint64            `json:"version"`
	UpdatedAt         time.Time         `json:"updated_at"`
}

// ValidateServiceCIDR 校验并解析服务 ClusterIP 网段。
// 仅接受纯 IPv4 CIDR，且前缀长度必须在 [8, 29] 之间：排除 .0 网络地址、.1 网关/保留地址及广播地址后，
// /29 至少还保留可用主机偏移量，避免过小网段在初始化分配器时即无可用 ClusterIP。
func ValidateServiceCIDR(cidr string) (*net.IPNet, error) {
	trimmed := strings.TrimSpace(cidr)
	if trimmed == "" {
		return nil, errors.New("service cidr must not be empty")
	}
	if strings.Contains(trimmed, ":") {
		return nil, fmt.Errorf("service cidr %q must be IPv4, not IPv6", cidr)
	}
	ip, ipNet, err := net.ParseCIDR(trimmed)
	if err != nil {
		return nil, fmt.Errorf("invalid service cidr %q: %w", cidr, err)
	}
	if ip == nil || ipNet == nil || ip.To4() == nil || ipNet.IP.To4() == nil {
		return nil, fmt.Errorf("service cidr %q must be IPv4", cidr)
	}
	ones, bits := ipNet.Mask.Size()
	if bits != 32 {
		return nil, fmt.Errorf("service cidr %q must have 32-bit IPv4 mask, got %d", cidr, bits)
	}
	if ones < 8 || ones > 29 {
		return nil, fmt.Errorf("service cidr %q prefix /%d out of allowed range [8, 29]", cidr, ones)
	}
	ipNet.IP = ipNet.IP.To4()
	return ipNet, nil
}

// NormalizeServiceRecord 返回字段已规整并深拷贝的 ServiceRecord 副本，不会修改调用方切片或映射。
// 注意：空 TargetPort 仅在 Port > 0 时回填为 Port，防止非法负 Port 被静默传播到 TargetPort。
func NormalizeServiceRecord(svc ServiceRecord) ServiceRecord {
	out := CloneServiceRecord(svc)
	out.ID = strings.TrimSpace(svc.ID)
	out.Namespace = NormalizeNamespace(svc.Namespace)
	out.Name = strings.TrimSpace(svc.Name)
	out.ClusterIP = strings.TrimSpace(svc.ClusterIP)
	out.SessionAffinity = strings.TrimSpace(svc.SessionAffinity)
	if out.SessionAffinity == "" {
		out.SessionAffinity = SessionAffinityNone
	}
	if len(out.Ports) > 0 {
		for i, p := range out.Ports {
			proto := strings.ToLower(strings.TrimSpace(p.Protocol))
			if proto == "" {
				proto = "tcp"
			}
			targetPort := p.TargetPort
			if targetPort == 0 && p.Port > 0 {
				targetPort = p.Port
			}
			out.Ports[i] = ServicePort{
				Name:       strings.TrimSpace(p.Name),
				Protocol:   proto,
				Port:       p.Port,
				TargetPort: targetPort,
			}
		}
	}
	return out
}

// ValidateServiceRecord 对 ServiceRecord 执行静态契约校验。
// 在规范化默认值之前直接检查原始 Name、ClusterIP、SessionAffinity 与端口边界，
// 防止空白填充或负值在规范化阶段被静默修补而绕过校验。
func ValidateServiceRecord(svc ServiceRecord) error {
	normNS := NormalizeNamespace(svc.Namespace)
	if err := ValidateNamespaceName(normNS); err != nil {
		return fmt.Errorf("service.namespace: %w", err)
	}
	if err := ValidateNamespaceName(svc.Name); err != nil {
		return fmt.Errorf("service.name: %w", err)
	}

	if err := validateServiceClusterIP(svc.ClusterIP); err != nil {
		return err
	}

	switch svc.SessionAffinity {
	case "", SessionAffinityNone, SessionAffinityClientIP:
	default:
		return fmt.Errorf("service.session_affinity %q must be %q or %q", svc.SessionAffinity, SessionAffinityNone, SessionAffinityClientIP)
	}

	if len(svc.Ports) == 0 {
		return errors.New("service.ports must not be empty")
	}

	type portProtoKey struct {
		port     int32
		protocol string
	}
	seenPortProtos := make(map[portProtoKey]struct{}, len(svc.Ports))
	seenPortNames := make(map[string]struct{}, len(svc.Ports))

	for i, rawPort := range svc.Ports {
		if rawPort.Port <= 0 || rawPort.Port > 65535 {
			return fmt.Errorf("service.ports[%d].port %d out of range [1, 65535]", i, rawPort.Port)
		}
		// TargetPort == 0 合法，在归一化阶段默认等同于 Port；负值或越界值必须直接拒绝。
		if rawPort.TargetPort < 0 || rawPort.TargetPort > 65535 {
			return fmt.Errorf("service.ports[%d].target_port %d out of range [0, 65535]", i, rawPort.TargetPort)
		}
		proto := strings.ToLower(strings.TrimSpace(rawPort.Protocol))
		if proto == "" {
			proto = "tcp"
		}
		if proto != "tcp" && proto != "udp" {
			return fmt.Errorf("service.ports[%d].protocol %q must be tcp or udp", i, rawPort.Protocol)
		}
		key := portProtoKey{port: rawPort.Port, protocol: proto}
		if _, dup := seenPortProtos[key]; dup {
			return fmt.Errorf("service.ports[%d] duplicate port %d/%s", i, rawPort.Port, proto)
		}
		seenPortProtos[key] = struct{}{}

		if rawPort.Name != "" {
			if err := ValidateNamespaceName(rawPort.Name); err != nil {
				return fmt.Errorf("service.ports[%d].name: %w", i, err)
			}
			if _, dup := seenPortNames[rawPort.Name]; dup {
				return fmt.Errorf("service.ports[%d].name %q is duplicated", i, rawPort.Name)
			}
			seenPortNames[rawPort.Name] = struct{}{}
		}
	}

	// 空 Selector 允许用于 Headless 或外部手工维护 Endpoints 的场景，仅当非空时校验标签键合法性。
	if err := validateLabels(svc.Selector); err != nil {
		return fmt.Errorf("service.selector: %w", err)
	}
	return nil
}

func validateServiceClusterIP(clusterIP string) error {
	if clusterIP == "" || clusterIP == ClusterIPNone {
		return nil
	}
	if clusterIP != strings.TrimSpace(clusterIP) {
		return fmt.Errorf("service.cluster_ip %q must not contain leading or trailing whitespace", clusterIP)
	}
	if strings.Contains(clusterIP, ":") {
		return fmt.Errorf("service.cluster_ip %q must be IPv4, not IPv6", clusterIP)
	}
	ip := net.ParseIP(clusterIP)
	if ip == nil {
		return fmt.Errorf("service.cluster_ip %q is not a valid IP address", clusterIP)
	}
	ip4 := ip.To4()
	if ip4 == nil {
		return fmt.Errorf("service.cluster_ip %q must be a valid IPv4 address", clusterIP)
	}
	if ip4.IsUnspecified() || ip4.IsLoopback() || ip4.IsMulticast() || ip4.Equal(net.IPv4bcast) {
		return fmt.Errorf("service.cluster_ip %q is a reserved/non-unicast IPv4 address", clusterIP)
	}
	return nil
}

// MatchServiceSelector 判断容器标签是否完全满足 Service 选择器。
// 安全边界：当 selector 为空时必须返回 false，绝不将无选择器的 Service 误匹配为选中集群全部容器。
func MatchServiceSelector(selector, labels map[string]string) bool {
	if len(selector) == 0 {
		return false
	}
	for k, want := range selector {
		got, ok := labels[k]
		if !ok || got != want {
			return false
		}
	}
	return true
}

// ResolveContainerHostPort 从容器已分配的宿主机端口映射中查找与目标端口及协议匹配的 HostPort。
// 空协议与端口映射一致按 "tcp" 归一化；仅当 HostPort > 0（已分配有效宿主机端口）时返回 true。
func ResolveContainerHostPort(c ContainerRecord, targetPort int32, protocol string) (int32, bool) {
	if targetPort <= 0 {
		return 0, false
	}
	wantProto := strings.ToLower(strings.TrimSpace(protocol))
	if wantProto == "" {
		wantProto = "tcp"
	}
	for _, pm := range c.AssignedPorts {
		norm := pm.Normalized()
		if norm.ContainerPort == targetPort && norm.Protocol == wantProto && norm.HostPort > 0 {
			return norm.HostPort, true
		}
	}
	return 0, false
}

// CloneServiceRecord 返回 ServiceRecord 的深拷贝（隔离 Ports 切片与 Selector 映射），
// 同时保留 nil 与非 nil 空集合的区别以免调用方或序列化结果发生意外语义变化。
func CloneServiceRecord(svc ServiceRecord) ServiceRecord {
	out := svc
	if svc.Ports != nil {
		out.Ports = make([]ServicePort, len(svc.Ports))
		copy(out.Ports, svc.Ports)
	}
	if svc.Selector != nil {
		out.Selector = make(map[string]string, len(svc.Selector))
		for k, v := range svc.Selector {
			out.Selector[k] = v
		}
	}
	return out
}

// CloneEndpointsRecord 返回 EndpointsRecord 的深拷贝（隔离 ReadyAddresses 与 NotReadyAddresses 切片）。
func CloneEndpointsRecord(ep EndpointsRecord) EndpointsRecord {
	out := ep
	if ep.ReadyAddresses != nil {
		out.ReadyAddresses = make([]EndpointAddress, len(ep.ReadyAddresses))
		copy(out.ReadyAddresses, ep.ReadyAddresses)
	}
	if ep.NotReadyAddresses != nil {
		out.NotReadyAddresses = make([]EndpointAddress, len(ep.NotReadyAddresses))
		copy(out.NotReadyAddresses, ep.NotReadyAddresses)
	}
	return out
}
