//go:build linux

package linux

import (
	"errors"
	"fmt"
	"net"
	"strings"
	"syscall"

	"github.com/vishvananda/netlink"
)

// netlinkVIPOps 抽象 VIP 地址增删所需的 netlink 原语，便于无特权单测确定性注入。
type netlinkVIPOps interface {
	LinkByName(name string) (netlink.Link, error)
	AddrAdd(link netlink.Link, addr *netlink.Addr) error
	AddrDel(link netlink.Link, addr *netlink.Addr) error
}

type realNetlinkVIPOps struct{}

func (realNetlinkVIPOps) LinkByName(name string) (netlink.Link, error) {
	return netlink.LinkByName(name)
}

func (realNetlinkVIPOps) AddrAdd(link netlink.Link, addr *netlink.Addr) error {
	return netlink.AddrAdd(link, addr)
}

func (realNetlinkVIPOps) AddrDel(link netlink.Link, addr *netlink.Addr) error {
	return netlink.AddrDel(link, addr)
}

// NetlinkVIPManager 通过纯 Go netlink 在宿主机网卡（默认 lo）上幂等挂载与摘除 Service ClusterIP/32。
// 该类型以结构化接口方式满足 agent.VIPIfaceManager，避免 internal/runtime/linux 与 internal/agent 形成循环依赖。
type NetlinkVIPManager struct {
	iface string
	ops   netlinkVIPOps
}

// NewNetlinkVIPManager 构造基于 netlink 的 VIP 管理器；iface 为空时默认回退到 "lo"。
func NewNetlinkVIPManager(iface string) *NetlinkVIPManager {
	name := strings.TrimSpace(iface)
	if name == "" {
		name = "lo"
	}
	return &NetlinkVIPManager{
		iface: name,
		ops:   realNetlinkVIPOps{},
	}
}

// EnsureVIP 在目标网卡上幂等挂载 <clusterIP>/32；地址已存在（EEXIST）时视为成功。
func (m *NetlinkVIPManager) EnsureVIP(clusterIP string) error {
	ipNet, err := parseClusterVIPAddr(clusterIP)
	if err != nil {
		return err
	}
	link, err := m.ops.LinkByName(m.iface)
	if err != nil {
		return fmt.Errorf("lookup vip interface %s: %w", m.iface, err)
	}
	addr := &netlink.Addr{IPNet: ipNet}
	if err := m.ops.AddrAdd(link, addr); err != nil && !errors.Is(err, syscall.EEXIST) {
		return fmt.Errorf("add vip %s on %s: %w", ipNet.String(), m.iface, err)
	}
	return nil
}

// RemoveVIP 从目标网卡幂等摘除 <clusterIP>/32；地址不存在（EADDRNOTAVAIL/ENOENT）时视为成功。
func (m *NetlinkVIPManager) RemoveVIP(clusterIP string) error {
	ipNet, err := parseClusterVIPAddr(clusterIP)
	if err != nil {
		return err
	}
	link, err := m.ops.LinkByName(m.iface)
	if err != nil {
		return fmt.Errorf("lookup vip interface %s: %w", m.iface, err)
	}
	addr := &netlink.Addr{IPNet: ipNet}
	if err := m.ops.AddrDel(link, addr); err != nil && !errors.Is(err, syscall.EADDRNOTAVAIL) && !errors.Is(err, syscall.ENOENT) {
		return fmt.Errorf("delete vip %s on %s: %w", ipNet.String(), m.iface, err)
	}
	return nil
}

// parseClusterVIPAddr 严格校验 IPv4 字面量并构造 /32 网段，拒绝空串、空白、CIDR 与 IPv6。
func parseClusterVIPAddr(clusterIP string) (*net.IPNet, error) {
	ip4 := net.ParseIP(clusterIP).To4()
	if ip4 == nil {
		return nil, fmt.Errorf("invalid IPv4 ClusterIP %q", clusterIP)
	}
	return &net.IPNet{
		IP:   ip4,
		Mask: net.CIDRMask(32, 32),
	}, nil
}
