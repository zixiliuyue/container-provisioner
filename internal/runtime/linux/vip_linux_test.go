//go:build linux

package linux

import (
	"errors"
	"net"
	"reflect"
	"syscall"
	"testing"

	"github.com/vishvananda/netlink"
)

type fakeVIPNetlinkOps struct {
	lookups []string
	added   []netlink.Addr
	deleted []netlink.Addr

	linkErr error
	addErr  error
	delErr  error
}

func (f *fakeVIPNetlinkOps) LinkByName(name string) (netlink.Link, error) {
	f.lookups = append(f.lookups, name)
	if f.linkErr != nil {
		return nil, f.linkErr
	}
	return &netlink.Dummy{LinkAttrs: netlink.LinkAttrs{Name: name, Index: 1}}, nil
}

func (f *fakeVIPNetlinkOps) AddrAdd(_ netlink.Link, addr *netlink.Addr) error {
	if addr != nil {
		f.added = append(f.added, *addr)
	}
	return f.addErr
}

func (f *fakeVIPNetlinkOps) AddrDel(_ netlink.Link, addr *netlink.Addr) error {
	if addr != nil {
		f.deleted = append(f.deleted, *addr)
	}
	return f.delErr
}

func TestNetlinkVIPManager(t *testing.T) {
	// 默认网卡回退到 lo，并挂载 /32 IPv4 地址。
	t.Run("default iface lo and add /32", func(t *testing.T) {
		ops := &fakeVIPNetlinkOps{}
		mgr := NewNetlinkVIPManager("")
		mgr.ops = ops

		if err := mgr.EnsureVIP("10.96.0.10"); err != nil {
			t.Fatalf("EnsureVIP failed: %v", err)
		}
		if !reflect.DeepEqual(ops.lookups, []string{"lo"}) {
			t.Fatalf("lookups = %v, want [lo]", ops.lookups)
		}
		if len(ops.added) != 1 || ops.added[0].IPNet == nil || ops.added[0].IPNet.String() != "10.96.0.10/32" {
			t.Fatalf("added = %+v, want [10.96.0.10/32]", ops.added)
		}
	})

	// EEXIST 必须被幂等忽略，非预期内核错误必须显式透传。
	t.Run("EnsureVIP EEXIST idempotency and error propagation", func(t *testing.T) {
		ops := &fakeVIPNetlinkOps{addErr: syscall.EEXIST}
		mgr := NewNetlinkVIPManager("lo")
		mgr.ops = ops
		if err := mgr.EnsureVIP("10.96.0.11"); err != nil {
			t.Fatalf("expected EEXIST ignored, got: %v", err)
		}

		ops.addErr = syscall.EPERM
		if err := mgr.EnsureVIP("10.96.0.11"); !errors.Is(err, syscall.EPERM) {
			t.Fatalf("expected EPERM propagated, got: %v", err)
		}
	})

	// RemoveVIP 按自定义网卡构造 /32，并幂等忽略 EADDRNOTAVAIL 与 ENOENT。
	t.Run("RemoveVIP custom iface and idempotency", func(t *testing.T) {
		ops := &fakeVIPNetlinkOps{}
		mgr := NewNetlinkVIPManager("dummy0")
		mgr.ops = ops

		if err := mgr.RemoveVIP("10.96.0.12"); err != nil {
			t.Fatalf("RemoveVIP failed: %v", err)
		}
		if !reflect.DeepEqual(ops.lookups, []string{"dummy0"}) {
			t.Fatalf("lookups = %v, want [dummy0]", ops.lookups)
		}
		if len(ops.deleted) != 1 || ops.deleted[0].IPNet == nil || ops.deleted[0].IPNet.String() != "10.96.0.12/32" {
			t.Fatalf("deleted = %+v, want [10.96.0.12/32]", ops.deleted)
		}

		for _, ignoreErr := range []error{syscall.EADDRNOTAVAIL, syscall.ENOENT} {
			ops.delErr = ignoreErr
			if err := mgr.RemoveVIP("10.96.0.12"); err != nil {
				t.Fatalf("expected %v ignored on RemoveVIP, got: %v", ignoreErr, err)
			}
		}

		ops.delErr = syscall.EPERM
		if err := mgr.RemoveVIP("10.96.0.12"); !errors.Is(err, syscall.EPERM) {
			t.Fatalf("expected EPERM propagated on RemoveVIP, got: %v", err)
		}
	})

	// 非法 IPv4（空串、IPv6、带空白、垃圾文本）必须在访问 netlink 前 fail-closed 拒绝。
	t.Run("rejects invalid IPv4 without netlink calls", func(t *testing.T) {
		ops := &fakeVIPNetlinkOps{}
		mgr := NewNetlinkVIPManager("lo")
		mgr.ops = ops

		for _, bad := range []string{"", " ", "10.96.0.10 ", "fd00::1", "::1", "not-an-ip", "10.96.0.10/32"} {
			if err := mgr.EnsureVIP(bad); err == nil {
				t.Fatalf("EnsureVIP(%q) should fail closed", bad)
			}
			if err := mgr.RemoveVIP(bad); err == nil {
				t.Fatalf("RemoveVIP(%q) should fail closed", bad)
			}
		}
		if len(ops.lookups) != 0 || len(ops.added) != 0 || len(ops.deleted) != 0 {
			t.Fatalf("invalid IPv4 must not call netlink ops: lookups=%v added=%v deleted=%v", ops.lookups, ops.added, ops.deleted)
		}
	})

	// 网卡解析失败时必须显式返回错误。
	t.Run("LinkByName failure propagated", func(t *testing.T) {
		ops := &fakeVIPNetlinkOps{linkErr: syscall.ENODEV}
		mgr := NewNetlinkVIPManager("missing0")
		mgr.ops = ops

		if err := mgr.EnsureVIP("10.96.0.13"); !errors.Is(err, syscall.ENODEV) {
			t.Fatalf("EnsureVIP LinkByName err = %v, want ENODEV", err)
		}
		if err := mgr.RemoveVIP("10.96.0.13"); !errors.Is(err, syscall.ENODEV) {
			t.Fatalf("RemoveVIP LinkByName err = %v, want ENODEV", err)
		}
	})

	// 校验默认实例生成的地址掩码确为 IPv4 /32。
	addr, err := parseClusterVIPAddr("10.96.0.99")
	if err != nil {
		t.Fatalf("parseClusterVIPAddr failed: %v", err)
	}
	if ones, bits := addr.Mask.Size(); ones != 32 || bits != 32 || !addr.IP.Equal(net.ParseIP("10.96.0.99")) {
		t.Fatalf("unexpected addr: %+v", addr)
	}
}
