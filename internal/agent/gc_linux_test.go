//go:build linux

package agent_test

import (
	"github.com/zixiliuyue/container-provisioner/internal/agent"
	"github.com/zixiliuyue/container-provisioner/internal/runtime/linux"
)

// 编译期断言确保 linux.Driver 直接满足 Agent 的可选镜像 Pin 与磁盘 GC 接口，防止跨包签名漂移。
var (
	_ agent.ImagePinDriver = (*linux.Driver)(nil)
	_ agent.DiskGCDriver   = (*linux.Driver)(nil)
)
