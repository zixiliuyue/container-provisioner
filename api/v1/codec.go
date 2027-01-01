package apiv1

import (
	"context"
	"encoding/json"

	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
)

// CodecName 是本引擎在 gRPC HTTP/2 content-type（application/grpc+json）中使用的编解码子类型名称。
const CodecName = "json"

// jsonCodec 实现 google.golang.org/grpc/encoding.Codec，无状态且并发安全。
// 在无 protoc 环境下替代 protobuf 序列化，同时保留真实 HTTP/2、流控、Status Code 与 Interceptor 语义。
type jsonCodec struct{}

func init() {
	// gRPC 官方要求 RegisterCodec 仅在初始化阶段调用（内部 map 无锁），
	// 在 init() 中注册可避免并发创建 Server/Dial 触发竞态。
	encoding.RegisterCodec(jsonCodec{})
}

// Marshal 将消息结构体编码为 JSON 字节流。
func (jsonCodec) Marshal(v any) ([]byte, error) {
	return json.Marshal(v)
}

// Unmarshal 将 JSON 字节流解码到目标消息指针中。
// 空帧按零值兼容处理（对齐 protobuf 空消息编码为空字节切片的行为），畸形 JSON 仍会显式报错。
func (jsonCodec) Unmarshal(data []byte, v any) error {
	if len(data) == 0 {
		return nil
	}
	return json.Unmarshal(data, v)
}

// Name 返回用于 content-subtype 协商的固定编码名称。
func (jsonCodec) Name() string {
	return CodecName
}

// DialOptions 返回默认启用 JSON codec 子类型协商的客户端拨号选项。
// 配合 init() 注册后，即使服务端是裸 grpc.NewServer() 也能自动按 application/grpc+json 编解码。
func DialOptions() []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithDefaultCallOptions(grpc.CallContentSubtype(CodecName)),
	}
}

// Dial 封装 grpc.DialContext 并自动前置 DialOptions()，避免调用方遗漏 JSON codec 协商。
// 传输层安全凭据（TLS 或 insecure）由调用方通过 opts 显式传入，避免默认弱化安全边界。
func Dial(ctx context.Context, target string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	allOpts := make([]grpc.DialOption, 0, len(opts)+1)
	allOpts = append(allOpts, DialOptions()...)
	allOpts = append(allOpts, opts...)
	return grpc.DialContext(ctx, target, allOpts...)
}

// NewServer 创建默认使用 jsonCodec 解码的 gRPC Server。
// 前置 ForceServerCodec 可兼容直接传 ForceCodec 的客户端；用户传入的 opts 仍可按需覆盖或追加拦截器。
func NewServer(opts ...grpc.ServerOption) *grpc.Server {
	allOpts := make([]grpc.ServerOption, 0, len(opts)+1)
	allOpts = append(allOpts, grpc.ForceServerCodec(jsonCodec{}))
	allOpts = append(allOpts, opts...)
	return grpc.NewServer(allOpts...)
}
