package runtime

import (
	"context"
	"errors"
	"io"
	"time"

	"github.com/zixiliuyue/container-provisioner/internal/domain"
)

var (
	// ErrContainerNotFound 表示运行时中不存在指定 ID 的容器实例。
	ErrContainerNotFound = errors.New("container not found")
	// ErrContainerExists 表示同名容器仍处于活跃态（Creating/Running），拒绝重复创建覆盖现场。
	ErrContainerExists = errors.New("container already exists")
	// ErrContainerNotRunning 表示目标容器当前未处于 Running 态，拒绝执行交互式 Exec。
	ErrContainerNotRunning = errors.New("container is not running")
	// ErrPortInUse 表示请求的宿主机静态端口已被占用，或动态端口池已耗尽。
	ErrPortInUse = errors.New("port already in use")
	// ErrPermanent 复用领域层永久错误哨兵，便于驱动与 Agent 统一识别不可通过重试恢复的失败。
	ErrPermanent = domain.ErrPermanent
)

// MarkPermanent 将底层错误包装为不可重试的永久错误，透传至领域层以保持 errors.Is 语义一致。
func MarkPermanent(err error) error {
	return domain.MarkPermanent(err)
}

// IsPermanent 判断错误链中是否包含 ErrPermanent。
func IsPermanent(err error) bool {
	return domain.IsPermanent(err)
}

// ContainerRuntimeState 表示单机 RuntimeDriver 视角的容器瞬时状态，
// 独立于控制面 ActualState，便于后续无缝替换 SimDriver、ProcDriver 与 LinuxDriver。
type ContainerRuntimeState string

const (
	// StateCreating 表示运行时正在分配端口、准备目录或等待进程拉起。
	StateCreating ContainerRuntimeState = "Creating"
	// StateRunning 表示容器主进程正在运行。
	StateRunning ContainerRuntimeState = "Running"
	// StateExited 表示容器主进程已退出（正常或非零退出码均落于此态，由 ExitCode 区分）。
	StateExited ContainerRuntimeState = "Exited"
	// StateFailed 表示容器在运行时层发生不可恢复失败。
	StateFailed ContainerRuntimeState = "Failed"
)

// ContainerSpec 是控制面 Agent 传递给 RuntimeDriver 的最小启动规格，
// 仅包含单机执行所需的字段，避免将调度器策略或控制面元数据泄漏到运行时层。
type ContainerSpec struct {
	ID string
	// Namespace 仅作为单机运行时本地元数据（如生成容器 /etc/resolv.conf 的 DNS search 域），
	// 不参与控制面 domain.SpecHash 计算，避免影响既有镜像规格哈希稳定性。
	Namespace string
	// Hostname 指定写入容器 UTS Namespace 的主机名（如 StatefulSet 稳定副本名 sts-0）；
	// 为空或全空白时由运行时回退为 spec.ID，以保持既有容器主机名行为向后兼容且不扰动 SpecHash。
	Hostname  string
	Epoch     uint64
	Image     string
	Command   []string
	Args      []string
	Env       map[string]string
	Resources domain.ResourceSpec
	Ports     []domain.PortMapping
	Volumes   []domain.VolumeMount
	Security  *domain.SecuritySpec
	PidsMax   int64
	WorkDir   string
}

// RuntimeStatus 描述单机运行时观察到的容器真实状态快照。
// AssignedPorts 同步回传动态分配后的真实宿主机端口，供控制面持久化并更新节点端口账本。
type RuntimeStatus struct {
	ID            string
	Epoch         uint64
	State         ContainerRuntimeState
	Pid           int
	ExitCode      int
	Message       string
	AssignedPorts []domain.PortMapping
	IPAddress     string
	UpdatedAt     time.Time
}

// LogLine 表示容器标准输出或标准错误中的单条日志记录。
type LogLine struct {
	Timestamp time.Time
	Stream    string
	Line      string
}

// TerminalSize 表示交互式 PTY 会话的终端行列尺寸。
type TerminalSize struct {
	Rows uint16
	Cols uint16
}

// ExecOptions 描述一次容器内 Exec 执行请求及可选的 PTY 与流式 I/O 参数。
// TTY 为 true 时 Stderr 会合并至 Stdout，并由 ResizeCh 动态同步窗口尺寸。
type ExecOptions struct {
	Command []string
	Env     map[string]string
	WorkDir string
	TTY     bool
	Rows    uint16
	Cols    uint16
	// Stdin 提供子进程标准输入流。调用方负责在 Exec 结束或 ctx 取消时关闭或打断阻塞的 Reader
	// （如关闭对应的 io.PipeWriter），防止驱动内部的后台拷贝协程及底层管道写端持续滞留。
	Stdin    io.Reader
	Stdout   io.Writer
	Stderr   io.Writer
	ResizeCh <-chan TerminalSize
}

// ProbeExecutor 是可选的运行时探针接管接口。
// SimDriver 实现该接口以在无真实网络套接字的单测中确定性注入探针结果；
// 未实现该接口的真实驱动（Proc/Linux）由 Agent 直接执行 HTTP/TCP/Exec 探测。
type ProbeExecutor interface {
	ExecuteProbe(ctx context.Context, containerID, kind string, spec domain.ProbeSpec) (handled bool, err error)
}

// ImageDriver 是可选的镜像预拉取接口。
// 实现该接口的驱动允许 Agent 在释放 reconcileMu 与 a.mu 锁后异步拉取镜像，
// 防止慢速 Registry 下载阻塞心跳续租、围栏清理或其他容器调度。
type ImageDriver interface {
	// IsImageReady 快速判断指定镜像是否已在本地就绪且无需发起网络拉取。
	IsImageReady(image string) bool
	// EnsureImage 阻塞拉取并校验指定镜像直至本地可用或 ctx 取消。
	// 实现方负责跨容器的 single-flight 去重，并独立尊重每个调用方 ctx 的取消语义（与 oci.Store 契约一致）。
	EnsureImage(ctx context.Context, image string) error
}

// RuntimeDriver 是 Phase 1（Sim/Proc）与 Phase 2（Linux 原生隔离）的唯一解耦边界。
// 各实现必须保证 Stop 与 Remove 幂等，并在失败或退出时及时释放端口与日志资源。
type RuntimeDriver interface {
	// Name 返回驱动标识（如 "sim"、"proc"、"linux"），用于日志与诊断输出。
	Name() string
	// CreateAndStart 同步完成环境准备、端口分配与进程启动，并立即返回含 AssignedPorts/Pid 的状态快照；
	// 若 ctx 超时或启动失败，实现必须清理已分配端口与临时目录。
	CreateAndStart(ctx context.Context, spec ContainerSpec) (RuntimeStatus, error)
	// Stop 先发送 SIGTERM 并在 gracePeriod 内等待退出，超时后升级 SIGKILL；容器已停止或不存在时幂等返回 nil。
	Stop(ctx context.Context, id string, gracePeriod time.Duration) error
	// Remove 清理容器目录、端口占用与日志缓冲等资源；容器不存在时幂等返回 nil。
	Remove(ctx context.Context, id string) error
	// Inspect 返回指定容器的当前真实状态快照；不存在时返回 ErrContainerNotFound。
	Inspect(ctx context.Context, id string) (RuntimeStatus, error)
	// List 返回当前驱动管理的全部容器状态快照，用于 Agent 启动自检与本地对账。
	List(ctx context.Context) ([]RuntimeStatus, error)
	// StreamLogs 回放历史缓冲日志；follow=true 时继续追尾实时输出，
	// 直到调用方取消 ctx 或容器退出且输出流关闭后关闭返回的 channel。
	StreamLogs(ctx context.Context, id string, follow bool) (<-chan LogLine, error)
	// Stats 采集指定容器的瞬时 CPU/内存/PID 指标；不存在时返回 ErrContainerNotFound。
	// 容器已退出时应安全返回零 CPUPercent 快照，而非因 /proc 或 cgroup 已消失报错。
	Stats(ctx context.Context, id string) (domain.ContainerStats, error)
	// Exec 在运行中的容器内执行命令并返回其退出码。
	// 容器不存在返回 ErrContainerNotFound，未处于 Running 态返回 ErrContainerNotRunning。
	Exec(ctx context.Context, id string, opts ExecOptions) (int, error)
}
