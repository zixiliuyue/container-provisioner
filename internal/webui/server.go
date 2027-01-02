package webui

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"time"

	apiv1 "github.com/zixiliuyue/container-provisioner/api/v1"
	"github.com/zixiliuyue/container-provisioner/internal/controlplane"
	"github.com/zixiliuyue/container-provisioner/internal/domain"
	"github.com/zixiliuyue/container-provisioner/internal/raft"
	"github.com/zixiliuyue/container-provisioner/internal/store"
	"github.com/zixiliuyue/container-provisioner/internal/tlsx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	defaultOverviewEventsLimit = 100
	defaultLogTailLines        = 100
	eventSSEBufSize            = 128
	eventReplayPageSize        = 1000
	prometheusContentType      = "text/plain; version=0.0.4; charset=utf-8"
)

//go:embed static/index.html
var indexHTML []byte

// ClusterInspector 定义内置只读监控看板与 Prometheus 指标导出所需的最小查询契约。
// 通过窄接口解耦 internal/webui 与 *controlplane.Server，便于单测使用确定性夹具验证边界与并发时序。
type ClusterInspector interface {
	ListNodes() []domain.NodeRecord
	ListContainers() []domain.ContainerRecord
	SnapshotStats() map[string]domain.ContainerStats
	SnapshotEvents(filter store.EventFilter) []domain.EventRecord
	SubscribeEvents(bufSize int) (<-chan domain.EventRecord, func())
	StreamContainerLogs(ctx context.Context, req *apiv1.StreamLogsReq, send func(*apiv1.LogEntry) error) error
}

// RaftInspector 为可选接口，供支持 Raft 的控制面适配器向监控看板与指标暴露本地共识状态。
// 通过类型断言接入以保持既有 ClusterInspector 实现与只读单测夹具向后兼容。
type RaftInspector interface {
	RaftStatus() raft.Status
}

// DeploymentInspector 为可选接口，供支持多副本编排的控制面适配器向监控看板与指标暴露部署列表。
// 通过类型断言接入以保持既有 ClusterInspector 实现与只读单测夹具向后兼容。
type DeploymentInspector interface {
	ListDeployments() []domain.DeploymentRecord
}

// NamespaceInspector 为可选接口，供支持多租户命名空间的控制面适配器向监控看板与指标暴露命名空间列表。
// 通过类型断言接入以保持既有 ClusterInspector 实现与只读单测夹具向后兼容，避免强制改动旧夹具。
type NamespaceInspector interface {
	ListNamespaces() []domain.NamespaceRecord
}

// ServiceInspector 为可选接口，供支持四层服务发现的控制面适配器向监控看板与指标暴露 Service 与 Endpoints 列表。
// 通过类型断言接入以保持既有 ClusterInspector 实现与只读单测夹具向后兼容，避免强制改动旧夹具。
type ServiceInspector interface {
	ListServices() []domain.ServiceRecord
	ListEndpoints() []domain.EndpointsRecord
}

// HPAInspector 为可选接口，供支持水平自动扩缩容的控制面适配器向监控看板与指标暴露 HPA 列表。
// 通过类型断言接入以保持既有 ClusterInspector 实现与只读单测夹具向后兼容。
type HPAInspector interface {
	ListHPAs() []domain.HPARecord
}

// DaemonSetInspector 为可选接口，供支持守护进程工作负载的控制面适配器向监控看板与指标暴露 DaemonSet 列表。
// 通过类型断言接入以保持既有 ClusterInspector 实现与只读单测夹具向后兼容。
type DaemonSetInspector interface {
	ListDaemonSets() []domain.DaemonSetRecord
}

// JobInspector 为可选接口，供支持批处理任务的控制面适配器向监控看板与指标暴露 Job 列表。
// 通过类型断言接入以保持既有 ClusterInspector 实现与只读单测夹具向后兼容。
type JobInspector interface {
	ListJobs() []domain.JobRecord
}

// CronJobInspector 为可选接口，供支持定时任务的控制面适配器向监控看板与指标暴露 CronJob 列表。
// 通过类型断言接入以保持既有 ClusterInspector 实现与只读单测夹具向后兼容。
type CronJobInspector interface {
	ListCronJobs() []domain.CronJobRecord
}

// StatefulSetInspector 为可选接口，供支持有状态工作负载的控制面适配器向监控看板与指标暴露 StatefulSet 列表。
// 通过类型断言接入以保持既有 ClusterInspector 实现与只读单测夹具向后兼容。
type StatefulSetInspector interface {
	ListStatefulSets() []domain.StatefulSetRecord
}

// ControlPlaneAdapter 将 *controlplane.Server 适配为 ClusterInspector 及各可选只读 Inspector 接口。
// 直接复用控制面本地只读快照方法与日志代理流，避免在进程内额外建立本地 gRPC loopback 连接，
// 同时确保 Follower 节点上的 /api/v1/overview 与 /metrics 仍能展示已复制的集群状态。
type ControlPlaneAdapter struct {
	srv *controlplane.Server
}

// NewControlPlaneAdapter 构造绑定指定控制面实例的只读适配器。
func NewControlPlaneAdapter(srv *controlplane.Server) *ControlPlaneAdapter {
	return &ControlPlaneAdapter{srv: srv}
}

// ListNodes 读取控制面本地状态机视图下的全部节点记录，避免 Follower 上因 requireLeaderRead 返回空列表。
func (a *ControlPlaneAdapter) ListNodes() []domain.NodeRecord {
	if a == nil || a.srv == nil {
		return nil
	}
	return a.srv.SnapshotNodes()
}

// ListContainers 读取控制面本地状态机视图下的全部容器记录，避免 Follower 上因 requireLeaderRead 返回空列表。
func (a *ControlPlaneAdapter) ListContainers() []domain.ContainerRecord {
	if a == nil || a.srv == nil {
		return nil
	}
	return a.srv.SnapshotContainers()
}

// ListDeployments 读取控制面本地状态机视图下的全部 Deployment 记录，
// 确保 Follower 节点上的 /api/v1/overview 与 /metrics 仍能展示已复制的部署状态。
func (a *ControlPlaneAdapter) ListDeployments() []domain.DeploymentRecord {
	if a == nil || a.srv == nil {
		return nil
	}
	return a.srv.SnapshotDeployments()
}

// ListNamespaces 读取控制面本地状态机视图下的全部 Namespace 记录（含可选硬配额），
// 确保 Follower 节点上的只读看板与 /metrics 仍能展示已复制的多租户命名空间状态。
func (a *ControlPlaneAdapter) ListNamespaces() []domain.NamespaceRecord {
	if a == nil || a.srv == nil {
		return nil
	}
	return a.srv.SnapshotNamespaces()
}

// ListServices 读取控制面本地状态机视图下的全部 Service 记录，
// 确保 Follower 节点上的只读看板与 /metrics 仍能无阻塞展示已复制的服务定义。
func (a *ControlPlaneAdapter) ListServices() []domain.ServiceRecord {
	if a == nil || a.srv == nil {
		return nil
	}
	return a.srv.SnapshotServices()
}

// ListEndpoints 读取控制面本地状态机视图下的全部 Endpoints 记录，
// 与 ListServices 搭配提供只读后端就绪状态快照。
func (a *ControlPlaneAdapter) ListEndpoints() []domain.EndpointsRecord {
	if a == nil || a.srv == nil {
		return nil
	}
	return a.srv.SnapshotEndpoints()
}

// ListHPAs 读取控制面本地状态机视图下的全部 HPA 记录，确保 Follower 上仍可只读展示。
func (a *ControlPlaneAdapter) ListHPAs() []domain.HPARecord {
	if a == nil || a.srv == nil {
		return nil
	}
	return a.srv.SnapshotHPAs()
}

// ListDaemonSets 读取控制面本地状态机视图下的全部 DaemonSet 记录，确保 Follower 上仍可只读展示。
func (a *ControlPlaneAdapter) ListDaemonSets() []domain.DaemonSetRecord {
	if a == nil || a.srv == nil {
		return nil
	}
	return a.srv.SnapshotDaemonSets()
}

// ListJobs 读取控制面本地状态机视图下的全部 Job 记录，确保 Follower 上仍可只读展示。
func (a *ControlPlaneAdapter) ListJobs() []domain.JobRecord {
	if a == nil || a.srv == nil {
		return nil
	}
	return a.srv.SnapshotJobs()
}

// ListCronJobs 读取控制面本地状态机视图下的全部 CronJob 记录，确保 Follower 上仍可只读展示。
func (a *ControlPlaneAdapter) ListCronJobs() []domain.CronJobRecord {
	if a == nil || a.srv == nil {
		return nil
	}
	return a.srv.SnapshotCronJobs()
}

// ListStatefulSets 读取控制面本地状态机视图下的全部 StatefulSet 记录，确保 Follower 上仍可只读展示。
func (a *ControlPlaneAdapter) ListStatefulSets() []domain.StatefulSetRecord {
	if a == nil || a.srv == nil {
		return nil
	}
	return a.srv.SnapshotStatefulSets()
}

// RaftStatus 返回控制面当前的 Raft 共识状态快照；未注入控制面实例时返回零值状态。
func (a *ControlPlaneAdapter) RaftStatus() raft.Status {
	if a == nil || a.srv == nil {
		return raft.Status{}
	}
	return a.srv.RaftStatus()
}

// SnapshotStats 返回控制面内存态容器资源指标快照副本。
func (a *ControlPlaneAdapter) SnapshotStats() map[string]domain.ContainerStats {
	if a == nil || a.srv == nil {
		return nil
	}
	return a.srv.SnapshotStats()
}

// SnapshotEvents 调用控制面 SnapshotEvents 按条件返回有界事件快照。
func (a *ControlPlaneAdapter) SnapshotEvents(filter store.EventFilter) []domain.EventRecord {
	if a == nil || a.srv == nil {
		return nil
	}
	return a.srv.SnapshotEvents(filter)
}

// SubscribeEvents 注册控制面实时事件订阅通道。
func (a *ControlPlaneAdapter) SubscribeEvents(bufSize int) (<-chan domain.EventRecord, func()) {
	if a == nil || a.srv == nil {
		ch := make(chan domain.EventRecord)
		close(ch)
		return ch, func() {}
	}
	return a.srv.SubscribeEvents(bufSize)
}

// StreamContainerLogs 通过轻量 ServerStream 回调适配器直连控制面日志代理流。
func (a *ControlPlaneAdapter) StreamContainerLogs(ctx context.Context, req *apiv1.StreamLogsReq, send func(*apiv1.LogEntry) error) error {
	if a == nil || a.srv == nil {
		return status.Error(codes.Unavailable, "controlplane server is unavailable")
	}
	return a.srv.StreamContainerLogs(req, &logStreamCallbackServer{
		ctx:  ctx,
		send: send,
	})
}

// logStreamCallbackServer 仅实现 StreamContainerLogs 实际调用的 Context() 与 Send()，
// 避免为了进程内适配 HTTP SSE 而修改 internal/controlplane 的 gRPC 服务签名。
type logStreamCallbackServer struct {
	grpc.ServerStream
	ctx  context.Context
	send func(*apiv1.LogEntry) error
}

func (s *logStreamCallbackServer) Context() context.Context {
	return s.ctx
}

func (s *logStreamCallbackServer) Send(entry *apiv1.LogEntry) error {
	return s.send(entry)
}

// OverviewSummary 汇总控制台顶部 KPI 指标，避免前端重复遍历计算。
type OverviewSummary struct {
	NodesTotal                int   `json:"nodes_total"`
	NodesReady                int   `json:"nodes_ready"`
	NodesDraining             int   `json:"nodes_draining"`
	ContainersTotal           int   `json:"containers_total"`
	ContainersRunning         int   `json:"containers_running"`
	ContainersReady           int   `json:"containers_ready"`
	ContainersPending         int   `json:"containers_pending"`
	ContainersFailed          int   `json:"containers_failed"`
	DeploymentsTotal          int   `json:"deployments_total"`
	ServicesTotal             int   `json:"services_total"`
	EndpointsReadyTotal       int   `json:"endpoints_ready_total"`
	HPAsTotal                 int   `json:"hpas_total"`
	DaemonSetsTotal           int   `json:"daemon_sets_total"`
	JobsTotal                 int   `json:"jobs_total"`
	JobsActiveTotal           int   `json:"jobs_active_total"`
	CronJobsTotal             int   `json:"cron_jobs_total"`
	CronJobsActiveTotal       int   `json:"cron_jobs_active_total"`
	StatefulSetsTotal         int   `json:"stateful_sets_total"`
	StatefulSetsReadyReplicas int   `json:"stateful_sets_ready_replicas"`
	CPUCapacityMillis         int64 `json:"cpu_capacity_millis"`
	CPUAllocatedMillis        int64 `json:"cpu_allocated_millis"`
	MemoryCapacityMB          int64 `json:"memory_capacity_mb"`
	MemoryAllocatedMB         int64 `json:"memory_allocated_mb"`
	DiskCapacityMB            int64 `json:"disk_capacity_mb"`
	DiskAllocatedMB           int64 `json:"disk_allocated_mb"`
	TotalRestarts             int   `json:"total_restarts"`
}

// RaftPeerSummary 汇总单个 Raft 成员的复制进度与健康态，供监控看板展示。
type RaftPeerSummary struct {
	ID         string `json:"id"`
	Address    string `json:"address"`
	MatchIndex uint64 `json:"match_index"`
	NextIndex  uint64 `json:"next_index"`
	LastAckAt  string `json:"last_ack_at,omitempty"`
	Healthy    bool   `json:"healthy"`
}

// RaftSummary 汇总当前节点视角的 Raft 共识运行态；is_leader 严格由 role == "leader" 推导。
type RaftSummary struct {
	NodeID       string            `json:"node_id,omitempty"`
	Role         string            `json:"role"`
	IsLeader     bool              `json:"is_leader"`
	Term         uint64            `json:"term"`
	LeaderID     string            `json:"leader_id"`
	LeaderAddr   string            `json:"leader_addr"`
	CommitIndex  uint64            `json:"commit_index"`
	AppliedIndex uint64            `json:"applied_index"`
	LastLogIndex uint64            `json:"last_log_index,omitempty"`
	SnapshotIdx  uint64            `json:"snapshot_index,omitempty"`
	Peers        []RaftPeerSummary `json:"peers"`
}

// OverviewResponse 封装 /api/v1/overview 一次拉取所需的全部只读集群状态。
type OverviewResponse struct {
	Summary      OverviewSummary                  `json:"summary"`
	Namespaces   []domain.NamespaceRecord         `json:"namespaces"`
	Nodes        []domain.NodeRecord              `json:"nodes"`
	Containers   []domain.ContainerRecord         `json:"containers"`
	Deployments  []domain.DeploymentRecord        `json:"deployments"`
	Services     []domain.ServiceRecord           `json:"services"`
	Endpoints    []domain.EndpointsRecord         `json:"endpoints"`
	HPAs         []domain.HPARecord               `json:"hpas"`
	DaemonSets   []domain.DaemonSetRecord         `json:"daemon_sets"`
	Jobs         []domain.JobRecord               `json:"jobs"`
	CronJobs     []domain.CronJobRecord           `json:"cron_jobs"`
	StatefulSets []domain.StatefulSetRecord       `json:"stateful_sets"`
	Stats        map[string]domain.ContainerStats `json:"stats"`
	Events       []domain.EventRecord             `json:"events"`
	LatestSeq    uint64                           `json:"latest_seq"`
	Raft         *RaftSummary                     `json:"raft,omitempty"`
}

type eventsResponse struct {
	Events    []domain.EventRecord `json:"events"`
	LatestSeq uint64               `json:"latest_seq"`
}

type containerLogsResponse struct {
	ContainerID string           `json:"container_id"`
	Lines       []apiv1.LogEntry `json:"lines"`
}

type notLeaderResponse struct {
	Error      string `json:"error"`
	LeaderAddr string `json:"leader_addr"`
	LeaderID   string `json:"leader_id"`
}

// RequireClientCertOU 对经 HTTPS mTLS 终止的请求校验已通过 CA 链验证的客户端证书 OU。
// 仅检查 r.TLS.VerifiedChains（绝不读取未验签 PeerCertificates）；
// 缺少已验证客户端证书返回 401，OU 不在白名单（含空白名单）时 fail-closed 返回 403。
func RequireClientCertOU(next http.Handler, allowedOUs ...string) http.Handler {
	allowed := append([]string(nil), allowedOUs...)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(r.TLS.VerifiedChains[0]) == 0 {
			http.Error(w, "client certificate required", http.StatusUnauthorized)
			return
		}
		if !tlsx.CertHasAnyOU(r.TLS.VerifiedChains[0][0], allowed...) {
			http.Error(w, "client certificate OU is not allowed", http.StatusForbidden)
			return
		}
		if next != nil {
			next.ServeHTTP(w, r)
		}
	})
}

type server struct {
	inspector ClusterInspector
}

// NewHandler 创建提供嵌入式只读监控看板、SSE 事件/日志流与 Prometheus /metrics 的 HTTP 处理器。
func NewHandler(inspector ClusterInspector) http.Handler {
	s := &server{inspector: inspector}
	mux := http.NewServeMux()
	// 使用 Go 1.22 精确根路径匹配 "/{$}"，避免未知路径误回落到首页 HTML 而掩盖 404。
	mux.HandleFunc("GET /{$}", s.handleIndex)
	mux.HandleFunc("GET /api/v1/overview", s.handleOverview)
	mux.HandleFunc("GET /api/v1/events", s.handleEvents)
	mux.HandleFunc("GET /api/v1/containers/{id}/logs", s.handleContainerLogs)
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	return mux
}

func (s *server) handleIndex(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(indexHTML)
}

func (s *server) handleOverview(w http.ResponseWriter, r *http.Request) {
	nsFilter := strings.TrimSpace(r.URL.Query().Get("namespace"))
	// Nodes 与 Namespaces 始终保持集群全量视图：Node 属集群级资源，而 Namespaces 需驱动前端下拉选项不被自身筛空。
	nodes := s.sortedNodes()
	namespaces := s.sortedNamespaces()
	containers := s.sortedContainers()
	deployments := s.sortedDeployments()
	services := s.sortedServices()
	endpoints := s.sortedEndpoints()
	hpas := s.sortedHPAs()
	daemonSets := s.sortedDaemonSets()
	jobs := s.sortedJobs()
	cronJobs := s.sortedCronJobs()
	statefulSets := s.sortedStatefulSets()
	stats := s.snapshotStatsNonNil()

	if nsFilter != "" {
		// 工作负载支持将空 Namespace 历史记录归一化为 default；过滤结果保持非 nil 空切片以便 JSON 输出 []。
		filteredDeployments := make([]domain.DeploymentRecord, 0, len(deployments))
		for _, d := range deployments {
			if domain.NormalizeNamespace(d.Namespace) == nsFilter {
				filteredDeployments = append(filteredDeployments, d)
			}
		}
		deployments = filteredDeployments

		filteredServices := make([]domain.ServiceRecord, 0, len(services))
		for _, svc := range services {
			if domain.NormalizeNamespace(svc.Namespace) == nsFilter {
				filteredServices = append(filteredServices, svc)
			}
		}
		services = filteredServices

		filteredEndpoints := make([]domain.EndpointsRecord, 0, len(endpoints))
		for _, ep := range endpoints {
			if domain.NormalizeNamespace(ep.Namespace) == nsFilter {
				filteredEndpoints = append(filteredEndpoints, ep)
			}
		}
		endpoints = filteredEndpoints

		filteredHPAs := make([]domain.HPARecord, 0, len(hpas))
		for _, h := range hpas {
			if domain.NormalizeNamespace(h.Namespace) == nsFilter {
				filteredHPAs = append(filteredHPAs, h)
			}
		}
		hpas = filteredHPAs

		filteredDS := make([]domain.DaemonSetRecord, 0, len(daemonSets))
		for _, ds := range daemonSets {
			if domain.NormalizeNamespace(ds.Namespace) == nsFilter {
				filteredDS = append(filteredDS, ds)
			}
		}
		daemonSets = filteredDS

		filteredJobs := make([]domain.JobRecord, 0, len(jobs))
		for _, j := range jobs {
			if domain.NormalizeNamespace(j.Namespace) == nsFilter {
				filteredJobs = append(filteredJobs, j)
			}
		}
		jobs = filteredJobs

		filteredCJ := make([]domain.CronJobRecord, 0, len(cronJobs))
		for _, cj := range cronJobs {
			if domain.NormalizeNamespace(cj.Namespace) == nsFilter {
				filteredCJ = append(filteredCJ, cj)
			}
		}
		cronJobs = filteredCJ

		filteredSTS := make([]domain.StatefulSetRecord, 0, len(statefulSets))
		for _, sts := range statefulSets {
			if domain.NormalizeNamespace(sts.Namespace) == nsFilter {
				filteredSTS = append(filteredSTS, sts)
			}
		}
		statefulSets = filteredSTS

		filteredContainers := make([]domain.ContainerRecord, 0, len(containers))
		filteredStats := make(map[string]domain.ContainerStats)
		for _, c := range containers {
			if domain.NormalizeNamespace(c.Namespace) == nsFilter {
				filteredContainers = append(filteredContainers, c)
				if st, ok := stats[c.ID]; ok {
					filteredStats[c.ID] = st
				}
			}
		}
		containers = filteredContainers
		stats = filteredStats
	}

	// 事件过滤透传原始 nsFilter，与 store.Engine 精确等值语义保持一致，避免空 Namespace 集群事件混入租户视图。
	events := s.inspector.SnapshotEvents(store.EventFilter{
		Namespace: nsFilter,
		Limit:     defaultOverviewEventsLimit,
	})
	if events == nil {
		events = []domain.EventRecord{}
	}

	var summary OverviewSummary
	summary.NodesTotal = len(nodes)
	for _, n := range nodes {
		if n.Connectivity == domain.NodeReady {
			summary.NodesReady++
		}
		if n.Draining {
			summary.NodesDraining++
		}
		summary.CPUCapacityMillis += n.Capacity.CPUMillis
		summary.CPUAllocatedMillis += n.Allocated.CPUMillis
		summary.MemoryCapacityMB += n.Capacity.MemoryMB
		summary.MemoryAllocatedMB += n.Allocated.MemoryMB
		summary.DiskCapacityMB += n.Capacity.DiskMB
		summary.DiskAllocatedMB += n.Allocated.DiskMB
	}

	summary.ContainersTotal = len(containers)
	for _, c := range containers {
		if c.ActualState == domain.ActualRunning {
			summary.ContainersRunning++
		}
		if c.Ready {
			summary.ContainersReady++
		}
		if c.ActualState == domain.ActualPending {
			summary.ContainersPending++
		}
		if c.ActualState == domain.ActualFailed {
			summary.ContainersFailed++
		}
		summary.TotalRestarts += c.RestartCount
	}
	summary.DeploymentsTotal = len(deployments)
	summary.ServicesTotal = len(services)
	for _, ep := range endpoints {
		summary.EndpointsReadyTotal += len(ep.ReadyAddresses)
	}
	summary.HPAsTotal = len(hpas)
	summary.DaemonSetsTotal = len(daemonSets)
	summary.JobsTotal = len(jobs)
	for _, j := range jobs {
		if !j.Completed && !j.Deleting {
			summary.JobsActiveTotal++
		}
	}
	summary.CronJobsTotal = len(cronJobs)
	for _, cj := range cronJobs {
		if !cj.Suspend && !cj.Deleting {
			summary.CronJobsActiveTotal++
		}
	}
	// Minor #1：汇总 StatefulSet 就绪副本时与 dsReady/stsDesired 保持一致，排除 Deleting 状态。
	summary.StatefulSetsTotal = len(statefulSets)
	for _, sts := range statefulSets {
		if !sts.Deleting {
			summary.StatefulSetsReadyReplicas += int(sts.ReadyReplicas)
		}
	}

	var latestSeq uint64
	if len(events) > 0 {
		latestSeq = events[len(events)-1].Seq
	}

	var raftSummary *RaftSummary
	if st, ok := s.raftStatus(); ok {
		raftSummary = buildRaftSummary(st)
	}

	writeJSON(w, http.StatusOK, OverviewResponse{
		Summary:      summary,
		Namespaces:   namespaces,
		Nodes:        nodes,
		Containers:   containers,
		Deployments:  deployments,
		Services:     services,
		Endpoints:    endpoints,
		HPAs:         hpas,
		DaemonSets:   daemonSets,
		Jobs:         jobs,
		CronJobs:     cronJobs,
		StatefulSets: statefulSets,
		Stats:        stats,
		Events:       events,
		LatestSeq:    latestSeq,
		Raft:         raftSummary,
	})
}

func (s *server) handleEvents(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	filter := store.EventFilter{
		Namespace:    strings.TrimSpace(q.Get("namespace")),
		ResourceKind: strings.TrimSpace(q.Get("resource_kind")),
		ResourceID:   strings.TrimSpace(q.Get("resource_id")),
		NodeID:       strings.TrimSpace(q.Get("node_id")),
		Reason:       strings.TrimSpace(q.Get("reason")),
	}
	rawSeq := strings.TrimSpace(q.Get("since_seq"))
	hasSinceSeq := rawSeq != ""
	if hasSinceSeq {
		seq, err := strconv.ParseUint(rawSeq, 10, 64)
		if err != nil {
			http.Error(w, "invalid since_seq parameter", http.StatusBadRequest)
			return
		}
		filter.SinceSeq = seq
	}
	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		limit, err := strconv.Atoi(rawLimit)
		if err != nil || limit < 0 {
			http.Error(w, "invalid limit parameter", http.StatusBadRequest)
			return
		}
		filter.Limit = limit
	}

	if parseBoolFlag(q.Get("follow")) {
		s.serveEventsSSE(w, r, filter, hasSinceSeq)
		return
	}

	events := s.inspector.SnapshotEvents(filter)
	if events == nil {
		events = []domain.EventRecord{}
	}
	latestSeq := filter.SinceSeq
	if len(events) > 0 && events[len(events)-1].Seq > latestSeq {
		latestSeq = events[len(events)-1].Seq
	}
	writeJSON(w, http.StatusOK, eventsResponse{
		Events:    events,
		LatestSeq: latestSeq,
	})
}

// serveEventsSSE 先校验 Flusher 并完成实时通道订阅，再刷出 200 OK 响应头与读取快照，
// 配合单调 lastSentSeq 去重闭合建连与回放之间的竞态窗口；
// 显式传入 since_seq=0 或 since_seq>0 时均按保留窗口无缺口追平，忽略小 limit 防止产生 Seq 断档。
func (s *server) serveEventsSSE(w http.ResponseWriter, r *http.Request, filter store.EventFilter, hasSinceSeq bool) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	// 必须先注册实时订阅再刷出 200 OK 响应头，避免客户端观察到建连成功后
	// 立刻触发的写操作事件落入订阅前窗口而永久丢失。
	subCh, unsubscribe := s.inspector.SubscribeEvents(eventSSEBufSize)
	defer unsubscribe()

	setSSEHeaders(w)
	w.WriteHeader(http.StatusOK)
	// 立即刷新响应头，确保客户端与代理在首条事件到达前完成 SSE 建连。
	flusher.Flush()

	ctx := r.Context()
	var lastSentSeq uint64
	if filter.SinceSeq > 0 {
		lastSentSeq = filter.SinceSeq
		cursor := filter.SinceSeq
		for {
			pageFilter := filter
			pageFilter.SinceSeq = cursor
			pageFilter.Limit = eventReplayPageSize
			history := s.inspector.SnapshotEvents(pageFilter)
			if len(history) == 0 {
				break
			}
			for i := range history {
				if ctx.Err() != nil {
					return
				}
				ev := history[i]
				if err := writeSSEJSON(w, flusher, ev); err != nil {
					return
				}
				lastSentSeq = ev.Seq
				cursor = ev.Seq
			}
			if len(history) < eventReplayPageSize {
				break
			}
		}
	} else if hasSinceSeq {
		// 空集群首屏会以 since_seq=0 建连；此处区分“显式传 0”与“未传参数”，
		// 按最大保留窗口升序回放已有事件，补齐 overview 返回与 SSE 订阅之间产生的早期事件（如 seq=1）。
		replayFilter := filter
		replayFilter.SinceSeq = 0
		replayFilter.Limit = eventReplayPageSize
		history := s.inspector.SnapshotEvents(replayFilter)
		for i := range history {
			if ctx.Err() != nil {
				return
			}
			ev := history[i]
			if err := writeSSEJSON(w, flusher, ev); err != nil {
				return
			}
			lastSentSeq = ev.Seq
		}
	} else if filter.Limit > 0 {
		history := s.inspector.SnapshotEvents(filter)
		for i := range history {
			if ctx.Err() != nil {
				return
			}
			ev := history[i]
			if err := writeSSEJSON(w, flusher, ev); err != nil {
				return
			}
			lastSentSeq = ev.Seq
		}
	}

	for {
		select {
		case <-ctx.Done():
			return
		case ev, open := <-subCh:
			if !open {
				return
			}
			if ev.Seq <= lastSentSeq || !matchEventFilter(ev, filter) {
				continue
			}
			if err := writeSSEJSON(w, flusher, ev); err != nil {
				return
			}
			lastSentSeq = ev.Seq
		}
	}
}

func (s *server) handleContainerLogs(w http.ResponseWriter, r *http.Request) {
	// 拦截原始 URL 中残留的编码分隔符，防止借助 %2F / %5C 绕过路由段校验。
	lowerRawPath := strings.ToLower(r.URL.RawPath)
	if strings.Contains(lowerRawPath, "%2f") || strings.Contains(lowerRawPath, "%5c") {
		http.Error(w, "invalid container id", http.StatusBadRequest)
		return
	}

	id := r.PathValue("id")
	if !isValidContainerID(id) {
		http.Error(w, "invalid container id", http.StatusBadRequest)
		return
	}

	q := r.URL.Query()
	tail := defaultLogTailLines
	if rawTail := strings.TrimSpace(q.Get("tail")); rawTail != "" {
		parsed, err := strconv.Atoi(rawTail)
		if err != nil || parsed < 0 {
			http.Error(w, "invalid tail parameter", http.StatusBadRequest)
			return
		}
		tail = parsed
	}

	follow := parseBoolFlag(q.Get("follow"))
	// 在访问日志代理流或写入 SSE 响应头前统一拦截非 Leader 节点，返回带 Leader 地址提示的 409 JSON，
	// 避免 Follower 上因缺乏权威节点路由或流式建连而返回空白流或误导性错误。
	if st, ok := s.raftStatus(); ok && st.Role != raft.RoleLeader {
		msg := fmt.Sprintf("not leader (role=%s)", st.Role)
		if st.LeaderID != "" || st.LeaderAddr != "" {
			msg = fmt.Sprintf("not leader (role=%s, leader=%s, leader_addr=%s)", st.Role, st.LeaderID, st.LeaderAddr)
		}
		writeJSON(w, http.StatusConflict, notLeaderResponse{
			Error:      msg,
			LeaderAddr: st.LeaderAddr,
			LeaderID:   st.LeaderID,
		})
		return
	}

	req := &apiv1.StreamLogsReq{
		ContainerID: id,
		Tail:        tail,
		Follow:      follow,
	}

	if follow {
		s.serveContainerLogsSSE(w, r, req)
		return
	}

	lines := make([]apiv1.LogEntry, 0)
	err := s.inspector.StreamContainerLogs(r.Context(), req, func(entry *apiv1.LogEntry) error {
		if entry != nil {
			lines = append(lines, *entry)
		}
		return nil
	})
	if err != nil {
		if r.Context().Err() != nil {
			return
		}
		writeGRPCError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, containerLogsResponse{
		ContainerID: id,
		Lines:       lines,
	})
}

// serveContainerLogsSSE 延迟写入 200 text/event-stream 响应头，直到首条日志抵达或流正常结束；
// 这样当容器不存在、未调度或节点不可达时，仍能向调用方精确返回 404 / 409 / 503 而非错误的 200 空流。
func (s *server) serveContainerLogsSSE(w http.ResponseWriter, r *http.Request, req *apiv1.StreamLogsReq) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	headersSent := false
	ensureHeaders := func() {
		if headersSent {
			return
		}
		setSSEHeaders(w)
		w.WriteHeader(http.StatusOK)
		flusher.Flush()
		headersSent = true
	}

	err := s.inspector.StreamContainerLogs(r.Context(), req, func(entry *apiv1.LogEntry) error {
		if entry == nil {
			return nil
		}
		ensureHeaders()
		return writeSSEJSON(w, flusher, *entry)
	})
	if err != nil {
		if r.Context().Err() != nil {
			return
		}
		if !headersSent {
			writeGRPCError(w, err)
		}
		return
	}
	ensureHeaders()
}

func (s *server) handleMetrics(w http.ResponseWriter, _ *http.Request) {
	nodes := s.sortedNodes()
	namespaces := s.sortedNamespaces()
	containers := s.sortedContainers()
	deployments := s.sortedDeployments()
	services := s.sortedServices()
	endpoints := s.sortedEndpoints()
	hpas := s.sortedHPAs()
	daemonSets := s.sortedDaemonSets()
	jobs := s.sortedJobs()
	cronJobs := s.sortedCronJobs()
	statefulSets := s.sortedStatefulSets()
	stats := s.snapshotStatsNonNil()
	// 控制面事件账本上限默认 1000，与 store 最大查询页保持一致以统计当前保留窗口。
	events := s.inspector.SnapshotEvents(store.EventFilter{Limit: eventReplayPageSize})

	type nodeGroupKey struct {
		connectivity string
		draining     string
	}
	nodeGroups := make(map[nodeGroupKey]int)
	for _, n := range nodes {
		k := nodeGroupKey{
			connectivity: string(n.Connectivity),
			draining:     strconv.FormatBool(n.Draining),
		}
		nodeGroups[k]++
	}
	nodeGroupKeys := make([]nodeGroupKey, 0, len(nodeGroups))
	for k := range nodeGroups {
		nodeGroupKeys = append(nodeGroupKeys, k)
	}
	sort.Slice(nodeGroupKeys, func(i, j int) bool {
		if nodeGroupKeys[i].connectivity != nodeGroupKeys[j].connectivity {
			return nodeGroupKeys[i].connectivity < nodeGroupKeys[j].connectivity
		}
		return nodeGroupKeys[i].draining < nodeGroupKeys[j].draining
	})

	type ctrGroupKey struct {
		actual  string
		desired string
		ready   string
	}
	ctrGroups := make(map[ctrGroupKey]int)
	for _, c := range containers {
		k := ctrGroupKey{
			actual:  string(c.ActualState),
			desired: string(c.DesiredState),
			ready:   strconv.FormatBool(c.Ready),
		}
		ctrGroups[k]++
	}
	ctrGroupKeys := make([]ctrGroupKey, 0, len(ctrGroups))
	for k := range ctrGroups {
		ctrGroupKeys = append(ctrGroupKeys, k)
	}
	sort.Slice(ctrGroupKeys, func(i, j int) bool {
		if ctrGroupKeys[i].actual != ctrGroupKeys[j].actual {
			return ctrGroupKeys[i].actual < ctrGroupKeys[j].actual
		}
		if ctrGroupKeys[i].desired != ctrGroupKeys[j].desired {
			return ctrGroupKeys[i].desired < ctrGroupKeys[j].desired
		}
		return ctrGroupKeys[i].ready < ctrGroupKeys[j].ready
	})

	type eventGroupKey struct {
		evType string
		reason string
	}
	eventGroups := make(map[eventGroupKey]int)
	for _, ev := range events {
		k := eventGroupKey{
			evType: string(ev.Type),
			reason: ev.Reason,
		}
		eventGroups[k]++
	}
	eventGroupKeys := make([]eventGroupKey, 0, len(eventGroups))
	for k := range eventGroups {
		eventGroupKeys = append(eventGroupKeys, k)
	}
	sort.Slice(eventGroupKeys, func(i, j int) bool {
		if eventGroupKeys[i].reason != eventGroupKeys[j].reason {
			return eventGroupKeys[i].reason < eventGroupKeys[j].reason
		}
		return eventGroupKeys[i].evType < eventGroupKeys[j].evType
	})

	var b strings.Builder

	writeMetricHeader(&b, "rail_nodes_total", "Number of registered nodes grouped by connectivity and draining state.", "gauge")
	for _, k := range nodeGroupKeys {
		fmt.Fprintf(&b, "rail_nodes_total{connectivity=\"%s\",draining=\"%s\"} %d\n",
			escapePromLabel(k.connectivity), escapePromLabel(k.draining), nodeGroups[k])
	}

	writeMetricHeader(&b, "rail_node_cpu_capacity_millis", "Total CPU capacity of each node in millicores.", "gauge")
	for _, n := range nodes {
		fmt.Fprintf(&b, "rail_node_cpu_capacity_millis{node_id=\"%s\"} %d\n",
			escapePromLabel(n.ID), n.Capacity.CPUMillis)
	}

	writeMetricHeader(&b, "rail_node_cpu_allocated_millis", "Allocated CPU on each node in millicores.", "gauge")
	for _, n := range nodes {
		fmt.Fprintf(&b, "rail_node_cpu_allocated_millis{node_id=\"%s\"} %d\n",
			escapePromLabel(n.ID), n.Allocated.CPUMillis)
	}

	writeMetricHeader(&b, "rail_node_memory_capacity_mb", "Total memory capacity of each node in MB.", "gauge")
	for _, n := range nodes {
		fmt.Fprintf(&b, "rail_node_memory_capacity_mb{node_id=\"%s\"} %d\n",
			escapePromLabel(n.ID), n.Capacity.MemoryMB)
	}

	writeMetricHeader(&b, "rail_node_memory_allocated_mb", "Allocated memory on each node in MB.", "gauge")
	for _, n := range nodes {
		fmt.Fprintf(&b, "rail_node_memory_allocated_mb{node_id=\"%s\"} %d\n",
			escapePromLabel(n.ID), n.Allocated.MemoryMB)
	}

	writeMetricHeader(&b, "rail_node_disk_capacity_mb", "Total disk capacity of each node in MB.", "gauge")
	for _, n := range nodes {
		fmt.Fprintf(&b, "rail_node_disk_capacity_mb{node_id=\"%s\"} %d\n",
			escapePromLabel(n.ID), n.Capacity.DiskMB)
	}

	writeMetricHeader(&b, "rail_node_disk_allocated_mb", "Allocated disk on each node in MB.", "gauge")
	for _, n := range nodes {
		fmt.Fprintf(&b, "rail_node_disk_allocated_mb{node_id=\"%s\"} %d\n",
			escapePromLabel(n.ID), n.Allocated.DiskMB)
	}

	writeMetricHeader(&b, "rail_containers_total", "Number of containers grouped by actual state, desired state, and readiness.", "gauge")
	for _, k := range ctrGroupKeys {
		fmt.Fprintf(&b, "rail_containers_total{actual_state=\"%s\",desired_state=\"%s\",ready=\"%s\"} %d\n",
			escapePromLabel(k.actual), escapePromLabel(k.desired), escapePromLabel(k.ready), ctrGroups[k])
	}

	writeMetricHeader(&b, "rail_container_cpu_percent", "Latest sampled CPU utilization percentage per container (100 = 1 core).", "gauge")
	for _, c := range containers {
		st, ok := stats[c.ID]
		if !ok {
			continue
		}
		cpuPct := st.CPUPercent
		if math.IsNaN(cpuPct) || math.IsInf(cpuPct, 0) {
			cpuPct = 0
		}
		fmt.Fprintf(&b, "rail_container_cpu_percent{container_id=\"%s\",name=\"%s\",node_id=\"%s\"} %s\n",
			escapePromLabel(c.ID), escapePromLabel(c.Name), escapePromLabel(c.NodeID), strconv.FormatFloat(cpuPct, 'f', -1, 64))
	}

	writeMetricHeader(&b, "rail_container_memory_bytes", "Latest sampled memory usage in bytes per container.", "gauge")
	for _, c := range containers {
		st, ok := stats[c.ID]
		if !ok {
			continue
		}
		fmt.Fprintf(&b, "rail_container_memory_bytes{container_id=\"%s\",name=\"%s\",node_id=\"%s\"} %d\n",
			escapePromLabel(c.ID), escapePromLabel(c.Name), escapePromLabel(c.NodeID), st.MemoryBytes)
	}

	writeMetricHeader(&b, "rail_container_restarts_total", "Cumulative restart count per container.", "counter")
	for _, c := range containers {
		fmt.Fprintf(&b, "rail_container_restarts_total{container_id=\"%s\",name=\"%s\",node_id=\"%s\"} %d\n",
			escapePromLabel(c.ID), escapePromLabel(c.Name), escapePromLabel(c.NodeID), c.RestartCount)
	}

	// 事件账本按 MaxEvents 裁剪旧记录，使用 gauge 可避免裁剪触发 counter reset 误报。
	writeMetricHeader(&b, "rail_events_total", "Retained cluster events grouped by reason and severity type.", "gauge")
	for _, k := range eventGroupKeys {
		fmt.Fprintf(&b, "rail_events_total{reason=\"%s\",type=\"%s\"} %d\n",
			escapePromLabel(k.reason), escapePromLabel(k.evType), eventGroups[k])
	}

	// 即使未实现 DeploymentInspector 或暂无 Deployment，也显式输出 0 值总数与指标头，便于采集端告警表达式稳定求值。
	writeMetricHeader(&b, "rail_deployments_total", "Total number of deployments.", "gauge")
	fmt.Fprintf(&b, "rail_deployments_total %d\n", len(deployments))

	writeMetricHeader(&b, "rail_deployment_replicas_desired", "Desired replica count per deployment.", "gauge")
	for _, d := range deployments {
		fmt.Fprintf(&b, "rail_deployment_replicas_desired{deployment_id=\"%s\",name=\"%s\"} %d\n",
			escapePromLabel(d.ID), escapePromLabel(d.Name), d.Replicas)
	}

	writeMetricHeader(&b, "rail_deployment_replicas_ready", "Ready replica count per deployment.", "gauge")
	for _, d := range deployments {
		fmt.Fprintf(&b, "rail_deployment_replicas_ready{deployment_id=\"%s\",name=\"%s\"} %d\n",
			escapePromLabel(d.ID), escapePromLabel(d.Name), d.Status.ReadyReplicas)
	}

	writeMetricHeader(&b, "rail_deployment_replicas_updated", "Updated replica count per deployment.", "gauge")
	for _, d := range deployments {
		fmt.Fprintf(&b, "rail_deployment_replicas_updated{deployment_id=\"%s\",name=\"%s\"} %d\n",
			escapePromLabel(d.ID), escapePromLabel(d.Name), d.Status.UpdatedReplicas)
	}

	// 即便未实现 ServiceInspector 或当前无 Service，也显式输出 0 值总数与指标头，便于告警表达式稳定求值；
	// 逐项指标以已排序 services 为基准回查 ready 数量，避免缺 Endpoints 记录的 Headless/新创建服务丢失 0 值序列。
	readyByServiceID := make(map[string]int, len(endpoints))
	for _, ep := range endpoints {
		readyByServiceID[ep.ServiceID] = len(ep.ReadyAddresses)
	}
	writeMetricHeader(&b, "rail_services_total", "Total number of services.", "gauge")
	fmt.Fprintf(&b, "rail_services_total %d\n", len(services))

	writeMetricHeader(&b, "rail_service_endpoints_ready", "Number of ready backend endpoints per service.", "gauge")
	for _, svc := range services {
		fmt.Fprintf(&b, "rail_service_endpoints_ready{service_id=\"%s\",namespace=\"%s\",name=\"%s\"} %d\n",
			escapePromLabel(svc.ID), escapePromLabel(domain.NormalizeNamespace(svc.Namespace)), escapePromLabel(svc.Name), readyByServiceID[svc.ID])
	}

	// Phase 11 高级工作负载指标：即便未实现可选 Inspector 或集群为空，也显式输出 0 值总数与指标头以便告警稳定求值。
	writeMetricHeader(&b, "rail_hpas_total", "Total number of HorizontalPodAutoscalers.", "gauge")
	fmt.Fprintf(&b, "rail_hpas_total %d\n", len(hpas))

	writeMetricHeader(&b, "rail_hpa_replicas_current", "Current replica count observed per HPA.", "gauge")
	for _, h := range hpas {
		fmt.Fprintf(&b, "rail_hpa_replicas_current{hpa_id=\"%s\",namespace=\"%s\",name=\"%s\"} %d\n",
			escapePromLabel(h.ID), escapePromLabel(domain.NormalizeNamespace(h.Namespace)), escapePromLabel(h.Name), h.CurrentReplicas)
	}

	writeMetricHeader(&b, "rail_hpa_replicas_desired", "Desired replica count computed per HPA.", "gauge")
	for _, h := range hpas {
		fmt.Fprintf(&b, "rail_hpa_replicas_desired{hpa_id=\"%s\",namespace=\"%s\",name=\"%s\"} %d\n",
			escapePromLabel(h.ID), escapePromLabel(domain.NormalizeNamespace(h.Namespace)), escapePromLabel(h.Name), h.DesiredReplicas)
	}

	writeMetricHeader(&b, "rail_daemonsets_total", "Total number of DaemonSets.", "gauge")
	fmt.Fprintf(&b, "rail_daemonsets_total %d\n", len(daemonSets))

	writeMetricHeader(&b, "rail_daemonset_desired_scheduled", "Desired number of scheduled replicas per DaemonSet.", "gauge")
	for _, ds := range daemonSets {
		fmt.Fprintf(&b, "rail_daemonset_desired_scheduled{daemonset_id=\"%s\",namespace=\"%s\",name=\"%s\"} %d\n",
			escapePromLabel(ds.ID), escapePromLabel(domain.NormalizeNamespace(ds.Namespace)), escapePromLabel(ds.Name), ds.DesiredNumberScheduled)
	}

	writeMetricHeader(&b, "rail_daemonset_number_ready", "Number of ready replicas per DaemonSet.", "gauge")
	for _, ds := range daemonSets {
		fmt.Fprintf(&b, "rail_daemonset_number_ready{daemonset_id=\"%s\",namespace=\"%s\",name=\"%s\"} %d\n",
			escapePromLabel(ds.ID), escapePromLabel(domain.NormalizeNamespace(ds.Namespace)), escapePromLabel(ds.Name), ds.NumberReady)
	}

	activeJobs := 0
	for _, j := range jobs {
		if !j.Completed && !j.Deleting {
			activeJobs++
		}
	}
	writeMetricHeader(&b, "rail_jobs_total", "Total number of Jobs.", "gauge")
	fmt.Fprintf(&b, "rail_jobs_total %d\n", len(jobs))

	writeMetricHeader(&b, "rail_jobs_active_total", "Total number of incomplete non-deleting Jobs.", "gauge")
	fmt.Fprintf(&b, "rail_jobs_active_total %d\n", activeJobs)

	writeMetricHeader(&b, "rail_job_succeeded", "Succeeded container executions per Job.", "gauge")
	for _, j := range jobs {
		fmt.Fprintf(&b, "rail_job_succeeded{job_id=\"%s\",namespace=\"%s\",name=\"%s\"} %d\n",
			escapePromLabel(j.ID), escapePromLabel(domain.NormalizeNamespace(j.Namespace)), escapePromLabel(j.Name), j.Succeeded)
	}

	writeMetricHeader(&b, "rail_job_failed", "Failed container executions per Job.", "gauge")
	for _, j := range jobs {
		fmt.Fprintf(&b, "rail_job_failed{job_id=\"%s\",namespace=\"%s\",name=\"%s\"} %d\n",
			escapePromLabel(j.ID), escapePromLabel(domain.NormalizeNamespace(j.Namespace)), escapePromLabel(j.Name), j.Failed)
	}

	writeMetricHeader(&b, "rail_job_active", "Currently active container executions per Job.", "gauge")
	for _, j := range jobs {
		fmt.Fprintf(&b, "rail_job_active{job_id=\"%s\",namespace=\"%s\",name=\"%s\"} %d\n",
			escapePromLabel(j.ID), escapePromLabel(domain.NormalizeNamespace(j.Namespace)), escapePromLabel(j.Name), j.Active)
	}

	activeCronJobs := 0
	for _, cj := range cronJobs {
		if !cj.Suspend && !cj.Deleting {
			activeCronJobs++
		}
	}
	writeMetricHeader(&b, "rail_cronjobs_total", "Total number of CronJobs.", "gauge")
	fmt.Fprintf(&b, "rail_cronjobs_total %d\n", len(cronJobs))

	writeMetricHeader(&b, "rail_cronjobs_active_total", "Total number of non-suspended non-deleting CronJobs.", "gauge")
	fmt.Fprintf(&b, "rail_cronjobs_active_total %d\n", activeCronJobs)

	writeMetricHeader(&b, "rail_cronjob_active_jobs", "Number of currently active child Jobs per CronJob.", "gauge")
	for _, cj := range cronJobs {
		fmt.Fprintf(&b, "rail_cronjob_active_jobs{cronjob_id=\"%s\",namespace=\"%s\",name=\"%s\"} %d\n",
			escapePromLabel(cj.ID), escapePromLabel(domain.NormalizeNamespace(cj.Namespace)), escapePromLabel(cj.Name), len(cj.ActiveJobIDs))
	}

	writeMetricHeader(&b, "rail_statefulsets_total", "Total number of StatefulSets.", "gauge")
	fmt.Fprintf(&b, "rail_statefulsets_total %d\n", len(statefulSets))

	writeMetricHeader(&b, "rail_statefulset_replicas_desired", "Desired replica count per StatefulSet.", "gauge")
	for _, sts := range statefulSets {
		fmt.Fprintf(&b, "rail_statefulset_replicas_desired{statefulset_id=\"%s\",namespace=\"%s\",name=\"%s\"} %d\n",
			escapePromLabel(sts.ID), escapePromLabel(domain.NormalizeNamespace(sts.Namespace)), escapePromLabel(sts.Name), sts.Replicas)
	}

	writeMetricHeader(&b, "rail_statefulset_replicas_ready", "Ready replica count per StatefulSet.", "gauge")
	for _, sts := range statefulSets {
		fmt.Fprintf(&b, "rail_statefulset_replicas_ready{statefulset_id=\"%s\",namespace=\"%s\",name=\"%s\"} %d\n",
			escapePromLabel(sts.ID), escapePromLabel(domain.NormalizeNamespace(sts.Namespace)), escapePromLabel(sts.Name), sts.ReadyReplicas)
	}

	// 新增独立命名空间级聚合指标，保持既有容器/部署/事件指标标签集合不变，避免破坏 Phase 1-7 既有告警规则。
	nsSet := make(map[string]struct{}, len(namespaces))
	nsContainers := make(map[string]int)
	nsDeployments := make(map[string]int)
	quotaNamespaces := make([]domain.NamespaceRecord, 0, len(namespaces))
	for _, ns := range namespaces {
		nsSet[ns.Name] = struct{}{}
		if ns.HardQuota != nil {
			quotaNamespaces = append(quotaNamespaces, ns)
		}
	}
	for _, c := range containers {
		ns := domain.NormalizeNamespace(c.Namespace)
		nsSet[ns] = struct{}{}
		nsContainers[ns]++
	}
	for _, d := range deployments {
		ns := domain.NormalizeNamespace(d.Namespace)
		nsSet[ns] = struct{}{}
		nsDeployments[ns]++
	}
	nsKeys := make([]string, 0, len(nsSet))
	for ns := range nsSet {
		nsKeys = append(nsKeys, ns)
	}
	sort.Slice(nsKeys, func(i, j int) bool {
		ei, ej := escapePromLabel(nsKeys[i]), escapePromLabel(nsKeys[j])
		if ei != ej {
			return ei < ej
		}
		return nsKeys[i] < nsKeys[j]
	})
	sort.Slice(quotaNamespaces, func(i, j int) bool {
		ei, ej := escapePromLabel(quotaNamespaces[i].Name), escapePromLabel(quotaNamespaces[j].Name)
		if ei != ej {
			return ei < ej
		}
		return quotaNamespaces[i].Name < quotaNamespaces[j].Name
	})

	writeMetricHeader(&b, "rail_namespaces_total", "Total number of registered namespaces.", "gauge")
	fmt.Fprintf(&b, "rail_namespaces_total %d\n", len(namespaces))

	writeMetricHeader(&b, "rail_namespace_containers_total", "Number of containers per normalized namespace.", "gauge")
	for _, ns := range nsKeys {
		fmt.Fprintf(&b, "rail_namespace_containers_total{namespace=\"%s\"} %d\n",
			escapePromLabel(ns), nsContainers[ns])
	}

	writeMetricHeader(&b, "rail_namespace_deployments_total", "Number of deployments per normalized namespace.", "gauge")
	for _, ns := range nsKeys {
		fmt.Fprintf(&b, "rail_namespace_deployments_total{namespace=\"%s\"} %d\n",
			escapePromLabel(ns), nsDeployments[ns])
	}

	writeMetricHeader(&b, "rail_namespace_quota_cpu_millis", "Configured hard CPU quota per namespace in millicores (0 = unlimited).", "gauge")
	for _, ns := range quotaNamespaces {
		fmt.Fprintf(&b, "rail_namespace_quota_cpu_millis{namespace=\"%s\"} %d\n",
			escapePromLabel(ns.Name), ns.HardQuota.CPUMillis)
	}

	writeMetricHeader(&b, "rail_namespace_quota_memory_mb", "Configured hard memory quota per namespace in MB (0 = unlimited).", "gauge")
	for _, ns := range quotaNamespaces {
		fmt.Fprintf(&b, "rail_namespace_quota_memory_mb{namespace=\"%s\"} %d\n",
			escapePromLabel(ns.Name), ns.HardQuota.MemoryMB)
	}

	writeMetricHeader(&b, "rail_namespace_quota_max_containers", "Configured hard container count quota per namespace (0 = unlimited).", "gauge")
	for _, ns := range quotaNamespaces {
		fmt.Fprintf(&b, "rail_namespace_quota_max_containers{namespace=\"%s\"} %d\n",
			escapePromLabel(ns.Name), ns.HardQuota.MaxContainers)
	}

	if st, ok := s.raftStatus(); ok {
		nodeLabel := escapePromLabel(st.NodeID)
		writeMetricHeader(&b, "rail_raft_role", "Current Raft role of this master node (1 for active role).", "gauge")
		roles := []string{
			string(raft.RoleCandidate),
			string(raft.RoleFollower),
			string(raft.RoleLeader),
			string(raft.RolePreCandidate),
		}
		matched := false
		activeRole := string(st.Role)
		for _, role := range roles {
			val := 0
			if activeRole == role {
				val = 1
				matched = true
			}
			fmt.Fprintf(&b, "rail_raft_role{node_id=\"%s\",role=\"%s\"} %d\n",
				nodeLabel, escapePromLabel(role), val)
		}
		if !matched && activeRole != "" {
			fmt.Fprintf(&b, "rail_raft_role{node_id=\"%s\",role=\"%s\"} 1\n",
				nodeLabel, escapePromLabel(activeRole))
		}

		writeMetricHeader(&b, "rail_raft_term", "Current Raft term of this master node.", "gauge")
		fmt.Fprintf(&b, "rail_raft_term{node_id=\"%s\"} %d\n", nodeLabel, st.Term)

		writeMetricHeader(&b, "rail_raft_commit_index", "Highest Raft log index known to be committed.", "gauge")
		fmt.Fprintf(&b, "rail_raft_commit_index{node_id=\"%s\"} %d\n", nodeLabel, st.CommitIndex)

		writeMetricHeader(&b, "rail_raft_applied_index", "Highest Raft log index applied to the state machine.", "gauge")
		fmt.Fprintf(&b, "rail_raft_applied_index{node_id=\"%s\"} %d\n", nodeLabel, st.AppliedIndex)
	}

	w.Header().Set("Content-Type", prometheusContentType)
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(b.String()))
}

func (s *server) raftStatus() (raft.Status, bool) {
	ri, ok := s.inspector.(RaftInspector)
	if !ok || ri == nil {
		return raft.Status{}, false
	}
	return ri.RaftStatus(), true
}

func buildRaftSummary(st raft.Status) *RaftSummary {
	peers := make([]RaftPeerSummary, 0, len(st.Peers))
	for _, p := range st.Peers {
		var lastAck string
		if !p.LastAckAt.IsZero() {
			lastAck = p.LastAckAt.UTC().Format(time.RFC3339Nano)
		}
		peers = append(peers, RaftPeerSummary{
			ID:         p.ID,
			Address:    p.Address,
			MatchIndex: p.MatchIndex,
			NextIndex:  p.NextIndex,
			LastAckAt:  lastAck,
			Healthy:    p.Healthy,
		})
	}
	sort.Slice(peers, func(i, j int) bool {
		return peers[i].ID < peers[j].ID
	})
	return &RaftSummary{
		NodeID:       st.NodeID,
		Role:         string(st.Role),
		IsLeader:     st.Role == raft.RoleLeader,
		Term:         st.Term,
		LeaderID:     st.LeaderID,
		LeaderAddr:   st.LeaderAddr,
		CommitIndex:  st.CommitIndex,
		AppliedIndex: st.AppliedIndex,
		LastLogIndex: st.LastLogIndex,
		SnapshotIdx:  st.SnapshotIndex,
		Peers:        peers,
	}
}

func (s *server) sortedNodes() []domain.NodeRecord {
	nodes := s.inspector.ListNodes()
	out := make([]domain.NodeRecord, len(nodes))
	copy(out, nodes)
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

func (s *server) sortedContainers() []domain.ContainerRecord {
	containers := s.inspector.ListContainers()
	out := make([]domain.ContainerRecord, len(containers))
	copy(out, containers)
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

func (s *server) sortedDeployments() []domain.DeploymentRecord {
	di, ok := s.inspector.(DeploymentInspector)
	if !ok || di == nil {
		// 兼容未实现 DeploymentInspector 的旧桩对象，始终返回非 nil 空切片以便 JSON 输出 []。
		return []domain.DeploymentRecord{}
	}
	deps := di.ListDeployments()
	if len(deps) == 0 {
		return []domain.DeploymentRecord{}
	}
	out := make([]domain.DeploymentRecord, len(deps))
	copy(out, deps)
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

func (s *server) sortedNamespaces() []domain.NamespaceRecord {
	ni, ok := s.inspector.(NamespaceInspector)
	if !ok || ni == nil {
		// 兼容未实现 NamespaceInspector 的旧桩对象，始终返回非 nil 空切片以便 JSON 输出 []。
		return []domain.NamespaceRecord{}
	}
	namespaces := ni.ListNamespaces()
	if len(namespaces) == 0 {
		return []domain.NamespaceRecord{}
	}
	out := make([]domain.NamespaceRecord, len(namespaces))
	copy(out, namespaces)
	sort.Slice(out, func(i, j int) bool {
		return out[i].Name < out[j].Name
	})
	return out
}

func (s *server) sortedServices() []domain.ServiceRecord {
	si, ok := s.inspector.(ServiceInspector)
	if !ok || si == nil {
		// 兼容未实现 ServiceInspector 的旧桩对象，始终返回非 nil 空切片以便 JSON 输出 []。
		return []domain.ServiceRecord{}
	}
	services := si.ListServices()
	if len(services) == 0 {
		return []domain.ServiceRecord{}
	}
	out := make([]domain.ServiceRecord, len(services))
	copy(out, services)
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

func (s *server) sortedEndpoints() []domain.EndpointsRecord {
	si, ok := s.inspector.(ServiceInspector)
	if !ok || si == nil {
		// 兼容未实现 ServiceInspector 的旧桩对象，始终返回非 nil 空切片以便 JSON 输出 []。
		return []domain.EndpointsRecord{}
	}
	endpoints := si.ListEndpoints()
	if len(endpoints) == 0 {
		return []domain.EndpointsRecord{}
	}
	out := make([]domain.EndpointsRecord, len(endpoints))
	copy(out, endpoints)
	sort.Slice(out, func(i, j int) bool {
		return out[i].ServiceID < out[j].ServiceID
	})
	return out
}

func (s *server) sortedHPAs() []domain.HPARecord {
	hi, ok := s.inspector.(HPAInspector)
	if !ok || hi == nil {
		// 兼容未实现 HPAInspector 的旧桩对象，始终返回非 nil 空切片以便 JSON 输出 []。
		return []domain.HPARecord{}
	}
	items := hi.ListHPAs()
	if len(items) == 0 {
		return []domain.HPARecord{}
	}
	out := make([]domain.HPARecord, len(items))
	copy(out, items)
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

func (s *server) sortedDaemonSets() []domain.DaemonSetRecord {
	di, ok := s.inspector.(DaemonSetInspector)
	if !ok || di == nil {
		return []domain.DaemonSetRecord{}
	}
	items := di.ListDaemonSets()
	if len(items) == 0 {
		return []domain.DaemonSetRecord{}
	}
	out := make([]domain.DaemonSetRecord, len(items))
	copy(out, items)
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

func (s *server) sortedJobs() []domain.JobRecord {
	ji, ok := s.inspector.(JobInspector)
	if !ok || ji == nil {
		return []domain.JobRecord{}
	}
	items := ji.ListJobs()
	if len(items) == 0 {
		return []domain.JobRecord{}
	}
	out := make([]domain.JobRecord, len(items))
	copy(out, items)
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

func (s *server) sortedCronJobs() []domain.CronJobRecord {
	ci, ok := s.inspector.(CronJobInspector)
	if !ok || ci == nil {
		return []domain.CronJobRecord{}
	}
	items := ci.ListCronJobs()
	if len(items) == 0 {
		return []domain.CronJobRecord{}
	}
	out := make([]domain.CronJobRecord, len(items))
	copy(out, items)
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

func (s *server) sortedStatefulSets() []domain.StatefulSetRecord {
	si, ok := s.inspector.(StatefulSetInspector)
	if !ok || si == nil {
		return []domain.StatefulSetRecord{}
	}
	items := si.ListStatefulSets()
	if len(items) == 0 {
		return []domain.StatefulSetRecord{}
	}
	out := make([]domain.StatefulSetRecord, len(items))
	copy(out, items)
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out
}

func (s *server) snapshotStatsNonNil() map[string]domain.ContainerStats {
	stats := s.inspector.SnapshotStats()
	if stats == nil {
		return map[string]domain.ContainerStats{}
	}
	return stats
}

func writeMetricHeader(b *strings.Builder, name, help, metricType string) {
	fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, metricType)
}

// escapePromLabel 按 Prometheus exposition text v0.0.4 规范严格转义反斜杠、双引号与换行符，
// 防止节点 ID 或容器名称中的特殊字符破坏样本行语法或注入伪造指标。
func escapePromLabel(v string) string {
	var b strings.Builder
	b.Grow(len(v))
	for i := 0; i < len(v); i++ {
		switch v[i] {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		default:
			b.WriteByte(v[i])
		}
	}
	return b.String()
}

func setSSEHeaders(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
}

func writeSSEJSON(w http.ResponseWriter, flusher http.Flusher, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "data: %s\n\n", raw); err != nil {
		return err
	}
	flusher.Flush()
	return nil
}

func writeJSON(w http.ResponseWriter, code int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeGRPCError(w http.ResponseWriter, err error) {
	st, ok := status.FromError(err)
	if !ok {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	switch st.Code() {
	case codes.NotFound:
		http.Error(w, st.Message(), http.StatusNotFound)
	case codes.InvalidArgument:
		http.Error(w, st.Message(), http.StatusBadRequest)
	case codes.FailedPrecondition:
		http.Error(w, st.Message(), http.StatusConflict)
	case codes.Unavailable:
		http.Error(w, st.Message(), http.StatusServiceUnavailable)
	case codes.DeadlineExceeded:
		http.Error(w, st.Message(), http.StatusGatewayTimeout)
	default:
		http.Error(w, st.Message(), http.StatusInternalServerError)
	}
}

func isValidContainerID(id string) bool {
	if id == "" || id == "." || id == ".." || strings.TrimSpace(id) != id {
		return false
	}
	if strings.ContainsAny(id, `/\`) {
		return false
	}
	for i := 0; i < len(id); i++ {
		if id[i] < 0x20 || id[i] == 0x7f {
			return false
		}
	}
	return true
}

func parseBoolFlag(raw string) bool {
	v := strings.TrimSpace(raw)
	return v == "1" || strings.EqualFold(v, "true")
}

func matchEventFilter(ev domain.EventRecord, filter store.EventFilter) bool {
	// 与 store.Engine 和控制面保持精确等值匹配：按租户筛选时显式排除 Namespace 为空的集群级事件，
	// 防止节点或 Raft 等全局事件混入指定租户的实时 SSE 流。
	if filter.Namespace != "" && ev.Namespace != filter.Namespace {
		return false
	}
	if filter.ResourceKind != "" && ev.ResourceKind != filter.ResourceKind {
		return false
	}
	if filter.ResourceID != "" && ev.ResourceID != filter.ResourceID {
		return false
	}
	if filter.NodeID != "" && ev.NodeID != filter.NodeID {
		return false
	}
	if filter.Reason != "" && ev.Reason != filter.Reason {
		return false
	}
	return true
}
