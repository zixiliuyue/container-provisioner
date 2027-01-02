# Container Provisioning Engine（容器供应引擎）

[![CI](https://github.com/zixiliuyue/container-provisioner/actions/workflows/ci.yml/badge.svg)](https://github.com/zixiliuyue/container-provisioner/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/zixiliuyue/container-provisioner.svg)](https://pkg.go.dev/github.com/zixiliuyue/container-provisioner)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

[English](README.md) | 简体中文

基于 Go 与 gRPC 的分布式容器供应引擎，采用**控制面与执行面通过 `RuntimeDriver` 严格解耦**的分层架构：

- **Phase 1（已完成）**：纯 Go 控制面（强一致 WAL/Snapshot 存储、多维资源与端口调度器、节点租约心跳、期望/实际双状态机对账、`PlacementEpoch` 脑裂围栏）、Node Agent（局部指数退避重启与 Fence 清理）、`SimDriver` / `ProcDriver` 双执行驱动、`rail-master` / `rail-agent` / `railctl` 三大 CLI 与端到端混沌验收套件。
- **Phase 2（已完成核心实现与验收套件）**：在完全不变更控制面与 `RuntimeDriver` 契约的前提下，挂载原生 Linux 隔离执行驱动 `LinuxDriver`（`PID/UTS/IPC/Mount/Net` Namespaces、三管道自举、`pivot_root`、cgroup v1/v2 自适应限额、`vishvananda/netlink` `rail0` 网桥/IPAM/纯 Go TCP 端口代理）；真实隔离验证需在具备 `CAP_SYS_ADMIN`/`CAP_NET_ADMIN` 的特权 Linux 主机执行。
- **Phase 3（已完成）**：健康探针（`http`/`tcp`/`exec` `LivenessProbe` 与 `ReadinessProbe`）、有界集群事件账本（`ListEvents` / `StreamEvents`）、三驱动统一 `Stats` 指标采集（`Sim` / `/proc` / cgroup v1&v2）与内存态汇总缓存（零 WAL 写放大）、双向流式 `Exec`（PTY 伪终端 + CGO `nsexec` / `!cgo` `nsenter`）、可选内置零构建 Web 监控看板与 Prometheus `/metrics`（`-http-listen`），以及 `railctl` `events` / `exec` / `top` / 探针参数与 `-output table` 输出。
- **Phase 4（已完成）**：纯 Go Raft 共识高可用（`PreVote`、`CheckQuorum`、`ReadIndex`、CRC32 WAL、分块快照）与 `store.RaftStore` 复制状态机、Leader 选举租约宽限窗口、`GetClusterStatus` 与 `x-rail-leader-addr` 寻主提示、零依赖全链路 mTLS 角色/NodeID 鉴权（`internal/tlsx`）、`api/v1.LeaderPool` 自动故障转移、Follower 日志 HTTP `409 Conflict` 拦截与 HTTPS/mTLS Web UI（`-http-tls-*`）、`railctl cluster` / `create` 自动 UUID / `events -follow` 无缝续订 / `exec` 失主断开提示，以及 3 节点 mTLS 故障转移与 `PreVote` 分区混沌测试。
- **Phase 5（已完成）**：纯 Go OCI Distribution v2 镜像拉取客户端（`internal/oci`，支持 TLS/CA/`auth.json`/Bearer 鉴权）、本地 CAS 缓存（`images/blobs`、`layers/<hex>.meta.json` whiteout 侧车、`refs`）、Single-Flight 去重拉取与 `ImageConfig` 继承；Agent `ImageDriver` 锁外异步拉取与 `domain.ErrPermanent` 永久失败快速短路；OverlayFS（`-storage-driver=auto|overlay|vfs`，不静默回退 VFS）、白名单宿主机 Bind 挂载（`-volume-allowed-prefixes`）与持久化命名卷（`PinnedNodeID` 调度亲和）、`ReadOnlyRootfs`；以及零 CGO cBPF Seccomp-BPF（`amd64`/`arm64`）、最小特权/非根用户降权链与 `SimDriver`/`ProcDriver` Fail-Closed 拦截。
- **Phase 6（已完成）**：一等公民多副本 `DeploymentRecord` 与有界 `Revisions`（`RollingUpdate`/`Recreate`、`MaxSurge`/`MaxUnavailable`、`Paused`、`Deleting`、回滚时按 `SpecHash` 复用健康副本）、节点 `Node.Taints` 与容器 `ContainerSpec.Tolerations`（`NoSchedule`、`PreferNoSchedule`、`NoExecute` 及跨切主崩溃安全的 `TaintEvictAfter` 宽限驱逐）、`NodeAffinity`/`ContainerAffinity`/`ContainerAntiAffinity`（自定义 `TopologyKey` 与 `node`/`hostname` 回退）、`schedMu` + `StateEngine` 硬约束双保险校验、`ControlPlaneService` 10 项新增 RPC 与 `LeaderPool` 重试矩阵、`railctl deploy`/`railctl taint`、只读 Web UI 与 Prometheus `rail_deployment*` 指标，以及 3 节点 Raft HA + mTLS 故障转移集成测试。
- **Phase 8（已完成）**：多租户命名空间、硬配额与细粒度 RBAC（`NamespaceRecord`、`ResourceQuotaSpec`、`PolicyRule`、`RoleRecord`、`RoleBindingRecord`、`Principal`）、分桶幂等键隔离（`"ns:"`、`"dep:"`）与跨租户同名工作负载共存、非空 `DeleteNamespace` 守卫与局部 RBAC 级联清理、`tlsx.ExtractPrincipal`（仅读取 `VerifiedChains[0][0]`）、38 个 `ControlPlaneService` RPC fail-closed 鉴权与集群级节流 `RBACDenied` 审计、`rail-master -rbac-enabled`/`-rbac-admins`、`railctl -n`/`ns`/`role`/`rolebinding`、只读 Web UI `?namespace=` 筛选与 Prometheus `rail_namespace*` 指标，以及 3 节点 Raft HA 多租户故障转移 E2E 测试。
- **Phase 10（已完成）**：动态 Raft 单步成员变更（`EntryConfChange`、`AddClusterMember`/`RemoveClusterMember`、`rail-master -join`、`railctl cluster add-member|remove-member`）、快照 v2（`0x52414632` 含 `SnapshotMeta.Peers`）、非成员投票门控与 `EvictPeer`；`tlsx.CertReloader` 零重启 mTLS 热轮换（`-tls-reload-interval`、`SIGHUP`、`SessionTicketsDisabled` 与 Raft/Agent/WebUI 连接重置钩子）；以及 `oci.Store` `PinRef` + 两阶段 GC、`LinuxDriver` overlay/容器目录清理、Agent 防 TOCTOU 拉取 Pin 保护、`[Low, High]` 滞回环路（`-gc-*`）与控制面三态 `DiskPressure` 污点 CAS（`node.rail.io/disk-pressure`）。
- **Phase 11（已完成）**：高级工作负载与弹性伸缩（`HPA` / `DaemonSet` / `Job` / `CronJob` / `StatefulSet`），新增 28 个 `ControlPlaneService` RPC（当前 `ControlPlaneService` 共 **74** 个 RPC：**71** 个 Unary + **3** 个流式；全量 4 大 gRPC 服务合计 **85** 个 RPC），统一 9 类保留幂等前缀（`dep:`、`ns:`、`svc:`、`hpa:`、`ds:`、`job:`、`cj:`、`cjslot:`、`sts:`）；新鲜指标 `HPA`（`<=15s`、`±10%` 死区、独立升降冷却）、污点感知 `DaemonSet`、`Job` 与 5 段 UTC `CronJob`（`Allow`/`Forbid`/`Replace` + `cjslot:` 槽位去重）、`OrderedReady`/`Parallel` `StatefulSet`（独占哈希 PVC）、`ContainerAssignment.Hostname` 与 Headless 单副本 `<pod>.<svc>.<ns>.svc.<clusterDomain>` `A`/`SRV` 解析、失联/离线 `NoExecute` 围栏与 `ForceDeleteStatefulSetPod` 解锁、`railctl hpa|ds|job|cronjob|sts`，以及只读 WebUI `3×4` KPI 网格、单一 Tab 切换 `#workloads-panel` 与 Prometheus `rail_hpa*`/`rail_daemonset*`/`rail_job*`/`rail_cronjob*`/`rail_statefulset*` 指标。
- **Phase 12（已完成）**：真机特权 Linux 执行面零跳过门禁（0 SKIP）与全栈混沌 E2E，集中封装 `CapEff` 位掩码探测（`HasContainerPrivileges` / `HasCapSysAdmin`）与 `TestingFatalSkipper`（生产 `rail-agent` 零 `"testing"` 依赖）、`RAIL_REQUIRE_PRIVILEGED=1` 严格 fail-closed 门禁、离线 `ResolveTestWorkloadBinary`（`RAIL_TESTWORKLOAD_BIN`）、覆盖 `internal/runtime/linux`（6 个）与 `test/linux_e2e`（3 个，新增 `TestPrivilegedProdClusterEndToEndChaos`）共 **9** 个特权测试入口，并配套 `scripts/run-privileged-e2e.sh`、`Makefile`（`build-linux-e2e` / `test-linux-priv-strict`）及手动触发工作流 `.github/workflows/privileged-linux-e2e.yml`。

---

## 1. 总体架构

```text
[CLI: railctl]                                        [浏览器 / Prometheus]
      │  gRPC (ControlPlaneService)                         │ HTTP（可选 -http-listen）
      ▼                                                     ▼
┌─────────────────────────────────────────────────────────────────────────┐
│ Control Plane (cmd/rail-master -> internal/controlplane + webui)        │
│  ├─ API Server   Create/Get/List/Start/Stop/Delete/Logs/Nodes/Drain     │
│  │               Events/Stats/Exec/Cluster, SetNodeTaints, Deployments  │
│  ├─ Store        CRC32 WAL / RaftStore + 原子快照 + 有界 EventRecord    │
│  ├─ Telemetry    内存态 Stats 缓存（仅随心跳更新，不写 WAL）             │
│  ├─ Scheduler    资源/端口/Labels/Taints/Affinity/AntiAffinity 过滤评分 │
│  ├─ Reconciler   租约重调度、NoExecute 驱逐、Deployments、Drain、Fence  │
│  └─ Web UI       go:embed 只读看板、SSE /api/v1/events & logs、/metrics │
└──────────────▲──────────────────────────────────▲───────────────────────┘
               │ gRPC (AgentControlService)       │ gRPC (NodeAgentService)
     Register / Heartbeat(Stats+Events)     Dispatch / Stop / Logs / Exec / Stats
               │                                  │
┌──────────────┴──────────────────────────────────┴───────────────────────┐
│ Node Agent (cmd/rail-agent -> internal/agent)                           │
│  ├─ Probe Runner      HTTP / TCP / Exec 存活与就绪探针                  │
│  ├─ Heartbeat Loop    上报运行态、Ready、RestartCount、Stats 与事件批次 │
│  ├─ Reconcile Worker  执行启停、FenceStops 强制清理与指数退避重启       │
│  └─ RuntimeDriver     统一容器运行时抽象边界（含 Stats 与 Exec）        │
│       ├─ [Phase 1] SimDriver   内存确定性模拟 + 故障注入 + 端口记账     │
│       ├─ [Phase 1] ProcDriver  宿主机进程组子进程 + /proc 采样 + PTY    │
│       └─ [Phase 2/3] LinuxDriver Namespaces + cgroup v1/v2 + nsexec     │
└─────────────────────────────────────────────────────────────────────────┘
```

### 仓库目录结构

| 路径 | 说明 |
| --- | --- |
| `api/proto/v1`, `api/v1` | 规范 `.proto` IDL 与零 `protoc` HTTP/2 JSON gRPC 编解码及 `ServiceDesc` |
| `cmd/rail-master` | 控制面守护进程入口（支持可选 `-http-listen` 监控看板与 `/metrics`） |
| `cmd/rail-agent` | Node Agent 入口（`-driver=sim\|proc\|linux`，含 `__container-init__`/`__container-exec__` 哨兵） |
| `cmd/railctl` | 统一 CLI，覆盖容器、`deploy`、`taint`、探针、日志、事件、交互式 `exec`、`top`、`nodes`、`drain`、`uncordon` 与 `cluster` |
| `cmd/testworkload` | 零 CGO 静态测试靶程序（`info`、`serve`、`exit`、`alloc`、`echo`） |
| `internal/domain` | 核心领域类型（`DeploymentRecord`、`Taint`、`Toleration`、`AffinitySpec`、`ProbeSpec`、`EventRecord`、`ContainerStats`、`VolumeMount`、`SecuritySpec`、`ErrPermanent`）、匹配原语与双状态机 |
| `internal/oci` | 纯 Go OCI Distribution v2 客户端、镜像引用解析、本地 CAS 缓存、Single-Flight 拉取、`.wh.*` whiteout 提取与 `ImageConfig` 继承解析 |
| `internal/raft` | 纯 Go Raft 共识引擎（`PreVote`、`CheckQuorum`、`ReadIndex`、CRC32 WAL、分块快照） |
| `internal/tlsx` | 零依赖 TLS 1.2+ / mTLS 构造器、角色/NodeID gRPC 拦截器与 `GenerateTestPKI` |
| `internal/store` | `StateEngine`、`Backend` 接口、单机 WAL 存储、`RaftStore`、Deployments/Taints 持久化与有界事件账本 |
| `internal/scheduler` | `BinPack` / `Spread` 调度放置，端口/标签/污点/亲和性/反亲和性过滤与分层评分 |
| `internal/controlplane` | gRPC API 处理器、`Deployment` 与 `NoExecute` 对账器、`schedMu`、事件流、Stats 缓存与双向 `Exec` 代理 |
| `internal/agent` | 心跳/对账循环、探针执行器、Stats 采样器、事件缓冲与 `Exec` 服务端 |
| `internal/webui` | 内嵌零构建 HTML/CSS/JS 监控看板（含只读 Deployments 与节点污点视图）、JSON/SSE API 与 Prometheus `/metrics` |
| `internal/runtime/...` | `RuntimeDriver`（`Stats`/`Exec`/`ImageDriver`）、`PortAllocator`、`pty_linux`、`sim`、`proc`、`linux`（OverlayFS、持久卷、Seccomp-BPF） |
| `test/chaos` | 资源超卖、分区脑裂围栏、WAL 恢复、CLI 冒烟、Phase 3、Phase 4 Raft HA/mTLS 故障转移与 Phase 10 动态扩缩容/TLS 热轮换/磁盘压力混沌测试 |
| `test/linux_e2e` | 全栈 `LinuxDriver` E2E 测试套件（含 `Exec`、cgroup 指标与 OCI/卷/安全测试，非特权环境自动跳过） |
| `docs/architecture.md` | 完整架构规范、WAL 格式、探针/事件/Exec/WebUI、Raft HA、Phase 5 OCI/OverlayFS/Seccomp-BPF 与 Phase 6 Deployment/Affinity/Taints 设计 |

完整架构与设计取舍详见 [docs/architecture.md](docs/architecture.md)。

---

## 2. 双状态机与 Epoch 脑裂围栏

- **双状态分离**：控制面分别记录 `DesiredState`（`Running` / `Stopped` / `Deleted`）与 `ActualState`（`Pending` / `Scheduled` / `Starting` / `Running` / `Stopping` / `Stopped` / `Failed`）。
  - 合法状态迁移表由 `internal/domain.CanTransitionActual` 强制校验，阻止状态倒流与非法跳变。
  - 节点状态独立拆分为 `Connectivity`（`Ready` / `Unreachable` / `Offline`）与 `Draining bool`，避免失联节点重连恢复 `Ready` 时误清除人工排空标记。
- **资源与端口记账**：
  - 节点维护 `Capacity`、`Allocated`（`CPUMillis` / `MemoryMB` / `DiskMB`）与 `AllocatedPorts`（`HostPort -> ContainerID`）。
  - 容器 `Stop` 或永久 `Failed` 后释放计算资源与宿主机端口，保留 `DiskMB` 预占直到彻底 `Delete`。
  - `HostPort > 0` 在调度事务内原子预留，防并发抢占；`HostPort == 0` 由节点 `PortAllocator` 动态分配并通过心跳回传。
- **PlacementEpoch 围栏（Fencing）**：
  - 容器每次被调度或因节点失联/Drain 迁移至新节点时，单调递增 `PlacementEpoch`。
  - 当网络分区中的旧节点恢复心跳并携带旧 `(NodeID, Epoch)` 上报时，控制面拦截该上报且不修改当前状态，同时在 `HeartbeatResp.FenceStops` 中下发强制终止指令；旧节点收到后立即终止并移除残留僵尸实例，消除双活脑裂。
- **彻底删除与幂等键墓碑**：
  - `CreateContainer` 按 `IdempotencyKey + SpecHash` 防重重放。
  - 容器彻底删除后，活跃记录与 `DiskMB` 被清除，同时保留轻量 `IdempotencyRecord{Deleted: true}` 墓碑；对已删除键的延迟重试返回 `codes.FailedPrecondition`，防止误复活。

---

## 3. WAL 与快照存储格式

`internal/store` 使用纯 Go 标准库实现零 CGO 依赖的崩溃安全存储：

- **数据目录文件**：
  - `state.wal`：追加写预写日志（每次提交写入完整实体快照并 `fsync`）。
  - `state.snap`：原子压缩快照（写 `state.snap.tmp` -> `fsync` -> `rename` 覆盖 `state.snap`）。
- **WAL 单帧二进制格式（大端序）**：

```text
+------------------+--------------------+------------------+-----------------------+
| Magic (4 Bytes)  | PayloadLen (4 B)   | CRC32 (4 Bytes)  | JSON Payload (N B)    |
| 0x5241494C "RAIL"| uint32 <= 64 MiB   | IEEE CRC32       | walRecord UTF-8 JSON  |
+------------------+--------------------+------------------+-----------------------+
```

- **崩溃恢复策略**：
  - 文件末尾半帧（不足帧头、payload 截断）或最后一条帧 CRC/JSON 损坏视为掉电尾写中断，启动时安全截断回上一合法偏移并保留全部已提交前缀。
  - 文件中间出现非末尾损坏帧时拒绝启动并显式报错，防止静默丢数据。
- **自动压缩**：追加帧数达到 `-compact-threshold`（默认 `128`）时自动生成新快照并重置 WAL；若写后压缩失败，事务本身已落盘提交，仅记录告警而不向客户端误报错。

---

## 4. gRPC 契约

规范 Protobuf IDL 位于 `api/proto/v1/provisioner.proto`。在无 `protoc` 环境下，`api/v1` 基于 `google.golang.org/grpc v1.58.1` 注册自定义 JSON Codec（`application/grpc+json`）与显式 `grpc.ServiceDesc`，完整保留真实 HTTP/2 传输、Unary/Server-Stream RPC 与标准 Status Code。

| 服务 | RPC 方法 | 语义 |
| --- | --- | --- |
| `ControlPlaneService` | `CreateContainer` | 校验并入库，支持 `IdempotencyKey` 与 `FailFast` |
| `ControlPlaneService` | `GetContainer` / `ListContainers` | 按 ID 查询或按节点/双状态过滤列表 |
| `ControlPlaneService` | `StopContainer` / `StartContainer` | 启停切换，停稳释放计算与端口、保留磁盘 |
| `ControlPlaneService` | `DeleteContainer` | 标记删除并在 Agent 确认/节点离线后终结写入墓碑 |
| `ControlPlaneService` | `StreamContainerLogs` | 服务端流式透明代理对应 Node Agent 日志 |
| `ControlPlaneService` | `ListNodes` / `DrainNode` / `UncordonNode` | 查询节点账本、排空（可选驱逐重调度）与恢复调度 |
| `ControlPlaneService` | `ListEvents` / `StreamEvents` | 查询有界事件账本或实时流式订阅（支持游标 `SinceSeq` 与回放 `Limit`） |
| `ControlPlaneService` | `GetContainerStats` | 查询控制面内存态汇总的容器 CPU/内存/PID 指标 |
| `ControlPlaneService` | `ExecContainer` | 双向流式透明代理到目标节点 `NodeAgentService.Exec` |
| `ControlPlaneService` | `GetClusterStatus` | 查询节点 Raft 角色、Term、提交/应用水位与 Peer 健康状态（Leader/Follower 均可用） |
| `ControlPlaneService` | `AddClusterMember` / `RemoveClusterMember` | 在 Raft Leader 上执行单步成员扩容/缩容（需 `ResourceCluster` `create`/`delete` 权限，禁止 `Unavailable` 盲目重试） |
| `ControlPlaneService` | `SetNodeTaints` | 原子“先 `Remove` 后 `Upsert`”维护节点污点，支持可选 `ExpectedVersion` CAS |
| `ControlPlaneService` | `CreateDeployment` | 创建多副本 Deployment（初始 `Revision=1`），支持 `IdempotencyKey` 与模板校验 |
| `ControlPlaneService` | `GetDeployment` / `ListDeployments` | 按 ID 或唯一活跃名称查询单个 Deployment，或按 ID 升序列出全部 Deployment |
| `ControlPlaneService` | `UpdateDeployment` | 更新模板、策略或历史修订上限（支持 `ExpectedVersion` CAS；仅模板哈希变化时递增 `CurrentRevision`） |
| `ControlPlaneService` | `ScaleDeployment` | 仅修改绝对目标副本数 `Replicas`（不变更 `SpecHash` 或 `CurrentRevision`） |
| `ControlPlaneService` | `RollbackDeployment` | 回退至指定或上一历史修订（`Revision=0`），支持 `ExpectedVersion` CAS 并递增生成新代次 |
| `ControlPlaneService` | `PauseDeployment` / `ResumeDeployment` | 幂等暂停或恢复对账扩缩容与滚动替换 |
| `ControlPlaneService` | `DeleteDeployment` | 幂等置位 `Deleting=true`，触发托管子容器级联停删与终结清理 |
| `RaftService` | `RequestVote` / `AppendEntries` / `InstallSnapshot` | Raft 选主（含 `PreVote`）、心跳与日志复制、分块快照安装（仅放行 `OU=master`） |
| `AgentControlService` | `RegisterNode` / `Heartbeat` / `DeregisterNode` | 节点注册、心跳上报（含 `Ready`/`RestartCount`/`Stats`/`Events`）与下发 `FenceStops`、优雅下线 |
| `NodeAgentService` | `DispatchContainer` / `StopContainer` / `StreamLogs` | 控制面主动推送容器分配、停止清理与拉取日志流 |
| `NodeAgentService` | `Exec` / `GetStats` | 本地驱动双向流式命令执行（支持 PTY 与 resize）及实时按需指标采集 |

---

## 5. 快速开始

### 5.1 安装、测试与构建

```bash
# 通过 Go 工具链直接安装 CLI 与服务端二进制
go install github.com/zixiliuyue/container-provisioner/cmd/rail-master@latest
go install github.com/zixiliuyue/container-provisioner/cmd/rail-agent@latest
go install github.com/zixiliuyue/container-provisioner/cmd/railctl@latest

# 运行全仓单元、集成与端到端混沌测试（开启竞态检测）
make test-race

# 构建 rail-master / rail-agent / railctl 到 ./bin/
make build

# 查看本地多进程演示集群完整命令（单机或 3 节点 Raft HA + mTLS）
make demo-cluster
make demo-cluster-ha
```

### 5.2 本地多进程集群演示（1 Master + 2 Agent + railctl）

```bash
# 终端 1：启动控制面（可选 -strategy BinPack 或 Spread；可选 -http-listen 开启内置 Web 看板与 /metrics）
./bin/rail-master \
  -listen 127.0.0.1:9090 \
  -http-listen 127.0.0.1:8080 \
  -data-dir /tmp/rail-master-data \
  -strategy BinPack

# 终端 2：启动 node-1（ProcDriver，真实宿主机子进程）
./bin/rail-agent \
  -node-id node-1 \
  -master 127.0.0.1:9090 \
  -driver proc \
  -cpu 2000 -mem 2048 -disk 4096 \
  -port-start 20000 -port-end 20999 \
  -labels zone=a,driver=proc

# 终端 3：启动 node-2（SimDriver，纯内存模拟节点）
./bin/rail-agent \
  -node-id node-2 \
  -master 127.0.0.1:9090 \
  -driver sim \
  -cpu 2000 -mem 2048 -disk 4096 \
  -port-start 21000 -port-end 21999 \
  -labels zone=b,driver=sim

# 终端 4：通过 railctl 操作集群
./bin/railctl -master 127.0.0.1:9090 nodes
./bin/railctl -master 127.0.0.1:9090 create \
  -image busybox \
  -cmd "/bin/sh -c 'echo hello-rail; sleep 30'" \
  -cpu 500 -mem 256 -disk 512 \
  -port 8080 -restart Always \
  -selector driver=proc -idempotency-key demo-1 -name demo-app
./bin/railctl -master 127.0.0.1:9090 list
./bin/railctl -master 127.0.0.1:9090 list -output table
./bin/railctl -master 127.0.0.1:9090 get <container-id> -output table
./bin/railctl -master 127.0.0.1:9090 logs <container-id> -tail 20
./bin/railctl -master 127.0.0.1:9090 events -resource-id <container-id> -limit 20
./bin/railctl -master 127.0.0.1:9090 events -follow
./bin/railctl -master 127.0.0.1:9090 exec -i <container-id> -- /bin/sh -c 'echo hello-exec'
./bin/railctl -master 127.0.0.1:9090 exec -i -t <container-id> -- /bin/sh
./bin/railctl -master 127.0.0.1:9090 top -once
./bin/railctl -master 127.0.0.1:9090 drain node-1 -evict=true
./bin/railctl -master 127.0.0.1:9090 uncordon node-1
./bin/railctl -master 127.0.0.1:9090 stop <container-id> -grace 5
./bin/railctl -master 127.0.0.1:9090 start <container-id>
./bin/railctl -master 127.0.0.1:9090 delete <container-id>
```

`railctl create` 现支持健康探针参数：`-liveness-http`、`-liveness-tcp`、`-liveness-cmd`、`-readiness-http`、`-readiness-tcp`、`-readiness-cmd`（支持 `:8080/healthz`、`8080/healthz`、`:8080`、`8080` 及引号命令字符串），以及 `-probe-initial-delay`、`-probe-period`、`-probe-timeout`、`-probe-failure-threshold`、`-probe-success-threshold`。

针对 `LinuxDriver` Phase 5 工作负载（未显式传入任何安全标志时 `Spec.Security` 保持 `nil`，确保向后兼容 `sim`/`proc` 与历史 `SpecHash`）：
- **存储与卷（`rail-agent`）**：`-storage-driver`（`auto|overlay|vfs`，`auto` 解析为 `overlay` 且 Fail-Closed 不静默降级）、`-volume-allowed-prefixes`（逗号分隔宿主机 bind 挂载白名单前缀；留空默认 Fail-Closed 禁用 bind）、`-oci-insecure-registries`、`-oci-tls-ca`、`-oci-auth-file`。
- **卷与安全隔离（`railctl create`）**：`-cmd` 对 OCI 镜像为可选项（留空自动继承 `Entrypoint`/`Cmd`、`Env`、`WorkingDir` 与纯数值 `User`）、`-volume`（`vol-name:/path[:ro|rw]` 或 `/host/path:/path:bind[:ro|rw]`）、`-seccomp`（`default|unconfined`）、`-read-only-rootfs`、`-user`（`uid` 或 `uid:gid`）、`-cap-drop`、`-cap-add`、`-no-new-privs`（`default` seccomp 要求为 `true`）。

内置 Web 监控看板与指标端点（`rail-master -http-listen 127.0.0.1:8080`，默认禁用）：
- `GET /`：零构建嵌入的单页监控看板（`go:embed`），展示集群 KPI 卡片（含 `Deployments`）、节点与污点（`Taints`）徽章、只读 `Deployments` 表格、容器就绪态、CPU/内存/PID 实时指标、事件过滤与日志抽屉。
- `GET /api/v1/overview`：一次返回 `summary`（含 `deployments_total`）、`nodes`（含 `taints`）、`containers`、`deployments`、`stats`、`events`、`latest_seq` 与 `raft` 集群状态摘要。
- `GET /api/v1/events`：支持 `resource_kind`、`resource_id`、`node_id`、`reason`、`since_seq`、`limit` 及 SSE `?follow=1`。
- `GET /api/v1/containers/{id}/logs`：支持 `tail` 与 SSE `?follow=1`（在 Raft Follower 上直接返回 HTTP `409 Conflict` JSON，附带 `leader_id` 与 `leader_addr`）。
- `GET /metrics`：Prometheus v0.0.4 文本指标导出（`rail_nodes_total`、`rail_node_{cpu,memory,disk}_{capacity,allocated}_*`、`rail_containers_total`、`rail_container_cpu_percent`、`rail_container_memory_bytes`、`rail_container_restarts_total`、`rail_events_total`、`rail_deployments_total`、`rail_deployment_replicas_desired`、`rail_deployment_replicas_ready`、`rail_deployment_replicas_updated`、`rail_raft_role`、`rail_raft_term`、`rail_raft_commit_index`、`rail_raft_applied_index`）。

### 5.2.1 多主 Raft HA 与全链路 mTLS 集群（Phase 4）

可通过 `make demo-cluster-ha` 打印完整命令模板，核心启动参数与安全约束如下：

```bash
PEERS=master-1=127.0.0.1:9091,master-2=127.0.0.1:9092,master-3=127.0.0.1:9093
MASTERS=127.0.0.1:9091,127.0.0.1:9092,127.0.0.1:9093
CERT_DIR=/tmp/rail-pki # 需含 ca.crt、master-{1,2,3}.{crt,key}、agent-{1,2}.{crt,key}、cli.{crt,key}

# 启动控制面节点（启用 gRPC/Raft mTLS 与可选 HTTPS/mTLS Web 看板）
./bin/rail-master -node-id master-1 -peers "$PEERS" -listen 127.0.0.1:9091 -http-listen 127.0.0.1:8081 -data-dir /tmp/rail-m1 \
  -raft-snapshot-threshold 512 -raft-heartbeat-interval 100ms -raft-election-timeout 1000ms \
  -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/master-1.crt" -tls-key "$CERT_DIR/master-1.key" \
  -http-tls-cert "$CERT_DIR/master-1.crt" -http-tls-key "$CERT_DIR/master-1.key" -http-tls-client-ca "$CERT_DIR/ca.crt"

# 启动多主 mTLS Agent（NodeAgentService 仅放行 OU=master）
./bin/rail-agent -node-id agent-1 -master "$MASTERS" -driver proc -port-start 20000 -port-end 20999 \
  -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/agent-1.crt" -tls-key "$CERT_DIR/agent-1.key"

# 通过 railctl 自动寻主管理集群
./bin/railctl -master "$MASTERS" -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/cli.crt" -tls-key "$CERT_DIR/cli.key" cluster -output table
./bin/railctl -master "$MASTERS" -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/cli.crt" -tls-key "$CERT_DIR/cli.key" cluster -output json
./bin/railctl -master "$MASTERS" -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/cli.crt" -tls-key "$CERT_DIR/cli.key" create -image busybox -cmd "/bin/sh -c 'echo ha-ok; sleep 60'"
./bin/railctl -master "$MASTERS" -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/cli.crt" -tls-key "$CERT_DIR/cli.key" events -follow
```

参数与安全语义：
- `rail-master`：支持 `-node-id`、`-peers`、`-raft-snapshot-threshold`、`-raft-heartbeat-interval`、`-raft-election-timeout`、`-tls-ca`、`-tls-cert`、`-tls-key`、`-tls-server-name`、`-tls-agent-server-name`、`-http-tls-cert`、`-http-tls-key`、`-http-tls-client-ca`。任一 `-tls-*` 参数启用后必须齐备 CA、证书与私钥；HTTP mTLS 仅放行 `cli`/`master` OU（合法 CA 签发的 `agent` 证书收到 HTTP `403 Forbidden`）。
- `rail-agent`：`-master` 支持逗号分隔多节点列表，并支持 `-tls-ca`、`-tls-cert`、`-tls-key`、`-tls-server-name`。
- `railctl`：`-master` 支持多主故障转移连接池；任一 `-tls-*` 启用时 fail-closed 要求齐备三件套；新增 `cluster -output table|json`；`create` 未传 `-idempotency-key` 时自动生成单次 UUIDv4 并在重定向/故障重试间复用；`events -follow` 在 Leader 切换/失联后携 `SinceSeq=lastSeq` 无缝续订；`exec` 预先通过 `GetClusterStatus` 寻主，会话断开时明确提示新 Leader 且绝不静默重放命令。

### 5.2.2 Phase 6 多副本 Deployment、亲和/反亲和与污点容忍（Deployments, Affinity & Taints）

```bash
# 管理节点污点（原子执行“先 Remove 后 Upsert”；单条命令内拒绝互相矛盾或重复的操作）
./bin/railctl -master "$MASTERS" taint node-3 gpu=true:NoSchedule -output table
./bin/railctl -master "$MASTERS" taint node-3 drain=true:NoSchedule drain=true:NoExecute
./bin/railctl -master "$MASTERS" taint node-3 gpu:NoSchedule-   # 精确移除 (key, effect)
./bin/railctl -master "$MASTERS" taint node-3 drain-            # 移除该 key 下全部 effect

# 创建 3 副本 Deployment，配置反亲和、节点亲和与污点容忍
./bin/railctl -master "$MASTERS" deploy create \
  -name web \
  -image busybox \
  -cmd "/bin/sh -c 'echo web-v1; sleep 300'" \
  -replicas 3 \
  -strategy RollingUpdate -max-surge 1 -max-unavailable 0 \
  -revision-history-limit 10 \
  -label tier=frontend \
  -node-affinity "required:zone In a,b" \
  -node-affinity "preferred:80:disk Exists" \
  -anti-affinity "required:node:app=web" \
  -toleration "gpu=true:NoSchedule" \
  -toleration "drain=true:NoExecute:30" \
  -output table

# Day-2 全生命周期管理（支持传 Deployment ID 或唯一活跃 Name）
./bin/railctl -master "$MASTERS" deploy list -output table
./bin/railctl -master "$MASTERS" deploy get web -output table
./bin/railctl -master "$MASTERS" deploy update web -cmd "/bin/sh -c 'echo web-v2; sleep 300'" -change-reason "upgrade v2"
./bin/railctl -master "$MASTERS" deploy scale web -replicas 4
./bin/railctl -master "$MASTERS" deploy pause web
./bin/railctl -master "$MASTERS" deploy resume web
./bin/railctl -master "$MASTERS" deploy history web -output table
./bin/railctl -master "$MASTERS" deploy rollback web -revision 1
./bin/railctl -master "$MASTERS" deploy delete web
```

关键 CLI 与调度语义说明：
- **子命令与 CAS 保护**：`railctl deploy` 支持 `create`、`get`、`list`、`update`、`scale`、`pause`、`resume`、`history`、`rollback`（`-revision 0` 回退至上一历史修订）与 `delete`。`update` 会先查询当前记录，仅把本次传入的旗标增量合入模板（修改副本数请使用 `scale`，`update` 显式拒绝 `-replicas`；另支持 `-clear-affinity`、`-clear-tolerations`、`-change-reason`）并携带 `ExpectedVersion` 执行 CAS；`rollback` 同样携带 `ExpectedVersion` 执行 CAS。`create` 在省略 `-idempotency-key` 时自动生成单次 UUIDv4，空 `-restart` 交由服务端默认补全为 `Always`。
- **调度表达式语法**：
  - `-node-affinity`：`[required|preferred:<weight>:]<key> <In|NotIn|Exists|DoesNotExist>[ <v1,v2>]`（多条 `required` 表达式合并为单个 `NodeSelectorTerm` 的 AND 条件）。
  - `-affinity` / `-anti-affinity`：`[required|preferred:<weight>:]<topoKey>:<k1=v1,k2=v2>`（`topoKey` 为 `node` 或 `hostname` 且节点缺少对应标签时回退为 `node.ID`）。
  - `-toleration`：`*[:Effect][:tolSec]`（通配 `Key=""` + `Exists`）、`key=val[:Effect][:tolSec]`（`Equal`）或 `key[:Effect][:tolSec]`（`Exists`）。
- **`TolerationSeconds` 与排空配对约定**：`*TolerationSeconds == 0` 会在调度阶段直接禁止落点，防止容器一落地即被驱逐引发调度活锁；`*TolerationSeconds > 0` 允许调度落点，同时持久化跨 Leader 故障切换崩溃安全的 `TaintEvictAfter` 到期驱逐时间。执行节点排空或禁止被驱逐容器重新落回原污点节点时，应成对配置 `key=val:NoSchedule` 与 `key=val:NoExecute`。
- **`DeploymentStatus.AvailableReplicas` 语义**：跨修订统计全部处于 `DesiredRunning && ActualRunning && Ready` 状态的活跃副本总数（对齐 Kubernetes 语义），`UpdatedReplicas` 统计匹配当前 `SpecHash` 的活跃副本数，`UnavailableReplicas` 为 `max(0, max(desired, replicas) - ready)`。
- **mTLS 与 `LeaderPool` 重试规则**：全部 10 个新增 RPC（`SetNodeTaints`、`CreateDeployment`、`GetDeployment`、`ListDeployments`、`UpdateDeployment`、`ScaleDeployment`、`RollbackDeployment`、`PauseDeployment`、`ResumeDeployment`、`DeleteDeployment`）均位于 `/provisioner.v1.ControlPlaneService/`（仅放行 `OU=cli` 或 `OU=master`）。`CreateDeployment` 仅在 `IdempotencyKey` 非空时对 `Unavailable` 自动重试；`UpdateDeployment` 与 `RollbackDeployment` 仅在 `ExpectedVersion > 0` 时对 `Unavailable` 自动重试。完整规范见 [docs/architecture.md](docs/architecture.md) §11。

### 5.2.3 Phase 8 多租户命名空间、Quota 与 RBAC

```bash
# 启动启用多租户 RBAC 的控制面（fail-closed：必须同时提供 -tls-ca、-tls-cert、-tls-key）
./bin/rail-master -node-id master-1 -peers "$PEERS" -listen 127.0.0.1:9091 -data-dir /tmp/rail-m1 \
  -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/master-1.crt" -tls-key "$CERT_DIR/master-1.key" \
  -rbac-enabled -rbac-admins "cluster-admin,platform-ops"

# 管理员创建带硬配额的命名空间，并将租户 Role 绑定到证书组 O=team-a
./bin/railctl -master "$MASTERS" -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/admin.crt" -tls-key "$CERT_DIR/admin.key" \
  ns create team-a -cpu-millis 1000 -mem-mb 1024 -max-containers 3 -max-deployments 2
./bin/railctl -master "$MASTERS" -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/admin.crt" -tls-key "$CERT_DIR/admin.key" \
  ns update-quota team-a -cpu-millis 2000 -mem-mb 2048 -max-containers 6
./bin/railctl -master "$MASTERS" -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/admin.crt" -tls-key "$CERT_DIR/admin.key" \
  role apply -n team-a -name tenant-dev -rule 'verbs=*;resources=containers,deployments,events,stats,containers/exec,containers/logs'
./bin/railctl -master "$MASTERS" -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/admin.crt" -tls-key "$CERT_DIR/admin.key" \
  rolebinding apply -n team-a -name tenant-dev-binding -role tenant-dev -subject Group:team-a

# 租户仅能在 -n team-a 作用域内操作（跨租户与集群级 RPC 返回 PermissionDenied）
./bin/railctl -master "$MASTERS" -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/alice.crt" -tls-key "$CERT_DIR/alice.key" \
  deploy create -n team-a -name web -image busybox -cmd "/bin/sh -c 'sleep 300'" -replicas 1
./bin/railctl -master "$MASTERS" -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/alice.crt" -tls-key "$CERT_DIR/alice.key" \
  deploy list -n team-a -output table

# 只读 Web 看板与 Prometheus 租户指标（Leader 与已复制 Follower 均可用）
curl -s "http://127.0.0.1:8081/api/v1/overview?namespace=team-a"
curl -s "http://127.0.0.1:8081/metrics" | grep '^rail_namespace'
```

核心参数与语义：
- `rail-master`：`-rbac-enabled`（默认 `false`；启用后 fail-closed 要求同时配置 `-tls-ca`、`-tls-cert`、`-tls-key`）与 `-rbac-admins`（逗号分隔初始集群管理员证书 `CN` 白名单，拒绝空片段）。
- `railctl`：新增 `-n`/`-namespace` 作用域参数，以及 `ns`（`create`、`get`、`list`、`update-quota`、`delete`）、`role`（`apply`、`get`、`list`、`delete`、`-cluster`、`-include-cluster`）、`rolebinding`（`apply`、`get`、`list`、`delete`、`-n`、`-cluster`、`-role`、`-role-cluster`、`-subject`、`-include-cluster`）。
- 鉴权语义：`Principal` 严格取自已验签证书链 `VerifiedChains[0][0]`（`CN` 为用户、`O` 为组、`OU` 为角色）；启用 RBAC 后 `ControlPlaneService` 全部 **74** 个 RPC（**71** 个 Unary + **3** 个流式，在 Phase 8 基准上累加 Phase 9 的 6 个 Service/Endpoints RPC、Phase 10 的 2 个集群成员变更 RPC 及 Phase 11 的 28 个工作负载 RPC；全量 4 个 gRPC 服务总计 **85** 个 RPC）默认拒绝；`DeleteNamespace` 拒绝删除 `default` 或非空命名空间（`FailedPrecondition`）；拒绝事件按 10s 窗口节流并以空 `Namespace`（集群级审计作用域）写入 `RBACDenied`。完整规范见 [docs/architecture.md](docs/architecture.md) §12。

### 5.2.4 Phase 9 跨节点服务发现、Cluster DNS 与 L4 代理

```bash
# 控制面启动：自定义 Service ClusterIP 网段（默认 10.96.0.0/16，IPv4 前缀 [8, 29]）
./bin/rail-master -node-id master-1 -peers "$PEERS" -listen 127.0.0.1:9091 -data-dir /tmp/rail-m1 \
  -service-cidr 10.97.0.0/24

# 节点 Agent 启动：启用本地 Cluster DNS（UDP/TCP）与四层 L4 ServiceProxy
./bin/rail-agent -node-id agent-1 -master "$MASTERS" -driver linux \
  -dns-enabled -dns-listen 10.88.0.1:53 -dns-upstreams 8.8.8.8,1.1.1.1 -dns-cluster-domain cluster.local \
  -service-proxy-enabled

# 通过 railctl svc（别名 service）管理 ClusterIP / Headless Service 与实时 Endpoints
./bin/railctl -master "$MASTERS" svc create -n team-a -name api -port http:80:8080/tcp -selector app=api
./bin/railctl -master "$MASTERS" svc create -n team-a -name db -port pg:5432/tcp -cluster-ip None -selector app=db
./bin/railctl -master "$MASTERS" svc list -n team-a -output table
./bin/railctl -master "$MASTERS" svc endpoints -n team-a api -output table
./bin/railctl -master "$MASTERS" svc update -n team-a api -session-affinity ClientIP -expected-version 1
./bin/railctl -master "$MASTERS" svc update -n team-a api -selector ""   # 清空选择器并摘除 Ready 端点
./bin/railctl -master "$MASTERS" svc delete -n team-a api

# 只读 Web 看板与 Prometheus 服务发现指标（Leader 与已复制 Follower 均可用）
curl -s "http://127.0.0.1:8081/api/v1/overview?namespace=team-a"
curl -s "http://127.0.0.1:8081/metrics" | grep '^rail_service'
```

关键参数与语义说明：
- `rail-master`：`-service-cidr`（默认 `10.96.0.0/16`，启动期调用 `domain.ValidateServiceCIDR` fail-closed 拦截过小前缀或 IPv6）。
- `rail-agent`：
  - `-dns-enabled`（默认 `false`）：启用纯 Go UDP/TCP Cluster DNS；集群根域内未命中权威返回 `NXDOMAIN` 且不泄漏上游；
  - `-dns-listen`（启用且留空时默认 `10.88.0.1:53`）、`-dns-upstreams`（逗号分隔上游 DNS）、`-dns-cluster-domain`（默认 `cluster.local`）；
  - `-service-proxy-enabled`（默认 `false`）、`-service-proxy-listen-host`（可选监听 IP 覆盖）；在 `-driver=linux` 且未设置 `-service-proxy-listen-host` 时自动挂载 `linux.NewNetlinkVIPManager("lo")` 将 `<ClusterIP>/32` 幂等绑定/摘除至 `lo`；非 `linux` 驱动（`sim`/`proc`）或非特权环境需显式配置 `-service-proxy-listen-host` 或外部预置宿主机 VIP（否则启动日志输出告警）；
  - 使用 `-driver=linux` 时，`buildLinuxConfig` 自动将 `-dns-listen` 的单播 IP 写入容器 `/etc/resolv.conf`（`0.0.0.0`/`::`/空 host 回退至网桥网关 IP），仅在 `-dns-enabled=true` 时透传上游 DNS，并按 `-dns-cluster-domain` 写入 `search <ns>.svc.<clusterDomain> svc.<clusterDomain> <clusterDomain>`。
- **`railctl svc` 参数语义**：`create` 端口支持 `[name:]port[:targetPort][/tcp|udp]`（可重复或逗号分隔），未传 `-idempotency-key` 时自动生成 UUIDv4 并拦截 `dep:`/`ns:`/`svc:` 保留前缀；`update` 仅在显式传入 `-expected-version > 0` 时允许 `LeaderPool` 切主重试；`-selector ""` 经无 `omitempty` 的 `json:"selector"` 序列化为 `{}` 以清空既有选择器（未传 `-selector` 时序列化为 `null` 保持不变）。
- **Prometheus 指标**：`/metrics` 导出 `rail_services_total` 与 `rail_service_endpoints_ready{service_id,namespace,name}`（Headless 或尚无 Endpoints 的 Service 稳定输出 `0`）。完整架构见 [docs/architecture.md](docs/architecture.md) §13。

### 5.2.5 Phase 10 动态 Raft 成员变更、mTLS 零重启热轮换与磁盘 GC 驱逐

```bash
# 使用已有集群 seed 列表以 -join 模式启动新控制面节点（允许 -node-id 暂不在 -peers 中）
./bin/rail-master -node-id master-4 -peers "$PEERS" -join -listen 127.0.0.1:9094 -data-dir /tmp/rail-m4 \
  -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/master-4.crt" -tls-key "$CERT_DIR/master-4.key" \
  -tls-reload-interval 5s

# 查看集群状态并执行单步成员扩容/缩容（RBAC 模式下需 ResourceCluster 的 create/delete 权限）
./bin/railctl -master "$MASTERS" cluster status -output table
./bin/railctl -master "$MASTERS" cluster add-member -id master-4 -addr 127.0.0.1:9094 -output table
./bin/railctl -master "$MASTERS" cluster remove-member -id master-4 -output table
./bin/railctl -master "$MASTERS" cluster remove-member master-4 -output json   # 位置参数写法（与 -id 互斥）

# 在 rail-agent 上启用 mTLS 热轮换与磁盘水位 GC/滞回污点上报
./bin/rail-agent -node-id agent-1 -master "$MASTERS" -driver linux \
  -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/agent-1.crt" -tls-key "$CERT_DIR/agent-1.key" \
  -tls-reload-interval 5s \
  -gc-enabled -gc-high-percent 85 -gc-low-percent 75 -gc-interval 30s -gc-max-unused-bytes 0 -gc-evict-noexecute
```

核心参数与安全语义：
- `rail-master`：`-join`（要求同时提供 `-node-id` 与 seed `-peers`）、`-tls-reload-interval`（默认 `5s`；`0` 禁用轮询仅保留 `SIGHUP`，拒绝负数）；快照压缩采用 v2（`0x52414632`）持久化已提交 `SnapshotMeta.Peers`，并只读兼容旧版 v1（`0x52414653`）。
- `rail-agent`：`-tls-reload-interval`（默认 `5s`；`0` 仅依赖 `SIGHUP`）、`-gc-enabled`（默认 `false`）、`-gc-high-percent`（默认 `85`）、`-gc-low-percent`（默认 `75`，要求 `1 <= low < high <= 99`）、`-gc-interval`（默认 `30s`）、`-gc-max-unused-bytes`（默认 `0`，回收全部未引用镜像）、`-gc-evict-noexecute`（默认 `false`，开启后在持续高压时请求同步施加 `node.rail.io/disk-pressure=true:NoExecute`）。
- `railctl cluster`：支持 `status`（缺省子命令）、`add-member`（`-id`、`-addr`、`-output`）与 `remove-member`（`-id` 或位置参数 `<node-id>`，互斥，`-output`）。完整规范见 [docs/architecture.md](docs/architecture.md) §14。

### 5.2.6 Phase 11 高级工作负载与弹性伸缩（HPA / DaemonSet / Job / CronJob / StatefulSet）

```bash
# HPA 自动扩缩容（仅采用 <=15s 新鲜指标，含 ±10% 死区与独立扩缩冷却）
./bin/railctl -master "$MASTERS" hpa create -n default -name web-hpa -target web -min 1 -max 5 -cpu 60 -up-cooldown 60 -down-cooldown 300

# DaemonSet（每个健康且匹配的节点恰好 1 副本）
./bin/railctl -master "$MASTERS" ds create -n default -name node-agent -image agent:v1 -toleration dedicated=gpu:NoSchedule

# 一次性批处理 Job 与 5 段 UTC CronJob（Allow | Forbid | Replace）
./bin/railctl -master "$MASTERS" job create -n default -name migrate -image migrate:v1 -completions 1 -parallelism 1 -backoff-limit 0 -restart-policy Never
./bin/railctl -master "$MASTERS" cronjob create -n default -name nightly -schedule "0 2 * * *" -concurrency Forbid -image backup:v1 -restart-policy Never
./bin/railctl -master "$MASTERS" cronjob trigger -n default nightly

# 关联 Headless Service（ClusterIP=None）的 OrderedReady StatefulSet（独占 PVC 与单副本 DNS）
./bin/railctl -master "$MASTERS" svc create -n default -name web-hl -port http:8080/tcp -cluster-ip None -selector app=web
./bin/railctl -master "$MASTERS" sts create -n default -name web -service web-hl -replicas 2 -pod-management OrderedReady \
  -image web:v1 -label app=web -volume-claim data:128:/data
./bin/railctl -master "$MASTERS" sts scale -n default -id web -replicas 3
./bin/railctl -master "$MASTERS" sts force-delete-pod -n default -id web -ordinal 0   # 解锁失联/离线节点围栏副本

# 只读 WebUI 工作负载面板与 Prometheus 指标
curl -s "http://127.0.0.1:8081/api/v1/overview?namespace=default"
curl -s "http://127.0.0.1:8081/metrics" | grep -E '^rail_(hpa|daemonset|job|cronjob|statefulset)'
```

核心语义说明：
- Headless 单副本 DNS 支持 `<pod>.<svc>.<ns>.svc.<clusterDomain>` 的 `A` 记录，并在 `SRV` 查询 `_<portName>._<proto>.<svc>.<ns>.svc.<clusterDomain>` 时返回 4 标签单副本目标。
- `Unreachable`/`Offline` 节点挂载 `NoExecute` 污点期间，StatefulSet 副本（含无卷副本）继续受围栏保护而不被自动驱逐重调度，直至运维显式执行 `sts force-delete-pod`；在线 `Ready` 节点因 `NoExecute` 驱逐无卷 StatefulSet 副本时仍保留 `PinnedNodeID` 防跨节点漂移。
- 只读 WebUI 将 `.kpi-grid` 平衡扩展为 `3×4`（12 张卡片），并在 `#services-panel` 与容器表之间新增单一 Tab 切换面板 `#workloads-panel`（`HPAs | DaemonSets | Jobs | CronJobs | StatefulSets`），零写操作控件。完整规范见 [docs/architecture.md](docs/architecture.md) §15。

### 5.3 混沌验收测试套件

`test/chaos/cluster_chaos_test.go` 在真实本地 TCP `:0` 端口上覆盖：
1. `TestChaosConcurrentOversubscription`：20 路并发争抢超集群容量 3 倍的资源与冲突静态端口 `25001`，校验零超卖、同节点无端口碰撞、溢出 `Pending` 及 `FailFast` 返回 `ResourceExhausted`。
2. `TestChaosNodePartitionFailoverAndSplitBrainFence`：经可断开 TCP 代理制造 `node-1` 网络分区，验证租约过期后自动迁移至备节点（`Epoch=2`），重连后旧 `Epoch=1` 真实子进程被 `Fence` 强制清理并退出，全集群仅留 1 个运行实例。
3. `TestChaosMasterCrashRestartWALRecovery`：停机重启 `rail-master` 复用同一 `DataDir` 与监听地址，验证节点资源账本、已占用端口、容器 `Epoch` 与幂等键活跃重放/删除墓碑无损恢复。
4. `TestChaosCLIBinariesSmoke`：真实构建并拉起 `rail-master`、`rail-agent`（`proc` + `sim`）与 `railctl`，端到端验证全部基础子命令与 JSON 默认输出兼容性。
5. `TestChaosPhase3ProbesEventsExecStatsAndWebUI`：拉起真实 `rail-master`（含 Web HTTP 服务）及 `ProcDriver`/`SimDriver` 双节点，验证 HTTP 就绪/TCP 存活探针、非零内存 `Stats`、真实 TCP gRPC 双向流 `ExecContainer`、事件账本（`Created`/`Scheduled`/`Started`/`ReadinessPassed`）以及 `/metrics` 与 `/api/v1/overview`。
6. `TestChaosPhase4MultiMasterMTLSAndLeaderFailover`：签发完整 CA 与 `master`/`agent`/`cli` 证书，启动 3 节点 mTLS Raft 控制面与 2 个 mTLS `ProcDriver` Agent；停掉当前 Leader 后验证选主切换、原运行容器在宽限窗口内不迁移且 `RestartCount == 0`（原 OS PID 未重启）、`LeaderPool` 透明重定向执行 `Create`/`Stop`/`Delete` 并触发快照压缩，以及旧 Leader 重启后通过快照/日志追平并拒绝直写（返回 `FailedPrecondition` 与新 Leader 提示）。
7. `TestChaosPhase4PreVotePartition`：通过每节点独立的本地 TCP 分区代理隔离 1 个 Follower 入站流量，验证出站 `PreVote` 被健康多数派拒绝、集群 `Term` 与 `Leader` 稳定、运行容器零扰动、多数派持续可写且分区愈合后无损追平。
8. `TestChaosPhase10LiveReconfigTLSHotReloadAndDiskPressure`（`test/chaos/phase10_lifecycle_chaos_test.go`）：在同一个无特权真实 mTLS + Raft + `agent.Agent` 集群上串联验证活跃 2 副本 Deployment 期间 `3 -> 5 -> 3` 在线扩缩容与 Leader 强杀/被移除节点防扰动、零重启 `CA1+CA2 -> PKI2 叶子 -> CA2 单根` 证书热轮换（旧 `PKI1` 客户端被拒），以及注入 `StatfsFn` 触发在途拉取 Pin 保护、未引用镜像/孤儿目录 GC、`NoSchedule+NoExecute` 污点 CAS 零重复事件、驱逐重调度与 `[Low, High)` 滞回/低于 `Low` 恢复可调度。

---

## 6. Phase 2 原生 Linux 容器运行时（`LinuxDriver`）

Phase 2 在 `internal/runtime/linux`（`//go:build linux`）中直接基于 Linux 系统调用与纯 Go `vishvananda/netlink` 实现原生容器隔离运行时，零外部 `ip`/`iptables`/`docker` 依赖，通过既有 `RuntimeDriver` 契约无缝接入 `rail-agent`。

### 6.1 核心架构与隔离机制

- **三管道自举握手（`syncPipe` / `configPipe` / `readyPipe`）**：
  - `rail-agent` 的 `main()`（及测试 `TestMain`）在 `flag.Parse()` 之前识别首参数哨兵 `__container-init__`，以 re-exec `/proc/self/exe __container-init__` 派生带 `CLONE_NEWUTS | CLONE_NEWPID | CLONE_NEWNS | CLONE_NEWIPC | CLONE_NEWNET` 与 `Setpgid=true` 的子进程，并显式恢复 `fd 3/4/5` 的 `O_CLOEXEC`。
  - `syncPipe`（fd 3）：阻塞子进程直至父进程完成 cgroup 绑定与容器网络初始化，再写入 `"1"` 放行（初始化失败或取消则关闭写端触发 EOF 静默退出）。
  - `configPipe`（fd 4）：父进程通过独立协程异步写入 JSON 配置（hostname、rootfs、diskMB、command、args、env、workDir），避免大容量环境变量塞满 64KB 管道缓冲造成死锁，同时不透传宿主机 `os.Environ()`。
  - `readyPipe`（fd 5）：依赖 `O_CLOEXEC` 原子语义；`syscall.Exec` 成功瞬间内核关闭写端，父进程收到 0 字节 EOF 即确认 PID 1 就绪；失败则回传根因错误文本。
- **`pivot_root` 与根文件系统隔离**：
  - 支持本地目录及 `.tar` / `.tar.gz` / `.tgz` 归档（内置路径穿越与多级符号链接链越界校验）。
  - 新建 mount namespace 内先递归将 `/` 设为 `MS_PRIVATE`，再自绑定 `rootfs` 后依次挂载独立 `proc`、只读 `sysfs`、独立 tmpfs `/dev`（最小设备节点 `null`/`zero`/`random`/`urandom`）以及按 `DiskMB` 限容的 `/tmp` tmpfs，最后 `PivotRoot` 并 `MNT_DETACH` 卸载旧根。
- **自适应 Cgroup v1/v2 资源限额**：
  - 通过检查 `<CgroupRoot>/cgroup.controllers` 是否为常规文件自动识别 v2 统一层级与 v1 多控制器挂载层级（兼容 `cpu,cpuacct` 等合并目录，v1 缺失 `pids` 控制器时告警降级）。
  - 默认根路径 `/sys/fs/cgroup`、父前缀 `rail`、单容器默认 `PidsMax=256`；采用两阶段绑定（全部控制器先写限额再迁入 PID），避免中途失败留下非空目录引发 `EBUSY`。
- **`vishvananda/netlink` 网桥、IPAM 与纯 Go TCP 代理**：
  - 自动幂等创建网桥（默认 `rail0`，子网 `10.88.0.0/16`，网关 `.1`），通过线程安全位图 IPAM 分配唯一容器 IPv4。
  - 基于 `containerID` 的 SHA-256 前缀生成确定性 `veth` 对名称（`vh<10hex>` / `vc<10hex>`，严格满足 `IFNAMSIZ <= 15`），宿主机端挂接网桥，容器端移入目标 netns 后重命名为 `eth0`、启用 `lo` 并配置默认路由。
  - 采用纯 Go 用户态 TCP 转发代理实现宿主机端口映射（不支持 UDP），退出/回滚时逆序关闭代理、删除 `veth` 并归还端口与 IP。
- **Phase 5 OCI 镜像拉取、OverlayFS、持久化卷与 Seccomp-BPF 隔离（`internal/oci`、`internal/runtime/linux`）**：
  - **纯 Go OCI Distribution v2 与 CAS 缓存**：基于 Go 标准库实现 OCI v1 / Docker v2 Schema 2 拉取（支持自定义 CA `-oci-tls-ca`、`auth.json` `-oci-auth-file`、Bearer Challenge 与 `-oci-insecure-registries`），落盘 `<StateDir>/images/{blobs,layers,refs}` 并对并发相同引用做 Single-Flight 去重；`.wh.*` whiteout 写入侧车文件 `layers/<hex>.meta.json`，并在启动前继承合并 `ImageConfig`（`Entrypoint`/`Cmd`、`Env`、`WorkingDir`、纯数值 `User`）。
  - **Agent 锁外异步拉取与永久失败短路**：Agent 通过 `runtime.ImageDriver` 在 `reconcileMu`/`a.mu` 锁外执行 `EnsureImage`，防止慢速拉取阻塞心跳或 `FenceStops`；命中 `domain.ErrPermanent`（如不可重试 `4xx`、摘要不匹配、非法用户、驱动不支持卷/安全配置）时直接收敛至 `ActualFailed` 而不触发 `RestartAlways` 死循环。
  - **OverlayFS 与持久卷亲和**：`-storage-driver` 支持 `auto`（解析为 `overlay` 且失败不静默降级 VFS）、`overlay`、`vfs`；`-volume-allowed-prefixes` 控制宿主机 Bind 挂载白名单（默认留空禁用），命名卷落盘 `<StateDir>/volumes/<name>` 并由控制面通过 `PinnedNodeID` 锁定原节点调度亲和，配合 `ReadOnlyRootfs` 保证根文件系统只读（`/tmp` 与可写卷仍可写）。
  - **纯 Go cBPF Seccomp-BPF 与最小权限降权链**：在 `amd64`/`arm64` 上零 CGO 安装默认 Seccomp 白名单并拦截 x32/高位 ABI 绕过；在 `PivotRootAndMount` 之后紧贴 `syscall.Exec` 之前不可逆执行 `capget` 预检 -> `PR_CAPBSET_DROP` -> `Setgroups`/`Setgid`/`Setuid` -> `capset` + `Ambient` 保留 -> `PR_SET_NO_NEW_PRIVS` -> `PR_SET_SECCOMP`。`SimDriver`/`ProcDriver` 在收到卷或安全配置时一律以 `domain.ErrPermanent` Fail-Closed 拒绝。更多细节见 [docs/architecture.md](docs/architecture.md) §10。

### 6.2 构建靶程序与最小 rootfs

```bash
# 1) 构建控制面、Agent、CLI 与静态编译靶程序 testworkload（CGO_ENABLED=0）
make build
make build-testworkload

# （可选）同时预编译 Linux E2E 测试二进制到 ./bin/linux_e2e.test（便于离线拷贝到特权主机执行）
make build-linux-e2e

# 2) 构建最小 rootfs 目录（结构对齐 linux.BuildMinimalRootfs：bin/app、proc、sys、dev、tmp(1777)、etc/hosts、etc/hostname）
mkdir -p /tmp/rail-rootfs/{bin,proc,sys,dev,tmp,etc}
chmod 1777 /tmp/rail-rootfs/tmp
install -m 0755 ./bin/testworkload /tmp/rail-rootfs/bin/app
printf '127.0.0.1 localhost\n' > /tmp/rail-rootfs/etc/hosts
printf 'container\n' > /tmp/rail-rootfs/etc/hostname
```

### 6.3 在特权 Linux 主机运行 `rail-agent -driver=linux`

前置内核权限检查：需同时具备有效 `CAP_NET_ADMIN`（位 12）与 `CAP_SYS_ADMIN`（位 21）；在部分能力受限宿主机上执行 OCI `.wh.*` whiteout 物化以及 UID/Capability 降权时，还必须具备 `CAP_MKNOD`、`CAP_SETPCAP`、`CAP_SETUID` 与 `CAP_SETGID`。生产环境构建 `rail-agent` 应保持默认启用 CGO，使 `Exec` 与 PID 1 一样继承完整的 Seccomp + Capabilities + UID/GID 隔离（`CGO_ENABLED=0` 静态构建会退化为调用 `nsenter`，无法在 Go 侧为 `Exec` 注入 Seccomp/Capability 隔离，但 PID 1 自身仍强制实施完整隔离）。此外，`SYS_CHROOT` 位于安全能力白名单字典中，但默认 Seccomp 策略仍拦截 `chroot` 系统调用，仅在显式配置 `-seccomp=unconfined` 时放行。

```bash
# 检查当前会话有效 capability 掩码（CapEff 需同时包含 bit 12 与 bit 21）
grep '^CapEff:' /proc/self/status

# 终端 1：启动控制面
./bin/rail-master \
  -listen 127.0.0.1:9090 \
  -data-dir /tmp/rail-master-data \
  -strategy Spread

# 终端 2：启动原生 Linux 容器节点（默认网桥 rail0 / 10.88.0.0/16，cgroup 前缀 rail）
./bin/rail-agent \
  -node-id node-1 \
  -master 127.0.0.1:9090 \
  -driver linux \
  -state-dir /tmp/rail-agent-node-1 \
  -cpu 2000 -mem 2048 -disk 4096 \
  -port-start 20000 -port-end 20999 \
  -labels zone=a,driver=linux

# 终端 3：创建容器并验证端口转发与日志流
./bin/railctl -master 127.0.0.1:9090 create \
  -image /tmp/rail-rootfs \
  -cmd "/bin/app -mode=serve -addr=:8080" \
  -cpu 500 -mem 128 -disk 32 \
  -port 8080 -restart OnFailure \
  -selector driver=linux -name linux-web
./bin/railctl -master 127.0.0.1:9090 list
./bin/railctl -master 127.0.0.1:9090 logs <container-id> -tail 20
curl -i http://127.0.0.1:<assigned-host-port>/
```

运行原生 Linux 运行时与全栈端到端验收测试前，若期望达成 `0 SKIP`，请先核验当前宿主机 `CapEff` 与 `CapBnd` 同时保留 `CAP_NET_ADMIN`（bit 12）与 `CAP_SYS_ADMIN`（bit 21）（若容器化 Runner 或沙箱剥离了 `CapBnd`，严格模式会显式失败而不会静默跳过）：

```bash
grep -E '^(CapEff|CapBnd):' /proc/self/status

# 非严格模式（非特权开发机自动 SKIP 特权用例，仅跑无特权单测与节点注册预检）
make test-linux-priv

# 严格零跳过模式（先构建 ./bin/{testworkload,linux_runtime.test,linux_e2e.test}，再执行 --strict --skip-build）
make test-linux-priv-strict

# 直接调用脚本：支持 --strict | --allow-skip | --skip-build | --dry-run | -run <regex> | -h/--help
# 说明：修改 cmd/testworkload 后需重新执行 make build-linux-e2e 以更新 bin/testworkload。
./scripts/run-privileged-e2e.sh --dry-run
make build-linux-e2e && sudo -E env "PATH=$PATH" BIN_DIR="$PWD/bin" ./scripts/run-privileged-e2e.sh --strict --skip-build -run 'ProdCluster'
```

受 `RAIL_REQUIRE_PRIVILEGED=1` 管控的全部 **9** 个特权 Linux 测试入口如下：
- **`internal/runtime/linux`（6 个）**：`TestLinuxDriverPrivilegedIsolation`、`TestLinuxDriverExecValidationAndPrivileged`、`TestLinuxDriverPrivilegedOCIWhiteoutOverlayVolumesAndSeccomp`、`TestLinuxDriverPrivilegedCGOExecInheritsSecurity`、`TestNetworkSetupPrivileged`、`TestPivotRootAndMountPrivileged`（仅需 `CAP_SYS_ADMIN`）。
- **`test/linux_e2e`（3 个）**：`TestLinuxE2EFullStackProvisionAndFailover`、`TestPrivilegedOCIOverlayVolumesSeccompClusterE2E`、`TestPrivilegedProdClusterEndToEndChaos`。

在默认无环境变量的非特权环境，以上 9 个用例会干净 `SKIP`；启用 `RAIL_REQUIRE_PRIVILEGED=1`（或 `--strict`）时，缺失能力、出现任意 `--- SKIP:` 或 `-run` 过滤零匹配都会立即以非零退出码 fail-closed 拦截。CI 侧可通过 `workflow_dispatch` 手动触发 `.github/workflows/privileged-linux-e2e.yml`（输入可选 `runner` 默认 `ubuntu-latest` 与 `test_filter`）。完整说明见 [docs/architecture.md](docs/architecture.md) §16。

> 说明：单机多 `LinuxDriver` Agent 共存时，只要配置不同的网桥名（`-bridge`），`vethPairNames(bridgeName, containerID)` 会按 `bridgeName + "\x00" + containerID` 哈希隔离宿主机端 `veth` 命名（仍保持 `vh<10hex>` 格式，兼容下方清理正则）；仅多个 Agent 共用相同网桥名与相同网段（`-bridge` + `-bridge-cidr`）的部署不受支持。生产部署仍建议每台宿主机（独立 netns）运行一个 `rail-agent` 节点。

### 6.4 宿主机网络、进程与 Cgroup 清理命令

若测试或进程被 `SIGKILL` 异常中断，内核删除网桥时**只会解绑 slave，不会自动销毁孤儿 `veth` 或存活容器进程**。按“先查进程与网卡、确认仅匹配本次测试残留后再清理”的顺序执行：

```bash
# 1) 先排查残留的 rail-agent / 容器自举 / 靶程序进程（确认 PID 属于目标实例后再执行 kill）
pgrep -af 'rail-agent|__container-init__|/bin/app' || true

# 2) 先预览并清理孤儿宿主机端 veth（精确匹配 vh + 10 位小写十六进制命名，避免误删宿主机无关网卡）
ip -o link show type veth | awk -F': ' '$2 ~ /^vh[0-9a-f]{10}(@|$)/{print $2}' | cut -d@ -f1
ip -o link show type veth | awk -F': ' '$2 ~ /^vh[0-9a-f]{10}(@|$)/{print $2}' | cut -d@ -f1 | xargs -r -n1 ip link del

# 3) 删除默认网桥 rail0 及 E2E 测试网桥 raile2e1 / raile2e2（加容错避免目标不存在时中断脚本）
ip link del rail0 2>/dev/null || true
ip link del raile2e1 2>/dev/null || true
ip link del raile2e2 2>/dev/null || true

# 4) cgroup v2 环境：删除空父前缀目录（若报 Device or resource busy，说明仍有存活进程未迁出或未终止）
rmdir /sys/fs/cgroup/rail /sys/fs/cgroup/rail-e2e-1 /sys/fs/cgroup/rail-e2e-2 2>/dev/null || true

# 5) cgroup v1 环境：按各控制器目录删除空父前缀目录
for ctrl in cpu cpu,cpuacct memory pids; do
  rmdir "/sys/fs/cgroup/${ctrl}/rail" "/sys/fs/cgroup/${ctrl}/rail-e2e-1" "/sys/fs/cgroup/${ctrl}/rail-e2e-2" 2>/dev/null || true
done
```

---

## 7. 参与贡献、安全与许可证

- [架构与设计规范（英文）](docs/architecture.md)
- [贡献指南](CONTRIBUTING.md)
- [安全策略](SECURITY.md)
- [变更日志](CHANGELOG.md)
- 基于 [Apache License 2.0](LICENSE) 开源
