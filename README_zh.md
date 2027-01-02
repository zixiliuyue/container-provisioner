# Container Provisioning Engine（容器供应引擎）

[![CI](https://github.com/zixiliuyue/container-provisioner/actions/workflows/ci.yml/badge.svg)](https://github.com/zixiliuyue/container-provisioner/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/zixiliuyue/container-provisioner.svg)](https://pkg.go.dev/github.com/zixiliuyue/container-provisioner)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

[English](README.md) | 简体中文

基于 Go 与 gRPC 的分布式容器供应引擎，采用**控制面与执行面通过 `RuntimeDriver` 严格解耦**的双阶段架构：

- **Phase 1（已完成）**：纯 Go 控制面（强一致 WAL/Snapshot 存储、多维资源与端口调度器、节点租约心跳、期望/实际双状态机对账、`PlacementEpoch` 脑裂围栏）、Node Agent（局部指数退避重启与 Fence 清理）、`SimDriver` / `ProcDriver` 双执行驱动、`rail-master` / `rail-agent` / `railctl` 三大 CLI 与端到端混沌验收套件。
- **Phase 2（已完成核心实现与验收套件）**：在完全不变更控制面与 `RuntimeDriver` 契约的前提下，挂载原生 Linux 隔离执行驱动 `LinuxDriver`（`PID/UTS/IPC/Mount/Net` Namespaces、三管道自举、`pivot_root`、cgroup v1/v2 自适应限额、`vishvananda/netlink` `rail0` 网桥/IPAM/纯 Go TCP 端口代理）；真实隔离验证需在具备 `CAP_SYS_ADMIN`/`CAP_NET_ADMIN` 的特权 Linux 主机执行。
- **Phase 3（已完成）**：健康探针（`http`/`tcp`/`exec` `LivenessProbe` 与 `ReadinessProbe`）、有界集群事件账本（`ListEvents` / `StreamEvents`）、三驱动统一 `Stats` 指标采集（`Sim` / `/proc` / cgroup v1&v2）与内存态汇总缓存（零 WAL 写放大）、双向流式 `Exec`（PTY 伪终端 + CGO `nsexec` / `!cgo` `nsenter`）、可选内置零构建 Web 监控看板与 Prometheus `/metrics`（`-http-listen`），以及 `railctl` `events` / `exec` / `top` / 探针参数与 `-output table` 输出。
- **Phase 4（已完成）**：纯 Go Raft 共识高可用（`PreVote`、`CheckQuorum`、`ReadIndex`、CRC32 WAL、分块快照）与 `store.RaftStore` 复制状态机、Leader 选举租约宽限窗口、`GetClusterStatus` 与 `x-rail-leader-addr` 寻主提示、零依赖全链路 mTLS 角色/NodeID 鉴权（`internal/tlsx`）、`api/v1.LeaderPool` 自动故障转移、Follower 日志 HTTP `409 Conflict` 拦截与 HTTPS/mTLS Web UI（`-http-tls-*`）、`railctl cluster` / `create` 自动 UUID / `events -follow` 无缝续订 / `exec` 失主断开提示，以及 3 节点 mTLS 故障转移与 `PreVote` 分区混沌测试。

---

## 1. 总体架构

```text
[CLI: railctl]                                        [浏览器 / Prometheus]
      │  gRPC (ControlPlaneService)                         │ HTTP（可选 -http-listen）
      ▼                                                     ▼
┌─────────────────────────────────────────────────────────────────────────┐
│ Control Plane (cmd/rail-master -> internal/controlplane + webui)        │
│  ├─ API Server   规格校验、幂等重放/墓碑、事件/Stats 查询、Exec 代理     │
│  ├─ Store        CRC32 WAL + 原子快照 + 有界 EventRecord 事件账本       │
│  ├─ Telemetry    内存态 Stats 缓存（仅随心跳更新，不写 WAL）             │
│  ├─ Scheduler    Filter(Ready/!Draining/资源/端口/Labels) -> Score      │
│  ├─ Reconciler   周期对账、租约超时重调度、Drain 驱逐、Fence 下发       │
│  └─ Web UI       go:embed 只读看板、SSE 事件与日志流、/metrics          │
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

内置 Web 监控看板与指标端点（`rail-master -http-listen 127.0.0.1:8080`，默认禁用）：
- `GET /`：零构建嵌入的单页监控看板（节点容量、容器就绪态、CPU/内存/PID 实时指标、事件过滤与日志抽屉）。
- `GET /api/v1/overview`：一次返回 `summary`、`nodes`、`containers`、`stats`、`events`、`latest_seq` 与 `raft` 集群状态摘要。
- `GET /api/v1/events`：支持 `resource_kind`、`resource_id`、`node_id`、`reason`、`since_seq`、`limit` 及 SSE `?follow=1`。
- `GET /api/v1/containers/{id}/logs`：支持 `tail` 与 SSE `?follow=1`（在 Raft Follower 上直接返回 HTTP `409 Conflict` JSON，附带 `leader_id` 与 `leader_addr`）。
- `GET /metrics`：Prometheus v0.0.4 文本指标导出（新增 `rail_raft_role`、`rail_raft_term`、`rail_raft_commit_index`、`rail_raft_applied_index`）。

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

### 5.3 混沌验收测试套件

`test/chaos/cluster_chaos_test.go` 在真实本地 TCP `:0` 端口上覆盖：
1. `TestChaosConcurrentOversubscription`：20 路并发争抢超集群容量 3 倍的资源与冲突静态端口 `25001`，校验零超卖、同节点无端口碰撞、溢出 `Pending` 及 `FailFast` 返回 `ResourceExhausted`。
2. `TestChaosNodePartitionFailoverAndSplitBrainFence`：经可断开 TCP 代理制造 `node-1` 网络分区，验证租约过期后自动迁移至备节点（`Epoch=2`），重连后旧 `Epoch=1` 真实子进程被 `Fence` 强制清理并退出，全集群仅留 1 个运行实例。
3. `TestChaosMasterCrashRestartWALRecovery`：停机重启 `rail-master` 复用同一 `DataDir` 与监听地址，验证节点资源账本、已占用端口、容器 `Epoch` 与幂等键活跃重放/删除墓碑无损恢复。
4. `TestChaosCLIBinariesSmoke`：真实构建并拉起 `rail-master`、`rail-agent`（`proc` + `sim`）与 `railctl`，端到端验证全部基础子命令与 JSON 默认输出兼容性。
5. `TestChaosPhase3ProbesEventsExecStatsAndWebUI`：拉起真实 `rail-master`（含 Web HTTP 服务）及 `ProcDriver`/`SimDriver` 双节点，验证 HTTP 就绪/TCP 存活探针、非零内存 `Stats`、真实 TCP gRPC 双向流 `ExecContainer`、事件账本（`Created`/`Scheduled`/`Started`/`ReadinessPassed`）以及 `/metrics` 与 `/api/v1/overview`。
6. `TestChaosPhase4MultiMasterMTLSAndLeaderFailover`：签发完整 CA 与 `master`/`agent`/`cli` 证书，启动 3 节点 mTLS Raft 控制面与 2 个 mTLS `ProcDriver` Agent；停掉当前 Leader 后验证选主切换、原运行容器在宽限窗口内不迁移且 `RestartCount == 0`（原 OS PID 未重启）、`LeaderPool` 透明重定向执行 `Create`/`Stop`/`Delete` 并触发快照压缩，以及旧 Leader 重启后通过快照/日志追平并拒绝直写（返回 `FailedPrecondition` 与新 Leader 提示）。
7. `TestChaosPhase4PreVotePartition`：通过每节点独立的本地 TCP 分区代理隔离 1 个 Follower 入站流量，验证出站 `PreVote` 被健康多数派拒绝、集群 `Term` 与 `Leader` 稳定、运行容器零扰动、多数派持续可写且分区愈合后无损追平。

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

前置内核权限检查（需同时具备 `CAP_NET_ADMIN` 位 12 与 `CAP_SYS_ADMIN` 位 21，例如 `root` 或等效 capability）：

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

运行原生 Linux 运行时与全栈端到端验收测试（`test/linux_e2e/provision_linux_test.go` 在非特权环境自动 `SKIP` 真实隔离用例，仅执行无特权构建与节点注册预检；特权主机将自动创建隔离网桥 `raile2e1`/`raile2e2`、验证隔离/日志/`DrainNode` 迁移并在 `t.Cleanup` 中自动清理）：

```bash
make test-linux-priv
```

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
