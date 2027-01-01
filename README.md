# Container Provisioning Engine（容器供应引擎）

基于 Go 与 gRPC 的分布式容器供应引擎，采用**控制面与执行面通过 `RuntimeDriver` 严格解耦**的双阶段架构：

- **Phase 1（当前分支已完成）**：纯 Go 控制面（强一致 WAL/Snapshot 存储、多维资源与端口调度器、节点租约心跳、期望/实际双状态机对账、`PlacementEpoch` 脑裂围栏）、Node Agent（局部指数退避重启与 Fence 清理）、`SimDriver` / `ProcDriver` 双执行驱动、`rail-master` / `rail-agent` / `railctl` 三大 CLI 与端到端混沌验收套件。
- **Phase 2（规划中）**：在完全不变更控制面与 `RuntimeDriver` 契约的前提下，挂载原生 Linux 隔离执行驱动 `LinuxDriver`（`PID/UTS/IPC/Mount/Net` Namespaces、`pivot_root`、cgroup v1/v2 自适应限额、`netlink` 网桥与 `veth`）。

---

## 1. 总体架构

```text
[CLI: railctl]
      │  gRPC (ControlPlaneService: Create/Get/List/Start/Stop/Delete/Logs/ListNodes/Drain/Uncordon)
      ▼
┌──────────────────────────────────────────────────────────────────────┐
│ Control Plane (cmd/rail-master -> internal/controlplane)             │
│  ├─ API Server   规格校验、幂等键重放/墓碑防复活、gRPC Status 映射    │
│  ├─ Store        CRC32 WAL + 原子快照压缩 + Version CAS 乐观并发      │
│  ├─ Scheduler    Filter(Ready/!Draining/资源/端口/Labels) -> Score    │
│  └─ Reconciler   周期对账、租约超时重调度、Drain 驱逐、Fence 下发     │
└──────────────▲──────────────────────────────────▲────────────────────┘
               │ gRPC (AgentControlService)       │ gRPC (NodeAgentService)
     Register / Heartbeat / Deregister     Dispatch / Stop / StreamLogs
               │                                  │
┌──────────────┴──────────────────────────────────┴────────────────────┐
│ Node Agent (cmd/rail-agent -> internal/agent)                        │
│  ├─ Heartbeat Loop    定时上报运行态快照与动态分配端口                │
│  ├─ Reconcile Worker  执行启停、FenceStops 强制清理与指数退避重启     │
│  └─ RuntimeDriver     统一容器运行时抽象边界                          │
│       ├─ [Phase 1] SimDriver   内存确定性模拟 + 故障注入 + 端口记账   │
│       ├─ [Phase 1] ProcDriver  宿主机独立进程组子进程 + 真实端口探测  │
│       └─ [Phase 2] LinuxDriver Namespaces + pivot_root + cgroup/net   │
└──────────────────────────────────────────────────────────────────────┘
```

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

因本机工具链锁定 Go 1.22 且零 CGO 依赖，`internal/store` 使用纯 Go 标准库实现崩溃安全存储：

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
| `AgentControlService` | `RegisterNode` / `Heartbeat` / `DeregisterNode` | 节点注册（保留账本与 Draining）、心跳上报与下发 `FenceStops`、优雅下线 |
| `NodeAgentService` | `DispatchContainer` / `StopContainer` / `StreamLogs` | 控制面主动推送容器分配、停止清理与拉取日志流 |

---

## 5. 快速开始

### 5.1 测试与构建

```bash
# 运行全仓单元、集成与端到端混沌测试（开启竞态检测）
make test-race

# 构建 rail-master / rail-agent / railctl 到 /tmp/container-provisioner-bin
make build

# 查看本地多进程演示集群完整命令
make demo-cluster
```

### 5.2 本地多进程集群演示（1 Master + 2 Agent + railctl）

```bash
# 终端 1：启动控制面（可选 -strategy BinPack 或 Spread）
/tmp/container-provisioner-bin/rail-master \
  -listen 127.0.0.1:9090 \
  -data-dir /tmp/rail-master-data \
  -strategy BinPack

# 终端 2：启动 node-1（ProcDriver，真实宿主机子进程）
/tmp/container-provisioner-bin/rail-agent \
  -node-id node-1 \
  -master 127.0.0.1:9090 \
  -driver proc \
  -cpu 2000 -mem 2048 -disk 4096 \
  -port-start 20000 -port-end 20999 \
  -labels zone=a,driver=proc

# 终端 3：启动 node-2（SimDriver，纯内存模拟节点）
/tmp/container-provisioner-bin/rail-agent \
  -node-id node-2 \
  -master 127.0.0.1:9090 \
  -driver sim \
  -cpu 2000 -mem 2048 -disk 4096 \
  -port-start 21000 -port-end 21999 \
  -labels zone=b,driver=sim

# 终端 4：通过 railctl 操作集群
/tmp/container-provisioner-bin/railctl -master 127.0.0.1:9090 nodes
/tmp/container-provisioner-bin/railctl -master 127.0.0.1:9090 create \
  -image busybox \
  -cmd "/bin/sh -c 'echo hello-rail; sleep 30'" \
  -cpu 500 -mem 256 -disk 512 \
  -port 8080 -restart Always \
  -selector driver=proc -idempotency-key demo-1 -name demo-app
/tmp/container-provisioner-bin/railctl -master 127.0.0.1:9090 list
/tmp/container-provisioner-bin/railctl -master 127.0.0.1:9090 logs <container-id> -tail 20
/tmp/container-provisioner-bin/railctl -master 127.0.0.1:9090 drain node-1 -evict=true
/tmp/container-provisioner-bin/railctl -master 127.0.0.1:9090 uncordon node-1
/tmp/container-provisioner-bin/railctl -master 127.0.0.1:9090 stop <container-id> -grace 5
/tmp/container-provisioner-bin/railctl -master 127.0.0.1:9090 start <container-id>
/tmp/container-provisioner-bin/railctl -master 127.0.0.1:9090 delete <container-id>
```

### 5.3 混沌验收测试套件

`test/chaos/cluster_chaos_test.go` 在真实本地 TCP `:0` 端口上覆盖：
1. `TestChaosConcurrentOversubscription`：20 路并发争抢超集群容量 3 倍的资源与冲突静态端口 `25001`，校验零超卖、同节点无端口碰撞、溢出 `Pending` 及 `FailFast` 返回 `ResourceExhausted`。
2. `TestChaosNodePartitionFailoverAndSplitBrainFence`：经可断开 TCP 代理制造 `node-1` 网络分区，验证租约过期后自动迁移至备节点（`Epoch=2`），重连后旧 `Epoch=1` 真实子进程被 `Fence` 强制清理并退出，全集群仅留 1 个运行实例。
3. `TestChaosMasterCrashRestartWALRecovery`：停机重启 `rail-master` 复用同一 `DataDir` 与监听地址，验证节点资源账本、已占用端口、容器 `Epoch` 与幂等键活跃重放/删除墓碑无损恢复。
4. `TestChaosCLIBinariesSmoke`：真实构建并拉起 `rail-master`、`rail-agent`（`proc` + `sim`）与 `railctl`，端到端验证全部 10 个子命令。

---

## 6. Phase 2 路线图预览

详见 `docs/superpowers/plans/2027-01-01-phase2-linux-runtime-plan.md`：
- 在 `internal/runtime/linux`（`//go:build linux`）实现原生 `LinuxDriver`，通过 `RuntimeDriver` 无缝挂载至现有 `rail-agent`；
- 直接使用 Linux `syscall` 实现 `PID/UTS/IPC/Mount/Net` Namespaces 与 `pivot_root` 根文件系统隔离；
- 自适应探测并支持 cgroup v1 / cgroup v2 资源限额（CPU/Memory）；
- 使用 `netlink` 管理 `rail0` 网桥、`veth` pair、容器网络命名空间与纯 Go 用户态端口转发。
