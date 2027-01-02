# Architecture & Design Specification

This document describes the architecture, state model, persistence format, scheduler semantics, and OS isolation boundary of **container-provisioner** — a distributed container provisioning engine written in pure Go and gRPC.

---

## 1. Design Philosophy

A container provisioning engine spans two distinct layers of distributed systems and systems engineering:

1. **Control Plane & Distributed Scheduling (Phase 1)**: API contracts, request idempotency, crash-safe persistent state machine, multi-dimensional resource and port packing, node lease heartbeats, desired/actual state reconciliation, and failover fencing.
2. **Node Execution & Linux Isolation Primitives (Phase 2)**: Translating scheduled container specs into real kernel-isolated processes using Linux Namespaces, `pivot_root`, Cgroups (`v1`/`v2`), and Netlink virtual networking.

By decoupling these layers strictly behind a single [`RuntimeDriver`](../internal/runtime/driver.go) interface:
- **Phase 1** compiles, passes `-race` unit/integration tests, runs multi-process clusters, and executes full chaos verification entirely in unprivileged environments (`SimDriver` and `ProcDriver`) with zero `CAP_SYS_ADMIN`, `protoc`, or Docker dependencies.
- **Phase 2** attaches [`LinuxDriver`](../internal/runtime/linux/driver_linux.go) to the exact same Control Plane and Node Agent without leaking OS-level concerns upward into scheduling or persistence.

---

## 2. Goals & Scope Boundaries

### Core Capabilities
- **gRPC Control Plane & Agent Protocol**: Built on `google.golang.org/grpc v1.58.1` with canonical Protobuf IDL ([`api/proto/v1/provisioner.proto`](../api/proto/v1/provisioner.proto)) and custom JSON HTTP/2 codec (`api/v1`) supporting Unary and Server-Streaming RPCs without external `protoc` code generation.
- **Crash-Safe WAL & Atomic Snapshots**: Pure-Go CRC32-framed Write-Ahead Log and atomic snapshot compaction (`fsync` + `rename`) with optimistic concurrency (`Version` CAS) and post-delete idempotency tombstones.
- **Lifecycle, Scheduling & Split-Brain Fencing**:
  - Service restart policies (`Never`, `OnFailure`, `Always`) and explicit `StopContainer` / `StartContainer` transitions.
  - Multi-dimensional scheduling (`CPUMillis`, `MemoryMB`, `DiskMB`, node label selectors, static/dynamic host ports) with `BinPack` and `Spread` strategies.
  - Monotonic `PlacementEpoch` fencing to terminate stale partitioned containers upon node reconnection.
- **Zero-CLI Native Linux Isolation**: Direct Linux syscalls (`unshare`/clone flags, `pivot_root`, `waitid`), `sysfs` cgroup v1/v2 control, and `github.com/vishvananda/netlink v1.3.0` (`rail0` bridge, IPAM, `veth` pairs, user-space TCP port proxy).

### Explicit Non-Goals
- Remote OCI Registry auth/pull protocol — images in Phase 2 accept local rootfs directories or `.tar` / `.tar.gz` archives.
- Shelling out to `docker`, `containerd`, `runc`, `ip`, or `iptables` CLIs.

---

## 3. High-Level Architecture

```text
[CLI: railctl]
      │  gRPC (ControlPlaneService: Container/Node/Event/Stats/Exec/Cluster/SetNodeTaints/Deployment RPCs)
      ▼
┌─────────────────────────────────────────────────────────────────────────┐
│ Control Plane (cmd/rail-master -> internal/controlplane)                │
│  ├─ API Server        Validation, IdempotencyKey/Tombstone, Status map  │
│  ├─ Store             CRC32 WAL / RaftStore + Snapshot + CAS Version    │
│  ├─ Scheduler         Filter(Ready/!Draining/Resources/Ports/Labels/    │
│  │                    Taints/Affinity/AntiAffinity) + Layered Scoring   │
│  └─ Reconciler        Lease failover, NoExecute, Deployments, Fencing   │
└──────────────▲────────────────────────────────────▲─────────────────────┘
               │ gRPC (AgentControlService)         │ gRPC (NodeAgentService)
     Register / Heartbeat / Deregister       Dispatch / Stop / StreamLogs
               │                                    │
┌──────────────┴────────────────────────────────────┴─────────────────────┐
│ Node Agent (cmd/rail-agent -> internal/agent)                           │
│  ├─ Heartbeat Loop    Reports resource usage, statuses & AssignedPorts  │
│  ├─ Reconcile Worker  Applies Desired/Fence, backoff restarts           │
│  └─ RuntimeDriver     Clean execution driver boundary                   │
│       ├─ SimDriver    Deterministic memory simulator + fault injection   │
│       ├─ ProcDriver   Isolated process-group subprocesses + port checks │
│       └─ LinuxDriver  Namespaces + pivot_root + cgroups + netlink       │
└─────────────────────────────────────────────────────────────────────────┘
```

---

## 4. State Model, Accounting & Fencing

### 4.1 Dual-State Machine & Node Connectivity Split
- **Container `DesiredState`**: `Running`, `Stopped`, `Deleted`.
- **Container `ActualState`**: `Pending`, `Scheduled`, `Starting`, `Running`, `Stopping`, `Stopped`, `Failed` — validated via `domain.CanTransitionActual` to reject regressions or invalid jumps.
- **Node Connectivity vs. Operational Drain**:
  - `Connectivity` (`Ready`, `Unreachable`, `Offline`) is separated from `Draining bool`.
  - When an `Unreachable` node resumes heartbeats, its connectivity returns to `Ready` **without** accidentally clearing an operator-set `Draining` flag; `UncordonNode` clears `Draining` explicitly, and `DeregisterNode` transitions gracefully exiting agents to `Offline`.

### 4.2 Restart Policy & Resource Reclamation
- Supports `RestartPolicy`: `Never`, `OnFailure` (default), `Always` with configurable `MaxRestarts`.
- When stopped via `StopContainer` (or permanently `Failed`), `CPUMillis`, `MemoryMB`, and `HostPorts` are immediately released while `DiskMB` and metadata stay reserved.
- Calling `StartContainer` attempts in-place re-allocation on the previous node first; if compute/ports are unavailable, `NodeID` clears for fresh cluster scheduling.
- Non-zero exits eligible for restart are handled locally by the Agent with exponential backoff (`RestartCount` incremented).

### 4.3 `PlacementEpoch` Split-Brain Fencing
- Every placement or failover/drain migration monotonically increments `PlacementEpoch`.
- If a partitioned node reconnects and reports an outdated `(NodeID, Epoch)`, the Control Plane rejects state mutation and returns `FenceStops` inside `HeartbeatResp`, instructing the stale Agent to terminate and remove the zombie instance immediately.

### 4.4 Idempotency Tombstones
- `CreateContainer` deduplicates requests via `IdempotencyKey + SpecHash`.
- Once an agent confirms deletion (or its node is `Offline`), the active container record and `DiskMB` reservation are purged, while an `IdempotencyRecord{Deleted: true}` tombstone remains in WAL/snapshots. Late retries with a deleted key receive `codes.FailedPrecondition` instead of resurrecting deleted workloads.

### 4.5 Phase 6 Deployment & Taint State Summary
- `DeploymentRecord` embeds bounded `Revisions` (`RevisionHistoryLimit` default `10`, range `[2, 50]`) and directly manages child `ContainerRecord` instances linked via `DeploymentID`, `DeploymentRevision`, and `DeploymentSpecHash`, without introducing a persistent `ReplicaSet` layer.
- `NodeRecord.Taints` is independently persisted and preserved across `RegisterNode` heartbeats/reconnects (`domain.CloneTaints`).
- `ContainerRecord.TaintEvictAfter` records a crash-safe `NoExecute` grace deadline across Raft Leader failover and is cleared unconditionally on assignment or reset to `ActualPending` (see §11).

---

## 5. Scheduler Scoring & Port Mapping

Nodes track `Capacity{CPUMillis, MemoryMB, DiskMB}`, `Allocated{...}`, and `AllocatedPorts map[int32]string`.

- **Filtering**: Requires `Connectivity == Ready`, `!Draining`, sufficient unallocated CPU/Memory/Disk, matching node selector labels, and conflict-free requested static host ports (`HostPort > 0`).
- **Scoring**:
  $$U_{after} = \frac{1}{3}\left(\frac{CPU_{alloc}+cpu}{CPU_{cap}} + \frac{Mem_{alloc}+mem}{Mem_{cap}} + \frac{Disk_{alloc}+disk}{Disk_{cap}}\right)$$
  - `BinPack` (default): $\text{score} = 100 \times U_{after}$
  - `Spread`: $\text{score} = 100 \times (1 - U_{after})$
  - Ties break deterministically by lexical `NodeID`.
- **Port Allocation**:
  - `HostPort > 0`: Validated in Scheduler Filter and atomically reserved during the Store scheduling transaction.
  - `HostPort == 0`: Dynamically allocated by the Agent's `PortAllocator` (default `[20000, 29999]`) and synchronized back into `ContainerRecord.AssignedPorts` and node `AllocatedPorts` atomically inside heartbeat handling.

---

## 6. Crash-Safe WAL & Snapshot Format (`internal/store`)

Pure-Go persistence using two files inside the master data directory:
- `state.wal`: Append-only `fsync`-backed binary log.
- `state.snap`: Compacted state snapshot atomically replaced via `state.snap.tmp` -> `fsync` -> `rename`.

```text
+------------------+--------------------+------------------+-----------------------+
| Magic (4 Bytes)  | PayloadLen (4 B)   | CRC32 (4 Bytes)  | JSON Payload (N B)    |
| 0x5241494C "RAIL"| uint32 <= 64 MiB   | IEEE CRC32       | walRecord UTF-8 JSON  |
+------------------+--------------------+------------------+-----------------------+
```

- **Crash Recovery**: A torn frame or corrupted CRC at EOF is safely truncated back to the last valid offset; mid-file corruption causes an explicit startup error to prevent silent data loss.
- **Compaction**: Triggered automatically once appended frames reach `-compact-threshold` (default `128`). Commit durability precedes compaction so a compaction error is logged rather than falsely failing an already committed client mutation.

---

## 7. `RuntimeDriver` & Phase 2 `LinuxDriver` Internals

### 7.1 `RuntimeDriver` Contract (`internal/runtime/driver.go`)
- `Name() string`
- `CreateAndStart(ctx context.Context, spec ContainerSpec) (RuntimeStatus, error)`
- `Stop(ctx context.Context, id string, gracePeriod time.Duration) error`
- `Remove(ctx context.Context, id string) error`
- `Inspect(ctx context.Context, id string) (RuntimeStatus, error)`
- `List(ctx context.Context) ([]RuntimeStatus, error)`
- `StreamLogs(ctx context.Context, id string, follow bool) (<-chan LogLine, error)`
- `Stats(ctx context.Context, id string) (domain.ContainerStats, error)`
- `Exec(ctx context.Context, id string, opts ExecOptions) (int, error)`

Optional driver extension: `ProbeExecutor` (`ExecuteProbe(ctx, containerID, kind, spec)`) allows `SimDriver` to inject deterministic probe results without network sockets.

### 7.2 `LinuxDriver` Components (`internal/runtime/linux`, `//go:build linux`)
1. **3-Pipe Re-Exec Bootstrap (`init_linux.go`, `driver_linux.go`)**:
   - Spawns `/proc/self/exe __container-init__` with `CLONE_NEWUTS | CLONE_NEWPID | CLONE_NEWNS | CLONE_NEWIPC | CLONE_NEWNET` and `Setpgid=true`, restoring `O_CLOEXEC` on inherited pipe fds.
   - `syncPipe` blocks container init until parent finishes cgroup attachment and netns setup.
   - `configPipe` streams JSON bootstrap payload asynchronously (avoiding 64KB pipe deadlocks with large envs and never leaking host env vars).
   - `readyPipe` leverages `O_CLOEXEC` EOF atomicity upon `syscall.Exec` success or captures init error details on failure.
2. **Rootfs & `pivot_root` Isolation (`rootfs_linux.go`)**:
   - Accepts directory or `.tar` / `.tar.gz` / `.tgz` rootfs with strict path traversal and escaping symlink-chain checks.
   - Marks `/` as `MS_REC | MS_PRIVATE`, self-binds rootfs, mounts private `/proc`, read-only `/sys`, `tmpfs /dev` (minimal `null`/`zero`/`random`/`urandom` nodes), optional `tmpfs /tmp` sized to `DiskMB`, then executes `PivotRoot` and `umount2(..., MNT_DETACH)`.
3. **Adaptive Cgroup v1/v2 (`cgroup_linux.go`)**:
   - Auto-detects unified v2 (`<CgroupRoot>/cgroup.controllers` regular file) vs. v1 multi-controller hierarchy (handling merged `cpu,cpuacct` directories; gracefully degrading when v1 `pids` is absent).
   - Applies limits before moving the container PID (two-phase binding with newly-created directory rollback on error).
   - Exposes `ReadStats` for live CPU (`cpu.stat` / `cpuacct.usage`), memory (`memory.current` / `memory.usage_in_bytes`), and PIDs (`pids.current` / `pids.max`).
4. **Netlink Bridge, IPAM & TCP Port Proxy (`network_linux.go`)**:
   - Ensures bridge (default `rail0`, `10.88.0.0/16`) via `vishvananda/netlink`, allocates unique container IPv4 via thread-safe bitmap IPAM, generates deterministic `IFNAMSIZ`-safe `veth` names (`vh<10hex>` / `vc<10hex>` scoped by bridge + container ID), moves container veth into target netns as `eth0`, enables `lo`, sets default route, and starts user-space TCP proxies for mapped ports (UDP is explicitly unsupported).
5. **Dual-Build Container Namespace `Exec` (`exec_cgo_linux.go`, `exec_nocgo_linux.go`)**:
   - `cgo` builds embed a single-threaded C `__attribute__((constructor))` (`nsexec`) that runs before Go runtime startup, calls `setns` on `/proc/<pid>/ns/{ipc,uts,net,pid,mnt}`, forks into the target PID namespace, and hands off to `RunContainerExec()` via `__container-exec__`.
   - `!cgo` builds preserve zero-CGO compilation by delegating namespace entry to `nsenter` while sharing the same 3-pipe handshake, cgroup attachment, and PTY forwarding.

---

## 8. Phase 3 Observability, Probes, Telemetry, Exec & Web UI

### 8.1 Health Probes (`internal/domain`, `internal/agent/probe.go`)
- `ContainerSpec` supports optional `LivenessProbe` and `ReadinessProbe` (`http`, `tcp`, or `exec`), validated before normalization (`Period=5s`, `Timeout=1s`, `FailureThreshold=3`, `SuccessThreshold=1`, HTTP `Path="/"`).
- Specs without probes keep `Ready = (ActualState == ActualRunning)`.
- Each running generation spawns a serialized probe loop canceled on stop/restart/fence so stale results cannot overwrite a newer generation (`runGeneration` guard).
- Readiness transitions emit `ReadinessPassed` / `ReadinessFailed` edge events without killing the container; liveness exhaustion feeds through the existing `ShouldRestart` + exponential backoff state machine and reports `LivenessFailed`.

### 8.2 Bounded Event Ledger & Sub-Heartbeat Accuracy (`internal/store`, `internal/controlplane`)
- `Store` persists a bounded `EventRecord` list (`MaxEvents` default `1000`) with monotonic `Seq` across `state.wal` and `state.snap`, notifying live subscribers without blocking `Store.mu`.
- `ListEvents` returns the latest `Limit` matching records when `SinceSeq == 0` (tail window) and forward ascending pages when `SinceSeq > 0`.
- `StreamEvents` replays history (`SinceSeq > 0` or `Limit > 0`) and transitions seamlessly to live delivery using `lastSentSeq` deduplication.
- Node Agents buffer critical sub-heartbeat edge transitions in `HeartbeatReq.Events` and clear only acknowledged batches; Control Plane filters fenced `(NodeID, Epoch)` events and syncs `ContainerStatusReport.RestartCount`.

### 8.3 Telemetry Cache (Zero WAL Write Amplification)
- `SimDriver` synthesizes deterministic metrics (with test override support), `ProcDriver` reads `/proc/<pid>/{stat,statm}` plus PGID process counts, and `LinuxDriver` reads cgroup v1/v2 counters.
- Heartbeat `ContainerStatusReport.Stats` feeds an in-memory map on `controlplane.Server` (`SnapshotStats` / `GetContainerStats`) guarded by fencing checks and evicted on stop/fail/delete/node loss. Stats are never written to `state.wal`.

### 8.4 Bidirectional Streaming `Exec` & PTY Handling
- `ControlPlaneService.ExecContainer` transparently proxies bidi `ExecFrame` streams to `NodeAgentService.Exec`.
- Handshake requires non-empty `Init{ContainerID, Command}` on the first frame; `Exec` on non-`Running` containers returns `codes.FailedPrecondition`.
- `internal/runtime/pty_linux.go` allocates non-blocking `/dev/ptmx` masters paired with blocking `/dev/pts/<n>` slaves and updates window size via `TIOCSWINSZ`.
- `railctl exec` serializes all `Send`/`CloseSend` calls under `sendMu`, enables raw termios via `golang.org/x/sys/unix` only when `-t` is attached to a real TTY (ignoring `ENOTTY` cleanly), watches `SIGWINCH`, sends `CloseStdin: true` immediately when neither `-i` nor `-t` is set, and returns remote non-zero `ExitCode` via `exitError{code}`.

### 8.5 Embedded Web Dashboard & Prometheus `/metrics` (`internal/webui`)
- Opt-in via `rail-master -http-listen <addr>` (empty disables HTTP server). Graceful shutdown drains HTTP/SSE before closing the Store.
- Endpoints:
  - `GET /`: zero-build `go:embed` dashboard (`static/index.html`, pure HTML/CSS/JS using `textContent` escaping).
  - `GET /api/v1/overview`: cluster KPIs, nodes, containers, live stats, recent events, `latest_seq`, and `raft` cluster summary.
  - `GET /api/v1/events`: event filtering + SSE `?follow=1` (subscribes before writing headers and replays safely).
  - `GET /api/v1/containers/{id}/logs`: log tail JSON or SSE `?follow=1` (headers deferred until first line/EOF so errors return proper 404/409/503 status codes).
  - `GET /metrics`: Prometheus text v0.0.4 exposition (`rail_nodes_total`, `rail_node_{cpu,memory,disk}_{capacity,allocated}_*`, `rail_containers_total`, `rail_container_cpu_percent`, `rail_container_memory_bytes`, `rail_container_restarts_total`, `rail_events_total`, `rail_raft_role`, `rail_raft_term`, `rail_raft_commit_index`, `rail_raft_applied_index`).

---

## 9. Phase 4 Multi-Master Raft HA & Full-Link mTLS

### 9.1 Raft Consensus & Replicated Store (`internal/raft`, `internal/store`)
- `store.StateEngine` encapsulates the deterministic in-memory state machine and snapshot/command codec shared between standalone `Store` (`state.wal` + `state.snap`) and HA `RaftStore` behind the unified `store.Backend` interface.
- `internal/raft` implements single-group Raft purely in Go over gRPC (`RaftService`: `RequestVote`, `AppendEntries`, `InstallSnapshot`):
  - `PreVote` prevents partitioned followers from bumping cluster term.
  - `CheckQuorum` steps down isolated leaders when majority contact lapses.
  - Current-term `NoOp` activation barrier & `ReadIndex` heartbeat quorum guarantee linearizable leadership reads/writes.
  - CRC32-framed Raft WAL, conflict-term backtracking, and chunked `InstallSnapshot` transfer keep lagging or restarted followers caught up cleanly.

### 9.2 Leader Election Grace Window & Client Failover (`internal/controlplane`, `api/v1`)
- Non-leader nodes return `codes.FailedPrecondition` with `x-rail-leader-addr` / `x-rail-leader-id` gRPC trailers when a leader is known (or `codes.Unavailable` during election gaps).
- Upon election, the new leader holds an election lease grace window (`LeaseTTL`) before marking previously `Ready` nodes `Unreachable`, protecting live containers from spurious rescheduling/restarts across leader failover.
- `api/v1.LeaderPool` caches connections, tracks preferred leader hints, validates optional `tlsx.Config` fail-closed, and guards retries via `retryOnUnavailable` (`Unavailable`/`DeadlineExceeded` are only retried when explicitly idempotent).
- `rail-agent` uses `LeaderPool` with comma-separated `-master` addresses; `railctl` generates a single per-invocation UUIDv4 in `create` when `-idempotency-key` is omitted, reconnects `events -follow` seamlessly with `SinceSeq=lastSeq`, exposes `cluster -output table|json`, and surfaces explicit disconnect notices on `exec` leader loss without silently replaying commands.

### 9.3 Zero-Dependency mTLS & Role/NodeID Authorization (`internal/tlsx`)
- `tlsx.Config` enforces fail-closed validation (TLS 1.2+, paired cert/key, CA required when `RequireClientCert` or `AllowedClientOUs` is set, no bare `ServerName` fallback to system roots).
- Control Plane gRPC interceptors bind verified leaf certificate OUs and identities per service prefix:
  - `/provisioner.v1.RaftService/` -> `OU=master` only.
  - `/provisioner.v1.AgentControlService/` -> `OU=agent` (with CN/SAN NodeID matching) or `OU=master`.
  - `/provisioner.v1.ControlPlaneService/` -> `OU=cli` or `OU=master`.
- Agent `NodeAgentService` mTLS restricts callers to `OU=master`.
- Web UI optional HTTPS/mTLS (`-http-tls-cert`, `-http-tls-key`, `-http-tls-client-ca`) serves `409 Conflict` JSON with `leader_id`/`leader_addr` on Follower log requests, exposes Raft state in `/api/v1/overview` and `/metrics`, and restricts client certificates to `cli`/`master` OUs via `RequireClientCertOU` (valid CA `agent` certs receive HTTP `403 Forbidden`).

---

## 10. Phase 5：纯 Go OCI 拉取、OverlayFS、持久化卷与 Seccomp-BPF 安全隔离

### 10.1 纯 Go OCI Distribution v2 客户端与本地 CAS 缓存 (`internal/oci`)
- **OCI v2 拉取客户端 (`oci.Client`)**：基于 Go 标准库实现只读 OCI v1 / Docker v2 Schema 2 清单与多架构 Index（自动选择 `linux/<GOARCH>`，拒绝嵌套 Index）及 Blob 流式拉取（默认 `DisableCompression=true` 确保字节流与 `sha256`/`sha512` 内容摘要一致，单 Manifest/Config 上限 4 MiB、单 Blob 上限 512 MiB）。
- **TLS、鉴权与重定向策略**：
  - 支持自定义 PEM CA（`-oci-tls-ca` / `ClientConfig.TLSCAFile`，TLS 1.2+）、Docker/OCI `auth.json`（`-oci-auth-file` / `ClientConfig.AuthFile`，错误消息严格脱敏绝不输出凭据原文）与 RFC 6750 `WWW-Authenticate: Bearer` 引号参数解析及 Token 缓存（未配置 Bearer 时回退 Basic）。
  - 仅在目标属于回环地址且对端返回明文 HTTP 响应时回退 HTTP（TLS 证书校验失败绝不降级），以及显式匹配 `-oci-insecure-registries`（支持 `host` 或精确 `host:port`）时允许 HTTP；每次 HTTP 重定向（上限 10 跳）均重新校验策略，跨主机跳转或 `https -> http` 降级时强制剥离 `Authorization` 头。
- **内容寻址缓存 (`oci.Store`) 与 Single-Flight**：
  - 落盘布局位于 `<StateDir>/images/{blobs/<algo>/<hex>, layers/<hex>/, refs/<sha256(ref)>.json}`，并支持 `oci:///...` 与本地目录/tar 区分（`oci.IsLocalRootfs`）。
  - 并发拉取同一规整化 `Reference.String()` 时通过 `flights` 执行 Single-Flight 去重：共享拉取绑定独立 `context.Background()`，仅当所有等待方均取消时才中止上游下载；不同镜像共享同一 layer digest 时通过 `acquireLayerLock` 串行解包。
- **Whiteout 提取与 `ImageConfig` 继承**：
  - `ExtractTarSafe`（`HandleWhiteouts: true`）防御 tar-slip、多级符号链接逃逸、硬链接越界、setuid/setgid 残留与解压炸弹，并将 `.wh.<name>` / `.wh..wh..opq` 写入兄弟侧车文件 `layers/<hex>.meta.json`（`LayerWhiteouts{Deleted, OpaqueDirs}`），确保 `layers/<hex>/` 保持纯净以供 OverlayFS 只读 `lowerdir` 复用。
  - `ResolveLaunchSpec` 按 OCI/K8s 惯例合并 `Entrypoint`/`Cmd`、`Env`、`WorkingDir` 与 `User`；若合并后缺少可执行命令，或 `User` 非纯数值 `uid` / `uid:gid`（范围 `[0, 65534]`），直接以 `domain.ErrPermanent`（`MarkPermanent`）Fail-Closed 拒绝。

### 10.2 Agent `ImageDriver` 异步拉取与永久错误快速失败 (`internal/agent`, `internal/runtime`)
- **锁外异步拉取**：`runtime.ImageDriver`（`IsImageReady`、`EnsureImage`）由 `linux.Driver` 实现。Agent `dispatchOrPullLocked` 检查本地镜像未就绪时，仅短暂获取并释放 `a.mu` 登记 `entry.pulling = true` 与 `pullCancel`（派生自 `a.lifeCtx`）后立即返回，实际 `EnsureImage` 在 `runAsyncPull` 中完全脱离外层 `reconcileMu` 与内层 `a.mu` 执行，避免慢速镜像下载阻塞心跳续租、其他容器调度或 `FenceStops` 清理。
- **竞态取消与止重拉保护**：`Stop`、`Fence`、新 `Epoch` 替换或 Agent 优雅停机通过 `cancelPullLocked` 非阻塞取消在途拉取；若取消后底层 `Stop` 临时失败，`deferRestartAfterStopFailure` 将重试推迟至 `defaultRetryInterval`，防止下一拍心跳误触发立即重拉。
- **永久失败短路 vs. 可重试退避**：`runAsyncPull` 与 `CreateAndStart` 失败统一进入 `handleStartErrorUnderLock`：
  - 命中 `domain.IsPermanent`（如 `4xx` 除 `408`/`429` 外的 HTTP 错误、校验和/大小不匹配、非法用户、空命令、驱动不支持卷/安全配置）时，绕过 `ShouldRestart`（包括 `RestartAlways`）直接收敛至 `ActualFailed`（`PermanentFail = true`）。
  - 网络超时、`408`、`429` 与 `5xx` 保留普通错误语义，继续沿指数退避重试链路恢复。

### 10.3 OverlayFS、持久化卷与 `PinnedNodeID` 调度亲和 (`internal/runtime/linux`, `internal/scheduler`, `internal/store`, `internal/controlplane`)
- **存储驱动策略**：`-storage-driver` 支持 `auto`（默认解析为 `overlay`）、`overlay` 与 `vfs`。`auto`/`overlay` 下挂载 `overlay` 失败时直接报错 Fail-Closed，绝不静默降级至 `vfs`；含 whiteout 的层经 `materializeOverlayLayer` 在 `<StateDir>/overlay-layers/<key>`（配对 `.ready` 兄弟标记文件）生成含 `0/0` 字符设备节点与 `trusted.overlay.opaque` xattr 的兼容层，无 whiteout 层零拷贝复用 `layers/<hex>/`；`BuildOverlayMountData` 将 bottom-up 层序反转为内核要求的 `lowerdir=top:...:base`。显式指定 `-storage-driver=vfs` 时通过 `oci.MergeVFSLayers` 按 `os.Lstat` 无符号链接检查合并至 `<containerDir>/rootfs`。
- **受控 Bind 挂载与持久化命名卷**：
  - **Bind 白名单**：`-volume-allowed-prefixes` 默认为空（Fail-Closed 禁用全部 bind）。配置后 `ValidateBindSource` 对源路径与各前缀均执行 `filepath.EvalSymlinks` 并通过 `filepath.Rel` 校验目录包含关系，拦截 `".."`、`/`、符号链接逃逸及兄弟前缀绕过。
  - **Named Volume 持久化**：`EnsureNamedVolume` 在 `<StateDir>/volumes/<name>` 下托管命名卷；容器 `Stop`/`Remove`/`Delete` 调用 `CleanupRootfs` 仅清理 `<containerDir>/{rootfs,overlay}`，保留命名卷与共享镜像层；仅在首次全新创建目录且 `uid > 0 && writable` 时执行 `Chown`（`Chown` 失败回滚删除空目录），绝不篡改既有卷或只读卷属主。
- **挂载与 `ReadOnlyRootfs` 顺序**：`PivotRootAndMount` 在私有挂载命名空间内严格按序执行：`/` 递归 `MS_PRIVATE` -> 可选 `overlay` 挂载至 `MergedDir` -> `MS_BIND|MS_REC` 自绑定 -> `/proc`、只读 `/sys`、受限 `tmpfs /dev`（含 `null`/`zero`/`random`/`urandom`） -> `/tmp` `tmpfs`（按 `DiskMB` 限容） -> 逐条卷挂载（`ResolveContainerMountTarget` 逐段 `os.Lstat` 禁符号链接并拒绝 `/`、`/tmp`、`/proc*`、`/sys*`、`/dev*`，只读卷追加 `MS_REMOUNT|MS_RDONLY`） -> `PivotRoot` + `Chdir("/")` + `Unmount("/.pivot_old", MNT_DETACH)` -> 若 `ReadOnlyRootfs` 为 true，对 `/` 执行非递归 `MS_BIND|MS_REMOUNT|MS_RDONLY`（保持 `/tmp` `tmpfs` 与可写卷可写）。
- **控制面 `PinnedNodeID` 调度亲和**：含卷容器在首次 `Store.AssignContainer` 时自动记录 `PinnedNodeID`（`reconciler.go` 与 `server.go` 对历史记录亦做防御性补全）。当节点进入 `Unreachable`/`Offline`、`DrainNode` 排空或 `StartContainer` 容量不足停泊回 `ActualPending` 清空 `NodeID` 时，均保留 `PinnedNodeID`；`Scheduler.FilterNodes` 严格禁止跨节点漂移，原节点不可用时 `markInsufficientCapacity` 明确上报 `pinned node <id> unavailable`。

### 10.4 纯 Go cBPF Seccomp-BPF、最小权限降权与边界约束 (`internal/runtime/linux`, `internal/domain`)
- **纯 Go cBPF Seccomp 白名单 (`seccomp_linux.go`, `seccomp_amd64_linux.go`, `seccomp_arm64_linux.go`)**：零 CGO / 零 `libseccomp` 依赖，在 `amd64`（`AUDIT_ARCH_X86_64`）与 `arm64`（`AUDIT_ARCH_AARCH64`）上校验 `seccomp_data.arch`（不匹配触发 `SECCOMP_RET_KILL_PROCESS`）、阻断 `>= 0x40000000` 的 x32 ABI / 高位绕过（返回 `EPERM`），并以分块 `JEQ`（块大小 255 规避 cBPF `uint8` 跳转偏移溢出）放行精选 Go runtime/glibc/BusyBox 系统调用，其余默认返回 `SECCOMP_RET_ERRNO | EPERM`。
- **不可逆降权顺序 (`ApplyProcessSecurity`)**：在 `runtime.LockOSThread()` 锁定线程且完成 `PivotRootAndMount` 与可执行文件解析之后、紧贴 `syscall.Exec` 之前依次执行：
  1. `capget` 预检必需特权（`CAP_SETPCAP`、`CAP_SETUID`/`CAP_SETGID`）；
  2. `PR_CAPBSET_DROP` 裁剪 bounding set；
  3. 切向非 root 且需要保留 `AmbientCapsMask` 时，先设置 `PR_SET_KEEPCAPS=1` 并执行预备 `capset`（暂留 `CAP_SETUID`/`CAP_SETGID`）；
  4. 严格按 `Setgroups(nil)` -> `Setgid` -> `Setuid` 切换身份；
  5. 执行最终 `capset`（root 清空 Inheritable；non-root 仅保留 `AmbientCapsMask`、关闭 `PR_SET_KEEPCAPS=0` 并逐位 `PR_CAP_AMBIENT_RAISE`）；
  6. 设置 `PR_SET_NO_NEW_PRIVS=1`（`seccomp=default` 强制要求为 `true`）；
  7. 安装 `PR_SET_SECCOMP`（`SECCOMP_MODE_FILTER`）。
- **向后兼容与多驱动 Fail-Closed**：`railctl create` 通过 `fs.Visit` 仅在显式传入安全标志时填充 `Spec.Security`，未传时保持 `nil` 以兼容 Phase 1–4 `SpecHash` 与 `-driver=sim`/`proc`；`SimDriver` 与 `ProcDriver` 在收到 `len(spec.Volumes) > 0 || spec.Security != nil` 时一律以 `domain.ErrPermanent` Fail-Closed 拒绝。
- **运维与权限边界说明**：
  - **CGO 与 `!cgo` `Exec` 差异**：生产环境 `rail-agent` 应保持默认开启 CGO 构建，使 `Exec`（`exec_cgo_linux.go`）在 `setns` + `fork` 后通过 `RunContainerExec` 执行与 PID 1 完全一致的 `ApplyProcessSecurity`（Seccomp + Capabilities + UID/GID）；`CGO_ENABLED=0` 静态测试构建会退化为 `exec_nocgo_linux.go` 调用宿主机 `nsenter`（会过滤 `LD_*` 环境变量且无法在 Go 侧对 `Exec` 注入 Seccomp/Capability/UID 降权，但 PID 1 自身在两种构建下均强制实施完整隔离）。
  - **`SYS_CHROOT` 双重护栏**：`SYS_CHROOT` 保留在 `domain.safeCapabilities` 10 项安全能力字典中，但默认 Seccomp 白名单（`defaultSeccompSyscalls`）刻意未放行 `chroot` 系统调用；仅当显式配置 `-seccomp=unconfined` 时才允许执行 `chroot`。
  - **宿主机能力要求**：在部分能力受限宿主机上，若需执行 whiteout `.wh.*` 物化（字符设备 `0/0` / `/dev` 回退）及容器 UID/Capability 降权，除 `CAP_NET_ADMIN` 与 `CAP_SYS_ADMIN` 外，还必须具备 `CAP_MKNOD`、`CAP_SETPCAP`、`CAP_SETUID` 与 `CAP_SETGID`。
  - **Phase 5 CLI 参数汇总**：
    - `rail-agent`：`-storage-driver`（`auto|overlay|vfs`）、`-volume-allowed-prefixes`、`-oci-insecure-registries`、`-oci-tls-ca`、`-oci-auth-file`。
    - `railctl create`：`-volume`、`-seccomp`（`default|unconfined`）、`-read-only-rootfs`、`-user`（`uid` 或 `uid:gid`）、`-cap-drop`、`-cap-add`、`-no-new-privs`。

---

## 11. Phase 6：多副本 Deployment、亲和/反亲和与节点污点容忍编排引擎

### 11.1 领域模型、归一化与共享匹配原语 (`internal/domain/orchestration.go`, `types.go`)
- **节点污点与容器容忍度**：
  - `TaintEffect` 支持 `NoSchedule`、`PreferNoSchedule` 与 `NoExecute`；`Taint{Key, Value, Effect}` 在同一节点内以 `(Key, Effect)` 唯一，`ApplyNodeTaints` 按“先 `Remove` 后 `Upsert`”原子合并并按 `(Key, Effect)` 字典序排序以保证 Raft 回放确定性（`Remove` 中 `Effect == ""` 清空该 `Key` 下全部污点）。
  - `Toleration{Key, Operator, Value, Effect, TolerationSeconds}`：`Operator` 为空规范化为 `Equal`；`Key == ""` 仅允许配合 `Exists` 通配全部污点键；`Exists` 禁止携带非空 `Value`；`TolerationSeconds != nil` 要求 `>= 0` 且仅允许在 `Effect == ""` 或 `NoExecute` 时设置。
  - `NodeRecord.Taints`（`json:"taints,omitempty"`）在 `RegisterNode` 重连/心跳时通过 `domain.CloneTaints(n.Taints)` 显式保留，不会被节点上报清空或覆盖。
- **亲和与反亲和**：
  - `LabelSelectorOperator` 支持 `In`、`NotIn`、`Exists`、`DoesNotExist`；缺失标签语义对齐 Kubernetes（`In`/`Exists` 返回 `false`，`NotIn`/`DoesNotExist` 返回 `true`）。
  - `AffinitySpec` 组合 `NodeAffinity`（`NodeAffinitySpec`）、`ContainerAffinity` 与 `ContainerAntiAffinity`（`ContainerAffinityRule`）；所有 `PreferredDuringScheduling` 项要求 `Weight ∈ [1, 100]`；`ContainerAffinityTerm` 要求 `TopologyKey` 非空且 `MatchLabels`/`MatchExpressions` 至少指定其一。
  - `ContainerSpec` 新增 `Labels`、`Affinity`、`Tolerations`（全部 `omitempty`，保持 Phase 1–5 零值 JSON 与 `SpecHash` 完全向后兼容）；`ContainerRecord` 新增 `DeploymentID`、`DeploymentRevision`、`DeploymentSpecHash`、`TaintEvictAfter`。
- **一等公民 `DeploymentRecord` 与有界 `Revisions`**：
  - 不引入独立 `ReplicaSet` 中间对象，由 `DeploymentRecord` 直接纳管带 `DeploymentID` 的托管 `ContainerRecord`，内嵌 `Revisions []DeploymentRevision`（`Revision`、`SpecHash`、`Template`、`ChangeReason`、`CreatedAt`）。
  - `DeploymentStrategyType` 支持 `RollingUpdate`（默认）与 `Recreate`：`RollingUpdateStrategy` 均未设时补默认 `MaxUnavailable=1, MaxSurge=1`；仅设 `MaxUnavailable=0` 时自动补 `MaxSurge=1`；仅设另一项时缺省补 `0`；显式同时传 `0` 与 `0` 校验拒绝。
  - `RevisionHistoryLimit`：`0` 默认 `DefaultDeploymentRevisionHistoryLimit` (`10`)，非零合法范围 `[2, 50]`（`MinDeploymentRevisionHistoryLimit`..`MaxDeploymentRevisionHistoryLimit`）。
  - 模板默认值与哈希隔离：`ValidateDeploymentCreate` / `ValidateDeploymentUpdate` 在 `Normalized` 之前执行 `ValidateContainerSpec`；Deployment 模板 `RestartPolicy == ""` 补全为 `RestartAlways`（`MaxRestarts=0`），`Labels["app"] == ""` 自动补填 `dep.Name`。`DeploymentRecord.SpecHash` 仅覆盖归一化 `Template`（因此 `Scale`/`Pause`/`Strategy`/`RevisionHistoryLimit` 调整不递增 `CurrentRevision`；回滚至历史 `SpecHash` 时递增新代次并复用 `DeploymentSpecHash == dep.SpecHash` 的存活健康副本）；而 `CreateDeployment` 的存储幂等哈希 `deploymentCreateHashPayload` 覆盖全部不可变建参（`Name`、`Replicas`、`Strategy`、`RevisionHistoryLimit`、`TemplateSpecHash`）。
  - **`DeploymentStatus` 口径**：
    - `ObservedRevision`：当前 `dep.CurrentRevision`；
    - `Replicas`：全部非 `DesiredDeleted` 的活跃托管副本数；
    - `UpdatedReplicas`：匹配当前 `dep.SpecHash` 且非 `DesiredDeleted` 的活跃副本数；
    - `ReadyReplicas` / `AvailableReplicas`：均统计**跨修订的全部活跃** `DesiredRunning && ActualRunning && Ready` 副本数（滚动期间含健康旧版与新版，对齐 Kubernetes `AvailableReplicas` 语义）；
    - `UnavailableReplicas`：`max(0, max(dep.Replicas, Replicas) - ReadyReplicas)`，避免 `Recreate` 空窗或初始缺额时误报为 `0`。
- **共享纯函数**：`ValidateTaint`、`ApplyNodeTaints`、`NormalizeDeploymentRevisionLimit`、`NormalizeDeploymentTemplate`、`ValidateDeploymentUpdate`、`ValidateDeploymentCreate`、`IsActivePlacementState`、`MatchLabelSelector`、`MatchNodeAffinityRequired`、`ScoreNodeAffinityPreferred`、`NodeTopologyValue`、`MatchContainerAffinityTerm`、`MatchNodeTaintsForSchedule`、`EvaluateNoExecuteTaints`、`CloneTaints`、`CloneTolerations`、`CloneAffinitySpec`、`CloneDeploymentRecord`。

### 11.2 调度器过滤、分层打分与双保险互斥 (`internal/scheduler`, `internal/controlplane`, `internal/store`)
- **硬过滤链路 (`FilterNodes`)**：在既有 `PinnedNodeID`、`Connectivity == NodeReady && !Draining`、`ResourceFits`、静态端口冲突、`matchesNodeSelector` 基础上追加：
  1. `MatchNodeTaintsForSchedule`：拦截未容忍的 `NoSchedule` / `NoExecute` 污点；若某 `NoExecute` 污点的最宽松匹配容忍项为 `*TolerationSeconds == 0`，同样在调度阶段直接拒绝，防止容器落地即被秒驱逐引发调度活锁；`*TolerationSeconds > 0` 或 `nil` 允许调度。
     - **生产排空配对约定**：由于 `*TolerationSeconds > 0` 允许调度，若仅打 `NoExecute` 污点，容器在宽限到期被驱逐后可能因软亲和偏好或 `NodeID` 字典序靠前再次被调度回原污点节点；排空节点或禁止重新落点时应同时配置同键值的 `NoSchedule` 与 `NoExecute`（`NoSchedule` 不驱逐已在运行实例但阻止重调度；`NoExecute` 持久化 `TaintEvictAfter` 并驱动宽限到期驱逐）。
  2. `MatchNodeAffinityRequired`：`NodeSelectorTerm` 之间为 OR，Term 内 `MatchExpressions` 为 AND。
  3. `MatchContainerAffinityTerm`：`NodeTopologyValue` 对 `topoKey` 为 `"node"` 或 `"hostname"` 且缺失同名标签时回退为 `node.ID`，其余自定义键缺失时严格返回 `false`；`activePeers` 经 `filterActivePeers` / `sanitizeActivePeers` 仅保留排除自身且满足 `IsActivePlacementState`（`Scheduled`、`Starting`、`Running`、`Stopping`）的占位容器。
- **分层排序与评分 (`rankCandidates`, `ScoreCandidate`, `ScoreNode`)**：
  - `rankCandidates` 排序主键依次为：`(untoleratedPrefer 升序, totalScore 降序, preferHome, node.ID 升序)`，确保无未容忍 `PreferNoSchedule` 的节点永远严格胜过带软污点的节点。
  - `ScoreCandidate` 返回 `(untoleratedPrefer, resScore + prefScore)`：无任何软偏好时 `prefScore = 0`（精确保持 `[0, 100]`）；声明任意 `NodeAffinity` / `ContainerAffinity` / `ContainerAntiAffinity` `Preferred` 规则时，按全部声明权重总和归一化为 `[0, 100]`（总分 `[0, 200]`）。兼容旧接口 `ScoreNode(c, n)` 仅纳入 `NodeAffinity.Preferred` 与 `-1000 * float64(untoleratedPrefer)`。
- **并发双保险**：`controlplane.Server.schedMu`（锁序严格为 `reconcileMu -> schedMu`，严禁持锁执行远程 gRPC 推送）经 `scheduleOneSerialized` 串行化调度选点与绑定；`StateEngine.prepareAssignContainer` 同步原子验证 `PinnedNodeID`、`NodeReady && !Draining`、`MatchNodeTaintsForSchedule`、`MatchNodeAffinityRequired` 与 `MatchContainerAffinityTerm`（违例返回 `ErrNodeNotSchedulable`）。

### 11.3 统一存储扩展与引用完整性 (`internal/store`)
- `Backend` 接口新增 `CreateDeployment`、`UpdateDeployment`、`FinalizeDeleteDeployment`、`GetDeployment(idOrName)`、`ListDeployments`；`ContainerFilter` 新增可选字段 `DeploymentID`。`*Store` 与 `*RaftStore` 统一复用 `StateEngine`。
- WAL/Snapshot 扩展：`walOpCreateDeployment`、`walOpUpdateDeployment`、`walOpDeleteDeployment`，`walRecord.Deployment` / `DeleteDeploymentID`，`StateSnapshot.Deployments`（`json:"deployments,omitempty"`），保持旧 WAL/快照向前兼容。
- 命名空间与唯一性：`deploymentIdempotencyPrefix = "dep:"` 隔离 Deployment 与单容器幂等键（控制面 `Server.CreateContainer` 显式拒绝 `"dep:"` 前缀，`store` 层负责 `"dep:"` 命名空间隔离；`FinalizeDeleteDeployment` 仅墓碑化归属该 Deployment 的 `"dep:"` 键）；活跃名称唯一索引冲突返回 `ErrDuplicateName`。
- 引用完整性与状态机不变量：`prepareCreateContainer` 在 `DeploymentID != ""` 且 `dep.Deleting` 时返回 `ErrDeploymentDeleting`；`prepareFinalizeDeleteDeployment` 校验不存在残留引用容器；`prepareAssignContainer` 与 `prepareUpdateContainer`（进入 `ActualPending` 时）一律清零 `TaintEvictAfter = nil`；所有克隆函数完整深拷贝 `Taints`、`Tolerations`、`Affinity`、`TaintEvictAfter` 与 `DeploymentRecord`。

### 11.4 控制面确定性 5 步对账 (`internal/controlplane/reconciler.go`, `deployments.go`)
在 `reconcileOnceWithContext`（持有 `reconcileMu`）内按固定顺序执行：
1. **节点租约超时探测与失联释放**（尊重切主宽限窗口）；
2. **`reconcileNoExecuteTaintsLocked`**：调用 `EvaluateNoExecuteTaints` 评估活跃已绑定容器——不被容忍或最严 `*TolerationSeconds == 0` 立即释放回 `ActualPending`（保留 `PinnedNodeID` 与 `PlacementEpoch`）并记 `TaintEvicted`；`*TolerationSeconds > 0` 仅在首次匹配或被更短宽限收紧时 CAS 写入 `TaintEvictAfter` 并记 `TaintEvictScheduled`，到期后驱逐并清零；污点撤销或无限容忍时仅在非空时 CAS 清零一次，避免空转写放大；
3. **`finalizeDeleteIfUnreachable`**：兜底终结失联/未绑定节点上的 `DesiredDeleted` 容器；
4. **`reconcileDeploymentsLocked`**：按 Deployment ID 升序遍历：
   - **Status 同步**：仅当 `computeDeploymentStatus` 结果变化时 CAS 回写 `dep.Status`；
   - **`Deleting` 级联删除**：内部标记停删全部子容器（失联/未绑定直接终结），归属容器数量归零后调用 `FinalizeDeleteDeployment` 并记 `DeploymentDeleted`；
   - **`Paused` 暂停**：冻结扩缩容与滚动替换，仅维持 `Status` 更新；
   - **`Recreate`**：必须等 `oldActive` 与 `oldTerminating`（含仍在 `DesiredDeleted/ActualStopping` 的在途旧副本）全部摘除后才串行创建新版；
   - **`RollingUpdate`**：`maxTotal = desired + maxSurge`，`minAvailable = max(0, desired - maxUnavailable)`。阶段 1 将全部在途 `DesiredDeleted` 副本计入 `totalExisting` 防超配，经 `createAndScheduleReplicaLocked` 严格串行“入库 `Pending` -> `schedMu` 同步调度 -> 锁外 `dispatchAsync`”确保同批副本反亲和立即可见；阶段 2 重读最新快照，旧版按“失败/已停 -> 其他未就绪 -> 就绪”顺序淘汰，触及 `minAvailable` 下限即停；新版 `Failed`/`Stopped` 保留现状占槽位（便于排障且卡住健康旧版淘汰）；无旧版且 `newCount > desired` 时缩容（优先失败/未就绪，其次最新创建）；
5. **`schedulePendingBestEffort`**：持续调度剩余 `DesiredRunning && ActualPending` 副本与单容器。
- **关键事件 Reason**：`NodeTaintsUpdated`、`TaintEvictScheduled`、`TaintEvicted`、`DeploymentCreated`、`DeploymentUpdated`、`DeploymentScaled`、`DeploymentRolledBack`、`DeploymentPaused`、`DeploymentResumed`、`DeploymentDeleting`、`DeploymentDeleted`。

### 11.5 `ControlPlaneService` RPC 扩展与 `LeaderPool` 重试矩阵 (`api/v1`)
所有新增 RPC 均注册在 `/provisioner.v1.ControlPlaneService/` 前缀下，自动受现有 mTLS 角色拦截器保护（仅允许 `OU=cli` 或 `OU=master`）。提交成功后 `triggerReconcileAsync()` 仅作非阻塞尽力唤醒，不会因 Raft 切主误返回 `FailedPrecondition` + LeaderHint 触发重复提交。

| RPC | 请求 / 响应 | `LeaderPool` `retryOnUnavailable` | 语义说明 |
| --- | --- | --- | --- |
| `SetNodeTaints` | `SetNodeTaintsReq -> NodeResp` | `true` | 原子“先 `Remove` 后 `Upsert`”，支持可选 `ExpectedVersion` CAS |
| `CreateDeployment` | `CreateDeploymentReq -> DeploymentResp` | 条件：`strings.TrimSpace(IdempotencyKey) != ""` | 初始 `Revision=1`；`Replayed` 不带 `omitempty` |
| `GetDeployment` | `GetDeploymentReq -> DeploymentResp` | `true` | 优先按 `ID` 匹配，未命中回退按活跃 `Name` 查询 |
| `ListDeployments` | `ListDeploymentsReq -> ListDeploymentsResp` | `true` | 按 ID 升序返回全部 Deployment |
| `UpdateDeployment` | `UpdateDeploymentReq -> DeploymentResp` | 条件：`ExpectedVersion > 0` | `Strategy == nil` 保留原策略；仅模板哈希变化递增 `CurrentRevision` |
| `ScaleDeployment` | `ScaleDeploymentReq -> DeploymentResp` | `true` | 仅改绝对目标 `Replicas`，不变更 `SpecHash` 或 `CurrentRevision` |
| `RollbackDeployment` | `RollbackDeploymentReq -> DeploymentResp` | 条件：`ExpectedVersion > 0` | `Revision == 0` 回退至上一历史修订；递增生成新代次 |
| `PauseDeployment` | `PauseDeploymentReq -> DeploymentResp` | `true` | 幂等冻结对账扩缩/滚动替换 |
| `ResumeDeployment` | `ResumeDeploymentReq -> DeploymentResp` | `true` | 幂等恢复对账收敛 |
| `DeleteDeployment` | `DeleteDeploymentReq -> DeploymentResp` | `true` | 幂等置位 `Deleting=true` 触发级联删除 |

### 11.6 `railctl` CLI 与只读 WebUI / Prometheus 观测 (`cmd/railctl/deploy.go`, `internal/webui`)
- **`railctl taint [-output json|table] <node-id> <expr>...`**：
  - 语法：`<key>=<val>:<Effect>`、`<key>:<Effect>`（空 value）、`<key>-`（清空该 `key` 全部 effect）、`<key>:<Effect>-`（精确移除 `(key, effect)`）；支持将 `-output` 置于 `<node-id>` 前或表达式后。同条命令内拒绝重复 `upsert` 或对同键/同污点的矛盾增删组合。
- **`railctl deploy <subcommand>`**：
  - 子命令：`create`、`get`、`list`、`update`、`scale`、`pause`、`resume`、`history`、`rollback`、`delete`。
  - `create` 未传 `-idempotency-key` 时自动生成 UUIDv4；默认重启策略留空交服务端补全 `Always`；复用容器模板公共旗标（`-image`、`-cmd`、`-cpu`、`-mem`、`-disk`、`-port`、`-volume`、`-seccomp`、`-read-only-rootfs`、`-user`、`-cap-drop`、`-cap-add`、`-no-new-privs`、`-restart`、`-max-restarts`、`-selector`、探针旗标）并新增 `-name`、`-replicas`、`-strategy`、`-max-surge`、`-max-unavailable`、`-revision-history-limit`、`-idempotency-key`、`-label`、`-node-affinity`、`-affinity`、`-anti-affinity`、`-toleration`、`-output`。
  - `update` 先 `GetDeployment` 读取最新 `Version`，仅把 `fs.Visit` 命中的旗标局部合入旧模板并携带 `ExpectedVersion=dep.Version` 执行 CAS（显式拒绝 `-replicas` 并提示改用 `scale`；另增 `-change-reason`、`-clear-affinity`、`-clear-tolerations`）；`rollback` 同样先查询 `Version` 再携带 `ExpectedVersion` CAS 回滚（支持 `-revision N`）。
  - **调度表达式语法**：
    - `-node-affinity`：`[required|preferred:<weight>:]<key> <In|NotIn|Exists|DoesNotExist>[ <v1,v2>]`（多条 `required` 合并为单个 `NodeSelectorTerm` 的 AND 条件）；
    - `-affinity` / `-anti-affinity`：`[required|preferred:<weight>:]<topoKey>:<k1=v1,k2=v2>`；
    - `-toleration`：`*[:Effect][:tolSec]`（通配 `Key=""` + `Exists`）、`key=val[:Effect][:tolSec]`（`Equal`）、`key[:Effect][:tolSec]`（`Exists`）。
- **只读 WebUI 与 Prometheus 指标 (`internal/webui`)**：
  - 定义可选接口 `DeploymentInspector { ListDeployments() []domain.DeploymentRecord }`，由 `ControlPlaneAdapter` 委托 `controlplane.Server.SnapshotDeployments()`（直接读取本地状态机视图，不阻塞 Follower 面板）。
  - `/api/v1/overview` 新增 `deployments` 列表与 `summary.deployments_total`，`nodes` 自动携带 `taints`。
  - `/metrics` 新增 4 项 `gauge`（无 Deployment 时仍输出 `rail_deployments_total 0` 及指标头）：`rail_deployments_total`、`rail_deployment_replicas_desired`、`rail_deployment_replicas_ready`、`rail_deployment_replicas_updated`。
  - `static/index.html` 新增 `Deployments` KPI 卡片（含 `Paused`/`Deleting` 计数）、节点表 `污点` 徽章列（`NoExecute` 红、`NoSchedule` 黄、其他默认）及只读 `Deployments` 表格（`Name`、`Strategy`、`Revision`、`Ready / Updated / Desired`、`状态`：`Deleting`/`Paused`/`Active`/`Progressing`），不提供任何写表单或冗余操作按钮。

---

## 12. Phase 8：多租户命名空间、Quota 与细粒度 AuthN/RBAC

### 12.1 领域模型与授权原语 (`internal/domain/rbac.go`)
- **核心资源模型**：
  - `NamespaceRecord`（`Name`、`Labels`、`HardQuota *ResourceQuotaSpec`、`Deleting`、`Version`）：系统默认内置保留命名空间 `default`（空 `Namespace` 历史记录经 `NormalizeNamespace` 统一归入 `default`）。
  - `ResourceQuotaSpec`（`CPUMillis`、`MemoryMB`、`DiskMB`、`MaxContainers`、`MaxDeployments`）：各字段 `0` 表示该维度不限；`CreateContainer` 与 `CreateDeployment`（`MaxDeployments` 同步校验）在超限时返回 gRPC `codes.ResourceExhausted`（Deployment 首批或 `ScaleDeployment` 扩容副本由后台对账器异步调用 `CreateContainer` 落库，命中 `ErrQuotaExceeded` 时阻止超配容器生成并记录控制面告警日志，待配额释放后自动收敛）。
  - `PolicyRule`（`Resources`、`Verbs`、`ResourceNames`、`APIGroups`）：控制面细粒度策略原子规则，支持资源/动作通配 `*` 与可选对象名白名单；`PolicyRule.APIGroups` 仅做兼容归一化保留，不参与当前 `domain.Authorize` 裁决。
  - `RoleRecord` 与 `RoleBindingRecord`：统一承载命名空间作用域（`IsClusterRole=false` / 绑定指定 `Namespace`）与集群作用域（`IsClusterRole=true` / `ClusterRoleBinding`）；`RoleBindingRecord.Subjects` 支持 `User`（匹配证书 `CN`）、`Group`（匹配证书 `O`）与 `OU`（匹配证书 `OU`）。
  - `Principal`（`Name`、`OUs`、`Groups`）：从已验签客户端证书提取的调用主体身份快照。

### 12.2 `StateEngine` 分桶索引、幂等隔离与删除守卫 (`internal/store`)
- **分桶幂等键隔离与命名空间幂等防复活**：Phase 8 初始引入 `"ns:"` 与 `"dep:"`；收口至 Phase 11 后，控制面统一由 `reservedIdempotencyPrefixErrMsg` 拦截全部 **9** 类保留前缀（`"dep:"`、`"ns:"`、`"svc:"`、`"hpa:"`、`"ds:"`、`"job:"`、`"cj:"`、`"cjslot:"`、`"sts:"`），拒绝调用方携带这些前缀的自定义幂等键并返回 `InvalidArgument`。存储层内部将非 `default` 命名空间容器幂等键隔离为 `"ns:<ns>:<key>"`、Deployment 幂等键隔离为 `"ns:<ns>:dep:<key>"`，`default` 命名空间保持无 `"ns:"` 前缀以兼容存量数据；`CreateNamespace` 通过 `"ns::" + key` 持久化幂等键（因 DNS-1123 禁止空命名空间名故与 `"ns:<ns>:<key>"` 零碰撞）并在 `FinalizeDeleteNamespace` 删除命名空间时墓碑化对应键，防止删后同键重试复活。
- **跨租户同名隔离查询**：`GetDeploymentInNamespace(namespace, idOrName)`、`ListDeploymentsFiltered(DeploymentFilter)` 与 `ContainerFilter.Namespace` 保障不同命名空间内同名 Deployment/容器完全隔离共存，避免按名称查询误撞 `default` 或他租户对象。
- **命名空间删除守卫、局部 RBAC 级联清理与原子 CAS**：`OpFinalizeDeleteNamespace` / `FinalizeDeleteNamespace(name, expectedVersion)` 严禁删除 `default`（返回 `ErrCannotDeleteDefaultNamespace`）；若目标命名空间仍存在未终结删除的容器或 Deployment，拒绝删除并返回 `ErrNamespaceNotEmpty`（控制面映射为 `codes.FailedPrecondition`）；清空后物理移除该命名空间并级联清理其局部 `Role`/`RoleBinding`，同时保留集群级 `ClusterRole`/`ClusterRoleBinding`。`ApplyRole`/`ApplyRoleBinding` 在 `StateEngine` 层执行原子的 `ExpectedVersion` CAS 校验（消除并发删除后静默按 `Version=1` 复活及 Raft 切主竞态）。

### 12.3 mTLS Principal 提取、Fail-Closed RBAC 与审计节流 (`internal/tlsx`, `internal/controlplane`)
- **`tlsx.ExtractPrincipal(ctx)`**：严格复用 `PeerCert(ctx)`，仅读取经 CA 链校验的 `VerifiedChains[0][0]`（绝不回退未验签 `PeerCertificates`），提取并裁剪去重 `CN` -> `Principal.Name`、`O` -> `Principal.Groups`、`OU` -> `Principal.OUs`；三者皆空返回 `false`。
- **`ControlPlaneService` 全量默认拒绝鉴权（当前共 74 个 RPC）**：`ControlPlaneService` 当前共 **74** 个 RPC（**71** 个 Unary + **3** 个流式：`StreamContainerLogs`、`StreamEvents`、`ExecContainer`，在 Phase 8 基准 38 个 RPC 之上累加 Phase 9 的 6 个 Service/Endpoints RPC、Phase 10 的 2 个集群成员变更 RPC 及 Phase 11 的 28 个工作负载 RPC）。启用 `-rbac-enabled` 后，`authorizeRequest` 按 fail-closed 语义校验：
  - 缺失已验证 Principal 返回 `codes.Unauthenticated`；
  - `OU=master` 内部证书与 `-rbac-admins` 指定的 `BootstrapClusterAdmins`（CN 白名单）直接放行；
  - 其余主体经 `domain.Authorize` 校验命名空间/集群级 `Role`/`RoleBinding`，未授权返回 `codes.PermissionDenied`，并保证 `ExecContainer`/`StreamContainerLogs` 拒绝请求绝不穿透到目标 Agent。
  - **零存在性预言机**：显式传入调用方已获授权的 `Namespace` 查询/删除越界容器、Deployment、`Role`/`RoleBinding` ID 时统一返回 `codes.NotFound`（与不存在的 ID 消息一致，防可预测 RBAC ID `role:*`/`rb:*`/`crole:*`/`crb:*` 枚举）；未传或显式传未授权命名空间/集群作用域统一返回 `codes.PermissionDenied`。
  - 未显式指定 Namespace 的 `List*` / `StreamEvents` 按主体授权集合过滤返回，杜绝跨租户数据与事件泄露。
- **集群级 `RBACDenied` 审计节流**：越权拒绝时仅在当前节点为 Leader 且未停机时经时间窗口节流（`(principal, verb, resource, namespace)` 10s 窗口、最多 1024 个键）尽力写入 `EventWarning` 级 `RBACDenied` 事件；`Namespace` 固定留空（集群级审计作用域），避免受害租户在自身事件流看到他人探测身份。

### 12.4 `rail-master` 启动参数、`railctl` 与只读 WebUI / Prometheus (`cmd/rail-master`, `cmd/railctl`, `internal/webui`)
- **`rail-master` RBAC 启动旗标**：
  - `-rbac-enabled`（`bool`，默认 `false`）：开启多租户 RBAC 鉴权；未同时配置 gRPC mTLS（`-tls-ca`/`-tls-cert`/`-tls-key`）时启动阶段 fail-closed 报错 `"-rbac-enabled requires gRPC mTLS (-tls-ca, -tls-cert, -tls-key)"`。
  - `-rbac-admins`（`string`，默认 `""`）：逗号分隔的初始集群管理员证书 `CN` 白名单；拒绝空片段（如 `"alice,,bob"` 或尾随逗号）并对重复 CN 保序去重。
- **`railctl` 多租户子命令与命名空间旗标**：
  - 工作负载与可观测性子命令支持 `-n` / `-namespace` 作用域参数；
  - `railctl ns`：`create`、`get`、`list`、`update-quota`（支持 `-cpu-millis`、`-mem-mb`、`-disk-mb`、`-max-containers`、`-max-deployments`、`-clear-quota`）、`delete`；
  - `railctl role`：`apply`、`get`、`list`（`-include-cluster`）、`delete`（支持 `-cluster` 管理 `ClusterRole`）；
  - `railctl rolebinding`：`apply`、`get`、`list`（`-include-cluster`）、`delete`（支持 `-cluster` 与 `-role-cluster`）。
- **只读 WebUI 与租户指标**：
  - 可选接口 `NamespaceInspector { ListNamespaces() []domain.NamespaceRecord }` 由 `ControlPlaneAdapter` 委托 `SnapshotNamespaces()`，Follower 节点同样可直接展示已复制的命名空间与配额视图。
  - `/api/v1/overview?namespace=<ns>` 对 `deployments`、`containers`、`stats` 与 `events` 执行命名空间筛选（`nodes` 与 `namespaces` 维持集群全量视图以支撑前端筛选下拉框）；`/api/v1/events` 支持精确 `namespace=` 过滤。
  - `/metrics` 新增 6 项 `gauge`：`rail_namespaces_total`、`rail_namespace_containers_total`、`rail_namespace_deployments_total`、`rail_namespace_quota_cpu_millis`、`rail_namespace_quota_memory_mb`、`rail_namespace_quota_max_containers`。

---

## 13. Phase 9：跨节点服务发现、内部 DNS 与 L4 VIP/代理流量面

### 13.1 领域模型与校验原语 (`internal/domain/service.go`, `rbac.go`)
- **常量契约**：`DefaultServiceCIDR = "10.96.0.0/16"`、`ClusterIPNone = "None"`（Headless Service）、`SessionAffinityNone = "None"`、`SessionAffinityClientIP = "ClientIP"`、`ClusterDomain = "cluster.local"`。
- **核心记录**：
  - `ServicePort`（`Name`、`Protocol`、`Port`、`TargetPort`）：`TargetPort == 0` 在归一化时回填为 `Port`；协议仅允许 `tcp`/`udp`（缺省 `tcp`）；非空 `Name` 遵循 DNS-1123 且同 Service 内唯一以支撑 SRV 解析。
  - `ServiceRecord`（`ID`、`Namespace`、`Name`、`ClusterIP`、`Ports`、`Selector`、`SessionAffinity`、`Deleting`、`Version`）：`Selector` 为空时不自动匹配集群内全部容器（`MatchServiceSelector` 强制返回 `false`）。
  - `EndpointAddress`（`ContainerID`、`NodeID`、`PodIP`、`HostIP`、`HostPort`、`TargetPort`）与 `EndpointsRecord`（`ServiceID`、`Namespace`、`Name`、`ReadyAddresses`、`NotReadyAddresses`、`Version`）。
- **网段与端口校验**：`ValidateServiceCIDR` 仅接受前缀长度在 `[8, 29]` 内的 IPv4 CIDR（排除 `.0`、`.1` 及广播地址后保留可用主机位）；`ResolveContainerHostPort` 按容器已分配端口映射解析 `(TargetPort, Protocol) -> HostPort`。
- **RBAC 资源常量**：新增 `ResourceServices = "services"` 与 `ResourceEndpoints = "endpoints"`。

### 13.2 存储层持久化与确定性 ClusterIP IPAM (`internal/store`)
- **可配网段与启动期 Fail-Closed**：`StoreConfig.ServiceCIDR` 与 `RaftStoreConfig.ServiceCIDR` 透传至 `NewStateEngineWithConfig`，在创建 WAL/Raft 目录前即完成 CIDR 校验（空串回落 `DefaultServiceCIDR`）。
- **确定性 ClusterIP IPAM**：在 `[2, totalHosts-2]` 主机偏移范围内按序分配（跳过 `.0` 网络地址、`.1` 网关/保留地址及广播地址）；Headless（`ClusterIP == "None"`）不占 IP；`Deleting` 期间继续锁定原 IP，直至 `FinalizeDeleteService` 释放 IP、级联删除 `EndpointsRecord` 并按序墓碑化幂等键。
- **命名空间分桶幂等隔离与守卫**：Phase 9 新增 `"svc:"`，收口至 Phase 11 后控制面统一由 `reservedIdempotencyPrefixErrMsg` 拦截全部 **9** 类保留前缀（`"dep:"`、`"ns:"`、`"svc:"`、`"hpa:"`、`"ds:"`、`"job:"`、`"cj:"`、`"cjslot:"`、`"sts:"`）；非 `default` 命名空间隔离为 `"ns:<ns>:svc:<key>"`；`UpdateService` 严格锁定 `ID`/`Namespace`/`Name`/`ClusterIP` 不可变并校验 CAS 版本；`prepareFinalizeDeleteNamespace` 拦截仍含活跃 Service 的命名空间删除；`prepareUpdateContainer` 在进入 `Pending`/`Stopped`/`Failed` 时清空旧 `IPAddress`；`StateSnapshot` 兼容 Phase 1~8 遗留快照并按字典序确定性重建索引。

### 13.3 线协议、`UpdateServiceReq.Selector` 契约与 `LeaderPool` 重试 (`api/v1`)
- **6 个新增 `ControlPlaneService` RPC**（全部受 `/provisioner.v1.ControlPlaneService/` mTLS + RBAC 保护）：`CreateService`、`GetService`、`ListServices`、`UpdateService`、`DeleteService`、`GetEndpoints`。
- **`UpdateServiceReq.Selector` 显式区分 `null` 与 `{}`**：结构体标签设为 ``json:"selector"``（不带 `omitempty`），使未修改选择器时 `nil` 序列化为 JSON `null`（服务端保留原选择器），而显式传入空 `map[string]string{}` 序列化为 JSON `{}`（服务端清空选择器并排空 Endpoints）。
- **心跳增量同步与命名空间透传**：`HeartbeatReq.KnownServicesRevision` 上报节点本地已同步版本；仅当服务端版本变更时 `HeartbeatResp` 携带 `ServicesRevision` 与全量 `ClusterServices`（`[]ServiceEndpointsSnapshot`）；`ContainerAssignment.Namespace` 向节点透传容器所属命名空间以生成 `/etc/resolv.conf` 搜索域。
- **`LeaderPool` 重试矩阵**：`CreateService` 仅在 `IdempotencyKey` 非空白时对 `Unavailable` 自动重试；`UpdateService` 仅在 `ExpectedVersion > 0`（CAS）时允许 `Unavailable` 重试；`GetService`、`ListServices`、`DeleteService`、`GetEndpoints` 均允许安全切主重试。

### 13.4 控制面服务对账与确定性目录版本号 (`internal/controlplane/services.go`, `server.go`)
- **`controlplane.Config.ServiceCIDR`**：`controlplane.New` 将 `ServiceCIDR` 透传给 `store.OpenRaft` / `store.Open`。
- **就绪摘流规则**：仅当匹配容器同时满足 `DesiredRunning && ActualRunning && Ready` 且具备可达端点（`PodIP != ""` 或 `HostIP != "" && HostPort > 0`）时才进入 `ReadyAddresses`；容器一旦被标记 `DesiredDeleted`、退出 `Running` 或 `Ready == false`，立即移入 `NotReadyAddresses` 摘流。
- **删除收敛**：`svc.Deleting == true` 时先清空既有 `EndpointsRecord`，再执行 `FinalizeDeleteService` 回收 ClusterIP 并记录 `ServiceDeleted`（配套事件 `ServiceCreated`、`ServiceUpdated`、`ServiceDeleting`、`ServiceDeleted`）。
- **无状态确定性 `ServicesRevision`**：`buildClusterServicesSnapshot` 基于全部已复制 Service/Endpoints 的 `(ID, Version, Deleting, ClusterIP, ep.Version, len(ReadyAddresses))` 计算 FNV-64a 摘要（保留 `0` 作为 Agent 初始哨兵，空集群收敛为 `1`），避免 Raft 切主后内存计数器归零与节点旧版本碰撞导致漏推。
- **RBAC Zero Oracle**：跨命名空间访问返回 `PermissionDenied`；在调用方已授权命名空间内探测他租户 Service/Endpoints ID 统一返回 `NotFound`。

### 13.5 节点数据面：Cluster DNS、`ServiceProxy` 与 `/etc/resolv.conf` (`internal/agent`, `internal/runtime/linux`)
- **`DNSServer` (`internal/agent/dns.go`)**：
  - 基于 `golang.org/x/net/dns/dnsmessage` 同时监听 UDP 与 TCP，使用 `atomic.Pointer[dnsTable]` 实现解析表无锁原子替换。
  - 支持 `<svc>.<ns>.svc.<clusterDomain>` 的 `A` 记录（ClusterIP 返回单 IP；Headless 返回排序后按原子游标轮询旋转的多 PodIP）与 `_<portName>._<proto>.<svc>.<ns>.svc.<clusterDomain>` 的 `SRV` 记录；支持按 RFC 6891 §6.2.3 将 EDNS OPT UDP 响应上限夹紧在 `[512, 4096]`。
  - 集群根域内未知服务权威返回 `NXDOMAIN`（绝不泄漏至上游 DNS）；非集群域名转发至 `UpstreamServers`，并通过 `context.AfterFunc` 在 `Stop()` 时即时打断在途上游连接。
- **`ServiceProxy` (`internal/agent/service_proxy.go`)**：
  - 为非 Headless 且未标记 `Deleting` 的 Service 端口维护常驻 TCP/UDP 监听器，快照变更时就地原子替换 `atomic.Pointer[endpointSet]`（不重建监听器，滚动升级零断流）。
  - 可选 `VIPIfaceManager` 通过 `vipMu` 对 `ClusterIP` 做引用计数幂等 `EnsureVIP`/`RemoveVIP`；`internal/runtime/linux/vip_linux.go` 提供 `NetlinkVIPManager`，在 `-driver=linux` 且未覆盖 `-service-proxy-listen-host` 时自动于 `lo` 挂载 `<ClusterIP>/32`（忽略 `EEXIST`/`EADDRNOTAVAIL`/`ENOENT`）。
  - 后端拨号优先级：`NodeID == selfNodeID` 且非 `127.0.0.1` 的 `PodIP:TargetPort` -> `HostIP:HostPort` -> 本节点 loopback `PodIP:TargetPort`。
  - `None` 按原子轮询、`ClientIP` 按源 IP FNV-1a 选择候选序列；TCP `handleTCPConn` 在拨号遇拒时顺序故障转移至其余候选后端。
- **Agent 心跳与优雅退出 (`internal/agent/agent.go`)**：`applyServicesSnapshot` 在 `reconcileMu` 与 `a.mu` 锁外独立同步 DNS/ServiceProxy 并更新 `knownServicesRev`；退出顺序为先停容器，再停 `ServiceProxy` 与 `DNSServer`。
- **`LinuxDriver` `/etc/resolv.conf` 注入 (`internal/runtime/linux/driver_linux.go`, `rootfs_linux.go`)**：
  - 首选 `DNSServerIP`（为空时回退网桥网关 IP），追加剥离端口并去重后的 `DNSUpstream`，并写入 `search <ns>.svc.<clusterDomain> svc.<clusterDomain> <clusterDomain>`。
  - 在 `pivot_root` / `readOnlyRootfs` 冻结前安全写入，显式拒绝目录、FIFO、多硬链接及符号链接目录越界。

### 13.6 生产启动旗标、`railctl svc` 与只读 WebUI / Prometheus 指标
- **`rail-master` (`cmd/rail-master`)**：新增 `-service-cidr`（默认 `10.96.0.0/16`，启动期 `domain.ValidateServiceCIDR` fail-closed 校验）。
- **`rail-agent` (`cmd/rail-agent`)**：新增 `-dns-enabled`（默认 `false`）、`-dns-listen`（启用且留空时默认 `10.88.0.1:53`）、`-dns-upstreams`（逗号分隔）、`-dns-cluster-domain`（默认 `cluster.local`）、`-service-proxy-enabled`（默认 `false`）、`-service-proxy-listen-host`（可选 IP 校验）。`parseAgentFlags` 对显式非空的 DNS/代理地址及自定义根域执行启动期 fail-closed 校验；`-driver=linux` 且启用 `-service-proxy-enabled`、未设置 `-service-proxy-listen-host` 时自动挂载 `linux.NewNetlinkVIPManager("lo")` 管理 `<ClusterIP>/32` VIP（非 `linux` 驱动或无特权环境需显式配置 `-service-proxy-listen-host` 或手工预置宿主机 VIP，否则启动日志输出告警）；`buildLinuxConfig` 提取 `-dns-listen` 的单播 host 映射至 `linux.Config.DNSServerIP`（`0.0.0.0`/`::`/空 host 回退为空以使用网桥网关），仅在 `-dns-enabled=true` 时透传 `DNSUpstream`，并透传 `DNSClusterDomain`。
- **`railctl svc`（别名 `service`，`cmd/railctl/service.go`）**：支持 `create`、`get`、`list`、`update`、`delete`、`endpoints`；全部非法参数拨号前 fail-closed 拦截；`create` 默认生成 UUIDv4 幂等键并拦截 `dep:`/`ns:`/`svc:` 保留前缀；`update -selector ""` 可经 gRPC JSON `{}` 清空选择器。
- **只读 WebUI 与 `/metrics` (`internal/webui`)**：新增可选接口 `ServiceInspector`（由 `ControlPlaneAdapter` 委托 `SnapshotServices`/`SnapshotEndpoints`）；`/api/v1/overview` 新增 `services`、`endpoints`、`summary.services_total` 与 `summary.endpoints_ready_total` 并支持 `?namespace=` 过滤；KPI 网格采用 `4×2` 布局（Phase 11 见 §15.4 扩展为 `3×4`）并新增只读 Services 面板；`/metrics` 新增 `rail_services_total` 与 `rail_service_endpoints_ready{service_id,namespace,name}`（无 Endpoints 的服务亦输出 `0`）。

### 13.7 多节点 HA 端到端集成验证 (`internal/controlplane/phase9_service_ha_test.go`)
1. `TestPhase9ClusterDNSAndHeadlessE2E`：3 节点 mTLS Raft + 2 真实 `agent.Agent` 验证自定义 `ServiceCIDR`、心跳快照同步、ClusterIP `A`/`SRV`、Headless 多 `A` 轮询、未知集群域 `NXDOMAIN` 零泄漏上游与非集群域转发。
2. `TestPhase9HAServiceZeroLossRollingUpdateAndFailover`：在 `RollingUpdate(MaxSurge=1, MaxUnavailable=0)` 发布 `v1 -> v2` 并中途强杀 Raft Leader 期间，持续高频请求不变的 `ServiceProxy` 监听端点，断言零失败、监听地址恒定且流量平滑切换至 `v2`。
3. `TestPhase9MultiTenantServiceRBACAndProxyIsolation`：启用 RBAC 的 3 节点 mTLS Raft 集群验证 `team-a`/`team-b` 同名 Service 独立 ClusterIP、跨租户 `PermissionDenied`/`NotFound`（Zero Oracle）、DNS/ServiceProxy 隔离及切主后策略保持。

---

## 14. Phase 10：动态 Raft 成员变更、mTLS 零重启热轮换与 OCI GC / 磁盘压力驱逐

### 14.1 单步 Raft 成员变更与快照 v2 (`internal/raft`, `internal/controlplane`, `cmd/rail-master`, `cmd/railctl`)
- **单步 `EntryConfChange` 协议（Raft thesis §4.1）**：新增日志类型 `EntryConfChange = "conf_change"`，载荷为 JSON `ConfChange{Type: "add_node"|"remove_node", NodeID, Address}`，由 Raft 内核自行消费且绝不透传至业务 `StateMachine.Apply`。
  - `Node.ProposeConfChange(ctx, cc)` 仅在当前节点为已激活 Leader、未处于 `removed` 状态且上一笔成员变更已提交（`commitIndex >= lastConfIndex`）时受理新提议；存在未提交变更时返回 `ErrConfChangePending`，禁止并发重叠变更以维持新旧配置多数派交集；超时不清除 `lastConfIndex`。
  - 参数与边界错误经 `mapConfChangeErr` 精确映射为 gRPC 状态码：`ErrInvalidConfChange -> InvalidArgument`、`ErrConfChangePending -> FailedPrecondition`、`ErrPeerAlreadyExists -> AlreadyExists`、`ErrPeerNotFound -> NotFound`、`ErrTimeout -> DeadlineExceeded`、`ErrStopped -> Unavailable`。
  - **非成员投票门控与 `removed` 语义**：活跃配置非空时，`RequestVote`/`PreVote` 在检查 `req.Term > curTerm` 退位之前一律拒绝非成员候选人，防止已摘除节点凭高任期扰动集群 Term；在线 `AppendEntries` 未提交变更与后缀截断回滚绝不提前置位 `n.removed = true`，仅在 `NewNode` 重启重放、`InstallSnapshot` 权威基线重建或提交 `Remove(self)` 时置位；摘除节点或变更地址时通过 `GRPCTransport.EvictPeer(peerID)` 在锁外关闭旧连接。
- **快照 v2 成员持久化（`0x52414632` `"RAF2"`）**：
  - `raft.snap` 写入 `snapMagicV2 = 0x52414632`，载荷布局为 `[MetaLen(4B)][SnapshotMeta JSON][raw smData]`（`MetaLen` 上限 1 MiB，`smData` 上限 256 MiB），由头部 IEEE CRC32 整体覆盖校验；`SnapshotMeta` 记录已提交有序 `Peers`，防止节点重启后退回陈旧静态配置。
  - `LoadSnapshotWithPeers` 同时保留对旧版 v1（`snapMagic = 0x52414653` `"RAFS"`，返回 `Peers=nil`）的只读向后兼容解码。
- **控制面 RPC、RBAC 与 `LeaderPool` 策略**：
  - `ControlPlaneService` 新增 `AddClusterMember(AddClusterMemberReq) -> ClusterStatusResp` 与 `RemoveClusterMember(RemoveClusterMemberReq) -> ClusterStatusResp`（Phase 10 收口时为 **46** 个 RPC，叠加 Phase 11 新增 28 个工作负载 RPC 后当前总计 **74** 个 RPC：**71** 个 Unary + **3** 个流式；其余服务为 `RaftService` 3 个、`AgentControlService` 3 个、`NodeAgentService` 5 个，全量合计 **85** 个 RPC）。
  - 入口依次校验 Leader（向 Follower 返回 `LeaderHint`）与 `ResourceCluster`（`namespace="*"`）权限（`AddClusterMember` 需 `create`，`RemoveClusterMember` 需 `delete`），回包复用 `buildClusterStatusResp()` 而不额外要求 `ResourceNodes` 权限；审计事件记录 `ClusterMemberAdded` / `ClusterMemberRemoved`。
  - `LeaderPool.AddClusterMember` / `RemoveClusterMember` 固定设置 `retryOnUnavailable = false`，避免高危配置变更在 `Unavailable` 下盲目重放（仅在明确的 `FailedPrecondition + x-rail-leader-addr` 零提交重定向时跳转重试）。
- **CLI 扩展**：
  - `rail-master -join`：要求同时提供 `-node-id` 与已有集群 seed `-peers`，允许本地 `-node-id` 暂不在初始 `-peers` 中。
  - `railctl cluster`：`status`（默认子命令）、`add-member -id <node-id> -addr <host:port> [-output table|json]`、`remove-member -id <node-id> | <node-id> [-output table|json]`（二者互斥，拨号前严格校验）。

### 14.2 `CertReloader` 零重启 mTLS 热轮换与连接重置钩子 (`internal/tlsx`, `internal/controlplane`, `internal/agent`, `cmd/rail-master`)
- **单次读取防 TOCTOU 与 Fail-Safe Keep-Last-Good (`internal/tlsx/reloader.go`)**：
  - `CertReloader` 每次 `Reload()` 在 `reloadMu` 串行保护下一次性读取全部 CA/Cert/Key 原文并计算长度前缀 SHA-256 摘要（无变化直接返回 `(false, nil)`）；任何读取、密钥配对或 CA PEM 解析失败均保留上一份 `atomic.Pointer[reloadedBundle]` 有效快照并原样返回错误。
  - 实际切换成功后先释放 `reloadMu` 与 `cbMu`，再按注册顺序调用 `AddOnChange` 回调（`AddOnError` 用于观测后台 `StartWatch` 轮询或 `SIGHUP` 触发的失败）。
  - **动态握手与防会话票据绕过**：gRPC 服务端（`ServerTLSConfig`）与 HTTPS 服务端（`NewHTTPServerTLSConfigWithReloader`）通过 `GetConfigForClient` 在每次握手返回最新克隆配置；启用 `RequireClientCert` 时强制设置 `SessionTicketsDisabled = true`，防止已撤销 CA 或旧 OU 客户端借历史 TLS session ticket 跳过校验恢复连接。客户端通过 `ClientTransportCredentials` 在每次建连/重连时无锁读取最新证书与根 CA。
- **连接池重置与生命周期归属**：
  - `controlplane.Server`：CLI `-tls-reload-interval` 默认 `5s`（`0` 禁用定时器仅保留 `SIGHUP`，禁止负数）；Go 结构体 `Config.TLSReloadInterval` 零值（`0`）同样不开启定时轮询，仅依赖 `SIGHUP` 或外部手动 `Reload()`。`AddOnChange` 触发 `raftBackend.ResetTransportConns()` 关闭并清空 Raft Peer 缓存连接以触发新证书重拨，回连 Agent 走按需 `agentDialOpts`（置空内部 reloader 的 `ServerName`，确保 `TLS.ServerName` 不误覆盖 Agent SAN 校验）。若外部注入 `TLS.Reloader`，`Stop()` 仅注销回调而不关闭调用方实例。
  - `rail-master` WebUI HTTPS/mTLS：由 `startHTTPReloader` 复用同一 `-tls-reload-interval` 与 `SIGHUP` 机制，保持 `AllowedClientOUs` 为空以由 `webui.RequireClientCertOU` 向合法 CA 的 `agent` 证书返回 `403 Forbidden`。
  - `agent.Agent`：CLI `-tls-reload-interval` 默认 `5s`（Go 结构体 `Config.TLSReloadInterval` 零值 `0` 不开启定时轮询，仅保留 `SIGHUP`），驱动 `ServerTLS` 与 `ClientTLS`（配置了 Cert/Key 时）自有 reloader；`ClientTLS` 的 `AddOnChange` 调用 `pool.ResetConns()`；停机严格按 `watchCancel -> Close 自有 Reloader -> 注销全部回调 -> pool.Close` 收尾。

### 14.3 `oci.Store` `PinRef`、两阶段 GC 与 `LinuxDriver` 目录清理 (`internal/oci/store.go`, `internal/runtime/linux/gc_linux.go`)
- **引用级 Pin/Unpin (`oci.Store.PinRef`)**：对规整化 `Reference.String()` 维护 `pinnedRefs` 引用计数并返回 `sync.Once` 幂等 `unpin` 闭包，阻止索引、层与 blob 在拉取前或拉取到启动交接窗口内被并发 GC 回收。
- **两阶段 GC (`oci.Store.CollectGarbage`)**：在 `gcMu.Lock()` 下保护并发安全性（严格锁序 `gcMu -> mu`、`gcMu -> pinsMu`、`gcMu -> layerLocks[d] -> pinsMu`）：
  1. 收集 `keepRefs`、在途 `flights` 与 `pinnedRefs` 构成受保护集合，并按 `maxUnusedBytes`（`<= 0` 全量淘汰，`> 0` 按 mtime 从新到旧保留预算）删除未引用 `refs/*.json`；
  2. 删除后**二次全量扫描**存活的 `refs/*.json` 与 `activePullDigests`，再清理不可达 `images/layers/<key>`（及侧车 `.meta.json`）与 `images/blobs/<algo>/<hex>`，杜绝误删共享层或多层拉取早落盘层。
- **`LinuxDriver` 联动回收 (`gc_linux.go`)**：
  - `PinImage` 对本地目录/归档返回空闭包，对 OCI 镜像委托 `ociStore.PinRef`。
  - `CollectImageGarbage(keepRefs, maxUnusedBytes)` 将外部 `keepRefs` 与 `ActiveImageRefs()` 合并后执行 `ociStore.CollectGarbage`，随后严格按 `d.mu -> d.overlayMu -> oci.Store.gcMu` 锁序重算 `CachedLayerKeys(latestKeep)`，调用 `pruneOverlayLayersLocked` 清理 `<StateDir>/overlay-layers/` 中孤儿物化层与 `.ready` 标记（跳过 `.ovl-tmp-*` / `.ovl-marker-*` 点前缀临时项且绝不触碰 `volumes/`）。
  - `PruneUnusedContainerDirs(keepContainerIDs)` 扫描 `<StateDir>`，跳过保留目录（`images`/`volumes`/`overlay-layers`）、点前缀、符号链接与普通文件，清理前先经 `CleanupRootfs` 卸载残留挂载点，体积按同文件系统设备号不跟随符号链接口径统计（`walkSizeSameDeviceNoFollow`）。

### 14.4 Agent 拉取 Pin 交接、滞回环路与控制面磁盘压力污点 CAS (`internal/agent/gc.go`, `agent.go`, `internal/controlplane/server.go`, `cluster_reconfig.go`)
- **消除 `IsImageReady` TOCTOU 窗口**：`agent.dispatchOrPullLocked` 在调用 `IsImageReady` **之前**（且在 `a.mu` 锁外）向 `ImagePinDriver` 申请 `PinImage`；若命中异步拉取，`entry.pullUnpin`（配对单调 `pullGen` 防旧代次误释放）持续持有至 `launchContainerLocked` 完成 `CreateAndStart`、`cancelPullLocked` 取消或进入 `PermanentFail` 时才在锁外释放，并在收尾清理路径防御性剥离残余 `pullUnpin`。
- **水位采样与 `[Low, High]` 滞回状态机**：
  - `-gc-enabled`（默认 `false`）、`-gc-high-percent`（默认 `85`）、`-gc-low-percent`（默认 `75`，强制 `1 <= low < high <= 99`）、`-gc-interval`（默认 `30s`）、`-gc-max-unused-bytes`（默认 `0`）、`-gc-evict-noexecute`（默认 `false`）。
  - 默认 `defaultStatfs` 采用非特权可用块 `Bavail` 计算使用率（避免 root 保留块掩盖低水位），并以浮点百分比比较阈值（支持测试注入 `StatfsFn`）。
  - 锁外执行 `gcCheckOnce`：水位 `>= High` 时依次尽力执行 `PruneUnusedContainerDirs` 与 `CollectImageGarbage`（目录清理失败不阻断镜像 GC），随后复采水位——仍 `>= High` 或复采失败保守置位压力并唤醒心跳；已回落至 `< Low` 清除压力并唤醒心跳；落入 `[Low, High)` 维持原状态以防阈值抖动。
- **控制面三态 `DiskPressure` 污点 CAS (`Heartbeat` + `applyDiskPressureTaints`)**：
  - `HeartbeatReq.DiskPressure` 为三态 `*bool`：`nil`（旧版 Agent）不修改污点且不递增 `Version`；`true` 施加内置污点 `node.rail.io/disk-pressure=true:NoSchedule`（`DiskPressureNoExecute=true` 时同步施加 `NoExecute`，`false` 时移除 `NoExecute` 降级）；`false` 清除全部 `node.rail.io/disk-pressure` 污点；全过程完整保留无关运维污点。
  - 稳态重复上报经 `domain.TaintsEqual` 短路跳过 `updateNodeCAS`，确保零 `Version` 递增与零重复事件；状态变更仅发出一次 `NodeDiskPressure`（Warning）或 `NodeDiskPressureCleared`（Normal），节点重连 `RegisterNode` 保留全部污点。

### 14.5 全栈混沌验收测试 (`test/chaos/phase10_lifecycle_chaos_test.go`)
- `TestChaosPhase10LiveReconfigTLSHotReloadAndDiskPressure`：在无特权真实 mTLS + 多节点 Raft + `agent.Agent`（注入 `chaosDiskGCDriver` 与 `StatfsFn`）集群上串联验证：
  1. 活跃 2 副本反亲和 `RollingUpdate` Deployment 期间执行 `3 -> 5 -> 3` 在线 Raft 扩缩容、5 节点 Leader 强杀切换/追平，以及被移除节点 `n4`/`n5` 在线运行 `>= 4.5x ElectionTimeout` 无法当选且不扰动核心集群 `Term`/`LeaderID`；
  2. 零重启分阶段执行 `CA1+CA2` 双根过渡 -> `PKI2` 叶子轮换 -> `CA2` 单根收口，验证 `LeaderPool` / Raft 复制 / Agent 心跳持续推进且旧 `PKI1` 客户端拨号被拒绝；
  3. 注入 `90%` 高水位触发在途 `EnsureImage` Pin 保护、未引用镜像/孤儿目录 GC、`NoSchedule+NoExecute` 污点 CAS 零重复事件、非容忍容器驱逐迁往 `a2` 与容忍副本存活 -> `80%` 滞回区间保持污点与禁调度 -> `70%` 清除污点并发出唯一 `NodeDiskPressureCleared` 事件后恢复可调度。

---

## 15. Phase 11：高级工作负载与弹性伸缩（HPA / DaemonSet / Job / CronJob / StatefulSet）

### 15.1 领域模型、存储契约与防脑裂隔离 (`internal/domain`, `internal/store`, `internal/controlplane`)
- **独立归属字段与向后兼容**：在 `ContainerRecord` 新增 `OwnerKind`（`DaemonSet` / `StatefulSet` / `Job`）、`OwnerID`、`OwnerRevision`、`OwnerSpecHash`、`Ordinal`、`Hostname` 与 `ForceDeleted`（全部 `omitempty`），与既有 `DeploymentID` 完全解耦。
- **保留幂等键分桶前缀（9 类）**：统一由 `reservedIdempotencyPrefixErrMsg` 拦截 `"dep:"`、`"ns:"`、`"svc:"`、`"hpa:"`、`"ds:"`、`"job:"`、`"cj:"`、`"cjslot:"` 与 `"sts:"`（含 `CreateDeployment` 与 `CreateService`），并在 CronJob 定时槽位调度中使用 `"cjslot:"` 防止 Raft 切主竞态重复创建子 Job。
- **五大控制面对账顺序**：`reconcileOnceWithContext` 按 `HPA -> DaemonSet -> Job -> CronJob -> StatefulSet` 顺序执行：
  - **HPA (`workloads_hpa.go`)**：仅统计目标 Deployment 下 `DesiredRunning && ActualRunning && Ready && nodeReady` 且样本年龄 `<= 15s` 的新鲜容器指标；叠加 `±10%` 死区、`[MinReplicas, MaxReplicas]` 截断以及独立扩/缩容冷却窗口（默认 `60s`/`300s`）。
  - **DaemonSet (`workloads_ds.go`)**：按节点 ID 升序匹配健康且满足选择器/亲和性/污点容忍的节点集合，以 `PinnedNodeID=node.ID` 确保每合格节点恰好 1 副本，模板更新时先删旧等待确认再重建。
  - **Job & CronJob (`workloads_job_cron.go`)**：支持 `Completions`、`Parallelism`、`BackoffLimit`（显式 `0` 表示不重试）与仅限 `Never`/`OnFailure` 重启策略；CronJob 支持 5 段 UTC Cron 与 `@hourly`/`@daily`/`@weekly`/`@monthly` 别名、`Allow`/`Forbid`/`Replace` 并发策略（`TriggerCronJob` 在 `Replace` 下先成功创建新 Job 再标记旧 Job 替换删除，避免幂等冲突/墓碑误杀活跃任务）与 `Suspend`/`Resume`。
  - **StatefulSet (`workloads_statefulset.go`)**：支持 `OrderedReady`（`0..N-1` 有序启动、`N-1..0` 逆序缩容/滚动更新）与 `Parallel`；按 `domain.StatefulSetVolumeName` 哈希派生独占 PVC。
- **失联节点有状态防脑裂围栏（跨文件对齐）**：`isStatefulSetFenced(c)` 在所在节点为 `Unreachable`/`Offline` 或记录缺失（fail-closed）且未显式 `ForceDeleteStatefulSetPod` 时，同时拦截 `reconciler.go` 删除终结、`workloads_statefulset.go` 槽位重建与 `deployments.go` `reconcileNoExecuteTaintsLocked` 的 `NoExecute` 驱逐；在线节点触发 `evictContainerForTaintLocked` 驱逐时，即便 StatefulSet 副本无卷亦强制保留 `PinnedNodeID` 防跨节点漂移。

### 15.2 28 个新增 `ControlPlaneService` RPC（全量 85 RPC）
当前 `.proto` 精确 RPC 汇总：`ControlPlaneService` = **74**（**71** Unary + **3** Streaming），`RaftService` = **3**，`AgentControlService` = **3**，`NodeAgentService` = **5**（总计 **85**）：
- **HPA (5)**：`CreateHPA`、`GetHPA`、`ListHPAs`、`UpdateHPA`、`DeleteHPA`。
- **DaemonSet (5)**：`CreateDaemonSet`、`GetDaemonSet`、`ListDaemonSets`、`UpdateDaemonSet`、`DeleteDaemonSet`。
- **Job (4)**：`CreateJob`、`GetJob`、`ListJobs`、`DeleteJob`。
- **CronJob (7)**：`CreateCronJob`、`GetCronJob`、`ListCronJobs`、`UpdateCronJob`、`SuspendCronJob`、`TriggerCronJob`、`DeleteCronJob`。
- **StatefulSet (7)**：`CreateStatefulSet`、`GetStatefulSet`、`ListStatefulSets`、`UpdateStatefulSet`、`ScaleStatefulSet`、`ForceDeleteStatefulSetPod`、`DeleteStatefulSet`。

### 15.3 容器 `Hostname` 透传与 Headless 单副本 DNS/SRV (`internal/agent/dns.go`)
- 控制面通过 `ContainerAssignment.Hostname` 与 `EndpointAddress.Hostname` 将 `<sts>-<ord>` 稳定主机名透传至 Agent 与 `EndpointsRecord`，并将 `Hostname` 纳入 `ServicesRevision` 的 FNV-64a 摘要。
- 仅对 Headless Service（`ClusterIP == "None"`）索引 4 标签单副本 `A` 记录 `<pod>.<svc>.<ns>.svc.<clusterDomain>`，并在 `SRV` 查询 `_<portName>._<proto>.<svc>.<ns>.svc.<clusterDomain>` 时为每个具备合法 `Hostname` 的唯一就绪副本输出 4 标签目标。

### 15.4 `railctl` 工作负载子命令与只读 WebUI / Prometheus 指标
- **`railctl`（`cmd/railctl/workloads.go`）**：新增 `hpa`、`ds`、`job`、`cronjob`、`sts` 五组子命令（共用 `deploy_expr.go` 标签/亲和性/容忍解析，拨号前严格校验参数）。
- **只读 WebUI（`internal/webui`）**：新增 5 个可选接口（`HPAInspector`、`DaemonSetInspector`、`JobInspector`、`CronJobInspector`、`StatefulSetInspector`），扩展 `.kpi-grid` 为平衡的 `3×4`（12 张卡片），在 `#services-panel` 与容器表之间新增单一可切换 Tab 的严格只读面板 `#workloads-panel`（`HPAs | DaemonSets | Jobs | CronJobs | StatefulSets`）；`/api/v1/overview` 新增 5 组非 nil 空数组字段并支持 `?namespace=` 过滤。
- **Prometheus `/metrics`**：始终输出零值总数与指标头（`rail_hpas_total`、`rail_daemonsets_total`、`rail_jobs_total`、`rail_jobs_active_total`、`rail_cronjobs_total`、`rail_cronjobs_active_total`、`rail_statefulsets_total`）及逐资源指标（`rail_hpa_replicas_current|desired`、`rail_daemonset_desired_scheduled|number_ready`、`rail_job_succeeded|failed|active`、`rail_cronjob_active_jobs`、`rail_statefulset_replicas_desired|ready`）。

### 15.5 Phase 11 全栈 HA 集成验证 (`internal/controlplane/phase11_workloads_ha_test.go`)
1. `TestPhase11WorkloadsHAAndHeadlessDNS`：3 节点 mTLS Raft + 2 真实 `agent.Agent` 验证统一 `reservedIdempotencyPrefixErrMsg`、Headless Service + `OrderedReady` StatefulSet（`Hostname` 透传、序号有序启动、独占 PVC 隔离、单副本 `<pod>.<svc>.<ns>.svc.cluster.local` `A` 记录与 4 标签 `SRV` 目标）、DaemonSet 污点放置与容忍、HPA 基于 Agent 实时上报指标扩容，以及 CronJob 在 Raft Leader 强杀切换后持续追踪子 Job。
2. `TestPhase11NoExecuteUnreachableFencingAndPinnedNodePreservation`：验证 `Unreachable` 节点叠加 `NoExecute` 污点时无卷 StatefulSet 副本仍受围栏锁定直至 `ForceDeleteStatefulSetPod` 解锁重建；并验证 `Ready` 节点叠加 `NoExecute` 污点时无卷 StatefulSet 副本驱逐后保留 `PinnedNodeID` 不跨节点漂移。

---

## 16. Phase 12：真机特权 Linux 执行面零跳过门禁（0 SKIP）与全栈混沌 E2E

### 16.1 集中式能力探测、严格零跳过门禁与离线靶程序解析 (`internal/runtime/linux/init_linux.go`)
- **生产代码零 `"testing"` 依赖**：定义最小接口 `TestingFatalSkipper`（`Helper()` / `Skip(args ...any)` / `Fatalf(format string, args ...any)`），避免 `rail-agent` 生产二进制引入 `"testing"` 包及 `-test.*` 启动旗标。
- **能力位探测**：
  - `HasContainerPrivileges()`：实时解析 `/proc/self/status` 中的 `CapEff` 位掩码，要求同时具备 `CAP_NET_ADMIN`（bit 12）与 `CAP_SYS_ADMIN`（bit 21）。
  - `HasCapSysAdmin()`：仅校验 `CAP_SYS_ADMIN`（bit 21），供无需网络特权的 `pivot_root`/mount 隔离测试使用。
- **严格零跳过门禁 (`RAIL_REQUIRE_PRIVILEGED=1`)**：
  - `RequirePrivilegedOrSkip(tb, hasPriv, reason)` 与 `RequireContainerPrivilegesOrSkip(tb, reason)` 集中管控全部特权测试入口：非法 `RAIL_REQUIRE_PRIVILEGED` 取值直接 `Fatalf`（fail-closed）；启用严格模式且缺少能力时强制 `Fatalf` 并显式输出 `RAIL_REQUIRE_PRIVILEGED=1`（严禁静默 `SKIP` 产生假绿灯）；默认非特权开发机维持 `Skip`。
  - `test/linux_e2e/priv_gate_test.go`（`TestPrivilegedGateFailsClosedWhenUnprivileged`）在无特权环境直接复跑预编译 `os.Args[0]` 验证 `TestLinuxE2EFullStackProvisionAndFailover`、`TestPrivilegedOCIOverlayVolumesSeccompClusterE2E` 与 `TestPrivilegedProdClusterEndToEndChaos` 在 `RAIL_REQUIRE_PRIVILEGED=1` 下全部非零 `--- FAIL` 且 `0 SKIP`。
- **离线靶程序解析 (`ResolveTestWorkloadBinary`)**：按优先级依次尝试 `RAIL_TESTWORKLOAD_BIN` 环境变量、预编译 `./bin/testworkload` 或测试二进制同级 `<selfExeDir>/testworkload`、以及将 `fallbackDir` 归一化为绝对路径后回退执行静态 `go build`（`CGO_ENABLED=0`），支持离线将测试二进制拷贝到特权主机直接运行。

### 16.2 全量 9 个特权 Linux 测试入口

| 包路径 | 源文件 | 测试函数 | 能力要求 / 核心验收范围 |
| --- | --- | --- | --- |
| `internal/runtime/linux` | `driver_linux_test.go` | `TestLinuxDriverPrivilegedIsolation` | `CAP_SYS_ADMIN` + `CAP_NET_ADMIN`：真实 Namespace、`pivot_root`、cgroup 限额/stats 与端口转发 |
| `internal/runtime/linux` | `driver_linux_test.go` | `TestLinuxDriverExecValidationAndPrivileged` | `CAP_SYS_ADMIN` + `CAP_NET_ADMIN`：当前验证容器 `Exec` 参数/状态校验、cgroup 附着失败回滚、环境变量隔离与严格门禁入口 fail-closed（实际特权 CGO `nsexec` 继承由 `TestLinuxDriverPrivilegedCGOExecInheritsSecurity` 覆盖，本用例内的特权断言待后续补齐） |
| `internal/runtime/linux` | `driver_linux_test.go` | `TestLinuxDriverPrivilegedOCIWhiteoutOverlayVolumesAndSeccomp` | `CAP_SYS_ADMIN` + `CAP_NET_ADMIN`：OCI whiteout、OverlayFS、持久卷、降权与 Seccomp EPERM |
| `internal/runtime/linux` | `exec_cgo_linux_test.go` | `TestLinuxDriverPrivilegedCGOExecInheritsSecurity` | `CAP_SYS_ADMIN` + `CAP_NET_ADMIN`：CGO `nsexec` 继承 UID/GID、只读根与默认 Seccomp |
| `internal/runtime/linux` | `network_linux_test.go` | `TestNetworkSetupPrivileged` | `CAP_SYS_ADMIN` + `CAP_NET_ADMIN`：网桥、`veth`、netns 迁入与路由清理 |
| `internal/runtime/linux` | `rootfs_linux_test.go` | `TestPivotRootAndMountPrivileged` | `CAP_SYS_ADMIN`：独立 mount namespace 与 `pivot_root` 挂载隔离 |
| `test/linux_e2e` | `provision_linux_test.go` | `TestLinuxE2EFullStackProvisionAndFailover` | `CAP_SYS_ADMIN` + `CAP_NET_ADMIN`：控制面 + 双 Agent 全栈隔离、日志/`Exec`/Stats 与 `DrainNode` 围栏迁移 |
| `test/linux_e2e` | `oci_security_e2e_test.go` | `TestPrivilegedOCIOverlayVolumesSeccompClusterE2E` | `CAP_SYS_ADMIN` + `CAP_NET_ADMIN`：双层 OCI 镜像、RO Bind/RW 命名卷跨 Stop/Delete 持久化与断连固定节点 |
| `test/linux_e2e` | `prod_cluster_e2e_test.go` | `TestPrivilegedProdClusterEndToEndChaos` | `CAP_SYS_ADMIN` + `CAP_NET_ADMIN`：3 节点 mTLS Raft + RBAC + 3 台 OverlayFS/Seccomp/DNS/ServiceProxy/GC Agent 全栈混沌验收（跨租户拒绝、反亲和与 `NoExecute` 容忍 Deployment 切主零断流滚动升级、`OrderedReady` StatefulSet 真实 UTS hostname 与 4 标签 Headless DNS/SRV、真实 cgroup 内存 HPA 扩容、OCI GC 保护活跃层与零内核泄漏） |

### 16.3 运行脚本、`Makefile` 目标与手动 CI 工作流
- **`scripts/run-privileged-e2e.sh`**：
  - 旗标：`--strict`（默认，`RAIL_REQUIRE_PRIVILEGED=1`）、`--allow-skip`（`RAIL_REQUIRE_PRIVILEGED=0`）、`--skip-build`（跳过重复构建并校验 `BIN_DIR` 下 3 个预编译可执行产物，避免 `sudo` 下生成 root 属主构建文件）、`--dry-run`（输出 preflight 诊断、构建并验证无特权严格门禁 fail-closed 失败但不跑隔离测试）、`-run` / `--run REGEX`（透传 `-test.run=REGEX`）、`-h` / `--help`。
  - Preflight 校验 Linux、root `uid=0`、`CapEff` 位 12/21（同步打印 `CapBnd`）、`/sys/fs/cgroup`、`ip` 与 `ps`；启动时立即按调用方 `PWD` 归一化相对 `BIN_DIR` 为绝对路径；`--strict` 模式下同时断言 `skip_count == 0` 且两套测试合计 `=== RUN` 计数 `> 0`，杜绝 `-run` 正则拼写错误引发零匹配假绿灯。
- **`Makefile` 目标**：
  - `build-linux-e2e`：构建 `./bin/testworkload`、`./bin/linux_runtime.test` 与 `./bin/linux_e2e.test`。
  - `test-linux-priv-strict`：先依赖 `build-linux-e2e`，再以 `RAIL_REQUIRE_PRIVILEGED=1` 调用 `./scripts/run-privileged-e2e.sh --strict --skip-build`。
- **`.github/workflows/privileged-linux-e2e.yml`**：与常规非特权 `ci.yml` 解耦，仅通过 `workflow_dispatch` 手动触发（可选 `runner` 默认 `ubuntu-latest` 与可选 `test_filter` 正则）；先运行非特权 `-race` 预检与 `make build-linux-e2e`，再经 `sudo -E env ... ./scripts/run-privileged-e2e.sh --strict --skip-build` 完成零跳过严格验收。
