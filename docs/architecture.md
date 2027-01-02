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
      │  gRPC (ControlPlaneService: Create/Start/Stop/Get/List/DeleteContainer, StreamLogs, ListNodes, DrainNode, UncordonNode)
      ▼
┌─────────────────────────────────────────────────────────────────────────┐
│ Control Plane (cmd/rail-master -> internal/controlplane)                │
│  ├─ API Server        Validation, IdempotencyKey/Tombstone, Status map  │
│  ├─ Store             CRC32 WAL + Snapshot + CAS Version transactions   │
│  ├─ Scheduler         Filter(Ready/!Draining/Resources/Ports/Labels)    │
│  └─ Reconciler        Reconciliation, lease failover, Drain, Fencing    │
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
