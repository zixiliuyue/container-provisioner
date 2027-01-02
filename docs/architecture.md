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
