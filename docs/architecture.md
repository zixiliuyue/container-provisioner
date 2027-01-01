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
- Multi-master consensus (Raft/Paxos) — focused on deterministic single-master WAL persistence behind a clean `Store` boundary.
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
4. **Netlink Bridge, IPAM & TCP Port Proxy (`network_linux.go`)**:
   - Ensures bridge (default `rail0`, `10.88.0.0/16`) via `vishvananda/netlink`, allocates unique container IPv4 via thread-safe bitmap IPAM, generates deterministic `IFNAMSIZ`-safe `veth` names (`vh<10hex>` / `vc<10hex>` scoped by bridge + container ID), moves container veth into target netns as `eth0`, enables `lo`, sets default route, and starts user-space TCP proxies for mapped ports (UDP is explicitly unsupported).
