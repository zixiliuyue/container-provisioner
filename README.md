# container-provisioner

[![CI](https://github.com/zixiliuyue/container-provisioner/actions/workflows/ci.yml/badge.svg)](https://github.com/zixiliuyue/container-provisioner/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/zixiliuyue/container-provisioner.svg)](https://pkg.go.dev/github.com/zixiliuyue/container-provisioner)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

English | [简体中文](README_zh.md)

A distributed **Container Provisioning Engine** written in pure Go and gRPC, separating the **Control Plane** from the **Execution Runtime** through a strict `RuntimeDriver` boundary.

- **Phase 1 — Distributed Control Plane & Scheduler**: Crash-safe CRC32 WAL & atomic snapshot store, multi-dimensional resource/port scheduler (`BinPack` / `Spread`), lease-based heartbeat reconciler, `PlacementEpoch` split-brain fencing, Node Agent with exponential-backoff restart policies, `SimDriver` / `ProcDriver`, `rail-master` / `rail-agent` / `railctl` CLIs, and cluster chaos suite. Runs 100% with `go test -race ./...` in unprivileged environments.
- **Phase 2 — Native Linux Runtime (`LinuxDriver`)**: Pure-Go OS-primitives runtime (`//go:build linux`) behind the exact same `RuntimeDriver` contract — `/proc/self/exe` 3-pipe namespace bootstrap (`PID/UTS/IPC/Mount/Net`), `pivot_root` rootfs isolation, adaptive cgroup v1/v2 limits, and `vishvananda/netlink` bridge/IPAM/`veth` + user-space TCP port proxy.
- **Phase 3 — Observability, Health Probes, Stats & Interactive Exec**: `http`/`tcp`/`exec` `LivenessProbe` and `ReadinessProbe`, bounded cluster `EventRecord` ledger (`ListEvents` / `StreamEvents`), live CPU/Memory/PID `Stats` across `Sim`/`Proc`/`Linux` drivers (`GetContainerStats` + heartbeat telemetry cache), bidirectional streaming `Exec` (PTY + CGO `nsexec` / `!cgo` `nsenter`), opt-in embedded Web dashboard & Prometheus `/metrics` (`-http-listen`), and `railctl` `events` / `exec` / `top` / `-output table` extensions.
- **Phase 4 — Multi-Master Raft HA & Full-Link mTLS**: Pure-Go Raft consensus (`PreVote`, `CheckQuorum`, `ReadIndex`, CRC32 WAL, chunked snapshots) via `store.RaftStore`, leader lease grace window, `GetClusterStatus` + `x-rail-leader-addr` failover hints, `api/v1.LeaderPool`, end-to-end mTLS with role/NodeID binding (`internal/tlsx`), Follower HTTP `409 Conflict` log guarding & HTTPS/mTLS Web UI (`-http-tls-*`), `railctl cluster` / auto-UUID `create` / reconnecting `events -follow` / non-replaying `exec` disconnect, and 3-node mTLS failover + `PreVote` chaos tests.
- **Phase 5 — Pure-Go OCI Pull, OverlayFS, Volumes & Seccomp-BPF Isolation**: Pure-Go OCI Distribution v2 client (`internal/oci`) with TLS/CA/`auth.json`/Bearer challenge, local CAS cache (`images/blobs`, `layers/<hex>.meta.json` whiteouts, `refs`), single-flight pull & `ImageConfig` inheritance; Agent `ImageDriver` async pull outside `reconcileMu` with `domain.ErrPermanent` fast-fail; OverlayFS (`-storage-driver=auto|overlay|vfs`) without silent VFS fallback, allowlisted bind mounts (`-volume-allowed-prefixes`) & persistent named volumes (`PinnedNodeID` scheduling affinity), `ReadOnlyRootfs`; and pure-Go cBPF Seccomp-BPF (`amd64`/`arm64`), curated capability drop/ambient chain & `SimDriver`/`ProcDriver` fail-closed guards.
- **Phase 6 — Multi-Replica Deployments, Affinity/Anti-Affinity & Node Taints/Tolerations**: First-class `DeploymentRecord` with bounded `Revisions` (`RollingUpdate` / `Recreate`, `MaxSurge`/`MaxUnavailable`, `Paused`, `Deleting`, `SpecHash` reuse on rollback), `Node.Taints` / `ContainerSpec.Tolerations` (`NoSchedule`, `PreferNoSchedule`, `NoExecute` with crash-safe `TaintEvictAfter`), `NodeAffinity` / `ContainerAffinity` / `ContainerAntiAffinity` (custom `TopologyKey` & `node`/`hostname` fallback), `schedMu` + `StateEngine` hard-constraint double-check, `ControlPlaneService` RPCs & `LeaderPool` retry matrix, `railctl deploy` / `railctl taint`, read-only Web UI & Prometheus `rail_deployment*` metrics, and 3-node Raft HA + mTLS failover integration tests.
- **Phase 8 — Multi-Tenant Namespaces, Hard Quotas & Fine-Grained AuthN/RBAC**: `NamespaceRecord` / `ResourceQuotaSpec` / `PolicyRule` / `RoleRecord` / `RoleBindingRecord` / `Principal`, scoped idempotency buckets (`"ns:"`, `"dep:"`) & cross-tenant same-name workload coexistence, non-empty `DeleteNamespace` guard & local RBAC cascade cleanup, `tlsx.ExtractPrincipal` (`VerifiedChains[0][0]`), 38-RPC fail-closed RBAC with throttled cluster-scoped `RBACDenied` audit events, `rail-master -rbac-enabled`/`-rbac-admins`, `railctl -n` / `ns` / `role` / `rolebinding`, read-only Web UI `?namespace=` filtering + Prometheus `rail_namespace*` metrics, and 3-node Raft HA multi-tenant failover E2E tests.
- **Phase 10 — Dynamic Raft Membership, Zero-Restart mTLS Hot Rotation & OCI GC / Disk-Pressure Eviction**: Single-step `EntryConfChange` (`AddClusterMember` / `RemoveClusterMember`, `rail-master -join`, `railctl cluster add-member|remove-member`), snapshot v2 (`0x52414632` with `SnapshotMeta.Peers`), non-member vote gating & `EvictPeer`; fail-safe `tlsx.CertReloader` (`-tls-reload-interval`, `SIGHUP`, `SessionTicketsDisabled`, connection reset hooks across Raft/Agent/WebUI); and `oci.Store` `PinRef` + 2-phase GC, `LinuxDriver` overlay/container dir pruning, Agent `IsImageReady` TOCTOU-free pull pinning, `[Low, High]` hysteresis loop (`-gc-*`), and Control Plane tri-state `DiskPressure` taint CAS (`node.rail.io/disk-pressure`).
- **Phase 11 — Advanced Workloads & Autoscaling (`HPA` / `DaemonSet` / `Job` / `CronJob` / `StatefulSet`)**: 28 new `ControlPlaneService` RPCs (total **74** `ControlPlaneService` RPCs = `71` unary + `3` streaming; **85** RPCs across all 4 gRPC services), 9 reserved idempotency prefixes (`dep:`, `ns:`, `svc:`, `hpa:`, `ds:`, `job:`, `cj:`, `cjslot:`, `sts:`), fresh-stats `HPA` autoscaling with ±10% deadzone & cooldowns, taint-aware `DaemonSet`, `Job` & 5-field UTC `CronJob` (`Allow`/`Forbid`/`Replace` + crash-safe `cjslot:` dedup), `OrderedReady`/`Parallel` `StatefulSet` with scoped exclusive PVCs, `ContainerAssignment.Hostname` + Headless `<pod>.<svc>.<ns>.svc.<clusterDomain>` `A`/`SRV` DNS, `NoExecute` + `Unreachable` fencing with `ForceDeleteStatefulSetPod`, `railctl hpa|ds|job|cronjob|sts`, and a balanced `3×4` KPI grid + single tabbed read-only `#workloads-panel` & Prometheus `rail_hpa*`/`rail_daemonset*`/`rail_job*`/`rail_cronjob*`/`rail_statefulset*` gauges.
- **Phase 12 — Privileged Linux Zero-Skip Gate (0 SKIP) & Full-Stack Chaos E2E**: Centralized `CapEff` detection (`HasContainerPrivileges` / `HasCapSysAdmin`) & `TestingFatalSkipper` (zero `"testing"` import in `rail-agent`), fail-closed `RAIL_REQUIRE_PRIVILEGED=1` gate, offline `ResolveTestWorkloadBinary` (`RAIL_TESTWORKLOAD_BIN`), **9** privileged tests across `internal/runtime/linux` (6) and `test/linux_e2e` (3, adding `TestPrivilegedProdClusterEndToEndChaos`), `scripts/run-privileged-e2e.sh`, `Makefile` (`build-linux-e2e`, `test-linux-priv-strict`), and manual `.github/workflows/privileged-linux-e2e.yml`.

---

## Architecture Overview

```text
[CLI: railctl]                                        [Browser / Prometheus]
      │  gRPC (ControlPlaneService)                         │ HTTP (optional -http-listen)
      ▼                                                     ▼
┌─────────────────────────────────────────────────────────────────────────┐
│ Control Plane (cmd/rail-master -> internal/controlplane + webui)        │
│  ├─ API Server   Create/Get/List/Start/Stop/Delete/Logs/Nodes/Drain     │
│  │               Events/Stats/Exec/Cluster, SetNodeTaints, Deployments  │
│  ├─ Store        CRC32 WAL / RaftStore + snapshot + EventRecord ledger  │
│  ├─ Telemetry    In-memory Stats cache (zero WAL write amplification)   │
│  ├─ Scheduler    Resources/Ports/Labels/Taints/Affinity/AntiAffinity    │
│  ├─ Reconciler   Lease failover, NoExecute, Deployments, Drain, Fence   │
│  └─ Web UI       go:embed dashboard, SSE /api/v1/events & logs, /metrics│
└──────────────▲──────────────────────────────────▲───────────────────────┘
               │ gRPC (AgentControlService)       │ gRPC (NodeAgentService)
     Register / Heartbeat(Stats+Events)     Dispatch / Stop / Logs / Exec / Stats
               │                                  │
┌──────────────┴──────────────────────────────────┴───────────────────────┐
│ Node Agent (cmd/rail-agent -> internal/agent)                           │
│  ├─ Probe Runner      HTTP / TCP / Exec liveness & readiness probes     │
│  ├─ Heartbeat Loop    Reports runtime snapshots, Ready, Restarts, Stats │
│  ├─ Reconcile Worker  Executes start/stop, FenceStops & backoff         │
│  └─ RuntimeDriver     Unified execution driver boundary (+ Stats/Exec)  │
│       ├─ [Phase 1] SimDriver   In-memory simulation + fault inject      │
│       ├─ [Phase 1] ProcDriver  Process-group subprocesses + /proc/PTY   │
│       └─ [Phase 2/3] LinuxDriver Namespaces + cgroup v1/v2 + nsexec     │
└─────────────────────────────────────────────────────────────────────────┘
```

### Repository Layout

| Path | Description |
| --- | --- |
| `api/proto/v1`, `api/v1` | Canonical `.proto` IDL + zero-`protoc` HTTP/2 JSON gRPC codec & `ServiceDesc` |
| `cmd/rail-master` | Control Plane daemon entrypoint (optional `-http-listen` dashboard & `/metrics`) |
| `cmd/rail-agent` | Node Agent entrypoint (`-driver=sim\|proc\|linux`, init/exec sentinels) |
| `cmd/railctl` | CLI for containers, `deploy`, `taint`, probes, logs, events, interactive exec, top, nodes, drain, uncordon & `cluster` |
| `cmd/testworkload` | Zero-CGO static test workload (`info`, `serve`, `exit`, `alloc`, `echo`) |
| `internal/domain` | Core types (`DeploymentRecord`, `Taint`, `Toleration`, `AffinitySpec`, `ProbeSpec`, `EventRecord`, `ContainerStats`, `VolumeMount`, `SecuritySpec`, `ErrPermanent`), matchers & dual state machine |
| `internal/oci` | Pure-Go OCI Distribution v2 client, reference parser, local CAS cache, single-flight pull, `.wh.*` whiteout & `ImageConfig` resolution |
| `internal/raft` | Pure-Go Raft engine (`PreVote`, `CheckQuorum`, `ReadIndex`, CRC32 WAL, chunked snapshots) |
| `internal/tlsx` | Zero-dependency TLS 1.2+ / mTLS builders, role/NodeID gRPC interceptors & `GenerateTestPKI` |
| `internal/store` | `StateEngine`, `Backend` interface, standalone WAL store, `RaftStore`, Deployments/Taints & bounded event ledger |
| `internal/scheduler` | `BinPack` / `Spread` placement, port/label/taint/affinity filtering & layered scoring |
| `internal/controlplane` | gRPC API handlers, `Deployment` & `NoExecute` reconciler, `schedMu`, event stream, stats cache, bidi `Exec` proxy |
| `internal/agent` | Heartbeat/reconcile loops, probe runner, stats sampler, event buffer, `Exec` server |
| `internal/webui` | Embedded zero-build HTML/CSS/JS dashboard (incl. read-only Deployments & Node Taints), JSON/SSE APIs & Prometheus `/metrics` |
| `internal/runtime/...` | `RuntimeDriver` (`Stats`/`Exec`/`ImageDriver`), `PortAllocator`, `pty_linux`, `sim`, `proc`, `linux` (OverlayFS, Volumes, Seccomp-BPF) |
| `test/chaos` | Oversubscription, partition fencing, WAL recovery, CLI smoke, Phase 3, Phase 4 Raft HA/mTLS failover & Phase 10 live reconfig/TLS hot-reload/disk-pressure chaos tests |
| `test/linux_e2e` | Full-stack `LinuxDriver` E2E test suite incl. `Exec` & cgroup stats (auto-skips unprivileged) |
| `docs/architecture.md` | Full architecture, WAL format, probes/events/exec/webui, Raft HA, Phase 5 OCI/OverlayFS/Seccomp-BPF & Phase 6 Deployment/Affinity/Taints design |

For deep dives on dual-state separation, WAL frame layout, and `PlacementEpoch` fencing semantics, see [`docs/architecture.md`](docs/architecture.md).

---

## Quick Start

### Prerequisites

- **Go 1.22+** (zero CGO required)
- **Linux kernel host with `CAP_SYS_ADMIN` & `CAP_NET_ADMIN`** (optional — only needed to run `-driver=linux` or real isolation tests in `make test-linux-priv`)

### Install Binaries or Run Locally

```bash
# Install binaries into $GOPATH/bin
go install github.com/zixiliuyue/container-provisioner/cmd/rail-master@latest
go install github.com/zixiliuyue/container-provisioner/cmd/rail-agent@latest
go install github.com/zixiliuyue/container-provisioner/cmd/railctl@latest
```

Or build and test from source:

```bash
# Run full unit, contract, and chaos suite with race detector
make test-race

# Build rail-master, rail-agent, and railctl into ./bin/
make build

# Print local multi-process cluster demo commands (standalone or 3-node Raft HA + mTLS)
make demo-cluster
make demo-cluster-ha
```

### Local Multi-Process Cluster Demo (1 Master + 2 Agents + `railctl`)

```bash
# Terminal 1: Start Control Plane (supports -strategy BinPack or Spread; optional -http-listen for Web UI & /metrics)
./bin/rail-master \
  -listen 127.0.0.1:9090 \
  -http-listen 127.0.0.1:8080 \
  -data-dir /tmp/rail-master-data \
  -strategy BinPack

# Terminal 2: Start node-1 (ProcDriver — isolated host subprocesses)
./bin/rail-agent \
  -node-id node-1 \
  -master 127.0.0.1:9090 \
  -driver proc \
  -cpu 2000 -mem 2048 -disk 4096 \
  -port-start 20000 -port-end 20999 \
  -labels zone=a,driver=proc

# Terminal 3: Start node-2 (SimDriver — deterministic in-memory simulator)
./bin/rail-agent \
  -node-id node-2 \
  -master 127.0.0.1:9090 \
  -driver sim \
  -cpu 2000 -mem 2048 -disk 4096 \
  -port-start 21000 -port-end 21999 \
  -labels zone=b,driver=sim

# Terminal 4: Drive cluster via railctl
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

`railctl create` also accepts optional health probe flags: `-liveness-http`, `-liveness-tcp`, `-liveness-cmd`, `-readiness-http`, `-readiness-tcp`, `-readiness-cmd` (supporting `:8080/healthz`, `8080/healthz`, `:8080`, `8080`, or quoted shell commands), plus `-probe-initial-delay`, `-probe-period`, `-probe-timeout`, `-probe-failure-threshold`, and `-probe-success-threshold`.

For `LinuxDriver` Phase 5 workloads (`Spec.Security` stays `nil` unless any security flag is explicitly provided, keeping `sim`/`proc` backward compatible):
- **Storage & Volumes (`rail-agent`)**: `-storage-driver` (`auto|overlay|vfs`, `auto` resolves to `overlay` fail-closed), `-volume-allowed-prefixes` (comma-separated host bind allowlist; empty disables binds fail-closed), `-oci-insecure-registries`, `-oci-tls-ca`, `-oci-auth-file`.
- **Volumes & Security (`railctl create`)**: `-cmd` is optional for OCI images (inherits `Entrypoint`/`Cmd`, `Env`, `WorkingDir`, numeric `User`); `-volume` (`vol-name:/path[:ro|rw]` or `/host/path:/path:bind[:ro|rw]`), `-seccomp` (`default|unconfined`), `-read-only-rootfs`, `-user` (`uid` or `uid:gid`), `-cap-drop`, `-cap-add`, `-no-new-privs` (`true` required by `default` seccomp).

### Embedded Web Dashboard & Prometheus `/metrics`

When `rail-master` is started with `-http-listen 127.0.0.1:8080` (disabled by default when empty):

- `GET /` — zero-build embedded single-page dashboard (`go:embed`) showing cluster KPIs (incl. `Deployments`), nodes with taint badges, read-only `Deployments` table, container readiness & live CPU/Mem/PID stats, filterable events, and container log tailing.
- `GET /api/v1/overview` — consolidated JSON snapshot (`summary` incl. `deployments_total`, `nodes` incl. `taints`, `containers`, `deployments`, `stats`, `events`, `latest_seq`, and `raft` cluster summary).
- `GET /api/v1/events` — query parameters `resource_kind`, `resource_id`, `node_id`, `reason`, `since_seq`, `limit`, and SSE `?follow=1`.
- `GET /api/v1/containers/{id}/logs` — query parameters `tail` and SSE `?follow=1` (returns HTTP `409 Conflict` JSON with `leader_id`/`leader_addr` when queried on a Raft Follower).
- `GET /metrics` — Prometheus text v0.0.4 metrics (`rail_nodes_total`, `rail_node_{cpu,memory,disk}_{capacity,allocated}_*`, `rail_containers_total`, `rail_container_cpu_percent`, `rail_container_memory_bytes`, `rail_container_restarts_total`, `rail_events_total`, `rail_deployments_total`, `rail_deployment_replicas_{desired,ready,updated}`, `rail_raft_role`, `rail_raft_term`, `rail_raft_commit_index`, `rail_raft_applied_index`).

### Multi-Master Raft HA & Full-Link mTLS (`Phase 4`)

Print ready-to-run commands with `make demo-cluster-ha`, or start a 3-node cluster directly:

```bash
PEERS=master-1=127.0.0.1:9091,master-2=127.0.0.1:9092,master-3=127.0.0.1:9093
MASTERS=127.0.0.1:9091,127.0.0.1:9092,127.0.0.1:9093
CERT_DIR=/tmp/rail-pki # ca.crt, master-{1,2,3}.{crt,key}, agent-{1,2}.{crt,key}, cli.{crt,key}

# Start each control-plane node (gRPC/Raft mTLS + optional HTTPS/mTLS Web UI)
./bin/rail-master -node-id master-1 -peers "$PEERS" -listen 127.0.0.1:9091 -http-listen 127.0.0.1:8081 -data-dir /tmp/rail-m1 \
  -raft-snapshot-threshold 512 -raft-heartbeat-interval 100ms -raft-election-timeout 1000ms \
  -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/master-1.crt" -tls-key "$CERT_DIR/master-1.key" \
  -http-tls-cert "$CERT_DIR/master-1.crt" -http-tls-key "$CERT_DIR/master-1.key" -http-tls-client-ca "$CERT_DIR/ca.crt"

# Start multi-master mTLS agent (comma-separated -master; NodeAgentService allows only OU=master)
./bin/rail-agent -node-id agent-1 -master "$MASTERS" -driver proc -port-start 20000 -port-end 20999 \
  -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/agent-1.crt" -tls-key "$CERT_DIR/agent-1.key"

# Drive cluster via railctl (auto-failover pool, fail-closed TLS flags)
./bin/railctl -master "$MASTERS" -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/cli.crt" -tls-key "$CERT_DIR/cli.key" cluster -output table
./bin/railctl -master "$MASTERS" -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/cli.crt" -tls-key "$CERT_DIR/cli.key" cluster -output json
./bin/railctl -master "$MASTERS" -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/cli.crt" -tls-key "$CERT_DIR/cli.key" create -image busybox -cmd "/bin/sh -c 'echo ha-ok; sleep 60'"
./bin/railctl -master "$MASTERS" -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/cli.crt" -tls-key "$CERT_DIR/cli.key" events -follow
```

Key flags & safety rules:
- `rail-master`: `-node-id`, `-peers`, `-raft-snapshot-threshold`, `-raft-heartbeat-interval`, `-raft-election-timeout`, `-tls-ca`, `-tls-cert`, `-tls-key`, `-tls-server-name`, `-tls-agent-server-name`, `-http-tls-cert`, `-http-tls-key`, `-http-tls-client-ca`. Passing any `-tls-*` flag requires `-tls-ca`, `-tls-cert`, and `-tls-key`; HTTP mTLS restricts access to `cli` and `master` OUs (valid CA `agent` certs receive HTTP `403 Forbidden`).
- `rail-agent`: comma-separated `-master`, plus `-tls-ca`, `-tls-cert`, `-tls-key`, `-tls-server-name`.
- `railctl`: comma-separated `-master`, fail-closed `-tls-ca`/`-tls-cert`/`-tls-key`/`-tls-server-name`, `cluster -output table|json`, automatic per-invocation UUIDv4 in `create` when `-idempotency-key` is omitted, seamless `events -follow` reconnect with `SinceSeq=lastSeq`, and explicit `exec` disconnect message on leader loss without silent command replay.

### Deployments, Affinity & Taints (`Phase 6`)

```bash
# Manage node taints (atomic Remove-then-Upsert; rejects conflicting duplicate ops in one command)
./bin/railctl -master "$MASTERS" taint node-3 gpu=true:NoSchedule -output table
./bin/railctl -master "$MASTERS" taint node-3 drain=true:NoSchedule drain=true:NoExecute
./bin/railctl -master "$MASTERS" taint node-3 gpu:NoSchedule-   # remove exact (key, effect)
./bin/railctl -master "$MASTERS" taint node-3 drain-            # remove all effects on key

# Create a 3-replica Deployment with anti-affinity, node affinity, and tolerations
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

# Day-2 lifecycle (ID or unique active name)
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

Key CLI & scheduling semantics:
- **Subcommands**: `railctl deploy` supports `create`, `get`, `list`, `update`, `scale`, `pause`, `resume`, `history`, `rollback` (`-revision 0` targets the previous revision), and `delete`. `update` fetches the current record, patches only visited flags (use `scale` instead of `-replicas`; also supports `-clear-affinity`, `-clear-tolerations`, `-change-reason`), and sends `ExpectedVersion` CAS; `rollback` likewise sends `ExpectedVersion` CAS. `create` generates a UUIDv4 `-idempotency-key` automatically when omitted and defaults empty `-restart` to `Always` server-side.
- **Expression syntax**:
  - `-node-affinity`: `[required|preferred:<weight>:]<key> <In|NotIn|Exists|DoesNotExist>[ <v1,v2>]` (multiple `required` expressions are AND-combined in one `NodeSelectorTerm`).
  - `-affinity` / `-anti-affinity`: `[required|preferred:<weight>:]<topoKey>:<k1=v1,k2=v2>` (`node`/`hostname` fall back to `node.ID` when unset).
  - `-toleration`: `*[:Effect][:tolSec]` (wildcard `Key=""`, `Exists`), `key=val[:Effect][:tolSec]` (`Equal`), or `key[:Effect][:tolSec]` (`Exists`).
- **`TolerationSeconds` & draining**: `*TolerationSeconds == 0` blocks scheduling onto the tainted node to prevent immediate-eviction livelocks. `*TolerationSeconds > 0` permits scheduling while persisting a crash-safe `TaintEvictAfter` deadline across Leader failover; when draining or barring evicted containers from re-placing onto the tainted node, pair `key=val:NoSchedule` with `key=val:NoExecute`.
- **`DeploymentStatus.AvailableReplicas`**: Counts all active `DesiredRunning && ActualRunning && Ready` replicas across revisions (matching Kubernetes semantics), while `UpdatedReplicas` counts active replicas matching the current `SpecHash` and `UnavailableReplicas` reports `max(0, max(desired, replicas) - ready)`.
- **mTLS & `LeaderPool` retries**: All 10 new RPCs (`SetNodeTaints`, `CreateDeployment`, `GetDeployment`, `ListDeployments`, `UpdateDeployment`, `ScaleDeployment`, `RollbackDeployment`, `PauseDeployment`, `ResumeDeployment`, `DeleteDeployment`) live under `/provisioner.v1.ControlPlaneService/` (`OU=cli` or `OU=master`). `CreateDeployment` retries on `Unavailable` only when `IdempotencyKey` is non-empty; `UpdateDeployment` and `RollbackDeployment` retry only when `ExpectedVersion > 0`. See [`docs/architecture.md`](docs/architecture.md) §11 for the full specification.

### Multi-Tenant Namespaces, Quotas & RBAC (`Phase 8`)

```bash
# Start rail-master with RBAC enabled (fail-closed: requires -tls-ca, -tls-cert, -tls-key)
./bin/rail-master -node-id master-1 -peers "$PEERS" -listen 127.0.0.1:9091 -data-dir /tmp/rail-m1 \
  -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/master-1.crt" -tls-key "$CERT_DIR/master-1.key" \
  -rbac-enabled -rbac-admins "cluster-admin,platform-ops"

# Admin creates namespace with hard quotas and binds a tenant Role to certificate group O=team-a
./bin/railctl -master "$MASTERS" -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/admin.crt" -tls-key "$CERT_DIR/admin.key" \
  ns create team-a -cpu-millis 1000 -mem-mb 1024 -max-containers 3 -max-deployments 2
./bin/railctl -master "$MASTERS" -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/admin.crt" -tls-key "$CERT_DIR/admin.key" \
  ns update-quota team-a -cpu-millis 2000 -mem-mb 2048 -max-containers 6
./bin/railctl -master "$MASTERS" -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/admin.crt" -tls-key "$CERT_DIR/admin.key" \
  role apply -n team-a -name tenant-dev -rule 'verbs=*;resources=containers,deployments,events,stats,containers/exec,containers/logs'
./bin/railctl -master "$MASTERS" -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/admin.crt" -tls-key "$CERT_DIR/admin.key" \
  rolebinding apply -n team-a -name tenant-dev-binding -role tenant-dev -subject Group:team-a

# Tenant operates strictly inside -n team-a (cross-tenant & cluster-scoped RPCs return PermissionDenied)
./bin/railctl -master "$MASTERS" -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/alice.crt" -tls-key "$CERT_DIR/alice.key" \
  deploy create -n team-a -name web -image busybox -cmd "/bin/sh -c 'sleep 300'" -replicas 1
./bin/railctl -master "$MASTERS" -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/alice.crt" -tls-key "$CERT_DIR/alice.key" \
  deploy list -n team-a -output table

# Read-only Web UI & Prometheus tenant views (works on both Leader and replicated Followers)
curl -s "http://127.0.0.1:8081/api/v1/overview?namespace=team-a"
curl -s "http://127.0.0.1:8081/metrics" | grep '^rail_namespace'
```

Key flags & semantics:
- `rail-master`: `-rbac-enabled` (default `false`; requires `-tls-ca`, `-tls-cert`, `-tls-key` fail-closed) and `-rbac-admins` (comma-separated bootstrap cluster-admin certificate `CN` list; empty entries rejected).
- `railctl`: `-n`/`-namespace` scoping, plus `ns` (`create`, `get`, `list`, `update-quota`, `delete`), `role` (`apply`, `get`, `list`, `delete`, `-cluster`, `-include-cluster`), and `rolebinding` (`apply`, `get`, `list`, `delete`, `-n`, `-cluster`, `-role`, `-role-cluster`, `-subject`, `-include-cluster`).
- Enforcement: `Principal` is extracted strictly from `VerifiedChains[0][0]` (`CN` -> user, `O` -> groups, `OU` -> roles); all **74** `ControlPlaneService` RPCs (`71` Unary + `3` Streaming — including Phase 9's 6 Service/Endpoints RPCs, Phase 10's 2 Cluster membership RPCs, and Phase 11's 28 workload RPCs; `85` RPCs total across `ControlPlaneService`/`RaftService`/`AgentControlService`/`NodeAgentService`) fail closed when RBAC is enabled; `DeleteNamespace` rejects `default` and non-empty namespaces (`FailedPrecondition`); denied requests emit throttled cluster-scoped `RBACDenied` events (`Namespace=""`). See [`docs/architecture.md`](docs/architecture.md) §12.

### Service Discovery, Cluster DNS & L4 Proxy (`Phase 9`)

```bash
# Start rail-master with a custom Service ClusterIP CIDR (default: 10.96.0.0/16)
./bin/rail-master -node-id master-1 -peers "$PEERS" -listen 127.0.0.1:9091 -data-dir /tmp/rail-m1 \
  -service-cidr 10.97.0.0/24

# Start rail-agent with local Cluster DNS (UDP/TCP) and L4 ServiceProxy enabled
./bin/rail-agent -node-id agent-1 -master "$MASTERS" -driver linux \
  -dns-enabled -dns-listen 10.88.0.1:53 -dns-upstreams 8.8.8.8,1.1.1.1 -dns-cluster-domain cluster.local \
  -service-proxy-enabled

# Manage ClusterIP / Headless Services and inspect live Endpoints via railctl svc (alias: service)
./bin/railctl -master "$MASTERS" svc create -n team-a -name api -port http:80:8080/tcp -selector app=api
./bin/railctl -master "$MASTERS" svc create -n team-a -name db -port pg:5432/tcp -cluster-ip None -selector app=db
./bin/railctl -master "$MASTERS" svc list -n team-a -output table
./bin/railctl -master "$MASTERS" svc endpoints -n team-a api -output table
./bin/railctl -master "$MASTERS" svc update -n team-a api -session-affinity ClientIP -expected-version 1
./bin/railctl -master "$MASTERS" svc update -n team-a api -selector ""   # clears selector and drains Ready endpoints
./bin/railctl -master "$MASTERS" svc delete -n team-a api

# Read-only Web UI & Prometheus service discovery metrics
curl -s "http://127.0.0.1:8081/api/v1/overview?namespace=team-a"
curl -s "http://127.0.0.1:8081/metrics" | grep '^rail_service'
```

Key flags & metrics:
- `rail-master`: `-service-cidr` (default `10.96.0.0/16`, IPv4 prefix length `[8, 29]`, fail-closed validation on startup).
- `rail-agent`: `-dns-enabled` (default `false`), `-dns-listen` (defaults to `10.88.0.1:53` when `-dns-enabled` is true), `-dns-upstreams` (comma-separated external DNS forwarders), `-dns-cluster-domain` (default `cluster.local`), `-service-proxy-enabled` (default `false`), `-service-proxy-listen-host` (optional IP override). With `-driver=linux` and `-service-proxy-listen-host` omitted, `rail-agent` automatically wires `linux.NewNetlinkVIPManager("lo")` to mount/remove `<ClusterIP>/32` on loopback; outside `-driver=linux` (e.g. `sim`/`proc`) or unprivileged hosts, set `-service-proxy-listen-host` or manage host VIPs externally (a startup warning is logged otherwise). When `-driver=linux`, the unicast host of `-dns-listen` populates `/etc/resolv.conf` (`0.0.0.0`/`::`/empty falls back to the bridge gateway IP) alongside `search <ns>.svc.<clusterDomain> svc.<clusterDomain> <clusterDomain>`.
- Prometheus metrics on `/metrics`: `rail_services_total` and `rail_service_endpoints_ready{service_id,namespace,name}` (emits `0` for Headless or newly created Services with no Endpoints yet). See [`docs/architecture.md`](docs/architecture.md) §13.

### Dynamic Raft Reconfiguration, Zero-Restart mTLS Hot Rotation & Disk GC (`Phase 10`)

```bash
# Join a new control-plane node using the existing cluster seed list (-node-id may be absent from -peers)
./bin/rail-master -node-id master-4 -peers "$PEERS" -join -listen 127.0.0.1:9094 -data-dir /tmp/rail-m4 \
  -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/master-4.crt" -tls-key "$CERT_DIR/master-4.key" \
  -tls-reload-interval 5s

# Inspect status and perform single-step Raft membership changes (requires ResourceCluster create/delete under RBAC)
./bin/railctl -master "$MASTERS" cluster status -output table
./bin/railctl -master "$MASTERS" cluster add-member -id master-4 -addr 127.0.0.1:9094 -output table
./bin/railctl -master "$MASTERS" cluster remove-member -id master-4 -output table
./bin/railctl -master "$MASTERS" cluster remove-member master-4 -output json   # positional <node-id> form (mutually exclusive with -id)

# Enable mTLS hot rotation and disk-pressure GC/hysteresis on rail-agent
./bin/rail-agent -node-id agent-1 -master "$MASTERS" -driver linux \
  -tls-ca "$CERT_DIR/ca.crt" -tls-cert "$CERT_DIR/agent-1.crt" -tls-key "$CERT_DIR/agent-1.key" \
  -tls-reload-interval 5s \
  -gc-enabled -gc-high-percent 85 -gc-low-percent 75 -gc-interval 30s -gc-max-unused-bytes 0 -gc-evict-noexecute
```

Key flags & safety rules:
- `rail-master`: `-join` (requires both `-node-id` and seed `-peers`), `-tls-reload-interval` (default `5s`; `0` disables polling while keeping `SIGHUP`; negative values fail closed). Snapshot compaction writes snapshot v2 (`0x52414632`) embedding committed `SnapshotMeta.Peers` while keeping read-only compatibility with v1 (`0x52414653`).
- `rail-agent`: `-tls-reload-interval` (default `5s`; `0` relies on `SIGHUP`), `-gc-enabled` (default `false`), `-gc-high-percent` (default `85`), `-gc-low-percent` (default `75`, requires `1 <= low < high <= 99`), `-gc-interval` (default `30s`), `-gc-max-unused-bytes` (default `0`, evicts all unreferenced images), `-gc-evict-noexecute` (default `false`; when `true`, requests `node.rail.io/disk-pressure=true:NoExecute` alongside `NoSchedule`).
- `railctl cluster`: `status` (default when omitted), `add-member` (`-id`, `-addr`, `-output`), and `remove-member` (`-id` or positional `<node-id>`, mutually exclusive, `-output`). See [`docs/architecture.md`](docs/architecture.md) §14.

### Advanced Workloads & Autoscaling (`Phase 11`)

```bash
# HPA targeting an existing Deployment (scales using fresh <=15s stats with ±10% deadzone)
./bin/railctl -master "$MASTERS" hpa create -n default -name web-hpa -target web -min 1 -max 5 -cpu 60 -up-cooldown 60 -down-cooldown 300

# DaemonSet (1 replica per eligible Ready/tolerated node)
./bin/railctl -master "$MASTERS" ds create -n default -name node-agent -image agent:v1 -toleration dedicated=gpu:NoSchedule

# One-shot Job & 5-field UTC CronJob (Allow | Forbid | Replace)
./bin/railctl -master "$MASTERS" job create -n default -name migrate -image migrate:v1 -completions 1 -parallelism 1 -backoff-limit 0 -restart-policy Never
./bin/railctl -master "$MASTERS" cronjob create -n default -name nightly -schedule "0 2 * * *" -concurrency Forbid -image backup:v1 -restart-policy Never
./bin/railctl -master "$MASTERS" cronjob trigger -n default nightly

# OrderedReady StatefulSet linked to a Headless Service (ClusterIP=None) with per-pod PVC & DNS
./bin/railctl -master "$MASTERS" svc create -n default -name web-hl -port http:8080/tcp -cluster-ip None -selector app=web
./bin/railctl -master "$MASTERS" sts create -n default -name web -service web-hl -replicas 2 -pod-management OrderedReady \
  -image web:v1 -label app=web -volume-claim data:128:/data
./bin/railctl -master "$MASTERS" sts scale -n default -id web -replicas 3
./bin/railctl -master "$MASTERS" sts force-delete-pod -n default -id web -ordinal 0   # unblocks fenced Unreachable/Offline pod

# Read-only Web UI workloads panel & Prometheus gauges
curl -s "http://127.0.0.1:8081/api/v1/overview?namespace=default"
curl -s "http://127.0.0.1:8081/metrics" | grep -E '^rail_(hpa|daemonset|job|cronjob|statefulset)'
```

Highlights:
- Headless per-pod DNS resolves `<pod>.<svc>.<ns>.svc.<clusterDomain>` `A` records and 4-label `SRV` targets for `_<portName>._<proto>.<svc>.<ns>.svc.<clusterDomain>`.
- `NoExecute` taints on `Unreachable`/`Offline` nodes keep StatefulSet replicas fenced (including volumeless pods) until `sts force-delete-pod`; evicting a volumeless StatefulSet replica on a `Ready` node preserves `PinnedNodeID` to prevent cross-node drift.
- Web UI adds 4 KPI cards (`3×4` balanced grid) and one read-only tabbed `#workloads-panel` (`HPAs | DaemonSets | Jobs | CronJobs | StatefulSets`) with zero write controls. See [`docs/architecture.md`](docs/architecture.md) §15.

---

## Running `LinuxDriver` on a Privileged Linux Host

### 1. Build Static Test Workload & Rootfs

```bash
make build
make build-testworkload

# Optional: build standalone Linux E2E test binary for remote execution
make build-linux-e2e

# Prepare minimal rootfs (layout aligned with linux.BuildMinimalRootfs)
mkdir -p /tmp/rail-rootfs/{bin,proc,sys,dev,tmp,etc}
chmod 1777 /tmp/rail-rootfs/tmp
install -m 0755 ./bin/testworkload /tmp/rail-rootfs/bin/app
printf '127.0.0.1 localhost\n' > /tmp/rail-rootfs/etc/hosts
printf 'container\n' > /tmp/rail-rootfs/etc/hostname
```

### 2. Verify Privileges & Launch Agent with `-driver=linux`

Requires effective `CAP_NET_ADMIN` (bit 12) and `CAP_SYS_ADMIN` (bit 21); partial-capability hosts running OCI `.wh.*` whiteout materialization and UID/capability drop also require `CAP_MKNOD`, `CAP_SETPCAP`, `CAP_SETUID`, and `CAP_SETGID`. Keep default CGO enabled on production `rail-agent` builds so `Exec` inherits full Seccomp + Capabilities + UID/GID isolation identically to PID 1 (`CGO_ENABLED=0` static builds fall back to `nsenter` without Go-side Seccomp/Capability injection on `Exec`, while PID 1 still enforces full isolation). Note that `SYS_CHROOT` is in the curated safe capability dictionary while the `chroot` syscall remains blocked by default Seccomp unless `-seccomp=unconfined`.

```bash
grep '^CapEff:' /proc/self/status

# Start Control Plane
./bin/rail-master -listen 127.0.0.1:9090 -data-dir /tmp/rail-master-data -strategy Spread

# Start LinuxDriver Node Agent (defaults: bridge rail0 / 10.88.0.0/16, cgroup prefix rail)
./bin/rail-agent \
  -node-id node-1 \
  -master 127.0.0.1:9090 \
  -driver linux \
  -state-dir /tmp/rail-agent-node-1 \
  -cpu 2000 -mem 2048 -disk 4096 \
  -port-start 20000 -port-end 20999 \
  -labels zone=a,driver=linux

# Provision an isolated container with port forwarding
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

### 3. Run Privileged Kernel E2E Tests

Before expecting `0 SKIP`, confirm the host grants effective `CAP_NET_ADMIN` (bit 12) and `CAP_SYS_ADMIN` (bit 21) in both `CapEff` and `CapBnd` (containerized sandboxes that strip `CapBnd` cannot satisfy privileged isolation tests):

```bash
grep -E '^(CapEff|CapBnd):' /proc/self/status

# Non-strict mode (auto-skips privileged tests on unprivileged dev machines)
make test-linux-priv

# Strict zero-skip mode (builds ./bin/{testworkload,linux_runtime.test,linux_e2e.test}, then runs --strict --skip-build)
make test-linux-priv-strict

# Direct script usage: flags --strict | --allow-skip | --skip-build | --dry-run | -run <regex> | -h/--help
# Note: make build-linux-e2e rebuilds bin/testworkload after changes to cmd/testworkload.
./scripts/run-privileged-e2e.sh --dry-run
make build-linux-e2e && sudo -E env "PATH=$PATH" BIN_DIR="$PWD/bin" ./scripts/run-privileged-e2e.sh --strict --skip-build -run 'ProdCluster'
```

All **9** privileged tests guarded by `RAIL_REQUIRE_PRIVILEGED=1`:
- **`internal/runtime/linux` (6)**: `TestLinuxDriverPrivilegedIsolation`, `TestLinuxDriverExecValidationAndPrivileged`, `TestLinuxDriverPrivilegedOCIWhiteoutOverlayVolumesAndSeccomp`, `TestLinuxDriverPrivilegedCGOExecInheritsSecurity`, `TestNetworkSetupPrivileged`, `TestPivotRootAndMountPrivileged` (`CAP_SYS_ADMIN` only).
- **`test/linux_e2e` (3)**: `TestLinuxE2EFullStackProvisionAndFailover`, `TestPrivilegedOCIOverlayVolumesSeccompClusterE2E`, `TestPrivilegedProdClusterEndToEndChaos`.

When run unprivileged without `RAIL_REQUIRE_PRIVILEGED=1`, these 9 tests skip cleanly. Under `RAIL_REQUIRE_PRIVILEGED=1` (or `--strict`), missing capabilities, any `--- SKIP:`, or zero matched tests (`-run` typo) fail closed with a non-zero exit code. For CI, trigger `.github/workflows/privileged-linux-e2e.yml` manually via `workflow_dispatch` (optional `runner` default `ubuntu-latest`, optional `test_filter`). See [`docs/architecture.md`](docs/architecture.md) §16.

### 4. Host Cleanup After Forced Termination (`SIGKILL`)

```bash
# 1) Inspect leftover processes before signaling
pgrep -af 'rail-agent|__container-init__|/bin/app' || true

# 2) Preview and remove orphaned veth interfaces (vh + 10 lowercase hex chars)
ip -o link show type veth | awk -F': ' '$2 ~ /^vh[0-9a-f]{10}(@|$)/{print $2}' | cut -d@ -f1
ip -o link show type veth | awk -F': ' '$2 ~ /^vh[0-9a-f]{10}(@|$)/{print $2}' | cut -d@ -f1 | xargs -r -n1 ip link del

# 3) Remove default / E2E bridges
ip link del rail0 2>/dev/null || true
ip link del raile2e1 2>/dev/null || true
ip link del raile2e2 2>/dev/null || true

# 4) Remove empty cgroup prefix directories (v2 or v1)
rmdir /sys/fs/cgroup/rail /sys/fs/cgroup/rail-e2e-1 /sys/fs/cgroup/rail-e2e-2 2>/dev/null || true
for ctrl in cpu cpu,cpuacct memory pids; do
  rmdir "/sys/fs/cgroup/${ctrl}/rail" "/sys/fs/cgroup/${ctrl}/rail-e2e-1" "/sys/fs/cgroup/${ctrl}/rail-e2e-2" 2>/dev/null || true
done
```

---

## Contributing, Security & License

- [Architecture & Design Specification](docs/architecture.md)
- [Contributing Guide](CONTRIBUTING.md)
- [Security Policy](SECURITY.md)
- [Changelog](CHANGELOG.md)
- Licensed under the [Apache License 2.0](LICENSE)
