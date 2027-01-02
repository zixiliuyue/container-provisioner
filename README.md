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

---

## Architecture Overview

```text
[CLI: railctl]                                        [Browser / Prometheus]
      │  gRPC (ControlPlaneService)                         │ HTTP (optional -http-listen)
      ▼                                                     ▼
┌─────────────────────────────────────────────────────────────────────────┐
│ Control Plane (cmd/rail-master -> internal/controlplane + webui)        │
│  ├─ API Server   Create/Get/List/Start/Stop/Delete/Logs/Nodes/Drain     │
│  │               Events(List/Stream), GetContainerStats, ExecContainer  │
│  ├─ Store        CRC32 WAL + atomic snapshot + bounded EventRecord log  │
│  ├─ Telemetry    In-memory Stats cache (zero WAL write amplification)   │
│  ├─ Scheduler    Filter(Ready/!Draining/Resources/Ports/Labels)         │
│  ├─ Reconciler   Reconciliation, lease failover, Drain, Fencing         │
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
| `cmd/railctl` | CLI for containers, probes, logs, events, interactive exec, top, nodes, drain, uncordon & `cluster` |
| `cmd/testworkload` | Zero-CGO static test workload (`info`, `serve`, `exit`, `alloc`, `echo`) |
| `internal/domain` | Core types (`ProbeSpec`, `EventRecord`, `ContainerStats`, `VolumeMount`, `SecuritySpec`, `ErrPermanent`), dual state machine & rules |
| `internal/oci` | Pure-Go OCI Distribution v2 client, reference parser, local CAS cache, single-flight pull, `.wh.*` whiteout & `ImageConfig` resolution |
| `internal/raft` | Pure-Go Raft engine (`PreVote`, `CheckQuorum`, `ReadIndex`, CRC32 WAL, chunked snapshots) |
| `internal/tlsx` | Zero-dependency TLS 1.2+ / mTLS builders, role/NodeID gRPC interceptors & `GenerateTestPKI` |
| `internal/store` | `StateEngine`, `Backend` interface, standalone WAL store, `RaftStore` & bounded event ledger |
| `internal/scheduler` | `BinPack` / `Spread` placement, port & label filtering |
| `internal/controlplane` | gRPC API handlers, reconciler, event stream, stats cache, bidi `Exec` proxy |
| `internal/agent` | Heartbeat/reconcile loops, probe runner, stats sampler, event buffer, `Exec` server |
| `internal/webui` | Embedded zero-build HTML/CSS/JS dashboard, JSON/SSE APIs & Prometheus `/metrics` |
| `internal/runtime/...` | `RuntimeDriver` (`Stats`/`Exec`/`ImageDriver`), `PortAllocator`, `pty_linux`, `sim`, `proc`, `linux` (OverlayFS, Volumes, Seccomp-BPF) |
| `test/chaos` | Oversubscription, partition fencing, WAL recovery, CLI smoke, Phase 3 & Phase 4 Raft HA/mTLS failover chaos tests |
| `test/linux_e2e` | Full-stack `LinuxDriver` E2E test suite incl. `Exec` & cgroup stats (auto-skips unprivileged) |
| `docs/architecture.md` | Full architecture, WAL format, probes/events/exec/webui, Raft HA & Phase 5 OCI/OverlayFS/Seccomp-BPF design |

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

- `GET /` — zero-build embedded single-page dashboard (`go:embed`) showing cluster KPIs, nodes, container readiness & live CPU/Mem/PID stats, filterable events, and container log tailing.
- `GET /api/v1/overview` — consolidated JSON snapshot (`summary`, `nodes`, `containers`, `stats`, `events`, `latest_seq`, and `raft` cluster summary).
- `GET /api/v1/events` — query parameters `resource_kind`, `resource_id`, `node_id`, `reason`, `since_seq`, `limit`, and SSE `?follow=1`.
- `GET /api/v1/containers/{id}/logs` — query parameters `tail` and SSE `?follow=1` (returns HTTP `409 Conflict` JSON with `leader_id`/`leader_addr` when queried on a Raft Follower).
- `GET /metrics` — Prometheus text v0.0.4 metrics (`rail_nodes_total`, `rail_node_{cpu,memory,disk}_{capacity,allocated}_*`, `rail_containers_total`, `rail_container_cpu_percent`, `rail_container_memory_bytes`, `rail_container_restarts_total`, `rail_events_total`, `rail_raft_role`, `rail_raft_term`, `rail_raft_commit_index`, `rail_raft_applied_index`).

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

```bash
make test-linux-priv
```

When run unprivileged, the 5 privileged tests (`TestLinuxDriverPrivilegedIsolation`, `TestLinuxDriverExecValidationAndPrivileged`, `TestNetworkSetupPrivileged`, `TestPivotRootAndMountPrivileged`, `TestLinuxE2EFullStackProvisionAndFailover`) automatically skip with `requires CAP_SYS_ADMIN`. On a privileged host, they assert real namespace, rootfs, cgroup limits/stats, netlink bridge/port forwarding, namespace `Exec`, and control-plane `DrainNode` failover.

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
