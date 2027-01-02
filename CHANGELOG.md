# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.4.0] - 2027-01-02

### Added
- Pure-Go Raft consensus engine (`internal/raft`) supporting `PreVote`, `CheckQuorum`, current-term NoOp barrier, `ReadIndex` linearizable reads, CRC32 framed Raft WAL, conflict-term backtracking, and chunked `InstallSnapshot` transfer.
- `store.StateEngine` extraction, unified `store.Backend` interface, and `store.RaftStore` replicated state machine (`internal/store/engine.go`, `internal/store/raft_store.go`).
- Control Plane HA integration (`internal/controlplane`): leader-gated mutations & reads with `x-rail-leader-addr` / `x-rail-leader-id` trailer hints, `GetClusterStatus` RPC, election lease grace window (protecting live workloads during leader transitions), and gRPC mTLS role/NodeID authorization (`RaftService` -> `master`, `AgentControlService` -> `agent`/`master` with CN/SAN binding, `ControlPlaneService` -> `cli`/`master`).
- Zero-dependency mTLS toolkit (`internal/tlsx`): fail-closed `Config.Validate()`, TLS 1.2+ server/client builders, `NewHTTPServerTLSConfig`, `NewAuthInterceptors`, and `GenerateTestPKI`.
- Multi-master automatic failover `api/v1.LeaderPool` (with `retryOnUnavailable` idempotency guard and `ParseMasterAddrs`) integrated into `rail-agent` (plus `NodeAgentService` mTLS requiring `master` OU) and `railctl`.
- `rail-master` Raft & mTLS flags: `-node-id`, `-peers`, `-raft-snapshot-threshold`, `-raft-heartbeat-interval`, `-raft-election-timeout`, `-tls-ca`, `-tls-cert`, `-tls-key`, `-tls-server-name`, `-tls-agent-server-name`, `-http-tls-cert`, `-http-tls-key`, and `-http-tls-client-ca`.
- `rail-agent` multi-master `-master` list and `-tls-ca` / `-tls-cert` / `-tls-key` / `-tls-server-name` mTLS support.
- `railctl` Phase 4 enhancements: comma-separated `-master` failover pool, `-tls-ca`/`-tls-cert`/`-tls-key`/`-tls-server-name` fail-closed flags, `cluster -output table|json`, automatic per-invocation UUIDv4 in `create` when `-idempotency-key` is omitted, seamless `events -follow` reconnect with `SinceSeq=lastSeq`, and explicit `exec` disconnect notice on leader loss without silent command replay.
- Web UI & Prometheus Raft observability (`internal/webui`): `raft` summary in `/api/v1/overview`, `rail_raft_role`/`rail_raft_term`/`rail_raft_commit_index`/`rail_raft_applied_index` in `/metrics`, HTTP `409 Conflict` JSON with `leader_id`/`leader_addr` on Follower log requests, and `RequireClientCertOU` middleware (`cli`/`master` OU; valid CA `agent` certs receive `403 Forbidden`).
- Phase 4 chaos tests (`TestChaosPhase4MultiMasterMTLSAndLeaderFailover`, `TestChaosPhase4PreVotePartition`) and `make demo-cluster-ha`.

## [0.3.0] - 2027-01-01

### Added
- Health probes (`LivenessProbe` & `ReadinessProbe` supporting `http`, `tcp`, and `exec`) with normalized defaults, `ProbeExecutor` hook for `SimDriver`, generation-guarded agent probe loops, readiness edge events, and `RestartPolicy`-consistent liveness recovery.
- Bounded persistent cluster event ledger (`EventRecord`, `MaxEvents=1000`) in `internal/store`, agent edge-event batching (`HeartbeatReq.Events`), and Control Plane `ListEvents` / `StreamEvents` RPCs with cursor pagination and `lastSentSeq` deduplication.
- Live container resource `Stats` across `SimDriver`, `ProcDriver` (`/proc/<pid>/{stat,statm}` + PGID count), and `LinuxDriver` (cgroup v1/v2 `ReadStats`), aggregated in-memory on Control Plane (`GetContainerStats` + `RestartCount` heartbeat sync) with zero WAL write amplification.
- Bidirectional streaming interactive `Exec` (`ControlPlaneService.ExecContainer`, `NodeAgentService.Exec`) with non-blocking Linux PTY allocation (`/dev/ptmx`), `SIGWINCH` resizing, CGO `nsexec` constructor (`__container-exec__`), and `!cgo` `nsenter` fallback.
- Opt-in embedded zero-build Web monitoring dashboard and Prometheus `/metrics` endpoint (`rail-master -http-listen`), serving `/`, `/api/v1/overview`, `/api/v1/events` (JSON & SSE), `/api/v1/containers/{id}/logs` (JSON & SSE), and `/metrics`.
- `railctl` extensions: `create` probe flags, `-output json|table` on `list`/`get` (JSON default preserved), `events`, `exec` (raw TTY + `SIGWINCH` + `sendMu` + exit code propagation), and `top`.
- Phase 3 end-to-end chaos test (`TestChaosPhase3ProbesEventsExecStatsAndWebUI`) and Linux E2E coverage for `ExecContainer`, `linux.ExecSentinel`, and non-zero cgroup `GetContainerStats`.
- `cmd/testworkload` `-mode=echo` support for interactive stdin/env/exit-code verification.

### Changed
- Standardized Go module path to `github.com/zixiliuyue/container-provisioner`.
- Switched default `Makefile` build directory `BIN_DIR` from `/tmp/container-provisioner-bin` to `./bin`.
- Added Apache-2.0 `LICENSE`, GitHub Actions CI, issue/PR templates, `CONTRIBUTING.md`, `SECURITY.md`, `docs/architecture.md`, and bilingual `README.md` / `README_zh.md`.

## [0.2.0] - 2027-01-01

### Added
- Native Linux container driver `LinuxDriver` (`//go:build linux`) behind `RuntimeDriver`:
  - `/proc/self/exe __container-init__` 3-pipe handshake (`syncPipe`, `configPipe`, `readyPipe` with `O_CLOEXEC`) and isolated `PID/UTS/IPC/Mount/Net` namespaces.
  - `pivot_root` + `MS_PRIVATE` rootfs isolation with tar symlink/path-traversal protection and optional `/tmp` `tmpfs` disk cap.
  - Adaptive cgroup v1/v2 resource enforcement (`CPUMillis`, `MemoryMB`, `PidsMax`) with two-phase PID binding and clean rollback.
  - Pure-Go `github.com/vishvananda/netlink v1.3.0` bridge (`rail0`), thread-safe bitmap IPAM, deterministic `veth` pairing across bridges, and user-space TCP port proxy.
- Static zero-CGO `cmd/testworkload` target binary and `test/linux_e2e` full-stack failover test suite (`make test-linux-priv`).

## [0.1.0] - 2027-01-01

### Added
- Distributed Control Plane (`rail-master`), `BinPack`/`Spread` multi-dimensional resource & port scheduler, and desired/actual dual-state reconciler with `PlacementEpoch` split-brain fencing.
- Crash-safe CRC32 framed WAL and atomic snapshot compaction store (`internal/store`) with optimistic CAS concurrency and deletion idempotency tombstones.
- HTTP/2 gRPC contract (`api/proto/v1/provisioner.proto` & `api/v1` JSON codec without external `protoc` dependency).
- Node Agent (`rail-agent`) with exponential-backoff restart policies (`Never`/`OnFailure`/`Always`), `SimDriver` and `ProcDriver` (`waitid(WNOWAIT)` + `-pgid` cleanup), and `railctl` CLI.
- End-to-end cluster chaos test suite (`test/chaos`).
