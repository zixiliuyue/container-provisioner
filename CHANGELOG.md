# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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
