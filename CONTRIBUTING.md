# Contributing to container-provisioner

Thank you for your interest in contributing!

## Development Prerequisites

- **Go 1.22+** (zero CGO required; pure Go dependencies)
- Standard `make` and `git`
- For Phase 2 native `LinuxDriver` kernel integration tests (`make test-linux-priv`): a Linux host with `CAP_SYS_ADMIN` and `CAP_NET_ADMIN` (for example, `root`). On unprivileged hosts/containers, those four privileged integration tests skip cleanly while all unit, contract, and chaos tests run under `go test -race`.

## Local Workflow

```bash
# Format code
gofmt -w .

# Static analysis
go vet ./...

# Full unit, gRPC contract, and chaos suite with race detector
make test-race

# Build binaries into ./bin/
make build
make build-linux-e2e
```

## Architecture & Coding Guidelines

1. **Preserve the `RuntimeDriver` boundary**: Control-plane reconciliation (`internal/controlplane`) and scheduling (`internal/scheduler`) must remain runtime-agnostic. Never leak Linux namespace, cgroup, or netlink details outside `internal/runtime/linux`.
2. **Test behavior and failure modes**:
   - Add unit tests alongside new code and regression tests for every bug fix.
   - Gate any test requiring kernel privileges via `linux.HasContainerPrivileges()` so unprivileged `go test -race ./...` remains green.
3. **Clean up host resources**: Any manual runs or privileged tests creating `rail0` / `veth` / cgroup hierarchies should ensure teardown or `t.Cleanup` paths handle `SIGKILL`-safe cleanup.
4. **Pull Requests**: Keep PRs focused, ensure `gofmt`, `go vet`, and `go test -race -count=1 ./...` pass cleanly, and update `README.md` / `README_zh.md` / `docs/architecture.md` if flags or contracts change.
