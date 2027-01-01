## Summary
Explain what this PR changes and why.

## Scope
- [ ] Control Plane / Scheduler / Store (`internal/controlplane`, `internal/scheduler`, `internal/store`)
- [ ] Node Agent / Runtime Driver (`internal/agent`, `internal/runtime/...`)
- [ ] CLI / Docs (`cmd/`, `README*.md`, `docs/`)

## Verification
- [ ] `gofmt -l .` returns empty output
- [ ] `go vet ./...` passes
- [ ] `go test -race -count=1 ./...` passes
- [ ] `make test-linux-priv` run on a privileged Linux host (if modifying `internal/runtime/linux` or `test/linux_e2e`)
