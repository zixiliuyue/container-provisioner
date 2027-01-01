---
name: Bug Report
about: Report a reproducible bug in the control plane, scheduler, agent, or runtime driver
title: "[Bug]: "
labels: bug
---

## Describe the Bug
A clear and concise description of what happened vs. what you expected.

## Steps to Reproduce
1. Component (`rail-master`, `rail-agent`, `railctl`, `LinuxDriver`, etc.):
2. Command / RPC / configuration used:
3. Observed error or log output:

## Environment
- OS & Kernel (`uname -a`):
- Go version (`go version`):
- Cgroup mode (`v1` or `v2`, if running `LinuxDriver`):
- Capabilities (`grep '^CapEff:' /proc/self/status`, if running `LinuxDriver`):
