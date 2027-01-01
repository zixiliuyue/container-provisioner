# Security Policy

## Supported Versions

| Version | Supported          |
| ------- | ------------------ |
| `main`  | :white_check_mark: |
| `v0.2.x` | :white_check_mark: |
| `< v0.2.0` | :x:             |

## Security Architecture Notes

- **Control Plane (`rail-master`) & `railctl`**: Do not require root privileges. Communication currently uses plaintext HTTP/2 gRPC on private/local networks; deploy behind an encrypted tunnel or mTLS proxy if spanning untrusted networks.
- **Node Agent (`rail-agent`)**:
  - `sim` and `proc` drivers run unprivileged.
  - `linux` driver (`LinuxDriver`) requires `CAP_SYS_ADMIN` and `CAP_NET_ADMIN` to create namespaces, mounts (`pivot_root`), cgroups, and `veth`/bridge interfaces. Always validate container rootfs tar/directory inputs; path traversal and escaping symlink chains are explicitly rejected during rootfs preparation.

## Reporting a Vulnerability

Please **do not** open a public GitHub issue for security vulnerabilities (such as container rootfs escape, symlink traversal, privilege escalation, or denial-of-service in WAL/RPC parsing).

Instead, report vulnerabilities privately via [GitHub Security Advisories](https://github.com/zixiliuyue/container-provisioner/security/advisories/new) with:
1. A clear description of the vulnerability and affected component/file.
2. Minimal reproduction steps or proof-of-concept.
3. Expected vs. actual security boundary behavior.

Reports are reviewed promptly and remediation details will be coordinated prior to public disclosure.
