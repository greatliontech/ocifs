# Security Policy

## Reporting a Vulnerability

If you discover a security vulnerability in `ocifs` or `ocifs/mount` — especially issues involving:

- Path traversal, symlink escape, or whiteout/hardlink confusion during layer unification (`internal/layer`) or filesystem export (`internal/export`)
- Bypass of the verification seam (`WithVerifier`), signature carrier bounds (`MaxCarrierBytes`), or content-CAS integrity checking (`ExportVerified`, `ErrIntegrity`)
- Credential leakage, environment isolation (`WithGetenv`), or credential-helper subprocess handling (`authn.go`)
- Privilege escalation or metadata smuggling across writable upper xattrs, stand-ins, or FUSE/FSKit/ProjFS projections
- Untrusted or corrupted bookkeeping record decoding (`internal/store`) causing panics or unbounded memory allocation

please report it privately via **GitHub Security Advisories** ("Report a vulnerability" in the repository's Security tab) rather than opening a public issue.

Please include:

- A clear description of the issue and its security impact
- Minimal reproduction steps, a Go test, or a fuzz corpus input
- Affected version or commit SHA, OS, and Go version

We will acknowledge receipt promptly, coordinate a fix and regression test, and credit reporters if desired once the fix is released.

## Supported Versions

During pre-`v1.0` development (`v0.x`), security fixes are applied to the `main` branch and released in the next `v0.x` tag.
