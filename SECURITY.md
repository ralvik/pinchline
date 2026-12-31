# Security Policy

## Supported Versions

| Version | Supported |
| --- | --- |
| `0.1.x` | Yes |

Security fixes are released as patch versions on the latest minor branch.

## Reporting a Vulnerability

Please **do not** open a public GitHub issue for security vulnerabilities.

Instead, report vulnerabilities through **GitHub Private Vulnerability Reporting** in this repository (`Security` tab → `Report a vulnerability`).

Include as much detail as possible:

- Affected version and operating system / kernel
- Minimal configuration (with secrets redacted)
- Steps to reproduce or a proof of concept
- Observed impact

We aim to acknowledge reports within **72 hours** and provide an initial assessment and fix plan within **7 days**. We will coordinate disclosure timing with you once a patch is available.

## Scope & v0.1 Security Boundary

`v0.1` is intentionally designed for trusted internal networks (see [`README.md`](README.md) and [`docs/architecture.md`](docs/architecture.md)):

- **No downstream TLS or client authentication in `v0.1`.** Downstream TLS (`rustls`), HTTPS upstreams, and named client API keys are planned for `v0.2`. Terminate TLS in front of the proxy if traffic crosses untrusted networks.
- **Unauthenticated admin listener.** When `admin_addr` is configured, `/metrics`, `/healthz`, and `/readyz` have no authentication. Bind it strictly to loopback (`127.0.0.1:9090`) or a private management interface.
- **Engine API keys** are referenced only by environment variable name (`api_key_env`) and never appear in logs, error messages, or configuration `Debug` output.
- **Path allowlist** defaults to `["/v1/"]` so engine-internal endpoints (`/metrics`, `/health`, `/slots`) are not exposed accidentally.
- **`X-Conversation-Id`** is stripped from every forwarded request.
- **Prompts, completions, headers, and API keys** are never logged.
