# Contributing to pinchline

Thank you for contributing to `pinchline`. Scope, non-goals, and the six production invariants live in [`AGENTS.md`](AGENTS.md); the shipped system design lives in [`docs/architecture.md`](docs/architecture.md).

## Before You Start

- Keep changes focused and minimal.
- `pinchline` is a single binary crate with no Cargo feature flags for runtime behavior; runtime options belong in TOML configuration.
- Linux is the production target; macOS is supported for local development. Windows is not supported (use WSL if developing on Windows).
- If you modify `#[cfg(target_os = "linux")]` code on macOS, verify clippy and the affected tests in a Linux container before submitting.

## Verification Command

Every pull request must pass the local verification gate with zero warnings:

```bash
./scripts/verify-rust.sh
```

This runs:

1. `cargo fmt --check`
2. `cargo clippy --all-targets --all-features -- -D warnings`
3. `cargo test`
4. `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps`

CI (`.github/workflows/ci.yml`) additionally runs:

- `cargo deny check` (advisories, licenses, bans, sources)
- `cargo +nightly udeps --all-targets --all-features` (unused dependencies)
- `cargo check --all-targets --all-features --locked` against the MSRV (`rust-version` in `Cargo.toml`)
- `cargo fmt --check` and `cargo clippy -- -D warnings` for the fuzz workspace (`fuzz/`) under `RUSTFLAGS="--cfg fuzzing"`

## Why the Lints and Dependency Bans Are Strict

- **Panic discipline:** `unsafe_code = "deny"`, `unwrap_used = "deny"`, `todo = "deny"`, and `unimplemented = "deny"` enforce that runtime conditions (client input, config, network, upstream errors) always return typed `thiserror` errors. A panic represents a programming bug and drains/exits the process.
- **No OpenSSL / `native-tls`:** TLS uses `rustls` exclusively to keep static builds portable and the dependency surface small.
- **No `tower` or `reqwest` on the data path:** `tower`'s concurrency-limit and timeout layers stop at the response head and do not cover streaming SSE bodies. `reqwest` would move upstream connections out of the request's own task, weakening synchronous cancellation on client disconnect.
- **No unbounded channels:** banned in `clippy.toml` to keep per-connection memory strictly bounded.
- **No `anyhow` / external metrics / Redis crates:** domain errors are explicit `thiserror` enums, metrics are hand-rolled atomics owned by the state objects they describe, and `v0.1` has no optional external daemons.

## Module Map (`src/`)

| Path | Responsibility |
| --- | --- |
| `main.rs` | CLI parsing, log writer startup, panic hook, runtime setup, signal supervision, exit codes |
| `lib.rs` | Process startup sequence, `SIGHUP` reload loop, `RunError`, panic hook installer |
| `config/` | TOML parsing and strict validation into typed configuration |
| `reply.rs` | Proxy-generated OpenAI JSON error responses, `Retry-After` rotation, SSE error frames |
| `state.rs`, `state/` | Shared runtime state, atomic config snapshot swap, reload reconciliation, body budget, lookup limit, drain phase |
| `server.rs` | Data and admin TCP listeners, accept loop, per-connection HTTP/1.1 setup, graceful drain |
| `io.rs`, `io/` | Socket tuning, abortive/graceful upstream close wrapper, downstream slow-reader stall wrapper, lingering close |
| `proxy.rs` | End-to-end request pipeline (routing, buffering, admission, connect retry, dispatch, header hold) |
| `body.rs` | Bounded request-body accumulator with global byte budget |
| `probe.rs` | Selective zero-copy JSON probe for `model` and `stream` |
| `pool.rs`, `pool/` | Admission, least-in-flight selection, bounded queue, health state machine, RAII guards |
| `health.rs` | Background active health-check loop (`generate`, `http`, `off`) |
| `upstream.rs` | Upstream connect, HTTP/1.1 handshake, and in-task request dispatch |
| `stream.rs`, `stream/` | Pull-based `ProxyBody`, SSE classification, keep-alive comment tracker, idle/total deadlines |
| `metrics.rs`, `metrics/` | Atomic counters/histograms and Prometheus text exposition |
| `log.rs` | Bounded in-memory log queue and dedicated writer thread |

## Data Plane (Hot-Path) Guidelines

When modifying routing, streaming, buffering, admission, health, or telemetry code:

1. **Pull-based streaming, zero detached tasks.** Do not add channels or `tokio::spawn` tasks between upstream and downstream. The upstream connection driver is polled inside the request's own task so dropping the response body closes the upstream socket synchronously.
2. **Never hold synchronous locks across `.await`.** Avoid `std::sync::Mutex` or `std::sync::RwLock` across await points. Prefer atomics and immutable snapshots (`ArcSwap`); keep any lock critical sections minimal.
3. **Cancellation-safe `tokio::select!`.** Dropping any unselected branch must never lose SSE tokens, leak slots/permits/budget reservations, or leave shared state inconsistent. Every resource must be owned by an RAII guard.
4. **No blocking work on async workers.** Offload synchronous DNS lookups and large JSON probes (`> 64 KiB`) to `tokio::task::spawn_blocking` under bounded permits. Never block worker threads on stdout/stderr writes.
5. **Bounded buffers and selective parsing.** Never buffer full SSE streams or deserialize full `messages` arrays. Never reserve budget from an untrusted `Content-Length` header. Keep per-connection buffers bounded and forward chunks with `bytes::Bytes`.
6. **Zero PII or secret leaks.** Never log headers, request/response bodies, prompts, completions, API keys, or runtime-formatted panic payloads.
7. **Comments explain *why*, not *what*.** Keep comments self-contained and describe constraints, invariants, drop order, or kernel/library traps in plain English. Do not cite internal milestone or design document labels in source comments.

## Chaos & Resilience Tests

Run the automated resilience suite after changing streaming, slow-reader eviction, body buffering, or health-check code:

```bash
cargo test --test chaos --test chaos_slow_reader --test chaos_rss --test chaos_zombie -- --nocapture
```

Some socket tests rely on Linux kernel behavior and are guarded with `#[cfg(target_os = "linux")]`. For large-scale memory/FD measurements and real-engine checks, see `scripts/soak.sh` and `scripts/real-engine-check.sh`.

## License

By contributing, you agree that your contributions will be licensed under the [Apache License, Version 2.0](LICENSE).
