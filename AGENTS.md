# AGENTS.md — pinchline Architecture & Production Guidelines

Single source of truth for contributors and autonomous agents working on `pinchline`.

The v0.1 data plane architecture (config schema, request lifecycle, health model, metrics, real-engine measurements, and known limitations) is documented in `docs/architecture.md`. This file owns scope and invariants; that document owns how v0.1 satisfies them.

## 1. Positioning & Philosophy
- **Single Rust Binary:** Ultra-lightweight HTTP reverse proxy for OpenAI-compatible self-hosted inference engines (vLLM, SGLang, llama.cpp).
- **Target Deployment:** Non-Kubernetes GPU fleets (roughly 2-50 GPUs: Docker Compose, systemd, air-gapped appliances). 10,000 concurrent SSE streams on one node is the engineering headroom we test against, not the adoption pitch; fleets that need that scale in production usually run Kubernetes-native stacks.
- **Extreme Operational Simplicity:** Zero mandatory databases, zero external daemons, single configuration file with rock-solid, production-ready defaults.

## 2. Strict Non-Goals
- **NO Multi-Provider Translation:** Pure OpenAI pass-through only; no request/response schema transformations.
- **NO Chat History Database:** Stateless proxying; session persistence belongs in upstream or client layers.
- **NO MCP / Agent Orchestration:** Strictly an L7 data plane gateway; no agent tool executions or loops.
- **NO Hot-Path Semantic Caching:** No embedding generation or vector lookups inside the proxy critical path.

## 3. The 6 Non-Negotiable Enterprise Production Invariants
1. **Immediate Cancellation Propagation:** Streaming is strictly pull-based. If a client disconnects, the upstream GPU request must be aborted immediately once the disconnect is observable; the accepted exception, bytes left after the request body (a hyper limit), is bounded by the proxy deadlines (`docs/architecture.md` §9). Never detach upstream streams into orphaned `tokio::spawn` tasks.
2. **Bounded Memory & Slow-Reader Protection:** All per-connection buffers must be strictly bounded. Unbounded channels (`tokio::sync::mpsc::unbounded_channel`) are banned. Never buffer full SSE streams in RAM. Disconnect stalling slow readers before risking OOM.
3. **True Fail-Open on Optional Components:** Redis, external caches, or telemetry must enforce strict deadlines (<= 15-20ms) with circuit breakers. If degraded or unreachable, immediately fall back to local pass-through without stalling inference. v0.1 ships no optional components; this invariant constrains any that are added later.
4. **Fairness & Load Shedding (Noisy Neighbors):** Protect cluster p99 TTFT with clean backpressure; the proxy, not the engine, owns the queue.
   - **v0.1 scope:** per-upstream in-flight caps, a short bounded per-pool queue with a deadline, and shedding with `503` + `Retry-After` in OpenAI error format. No tenant identity, so no `429`.
   - **v0.2 scope:** client identity from named API keys, and an optional per-client in-flight cap answered with `429` + `Retry-After`. Clients are the products of one organisation and are trusted; they still share the pool queue and the health state, except that where the health check proves generation one client's timed-out requests alone do not eject an upstream (`docs/architecture-v0.2.md` §7.4, §7.5).
   - **Later scope:** tenant isolation, fair queueing, and adaptive concurrency limits to isolate tenants submitting massive context windows.
5. **Hot-Path Minimalism & Panic Discipline:** Selective zero-copy JSON parsing; never deserialize or re-serialize full `messages` arrays on the hot path. Strict header and body limits. Panics follow the Microsoft guidelines (M-PANIC-IS-STOP, M-PANIC-ON-BUG): a runtime condition (client input, configuration, network, upstream) is always a typed error and never a panic; a detected programming error panics with a message that says what went wrong, and the process then drains and exits instead of serving on. Prefer types that make the panic path impossible. `.unwrap()` without a message, `todo!()` and `unimplemented!()` are never used outside test suites. Never log prompts, completions, API keys, or PII.
6. **Zero-Downtime Operations:** Configuration hot-reload (`SIGHUP`) must be validated before atomic swapping. Graceful shutdown (`SIGTERM`) must cleanly drain in-flight SSE streams without abrupt termination.

## 4. Stack & Standards
- **Language / Edition:** Rust 2024 Edition.
- **Networking & Runtime:** `tokio` (multi-threaded async runtime), `hyper` 1.x, `hyper-util`. `tower` middleware is deliberately not used on the data path: its concurrency limit and timeout layers stop at the response head and do not cover streaming bodies.
- **TLS:** `rustls` exclusively (OpenSSL is strictly forbidden). v0.1 serves cleartext HTTP/1.1 only; TLS termination is planned for v0.2.
- **Observability:** Structured JSON logs via `tracing`, Prometheus `/metrics` exposition.
- **Error Handling:** Explicit, typed domain errors using `thiserror`.
- **No plan or design references:** outside the project documents, never cite the design, the plan or the guidelines (`§6.3`, `A17`, `M9`, `M-YIELD-POINTS`, `invariant 4`, `AGENTS.md`): state the reason or name the behaviour instead. External public standards (`RFC 9110 §8.6`) are encouraged.
- **Comments:** Write them as a senior Rust engineer writing an open-source crate (`tokio`, `hyper`, `ripgrep`): self-contained plain English saying *why*, never *what*. Names and types carry the what; a comment records a constraint, an invariant, a non-obvious choice, a memory ordering, a drop-order requirement, or a library/kernel trap.
  - **End-state, not journey.** Document how the code works today—no refactoring essays, history/author notes, commented-out code, or `TODO` without a concrete reason. Fix comments in the same change as the code they describe.
  - **Rustdoc style.** `///` states the contract in one short first sentence (one line, ~15 words max), with details, `# Errors`, `# Panics`, and `# Safety` in later paragraphs. Keep `pub` docs concise (required by `missing_docs`); omit trivial `///` on short private helpers and getters.

## 5. Mandatory Verification Commands
Every change must pass all four checks cleanly with zero warnings:
```bash
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps
```

CI (`.github/workflows/ci.yml`) also runs checks these commands do not cover: `cargo deny check`, `cargo +nightly udeps`, the lints of the fuzz targets (`fuzz/README.md`) and a `cargo check` on the MSRV (`rust-version` in `Cargo.toml`), which is older than the pinned toolchain. An API stabilised after the MSRV passes locally and fails in CI; check any dependency or newer-API change against these jobs.

**Platforms:** the proxy targets Linux, and macOS is supported for development. Windows is not a target. On Windows, build and run every command inside WSL, never in the native shell: the socket tests rely on Linux and macOS TCP behaviour. Do not add Windows-specific code or `cfg(windows)` workarounds.

`cfg(target_os = "linux")` code is not even compiled on macOS. Before committing a change to it, run clippy and the affected tests in a Linux container (for example with colima) on the toolchain of `rust-toolchain.toml`; if that was not possible, report the Linux code as not verified.
