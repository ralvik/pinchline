# Pinchline

A single-binary HTTP reverse proxy for OpenAI-compatible self-hosted inference engines (`vLLM`, `SGLang`, `llama.cpp`), built for GPU fleets that do not run Kubernetes. The static Linux `x86_64` binary is about 3.5 MB.

[![CI](https://github.com/ralvik/pinchline/actions/workflows/ci.yml/badge.svg)](https://github.com/ralvik/pinchline/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/ralvik/pinchline)](https://github.com/ralvik/pinchline/releases)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](LICENSE)

> **Status: v0.1.0.** Ships the cleartext HTTP/1.1 data plane, measured up to 10,000 concurrent SSE streams on Linux and verified against `llama.cpp`, `vLLM`, and `SGLang` (models up to 0.5B parameters). Downstream TLS and named client API keys are next in `v0.2`.

## Why it exists

General-purpose proxies handle SSE well but know nothing about inference. `pinchline` adds the handful of behaviors an LLM backend needs, with production defaults and one small config file:

- **Byte-exact pass-through.** Requests and responses are forwarded untouched, so engine-specific parameters work without proxy support.
- **Routing by `model`.** Reads `model` and `stream` from the JSON body (without deserializing `messages`) and routes to a named pool.
- **The proxy owns the queue.** Per-upstream in-flight caps, a short bounded queue, and `503` + `Retry-After` in OpenAI error format instead of letting the engine queue without limit.
- **LLM-specific timeouts.** Separate connect, TTFT, inter-token idle, and non-streaming total deadlines.
- **Immediate cancellation.** A client disconnect resets the upstream connection immediately so the GPU stops generating (known `hyper` trailing-bytes limit documented in [`docs/architecture.md`](docs/architecture.md#92-known-limitations-accepted-for-v01)). Stalled readers are evicted.
- **Health means generating.** When `VLLM::EngineCore` is frozen with `SIGSTOP`, `/health` still answers `200 OK` in `4 ms`. `pinchline` tracks real token progress and probes idle engines with a one-token canary, removing hung engines without ejecting busy ones that are still generating.
- **Flat memory & zero-downtime ops.** Every per-connection buffer is bounded, buffered request bodies share one global budget, config reloads validate atomically on `SIGHUP`, `SIGTERM` drains in-flight streams, and `/metrics` exposes Prometheus telemetry.

### Where it fits

| You have | Use |
| --- | --- |
| 2–50 GPUs on Docker Compose, systemd, or an air-gapped appliance | `pinchline` |
| Large-scale vLLM-only clusters (P/D disaggregation, KV-aware routing) | `vllm-project/router` / `llm-d` |
| Kubernetes | `llm-d` / Gateway API Inference Extension |
| A need for virtual keys, budgets, or cloud-provider fallback | LiteLLM, Bifrost |
| A single engine and only need TLS | Caddy or NGINX |

## Quickstart (2 minutes)

### Option A: No-GPU demo (see it work on your laptop)

Run two local mock inference engines behind the real `pinchline` binary and watch slow prefill + SSE keep-alive filtering, `SIGSTOP` hang detection and recovery, immediate client abort cancellation, and slow-reader eviction. It needs Linux or macOS, Rust (via `rustup`), `python3`, and `curl`; no Docker:

```bash
git clone https://github.com/ralvik/pinchline && cd pinchline
./deploy/chaos-in-a-box/run.sh
```

### Option B: Run against your engines

Write a minimal `config.toml`:

```toml
listen_addr  = "0.0.0.0:8000"
admin_addr   = "127.0.0.1:9090"   # in Docker: "0.0.0.0:9090"
default_pool = "chat"

[pools.chat]
models        = ["meta-llama/Llama-3.3-70B-Instruct"]
upstreams     = ["http://127.0.0.1:8001", "http://127.0.0.1:8002"]   # in Docker: not 127.0.0.1, see below
max_in_flight = 64   # per upstream; must not exceed the engine's real parallelism
```

Then download a static Linux binary (`x86_64` / `aarch64`) from [GitHub Releases](https://github.com/ralvik/pinchline/releases) and run:

```bash
pinchline --check-config config.toml
pinchline --config config.toml
```

Or use Docker:

```bash
docker run --rm -p 8000:8000 -p 127.0.0.1:9090:9090 \
  --ulimit nofile=20256:65536 \
  --stop-timeout 32 \
  -v "$PWD/config.toml:/etc/pinchline/config.toml:ro" \
  ghcr.io/ralvik/pinchline:0.1.0
```

> **Docker bridge note:** When publishing ports with `-p 127.0.0.1:9090:9090` (or via `deploy/docker-compose.yml`), set `admin_addr = "0.0.0.0:9090"` inside the mounted `config.toml` so Docker can forward host loopback traffic into the container (the `-p 127.0.0.1:...` flag keeps the host port loopback-only). Point `upstreams` at container-reachable addresses instead of `127.0.0.1`.

Everything else has a built-in default. Only paths under `/v1/` are relayed unless `allowed_path_prefixes` says otherwise. See [`config.example.toml`](config.example.toml) for every option.

Send a test request:

```bash
curl http://127.0.0.1:8000/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -d '{"model":"meta-llama/Llama-3.3-70B-Instruct","stream":true,"messages":[{"role":"user","content":"Hello"}]}'
```

Ready-to-use deployment files live in [`deploy/`](deploy/):

- [`deploy/docker-compose.yml`](deploy/docker-compose.yml) — Compose service with `nofile`, `stop_grace_period`, and read-only root
- [`deploy/pinchline.service`](deploy/pinchline.service) — hardened `systemd` unit with `SIGHUP` reload and drain timeout
- [`deploy/grafana-dashboard.json`](deploy/grafana-dashboard.json) — lightweight 6-panel Prometheus dashboard
- [`deploy/chaos-in-a-box/`](deploy/chaos-in-a-box/) — self-contained no-GPU demo

## Measured on Real Engines

Measured on Linux against `llama.cpp`, `vLLM 0.35.0`, and `SGLang 1.0.0` (models up to 0.5B parameters), plus 10,000-stream loopback soak testing:

| Measurement | Result |
| --- | --- |
| Memory per healthy SSE stream (10,000 streams, Linux) | **54 KiB RSS** (549 MiB total process RSS) |
| Memory per fully stalled stream (10,000 streams, before eviction) | **170 KiB RSS** + ~304 KiB kernel socket buffers |
| Slot release after client abort (SSE) | `vLLM` **42.3 ms** · `llama.cpp` **48.2 ms** · `SGLang` **62.1 ms** |
| `VLLM::EngineCore` paused with `SIGSTOP` | `/health` stays **`200` (4 ms)** · canary fails at **5.08 s** |
| Health check on an RTX 5060 GPU (all three engines) | **0** false ejections (150 s saturated streaming, 30k-token prefills) · suspended engine ejected in **~35–45 s** |
| SSE keep-alive pings (`:\n\n`, `: keep-alive\n\n`) | Held before first data chunk; never reset TTFT |
| Early `401` on 2–8 MiB `POST` bodies | **15/15** relayed cleanly on all three engines |

Full details, test conditions, and accepted limitations are in [`docs/architecture.md`](docs/architecture.md#9-real-engine-verification-and-known-limitations).

## Scope & Roadmap

- **`v0.1` (shipped):** cleartext HTTP/1.1 pass-through, `model`-to-pool routing, in-flight caps with bounded queues, LLM-specific timeouts, slow-reader eviction, lingering close for early replies, progress-aware health + one-token canary, Prometheus `/metrics`, JSON access logs, validated `SIGHUP` reload, graceful `SIGTERM` drain.
- **`v0.2` (planned — [`docs/architecture-v0.2.md`](docs/architecture-v0.2.md)):**
  - Downstream TLS (`tokio-rustls`) with `SIGHUP` certificate reload and HTTPS upstreams
  - Named client API keys (SHA-256 digests in config) and optional per-client in-flight cap (`429` + `Retry-After`)
  - Engine-agnostic KV/prefix affinity (measurement spike first, with explicit go/no-go criteria)
  - Zero-drop executable replacement via `SO_REUSEPORT`
- **Never:** multi-provider translation, request/response rewriting, chat history storage, semantic caching, agent/MCP orchestration, plugins.

## Operations & Production Notes

### Running it

- **Restart on failure** (`systemd` `Restart=on-failure`, Compose `restart: unless-stopped`): after a panic the proxy drains and exits with code `1`, expecting the supervisor to restart it. Exit codes: `0` clean exit (including `SIGTERM`/`SIGINT` drain), `1` config/runtime failure, panic, or repeated signal, `2` CLI usage error.
- **Allow at least `timeouts.drain` + 2 s to stop** (`TimeoutStopSec`, `stop_grace_period`, `docker stop -t`): `32 s` by default. Docker's default `10 s` kills the proxy mid-drain.
- **Open files:** plan for `2 × max_connections + 256` (`20256` by default; `LimitNOFILE=65536` in the example `systemd` unit).
- **Memory:** plan for ~55 KiB per healthy stream, and ~170 KiB RSS + ~300 KiB kernel socket buffers per fully stalled stream until eviction. Container memory limits count kernel socket buffers too.
- **Keep `max_in_flight` within the engine's real parallelism** (`vLLM --max-num-seqs`, `llama.cpp --parallel`). Setting it higher lets requests queue invisibly inside the engine while proxy timeouts and health canaries run.

### Trust and exposure

- **Callers are trusted in `v0.1`.** There is no authentication or per-caller quota yet; connection caps, body budget, pool queues, and upstream health are shared.
- **One caller's failures can affect others.** Three consecutive failures (including timeouts) on an upstream with no progress for 3 s eject it; waiting requests receive `503 upstream_ejected` when another healthy upstream exists and the third failure is not a `5xx` head.
- **The admin listener has no authentication.** Bind `admin_addr` to loopback (`127.0.0.1:9090`) or a private management interface, never a public address.
- **`X-Conversation-Id` is stripped** from every request because `llama.cpp` ignores client disconnects and creates unauthenticated resumable-stream sessions when it is present.

### Logs and slow clients

- **Log lines drop rather than stall inference.** When stdout is blocked or slow, lines that find the queue full are dropped and counted in `pinchline_log_lines_dropped_total`.
- **Slow readers are disconnected.** While writes are blocked, a client must accept 32 KiB every `timeouts.client_write_stall` (`15 s`, nominally ~2 KiB/s; measured Linux bands ~3–12 KiB/s depending on buffering).

## Building from Source & CPU Tuning

```bash
cargo build --release --locked
```

Release builds target the architecture's baseline CPU so one binary runs across heterogeneous hosts and virtual machines. If every CPU in your fleet supports a newer instruction set:

```bash
RUSTFLAGS="-C target-cpu=x86-64-v3" cargo build --release --locked
```

Only use `target-cpu=native` if the binary never leaves the build machine. Expect modest gains, as the proxy is I/O-bound.

## Platforms

Linux is the production target (verified in CI on `ubuntu-latest`). macOS is supported for local development. Windows is not supported (use WSL for local builds and socket tests).

## Contributing & Security

```bash
./scripts/verify-rust.sh    # fmt, clippy -D warnings, cargo test, cargo doc -D warnings
```

- [`CONTRIBUTING.md`](CONTRIBUTING.md) — checks, lint rationale, module map, and data-plane rules
- [`SECURITY.md`](SECURITY.md) — private vulnerability reporting and `v0.1` trust boundary
- [`docs/architecture.md`](docs/architecture.md) — shipped architecture, contracts, and known limitations
- [`AGENTS.md`](AGENTS.md) — scope, non-goals, and the six production invariants

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
