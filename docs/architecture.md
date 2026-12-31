# pinchline Architecture (v0.1)

**Status:** Shipped in `v0.1.0`.
**Authority:** `AGENTS.md` owns scope and the six production invariants. This document describes what `v0.1` ships and the structural decisions that enforce those invariants. Planned `v0.2` changes are tracked as a delta in [`docs/architecture-v0.2.md`](architecture-v0.2.md).

---

## 1. Scope

### 1.1 What v0.1 is

`pinchline` is a single-binary HTTP/1.1 reverse proxy for OpenAI-compatible self-hosted inference engines (`vLLM`, `SGLang`, `llama.cpp`) on non-Kubernetes hosts. It does five things:

1. **Byte-exact pass-through** of requests and responses across allowed paths, preserving engine-specific parameters untouched.
2. **Model-aware routing**: reads `model` (and `stream`) from the JSON request body without deserializing `messages` and routes to a named pool.
3. **Proxy-owned backpressure**: per-upstream in-flight caps, a short bounded per-pool queue, and clean `503` + `Retry-After` shedding in OpenAI error format.
4. **LLM-specific deadlines and slow-reader eviction**: separate connect, time-to-first-token (TTFT), inter-token idle, non-streaming total, and client write-stall timeouts.
5. **Correct lifecycle**: immediate cancellation propagation on client disconnect (bounded exception noted in §9), validated hot reload on `SIGHUP`, graceful drain on `SIGTERM`/`SIGINT`, and Prometheus observability.

### 1.2 Realistic positioning

The target deployment is a fleet of roughly 2–50 GPUs running without Kubernetes (Docker Compose, systemd, air-gapped appliances). Such a fleet typically serves hundreds to a few thousand concurrent streams. **10,000 concurrent SSE streams on one node is the engineering headroom we test against**, not the adoption pitch; fleets operating at that scale in production generally run Kubernetes-native stacks such as `llm-d` or Gateway API Inference Extension.

### 1.3 Non-goals

Out of `v0.1` (candidates for `v0.2+`):

- Downstream TLS and HTTPS upstreams (`v0.2`, via `rustls`).
- Client API keys, authentication, per-client caps, and `429` (`v0.2`).
- Zero-drop executable replacement via `SO_REUSEPORT` (`v0.2`).
- Engine-agnostic KV/prefix affinity routing (measurement spike planned for `v0.2`).
- Fair queueing, adaptive concurrency limits, and opt-in upstream keep-alive.

Permanent non-goals:

- Multi-provider schema translation or request/response rewriting (model aliases, injected fields, synthesized `/v1/models`).
- Chat history databases or stateful sessions.
- Hot-path semantic caching, MCP / agent orchestration, WebSocket/Realtime API, gRPC, service discovery, plugins.

---

## 2. Architectural Decisions

| Decision | Choice | Rationale |
| --- | --- | --- |
| HTTP stack | `hyper` 1.x + `hyper-util`, no `tower` on the data path | `tower`'s concurrency-limit and timeout layers end at the response head and do not cover streaming SSE bodies. Plain `async fn` + `service_fn` owns the full stream lifecycle. |
| Downstream protocol | Cleartext HTTP/1.1 only | One active request per connection makes slow-reader detection a per-socket property. |
| Pull-based streaming | Custom `http_body::Body` with no channels and no per-stream spawned tasks | Dropping the response body drops the upstream socket synchronously in the same poll. |
| Upstream connections | One fresh TCP connection per request (`Connection: close`), driven in the request's own task | Eliminates the keep-alive reuse race on non-idempotent `POST` requests (engines close idle connections after ~5 s) and guarantees teardown by ownership rather than background tasks. |
| Request body buffering | Always buffered up to `max_body_bytes`, charged against a single global byte budget | Enables `model` probing and connect-failure retry while bounding total memory independently of connection count. |
| Body probing | Derived borrowed `serde_json` struct, never a hand-rolled JSON scanner | Avoids parser differentials while leaving the original `Bytes` payload untouched. |
| Slow-reader protection | I/O wrapper around the downstream socket, not inside the response body | `hyper` stops polling the response body when socket writes block, so timers inside the body cannot fire. |
| Hot reload | Atomic swap of an immutable snapshot, reconciling long-lived pool/upstream state by identity | Preserves active in-flight counters, health history, and metrics across `SIGHUP`. |
| Admin listener | Separate optional listener for `/metrics`, `/healthz`, `/readyz` | Keeps the data port strictly for proxied traffic, since engines expose their own `/metrics` and `/health`. |
| Health model | Evidence of generation (real `2xx` data progress + 1-token canary) | Engines continue returning `200` on `/health` while GPU generation is hung. |
| Path allowlist | Default `["/v1/"]` | Prevents accidentally exposing unauthenticated engine-internal endpoints (`/metrics`, `/health`, `/slots`). |
| Light requests | Bodyless `GET`/`HEAD`/`OPTIONS` bypass generation slots and queues | Prevents `/v1/models` and CORS preflights from consuming generation capacity or being shed under saturation. |
| Log delivery | Bounded in-memory queue feeding a dedicated writer thread | A blocked or slow stdout drops and counts log lines instead of stalling inference workers. |

---

## 3. Configuration and Routing

### 3.1 Schema

Only `listen_addr` and one pool (with `max_in_flight`) are required; everything else has a built-in default. See [`config.example.toml`](../config.example.toml) for the annotated full schema.

```toml
listen_addr  = "0.0.0.0:8000"
default_pool = "chat"

[pools.chat]
models        = ["meta-llama/Llama-3.3-70B-Instruct"]
upstreams     = ["http://127.0.0.1:8001", "http://127.0.0.1:8002"]
max_in_flight = 64
```

Key defaults:

- `allowed_path_prefixes = ["/v1/"]` (`["/"]` relays every path).
- `max_queue_depth = 32`, `queue_timeout = "2s"`.
- `limits.max_connections = 10000`, `limits.max_header_bytes = 16384`, `limits.max_body_bytes = 10_485_760` (10 MiB), `limits.global_body_budget_bytes = 268_435_456` (256 MiB).
- `health_check.mode = "generate"`, `interval = "10s"`, `timeout = "5s"`, `http_path = "/health"`.
- `admin_addr`: omitted (disabled) unless configured; bind to loopback or a private interface because it has no authentication.

Durations use `<integer><ms|s|m>` (capped at 24 h to avoid deadline overflow). Sizes are integer bytes. Validate any file offline with `pinchline --check-config <path>`.

### 3.2 Validation rules

All configuration structs reject unknown fields (`deny_unknown_fields`). Validation checks:

- At least one pool; `default_pool` (if set) references an existing pool. Pool names match `[a-z0-9_-]{1,32}` and cannot be `-` (reserved for unrouted metrics).
- Model names are non-empty and unique across all pools.
- Upstream URLs are origin-only `http://host[:port]` with no path, trailing slash, query, fragment, or credentials. IPv4 literals must be strict dotted-decimal (no leading zeros), IPv6 literals bracketed without zone IDs, and identities are normalized to lowercase `host:port`. Each upstream appears at most once across all pools.
- `max_in_flight >= 1` (required, no default, because it must not exceed the engine's real parallelism), `max_connections >= 1`, `max_body_bytes >= 1`, `max_body_bytes <= global_body_budget_bytes`.
- `max_header_bytes` is between `8192` (`hyper`'s minimum) and `1 MiB`.
- `admin_addr` does not collide with `listen_addr`.
- `health_check.timeout <= health_check.interval`. `http_path` and `canary_path` start with `/`, contain only visible ASCII without `#`. `canary_body` requires `canary_path`, must be valid JSON, and is at most 4 KiB.
- `api_key_env` names an environment variable (never a raw key in TOML). It must be set, non-empty, free of leading or trailing whitespace, and a valid HTTP header value. The only such key in `v0.1` is `health_check.api_key_env` (global, with a per-pool override): the proxy sends its value as `Authorization: Bearer <value>` on health checks and never on forwarded requests (§4.1). Rotating it requires a restart.
- A pool in `generate` mode with no `models` and no custom canary degrades to `http` with a startup warning.

### 3.3 Reloadability (`SIGHUP`)

| Field | Behavior on `SIGHUP` |
| --- | --- |
| `listen_addr`, `admin_addr`, `limits.max_connections`, `limits.global_body_budget_bytes` | Not reloadable. Any change rejects the entire reload; the previous config stays active. |
| Moving an upstream to a different pool while it still has in-flight or light requests | Rejects the entire reload. Remove it, let it drain, then add it to the new pool. |
| `client_idle`, `client_write_stall`, `max_header_bytes`, socket options | Applied to new connections accepted after the reload. |
| Everything else | Swapped atomically. New requests use the new snapshot; in-flight requests finish on the snapshot they started with. |

A reload can change which variable `health_check.api_key_env` names, but every value comes from the environment the process started with: a new value, or a variable added after start, needs a restart.

### 3.4 Routing rules

Applied in order:

1. **Request target:** only origin-form targets (`/path[?query]`) are accepted. `CONNECT`, `OPTIONS *`, and absolute-form targets receive `400 unsupported_request`.
2. **Path hygiene:** rejects `.` or `..` segments, empty segments (`//`, though a trailing `/` is allowed), backslashes, and percent-encoded `%2e`, `%2f`, `%5c`, `%00` (case-insensitive) with `400 invalid_path`. This avoids path-decoding differentials with ASGI engines such as `vLLM` and `SGLang`.
3. **Allowlist:** raw path must match an entry of `allowed_path_prefixes` at a segment boundary (else `404 path_not_allowed`).
4. **Light requests:** `GET`, `HEAD`, or `OPTIONS` with no `Transfer-Encoding` and no positive `Content-Length` go to `default_pool` (`404 no_route` if unset). They bypass generation slots and queues, use a separate cap of 32 concurrent light requests per upstream, have a fixed 10 s total deadline, retry connect failure once, and do not count as evidence of generation.
5. **Probed requests:** all other requests have their body buffered and (unless empty or `multipart/*`) probed for top-level `model` and `stream`. Invalid JSON on a JSON `Content-Type` returns `400 invalid_json`; non-JSON media types are simply treated as not probed.
6. **Pool lookup:** a listed `model` routes to its pool; missing, unknown, or unprobed requests route to `default_pool` (else `404 model_not_found` or `404 no_route`).
7. **Verbatim forwarding:** path, query, and body are forwarded untouched to the chosen upstream.

---

## 4. Request Lifecycle and Upstream Forwarding

```text
client                    pinchline (one task per connection)               upstream
  │
  │ TCP connect ────────► accept loop (ConnPermit, socket tuning, StallTimeoutIo)
  │ request head ───────► [A] HEAD (client_idle; target/path/allowlist/Content-Length)
  │ request body ───────► [B] BUFFER (request_body; global BodyBudget reservation)
  │                       [C] PROBE + ROUTE (model, stream -> pool)
  │                       [D] ADMIT (queue_timeout; per-upstream Slot or bounded queue)
  │                       [E] CONNECT (connect timeout; retry once on another upstream) ──►│
  │                       [F] DISPATCH (head deadline starts; write head + body) ─────────►│
  │                       [G] AWAIT HEAD (ttft | request_total | 10s light) ◄─────────────│
  │                       [H] HOLD (200 text/event-stream: wait for first data chunk) ◄───│
  │ ◄── response head ─── [I] RELAY (pull-based ProxyBody; 1 chunk at a time) ◄───────────│
  │ ◄── chunks (intact)   inter_token_idle (SSE) | request_total (other) | client_write_stall
  │                       [J] END (drop upstream socket, release Slot, record metrics/log)
```

**Cancellation by ownership.** If the client disconnects, `hyper` drops the connection future, which drops every RAII guard (upstream socket, `Slot`, queue reservation, body reservation, `ConnPermit`) in reverse acquisition order. No background task is detached.

### 4.1 Header and framing rules

- Hop-by-hop headers (`Connection`, `Keep-Alive`, `Proxy-Connection`, `Proxy-Authenticate`, `Proxy-Authorization`, `TE`, `Trailer`, `Transfer-Encoding`, `Upgrade`, and headers named in `Connection`), `Expect`, and every occurrence of `X-Conversation-Id` are stripped from requests.
- `X-Conversation-Id` is stripped unconditionally because `llama.cpp` matches it case-insensitively and ignores client disconnects/`RST` until generation finishes when it is present, while also keying an unauthenticated resumable-stream session by its value.
- `Host` is set to the upstream authority, `Connection: close` is set, and `Content-Length` matches the buffered body. The client's `Authorization` passes through untouched and is never logged; `health_check.api_key_env` neither sets nor replaces it, so an engine that requires a key needs the client to send it.
- Only `chunked` transfer coding is accepted on either side; other transfer codings return `400` (request) or `502` (upstream response).
- Responses normalize HTTP version to `HTTP/1.1`, strip `Content-Length` if `Transfer-Encoding` is also present (RFC 9112 §6.3), collapse duplicate identical `Content-Length` values (RFC 9110 §8.6), and reject unsolicited `101 Switching Protocols` as `502 upstream_error`.
- Upstream `4xx`/`5xx` responses are relayed verbatim. No `X-Forwarded-*` headers are added in `v0.1`.

### 4.2 Upstream close semantics and DNS

- **Normal completion:** once the full upstream response is received, the socket closes gracefully (`FIN`).
- **Anything abnormal** (client abort, timeout, ejection, shutdown, incomplete health check): the proxy closes the socket with zero linger (`RST`) so the engine unambiguously cancels generation without leaving `TIME_WAIT` entries on the proxy.
- **Early upstream response deferral:** if an upstream answers early (for example `401` or `413` before reading a large body) and resets the socket, the proxy defers peer-closed write errors so `hyper` finishes draining its write queue and reads the response still buffered in the kernel. On Linux this relays early responses reliably (verified on `llama.cpp`, `vLLM`, and `SGLang`).
- **Ephemeral ports trade-off:** one TCP connection per request means the active closer holds `TIME_WAIT` for 60 s on Linux. Because the proxy must be assumed to close first on normal completions, exhaustion starts around ~470 RPS per upstream with default Linux port ranges. High-RPS unary workloads should widen `net.ipv4.ip_local_port_range`, enable `net.ipv4.tcp_tw_reuse = 1`, or spread traffic across more upstream addresses.
- **DNS:** resolved on every connection attempt via `getaddrinfo` on the blocking pool (bounded to 16 concurrent lookups) so Docker Compose DNS changes take effect immediately. All resolved addresses are tried in order within one attempt before recording a failure.

### 4.3 Lingering close for early answers

When the proxy replies before reading the full request body (head rejections, `413`, budget `503`, `408`, `400 invalid_body`), closing the socket immediately sends a TCP `RST` while the client may still be writing. Clients such as Python's `http.client` or NGINX in front of the proxy can then report a network error or `502` instead of the proxy's status.

After flushing the answer and sending `FIN`, the proxy reads and discards unread request bytes (RFC 9112 §9.6) until the client closes, bounded by fixed constants:

- Total time: **5 s**
- Time without a byte: **1 s**
- Bytes discarded: **64 MiB**
- Stack scratch buffer: **16 KiB** (max 8 reads / 128 KiB per poll before yielding)

---

## 5. Streaming and Memory Model

### 5.1 Pull-based streaming and SSE keep-alive filtering

- Responses are classified as **SSE** only when status is `200` and `Content-Type` is `text/event-stream` (ignoring case and parameters) on a non-light, non-`HEAD` request.
- During the header hold, the proxy holds the response head until the first **data** chunk arrives, discarding SSE comment/blank keep-alive chunks (`:` lines, such as `llama.cpp`'s `:\n\n` or `vLLM`'s `: keep-alive\n\n`). A three-state line tracker handles comments split across TCP chunks or coalesced with data.
- Keep-alive chunks never release the header hold, never record TTFT, never reset `ttft` or `inter_token_idle`, and never count as upstream progress.
- Compressed responses (`Content-Encoding` other than `identity`) bypass comment scanning and mid-stream error frame injection.
- Mid-stream idle timeouts use **lazy timer re-arming** (one timer wheel operation per idle period, not per token). A chunk that is ready wins over a timer that fired in the same poll, except that non-SSE responses cut ready non-final chunks once `request_total` (or the 10 s light limit) has elapsed.

### 5.2 Slow readers and dead clients

A downstream I/O wrapper around the socket owns a write-stall clock:

- **Armed** when a write or flush returns `Pending`.
- **Cleared** when a flush completes **or** when at least **32 KiB** have been accepted by the socket since arming (restarting the clock). This prevents evicting healthy clients downloading large non-streaming responses over moderate links.
- On expiry (or a Linux `TCP_USER_TIMEOUT` error while armed), the connection is dropped, the upstream socket is reset, and the request is recorded as `slow_reader`.
- Nominal eviction threshold with the 15 s default is ~2.1 KiB/s; on Linux, measured transition bands are ~2.9–3.3 KiB/s on a throttled link and ~4–12 KiB/s when the client reopens its receive window in steps.

Socket options applied to every connection:

| Option | Downstream | Upstream |
| --- | --- | --- |
| `TCP_NODELAY` | on | on |
| `SO_KEEPALIVE` | idle 15 s, interval 5 s, 3 probes | idle 15 s, interval 5 s, 3 probes |
| `TCP_USER_TIMEOUT` (Linux) | `client_write_stall` | — |
| `SO_SNDBUF` | 32 KiB | autotuned |
| `SO_RCVBUF` | autotuned | 128 KiB |
| `SO_LINGER = 0` | — | abnormal close only |

### 5.3 Per-stream memory bound (measured on Linux)

Measured over loopback on Linux 6.18 with `mimalloc` (`scripts/soak.sh`), streams held for 15 s:

| Per stream in the proxy | Stalled (10,000 streams) | Healthy (10,000 streams, 15 chunks/s) |
| --- | --- | --- |
| Resident memory (RSS) | 170 KiB | 54 KiB |
| Client-side socket buffers | 52 KiB | < 1 KiB |
| Engine-side socket buffers | 252 KiB | < 1 KiB |
| **Total** | **≈ 474 KiB** (held until evicted) | **≈ 54 KiB** |
| Whole-process RSS | 1,684 MiB | 549 MiB |

Cost per stream stays flat across 2,500 / 5,000 / 10,000 streams. Kernel TCP memory counts against the host's `net.ipv4.tcp_mem` limit (2.9 GiB in the proxy alone for 10,000 stalled streams) and against container memory limits.

### 5.4 Global request body budget and body probing

- `Content-Length` is used only to reject oversized bodies (`413`) before reading; it **never** reserves budget.
- Budget is reserved as bytes arrive, growing to the next power of two (clamped at `max_body_bytes`). Long growth copies (> 1 MiB) yield between 1 MiB chunks and are bounded by a per-core permit semaphore.
- The reservation travels with the buffered `Bytes` into `hyper`'s upstream write queue so a non-reading upstream cannot hide buffered memory outside the budget.
- The JSON probe scans skipped fields iteratively (no recursion overflow on deeply nested `messages`). Inline probes run for bodies `<= 64 KiB`; larger bodies run on `spawn_blocking` under the same per-core permit semaphore. Strict RFC 8259: top-level must be a JSON object, valid UTF-8, no duplicate `model`/`stream` keys, `null` treated as absent.

---

## 6. Admission, Load Balancing, and Health

### 6.1 Admission and bounded queues

- Each pool maintains per-upstream atomic `in_flight` counters and a single bounded wait queue (`max_queue_depth`, default 32).
- Selection scans the pool once with no locks or allocations: prefers Healthy, non-suspect upstreams with the lowest `in_flight`, breaking ties with a rotating offset.
- When all eligible upstreams are at `max_in_flight`, the request reserves a queue position (CAS, never overflowing `max_queue_depth`) and waits under `queue_timeout` (default 2 s). Queue full or timeout sheds with `503 server_overloaded` + `Retry-After` (rotating 1–3 s).
- Scheduling is not strictly FIFO: a newly arriving request can take a freed slot ahead of a waiter, bounded by `queue_timeout`.
- Connect failures retry **once** on another eligible upstream without re-queuing (unless shed by lookup-permit queue timeout). Requests are never retried after dispatch.

### 6.2 Progress-aware health model

Health is defined as **evidence of generation**, ranked by trust:

1. Body bytes of a `2xx` response to a slotted request (reported at most every 250 ms per stream).
2. A one-token generation canary (`POST /v1/completions` with `max_tokens: 1, temperature: 0` when the pool has a model, or a custom `canary_path`/`canary_body`).
3. TCP connect and `GET /health` (weakest: catches dead processes only).

Keep-alive chunks, `4xx`/`5xx` bodies, and light requests never count as progress.

**Upstream states:**

- **Healthy:** eligible for traffic. Becomes **suspect** (selected last) if `active_streams > 0` with no progress for 3 s, or after a failed health check.
- **Ejected:** removed from rotation with exponential cooldown (`5 s → 10 s → 20 s → 40 s → 60 s`).
- **Probation:** entered when cooldown elapses; admits one trial (a single client request in fail-static, or the next active check) to prove generation before returning to Healthy.

**Passive ejection triggers:**

- **Connect (`connect`):** 3 consecutive remote connect failures from client requests (local errors such as `EADDRNOTAVAIL` or lookup-queue timeouts neither count nor break the series).
- **No progress (`no_progress`):** 3 consecutive upstream failures (deadline expiry, `5xx` other than `501`, or broken protocol/connection) each occurring with no progress for at least 3 s. If another Healthy upstream exists and the third failure is not a `5xx` head, requests still waiting for their first byte on the ejected upstream receive `503 upstream_ejected` + `Retry-After`.

**Active health checks:**

- Run on a single background task at `health_check.interval` (default 10 s) with `health_check.timeout` (default 5 s).
- In `generate` mode, a Healthy upstream with traffic progress inside the last `interval` (or no free slot) is skipped — zero wasted GPU work while busy and healthy. Three consecutive check failures eject with reason `check`.
- In `http` mode, sends `GET http_path` (expects `2xx`). In `off` mode, only cooldown promotion and unlocking run.

**Fail-static:** if **no** upstream in a pool is Healthy, the pool enters fail-static mode (`pinchline_pool_fail_static = 1`), routing to all configured upstreams rather than shedding 100% of traffic during a transient fleet issue or misconfigured probe.

---

## 7. Timeouts and Error Contract

### 7.1 Timeouts

| Key | Default | Applies to |
| --- | --- | --- |
| `client_idle` | `120s` | Idle keep-alive and request-head read |
| `request_body` | `30s` | Reading and buffering the request body |
| `queue_timeout` | `2s` | Waiting for an upstream slot in the pool queue |
| `connect` | `2s` | DNS lookup + TCP connect (all resolved addresses) |
| `ttft` | `60s` | Dispatch to first data chunk (`stream: true`) |
| `inter_token_idle` | `15s` | Maximum gap between consecutive SSE data chunks |
| `request_total` | `300s` | Whole exchange for non-streaming requests |
| `client_write_stall` | `15s` | Slow-reader eviction (32 KiB progress rule) |
| `drain` | `30s` | Graceful drain window on `SIGTERM`/`SIGINT` |
| *(fixed)* | `10s` | Whole exchange for light requests |

### 7.2 Error responses

All proxy-generated errors before the response head use OpenAI JSON format:

```json
{"error":{"message":"...","type":"...","param":null,"code":"..."}}
```

| Condition | Status | `type` | `code` | Extra headers |
| --- | --- | --- | --- | --- |
| Invalid target / transfer coding | 400 | `invalid_request_error` | `unsupported_request` | |
| Invalid path | 400 | `invalid_request_error` | `invalid_path` | |
| Invalid JSON body | 400 | `invalid_request_error` | `invalid_json` | |
| Incomplete or malformed body | 400 | `invalid_request_error` | `invalid_body` | `Connection: close` |
| Path not in allowlist | 404 | `invalid_request_error` | `path_not_allowed` | |
| Unknown `model` (no default pool) | 404 | `invalid_request_error` | `model_not_found` | |
| No route (missing model / light, no default pool) | 404 | `invalid_request_error` | `no_route` | |
| Body read timeout | 408 | `invalid_request_error` | `request_timeout` | `Connection: close` |
| Body too large | 413 | `invalid_request_error` | `request_too_large` | `Connection: close` |
| Queue full / timeout / light cap / lookup shed | 503 | `server_error` | `server_overloaded` | `Retry-After` |
| Body budget exhausted | 503 | `server_error` | `server_overloaded` | `Retry-After`, `Connection: close` |
| Upstream ejected while waiting for first byte | 503 | `server_error` | `upstream_ejected` | `Retry-After` |
| Forced stop at end of drain | 503 | `server_error` | `server_shutdown` | `Retry-After`, `Connection: close` |
| Connect failed on all attempts | 502 | `server_error` | `upstream_unavailable` | |
| Upstream closed/errored or invalid framing | 502 | `server_error` | `upstream_error` | |
| Head deadline expired | 504 | `server_error` | `upstream_timeout` | |

`Retry-After` rotates `1`, `2`, `3` seconds to avoid synchronized retry storms.

After the response head is sent, SSE failures emit a single pre-serialized frame `\n\ndata: {"error":{...}}\n\n` (never `data: [DONE]`) and end the stream. Non-SSE failures terminate the connection abruptly so HTTP/1.1 clients observe a truncated response rather than a clean EOF.

---

## 8. Process Lifecycle and Observability

### 8.1 Startup, drain, panics, and exit codes

- CLI: `--config <path>`, `--check-config <path>`, `--help`, `--version`.
- Startup installs `SIGHUP` before loading config, validates config, raises `RLIMIT_NOFILE` toward `2 × max_connections + 256`, binds data and admin listeners, starts the health task unconditionally, and enters the accept loop.
- **Drain (`SIGTERM`/`SIGINT`):** marks phase `Draining` (`/readyz` returns `503`, `/healthz` stays `200`), stops accepting new data connections, stops health checks, and waits up to `timeouts.drain` for active connections to finish. Remaining requests then receive `503 server_shutdown` (before head), an SSE `server_shutdown` error frame (streaming), or abort (other mid-body), followed by a 1 s flush grace. Give supervisors at least `timeouts.drain + 2 s`.
- **Panics:** treated as programming bugs. A custom panic hook logs the event (source file and line, plus message only when it is a `&'static str`), triggers the graceful drain, and exits with code `1` so the supervisor restarts the process. No backtrace is printed; unwinding stays enabled so RAII drop guards release sockets and slots.
- **Exit codes:** `0` clean exit (including `SIGTERM`/`SIGINT` drain), `1` config/runtime error, panic, or repeated signal, `2` CLI usage error.
- **Admin listener:** fixed cap of 64 connections, serves `/healthz`, `/readyz`, and `/metrics`. Unauthenticated — bind only to loopback or a private management interface.

### 8.2 Prometheus metrics (`GET /metrics`)

Labels are strictly bounded by configuration (`pool`, `upstream`, `outcome`, `reason`, `result`, `class`, `kind`, `mode`). There is no `model` label in `v0.1`. Responses are rendered in 16 KiB cooperative pieces so large scrapes never stall worker threads.

| Metric | Type | Labels |
| --- | --- | --- |
| `pinchline_build_info` | gauge | `version` |
| `pinchline_connections_active` | gauge | |
| `pinchline_connections_accepted_total` | counter | |
| `pinchline_accept_errors_total` | counter | `kind` (`resource` \| `other`) |
| `pinchline_requests_total` | counter | `pool`, `outcome` |
| `pinchline_requests_in_flight` | gauge | `pool`, `upstream` |
| `pinchline_upstream_max_in_flight` | gauge | `pool`, `upstream` |
| `pinchline_queue_depth` | gauge | `pool` |
| `pinchline_queue_max_depth` | gauge | `pool` |
| `pinchline_queue_wait_seconds` | histogram | `pool` |
| `pinchline_ttft_seconds` | histogram | `pool`, `upstream` |
| `pinchline_request_duration_seconds` | histogram | `pool`, `mode` (`stream` \| `unary`) |
| `pinchline_response_bytes_total` | counter | `pool` |
| `pinchline_upstream_responses_total` | counter | `pool`, `upstream`, `class` (`2xx` \| `4xx` \| `5xx` \| `other`) |
| `pinchline_upstream_connect_errors_total` | counter | `pool`, `upstream` |
| `pinchline_upstream_ejections_total` | counter | `pool`, `upstream`, `reason` (`connect` \| `no_progress` \| `check` \| `trial`) |
| `pinchline_upstream_health_checks_total` | counter | `pool`, `upstream`, `result` (`ok` \| `fail` \| `inconclusive`) |
| `pinchline_upstream_healthy` | gauge (0/1) | `pool`, `upstream` |
| `pinchline_upstream_suspect` | gauge (0/1) | `pool`, `upstream` |
| `pinchline_upstream_last_progress_timestamp_seconds` | gauge | `pool`, `upstream` |
| `pinchline_pool_fail_static` | gauge (0/1) | `pool` |
| `pinchline_body_budget_used_bytes` | gauge | |
| `pinchline_body_budget_limit_bytes` | gauge | |
| `pinchline_config_reloads_total` | counter | `result` (`success` \| `rejected`) |
| `pinchline_config_last_reload_success_timestamp_seconds` | gauge | |
| `pinchline_log_lines_dropped_total` | counter | |
| `pinchline_draining` | gauge (0/1) | |

### 8.3 Structured JSON access logs

One `http.request.completed` JSON line per request (`info`), emitted via a bounded queue (8 MiB) and dedicated writer thread; on exit the proxy waits up to 0.5 s for queued lines to be written. Fields: `request.id`, `pool.name`, `upstream.id`, `http.request.method` (normalized; unknown methods logged as `_OTHER`), `http.response.status_code`, `request.outcome`, `request.mode`, `request.queue_wait_ms`, `request.ttft_ms`, `request.duration_ms`, `http.response.body.size`. Headers, bodies, prompts, completions, API keys, and PII are never logged.

---

## 9. Real-Engine Verification and Known Limitations

### 9.1 Real-engine measurements

Tested on Linux against `llama.cpp` (`llama-server`), `vLLM` `0.35.0`, and `SGLang` `1.0.0` (with `tcpdump`/`ss` for wire-level behavior and `scripts/real-engine-check.sh` for health checks on models up to `0.5B` parameters, both on CPU and on an RTX 5060 GPU):

| Behavior | `llama.cpp` | `vLLM` `0.35.0` | `SGLang` `1.0.0` |
| --- | --- | --- | --- |
| Slot release after client abort (SSE) | 48.2 ms | 42.3 ms | 62.1 ms |
| Slot release after client abort (unary) | 998.4 ms | 32.9 ms | 2,936.7 ms |
| `SIGSTOP` hang detection | `/health` times out; canary fails at 5.0 s, recovers on `SIGCONT` | Stopping `VLLM::EngineCore`: `/health` stays **`200` (4 ms)**; canary fails at 5.08 s, recovers on `SIGCONT` | Stopping `sglang::scheduler`: `/health` times out; canary fails at 5.12 s, recovers on `SIGCONT` |
| SSE keep-alive pings | Default `:\n\n` every 30 s; held and ignored by TTFT | With `--sse-keep-alive-interval 1`: `: keep-alive\n\n` held and ignored by TTFT | No keep-alive ping flag observed |
| Response head timing | At slot pickup | Before prefill | At first token |
| Early `401` on large `POST` (2–8 MiB) | 15/15 relayed cleanly | 15/15 relayed cleanly | 15/15 relayed cleanly |
| `RST` logged as error | Zero `E` lines (`W cancel task` only) | Zero error lines | Zero error lines |
| Active `FIN` closer on normal completion | Proxy closed first on 20–70% SSE, 5–10% unary | Proxy closed first on 27/30 SSE, 13/20 unary | Proxy closed first on 27/30 SSE, 14/20 unary |

**Health check on GPU (`Qwen2.5-0.5B-Instruct`, 4 slots, `max_in_flight = 4`):**

- Engine suspended after canary: ejected by `check` at 34.6 s (`llama.cpp`), 34.8 s (`vLLM`), 35.0 s (`SGLang`).
- Engine suspended with traffic after canary: ejected at 45.0 s on all three.
- 150 s saturated streaming, 7.5k-token prefills, 30k-token single prefills, and unary requests shorter than `request_total`: **zero false ejections** across all three engines.

### 9.2 Known limitations accepted for v0.1

- **Trailing bytes after a request body** (pipelining, stray `\r\n`) disable `hyper`'s client-EOF detection until a proxy deadline fires or a write fails.
- **Early upstream response race:** on non-Linux systems (or when a reset beats the response read), an early upstream rejection on a large body can still become `502 upstream_error`.
- **Lingering close bounds:** clients that write their entire body before reading can lose an early answer if the remaining body exceeds 5 s or 64 MiB. `hyper`-generated `400`/`431` responses and admin routes do not linger.
- **Slow SSE readers above threshold:** an SSE stream has no total deadline, so a client accepting just over 32 KiB per `client_write_stall` can hold its slot until the stream ends.
- **Responses smaller than kernel buffers:** a client that stops reading a response smaller than the send/receive buffers is not evicted; the engine finishes generating that answer.
- **Long prefills and all-unary engines:** if every slot is busy with non-streaming requests or prefills longer than timeouts, three consecutive timeouts without progress can eject a working engine. On CPU-bound `llama.cpp`, a single 7,500-token prefill with 3 free slots also caused canaries to time out behind the batch.
- **Probation timing edge:** with default `interval = 10s`, `timeout = 5s`, and initial cooldown `5s`, a `check` ejection enters probation at the next tick or one `interval` later depending on a millisecond margin.
- **Ephemeral ports:** high-RPS non-streaming traffic can exhaust local ephemeral ports around ~470 RPS per upstream without OS tuning.
- **Per-header limit on `llama.cpp`:** `llama.cpp` rejects any single header line above 8,190 bytes (`400`, empty body), below the proxy's default `max_header_bytes` (16,384).
- **Non-FIFO queueing:** newcomers can claim a freed slot ahead of waiters, bounded by `queue_timeout`.
- **No auth, TLS, or `X-Forwarded-*`:** callers are trusted and share queues, body budget, and upstream health. Admin listener is unauthenticated.
- **No backtrace on panics** and dependency source paths from the build machine may appear in panic `code.file.path` logs until Cargo stabilizes `trim-paths`.
- **Health checks tested on small models (up to 0.5B):** larger models and production traffic profiles have not yet been benchmarked.
- **Blocked stdout drops logs:** lines dropped by a full queue are counted in `pinchline_log_lines_dropped_total`; write errors or lines still queued past the 0.5 s exit flush are not.
- **Single-process engine cancellation latency:** once the proxy sends `RST` (< 0.2 ms), slot release depends on the engine (`llama.cpp` mid-prefill finishes its active `llama_decode()` batch).
- **Completion control on `llama.cpp`:** `/v1/chat/completions/control` is relayed to any client that knows a live completion ID (`X-Conversation-Id` itself is always stripped).
