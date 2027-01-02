# pinchline v0.2 — Design Delta

**Status:** Draft (not frozen; nothing here is implemented).
**Audience:** anyone (human or agent) reviewing or implementing v0.2.
**Authority:** `AGENTS.md` owns scope and the 6 invariants. [`docs/architecture.md`](architecture.md) (cited as `v0.1 §n`) owns the v0.1 data plane and stays authoritative for everything this document does not change. This document is a **delta**: each section says what v0.2 adds, what it changes, and what stays. A section of v0.1 that is not named here is unchanged.

**Boundary rule.**

- **This document (v0.2) owns:** the *what* (scope, external contracts, user- and operator-visible behaviour, known limits, open questions) and only the *architectural how*: structural decisions that, if wrong, force rewriting half the codebase.
- **Implementation PRs / milestone plans own:** all *detailed how* (test names, internal signatures, Rust types, channel choices, bit layouts, integration details in existing files).

When implementation details are needed, write them in the implementation plan, not here. This document changes only when a requirement, an external contract or a structural decision changes.

**Prerequisite.** v0.2 builds on shipped `v0.1.0`. Where a figure is needed and has not been measured yet, the text says so and names the milestone or spike that will produce it.

---

## 1. Scope

### 1.1 Goal and target

At the end of v0.2 a company can run the proxy in production in front of its own open-weight models. The target is unchanged from v0.1 §1.2: non-Kubernetes servers, roughly 2–50 GPUs. The proxy's clients are the backends of the company's own products, which serve internal staff and end users. The engines run on hosts other than the proxy's, so the proxy-to-engine hop crosses a real network.

Constraints the owner will not trade:

- easy to configure, easy to deploy, one executable, no mandatory database or external daemon;
- **every v0.2 feature is off unless configured** (§1.4), and needs only a few lines of TOML;
- the minimal v0.1 configuration (v0.1 §3.1) keeps working unchanged and behaves as in v0.1.

### 1.2 In v0.2

| # | Feature | Sections |
| --- | --- | --- |
| 1 | TLS downstream (`tokio-rustls`, HTTP/1.1 only), handshake timeout, certificate reload on `SIGHUP` | §3, §6.1–§6.5, §9.2, §9.3 |
| 2 | Named client API keys: `Authorization: Bearer <key>` resolved to a client name; SHA-256 digests in the TOML; `keygen` subcommand | §3, §7.1 |
| 3 | Engine key at pool level (`api_key_env` on the pool), used for forwarded requests and health checks, read at start as in v0.1 §3.2 | §3.1, §5.1 |
| 4 | Optional per-client in-flight cap, `429` + `Retry-After` | §7.2 |
| 5 | Per-client observability | §11 |
| 6 | Replacing the executable without refusing new connections, by overlap with `SO_REUSEPORT` (`reuse_port = true`; under Docker this needs host networking). Not a promise that no request fails: a request sent on a keep-alive connection the drain closes can still fail (§9.4). Also the dependency of engine-key rotation without refused connections (§3.1). | §9.4 |
| 7 | HTTPS to the upstreams with a configurable CA, after a real-engine spike. Second item to cut if the release grows too large. | §5.2, §13 |
| 8 | Prefix / KV-cache affinity: **the spike only**; implementation conditional on its result. First item to cut. | §7.3, §13 |
| 9 | Request id returned to the client and forwarded upstream | §5.1 |
| 10 | Withdrawn: capacity gauges and time to first token per upstream shipped in v0.1 | v0.1 §8.2 |
| 11 | `max_in_flight` per upstream, for pools that mix engines of different capacity | §3.1, §7.6 |
| 12 | In pools checked with `generate`, the default, one client's requests that time out cannot on their own eject an upstream for everyone (issue #61) | §7.5 |

### 1.3 Out of v0.2

| Out | Reason |
| --- | --- |
| Fair queueing, multi-tenancy | The clients are the company's own products, not mutually untrusted tenants. Accepted consequence: two clients sharing a pool still degrade each other through the shared queue (v0.1 §6.1; §7.4 below) and, in the cases of §14.3, through the shared health state. |
| `api_key_file` (an engine key read from a file and re-read on `SIGHUP`) | One way to supply the secret, the same as v0.1 (`api_key_env`). Once item 6 exists a restart refuses no new connection, so a reloadable file adds a second mechanism for little gain. Residual cost: a key change follows one of the two rotation procedures of §3.1 (two engine sets, which can be the halves of the pool, or engines that accept both keys during the overlap), and streams still running after the drain window are cut, with the explicit shutdown frame of v0.1 §8.1. |
| Client groups (clients nested under a product, with a product cap and member caps) | The only capability it adds is a product cap lower than the sum of its members' caps, and nobody has asked for it. The flat form already covers the common cases: one client name with several digests gives one cap for a whole product; one table per service gives a cap per service. A later optional `group` field can add it without breaking existing configs. |
| Issue #47 (a slow-trickling client holds a `Slot` past its deadline) | Accepted. v0.1 cuts non-SSE responses at their absolute deadline (v0.1 §9.2), so only SSE responses stay exposed. With authentication on, only key holders can do it, and the access log names them. Documented as a known limitation (§14.3). |
| Aggregated `/v1/models`, model aliases | Rewriting; non-goal (v0.1 §1.3). |
| Usage extraction, token counting | Not needed for production readiness; reconsider with evidence. |
| Latency outlier detection, adaptive concurrency | No measured need yet; explicit `max_in_flight` bounded by real engine parallelism remains the model. |
| Upstream keep-alive for unary requests | One upstream TCP connection per request stays; the port ceiling of v0.1 §4.2 remains a documented limit. |
| Shared in-flight DNS lookup per upstream | v0.1 §4.2 bound holds; no evidence of need. |
| HTTP/2 (either side) | HTTP/1.1 only stays. |
| Redis or any optional external component | Nothing in v0.2 needs one; invariant 3 is unchanged. |
| mTLS (client certificates) | Bearer keys cover client identity; certificate issuance would add operational weight the owner rejects. |
| `X-Forwarded-*` | The engines do not need the client address; unchanged from v0.1 §4.1. |
| Retry budget (retries capped at a share of the traffic) | It protects from retry storms, which cannot start here: only a failed connect is retried, once, before dispatch (v0.1 §6.1), so no GPU work is repeated. Reopen only together with retries after dispatch, which are not planned (v0.1 §1.3). |
| Weighted routing between pools (for example 90/10 to try a new version) | A model belongs to one pool (v0.1 §3.2), and fail-static keeps sending requests to a pool whose upstreams are all down (v0.1 §6.2), so a failing trial pool would not give its share back. The new version goes into the same pool instead, with its own `max_in_flight` to bound its share (§7.6); ejection and the connect retry limit the damage of a version that is down, while requests that fail after dispatch still reach clients. |
| Cache index built from engine events (KV events over ZMQ) | Matching a prompt to cached blocks needs the engine's tokenizer, chat template and block hashing in the proxy, against invariant 5, plus code for each engine. Affinity by conversation (§7.3) is the only form evaluated. |

### 1.4 The off-by-default rule, concretely

| Absent from the config | Behaviour |
| --- | --- |
| `[tls]` | Cleartext HTTP/1.1, exactly v0.1, except that `/metrics` always lists the handshake counter, at 0 (§11). |
| `[clients]` | No authentication, exactly v0.1, with one warning per load when `listen_addr` is not a loopback address. When a pool also sets `api_key_env` it is a load error instead, unless explicitly allowed (§3.2). An empty `[clients]` table is a load error, not "no authentication", and a reload cannot remove `[clients]` (§3.3). |
| pool `api_key_env` | The client's `Authorization` passes through untouched, exactly v0.1 §4.1 (unless authentication is on, §5.1). |
| client `max_in_flight` | No per-client cap. |
| upstream `max_in_flight` | The pool's value for every upstream, exactly v0.1. |
| `request_id_header` | No header added in either direction. |
| `reuse_port` | v0.1 drain (§9.4). |
| `https://` upstreams | Cleartext to the engines. |

Without `[clients]` the ejection rules are also exactly those of v0.1 (§7.5).

---

## 2. Decision record

### 2.1 Status of the v0.1 decisions

| v0.1 decision | Status in v0.2 |
| --- | --- |
| `hyper` 1.x without `tower`, pull-based `ProxyBody`, borrowed `serde_json` probe, atomic admission/queue, downstream stall wrapper, snapshot reconciliation on reload, separate admin listener, hand-rolled atomic metrics, default `/v1/` path allowlist, bodyless light requests bypassing admission, explicit `max_in_flight` (no default) | Unchanged. |
| Request body buffering & global byte budget | **Amended** for `https` upstreams only: the reservation travels with the bytes until rustls accepts them, not until the socket does; the bytes that escape the budget are bounded by the rustls buffer limit per upstream TLS connection (§5.2, §6.4). Cleartext upstreams are unchanged. |
| Downstream protocol (HTTP/1.1 only) | **Stays** with one change: "cleartext" becomes "cleartext or TLS"; still HTTP/1.1 only, still one request per connection at a time. ALPN advertises only `http/1.1`. |
| One upstream TCP connection per request (driven in-task) | Unchanged, and now has a cost on `https` upstreams: every request, canaries included, pays a TLS handshake (§5.2). |
| Saturation status codes (`503` vs `429`) | **Amended:** saturation of a pool or upstream still answers `503`. `429` is used for exactly one condition, a client over its own `max_in_flight` (§7.2). |
| Progress-aware health & ejection | **Amended** with `[clients]` in pools checked with `generate`: a series of failures without progress that a time-out completes ejects only when a canary started at once fails, or cannot tell; when it fails, the requests waiting on the upstream end only if a later canary fails too (§7.5). |

### 2.2 New decisions

| # | Decision | Why |
| --- | --- | --- |
| D18 | The downstream stall wrapper (`StallTimeoutIo`) sits **below** TLS, directly on the TCP socket. | The TLS layer returns `Pending` on write only when it accepted no plaintext, and rustls buffers up to 64 KiB of outgoing data (§14.1). Above TLS, the stall clock would count plaintext accepted by rustls, not bytes accepted by the socket, and v0.1 §5.2 would no longer hold as written. Below TLS it counts socket bytes and also times the `close_notify` write (§6.2). |
| D19 | The TLS handshake runs inside the connection task, under a handshake timeout. Drain registration is taken in the accept loop before the spawn, and a handshake observes a drain that began before its task was first polled and is then abandoned. | The handshake is async and must not run in the accept loop; registration must still happen before a shutdown signal can be missed, and a drain must not wait up to `handshake_timeout` for connections that can never carry a request (§9.2). |
| D20 | Client keys are stored as SHA-256 digests in the main TOML, one table per client, several digests per client. | One file, one reload, rotation by overlap; a stolen config file does not reveal keys. Keys are 256-bit random, so a fast hash is enough and a slow password hash would only cost CPU on the hot path. |
| D21 | Authentication runs at phase [A], after the target check and the request id and before path hygiene, body buffering and admission (the order of §3.5). | An unauthenticated request must cost neither body budget nor a queue position, and learns nothing about which paths are allowed. |
| D22 | The per-client cap is a plain atomic count per client, checked at [A] after light classification (§3.5), no queueing. | Fair queueing is out (§1.3); an immediate `429` is the honest answer and OpenAI SDKs retry it with `Retry-After`. |
| D23 | Certificates, client digests and the rest of the config reload as one snapshot. | A half-applied change (new certificate with an old client table, or the reverse) would leave the proxy in a state no config file describes (v0.1 §3.3). |
| D24 | The rustls crypto provider is chosen explicitly: `aws-lc-rs`. | It is the rustls default. rustls deprecates the constructor of its `ring` provider since 0.23.48, because that provider has no post-quantum key exchange; `aws-lc-rs` negotiates `X25519MLKEM768`. Without FIPS it builds with a C compiler alone, no `cmake`. It also has the SHA-256 and the system random generator that client keys need, so no separate hash or RNG crate is added. Cost: a larger binary. With TLS the static musl binary is 7.08 MB on x86_64 and 5.96 MB on arm64, against 4.86 MB and 4.53 MB with `ring`; v0.1, without TLS, is 3.52 MB on x86_64 (measured on a prototype). |
| D25 | PEM files are parsed with the API of `rustls-pki-types`, through the re-export `rustls::pki_types`, never with `rustls-pemfile`. | `rustls-pemfile` is unmaintained (RUSTSEC-2025-0134, archived), and `deny.toml` fails on unmaintained direct dependencies (`unmaintained = "workspace"`). The re-export needs no direct dependency. |
| D26 | The upstream transport is either plain or TLS over the same TCP-level IO type (`UpstreamIo`), which stays **below** TLS; the zero-linger reset and the peer-closed write-error deferral stay on the TCP socket, and there is no generic or trait object on the hot path. | Keeps invariant 1 and early upstream response deferral where they work today (§5.2). |
| D27 | Shipped in v0.1: log lines go through a bounded queue to a dedicated thread. | v0.1 §2. |
| D28 | An upstream may override its pool's `max_in_flight`, and the pick compares the share of each upstream's own cap in use, not the bare `in_flight` (§7.6). | Each upstream's cap must not exceed the engine's real parallelism. With one value per pool, a pool that mixes engines has to use that of the smallest one. With unequal caps, the lowest `in_flight` would load a small engine as much as a large one until the small one is full. |

---

## 3. Configuration

### 3.1 Schema additions

The minimal v0.1 file is unchanged. A production v0.2 file adds a few lines:

```toml
listen_addr  = "0.0.0.0:8443"
default_pool = "chat"

[tls]
cert_file = "tls/proxy.crt"           # PEM chain, leaf first
key_file  = "tls/proxy.key"           # PEM private key (PKCS#8, PKCS#1 or SEC1)

[clients.product-a]
key_sha256    = ["<64 hex>"]          # one or more digests; two overlap during rotation
max_in_flight = 100                   # optional per-client cap, one number across all pools (§7.2)

[clients.product-b]
key_sha256 = ["<64 hex>", "<64 hex>"]

[pools.chat]
models        = ["meta-llama/Llama-3.3-70B-Instruct"]
upstreams     = ["http://10.0.0.11:8001", "http://10.0.0.12:8001"]
max_in_flight = 64
api_key_env   = "CHAT_ENGINE_KEY"   # engine key for forwarded requests and checks
```

Full set of new keys with defaults:

```toml
request_id_header = "X-Request-Id"   # optional. Absent: no request id header (§5.1).
reuse_port        = false            # optional. true: SO_REUSEPORT on the data listener (§9.4). Linux only. The second instance needs --admin-addr (§3.4).
allow_engine_key_without_clients = false   # optional. true: accept a pool api_key_env with no [clients] on a non-loopback listen_addr (§3.2).

[tls]                                # optional. Absent: cleartext, as v0.1.
cert_file         = "..."            # required in [tls]
key_file          = "..."            # required in [tls]
handshake_timeout = "10s"

[clients.<name>]                     # optional. No [clients] table: authentication off.
key_sha256    = ["<64 hex>"]         # required, at least one
max_in_flight = 100                  # optional, >= 1; one number per client, applied across all pools (§7.2)

[pools.<name>]
max_in_flight = 64                   # required, as v0.1: the cap of every upstream that does not set its own
upstreams = [                        # each entry is a URL, as v0.1, or a table
  "http://10.0.0.11:8001",
  { url = "http://10.0.0.12:8001", max_in_flight = 16 },   # overrides the pool's value (§7.6)
]
api_key_env  = "NAME"                # optional. NAME of the environment variable holding the engine key.
upstream_ca_file = "path"            # required when the pool has an https upstream (§5.2)
```

Relative paths are resolved against the directory of the configuration file, so the same file works from any working directory. Client names follow the pool-name rule of v0.1 §3.2.

**Engine key.** The pool's `api_key_env` names an environment variable holding the key the proxy sends to that pool's engines, on forwarded requests (§5.1) and on health checks. It is read at start and validated with the v0.1 §3.2 rule; a process cannot observe changes to its own environment, so a reload re-reads the same value. One key per pool; a per-upstream key can be added later to the table form of an upstream without breaking a file.

**Engine-key rotation (documented procedures).** The new key takes effect with the new process (§9.4), and during the overlap both processes accept new connections, so the old process keeps sending the old key while the new one sends the new key. Starting the engines with only the new key and then replacing the proxy would therefore have the old process's requests answered with the engine's `401`, relayed to clients. The README documents two procedures, each of which keeps every process talking only to engines that accept its key:

- **(a) Two engine sets.** The engines are split into one set that has only the new key and one that still has the old key, and each proxy process lists one set. The new set can be extra engines, or half of the pool: remove those upstreams with a reload, wait until they disappear from `/metrics` (until then a request received before the reload can still reach them, v0.1 §3.3), and restart them with the new key. Then start the new proxy process with the new key in its environment and a config that lists only the new set, and do not reload the old process from that config any more. Once the old process has exited, restart the remaining engines with the new key and add them back with a reload. Using half of the pool needs no extra GPU, but the pool runs at half capacity meanwhile. A pool with a single upstream needs an extra engine, procedure (b), or an interruption.
- **(b) Engines that accept both keys.** Add the new key to the engines alongside the old one; replace the proxy process by overlap with the new key in its environment; once the old process has exited, remove the old key from the engines. llama.cpp and vLLM accept several keys, SGLang one (§14.2).

With executable replacement (§9.4, scope item 6) either procedure refuses no new connection; streams still running at the end of the old process's drain window are cut with the explicit shutdown frame of v0.1 §8.1. Before item 6 exists, the restart refuses connections for as long as it takes, as in v0.1.

**Health-check key.** v0.1 `health_check.api_key_env` keeps its meaning (the key sent by checks only). The key a check sends is, in order: the pool's own `health_check.api_key_env` override, else the pool's engine key, else the global `health_check.api_key_env`. A pool that sets an engine key therefore needs nothing else for its checks.

### 3.2 Validation additions (load, every reload, and `--check-config`)

- `[tls]`: both files are read without blocking the async runtime and parsed from memory (§9.3). The chain must hold at least one certificate, every entry must be decodable as an X.509 certificate, and the key must match the leaf (rustls refuses the pair otherwise). Nothing else of the chain is verified: not its signatures, not the order of its entries, not the extensions of the entries after the leaf. An unreadable or undecodable file is an error. So is a certificate file with a certificate marker that did not yield a certificate: a damaged boundary between two entries never shortens the chain silently, although a file cut exactly between two certificates cannot be detected. A `cert_file` or `key_file` whose value is PEM text or contains a control character is refused without being echoed: a file error names the path, and would print a private key pasted in its place.
- Certificate expiry (from M14, §13): the leaf's `notAfter` is read with `x509-parser` for the expiry gauge (§11). A certificate already expired is a warning at start, so an expired certificate never prevents a restart of a running service, and an error at reload, so a reload never replaces the certificate in use with an expired one.
- `key_sha256` entries: exactly 64 hexadecimal characters, normalized to lower case; at least one per client; a digest appears at most once across all clients. A digest of a key outside the format of §3.4 cannot be detected here and would never authenticate, so `keygen --digest` (§3.4), which refuses such a key, is the only documented way to digest a supplied key.
- A `[clients]` table with no client is a load error.
- A pool that sets `api_key_env` while `[clients]` is absent and `listen_addr` is not loopback is a load error, unless `allow_engine_key_without_clients = true`: the proxy would add the engine key for anyone who reaches the port. The opt-in is for a private network and for moving to client keys in steps: the proxy sends the engine key, the backends switch to their own keys one by one, then one reload adds `[clients]` and removes the opt-in. The opt-in together with `[clients]` is a load error, so one left behind cannot disable this check if `[clients]` is lost later.
- A client's `max_in_flight`, when present, is `>= 1`.
- An upstream written as a table has a `url`, under the rules of a plain entry, and optionally `max_in_flight >= 1`, which may be above or below the pool's value. Unknown keys are an error. A syntax error inside an entry is reported as in the rest of the file: with its line, and with the name of the unknown or missing key or the type expected (B15). A value that breaks a rule is reported by its dotted key, as in v0.1.
- A pool's `api_key_env` follows the v0.1 §3.2 rule for `api_key_env`: a valid variable name, set, non-empty, without surrounding whitespace, a valid header value.
- `https` upstreams: scheme `https`, default port 443; the pool must set `upstream_ca_file`, which must parse to at least one certificate. The upstream identity stays `host:port` (v0.1 §3.2), so `http://h:8001` and `https://h:8001` are the same upstream and may not both appear.
- `request_id_header` is a valid header name and not a hop-by-hop header, `Authorization`, `Host`, `X-Conversation-Id`, `Content-Length`, `Content-Type`, `Retry-After` or `WWW-Authenticate`.
- With no `[clients]` table and a `listen_addr` that is not loopback: one warning per load ("authentication is off"), whether or not the opt-in above is set.
- Secrets (client keys, engine keys, private keys) never appear in logs, errors, or `Debug` output. Error messages name the file and the key of the TOML, never the content.

`--check-config` performs every check above, including reading the certificate, the private key and `upstream_ca_file`, and checking the environment variables, so that it accepts exactly the files a load accepts.

### 3.3 Reloadability additions

| Field | On `SIGHUP` |
| --- | --- |
| Presence of `[tls]` (turning TLS on or off), `reuse_port` | Not reloadable: a change rejects the whole reload (the listener is fixed at bind, like `listen_addr`). |
| `tls.cert_file`, `tls.key_file` content and paths | Reloaded: new handshakes use the new certificate; established connections keep the old one. From M14 an expired certificate rejects the reload (§3.2). |
| `tls.handshake_timeout` | New connections only. |
| `[clients]`: clients added or removed, digests, caps | Applied atomically. Per-client state reconciled by name (§9.3). |
| Presence of `[clients]` | Adding the table turns authentication on with the reload. Removing it rejects the reload, so a truncated file cannot turn authentication off; turning it off needs a restart, like TLS. The error says what to do instead, because deleting the only client is also how an operator may try to revoke a leaked key, which would stay valid: replace its digest, or restart to turn authentication off. |
| `allow_engine_key_without_clients` | Reloaded: it only takes part in validation (§3.2). |
| `admin_addr` with `--admin-addr` (§3.4) | The command line wins at every load, so the value in the file is never compared and cannot reject the reload. |
| `upstream_ca_file` content | Re-read and applied atomically with the rest of the snapshot. |
| Pool `api_key_env` | Re-read from the unchanged environment: the same value. Changing the key needs a restart (§3.1). |
| Scheme of an upstream (`http` to `https` or back) | Applied atomically with the rest of the snapshot: a request or a check connects as its own snapshot says. The identity is `host:port` (§3.2), so the upstream keeps its health, its counts and its series (§9.3). |
| Upstream `max_in_flight` | New admissions only, like the pool's value (v0.1 §3.3); running requests are never cut. |

Any unreadable or invalid file rejects the whole reload and keeps the old snapshot, with `pinchline_config_reloads_total{result="rejected"}`.

### 3.4 Command line

- `pinchline keygen [--name <client>]` prints a new random key and its SHA-256 digest, plus a ready-to-paste `[clients.<name>]` snippet when `--name` is given. The key is shown once and never stored. It uses no configuration file.
- Key format: the fixed prefix `plk_` followed by 64 lowercase hex characters (256 random bits from the crypto provider's system random generator). The digest is SHA-256 of the whole key string, prefix included. The prefix makes a leaked key easy to find with secret scanners and lets the proxy reject a non-key before hashing it. A key not in this format is never accepted, so existing keys of another format cannot be reused, which the README says.
- `pinchline keygen --digest` prints the digest of an existing key. It reads the key from standard input, never from an argument, which `ps` and the shell history would show; it removes one trailing newline and refuses a key that does not have the format above.
- `--admin-addr <addr>`, with `--config` or `--check-config`, replaces `admin_addr`, or sets it when the file has none. It applies to the start and to every reload, and the resulting address goes through the validation of `admin_addr`. It exists for the overlap of §9.4, where two processes read one file.
- `--config` and `--check-config` otherwise behave as v0.1 §8.1; exit codes unchanged.

### 3.5 Routing rules

v0.1 §3.4 is unchanged except for the steps v0.2 inserts. **Order of checks at phase [A]**, stated here once and referenced from §4, §5.1, §7.1 and §7.2:

1. **Target check** (v0.1 §3.4 point 1, with the framing check that precedes it) → `400 unsupported_request`.
2. **Request id** assigned (only with `request_id_header`, §5.1), so every reply from here on carries it; a step-1 rejection carries none.
3. **Authentication** (only with `[clients]`, §7.1) → `401`.
4. **Path hygiene** (v0.1 §3.4 point 2) → `400 invalid_path`.
5. **Allowlist** (v0.1 §3.4 point 3) → `404 path_not_allowed`.
6. **Light classification** (v0.1 §3.4 point 4): a light request leaves this order here and is never counted by the client cap.
7. **Client cap** (only with the client's `max_in_flight`, §7.2) → `429` + `Retry-After`.
8. **`413`** and the rest of body buffering (v0.1 §5.4), then routing as v0.1.

Authentication applies to light requests too: a model listing needs a key. Path rules come after it, so an unauthenticated client learns nothing about which paths are allowed. The `400` and `431` that hyper generates itself for an unparsable or oversized head never reach this order and carry no request id. A bodyless `OPTIONS` (a CORS preflight, which never carries `Authorization`; light requests bypass admission in v0.1) gets `401` under this order when authentication is on, so a browser cannot call the proxy directly. That is intended: the clients are product backends (§1.1), an exemption would let unauthenticated requests reach an engine, and a key in a web page is a leaked key. The README says that CORS belongs in the backend or gateway in front of the proxy.

---

## 4. Request lifecycle

Changes to the v0.1 §4 diagram, in order:

```
 TCP connect ─────► accept loop        held: ConnPermit; drain registration (taken before the spawn)
                    tune socket
                    spawn task
                    [T] TLS (only with [tls])   timeout: handshake_timeout; abandoned on drain
                        stall wrapper ─► TLS accept ─► hyper
                        timeout, error or drain ─► connection closed, no HTTP reply
 request head ────► [A] HEAD          in the order of §3.5:
                        target check ─► request id (if request_id_header)
                        ─► authentication (if [clients]) ─► 401 unauthorized
                        ─► path hygiene ─► allowlist ─► light classification
                        ─► client cap (if max_in_flight, not light) ─► 429 + Retry-After   held: + client-cap guard
                        ─► 413
                    [B]–[D] as v0.1   (the client-cap guard is held through the queue)
                    [E] CONNECT       timeout: connect (lookup + TCP + TLS handshake for https)
                    [F]–[I] as v0.1   Authorization replaced (§5.1); request id header added
                    [J] END           client-cap guard released with the other guards
```

Cancellation is still not a code path (v0.1 §4): the drain registration and the client-cap guard are RAII values dropped with the connection or request future.

The client, with its cap guard (§7.2), and the request id travel in the record that v0.1 already allocates for each request to write its outcome and its log line, so the request future does not grow. The id is added to the response in one place, around everything that follows the target check, not by each reply.

---

## 5. Upstream side

### 5.1 Request forwarding (changes to v0.1 §4.1)

- **`Authorization`.** When authentication is on, the client's `Authorization` header (every occurrence) is always removed, because it carries the client's proxy key, which the engine must never see. When the pool has an engine key, `Authorization: Bearer <engine key>` is set, whether authentication is on or off. With authentication off and no engine key, `Authorization` passes through untouched, as v0.1. An engine key with authentication off adds the key for anyone who reaches the port, where v0.1 made the caller present it, so on a non-loopback `listen_addr` it is a load error unless explicitly allowed (§3.2).
- **Request id** (only with `request_id_header`). The proxy assigns each request an id at [A], right after the target check (§3.5): a random 64-bit process nonce drawn at start, plus a per-process counter, written as 32 lowercase hex characters. The nonce keeps ids unique across restarts and across two overlapping processes (§9.4). The header is set on the forwarded request and on the response to the client, including the proxy's own replies (v0.1 §7.2) except a target-check rejection and the `400`/`431` hyper generates itself (§3.5). A header of that name sent by the client is removed and replaced, because a client string is neither trusted nor logged (v0.1 §8.3); one sent by the engine on its response is replaced too (an engine that echoes the header returns the same value). This is an **added header in both directions**, the first header v0.2 adds to a response; it is opt-in for that reason. The access log records this id as `request.correlation_id`, beside `request.id`, which stays the integer of v0.1 §8.3. Whether each engine logs or echoes the header is unverified (§14.2) and is checked in the real-engine spike (M21), which precedes the request-id milestone (M22).
- **Order.** Both headers are set after the hop-by-hop headers are removed (v0.1 §4.1). A client chooses the names listed in its `Connection` header, so if they were set before, `Connection: authorization` would remove the engine key, and the same trick would remove the request id.
- Everything else of v0.1 §4.1 stays, including the strip of every `X-Conversation-Id`, which runs after the affinity key is read, if affinity ever ships (§7.3).

### 5.2 HTTPS upstreams

Conditional on the spike (M21) and second in line to be cut.

**Configuration.** An upstream written `https://host[:port]`, with the pool's `upstream_ca_file` as the only trust anchors: no system roots, no built-in roots, because the engines sit behind a private authority in the target deployment, and adding a roots crate for a case nobody has would be weight. The server name sent and verified is the URL's host; an IP literal is verified against an IP address in the certificate's subject alternative names. ALPN offers only `http/1.1`.

**Structure (D26).** Today the upstream IO is a concrete TCP type and the client driver is built on it. v0.2 inserts TLS above that IO, never below it:

```
TcpStream ─► UpstreamIo (zero linger in Drop, peer-closed write-error deferral, clean mark) ─► [https: TLS] ─► hyper client
```

The upstream transport is either plain or TLS over the same `UpstreamIo`; how the two are unified is decided in the M23 plan, under the rule of D26.

- **Where it is built.** The handshake runs on top of `UpstreamIo`, so the connect step creates it, with its clean mark, right after the TCP connect, and hands both to the exchange; v0.1 creates them after the connect step. A handshake that fails or is cancelled then resets the connection like any other unmarked drop.
- **Future size.** The handshake and the TLS stream are kept on the heap. Each is about twice the size of the whole connect future of v0.1 (B14), which every request holds, cleartext ones included.
- **Invariant 1.** `UpstreamIo` stays directly on the socket, so an unmarked drop still sets zero linger and resets the connection. Dropping a TLS stream without shutdown sends no `close_notify`; the engine (or its TLS terminator) sees a reset, as today. A clean completion goes through hyper's write-half shutdown, which on TLS sends `close_notify` then `FIN`.
- **Early upstream response deferral.** The peer-closed write-error deferral stays in `UpstreamIo`, below TLS: rustls is told its records were written and keeps going, and hyper reads the early response through TLS from what the socket still holds. TLS 1.3 directions are independent, so a discarded outgoing record does not stop decryption of incoming ones. This reasoning is unverified until a test proves it.
- **Body budget.** rustls copies plaintext into its own buffer (up to 64 KiB, the default buffer limit), so on an `https` upstream a request chunk and its reservation are released when rustls accepts the bytes, not when the socket does (v0.1 §5.4); this amends the global body-budget rule for `https` upstreams (§2.1). The memory that escapes the budget is bounded by the rustls buffer limit per upstream TLS connection; §6.4 accounts for it.
- **Deadline.** The handshake runs inside the `connect` deadline (lookup, TCP connect and handshake share one deadline, v0.1 §4.2). Whether 2 s still fits a handshake to a busy engine host is a spike measurement.
- **Error class.** A certificate verification failure or fatal alert on the upstream handshake is a distinct TLS connect failure. It retries once on another upstream (v0.1 §6.1) and answers `502 upstream_unavailable` when the retry fails too. **Three consecutive TLS failures eject that upstream**, with the ejection reason `tls`, counted separately from the `connect` trigger of v0.1 §6.2. Never ejecting would make the faulty upstream a traffic attractor: a certificate fault on one engine host is the common case, the upstream stays Healthy and fails at once, so it has the lowest in-flight count and least-in-flight (v0.1 §6.1) picks it first (the attractor v0.1 §6.2 warns about), and every request routed to it burns its single retry. A wrong `upstream_ca_file`, common to the whole pool, ejects every upstream and the pool enters fail-static (v0.1 §6.2), which keeps every upstream selectable, so the pool keeps answering `502` instead of becoming empty. The v0.1 §6.2 health state must have room for the extra counter; if not, v0.1 is revised first (§14.2). A TLS failure is counted in `pinchline_upstream_tls_errors_total` and logged with the ejection it causes, never per request. A handshake that times out or fails with an I/O error stays a plain `connect` failure: a hung engine host must still be ejected by the `connect` trigger. A health check that ends in a TLS failure counts as a failed check, not as inconclusive.
- **Handshake cost per request.** Every request, canaries included, pays a handshake. rustls's client resumption cache (default in-memory, unverified, §14.2) lets a reconnect skip certificate verification; TLS 1.3 resumption still performs a key exchange by default, so it saves less than on TLS 1.2. The engine-side CPU cost per handshake is unmeasured (spike).
- **Native TLS or a sidecar.** Whether each engine terminates TLS natively is unverified (§14.2). A TLS sidecar on the engine host (a reverse proxy in front of the engine) sits between the proxy's reset and the engine: invariant 1 then depends on the sidecar turning the proxy's reset into an abort of its own upstream connection, which many proxies do with a `FIN` after a delay or not at all. The spike measures cancellation through each candidate path.
- **Behaviors to re-measure per engine over TLS:** who closes first (`TIME_WAIT`), reaction to a reset, cancellation latency, and early response relay on large `POST` bodies. All were measured in cleartext (v0.1 §9.1).

---

## 6. Streaming and memory model

### 6.1 Downstream TLS replaces the v0.1 cleartext pipeline

`v0.1 §2` keeps the accept pipeline cleartext; adding TLS changes more than inserting one step, for three reasons handled below: drain registration (§9.2), wrapper order (§6.2), and shutdown as a write (§6.2). The accept pipeline becomes:

```
accept ─► tune socket (raw TcpStream) ─► take drain registration ─► spawn
   task: stall wrapper on the socket ─► handshake under handshake_timeout, abandoned if the drain begins
         ─► hyper serve_connection ─► registered with the drain
```

- The acceptor comes from the snapshot loaded at accept, so a reloaded certificate reaches the next handshake (§9.3).
- Server configuration: `aws-lc-rs` provider, TLS 1.2 and 1.3, ALPN `["http/1.1"]` only, early data off (the default), the default in-memory session cache for resumption. A client that offers only `h2` in ALPN fails the handshake; HTTP/2 is out of scope.
- A failed or timed-out handshake closes the connection without an HTTP reply; it is counted (§11) and never logged per connection.
- Cleartext connections skip [T] entirely; their pipeline is v0.1's.

### 6.2 Wrapper order and the stall clock (D18)

Placing the stall wrapper **below** TLS keeps v0.1 §5.2 true as written:

- the 32 KiB rule counts bytes the socket accepted (TLS records, so plaintext plus a small record overhead), not plaintext rustls absorbed into its buffer;
- the flush rule still means "everything handed to the kernel": hyper's flush reaches the TLS stream's flush, which writes the remaining records and then flushes the stall wrapper;
- when the socket is full, the TLS layer's write to the wrapper returns `Pending`, which arms the clock; on expiry the next write returns `TimedOut`, which the TLS layer propagates unchanged and hyper turns into teardown, and the stall mark is set as today;
- **shutdown is a write.** On TLS, hyper's shutdown makes tokio-rustls queue `close_notify` and write it before shutting down the socket. Above TLS the stall wrapper would not time that write; below TLS it goes through the wrapper's write and is bounded by `client_write_stall` like any other write. The lingering close of v0.1 §4.3 starts only after that write and the `FIN`, and discards the client's bytes undecrypted. Its own bounds do not cover the `close_notify` write; `client_write_stall` does. Unverified until M13 tests it. A close by `client_idle` skips that write: hyper reports the time-out as an error and the stream is dropped without a shutdown, so no `close_notify` is sent (§14.3).

Above TLS was rejected: tokio-rustls reports `Pending` only when no plaintext was accepted, so with 64 KiB of rustls buffer the stall clock would arm late and count the wrong bytes, and the eviction rate of v0.1 §5.2 would change by an unmeasured amount.

Chaos scenario 2 (slow reader) and the 25 MiB at 1 MB/s non-eviction test are re-run over TLS in M13. The threshold band of v0.1 §5.2 over TLS is measured in M25, on Linux, next to a cleartext run with the same tool.

### 6.3 Handshake bound

A handshake has two limits of its own:

- **Duration:** `tls.handshake_timeout` (default 10 s) from the start of the handshake to its end; on expiry the connection is closed. One whose writes block ends earlier if `client_write_stall` expires first, because the stall wrapper is already in place (§6.2).
- **Count:** `max_connections` (v0.1 §3.1, §3.2), through the `ConnPermit` held from accept, as for any connection.

There is no handshake concurrency semaphore. A permit held across network waits would let idle TCP connections renewed within the timeout block every new TLS client, a lower pre-authentication bound than v0.1's `max_connections` for the same peer, and its size would be a placeholder until measured.

**Assumption, measured in the soak (M25):** handshakes run on the same worker threads that relay tokens, and in steady state the clients are product backends with connection pools, so handshakes are rare; the risk is a reconnect storm after a restart or an upgrade (§9.4). The CPU cost of handshakes on those threads, with an ECDSA and an RSA certificate, is unmeasured. Candidate mitigation, only if the measurement shows a need: a permit taken after a complete ClientHello, so that it is never held across a wait for the client's first flight.

### 6.4 Per-stream memory bound (delta to v0.1 §5.3)

| Buffer | Added bound |
| --- | --- |
| rustls downstream connection state and buffers | outgoing buffer limit 64 KiB (rustls default), plus connection state and an incoming buffer of one record, or of up to 64 KiB while rustls reassembles a handshake message. Before any request, on a prototype with 1000 connections on Linux x86_64: 34 KiB per idle connection, 101 KiB per connection that holds an unfinished 64 KiB handshake message. Total per connection **unmeasured, to be measured in M25** |
| rustls upstream connection (https upstreams only) | same limits, per upstream connection; unmeasured |

The v0.1 worst case of about 0.5 MiB per stalled stream therefore grows by roughly the rustls buffers on each TLS side; the figure is a design estimate until measured. Without TLS a healthy stream takes 54 KiB of process memory, and 10k took 549 MiB (v0.1 §5.3); M25 measures it again with TLS.

### 6.5 What stays

`ProxyBody` (v0.1 §5.1), the idle timer (v0.1 §5.1), the body budget (v0.1 §5.4) and the probe (v0.1 §5.4) are unchanged. Cancellation still works through TLS: a client `FIN`, `close_notify` or reset makes the TLS read fail or end, hyper drops the service future, and the upstream is reset (chaos 1 re-run over TLS in M13). The hyper trailing-bytes limit (bytes left after the request body disable EOF detection, v0.1 §9.2) applies unchanged, now to decrypted bytes.

---

## 7. Admission

### 7.1 Authentication (D20, D21)

At phase [A], when `[clients]` is present, at step 3 of the order of §3.5 (after the target check and the request id, before path hygiene):

1. Take the `Authorization` header. Missing, repeated (more than one `Authorization` field, whatever their values: `401`, reason `malformed`), not of the form `Bearer <token>` (scheme compared case-insensitively), or a token that does not have the `plk_` prefix and the exact length (§3.4) → `401`, reason `missing` or `malformed`. No hash is computed.
2. SHA-256 of the token (`aws-lc-rs`, D24).
3. Look the digest up in the snapshot's digest table. Not found → `401`, reason `unknown`.

Cost: a prefix and length check, one SHA-256 of 68 bytes, one map lookup. No slow hash: keys are 256-bit random, so brute force is infeasible whatever the hash speed. The lookup compares digests, not keys; its timing can only reveal something about the digest of the attacker's own guess, which gives no information about any stored key.

`401` carries `WWW-Authenticate: Bearer` and the OpenAI error body (§8.2). It is sent before the body is read, like the other early rejections of v0.1 §7.2, so it needs no `Connection: close`. Outcome: `unauthorized`. A bodyless `OPTIONS` (CORS preflight) is authenticated like any other request (§3.5).

Keys never appear in logs, errors, metrics or `Debug` output; the digest table's `Debug` prints the client names only.

**Key removal.** A request authenticated against snapshot N keeps its client and its guard until it ends, even if snapshot N+1 removes the key: in-flight streams run to completion; the next request with that key fails with `401`.

### 7.2 Per-client in-flight cap (D22)

- A client with `max_in_flight` has an atomic in-flight count in its long-lived per-client state (§9.3). At step 7 of the order of §3.5 (after authentication, the path checks and light classification, before the `413` check), a compare-and-swap increments it if it is below the cap from the request's snapshot; otherwise the request gets `429` + `Retry-After` at once, outcome `shed_client_cap`. No queueing.
- The increment is owned by a guard (decrement on drop) carried in the request's record (§4), so it counts the request **from the cap check to the end of the response**: body buffering, the pool queue, connect, and the relay. A queued request counts, so a client cannot exceed its cap by filling the queue.
- Light requests (v0.1 §3.4) are authenticated but not counted: they hold no `Slot` and have their own cap. Lightness is known only after the path checks, which is why the cap comes after them. A consequence: `max_in_flight` does not bound the light units a client can hold; the 10 s limit of a light request and the per-upstream light cap do (v0.1 §7.1, §3.4).
- `Retry-After` uses the rotating 1–3 s counter of v0.1 §7.2.
- The cap is one number per client, applied across all pools, and per process: during an executable-replacement overlap each process applies it on its own (§9.4). A per-pool map can be added later as an optional table without breaking configs.
- Lowering a cap on reload applies to new requests; running requests are never cut, and the counter may sit above the new cap until they end.
- The cap protects other clients from one client's burst only up to the pool's capacity; it is not fair queueing. Setting caps whose sum exceeds the pool's capacity is allowed and normal.

### 7.3 Prefix / KV-cache affinity: spike specification only

Conditional; first item to cut. Nothing here is implemented unless the spike passes.

**Why the first wording was harmful.** Keyed on a shared prefix such as a system prompt, affinity sends a whole product to one replica and destroys load balancing. The gain is per conversation: the cache worth hitting is the conversation's own history.

**Smallest form to evaluate.**

- The key comes from a client header naming the conversation. The proxy already sees `X-Conversation-Id` before stripping it (§5.1); whether to reuse that header or define a proxy-specific one is decided after the spike. The header is still stripped before forwarding.
- Second candidate for the key: the top-level body field `session_id`, which vLLM documents as a stable identity for the requests of one conversation. The body probe (v0.1 §5.4) could read it next to `model`, so clients would need no custom header. What the other engines do with the field is unverified (§14.2).
- Routing: a rendezvous hash of (key, upstream identity) ranks the eligible upstreams. The preferred upstream is honoured only while the share of its cap in use is within a small slack of the lowest in the pool; otherwise the pick is that of §7.6, which is least-in-flight when the caps are equal. Suspect ordering, caps, trials and fail-static rules of v0.1 §6.1 and §6.2 apply first and are unchanged.
- Queue waiters take any free slot: affinity never makes a request wait.
- A body-prefix key (hashing the start of `messages` via the raw span of v0.1 §5.4) is a fallback only if the spike shows value without a header.

**What the spike measures** (M21; needs at least two replicas per engine and long contexts, which the M7 rig did not have):

1. Warm versus cold time to first token per engine at several history lengths (for example 2k, 8k, 32k tokens).
2. Cache hit rate of least-in-flight versus affinity with 2, 3 and 4 replicas, on a replayed multi-turn trace.
3. Cache survival under load: whether a conversation's prefix is still cached at its next turn when the replica runs near capacity.
4. p99 time to first token and throughput at 50, 80 and 100% load, both policies.
5. Whether a shared system prompt is already warm on every replica under least-in-flight (if so, only per-conversation history matters).

**Go / no-go rule (decided).** Cancel the feature if any of these holds: the median time-to-first-token gain on turns after the first is under about 20%; p99 time to first token or throughput worsens at 80% load or above; caches do not survive load (measurement 3).

### 7.4 Interference between clients (known, accepted)

Clients sharing a pool share its queue (v0.1 §6.1): a burst from one client can fill it and get another client's requests shed. They also share the health of its upstreams; §7.5 says what one client can still eject. The per-client cap (§7.2) limits how much of a pool one client can hold, and the access log names the client. Fair queueing is out of scope (§1.3).

### 7.5 One client's time-outs cannot eject an upstream on their own (issue #61)

**The problem.** In v0.1 three consecutive upstream failures without progress eject an upstream with reason `no_progress` and end the requests waiting on it (v0.1 §6.2). Nothing says whose failures they were: one client sending three requests that reliably time out, while no other stream is producing tokens, removes the upstream for 5–60 s and ends the other clients' waiting requests.

**The requirement.** With `[clients]` present, in a pool whose check proves generation (`generate`, the default), a series of failures completed by a request that ran into a proxy deadline is not enough for a `no_progress` ejection: evidence that does not come from a client's request must confirm it. A full hang must still be found, and not much later than in v0.1.

**What keeps the v0.1 rule.**

- Pools checked with `http`, with `off`, or whose check is inconclusive. Nothing there can tell a hang from one client's bad requests: an engine answers `200` on its liveness path while generation is hung (v0.1 §6.2). Issue #61 stays open for them (§14.3).
- A series completed by a failure that comes at once (a `5xx` head, a connection the engine closes, a protocol error), in every pool. An upstream that fails its requests at once but passes its canary, for example with a broken chat template, would always look the least loaded and attract the pool's traffic (v0.1 §6.2). One client that can make the engine close connections or answer `5xx` can therefore still eject it (§14.3). As in v0.1 §6.2, a series completed by a close or a protocol error also ends the other clients' waiting requests; one completed by a `5xx` head does not.
- `connect`, `check` and `trial` ejections, in every pool, except the `check` ejection of step 3 below.
- Every pool when there is no `[clients]`.

**The mechanism.**

1. **A time-out that completes the series starts a canary on that upstream at once**, instead of ejecting it. The canary takes over the `Slot` of the request that timed out, so it runs even when every `Slot` is taken. It is one of the checks of the health-check task (v0.1 §6.2), so the drain stops it. If the task cannot take it, because the drain has begun or the task has already returned, the `Slot` is given back at once and nothing is ejected: no `Slot` outlives the task in a canary that will never run. An upstream is still never checked twice at once: if a check of it is already running, that check decides instead, and a tick skips an upstream whose canary is still running.
2. **The canary decides.** If it passes, or if the upstream makes any progress while it runs, the upstream is not ejected. If it fails, the upstream is ejected with reason `no_progress`, and the requests waiting on it are left alone. One failure is enough also when the deciding check is a periodic one that was already running: it ejects, and does not only count towards the three failures of a `check` ejection. If the check failed because it could not connect, the ejection also sets `connect_ejected` (v0.1 §6.2), although its reason is `no_progress`: otherwise a stream opened before the ejection would, by its next progress, return to rotation an upstream that refuses connections. If it is inconclusive, the v0.1 rule applies.
3. **A second failure ends the waiting requests.** The probation that follows runs its own canary (v0.1 §6.2). If that one fails too, or a later one does, and the upstream has made no progress since the ejection, the requests waiting on it end with `503 upstream_ejected`, provided the pool still has a Healthy upstream, as in v0.1 §6.2. The ejection of step 2 is committed before the canary gives back its `Slot`, so no new request takes it and the probation canary finds one free (in fail-static one could, but there this step ends nobody). An upstream removed by a reload gets no tick, so no second canary, and once the drain has begun no canary runs at all: there the waiting requests end at their own deadline, or at the forced stop of the drain.

This amends v0.1 §6.2, where a failed check never ends a waiting request. It does so only here, after an ejection that a client's time-out started.

**What the code must keep.** v0.1 records an expired deadline, a close and a protocol error as one kind of failure. Before the response head and during the header hold it releases the `Slot` right after the verdict; in the body the `Slot` stays until hyper drops the body (v0.1 §5.1). Here only an expired deadline starts the canary, so a failure keeps its cause until the verdict in all three places, and when a canary starts, the request that timed out hands its `Slot` over instead of releasing it.

**Why two failures.** A single failed canary cannot tell a hung engine from one still working through the prompts that the client has just cancelled: both time out, and the length of the silence is the same. Ending the other clients' requests at that point would be the harm of issue #61 again. Never ending them would leave them on a hung engine until their own deadline (`ttft` 60 s, `request_total` 300 s), counted in their client's cap (§7.2) all the while.

**Timing with the defaults.** A full hang is ejected at most one `health_check.timeout` (5 s) later than in v0.1. If nothing was ejected in the last 10 minutes, the waiting requests end 10 to 20 s after the ejection when the canary times out: the cooldown (5 s), the wait for the next tick (up to 10 s) and the canary's time-out (5 s). When the deciding check is a periodic one that was already running, and it times out, they end after either about 10 s or about 20 s: the ejection comes 5 s after a tick, so the cooldown ends within milliseconds of the next one, and the second canary runs then or at the tick after (v0.1 §6.2, residual limits). A canary that a time-out starts is not tied to the ticks. After repeated ejections the cooldown is longer, up to 60 s, and their own deadline can come first.

**What it gives up.** A hang of particular requests only is no longer ejected; each of those requests ends at its own deadline. A healthy engine that stays busy with cancelled prompts for 10 to 25 s after the time-out, depending on when the checks run, fails both canaries (§14.3).

**Open, to answer in M17: a long prefill.** v0.1 measured canaries that time out behind one long prompt the engine is still working on, although it has free slots (v0.1 §6.2, §9.2). That was without a GPU; the runs on a GPU did not reach the case (§14.2). v0.1 only documents it, because there it takes three failed checks and ends no request. Here it does more harm: once time-outs have completed a series, one failed canary ejects, and a second ends the waiting requests, which can include the prompt in prefill. A candidate exists for the periodic check: while requests wait for their first byte, a failed check ejects only after `ttft` of silence. Its price is that a hung engine with waiting requests is found later. It does not settle the deciding canary, which starts after a time-out:

- after a `ttft`, if the upstream made no progress since that request was dispatched, the silence is already `ttft` long, so the candidate holds nothing back and one failure ejects;
- after a shorter silence, for example an `inter_token_idle` (15 s), it would leave a hung engine with waiting requests in rotation until `ttft` (60 s), against the requirement above.

M17 therefore needs an answer of its own for the deciding canary, beside the one for the periodic check.

### 7.6 `max_in_flight` per upstream (D28)

- Each upstream has one cap: its own `max_in_flight`, or the pool's. Every rule of v0.1 that reads the cap (the pick, the queue, the canary's `Slot`, fail-static) reads that one. The cap belongs to the configuration snapshot, not to the upstream state that a reload reuses (v0.1 §3.3).
- Among the candidates of v0.1 §6.1, in the same order of preference, the pick takes the upstream with the smallest share of its cap in use (`in_flight` / cap), ties broken by the rotating offset. With equal caps this is the least-in-flight of v0.1. The affinity slack (§7.3) uses the same measure.
- **Trying a new version of a model.** An upstream with a small cap in the same pool holds, under load, a share of the requests in flight close to its share of the pool's total cap; its share of all requests is lower if it answers more slowly. At low load the rotation gives it about one request in N. The cap bounds how many requests it holds; it is not an exact percentage.

---

## 8. Timeouts and error contract

### 8.1 Timeouts (additions to v0.1 §7.1)

| Key | Default | Clock | On expiry |
| --- | --- | --- | --- |
| `tls.handshake_timeout` | 10 s | after the `ConnPermit`, running the handshake | connection closed, no reply |
| `connect` (existing) | 2 s | now also covers the upstream TLS handshake for `https` upstreams | as v0.1 |

**Slow-head exposure restated.** v0.1 §7.1 bounds a slowly sent request head (held up to `client_idle`, 120 s) by `max_connections` and by deployment "on a private network or behind a TLS terminator". With `[tls]` the proxy is the terminator, so that second bound no longer exists. Authentication does not help either: it runs after the head is complete. The exposure is bounded by `max_connections`, by `handshake_timeout` before the head (§6.3), and by `client_idle` for the head itself. After the handshake a client can also make rustls hold an unfinished handshake message without sending any request, under the same two bounds, `max_connections` and `client_idle`: about 1 GB at the default 10,000 connections, by the prototype figure of §6.4. The deployment rule becomes: the data port is reachable only from the products' backends (a firewall or security group), not from end users. Lowering `client_idle` trades exposure against the client keep-alive race of v0.1 §7.1.

### 8.2 Errors (additions to v0.1 §7.2)

| Condition | Status | `type` | `code` | Extra |
| --- | --- | --- | --- | --- |
| Missing, malformed or unknown client key | 401 | `invalid_request_error` | `invalid_api_key` | `WWW-Authenticate: Bearer` |
| Client over its `max_in_flight` | 429 | `rate_limit_error` | `client_concurrency_exceeded` | `Retry-After` |
| Upstream TLS verification or handshake alert on every attempt (three in a row eject the upstream, §5.2) | 502 | `server_error` | `upstream_unavailable` | |

The `401` message is the same for every reason, so a client cannot tell a malformed key from an unknown one; the reason goes to the metric only. Every proxy reply from step 2 of §3.5 on carries the request id when `request_id_header` is set (§5.1). The `401` and `429` rows are sent before the body is read and carry no `Connection: close` (v0.1 §7.2).

---

## 9. Process lifecycle

### 9.1 Startup (changes to v0.1 §8.1)

- Step 1 gains the `keygen` subcommand (§3.4), which exits before any configuration is read.
- Step 3 (load config) also loads the certificate, the private key and `upstream_ca_file` files, reads each pool's `api_key_env`, and builds the TLS acceptor into the first snapshot.
- Step 5 (bind) sets `SO_REUSEPORT` on the data listener when `reuse_port = true` (§9.4). The admin listener never gets it: two processes answering one `/readyz` or `/metrics` would make readiness meaningless. Both listeners are bound together and any bind failure exits non-zero, so a second instance needs its own admin address, given with `--admin-addr` (§3.4).

### 9.2 Accept loop and drain registration (D19)

Today the connection is registered for drain synchronously, before the spawn. An async handshake cannot run there, and hyper's connection does not exist until the handshake ends.

v0.2 requires (D19):

- **Registration before the spawn.** The drain registration is taken in the accept loop, synchronously, before the spawn, and moved into the task; after the handshake the connection is registered with it. A connection accepted before the shutdown signal is therefore always seen by the drain, as v0.1 relies on. A registration created inside the task after the signal would never see it (§14.1, B1).
- **Handshake abandoned on drain.** A registration held during a handshake keeps the drain waiting, so the handshake also observes the start of the drain: when the drain begins, a handshake in progress is abandoned and its connection closed, which releases the registration. Without that, the drain would wait up to `handshake_timeout` for connections that can never carry a request.
- **No missed drain.** A task first polled after the drain began must see it at once. For the start of the drain v0.1 §8.1 has only a phase to read, which wakes nobody; its one notification is for the forced stop. The mechanism needs both halves: the state must be readable, or a task not yet polled would miss the announcement and hold the drain up to `handshake_timeout`, and its change must wake every handshake already waiting. The registration itself offers no way to observe that shutdown began (§14.1, B1).

An abandoned handshake is counted with the result `abandoned` (§11).

### 9.3 Reload (additions to v0.1 §3.3)

- **One snapshot.** Step 1 reads the TOML, the certificate and private key, every `upstream_ca_file`, validates all of it (from M14 an expired certificate rejects the reload, §3.2), and builds the TLS acceptor and the client digest table. Any failure rejects the whole reload. Step 3 swaps one snapshot holding all of it (D23). The reload runs on the async runtime, so files are read without blocking it and the PEM is parsed from memory.
- A reload whose file has no `[clients]` table while the running snapshot has one is rejected (§3.3).
- **Clients are reconciled by name**, like upstreams by identity on reload: a name still alive keeps its state (in-flight count, metrics) whatever its digests or cap become; a new name gets fresh state; a removed name's state lives until its last request drops its guard. A renamed client is a new client.
- **The state of an upstream that a reload reuses holds no connection setting beyond the host and port that identify it.** Its scheme and CA belong to the snapshot, like its cap (§7.6). Kept in the reused state, a change from `http://` to `https://` would be accepted and have no effect.
- New handshakes use the acceptor of the snapshot loaded at accept; established TLS connections keep their certificate until they close. Every reload, also of unchanged files, builds a new acceptor with an empty session cache, so a client that would have resumed a session makes a full handshake once.

### 9.4 Replacing the executable without refusing new connections

**The gap.** v0.1 §8.1 drops the data listener at drain step 1. During an upgrade (stop the old process, start the new one) new connections are refused from that moment until the new process has bound, and the old process may take up to `drain` (30 s) to exit. Clients retry connection errors, but an upgrade should not depend on that.

**Per-upstream `max_in_flight` during overlap.** While two processes serve, each admits up to `max_in_flight` per upstream on its own, so an engine can see up to twice its cap. In practice the old process only finishes what it holds (its listener is closed, its idle connections close, busy ones end after their response), so the excess is the old process's in-flight count at the switch, decaying over the drain. The excess queues inside the engine, raising time to first token; a canary of the new process can time out behind it and eject a healthy upstream for `check`, which never terminates waiting requests and is undone by the first real progress (v0.1 §6.2). Canary traffic doubles only between the start of the new process and the `SIGTERM` of the old one: v0.1 §8.1 step 1 stops the old process's health-check task at the start of its drain. The new process starts with fresh health state, every upstream Healthy.

**Every limit is per process.** Not only the per-upstream `max_in_flight` doubles: the per-client cap (§7.2), the pool queue, the body budget, the light-request cap and the connection count (`max_connections`) are each held by one process, so during the overlap each can reach up to twice its configured value. Invariant 4 (the proxy owns the queue) is weakened for the duration of the overlap, bounded by the old process's drain window (§14.3).

| Candidate | How | Refused connections | Interaction with `max_in_flight` and the canary | Cost |
| --- | --- | --- | --- | --- |
| A. Overlap with `SO_REUSEPORT` | Both processes set `SO_REUSEPORT` (`reuse_port = true`) on the data listener, each with its own admin address (`--admin-addr`, §3.4). Start the new one, wait for its own `/readyz`, then `SIGTERM` the old one. | None for new connections. On Linux, connections still in the old listener's accept queue when it closes are reset unless `net.ipv4.tcp_migrate_req = 1` (Linux 5.14 and later), which moves them to another listener of the group. | Overlap for the drain window, as above. | One socket option, a flag and a per-instance admin address. Needs both processes under the same user. Under systemd: two instances of a template unit named after their admin port (`pinchline@9091`, `pinchline@9092`, with `--admin-addr 127.0.0.1:%i`), alternated at each upgrade. Under Docker Compose: two services with host networking, because Compose has no start-first update for one service and two containers cannot publish the same host port. macOS semantics differ (unverified, §14.2); Linux only. |
| B. Listener handoff by exec | On a signal the old process starts the new binary with the listening socket inherited (descriptor passed by environment), the new one accepts on the same socket, and the old one stops accepting and drains. systemd socket activation is the variant where systemd holds the socket. | None: one socket, one accept queue, nothing is reset. | Same overlap. | Process supervision gets harder: the main PID changes (systemd needs `PIDFile` or `NotifyAccess`), and in a container the old process is usually PID 1, whose exit stops the container, so it does not apply to container upgrades at all. Plain socket activation with `Restart` stops the old process before the new one starts, so connections wait in the backlog for the whole drain. |
| C. Documented active-passive pair | Two proxies behind a virtual IP (keepalived/VRRP) or a load balancer; upgrade the passive one, switch, drain the old. | None if the switch waits for readiness. | If both are active (load balancer), the per-upstream `max_in_flight` guarantee is broken permanently unless each proxy's caps are halved; active-passive keeps it intact except during the switch. | An external component (optional, not mandatory). The most operational weight. |

**Decision: A, overlap with `SO_REUSEPORT` (`reuse_port = true`).** The table above is the record of the alternatives. A keeps the process model of v0.1 (no descriptor passing, no change of main PID) and composes with the existing drain unchanged. It does change supervision: under systemd the proxy runs as alternating instances of a template unit, under Compose as two services, and each instance has its own admin address, given on the command line, so one configuration file serves both. Its `max_in_flight` overshoot is the same as B's and is bounded by the drain. Under Docker it needs host networking, because two containers cannot publish the same host port; GPU hosts commonly use it. Candidate C (active-passive pair) remains the documented answer for deployments that cannot use host networking. The README documents the systemd and Compose procedures, the per-instance admin address and the `tcp_migrate_req` setting. It also warns that nothing detects two instances left running, which doubles every limit for as long as they do: only one systemd instance is enabled at boot, and the second Compose service sits behind a profile, because a service without one always starts. Prometheus scrapes both admin addresses and alerts only when neither answers.

**What the overlap guarantees.** No refused new connection, not "no failed request". Every drain closes idle keep-alive connections (v0.1 §8.1 step 2), so a request a client sends on a reused connection at the moment it closes can still fail, as with any keep-alive server; clients retry such errors. Enabling `reuse_port` for the first time needs one classic restart, because the running process's listener was bound without `SO_REUSEPORT` and a second process cannot join it; `reuse_port` is also not reloadable (§3.3).

### 9.5 Admin listener

The admin listener still has no authentication and no TLS (v0.1 §8.1). In v0.2 its `/metrics` exposes client names (§11), which is more than v0.1 exposed. Decision: option (a). The listener stays unauthenticated and the README documents a private bind (loopback, or an interface reachable only by the scraper), as v0.1 already does; client names are not secrets and the default bind is loopback. There is no admin token in v0.2; an optional bearer token (`admin_token_sha256`, checked like a client key) can be added later without breaking configs.

---

## 10. Module contracts

Module contracts for the new pieces (TLS acceptor, client authentication and cap, upstream transport, client registry) are specified in the plan of the milestone that adds them (§13), from §5–§9 of this document, not here.

---

## 11. Observability

v0.2 adds series to the v0.1 exposition and fields to its access log.

**Metrics (additions to v0.1 §8.2).** The `client` label is a configured client name, so cardinality is bounded by the config; series live as long as the client's state (matching the v0.1 metric lifecycle).

| Metric | Type | Labels |
| --- | --- | --- |
| `pinchline_client_requests_total` | counter | `client`, `outcome` |
| `pinchline_client_in_flight` | gauge: requests holding a per-client cap slot | `client` |
| `pinchline_auth_failures_total` | counter, no client label | `reason` = `missing` \| `malformed` \| `unknown` |
| `pinchline_tls_handshakes_total` | counter: downstream; always listed with every result, at 0 without `[tls]` | `result` = `ok` \| `timeout` \| `error` \| `abandoned` (drain began during the handshake, §9.2) |
| `pinchline_tls_certificate_expiry_timestamp_seconds` | gauge: `notAfter` of the leaf in use, read with `x509-parser` (§16) | |
| `pinchline_upstream_tls_errors_total` | counter | `pool`, `upstream` |

A handshake counted as `error` is not always a fault of the proxy or of its certificate. The result also covers a handshake whose writes hit `client_write_stall`, a cleartext client, and a peer that connects and closes, such as the TCP health check of a load balancer. An alert should look at its rate against that of `ok`, not at its value.

`pinchline_upstream_max_in_flight` (v0.1 §8.2) reports the upstream's own cap where it has one (§7.6).

`pinchline_upstream_ejections_total` (v0.1 §8.2) gains the `reason` value `tls` (§5.2). Certificate expiry is alerted on from the gauge; the proxy has no expiry-ahead warning of its own.

New `outcome` values: `unauthorized` (`401`) and `shed_client_cap` (`429`). Rejection by the cap is that outcome, not a separate counter. Requests that fail authentication are counted in `pinchline_requests_total` with `pool="-"` and in `pinchline_auth_failures_total`, never under a client.

**Access log (additions to v0.1 §8.3).** The client name, or `-`; the id of §5.1 as `request.correlation_id`, a string, absent when the request has none: `request_id_header` is not set, the target check rejected it, or its handler never ran (v0.1 §9.2). `request.id` stays the integer counter of v0.1 in every case. Never the key, the digest, or the `Authorization` header. Lifecycle lines: certificate loaded (subject and `notAfter`, no key material) and certificate already expired at start (§3.2), both added by M14; authentication off on a non-loopback listener (once per load). No warning ahead of expiry: alerting uses `pinchline_tls_certificate_expiry_timestamp_seconds`.

---

## 12. Testing (additions to v0.1 §9)

- **TLS integration:** in-process proxy with a test certificate generated at test time (a dev-dependency, §16) and a rustls client; every v0.1 relay and cancellation test that matters for transport runs once over TLS (unary, SSE, and chaos 1, whose phases include the header hold).
- **Stall wrapper over TLS:** chaos 2 and the 25 MiB at 1 MB/s non-eviction test re-run with the stall wrapper below TLS; the `close_notify` write is bounded by `client_write_stall`.
- **Library guards:** tests that fail when a dependency upgrade changes what D19, §6.2 and §6.4 rely on: the TLS write returns `Pending` only when no plaintext was accepted; shutdown writes `close_notify` through the inner write; rustls buffers at most 64 KiB of outgoing data; dropping an accept future closes the socket; a drain registration that is not watching a connection yet keeps the drain waiting, and one that starts to watch after the signal still closes its connection.
- **Auth unit tests:** header forms, prefix and length rejection before hashing, digest table construction and duplicate rejection, `Debug` without keys, `keygen` output parses back.
- **Upstream TLS:** a TLS mock engine; zero-linger reset after an abort over TLS; early upstream response deferral; wrong CA fails the connect, three in a row eject with reason `tls`, and a wrong CA on every upstream ends in fail-static.
- **Test harness.** The raw client becomes generic over its stream in M13. The mock engine takes more work in M23: its script and its disconnect monitor share one TCP socket and use its readiness, which a TLS stream does not offer, and it must still tell a `FIN` from a reset on the socket below TLS.
- **Real engine (M21):** a spike producing findings, as M7 did.
- **Health rules without `[clients]` (M17):** the v0.1 health and ejection tests run unchanged.
- **Privileged overlap test (M20):** needs `net.ipv4.tcp_migrate_req`, a sysctl the test process cannot set itself (it needs root in the network namespace). It runs in a Linux container started with that sysctl set (for example `docker run --sysctl net.ipv4.tcp_migrate_req=1`, then `=0`), is `#[ignore]` in the normal suite, and is a documented manual step of M20's acceptance unless a CI job is added for it. It is not part of the gate.
- **Gate:** unchanged (`./scripts/verify-rust.sh`, `/hot-path-review`).

---

## 13. Implementation plan

Milestones continue from `v0.1.0`: each milestone has a scoped design/test plan, independent tests, and independent review before merge. **High-scrutiny units**: M13 (TLS), M15 (client authentication), M16 (per-client caps reconciled across reloads), M17 & M19 (health state machine and admission), M20 (`SO_REUSEPORT` overlap), M23 (HTTPS upstreams), and M24 (end-to-end integration).

| # | Deliverable | Done when (acceptance criteria) |
| --- | --- | --- |
| **M12** | Withdrawn: shipped in v0.1. | |
| **M13** TLS downstream *(hard unit)* | `[tls]` config and validation, with the certificate and the key loaded at start, at every reload and by `--check-config`, read without blocking the runtime and parsed from memory; TLS acceptor in the reloaded snapshot, with `aws-lc-rs` and PEM through `rustls::pki_types`; no adding or removing `[tls]` by reload; handshake in the task with `handshake_timeout`, drain registration before the spawn with the handshake abandoned on drain (including a task first polled after the drain began), stall wrapper below TLS (D18), ALPN `http/1.1` only, handshake counter with `abandoned`. Until M14 the expiry is not read: an expired certificate loads silently, at start and at reload, so no release is made between M13 and M14. | Unary and SSE relay byte-exact over TLS; a stalled handshake is closed at `handshake_timeout`; a connection accepted before shutdown is drained; a handshake in progress, or spawned after the drain began, is abandoned at once, and several open handshakes are all abandoned at the start of the drain; ALPN offers only `http/1.1`; client abort resets the upstream within 50 ms over TLS, also when the client leaves with a `FIN` or a `close_notify` instead of a reset; a slow reader is evicted and a healthy 25 MiB download is not, over TLS; eviction records outcome `slow_reader`; `close_notify` to a non-reading client is bounded by `client_write_stall`; a client still sending its body when the proxy answers early reads the whole answer and `close_notify` over TLS, and its connection then ends within the bounds of v0.1 §4.3; a certificate replaced on disk serves new handshakes after a reload, while established connections keep the old one; an unreadable or undecodable file, a mismatched key and certificate, and adding or removing `[tls]` each reject the reload and keep the old snapshot; `--check-config` loads both files and rejects a mismatched pair; the library guards (§12) pass; cleartext suite unchanged, except for the new metric family in the exposition. |
| **M14** Certificate expiry | Expiry gauge read with `x509-parser`, expired certificate a warning at start and a rejection at reload, the lifecycle lines about certificates (§11). README for `[tls]`: how the service user reads the key, under the shipped systemd unit (`DynamicUser=yes`) and in the nonroot container, and the `SIGHUP` after a renewal. First step: check that `x509-parser` and its transitive dependencies pass `cargo deny check` and build on the MSRV; if not, a small fuzzed DER walk to the validity field replaces it, after this document is revised. | An expired certificate rejects the reload and keeps the old snapshot; an expired certificate at start warns and serves; the expiry gauge equals the generated certificate's `notAfter`; the reload and `--check-config` criteria of M13 still hold, as regression tests. Fallback only: the DER walk never panics on a fuzz corpus. |
| **M15** Client keys *(hard unit)* | `[clients]` config, digest table, authentication at [A] in the order of §3.5 for routed and light requests, `401` with `WWW-Authenticate`, `Authorization` removal when on, `keygen`, outcome `unauthorized`, auth failure counter, warning when off on a non-loopback listener. `keygen --digest`; an empty `[clients]` table refused, and a reload that removes the table rejected (§3.2–§3.4). README: `[clients]` goes before `[pools]` in every example (§14.3), CORS (§3.5), existing keys (§3.4). | Missing, malformed, repeated-header and unknown keys get `401` with `WWW-Authenticate`, and a malformed key is rejected without hashing; two digests of one client both authenticate; light requests need a key when auth is on; an unauthenticated request to an invalid or disallowed path gets `401`, not `400`/`404`; the client's `Authorization` is never forwarded when auth is on; a removed key fails the next request while its running stream completes; no `[clients]` means no authentication, with one warning per load on a non-loopback listener; `keygen` output round-trips; `keygen --digest` gives the digest of a key read from standard input, with or without a trailing newline, and refuses one of another format; an empty `[clients]` table is refused at load and by `--check-config`; a reload that removes `[clients]` is rejected with an error that says how to revoke a key, and one that adds it turns authentication on; a bodyless `OPTIONS` without a key gets `401`; the client table's `Debug` shows no key or digest; an unauthenticated request reserves no body budget. |
| **M16** Per-client cap and metrics *(hard unit)* | Per-client state reconciled by name, cap guard, `429` + `Retry-After`, outcome `shed_client_cap`, per-client metrics, client name in the access log. | A client over its cap gets `429` with `Retry-After`; the cap is one count across all pools; queued requests count toward it; light requests do not; the count is released when a client aborts while queued; client state survives reload by name; lowering a cap cuts no running request; client metric labels stay bounded. |
| **M17** One client's time-outs cannot eject an upstream *(hard unit)* | §7.5: the canary a time-out starts, the ejection it confirms, and the end of the waiting requests after a second failure. First step: the owner decides the answer to the long prefill of §7.5, for the periodic check and for the deciding canary, and v0.1 §6.2 is revised for it and for the health state M17 needs (§14.2). | With `[clients]` and the `generate` check: a client whose requests all time out on an engine that passes its checks neither ejects it nor ends another client's waiting request; a fully hung engine is still ejected, with traffic from one client only and with every `Slot` taken, and the other clients' waiting requests then end with `503 upstream_ejected` when the probation canary fails too, or keep waiting when no other upstream is Healthy; progress during the first canary prevents the ejection even if that canary fails; an engine that fails the first canary and then makes progress returns to Healthy, and no waiting request is ended; a check already running when the time-out comes decides in place of a new canary, and its single failure ejects with `no_progress`; when the deciding check could not connect, progress of a stream opened before the ejection does not return the upstream to Healthy; a drain that begins while the canary runs ends it, and a time-out that comes when the drain has begun starts no canary and leaves no `Slot` held; an engine working on a long prefill with free slots behaves as the answer of the first step says; every criterion holds whether the second canary runs at the next tick or at the one after (§7.5, timing); an upstream that fails every request at once but passes its checks is still ejected. All other `connect`, `check` and `trial` ejections, and pools checked with `http`, `off` or inconclusively, behave as in v0.1. |
| **M18** Engine key at pool level | Pool `api_key_env` read at start, `Authorization` set on the data path, check-key precedence, the load error without `[clients]` and its opt-in (§3.2). Rotation without refused connections depends on M20 (§3.1). | The engine key reaches the engine on the data path and on health checks; an unset `api_key_env` is rejected at load; with no `[clients]` and a non-loopback listener a pool `api_key_env` is refused, and accepted with `allow_engine_key_without_clients = true`, which is itself refused together with `[clients]`; a reload keeps the key read at start; the check-key precedence of §3.1 holds; a client that sends `Connection: authorization` does not remove the engine key; the key appears in no log or `Debug` output. |
| **M19** `max_in_flight` per upstream *(hard unit)* | An upstream as a URL or a table (§3.1), its own cap, the pick by share of the cap (§7.6), the cap in `pinchline_upstream_max_in_flight`. | A v0.1 file loads unchanged and the pick is that of v0.1 with equal caps; no upstream goes above its own cap under concurrent load, canary included; with caps 64 and 16, 40 requests held open sit 32 on one upstream and 8 on the other (the lowest bare `in_flight` would give 24 and 16); a reload that changes one upstream's cap applies to new admissions and cuts no running request; an invalid cap or an unknown key is refused at load and by `--check-config`; the error for an unknown key, a missing `url` or a value of the wrong type gives its line, and names the key or, for a wrong type, the type expected. |
| **M20** Executable replacement *(hard unit)* | Overlap with `SO_REUSEPORT` (`reuse_port = true`, §9.4) on the data listener only, `--admin-addr` (§3.4), README procedures for upgrades under systemd and Compose with the warnings of §9.4, and for both engine-key rotation procedures (§3.1). | Two processes with `reuse_port` both accept; a second instance started from the same file with `--admin-addr` binds, reports ready and accepts a `SIGHUP`; `--admin-addr` works with a file that has no `admin_addr`, and an address that `admin_addr` could not have is refused, by `--check-config` too; the old process drains while the new one serves; both engine-key rotation procedures relay zero engine `401`s during the overlap. Outside the gate (§12): with `max_connections = 1` and one held connection, a parked connection in the old listener's accept queue is served with `tcp_migrate_req = 1` and reset with `0`, after `SIGTERM`. |
| **M21** Real-engine spike: upstream TLS, affinity, request id | No production code. Per engine: native TLS support or sidecar; `FIN`/close order, reset reaction, cancellation latency, and early response relay over TLS; handshake time and engine CPU per handshake, with and without resumption; whether 2 s `connect` fits; whether the engine logs or echoes `X-Request-Id`; whether it accepts several API keys at once; what it does with the body field `session_id` (§7.3). The affinity measurements and go/no-go rule of §7.3, on at least two replicas with long contexts. | Findings written into §14 of this document; any that contradict §5–§8 are fixed here before M22 starts; the affinity decision recorded. |
| **M22** Request id | `request_id_header` in both directions and in proxy replies, assigned at step 2 of §3.5, with the M21 findings on how each engine treats the header. | The id is forwarded upstream and returned to the client; a client-supplied id is replaced; a client that names the header in `Connection` does not remove it; proxy-generated errors (including `401` and `429`) carry it; a target-check rejection carries none; with no `request_id_header` no header is added; reserved names are refused at load. |
| **M23** HTTPS upstreams *(hard unit)* | Upstream transport plain or TLS over `UpstreamIo` (D26), handshake inside `connect`, TLS connect failure with its own ejection series and reason `tls`, `upstream_ca_file`, checks over TLS. | An `https` upstream relays byte-exact; an aborted exchange resets the TCP connection; an early response is relayed through upstream TLS; the handshake counts against the `connect` deadline; three consecutive TLS failures eject with reason `tls`; a wrong CA on every upstream ends in fail-static, not an empty pool; a TLS failure in a health check counts as a failed check; a reload that changes only the scheme of an upstream applies to the next request and the next check, and keeps its health and its counts; the request-body reservation is bounded by the rustls buffer. |
| **M24** Affinity *(hard unit; only if M21 passes)* | The smallest form of §7.3. | Criteria set in the M24 plan from the M21 findings; at least: preferred upstream honoured within slack, the pick of §7.6 outside it, waiters take any slot, affinity header stripped. |
| **M25** Soak with TLS and added latency | 10k-stream soak over TLS (both sides where configured), per-stream memory with rustls, handshake CPU on the relay threads (§6.3), fd count. The latency the proxy adds: the same load sent straight to the engine and through the proxy, cleartext and over TLS, comparing time to first token, gap between chunks and unary duration at p50 and p99, on an engine with fixed response times and with load below `max_in_flight`, so that neither the engine nor the proxy's queue is what is measured. The eviction band of v0.1 §5.2 over TLS, beside a cleartext run with the same tool. | Measured numbers recorded in §6.2, §6.3, §6.4 and §14, with commit, hardware and command, and no raw captures in the repository; placeholders removed; the handshake mitigation of §6.3 adopted only if the measurement shows a need, after this document is revised. |

---

## 14. Assumptions

### 14.1 Checked against documentation or source

Only the facts that bear on the decisions above are kept; numbers are stable references.

| # | Assumption | Result |
| --- | --- | --- |
| B1 | `GracefulShutdown::watcher()` returns an owned `Watcher` that can be moved into a task and later `watch` a connection; `shutdown()` waits until every receiver is dropped; the `Watcher` offers no way to observe that shutdown began. (D19) | Holds (hyper-util 0.1.22 `server/graceful.rs`, installed source); guarded in M13. |
| B2 | tokio-rustls `poll_write` returns `Pending` only when no plaintext was accepted, and `Ready(n)` otherwise even if TLS records are still unwritten; rustls buffers up to 64 KiB of outgoing data by default. (D18) | Holds (tokio-rustls 0.26.6 `common/mod.rs`; rustls 0.23.49 docs); guarded in M13. |
| B4 | The server `TlsStream::poll_shutdown` queues `close_notify` and writes it through the inner transport before shutting it down; an inner write error keeps its `io::ErrorKind`, so `TimedOut` from the stall wrapper still sets the stall mark. (D18) | Holds (tokio-rustls 0.26.6 `server.rs` and `common/mod.rs`); guarded in M13. |
| B13 | The data and the admin listener are bound together and v0.1 §8.1 step 5 exits non-zero on any bind failure, so two processes cannot share one `admin_addr`. (§9.4) | Holds (`Server::bind_with`, both calls to `Listener::bind`). |
| B14 | The client handshake future and the client TLS stream of tokio-rustls are 1104 bytes each, against 512 for the connect future of v0.1 and its limit of 660. (§5.2) | Measured: `size_of` of `Connect<TcpStream>` and `client::TlsStream<TcpStream>` in tokio-rustls 0.26.6; `connect` in `tests/futures.rs`. |
| B15 | With a serde `untagged` enum for "a URL or a table", an unknown key, a missing `url` and a wrong type all give `invalid value or syntax`, placed at the start of the array; a hand-written visitor gives the line of the fault, and names the unknown or missing key or the type expected. (§3.2) | Holds (`toml` 1.2.3). |

### 14.2 Unverified (to check in the milestone named)

- `aws-lc-rs` exposes SHA-256 and a system random generator usable directly, at the version rustls resolves. Read in the 1.20.0 source, not run (M15).
- rustls client resumption defaults and what TLS 1.3 resumption saves; ECDHE still performed (M21).
- rustls verifies an IP-literal server name against IP subject alternative names (M23).
- Which engines terminate TLS natively and how (vLLM and SGLang through their HTTP server's TLS options, llama.cpp only in builds with TLS support) (M21).
- Whether each engine logs or echoes `X-Request-Id` (M21, before M22).
- Whether each engine accepts several API keys at once, which rotation procedure (b) of §3.1 needs. Read, not run: llama.cpp takes a comma-separated list (README) and vLLM a list (0.11 and 0.20 source); SGLang has a single key (source) (M21).
- `net.ipv4.tcp_migrate_req` behaviour on the target kernels, and macOS `SO_REUSEPORT` semantics (M20).
- The early-response deferral reasoning over upstream TLS (§5.2) (M23).
- The v0.1 health state has room for what §7.5 needs (M17) and for the upstream TLS failure counter of §5.2 (M23). Every bit of the health word is assigned today (v0.1 §6.2), so v0.1 is revised first. For §7.5 two unused values look sufficient: the fourth value of the `silent` counter, for a canary that is still to decide, and the counters outside Healthy, always 0 today, for an ejection that a time-out started. The step from Probation to Ejected, lock-free today, would take the pool's lock when it ends waiting requests.
- How long real engines stay busy with cancelled prompts. The only figure is 16.8 s, on llama.cpp with a CPU (v0.1 §9.2), and it decides how often the false positive of §14.3 can happen (M21).
- Whether a canary times out behind a long prefill on a GPU, with free slots, and for how long. Measured only without a GPU, on llama.cpp and vLLM. v0.1 also ran one prompt at a time on a GPU, up to 30,000 tokens on a 0.5B model, but each ended within about 2 s and no canary was sent (v0.1 §9.1); an answer needs a prefill that stays silent for longer than `health_check.interval`. It decides how much the open point of §7.5 matters (M17).
- `x509-parser` and its transitive dependencies pass `cargo deny check` and build on the MSRV; if not, M14 uses the fallback of §13 (M14).
- What SGLang and llama.cpp do with the body field `session_id`: use, ignore or refuse it (M21).
- The CPU cost of handshakes on the threads that relay tokens, and whether it calls for the mitigation of §6.3 (M25).
- Any number in §6.3 and §6.4, prototype figures included, and the eviction band over TLS (§6.2) (M25).

### 14.3 Known limitations accepted for v0.2

- **Issue #47.** A client trickling just above the eviction rate can hold a `Slot` for as long as an SSE response runs, because it has no total deadline. Every other response, that of a light request included, is cut at its absolute deadline (v0.1 §7.1, §9.2). With authentication on, only key holders can do this, the access log names them, and their own `max_in_flight` bounds how many `Slot`s they can pin.
- **Clients interfere through a shared pool** (§7.4): through its queue, and through its health in the cases of the next point.
- **Issue #61 stays open in pools checked with `http`, `off` or inconclusively** (§7.5): there, one client's requests that time out can still eject an upstream, or fail its trial. With `generate` it stays open in two cases: a client that makes the engine close connections or answer `5xx`, and an engine still busy with that client's cancelled prompts, which fails the first canary although it is healthy and leaves the rotation until it makes progress. If it is still busy when the second canary fails, at least 10 s after the first with the defaults, the other clients' waiting requests end too; prompts cancelled in between keep it busy longer. A long prefill that is still running can have the same two effects; M17 answers that case, or it is listed here (§7.5).
- **Executable replacement overshoot**: during an overlap every limit is held per process, so an engine can see up to twice its `max_in_flight`, and the per-client cap, the pool queue, the body budget, the light cap and the connection count can each reach twice their value; invariant 4 is weakened for the duration of the overlap (§9.4).
- **Executable replacement guarantees no refused new connection, not that no request fails**: a request sent on a keep-alive connection the drain closes can fail; enabling `reuse_port` for the first time needs one classic restart (§9.4).
- **llama.cpp's completion control is relayed.** `POST /v1/chat/completions/control` ends the reasoning of a running completion that set `reasoning_control`, for whoever knows its id (v0.1 §9.2). A client key does not tie a completion to its owner, so this holds with `[clients]` on. It is accepted while clients are trusted, and weighed again before mutually untrusted tenants are served.
- **Admin listener** without authentication exposes client names (§9.5).
- **A restart from a truncated file can start without authentication.** Only a reload can compare the file with what is running (§3.3). If the cut removes `[clients]` and leaves a valid file, the process starts open, with one warning unless the listener is loopback, or refuses to start if a pool still sets an engine key and the listener is not loopback (§3.2). With `[clients]` before `[pools]`, as in every example, a file cut inside or before `[clients]` has no pool and does not load.
- **A loopback `listen_addr` is not proof of a private port** (§3.2): a gateway or TLS terminator on the same host can expose it, and the proxy cannot see that.
- **Slow-head exposure** with TLS on is bounded only by `max_connections`, `handshake_timeout` and `client_idle` (§8.1).
- **An idle connection over TLS closes without `close_notify`** (§6.2). RFC 9112 §9.8 requires a server to attempt the closure alert, but hyper reports the `client_idle` time-out as an error and the stream is dropped without a shutdown. The client sees an incomplete close on a connection that has no response in progress. No response is truncated: those before it ended by their own length or last chunk. A response that only the close delimits, which an HTTP/1.0 client gets when its length is unknown, ends with a shutdown and does send the alert.
- **Upstream TLS misconfiguration** (a wrong `upstream_ca_file`) ejects every upstream of the pool with reason `tls`, which puts the pool in fail-static, and the pool keeps answering `502` until the file is fixed (§5.2); visible in the metric and the log.
- The limitations of v0.1 §9.2 still hold, except where §7.5 changes them.

---

## 15. Open questions (for the owner)

None to answer before M17, whose first step puts the long prefill of §7.5 to the owner. Numbers are stable references.

| # | Question | Decision | Why not the alternatives |
| --- | --- | --- | --- |
| 1 | Engine key per pool or per upstream | Per pool (§3.1) | A per-upstream key would still need a new process, because the environment is read at start. It can be added later without breaking a file. |
| 2 | Admin address of the second instance during an overlap | `--admin-addr` on the command line (§3.4, §9.4) | One file per instance would let the two drift apart. `SO_REUSEPORT` on the admin listener would let either process answer `/readyz`. |
| 3 | Engine key with authentication off | A load error on a non-loopback listener, unless `allow_engine_key_without_clients = true` (§3.2) | A warning is easy to miss, and the proxy would lend the key to anyone who reaches the port. |
| 4 | CORS preflight with authentication on | `401`, no exemption (§3.5) | An exemption lets unauthenticated requests reach an engine and invites keys in web pages. It can be added later. |
| 5 | Removing `[clients]` by reload; an empty table | The reload is rejected; an empty table is a load error (§3.2, §3.3) | Any other reading lets a truncated file turn authentication off, or makes an empty table ambiguous. |
| 6 | Key format | Fixed, `plk_` and 64 hex characters, with `keygen --digest` (§3.4) | Accepting any string would allow weak keys and lose the check before hashing. **Hard to change after the release:** every stored digest depends on the prefix and on hashing the whole key. |
| 7 | How a `no_progress` ejection that a time-out completes is confirmed | A canary at once; the waiting requests end only when a second one fails (§7.5) | Failures from at least two clients never eject a hung engine that only one client uses. One failure per client in a time window still lets one persistent client eject. Both would store client identities in the health state. |

---

## 16. Planned dependencies (additions to v0.1 §2)

Chosen crates, each conditional on `cargo deny check` and the MSRV job before the milestone that adds it.

| Crate | Used for | From |
| --- | --- | --- |
| `rustls` (`default-features = false`, `aws_lc_rs`, `std`, `tls12`) | TLS both sides; PEM parsing through its re-export `rustls::pki_types` (D25) | M13 |
| `tokio-rustls` (`default-features = false`) | Async TLS streams | M13 |
| `x509-parser` | Leaf `notAfter` for the expiry gauge and the expired-certificate check of §3.2; an established parser over a hand-written one (matching v0.1's `serde_json` body probe); never takes part in certificate validation, which stays with rustls | M14 |
| `aws-lc-rs` | SHA-256 for client keys, random keys for `keygen`; already in the tree through rustls | M15 |
| `rcgen` and `pem` (dev-dependencies) | Test certificates and keys made at test time (§12) | M13 |

Deliberately absent: `rustls-pemfile` (unmaintained), `ring` (its rustls provider is deprecated, D24), `sha2` and `rand` (covered by `aws-lc-rs`), `webpki-roots` and `rustls-native-certs` (no built-in or system roots for upstreams), OpenSSL.
