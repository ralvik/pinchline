# Plan M13: TLS downstream

Design: `docs/architecture-v0.2.md` §1.4, §3.1–§3.3, §4, §6.1–§6.5, §8.1, §9.1–§9.3, §11, §12, §13, §14, §16; `docs/architecture.md` §4.3, §5.2. Invariants touched: 1, 2, 5, 6.

**Rule for every phase brief.** Before reading or editing Rust code, load the `LSP` tool with `ToolSearch("select:LSP")` and use it for definitions, references and callers, in particular `findReferences` on every signature the phase changes. An empty first answer means the index is not ready: retry. Fall back to text search if it does not work, and say so.

Every phase ends with `./scripts/verify-rust.sh` green and one commit. Commit messages carry no attribution trailer.

## Pre-flight

### Interims

- **Retired:** the "Unused until TLS is added" note in `deny.toml`; the cleartext-only sentence of `AGENTS.md` §4.
- **Open until M14:** certificate expiry is not read. An expired certificate loads silently, at start and at reload.
- **Unchanged:** the admin listener stays cleartext. `README.md` and `SECURITY.md` describe v0.1.0 and change at the release.

### Dependencies

| Crate | Settings | Kind |
| --- | --- | --- |
| `rustls` 0.23.49 | `default-features = false`, `aws_lc_rs`, `std`, `tls12` | normal |
| `tokio-rustls` 0.26.6 | `default-features = false`, `aws_lc_rs`, `tls12` | normal |
| `rcgen` 0.14.12 | `default-features = false`, `aws_lc_rs`, `pem` | dev |

PEM parsing uses the re-export `rustls::pki_types`, so `rustls-pki-types` is not a direct dependency. None is banned by `deny.toml`. Checked on a copy: `cargo deny check`, the MSRV check, and the fuzz workspace lints, whose lock file changes.

### Decisions

- **D-1.** `Config` holds the verified chain and key; `Snapshot` holds the acceptor built from them, as it already holds the hyper builder. Only `Config::load` reads files; `Config::parse` refuses `[tls]`. Adding or removing `[tls]` by reload is refused.
- **D-2.** One generic `serve_http<S>` serves a cleartext or a TLS stream. The TLS branch of the connection future is boxed. No IO enum, no trait object, no branch per I/O call.
- **D-3.** `pinchline_tls_handshakes_total` is always rendered, with all four results from 0, like every other fixed counter. No condition in the renderer, and dashboards and alerts do not depend on the configuration. The golden exposition gains this family.
- **D-4.** The provider is `aws-lc-rs`, not `ring`: D24 of the design is revised. Its reason, that `aws-lc-rs` needs `cmake`, does not hold for 1.20.0 without FIPS: the static musl release was built in a container without `cmake`. `ring::default_provider()` is deprecated since rustls 0.23.48; `aws-lc-rs` is the rustls default, negotiates `X25519MLKEM768`, and also has the SHA-256 and the random generator that M15 needs. Cost: the static arm64 binary is 5.96 MB instead of 4.53 MB. It is given explicitly, by one function in production code. `ServerConfig::builder()` and `ClientConfig::builder()` are deprecated since 0.23.49: always use `builder_with_provider`.

### Assumptions

| Assumption | State |
| --- | --- |
| Silent client closed at `handshake_timeout`; drain during the handshake, or before the first poll, abandons at once; `h2`-only client fails; `[h2, http/1.1]` negotiates `http/1.1` | run, macOS and Linux arm64, paused time |
| Blocked `close_notify` ends after `client_write_stall`, TLS 1.2 and 1.3 | run, macOS and Linux arm64, paused time |
| Client abort resets the upstream in under 1 ms; slow reader evicted at 2.1 to 2.2 s with a 2 s stall; 25 MiB at 1 MiB/s not evicted; `413` during a 16 MiB upload read whole with `close_notify`, connection over after about 1 s | run, macOS and Linux arm64, real sockets |
| A reload serves the new certificate to new handshakes while an open stream finishes on the old one; a mismatched key and the removal of `[tls]` are refused | run, macOS and Linux arm64, real sockets |
| Static musl release build, `--version`, `--check-config config.example.toml` | run, Linux arm64, without `cmake` |
| `cargo deny check`, MSRV 1.98.0, `cargo udeps`, lint of the fuzz workspace | run, macOS |
| x86_64: the suite and the musl build | **not verified** |

## Phase 1: terminate TLS on the data listener

**Profile:** `rust-hard`.

**In:** the TLS material type, the acceptor in the snapshot, the handshake in the connection task, drain observation, the counter, the refusal to toggle TLS by reload, the library guards.
**Out:** the `[tls]` table and every file read. A file with `[tls]` is still refused as an unknown field, so it is never served in cleartext.

**Files**
- New: `src/tls.rs`, `src/config/tls.rs`, `src/config/tls/tests.rs`, `src/server/tests/tls.rs`, `src/test_support/test_cert.rs`, `tests/tls_assumptions.rs`.
- Changed: `Cargo.toml`, `Cargo.lock`, `fuzz/Cargo.lock`, `deny.toml` (note removed), `.github/dependabot.yml` (`rustls` and `tokio-rustls` in the `core-data-plane` group and in the exclusions of the other), `src/lib.rs`, `src/config.rs`, `src/config/validate.rs`, `src/state.rs`, `src/state/tests/rejection.rs`, `src/server.rs`, `src/server/tests.rs`, `src/metrics.rs`, `src/metrics/render.rs`, `src/metrics/render/tests.rs`, `src/test_support.rs`, `tests/common/mod.rs`, `tests/construction.md`, `tests/futures.rs`, `docs/architecture-v0.2.md`.

**Signatures**

```rust
// src/config/tls.rs, re-exported by src/config.rs
#[derive(Clone)] // Debug, PartialEq, Eq and Hash by hand
pub struct Tls { certified: Arc<rustls::sign::CertifiedKey>, handshake_timeout: Duration }
impl Tls {
    pub fn from_pem(chain: &[u8], key: &[u8], handshake_timeout: Duration) -> Result<Self, TlsError>;
    pub fn handshake_timeout(&self) -> Duration;
    pub(crate) fn certified(&self) -> &Arc<CertifiedKey>;
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TlsError { NoCertificate, InvalidCertificate, InvalidKey, KeyMismatch }
pub(crate) fn crypto_provider() -> CryptoProvider; // the one #[expect(deprecated)]

// src/config.rs: new field of Config; `validate` sets it to None in this phase
pub tls: Option<Tls>,

// src/tls.rs
#[derive(Clone, Debug)]
pub(crate) struct Acceptor { config: Arc<rustls::ServerConfig>, handshake_timeout: Duration }
impl Acceptor {
    pub(crate) fn new(tls: &Tls) -> Self;
    pub(crate) async fn accept<I>(&self, io: I, shared: &Shared) -> Option<TlsStream<I>>
    where I: AsyncRead + AsyncWrite + Unpin;
}

// src/state.rs
pub(crate) tls: Option<Acceptor>,      // Snapshot, built in `assemble`
drain: Notify,                         // Shared, next to `stop`
impl Shared { pub(crate) async fn draining(&self); }
pub enum FixedKey { /* ... */ Tls }    // "tls"
fn fixed_key_changed(&self, config: &Config, serving: &Snapshot) -> Option<FixedKey>;

// src/metrics.rs
pub enum HandshakeResult { Ok, Timeout, Error, Abandoned } // ALL, index, label as ReloadResult
impl Metrics {
    pub fn tls_handshakes(&self, result: HandshakeResult) -> u64;
    pub(crate) fn record_tls_handshake(&self, result: HandshakeResult);
}

// src/server.rs
fn data_connection<I>(io: I, snapshot: &Snapshot, shared: Arc<Shared>, graceful: &GracefulShutdown)
    -> impl Future<Output = ()> + Send + 'static + use<I>;
struct Marks { stall: StallMark, unread: UnreadMark }
fn serve_http<S>(io: S, http: &http1::Builder, marks: Marks, shared: Arc<Shared>, watcher: Watcher)
    -> impl Future<Output = hyper::Result<()>> + Send + use<S>;
```

The public `serve_connection` keeps its signature. `data_connection` has three callers: the data accept loop, `serve_connection` and `src/server/tests.rs`.

**Flow.** `data_connection` takes `graceful.watcher()` and clones the builder and the acceptor before it returns its future, so registration precedes the spawn and an idle connection keeps no snapshot. The future wraps the socket in `StallTimeoutIo`. Without an acceptor it awaits `serve_http`. With one it awaits a boxed block: `acceptor.accept`, then `serve_http` on the TLS stream. `accept` is a `select! { biased; ... }` with `shared.draining()` first and `timeout(handshake_timeout, accept)` second, and counts the result once. `begin_draining` writes the phase, then calls `drain.notify_waiters()`.

**Server settings:** TLS 1.2 and 1.3, ALPN `http/1.1` only, no client authentication, rustls defaults for the rest.

**Tests first**
- `tests/tls_assumptions.rs`, in memory:
  - `tls_write_is_pending_only_when_no_plaintext_was_accepted`
  - `tls_shutdown_writes_close_notify_through_the_inner_write`
  - `an_inner_write_error_keeps_its_kind_through_tls`
  - `dropping_an_accept_future_drops_its_transport`
- `src/config/tls/tests.rs`:
  - `a_chain_and_its_key_are_accepted`, also with both in one file
  - `a_rejected_pair_says_which_side_is_wrong`: empty chain, swapped files, bad DER, no key, key of another certificate
  - `no_error_or_debug_output_quotes_the_input`
- `src/server/tests/tls.rs`, `run_bounded` (paused time) over `tokio::io::duplex`:
  - `a_silent_client_is_closed_at_the_handshake_timeout`
  - `a_handshake_in_progress_is_abandoned_when_the_drain_begins`: zero virtual time, and `graceful.count() == 1` before the first poll
  - `a_connection_first_polled_after_the_drain_began_is_abandoned`
  - `alpn_offers_http_1_1_only`: `h2` alone fails, `h2` with `http/1.1` gets `http/1.1`
  - `a_cleartext_client_is_counted_as_an_error`
  - `a_handshake_blocked_on_its_writes_ends_at_the_stall`
  - `close_notify_to_a_client_that_does_not_read_ends_at_the_stall`: TLS 1.2 and 1.3; a transport that stops accepting writes after the answer was read, then `graceful.shutdown()`
- `src/state/tests/rejection.rs`: `a_reload_that_adds_or_removes_tls_is_refused`, named `tls`.
- `src/metrics/render/tests.rs`: `golden_exposition` gains the family, with a different value for each result.
- `tests/futures.rs`: measured 1184 bytes over a duplex, down from 1768. Lower `SERVE_LIMIT` to 1600 and update the comment.

`src/test_support/test_cert.rs` holds `TestCert` (chain and key in PEM, and a rustls `ClientConfig` for given versions and ALPN). It builds the client with `ClientConfig::builder_with_provider`, never the deprecated `builder()`, which fails the gate on the test targets. It uses only `rcgen` and `rustls`, so `tests/common` includes it by `#[path]`, as it does with `closed_port.rs`.

**Traps**
- Create `notified()` before reading the phase, or a drain that begins in between is lost. Do not reuse `stop`: `Stop` takes any wake of it as the forced stop.
- `serve_http` returns the watched future itself. Wrapping it in `async move` stores the connection twice (2144 bytes instead of 1232).
- `TlsAcceptor` has no `Debug` and `Snapshot` derives it: store `Arc<ServerConfig>`.
- `pem::Error` can hold a line of the file: drop it, never format it. Equality compares the chain and the timeout; the key is determined by the leaf, which `from_pem` checks.

**Documentation in this commit.** `docs/architecture-v0.2.md`: D24 and every place that follows from it (§6.1, §7.1, §13 row M13, §14.2, §16: `aws-lc-rs` replaces `ring`, and leaves the list of absent crates); §1.4 (the handshake counter is present, at 0, without `[tls]`); §16 (no direct `rustls-pki-types`). Module docs of `src/lib.rs`, `src/server.rs` and `src/config.rs`, where the engine keys are no longer the only secrets. `tests/construction.md` gains `tls: None`.

**Commit:** `Terminate TLS on the data listener`

## Phase 2: read `[tls]` from the configuration file

**Profile:** `rust-implementer`.

**In:** the `[tls]` table, relative paths, file errors, `--check-config`, and the same loading on `SIGHUP`.
**Out:** certificate expiry, log lines about certificates, any change to `src/server.rs` or `src/tls.rs`.

**Files:** `src/config.rs`, `src/config/{raw,validate,tls}.rs`, `src/main.rs` and `src/state.rs` (comments only), `tests/config.rs`, `tests/config_io.rs`, `tests/cli/main.rs`, `config.example.toml`, `docs/architecture-v0.2.md`.

**Signatures**

```rust
// src/config/raw.rs, deny_unknown_fields; RawConfig gains `tls: Option<RawTls>`
pub(super) struct RawTls { cert_file: PathBuf, key_file: PathBuf, handshake_timeout: Option<String> }
// src/config/tls.rs
pub(super) async fn load(raw: RawTls, base: &Path) -> Result<Tls, Error>;
// src/config/validate.rs; its only caller is src/config.rs
pub(super) fn validate(raw: RawConfig, tls: Option<Tls>, env: EnvLookup<'_>) -> Result<Config, Error>;
// src/config.rs
fn parse_raw(text: &str) -> Result<RawConfig, Error>;
pub enum Error { /* ... */
    #[error("cannot use {} for `{key}`: {source}", path.display())]
    File { key: String, path: PathBuf, #[source] source: FileError },
}
#[derive(Debug, thiserror::Error)]
pub enum FileError { Io(#[from] std::io::Error), Tls(#[from] TlsError) } // both transparent
```

`Config::parse` stays synchronous and answers `Error::Invalid` with key `tls` when the text has the table. `Config::load` reads the text, takes the table, loads the files with `tokio::fs::read`, then validates. `handshake_timeout` defaults to 10 s under the rules of every other duration. `Error::key()` also returns the key of `File`.

**Tests first**
- `tests/config.rs`: `parse_refuses_a_tls_table`; `tls_keys_are_checked` (missing key, unknown key, `0s`).
- `tests/config_io.rs`, files in a temporary directory removed on drop:
  - `tls_paths_are_relative_to_the_configuration_file`, and absolute ones are kept
  - `a_tls_file_error_names_the_key_and_the_file`: missing file, no certificate, key of another certificate; the text never holds file content
- `tests/cli/main.rs`: `check_config_reads_the_certificate_and_the_key` (a valid pair exits 0, a mismatched one exits 1 and names `tls.key_file`).

No paused time and no platform guard in this phase.

**Traps**
- `[tls]` stays commented out in `config.example.toml`: the release workflow and two tests load that file, and the certificate does not exist there.
- `Path::parent()` of a bare file name is the empty path, which joins correctly. Do not replace it with `.` in messages.
- The comments in `src/state.rs` and `src/main.rs` that allow logging errors whole say that no value or other path appears. Correct them: a file error names a path, never content.

**Documentation in this commit.** `docs/architecture-v0.2.md` §13: the M13 row gains loading at reload and by `--check-config`, the refusal to toggle TLS, and the refusal of a mismatched key. The M14 row keeps expiry, the gauge, the log lines and its reload criteria as regression tests.

**Commit:** `Load the TLS certificate and key named by the configuration`

## Phase 3: run the transport suites over TLS

**Profile:** `rust-hard`, a different subagent from phase 1.

**In:** the raw client over TLS, the relay, cancellation, slow-reader, early-answer and drain scenarios over TLS, the closing documentation.
**Out:** changes to `src/`, except for a defect these tests find, which goes back to the orchestrator first.

**Files:** `tests/common/{client,proxy,mod}.rs`, `tests/proxy/{main,relay,early_answer}.rs`, `tests/{chaos,chaos_slow_reader,timeouts,drain,reload}.rs`, `AGENTS.md`, `docs/architecture-v0.2.md`.

**Harness**

```rust
// tests/common/client.rs
pub trait ClientStream: AsyncRead + AsyncWrite + Unpin + Send + std::fmt::Debug {
    fn socket(&self) -> &TcpStream;
}
// for TcpStream and tokio_rustls::client::TlsStream<TcpStream>
pub struct RawClient { stream: Box<dyn ClientStream>, /* unchanged */ }
impl RawClient { pub fn from_stream(stream: impl ClientStream + 'static) -> Self; }

// tests/common/proxy.rs
pub enum Transport { Tcp, Tls }
pub async fn start_proxy_over(transport: Transport, toml: &str) -> ProxyHandle;
impl ProxyHandle { // keeps an Option<Arc<rustls::ClientConfig>>
    pub async fn connect(&self) -> io::Result<RawClient>;
    pub async fn connect_with_recv_buffer(&self, bytes: u32) -> io::Result<RawClient>;
}
```

`start_proxy_over` parses the text and sets `config.tls` from a `TestCert`; no file is written. `exchange` and `client_sending` use `proxy.connect()`. No helper that takes `&mut RawClient` changes its signature.

**Shape.** The body of a selected test becomes one `async fn scenario(transport: Transport)`. The existing test keeps its name and assertions and calls it with `Tcp`; a new one named `..._over_tls` calls it with `Tls`.

**Scenarios run over TLS** (real sockets, real time)
- `tests/proxy/relay.rs`: `unary_post_is_relayed_byte_exact`, `sse_stream_is_relayed_byte_exact`.
- `tests/timeouts.rs`: `sse_header_hold_discards_whole_and_split_pings`, `ttft_timeout_during_sse_header_hold_with_pings_returns_504`.
- `tests/chaos.rs`: the three `chaos_client_abort_*_within_50ms` tests and `chaos_client_abort_while_queued_frees_the_position`.
- `tests/chaos_slow_reader.rs`, under the existing `SERIAL`: `chaos_throttled_reader_is_evicted_and_upstream_reset`, `chaos_healthy_client_at_1_mb_per_s_is_never_evicted`.
- `tests/proxy/early_answer.rs`: `a_client_that_writes_its_whole_body_first_gets_every_early_answer`, `a_lingering_connection_holds_its_permit_and_nothing_else`.
- `tests/drain.rs`: `drain_completes_short_streams`, `drain_waits_for_a_lingering_close`, `a_lingering_close_does_not_extend_the_forced_stop`.

**New tests**
- `tests/drain.rs`: `a_drain_abandons_open_handshakes_and_finishes_open_streams`: one stream, one idle TLS connection, one socket that never starts its handshake.
- `tests/reload.rs`: `a_reload_serves_the_new_certificate_to_new_handshakes`, while an open stream finishes on the old one.

The Linux-only memory test stays cleartext; memory with rustls is measured in M25. Repeat the new tests five times.

**Traps**
- `RawClient::send` must flush: a TLS stream keeps the records the socket did not take.
- Over TLS a clean end of file means that `close_notify` arrived; a bare `FIN` is `UnexpectedEof`. Do not accept both where the cleartext test expects a `FIN`.
- `close_abrupt` sets the zero linger on the socket below TLS and must not shut the TLS stream down first.
- Slow-reader times depend on kernel buffers. Run them on Linux before the phase closes, and do not widen a bound from a macOS figure.

**Before closing, in Linux containers on the pinned toolchain:** the full gate, and the musl release build with the flags of the release workflow, followed by `--version` and `--check-config config.example.toml`. Whatever cannot be run is reported as not verified.

**Documentation in this commit.** `AGENTS.md` §4 (TLS). `docs/architecture-v0.2.md`: status line, §6.2 ("Unverified until M13 tests it"), §12 (the raw client runs over any stream), §14.1 (measured facts).

**Commit:** `Run the relay, chaos and drain scenarios over TLS`

## "Done when" coverage

| Requirement | Phase | Test |
| --- | --- | --- |
| Unary and SSE byte-exact | 3 | the two relay tests `_over_tls` |
| Stalled handshake closed at `handshake_timeout` | 1 | `a_silent_client_is_closed_at_the_handshake_timeout` |
| Connection accepted before shutdown is drained | 3 | `drain_completes_short_streams_over_tls` |
| Handshake in progress abandoned at once | 1, 3 | `a_handshake_in_progress_is_abandoned_when_the_drain_begins`, `a_drain_abandons_open_handshakes_and_finishes_open_streams` |
| Handshake spawned after the drain began abandoned at once | 1 | `a_connection_first_polled_after_the_drain_began_is_abandoned` |
| ALPN offers only `http/1.1` | 1 | `alpn_offers_http_1_1_only` |
| Client abort resets the upstream within 50 ms | 3 | the three chaos tests `_over_tls` |
| Slow reader evicted as `slow_reader`; healthy 25 MiB not | 3 | the two slow-reader tests `_over_tls` |
| `close_notify` bounded by `client_write_stall` | 1 | `close_notify_to_a_client_that_does_not_read_ends_at_the_stall` |
| Early answer and `close_notify` read whole, connection ends within the bounds | 3 | the early-answer and lingering tests `_over_tls` |
| Header hold over TLS (§12) | 3 | the two header-hold tests `_over_tls` |
| Library guards | 1 | `tests/tls_assumptions.rs` |
| `[tls]` configuration and validation | 2 | the `tests/config*.rs` and CLI tests |
| Handshake counter with `abandoned` | 1 | the handshake tests, `golden_exposition` |
| Cleartext suite unchanged | 1–3 | `./scripts/verify-rust.sh`; no existing test renamed, removed or weakened; only `golden_exposition` gains lines |
