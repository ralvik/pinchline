# Plan M13: TLS downstream

Design: `docs/architecture-v0.2.md` §1.4, §3.1–§3.3, §4, §6.1–§6.5, §8.1, §9.1–§9.3, §11, §12, §13, §14, §16; `docs/architecture.md` §4.3, §5.2. Invariants touched: 1, 2, 5, 6.

**Rule for every phase brief.** Before reading or editing Rust code, load the `LSP` tool with `ToolSearch("select:LSP")` and use it for definitions, references and callers, in particular `findReferences` on every signature the phase changes. An empty first answer means the index is not ready: retry. Fall back to text search if it does not work, and say so.

Every phase ends with `./scripts/verify-rust.sh` green and one commit. Commit messages carry no attribution trailer.

## Roles

The test author of a phase is never its implementer.

| Phase | Test author | Implementer |
| --- | --- | --- |
| 1 | `rust-hard` | `rust-hard`, another subagent |
| 2 | `rust-implementer` | `rust-implementer`, another subagent |
| 3 | `rust-hard`, not an implementer of phase 1 or 2 | none: a defect these tests find goes back to the orchestrator |

- **Test author.** Gets the design, the list of tests and the Signatures block of the phase, never the implementation. Writes the new signatures as stubs, and in phase 1 also changes the parameters of `data_connection`, with its body otherwise as it is, so that the tests compile; neither is committed on its own. Its run ends with exactly these tests red: the new ones and, in phase 1, the three older ones whose expectation changes (`golden_exposition`, `metrics_endpoint_returns_prometheus_content_type_and_rejects_non_get`, `hot_futures_stay_small`).
- **Implementer.** Replaces the stubs. It cannot change a test, and reports one that looks wrong.
- **Library guards** are the exception to the red run: they exercise only the dependencies, so they pass from the start.
- **Phase 3** adds regression tests over code that exists, so they are green at once. Its evidence is a table of mutations instead of a red run.
- **Mutations of phase 3.** A `rust-implementer` that wrote no test of phase 3 applies them on a throwaway copy and reports the output of each named test.
- **Documents of phase 3.** A `rust-implementer`, from recorded results only. A changed requirement is a design revision, at the strongest tier.
- **Container builds.** The orchestrator, as part of re-running the gate.
- **Reviewer.** Strong tier (`opus`, high effort), neither author nor implementer of any phase. Reviews the whole diff and returns one row per guideline.

## Pre-flight

### Interims

- **Retired:** the "Unused until TLS is added" note in `deny.toml`; the cleartext-only sentence of `AGENTS.md` §4.
- **Open until M14:** certificate expiry is not read, as row M13 of design §13 states.
- **Unchanged:** the admin listener stays cleartext. `README.md` and `SECURITY.md` describe v0.1.0: M14 adds the `[tls]` section to the README (design §13), and the status lines change at the release.

### Dependencies

| Crate | Settings | Kind |
| --- | --- | --- |
| `rustls` 0.23.49 | `default-features = false`, `aws_lc_rs`, `std`, `tls12` | normal |
| `tokio-rustls` 0.26.6 | `default-features = false`, no features: they only switch on those of `rustls` | normal |
| `rcgen` 0.14.12 | `default-features = false`, `aws_lc_rs`, `pem` | dev |
| `pem` 4.0 | defaults; already in the lock file through `rcgen` | dev |

PEM parsing uses the re-export `rustls::pki_types`, so `rustls-pki-types` is not a direct dependency. None is banned by `deny.toml`. Checked on a copy: `cargo deny check`, the MSRV check, and the fuzz workspace lints, whose lock file changes.

### Decisions

- **D-1.** One type, `Tls`, holds what a handshake needs: an `Arc<rustls::ServerConfig>` and the handshake timeout. `Tls::from_pem` builds it while the configuration loads, so whatever is wrong with the files is a typed error there, and `--check-config` builds what a connection uses. The snapshot holds a clone. Only `Config::load` reads files; a configuration parsed from text refuses `[tls]`. Adding or removing `[tls]` by reload is refused.
- **D-2.** The request service does not depend on the transport, so `data_connection` builds it once, as today, and each branch of one `match` hands it to hyper: the cleartext stream directly, the TLS stream inside a boxed block, after the handshake. No generic helper, no IO enum, no trait object, no branch per I/O call.
- **D-3.** `pinchline_tls_handshakes_total` is always rendered, with all four results from 0, like every other fixed counter. No condition in the renderer, and dashboards and alerts do not depend on the configuration. The golden exposition gains this family.
- **D-4.** The provider is `aws-lc-rs`, for the reasons of D24 in the design. Version 1.20.0 without FIPS builds the static musl release in a container without `cmake`. Cost of the choice, static musl binary with TLS, `aws-lc-rs` against `ring`: 7.08 MB against 4.86 MB on x86_64, 5.96 MB against 4.53 MB on arm64. Growth from v0.1, which has no TLS: from 3.52 MB to 7.08 MB on x86_64. The provider is given explicitly in `Tls::from_pem`. `ServerConfig::builder()` and `ClientConfig::builder()` are deprecated since 0.23.49: always use `builder_with_provider`.

### Assumptions

The prototypes behind the rows below had an earlier shape, with a separate acceptor type and a helper for the HTTP part. Of the shape of D-1 and D-2, run on Linux x86_64: one `match` without the helper and the drain signal as a `SetOnce`, with the lib unit tests and the `drain`, `reload`, `chaos`, `proxy`, `server` and `stall` suites in cleartext; `Tls` holding the `ServerConfig` was not run as a whole.

| Assumption | State |
| --- | --- |
| Silent client closed at `handshake_timeout`; drain during the handshake, or before the first poll, abandons at once; `h2`-only client fails; `[h2, http/1.1]` negotiates `http/1.1` | run, macOS and Linux arm64, paused time |
| Blocked `close_notify` ends after `client_write_stall`, TLS 1.2 and 1.3 | run, macOS and Linux arm64, paused time |
| Client abort resets the upstream in under 1 ms; slow reader evicted at 2.1 to 2.2 s with a 2 s stall; 25 MiB at 1 MiB/s not evicted; `413` during a 16 MiB upload read whole with `close_notify`, connection over after about 1 s | run, macOS and Linux arm64, real sockets |
| A reload serves the new certificate to new handshakes while an open stream finishes on the old one; a mismatched key and the removal of `[tls]` are refused | run, macOS and Linux arm64, real sockets |
| A bare `FIN` and a `close_notify` also reset the upstream in under 1 ms; three open handshakes are all abandoned at once; a close by `client_idle` sends no `close_notify`, the end of a close-delimited response to an HTTP/1.0 client does | run, Linux x86_64, real sockets |
| SEC1 and PKCS#1 keys taken from generated PKCS#8 keys are accepted; `ServerConfig::with_single_cert` accepts a truncated intermediate, `ParsedCertificate` does not | run, Linux x86_64 |
| A damaged boundary between two certificates makes `rustls-pki-types` drop the rest of the chain without an error. Counting the markers refuses it, and accepts LF, CRLF, chain and key in one file, text between the blocks and no newline at the end | run, Linux x86_64 |
| Static musl release build, `--version`, `--check-config config.example.toml` | run, Linux arm64 and x86_64, without `cmake` |
| `cargo deny check`, MSRV 1.98.0, `cargo udeps`, lint of the fuzz workspace | run, macOS |
| x86_64, earlier prototype: the lib unit tests and the `server`, `drain`, `stall`, `panic`, `proxy`, `reload`, `routing`, `observability`, `health`, `ejection`, `hyper_assumptions`, `timeouts` and `chaos` suites in cleartext; every phase 3 scenario over TLS | run, Linux x86_64 |
| x86_64: the full gate with lints, `cargo deny`, the MSRV check, the Docker image | **not verified** |

## Step 0: revise the design

**Profile:** the strongest tier, as for any design revision. Documentation only, before any code.

Done in the commit `Revise the v0.2 design for TLS downstream`. A second documentation commit before phase 1 revises `docs/architecture-v0.2.md` §6.2, §12, row M25 of §13, §14.2 and §16. Later phases do not change a requirement: phase 3 only records results.

**Commit:** `Update the v0.2 design for the revised M13 plan`

## Phase 1: terminate TLS on the data listener

**In:** the `Tls` type, its place in the configuration and in the snapshot, the handshake in the connection task, drain observation, the counter, the refusal to toggle TLS by reload, the library guards.
**Out:** the `[tls]` table and every file read. A file with `[tls]` is still refused as an unknown field, so it is never served in cleartext.

**Files**
- New: `src/config/tls.rs`, `src/config/tls/tests.rs`, `src/server/tests/tls.rs`, `src/test_support/test_cert.rs`, `tests/tls_assumptions.rs`, `tests/hyper_assumptions/graceful.rs`.
- Changed: `Cargo.toml`, `Cargo.lock`, `fuzz/Cargo.lock`, `deny.toml` (note removed), `.github/dependabot.yml` (`rustls` and `tokio-rustls` in the `core-data-plane` group and in the exclusions of the other), `CONTRIBUTING.md` (module map), `src/config.rs`, `src/config/validate.rs`, `src/state.rs`, `src/state/tests/rejection.rs`, `src/server.rs`, `src/server/tests.rs`, `src/metrics.rs`, `src/metrics/render.rs`, `src/metrics/render/tests.rs`, `src/test_support.rs`, `tests/common/mod.rs`, `tests/construction.md`, `tests/futures.rs`, `tests/hyper_assumptions/main.rs`, `tests/observability/exposition.rs`.

**Signatures**

```rust
// src/config/tls.rs, re-exported by src/config.rs
#[derive(Clone, Debug)]
pub struct Tls { server: Arc<rustls::ServerConfig>, handshake_timeout: Duration }
impl Tls {
    pub fn from_pem(chain: &[u8], key: &[u8], handshake_timeout: Duration) -> Result<Self, TlsError>;
    pub fn handshake_timeout(&self) -> Duration;
    pub(crate) fn server(&self) -> &Arc<rustls::ServerConfig>;
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TlsError { NoCertificate, InvalidCertificate, InvalidKey, KeyMismatch }

// src/config.rs: new field of Config, which `validate` sets to None
pub tls: Option<Tls>,

// src/state.rs
pub(crate) tls: Option<Tls>,           // Snapshot, cloned from the configuration in `assemble`
drain: SetOnce<()>,                    // Shared, next to `stop`; tokio::sync
impl Shared { pub(crate) async fn draining(&self); } // self.drain.wait().await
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
async fn handshake<I>(tls: &Tls, io: I, shared: &Shared) -> Option<TlsStream<I>>
where I: AsyncRead + AsyncWrite + Unpin;
```

The public `serve_connection` keeps its signature. `data_connection` has three callers: the data accept loop, `serve_connection` and `src/server/tests.rs`. `handshake` is a free function there because `config` depends on no other module of the crate. `Config` loses `PartialEq`, `Eq` and `Hash`: nothing uses them, and a TLS configuration has no equality.

**Material.** `from_pem` passes every entry of the chain through `rustls::server::ParsedCertificate::try_from`, because `with_single_cert` looks at the leaf alone. An entry that cannot be decoded (`CertificateError::BadEncoding`) is `InvalidCertificate`. Any other error there, such as an unsupported extension, does not refuse an intermediate. `with_single_cert` then judges the leaf and its key. The protocol-version step of the builder cannot fail with this provider: `expect` with a message. The text `CERTIFICATE-----` must also occur exactly twice per parsed certificate, counted with `String::from_utf8_lossy(chain).matches("CERTIFICATE-----")`, else `InvalidCertificate`: the PEM parser ignores what follows an END marker on its line and every line outside a section, so a block behind a damaged boundary never becomes an entry to decode.

**Flow.** `data_connection` wraps the socket in `StallTimeoutIo` and builds the service as today. It takes `graceful.watcher()` and clones the builder and `snapshot.tls` before it returns its future, so registration precedes the spawn and an idle connection keeps no snapshot. Without TLS the future awaits the watched hyper connection. With TLS it awaits a boxed block: `handshake`, then the watched hyper connection on the TLS stream. `handshake` is a `select! { biased; ... }` with `shared.draining()` first and `timeout(tls.handshake_timeout(), accept)` second, and counts the result once. `begin_draining` writes the phase, then sets `drain`; only the first call sets it, so its result is ignored.

**Server settings:** TLS 1.2 and 1.3, ALPN `http/1.1` only, no client authentication. The rest stays at the rustls defaults and is not tested, in particular early data off and the in-memory session cache.

**Tests first**
- `tests/tls_assumptions.rs`, in memory:
  - `tls_write_is_pending_only_when_no_plaintext_was_accepted`
  - `rustls_buffers_at_most_64_kib_of_outgoing_data`, counted in accepted plaintext: the records that carry it are slightly larger
  - `tls_shutdown_writes_close_notify_through_the_inner_write`
  - `an_inner_write_error_keeps_its_kind_through_tls`
  - `dropping_an_accept_future_drops_its_transport`
- `tests/hyper_assumptions/graceful.rs`, the guards on the drain registration of hyper-util:
  - `a_watcher_not_yet_watching_keeps_the_shutdown_waiting`
  - `a_watch_that_starts_after_the_shutdown_still_closes_the_connection`
- `src/config/tls/tests.rs`:
  - `a_chain_and_its_key_are_accepted`: keys in PKCS#8, SEC1 and PKCS#1; chain and key in one file; CRLF line ends; text between the blocks, as `openssl x509 -text` writes
  - `a_rejected_pair_says_which_side_is_wrong`: empty chain, swapped files, bad DER, a truncated intermediate behind a valid leaf, two certificates joined without a newline, a damaged second BEGIN line, an indented second block, a `TRUSTED CERTIFICATE` label, no key, key of another certificate
  - `no_error_or_debug_output_quotes_the_input`: the output holds the private key neither as a line of its PEM nor as hexadecimal, because derived `Debug` prints bytes as hexadecimal
- `src/server/tests/tls.rs`, `run_bounded` (paused time) over `tokio::io::duplex`. Every test asserts the counter result it expects, `ok` included:
  - `a_silent_client_is_closed_at_the_handshake_timeout`
  - `a_client_that_trickles_its_hello_is_closed_at_the_handshake_timeout`: the bytes of a real `ClientHello`, one at a time and never the last, so the bound is total and not idle
  - `a_handshake_in_progress_is_abandoned_when_the_drain_begins`: `graceful.count() == 1` before the first poll, then one poll to `Pending` before the drain begins, and zero virtual time from there. Without that poll this test is the same as the next one
  - `a_connection_first_polled_after_the_drain_began_is_abandoned`
  - `alpn_offers_http_1_1_only`: `h2` alone fails, `h2` with `http/1.1` gets `http/1.1`
  - `a_cleartext_client_is_counted_as_an_error`, gets no `HTTP/` byte and leaves no log event
  - `a_reloaded_handshake_timeout_applies_to_new_connections`: after `Reloader::apply`, a silent client on the new snapshot is closed at the new value
  - `a_handshake_blocked_on_its_writes_ends_at_the_stall`: `client_write_stall` is set below `handshake_timeout`, since with the defaults (15 s and 10 s) the stall never fires first; the result is `error`
  - `close_notify_to_a_client_that_does_not_read_ends_at_the_stall`: TLS 1.2 and 1.3; a transport that stops accepting writes after the answer was read, then `graceful.shutdown()`
- `src/state/tests/rejection.rs`: `a_reload_that_adds_or_removes_tls_is_refused`, named `tls`.
- `src/metrics/render/tests.rs`: `golden_exposition` gains the family, with a different value for each result.
- `tests/observability/exposition.rs`: `FAMILIES` gains the family, and its length becomes 28. The test that reads the list, on a proxy without `[tls]`, also finds all four results at 0.
- `tests/futures.rs`: 1192 bytes over a duplex (debug, Linux x86_64), down from 1768. Lower `SERVE_LIMIT` to 1600 and update the comment.

`src/test_support/test_cert.rs` holds `TestCert` (chain and key in PEM, and a rustls `ClientConfig` for given versions and ALPN). It builds the client with `ClientConfig::builder_with_provider`, never the deprecated `builder()`, which fails the gate on the test targets. It uses only `rcgen` and `rustls`, so `tests/common` includes it by `#[path]`, as it does with `closed_port.rs`.

No key is committed. `rcgen` writes PKCS#8 only. The SEC1 and the PKCS#1 key are the same bytes without the PKCS#8 header, whose length is fixed for a given algorithm: 29 bytes for P-256, 26 for RSA-2048. Generate the first with `KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)`, because the default is P-384, and the second with `KeyPair::generate_rsa_for(&PKCS_RSA_SHA256, RsaKeySize::_2048)`. `pem::encode` writes them, and the truncated intermediate, back as PEM. A header length that is one byte off is refused, so the test fails loudly if the encoding changes.

**Traps**
- Do not reuse `stop` for the start of the drain: `Stop` takes any wake of it as the forced stop.
- `TlsAcceptor` has no `Debug` and `Snapshot` derives it: store the `Arc<ServerConfig>` and build the acceptor from it at each handshake.
- `pem::Error` can hold a line of the file: drop it, never format it.
- The client's handshake can return before the server has counted it: assert `ok` only after the client has read a response.

**Documentation in this commit.** The rustdoc of `serve_connection`, `data_connection` and `Config`. The module docs of `src/server.rs` and of `src/config.rs`, where the engine keys are no longer the only secrets. `CONTRIBUTING.md`: in the module map, the rows of `config/` and `server.rs` name the certificate and the TLS handshake. `tests/construction.md` gains `tls: None`.

**Commit:** `Terminate TLS on the data listener`

## Phase 2: read `[tls]` from the configuration file

**In:** the `[tls]` table, relative paths, file errors, `--check-config`, and the same loading on `SIGHUP`.
**Out:** certificate expiry, log lines about certificates, any change to `src/server.rs`.

**Files:** `src/config.rs`, `src/config/{raw,validate,tls}.rs`, `src/main.rs` and `src/state.rs` (comments only), `tests/config.rs`, `tests/config_io.rs`, `tests/cli/main.rs`, `tests/cli/reload_signals.rs`, `config.example.toml`.

**Signatures**

```rust
// src/config/raw.rs, deny_unknown_fields; RawConfig gains `tls: Option<RawTls>`
pub(super) struct RawTls { cert_file: String, key_file: String, handshake_timeout: Option<String> }
// src/config/tls.rs
pub(super) async fn load(raw: RawTls, base: &Path) -> Result<Tls, Error>;
// src/config.rs
fn parse_raw(text: &str) -> Result<RawConfig, Error>;
pub enum Error { /* ... */
    #[error("cannot use {} for `{key}`: {source}", path.display())]
    File { key: String, path: PathBuf, #[source] source: FileError },
}
#[derive(Debug, thiserror::Error)]
pub enum FileError { Io(#[from] std::io::Error), Tls(#[from] TlsError) } // both transparent
```

`validate(raw, env)` keeps its signature and first refuses a `[tls]` table still present, as `Error::Invalid` with key `tls`: reading files is the caller's job, and a table left behind would be served in cleartext. `Config::parse` stays synchronous and needs no check of its own. `Config::load` takes the table out, validates the rest, then loads the files with `tokio::fs::read` and sets `config.tls`, so no file is read for a configuration that is wrong elsewhere. `handshake_timeout` defaults to 10 s under the rules of every other duration. Before it joins a path to the base, `tls::load` refuses a value that has a control character or `-----BEGIN` as `Error::Invalid` with a fixed reason. `Error::key()` also returns the key of `File`.

**Tests first**
- `tests/config.rs`: `parse_refuses_a_tls_table`; `tls_keys_are_checked` (missing key, unknown key): serde runs before `validate` refuses the table.
- `tests/config_io.rs`, through `Config::load`, files in a temporary directory removed on drop:
  - `the_handshake_timeout_has_a_default_and_is_checked`: 10 s when absent, a configured value kept, `0s` refused with key `tls.handshake_timeout`. In `tests/config.rs` the last case would prove nothing, because `parse` refuses every `[tls]` table.
  - `tls_paths_are_relative_to_the_configuration_file`, and absolute ones are kept
  - `a_tls_file_error_names_the_key_and_the_file`: missing file, no certificate, key of another certificate; the text never holds file content. A PEM pasted in place of a path names the key alone, and no line of it appears.
- `tests/cli/main.rs`: `check_config_reads_the_certificate_and_the_key` (a valid pair exits 0, a mismatched one exits 1 and names `tls.key_file`).
- `tests/cli/reload_signals.rs`: `a_certificate_replaced_on_disk_is_served_after_sighup`, the only test that goes from the file to a served connection. It starts the binary from a file with `[tls]` and handshakes with a blocking rustls client. It replaces both files by rename, sends `SIGHUP` and sees the new certificate. It then breaks the key file, sends `SIGHUP` again, finds `config.reload.rejected` in the log and still sees the last good certificate.

`tests/config_io.rs` and `tests/cli/main.rs` have no `mod common`: each includes `src/test_support/test_cert.rs` by `#[path]`, with the two lint allowances (`allow_attributes`, `dead_code`) and the reason of `tests/common/mod.rs`.

No paused time and no platform guard in this phase.

**Traps**
- `[tls]` stays commented out in `config.example.toml`: the release workflow and two tests load that file, and the certificate does not exist there.
- `Path::parent()` of a bare file name is the empty path, which joins correctly. Do not replace it with `.` in messages.
- The comments in `src/state.rs` and `src/main.rs` that allow logging errors whole, and the docs of both `Error` types, say that no value or other path appears. Correct them: a file error names a path, never content. Correct also the `# Errors` of `Config::parse` and `Config::load` and the doc of `Error::key`.
- The comment of `listen_addr` in `config.example.toml` becomes `# data plane, HTTP/1.1; cleartext unless [tls] is set`.

**Commit:** `Load the TLS certificate and key named by the configuration`

## Phase 3: run the transport suites over TLS

**In:** the raw client over TLS, the relay, cancellation, slow-reader, early-answer and drain scenarios over TLS, the mutations, the closing documentation.
**Out:** changes to `src/`, except for a defect these tests find, which goes back to the orchestrator first.

**Files:** `tests/common/{client,proxy,mod}.rs`, `tests/proxy/{main,relay,early_answer}.rs`, `tests/{chaos,chaos_slow_reader,drain,reload}.rs`, `AGENTS.md`, `docs/architecture-v0.2.md`.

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
impl ProxyHandle { // keeps the `Tls` it serves and an Option<Arc<rustls::ClientConfig>> that trusts it
    pub async fn connect(&self) -> io::Result<RawClient>;
    pub async fn connect_with_recv_buffer(&self, bytes: u32) -> io::Result<RawClient>;
    pub fn reload(&self, toml: &str) -> TestResult; // same signature, now keeps `config.tls`
    pub fn reload_with_cert(&mut self, toml: &str, cert: &TestCert) -> TestResult; // replaces it
}
```

`start_proxy_over` parses the text and sets `config.tls` from a `TestCert`; no file is written. `reload` parses the text too, which drops TLS, so without the change a proxy over TLS would refuse every reload. After `reload_with_cert`, `connect` trusts the new certificate. `exchange` and `client_sending` use `proxy.connect()`. No helper that takes `&mut RawClient` changes its signature.

**Shape.** The body of a selected test becomes one `async fn scenario(transport: Transport)`. The existing test keeps its name and assertions and calls it with `Tcp`; a new one named `..._over_tls` calls it with `Tls`.

**Scenarios run over TLS** (real sockets, real time)
- `tests/proxy/relay.rs`: `unary_post_is_relayed_byte_exact`, `sse_stream_is_relayed_byte_exact`.
- `tests/chaos.rs`: the three `chaos_client_abort_*_within_50ms` tests.
- `tests/chaos_slow_reader.rs`, under the existing `SERIAL`: `chaos_throttled_reader_is_evicted_and_upstream_reset`, `chaos_healthy_client_at_1_mb_per_s_is_never_evicted`.
- `tests/proxy/early_answer.rs`: `a_client_that_writes_its_whole_body_first_gets_every_early_answer`. The test of the permit held while lingering stays cleartext: the permit belongs to the accept loop, which M13 does not change.
- `tests/drain.rs`: `drain_completes_short_streams`, `drain_waits_for_a_lingering_close`, `a_lingering_close_does_not_extend_the_forced_stop`.

**New tests**
- `tests/chaos.rs`: `chaos_client_fin_or_close_notify_over_tls_closes_upstream_within_50ms`, mid-SSE: a bare `FIN` on the socket below TLS, then a `close_notify`.
- `tests/drain.rs`: `a_drain_abandons_open_handshakes_and_finishes_open_streams`: one stream, one idle TLS connection and at least three sockets that never start their handshake; `abandoned` equals the number of those sockets. The drain starts only once `connections_active` counts every connection: one still in the kernel backlog would be refused, not abandoned. It must not use `drain_started`, whose raw connections add to the handshake counters over TLS.
- `tests/reload.rs`: `a_reload_serves_the_new_certificate_to_new_handshakes`, while an open stream finishes on the old one.

The Linux-only memory test stays cleartext; memory with rustls is measured in M25. Repeat the new tests five times.

**Mutations.** Each is applied to a throwaway copy of the finished tree, and the named test must fail. Every phase 3 scenario still passes with the first one (checked on a prototype), so only the two tests of phase 1 guard D18.

| Mutation | Test that must fail |
| --- | --- |
| `StallTimeoutIo` above TLS | `close_notify_to_a_client_that_does_not_read_ends_at_the_stall`, `a_handshake_blocked_on_its_writes_ends_at_the_stall` |
| No drain branch in the handshake `select!`, or `begin_draining` without the `set` | `a_handshake_in_progress_is_abandoned_when_the_drain_begins`, `a_connection_first_polled_after_the_drain_began_is_abandoned`, `a_drain_abandons_open_handshakes_and_finishes_open_streams` |
| The TLS branch without the lingering close | `a_client_that_writes_its_whole_body_first_gets_every_early_answer_over_tls` |
| An empty ALPN list | `alpn_offers_http_1_1_only` |
| The `Tls` of the first snapshot kept for every connection | `a_reload_serves_the_new_certificate_to_new_handshakes` |
| `tls` lost between the file and `Config` | `a_certificate_replaced_on_disk_is_served_after_sighup` |

**Traps**
- `RawClient::send` must flush: a TLS stream keeps the records the socket did not take.
- Over TLS a clean end of file means that `close_notify` arrived; a bare `FIN` is `UnexpectedEof`. Do not accept both where the cleartext test expects a `FIN`.
- An idle close by `client_idle` ends with `UnexpectedEof` over TLS (design §14.3).
- `close_abrupt` sets the zero linger on the socket below TLS and must not shut the TLS stream down first.
- Slow-reader times depend on kernel buffers. Run them on Linux before the phase closes, and do not widen a bound from a macOS figure.

**Before closing, in Linux containers on the pinned toolchain:** the full gate; the musl release build with the flags of the release workflow, followed by `--version` and `--check-config config.example.toml`; the build of the Docker image. Whatever cannot be run is reported as not verified.

**Documentation in this commit.** `AGENTS.md` §4 (TLS). The docs of `tests/common/mod.rs` and of `RawClient`, which name a plain `TcpStream`. `docs/architecture-v0.2.md`, results only: status line, §6.2 ("Unverified until M13 tests it"), §12 (the raw client runs over any stream), §14.1 (measured facts).

**Commit:** `Run the relay, chaos and drain scenarios over TLS`

## Closing

1. `/hot-path-review` on the whole branch.
2. Independent review rounds until one finds no real defect. Each fix goes through the gate again.
3. A last commit deletes this plan. It comes before the gate review, which counts a plan still in the diff as a blocker.
4. `/review-gate M13`, then the owner merges.

## "Done when" coverage

| Requirement | Phase | Test |
| --- | --- | --- |
| Unary and SSE byte-exact | 3 | the two relay tests `_over_tls` |
| Stalled handshake closed at `handshake_timeout` | 1 | `a_silent_client_is_closed_at_the_handshake_timeout`, `a_client_that_trickles_its_hello_is_closed_at_the_handshake_timeout` |
| Connection accepted before shutdown is drained | 3 | `drain_completes_short_streams_over_tls` |
| Handshake in progress abandoned at once | 1 | `a_handshake_in_progress_is_abandoned_when_the_drain_begins` |
| Handshake spawned after the drain began abandoned at once | 1 | `a_connection_first_polled_after_the_drain_began_is_abandoned` |
| Several open handshakes all abandoned at the start of the drain | 3 | `a_drain_abandons_open_handshakes_and_finishes_open_streams` |
| A connection holds its permit and is counted during the handshake (§6.3) | 3 | the `connections_active` wait of `a_drain_abandons_open_handshakes_and_finishes_open_streams`; the accept loop, which takes the permit, does not change |
| A failed handshake gets no HTTP reply and no log line (§6.1) | 1 | `a_cleartext_client_is_counted_as_an_error` |
| ALPN offers only `http/1.1` | 1 | `alpn_offers_http_1_1_only` |
| Client abort resets the upstream within 50 ms | 3 | the three chaos tests `_over_tls` |
| The same for a client that leaves with a `FIN` or a `close_notify` | 3 | `chaos_client_fin_or_close_notify_over_tls_closes_upstream_within_50ms` |
| Slow reader evicted as `slow_reader`; healthy 25 MiB not | 3 | the two slow-reader tests `_over_tls` |
| `close_notify` bounded by `client_write_stall` | 1 | `close_notify_to_a_client_that_does_not_read_ends_at_the_stall` |
| Early answer and `close_notify` read whole, connection ends within the bounds | 3 | the early-answer test and the two lingering drain tests `_over_tls` |
| New certificate for new handshakes after a reload, the old one on open connections | 3 | `a_reload_serves_the_new_certificate_to_new_handshakes` |
| The same from a certificate replaced on disk to a served connection | 2 | `a_certificate_replaced_on_disk_is_served_after_sighup` |
| Unreadable or undecodable file, or mismatched pair, rejects the reload and keeps the old snapshot | 1, 2 | `a_rejected_pair_says_which_side_is_wrong`, `a_tls_file_error_names_the_key_and_the_file`, `a_certificate_replaced_on_disk_is_served_after_sighup` |
| A reloaded `handshake_timeout` applies to new connections (§3.3) | 1 | `a_reloaded_handshake_timeout_applies_to_new_connections` |
| Adding or removing `[tls]` rejects the reload | 1 | `a_reload_that_adds_or_removes_tls_is_refused` |
| `--check-config` loads both files and rejects a mismatched pair | 2 | `check_config_reads_the_certificate_and_the_key` |
| `[tls]` configuration and validation | 1, 2 | `a_chain_and_its_key_are_accepted`, `a_rejected_pair_says_which_side_is_wrong` (damaged chain boundaries included), the `tests/config*.rs` tests |
| Handshake counter with `abandoned`, listed at 0 without `[tls]` | 1 | the handshake tests, `golden_exposition`, `metrics_endpoint_returns_prometheus_content_type_and_rejects_non_get` |
| Header hold over TLS (§12) | 3 | `chaos_client_abort_during_header_hold_closes_upstream_within_50ms_over_tls` |
| Library guards | 1 | `tests/tls_assumptions.rs`, `tests/hyper_assumptions/graceful.rs` |
| Cleartext suite unchanged except for the new metric family | 1–3 | `./scripts/verify-rust.sh`; no existing test renamed, removed or weakened, and no body changes: those of phase 3 only move into a scenario. `golden_exposition` and `FAMILIES` gain the family, `SERVE_LIMIT` goes down |
