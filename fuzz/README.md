# Fuzzing

Two libFuzzer targets, run by hand with [`cargo-fuzz`](https://github.com/rust-fuzz/cargo-fuzz):

| Target | What it checks |
| --- | --- |
| `probe` | `pinchline::probe::probe`, which reads `model` and `stream` from a request body |
| `path_rules` | the traversal and escape rules on a request path, and the prefix allowlist |

## Install

`cargo-fuzz` needs a nightly toolchain and a C++ compiler.

```bash
rustup toolchain install nightly
cargo install cargo-fuzz --locked
```

## Run

From the repository root. New inputs are written to the first directory given; the seeds are only
read. Without `-max_total_time` (seconds) a run lasts until it is interrupted or finds a crash.

```bash
mkdir -p fuzz/corpus/probe fuzz/corpus/path_rules
cargo +nightly fuzz run probe fuzz/corpus/probe fuzz/seeds/probe -- -max_total_time=600
cargo +nightly fuzz run path_rules fuzz/corpus/path_rules fuzz/seeds/path_rules -- -max_total_time=600
```

## A crash

The input is saved under `fuzz/artifacts/<target>/`. Replay it, then shrink it:

```bash
cargo +nightly fuzz run <target> fuzz/artifacts/<target>/<file>
cargo +nightly fuzz tmin <target> fuzz/artifacts/<target>/<file>
```

Turn the shrunk input into a normal regression test, in `tests/probe.rs` or
`src/proxy/tests/path_rules.rs`, so that `cargo test` keeps it fixed without a nightly toolchain.

## Maintenance

CI checks the format of this crate and lints both this crate and the code of the proxy that exists
only under `cfg(fuzzing)`. It neither builds the targets with `cargo fuzz` nor runs them. After a
change to them or to the code they call, do all of it by hand:

```bash
cargo +nightly fuzz build
cargo fmt --check --manifest-path fuzz/Cargo.toml
RUSTFLAGS="--cfg fuzzing" cargo clippy --manifest-path fuzz/Cargo.toml -- -D warnings
RUSTFLAGS="--cfg fuzzing" cargo clippy --all-targets --all-features --target-dir target/fuzzing -- -D warnings
```

`fuzz/Cargo.lock` started as a copy of the root `Cargo.lock`, so that the targets run against the
dependency versions the proxy ships. After updating those, copy the root file over it again and
rebuild.
