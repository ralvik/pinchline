#!/usr/bin/env bash
# Mandatory verification gate for every change. Pure CLI/CI script.
# Usage: ./scripts/verify-rust.sh [--fast]
#   --fast  fmt, clippy and the quick pure suites: unit tests (`--lib --bins`) plus the
#           integration suites listed in FAST_SUITES below. Slow suites (CLI, chaos,
#           proxy integration) run only in the full gate; intended for agent
#           hooks.
set -euo pipefail

FAST=false
for arg in "$@"; do
    case "$arg" in
        --fast) FAST=true ;;
        -h|--help)
            echo "Usage: $0 [--fast]"
            exit 0
            ;;
        *)
            echo "Unknown argument: $arg" >&2
            echo "Usage: $0 [--fast]" >&2
            exit 2
            ;;
    esac
done

# Ensure Cargo/Rust binaries are in PATH (non-login shells, hooks).
if [ -f "$HOME/.cargo/env" ]; then
    . "$HOME/.cargo/env"
fi

cd "$(dirname "$0")/.."

echo "==> cargo fmt --check"
cargo fmt --check

echo "==> cargo clippy --all-targets --all-features -- -D warnings"
cargo clippy --all-targets --all-features -- -D warnings

if [ "$FAST" = true ]; then
    UNIT_TARGETS=(--lib --bins)
    # Pure, fast integration suites (no processes, no sockets). Add a suite
    # here only if it stays well under a few seconds.
    FAST_SUITES=(config config_upstream config_health config_io reply)
    SUITE_ARGS=()
    for suite in "${FAST_SUITES[@]}"; do
        SUITE_ARGS+=(--test "$suite")
    done
    echo "==> cargo test ${UNIT_TARGETS[*]} ${SUITE_ARGS[*]}"
    cargo test "${UNIT_TARGETS[@]}" "${SUITE_ARGS[@]}"
else
    echo "==> cargo test"
    cargo test

    # Broken intra-doc links are warnings in rustdoc and invisible to clippy.
    echo "==> cargo doc --no-deps (RUSTDOCFLAGS=-D warnings)"
    RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --quiet
fi

echo "==> All Rust verification checks passed."
