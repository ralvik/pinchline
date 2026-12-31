#!/usr/bin/env bash
# Soak measurement of memory and descriptors with many SSE streams (Linux only).
# Usage: STREAMS=10000 ./scripts/soak.sh [test name filter]
#   STREAMS         largest stream count (default 10000)
#   SOAK_RATE       chunks per second of a healthy stream (default 30)
#   SOAK_HOLD_SECS  seconds each plateau is sampled (default 15)
# Needs `ss` (package iproute2). The host kernel memory read is that of the whole host: run it on
# an otherwise idle one.
set -euo pipefail

STREAMS="${STREAMS:-10000}"
export STREAMS

if [ "$(uname -s)" != "Linux" ]; then
    echo "soak: Linux only, the measurements read /proc" >&2
    exit 1
fi
case "$STREAMS" in
    ''|*[!0-9]*|0*)
        echo "soak: STREAMS must be a positive number without leading zeros, got '$STREAMS'" >&2
        exit 2
        ;;
esac

if ! command -v ss >/dev/null 2>&1; then
    echo "soak: 'ss' is not installed; the proxy's socket memory is read with it" \
        "(package iproute2)." >&2
    exit 1
fi

# The proxy holds two descriptors per stream and keeps 256 in reserve.
needed=$((2 * STREAMS + 256))
hard="$(ulimit -Hn)"
if [ "$hard" != "unlimited" ] && [ "$hard" -lt "$needed" ]; then
    echo "soak: STREAMS=$STREAMS needs $needed descriptors, the hard open-file limit is $hard." >&2
    echo "soak: raise the limit (ulimit -Hn as root, or LimitNOFILE) or use" \
        "STREAMS=$(((hard - 256) / 2)) or fewer." >&2
    exit 1
fi
if [ "$(ulimit -Sn)" != "unlimited" ] && [ "$(ulimit -Sn)" -lt "$needed" ]; then
    ulimit -Sn "$needed"
fi

# A stalled stream was measured at roughly 430 KiB of kernel buffers over all its socket ends.
read -r _ _ tcp_max < /proc/sys/net/ipv4/tcp_mem
tcp_max_kib=$((tcp_max * $(getconf PAGESIZE) / 1024))
if [ $((STREAMS * 430)) -gt "$tcp_max_kib" ]; then
    echo "soak: warning: $STREAMS stalled streams may exceed net.ipv4.tcp_mem" \
        "($((tcp_max_kib / 1024)) MiB); the kernel figures would then be capped." >&2
fi

# Ensure Cargo/Rust binaries are in PATH (non-login shells).
if [ -f "$HOME/.cargo/env" ]; then
    . "$HOME/.cargo/env"
fi

cd "$(dirname "$0")/.."

echo "==> soak with STREAMS=$STREAMS"
cargo test --release --test soak -- --ignored --nocapture --test-threads=1 "$@"
