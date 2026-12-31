#!/usr/bin/env bash
# Runs the health check of the release build against a real inference engine that is already up.
#
# Usage:
#   ./scripts/real-engine-check.sh --engine http://HOST:PORT --model NAME --slots N \
#       --suspend CMD --resume CMD [options] [SCENARIO...]
#
# Scenarios (default: all four, in this order):
#   hung-idle     engine suspended while no request runs: must be ejected by a check within the
#                 detection time, plus 1 s of slack for the 0.1 s scrape and a busy host, then
#                 recover; its /health must meanwhile answer 200 or time out
#   saturated     every slot streams tokens, for --seconds of at least 60: must not be ejected,
#                 and every client must get its first and each later token within 10 s
#   prefill-only  every slot holds a long prefill: recorded, no verdict
#   unary-only    every slot holds a non-streaming request: recorded, no verdict
#
# --slots is the engine's real parallelism (vLLM --max-num-seqs, llama.cpp --parallel).
# CMD is a shell command that stops the engine without closing its sockets, and one that undoes it:
#   Docker:   --suspend 'docker pause engine'            --resume 'docker unpause engine'
#   process:  --suspend 'pkill -STOP -x llama-server'    --resume 'pkill -CONT -x llama-server'
#   only vLLM's engine core, so that its HTTP server keeps answering /health:
#             --suspend 'pkill -STOP -x VLLM::EngineCor' --resume 'pkill -CONT -x VLLM::EngineCor'
#
# The proxy runs with `generate` checks every 10 s with a 5 s timeout, and built-in defaults for
# the rest unless --ttft or --request-total is given. Other options: --help. Exits 1 if hung-idle or
# saturated fails. Needs bash, cargo and python3 (standard library only). Generated text is
# discarded, never printed or saved.
set -euo pipefail

if [ -f "$HOME/.cargo/env" ]; then
    . "$HOME/.cargo/env"
fi

root="$(cd "$(dirname "$0")/.." && pwd)"
check="$root/scripts/real-engines/check.py"

for arg in "$@"; do
    case "$arg" in
        -h | --help)
            sed -n '2,/^set -euo/{/^set -euo/d;s/^# \{0,1\}//;p;}' "$0"
            exec python3 "$check" --help
            ;;
    esac
done

cargo build --release --manifest-path "$root/Cargo.toml"
target="${CARGO_TARGET_DIR:-$root/target}"
exec python3 "$check" --proxy "$target/release/pinchline" "$@"
