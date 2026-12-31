#!/usr/bin/env bash
# Self-contained no-GPU demo reproducing four core pinchline behaviors in ~1-2 minutes:
#   1. Slow prefill + SSE keep-alive filtering (no leaked pings, stream completes)
#   2. SIGSTOP hung engine detection, canary ejection, failover, and recovery on SIGCONT
#   3. Immediate client abort propagation to upstream
#   4. Slow-reader eviction while a healthy concurrent client completes normally
set -euo pipefail

DEMO_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "$DEMO_DIR/../.." && pwd)"
TMP_DIR="$(mktemp -d)"

ENGINE1_LOG="$TMP_DIR/engine1.log"
ENGINE2_LOG="$TMP_DIR/engine2.log"
PROXY_LOG="$TMP_DIR/proxy.log"

PIDS=()
cleanup() {
    # Ensure engine-1 is resumed before killing so it exits cleanly.
    if [ -n "${ENGINE1_PID:-}" ]; then
        kill -CONT "$ENGINE1_PID" 2>/dev/null || true
    fi
    for pid in "${PIDS[@]:-}"; do
        kill "$pid" 2>/dev/null || true
    done
    for pid in "${PIDS[@]:-}"; do
        wait "$pid" 2>/dev/null || true
    done
    rm -rf "$TMP_DIR"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

PROXY_BIN="${PINCHLINE_BIN:-$REPO_ROOT/target/release/pinchline}"
if [ ! -x "$PROXY_BIN" ]; then
    echo "==> Building pinchline (release)..."
    cargo build --release --locked --manifest-path "$REPO_ROOT/Cargo.toml" --bin pinchline
    PROXY_BIN="$REPO_ROOT/target/release/pinchline"
fi

echo "==> Starting mock engines and pinchline..."
python3 "$DEMO_DIR/mock_engine.py" --name engine-1 --port 18001 >"$ENGINE1_LOG" 2>&1 &
ENGINE1_PID=$!
PIDS+=("$ENGINE1_PID")

python3 "$DEMO_DIR/mock_engine.py" --name engine-2 --port 18002 >"$ENGINE2_LOG" 2>&1 &
ENGINE2_PID=$!
PIDS+=("$ENGINE2_PID")

"$PROXY_BIN" --config "$DEMO_DIR/config.toml" >"$PROXY_LOG" 2>&1 &
PROXY_PID=$!
PIDS+=("$PROXY_PID")

for url in http://127.0.0.1:18001/health http://127.0.0.1:18002/health http://127.0.0.1:19090/readyz; do
    for _ in $(seq 1 50); do
        if curl -fsS "$url" >/dev/null 2>&1; then
            break
        fi
        sleep 0.1
    done
    curl -fsS "$url" >/dev/null
done

metric_value() {
    local pattern="$1"
    curl -fsS http://127.0.0.1:19090/metrics | awk -v pat="$pattern" '!found && index($0, pat) == 1 { print $2; found=1 }'
}

FAILURES=0
pass() { echo "    PASS: $1"; }
fail() { echo "    FAIL: $1"; FAILURES=$((FAILURES + 1)); }

echo
echo "==> Scenario 1: Slow prefill + SSE keep-alive filtering"
OUT1="$(curl -fsS -N http://127.0.0.1:18000/v1/chat/completions \
    -H 'Content-Type: application/json' \
    -H 'X-Demo-Scenario: slow-prefill' \
    -d '{"model":"demo-model","stream":true,"messages":[{"role":"user","content":"hi"}]}')"
if echo "$OUT1" | grep -q "after prefill" && ! echo "$OUT1" | grep -q ": keep-alive"; then
    pass "completed after 2.5s prefill with zero leaked ': keep-alive' lines"
else
    fail "unexpected output: $OUT1"
fi

echo
echo "==> Scenario 2: SIGSTOP hung engine -> canary ejection -> recovery on SIGCONT"
kill -STOP "$ENGINE1_PID"
EJECTED=false
for _ in $(seq 1 40); do
    val="$(metric_value 'pinchline_upstream_healthy{pool="demo",upstream="127.0.0.1:18001"} ')"
    if [ "$val" = "0" ]; then
        EJECTED=true
        break
    fi
    sleep 0.5
done
if [ "$EJECTED" = true ]; then
    pass "engine-1 ejected after SIGSTOP"
else
    fail "engine-1 was not ejected within 20s"
fi

FAILOVER_OK=true
for _ in 1 2 3; do
    if ! curl -fsS http://127.0.0.1:18000/v1/chat/completions \
        -H 'Content-Type: application/json' \
        -d '{"model":"demo-model","stream":false,"messages":[{"role":"user","content":"ping"}]}' | grep -q "engine-2"; then
        FAILOVER_OK=false
    fi
done
if [ "$FAILOVER_OK" = true ]; then
    pass "traffic failed over cleanly to engine-2 while engine-1 was paused"
else
    fail "failover to engine-2 did not succeed"
fi

kill -CONT "$ENGINE1_PID"
RECOVERED=false
for _ in $(seq 1 40); do
    val="$(metric_value 'pinchline_upstream_healthy{pool="demo",upstream="127.0.0.1:18001"} ')"
    if [ "$val" = "1" ]; then
        RECOVERED=true
        break
    fi
    sleep 0.5
done
if [ "$RECOVERED" = true ]; then
    pass "engine-1 recovered to healthy after SIGCONT"
else
    fail "engine-1 did not recover within 20s"
fi

echo
echo "==> Scenario 3: Immediate client abort propagation"
python3 - <<'PY'
import socket, time

body = b'{"model":"demo-model","stream":true,"messages":[{"role":"user","content":"abort"}]}'
req = (
    b"POST /v1/chat/completions HTTP/1.1\r\n"
    b"Host: 127.0.0.1:18000\r\n"
    b"Content-Type: application/json\r\n"
    b"X-Demo-Scenario: abort\r\n"
    + f"Content-Length: {len(body)}\r\n".encode()
    + b"Connection: close\r\n\r\n"
    + body
)
with socket.create_connection(("127.0.0.1", 18000), timeout=5) as s:
    s.sendall(req)
    received = b""
    while received.count(b"data: ") < 3:
        chunk = s.recv(4096)
        if not chunk:
            break
        received += chunk
time.sleep(0.5)
PY
if grep -q "UPSTREAM_DISCONNECT scenario=abort" "$ENGINE1_LOG" "$ENGINE2_LOG"; then
    pass "mock engine observed immediate upstream disconnect after client abort"
else
    fail "mock engine did not record UPSTREAM_DISCONNECT for scenario=abort"
fi

echo
echo "==> Scenario 4: Slow-reader eviction (healthy client unaffected)"
python3 - <<'PY' &
import socket, time

body = b'{"model":"demo-model","stream":true,"messages":[{"role":"user","content":"slow"}]}'
req = (
    b"POST /v1/chat/completions HTTP/1.1\r\n"
    b"Host: 127.0.0.1:18000\r\n"
    b"Content-Type: application/json\r\n"
    b"X-Demo-Scenario: slow-reader\r\n"
    + f"Content-Length: {len(body)}\r\n".encode()
    + b"Connection: close\r\n\r\n"
    + body
)
s = socket.create_connection(("127.0.0.1", 18000), timeout=5)
s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
s.sendall(req)
# Read just enough to consume the head, then stop reading to stall the proxy write side.
s.recv(64)
time.sleep(10)
s.close()
PY
SLOW_PID=$!
PIDS+=("$SLOW_PID")

# Healthy client completes while slow reader is stalled.
if curl -fsS http://127.0.0.1:18000/v1/chat/completions \
    -H 'Content-Type: application/json' \
    -d '{"model":"demo-model","stream":false,"messages":[{"role":"user","content":"fast"}]}' | grep -q "hello from engine"; then
    pass "concurrent healthy client completed while slow reader was stalled"
else
    fail "concurrent healthy client failed"
fi

EVICTED=false
for _ in $(seq 1 30); do
    val="$(metric_value 'pinchline_requests_total{pool="demo",outcome="slow_reader"} ')"
    if [ "${val:-0}" -ge 1 ] 2>/dev/null; then
        EVICTED=true
        break
    fi
    sleep 0.5
done
wait "$SLOW_PID" 2>/dev/null || true
if [ "$EVICTED" = true ]; then
    pass "slow reader evicted (slow_reader counter incremented)"
else
    fail "slow reader was not evicted within 15s"
fi

echo
echo "==> Metrics summary"
curl -fsS http://127.0.0.1:19090/metrics | grep -E '^(pinchline_requests_total|pinchline_upstream_ejections_total|pinchline_upstream_healthy)' | head -n 40

echo
if [ "$FAILURES" -ne 0 ]; then
    echo "chaos-in-a-box FAILED ($FAILURES scenario(s) failed)" >&2
    exit 1
fi
echo "chaos-in-a-box PASSED (4/4 scenarios)"
