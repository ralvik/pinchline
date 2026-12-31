# chaos-in-a-box (no GPU required)

A self-contained local demo using two pure-Python mock inference engines behind the real `pinchline` binary. No GPU, Docker, or model downloads required.

## Run

```bash
./deploy/chaos-in-a-box/run.sh
```

If `target/release/pinchline` does not exist yet, the script builds it first. Set `PINCHLINE_BIN=/path/to/pinchline` to test a prebuilt binary.

## What it demonstrates

1. **Slow prefill + SSE keep-alive filtering:** `engine-1` emits `: keep-alive` comments for 2.5 s before its first `data:` token. `pinchline` holds the response head, leaks zero keep-alive lines, and completes the stream cleanly.
2. **`SIGSTOP` hang detection and recovery:** `engine-1` is paused with `kill -STOP` (leaving sockets open). The active one-token canary ejects it, requests fail over to `engine-2`, and `kill -CONT` restores `engine-1` to healthy.
3. **Immediate client abort:** a client reads 3 SSE chunks and closes abruptly. The mock engine records the upstream disconnect immediately.
4. **Slow-reader eviction:** a client stalls without reading a multi-MiB stream and is evicted by `client_write_stall` (`slow_reader` metric increments) while a concurrent healthy request completes normally.
