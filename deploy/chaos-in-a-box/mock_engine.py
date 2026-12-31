#!/usr/bin/env python3
"""Minimal pure-stdlib mock OpenAI-compatible inference engine for chaos-in-a-box.

Supports:
- GET  /health               -> 200 {"status": "ok"}
- POST /v1/completions       -> 1-token canary response
- POST /v1/chat/completions  -> streaming SSE response with optional prefill delay,
                                keep-alive comment pings, or large payload for slow-reader testing.

Logs disconnect events promptly so run.sh can assert immediate cancellation propagation.
"""

from __future__ import annotations

import argparse
import json
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PRINT_LOCK = threading.Lock()


def log(name: str, message: str) -> None:
    ts = time.strftime("%H:%M:%S")
    with PRINT_LOCK:
        print(f"[{ts}] [{name}] {message}", flush=True)


def make_handler(engine_name: str):
    class MockEngineHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args) -> None:  # noqa: A002
            return

        def _read_body(self) -> bytes:
            length = self.headers.get("Content-Length")
            if length is not None:
                n = int(length)
                return self.rfile.read(n) if n > 0 else b""
            if self.headers.get("Transfer-Encoding", "").lower() == "chunked":
                chunks = []
                while True:
                    line = self.rfile.readline().strip()
                    size = int(line, 16)
                    if size == 0:
                        self.rfile.readline()
                        break
                    chunks.append(self.rfile.read(size))
                    self.rfile.readline()
                return b"".join(chunks)
            return b""

        def _send_json(self, status: int, payload: dict) -> None:
            raw = json.dumps(payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(raw)
            self.wfile.flush()

        def _write_chunk(self, data: bytes) -> None:
            self.wfile.write(f"{len(data):x}\r\n".encode("ascii") + data + b"\r\n")
            self.wfile.flush()

        def _end_chunked(self) -> None:
            self.wfile.write(b"0\r\n\r\n")
            self.wfile.flush()

        def _start_sse(self) -> None:
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Transfer-Encoding", "chunked")
            self.send_header("Connection", "close")
            self.end_headers()

        def do_GET(self) -> None:  # noqa: N802
            if self.path == "/health":
                self._send_json(200, {"status": "ok"})
                return
            self._send_json(404, {"error": {"message": "not found", "type": "invalid_request_error", "code": "not_found"}})

        def do_POST(self) -> None:  # noqa: N802
            raw_body = self._read_body()
            try:
                body = json.loads(raw_body.decode("utf-8")) if raw_body else {}
            except (UnicodeDecodeError, json.JSONDecodeError):
                self._send_json(400, {"error": {"message": "invalid json", "type": "invalid_request_error", "code": "invalid_json"}})
                return

            if self.path == "/v1/completions":
                self._send_json(
                    200,
                    {
                        "id": "cmpl-canary",
                        "object": "text_completion",
                        "model": body.get("model", "demo"),
                        "choices": [{"index": 0, "text": "ok", "finish_reason": "length"}],
                    },
                )
                return

            if self.path == "/v1/chat/completions":
                self._handle_chat(body)
                return

            self._send_json(404, {"error": {"message": "not found", "type": "invalid_request_error", "code": "not_found"}})

        def _handle_chat(self, body: dict) -> None:
            scenario = self.headers.get("X-Demo-Scenario", "normal")
            stream = bool(body.get("stream", False))
            if not stream:
                self._send_json(
                    200,
                    {
                        "id": "chatcmpl-demo",
                        "object": "chat.completion",
                        "model": body.get("model", "demo"),
                        "choices": [
                            {
                                "index": 0,
                                "message": {"role": "assistant", "content": f"hello from {engine_name}"},
                                "finish_reason": "stop",
                            }
                        ],
                    },
                )
                return

            self._start_sse()
            try:
                if scenario == "slow-prefill":
                    log(engine_name, "scenario=slow-prefill: sending keep-alive pings for 2.5s before first token")
                    for _ in range(5):
                        self._write_chunk(b": keep-alive\n\n")
                        time.sleep(0.5)
                    self._write_chunk(b'data: {"choices":[{"delta":{"content":"after prefill"}}]}\n\n')
                    self._write_chunk(b"data: [DONE]\n\n")
                    self._end_chunked()
                    return

                if scenario == "abort":
                    log(engine_name, "scenario=abort: streaming tokens until client disconnects")
                    for i in range(200):
                        payload = json.dumps({"choices": [{"delta": {"content": f"tok-{i} "}}]}).encode("utf-8")
                        self._write_chunk(b"data: " + payload + b"\n\n")
                        time.sleep(0.05)
                    self._write_chunk(b"data: [DONE]\n\n")
                    self._end_chunked()
                    return

                if scenario == "slow-reader":
                    log(engine_name, "scenario=slow-reader: flooding multi-MiB SSE stream")
                    filler = "x" * 16384
                    chunk = f'data: {{"choices":[{{"delta":{{"content":"{filler}"}}}}]}}\n\n'.encode("utf-8")
                    for _ in range(1024):  # up to ~16 MiB
                        self._write_chunk(chunk)
                    self._write_chunk(b"data: [DONE]\n\n")
                    self._end_chunked()
                    return

                # Default fast SSE reply
                for word in ("hello", "from", engine_name):
                    payload = json.dumps({"choices": [{"delta": {"content": word + " "}}]}).encode("utf-8")
                    self._write_chunk(b"data: " + payload + b"\n\n")
                    time.sleep(0.02)
                self._write_chunk(b"data: [DONE]\n\n")
                self._end_chunked()
            except (BrokenPipeError, ConnectionResetError, OSError) as exc:
                log(engine_name, f"UPSTREAM_DISCONNECT scenario={scenario} err={type(exc).__name__}")

    return MockEngineHandler


def main() -> int:
    parser = argparse.ArgumentParser(description="Mock OpenAI-compatible engine for chaos-in-a-box")
    parser.add_argument("--name", required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    args = parser.parse_args()

    server = ThreadingHTTPServer((args.host, args.port), make_handler(args.name))
    server.daemon_threads = True
    log(args.name, f"listening on http://{args.host}:{args.port}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    sys.exit(main())
