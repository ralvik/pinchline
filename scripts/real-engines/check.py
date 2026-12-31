"""Scenarios of scripts/real-engine-check.sh. Start them through that script."""

import argparse
import atexit
import collections
import http.client
import http.server
import ipaddress
import json
import os
import pathlib
import random
import re
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.parse

SCENARIOS = ["hung-idle", "saturated", "prefill-only", "unary-only"]

# Written into the proxy's configuration; the detection bounds are computed from them.
INTERVAL = 10.0
CHECK_TIMEOUT = 5.0

# Scrape period of /metrics, so also the resolution of every reported time.
POLL = 0.1
# Allowance over a detection bound: one scrape plus the scheduling noise of a busy host.
SLACK = 1.0

# The error of a request that was still running when the load ended.
STOPPED = "stopped by this script"


class Proxy:
    """One proxy process, with its configuration and log kept in `out`."""

    def __init__(self, args, out, name, upstreams):
        port, admin = free_ports(2)
        self.address = ("127.0.0.1", port)
        self.admin = ("127.0.0.1", admin)
        config = [
            f'listen_addr = "127.0.0.1:{port}"',
            f'admin_addr = "127.0.0.1:{admin}"',
            'default_pool = "check"',
            "[pools.check]",
            f"models = [{json.dumps(args.model)}]",
            f"upstreams = {json.dumps(upstreams)}",
            f"max_in_flight = {args.slots}",
        ]
        overrides = [
            f"{key} = {json.dumps(value)}"
            for key, value in [("ttft", args.ttft), ("request_total", args.request_total)]
            if value
        ]
        if overrides:
            config += ["[timeouts]"] + overrides
        config += [
            "[health_check]",
            f'interval = "{INTERVAL:g}s"',
            f'timeout = "{CHECK_TIMEOUT:g}s"',
        ]
        path = out / f"{name}.toml"
        path.write_text("\n".join(config) + "\n")
        self.log_path = out / f"{name}.log"
        with open(self.log_path, "wb") as log:
            self.process = subprocess.Popen(
                [args.proxy, "--config", str(path)], stdout=log, stderr=subprocess.STDOUT
            )
        atexit.register(self.stop)
        deadline = time.monotonic() + 10
        while True:
            try:
                self.scrape()
                return
            except OSError:
                if self.process.poll() is not None or time.monotonic() > deadline:
                    self.stop()
                    sys.exit(f"the proxy did not start, see {self.log_path}")
                time.sleep(0.05)

    def scrape(self):
        connection = http.client.HTTPConnection(*self.admin, timeout=5)
        try:
            connection.request("GET", "/metrics")
            text = connection.getresponse().read().decode()
        finally:
            connection.close()
        samples = {}
        for line in text.splitlines():
            match = re.match(r"pinchline_(\w+)(?:\{(.*)\})? (\S+)$", line)
            if match:
                labels = dict(re.findall(r'(\w+)="([^"]*)"', match[2] or ""))
                samples[(match[1], frozenset(labels.items()))] = float(match[3])
        return samples

    def stop(self):
        self.process.terminate()
        try:
            self.process.wait(40)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()

    def log_events(self):
        for line in self.log_path.read_text().splitlines():
            try:
                yield json.loads(line)
            except json.JSONDecodeError:
                continue


class Monitor(threading.Thread):
    """Scrapes the proxy and prints every change in the health of the upstreams."""

    def __init__(self, proxy, upstream):
        super().__init__(daemon=True)
        self.proxy = proxy
        self.upstream = upstream
        self.start_time = time.monotonic()
        self.lock = threading.Condition()
        self.checks = collections.Counter()
        self.ejections = collections.Counter()
        self.healthy = True
        self.in_flight = []
        self.host_load = 0.0
        self.timeline = open(proxy.log_path.with_suffix(".timeline"), "w", buffering=1)
        self.stopping = False
        self.failure = None

    def now(self):
        return time.monotonic() - self.start_time

    def note(self, text):
        line = f"  {self.now():7.1f}s  {text}"
        self.timeline.write(line + "\n")
        print(line, flush=True)

    def run(self):
        previous = {}
        try:
            while not self.stopping:
                samples = self.proxy.scrape()
                self.host_load = max(self.host_load, os.getloadavg()[0])
                current = {}
                for (name, labels), value in samples.items():
                    labels = dict(labels)
                    upstream = labels.get("upstream")
                    if name.startswith("upstream_health_checks_total"):
                        current[f"checks {labels['result']} {upstream}"] = int(value)
                    elif name.startswith("upstream_ejections_total"):
                        current[f"ejections {labels['reason']} {upstream}"] = int(value)
                    elif name in ("upstream_healthy", "upstream_suspect"):
                        current[f"{name[9:]} {upstream}"] = int(value)
                    elif name == "pool_fail_static":
                        current["fail_static"] = int(value)
                    elif name == "requests_in_flight" and upstream == self.upstream:
                        self.in_flight.append(int(value))
                for key, value in current.items():
                    if previous and previous[key] != value:
                        self.note(f"{key}: {previous[key]} -> {value}")
                previous = current
                with self.lock:
                    self.healthy = bool(current[f"healthy {self.upstream}"])
                    for key, value in current.items():
                        kind, _, rest = key.partition(" ")
                        label, _, upstream = rest.partition(" ")
                        if upstream == self.upstream:
                            {"checks": self.checks, "ejections": self.ejections}[kind][label] = (
                                value
                            )
                    self.lock.notify_all()
                time.sleep(POLL)
        except Exception as error:
            # Whatever ends this thread must reach `wait_for`, which would otherwise time out and
            # blame the engine.
            with self.lock:
                self.failure = f"reading /metrics failed: {error!r}"
                self.lock.notify_all()

    def wait_for(self, condition, timeout):
        """Returns the time at which `condition` held, or None after `timeout` seconds."""
        with self.lock:
            held = self.lock.wait_for(lambda: self.failure or condition(), timeout)
            if self.failure:
                sys.exit(self.failure)
            return self.now() if held else None

    def stop(self):
        self.stopping = True
        self.join()
        self.timeline.close()

    def summary(self):
        seen = self.in_flight
        return {
            "checks": dict(self.checks),
            "ejections": {k: v for k, v in self.ejections.items() if v},
            "in_flight_max": max(seen),
            "in_flight_at_max_share": round(sum(n >= max(seen) for n in seen) / len(seen), 3),
            # A busy host slows the engine down, which explains late or failed checks.
            "host_load_1m_max": round(self.host_load, 1),
        }


class Client(threading.Thread):
    """Sends one request after another, so that it holds a slot for as long as it runs."""

    def __init__(self, address, body, delay):
        super().__init__(daemon=True)
        self.address = address
        self.body = body
        self.delay = delay
        self.stopping = threading.Event()
        self.socket = None
        self.results = []

    def run(self):
        if self.stopping.wait(self.delay):
            return
        while not self.stopping.is_set():
            result = self.exchange()
            self.results.append(result)
            if result["status"] != 200 or result["error"]:
                # As an SDK does: wait what the proxy asks for, then send the request again.
                self.stopping.wait(result.pop("retry_after", None) or 1)

    def exchange(self):
        began = time.monotonic()
        result = {"began": began, "status": None, "error": None, "chunks": 0}
        connection = http.client.HTTPConnection(*self.address)
        try:
            connection.connect()
            self.socket = connection.sock
            connection.request(
                "POST",
                "/v1/completions",
                json.dumps(self.body()),
                {"Content-Type": "application/json", "Connection": "close"},
            )
            response = connection.getresponse()
            result["status"] = response.status
            result["head_s"] = round(time.monotonic() - began, 2)
            if response.headers.get_content_type() == "text/event-stream":
                read_stream(response, began, result)
            else:
                body = response.read()
                if response.status != 200:
                    result["error"] = error_code(body)
                    result["retry_after"] = float(response.headers.get("Retry-After") or 0)
        except (OSError, http.client.HTTPException) as error:
            result["error"] = type(error).__name__
        finally:
            connection.close()
        if result["error"] and self.stopping.is_set():
            result["error"] = STOPPED
        result["seconds"] = round(time.monotonic() - began, 2)
        return result

    def stop(self):
        self.stopping.set()
        if self.socket:
            try:
                self.socket.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass


def read_stream(response, began, result):
    last = None
    done = False
    result["max_gap_s"] = 0.0
    try:
        while line := response.readline():
            if not line.startswith(b"data:"):
                continue
            now = time.monotonic()
            if last is None:
                result["ttft_s"] = round(now - began, 2)
            else:
                result["max_gap_s"] = round(max(result["max_gap_s"], now - last), 2)
            last = now
            result["chunks"] += 1
            if line.startswith(b'data: {"error"'):
                result["error"] = error_code(line[5:])
            done = done or line.startswith(b"data: [DONE]")
    finally:
        # A stream that stalls has no later chunk to measure its last silence by.
        if last is not None:
            result["max_gap_s"] = round(max(result["max_gap_s"], time.monotonic() - last), 2)
    if not done and not result["error"]:
        # `readline` reports a stream cut short as an ordinary end.
        result["error"] = "stream cut short"


def error_code(body):
    """Returns only the code of an error, because its message can quote the request."""
    try:
        error = json.loads(body)["error"]
        return str(error.get("code") or error.get("type"))
    except (ValueError, KeyError, TypeError, AttributeError):
        return "unreadable error body"


class StandIn(http.server.BaseHTTPRequestHandler):
    """A second upstream that always works: it streams slowly, or answers after two seconds."""

    protocol_version = "HTTP/1.1"

    def do_POST(self):
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        try:
            if request.get("stream"):
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Transfer-Encoding", "chunked")
                self.end_headers()
                for _ in range(120):
                    self.wfile.write(b"a\r\ndata: {}\n\n\r\n")
                    time.sleep(0.25)
                self.wfile.write(b"e\r\ndata: [DONE]\n\n\r\n0\r\n\r\n")
            else:
                if request["max_tokens"] > 1:
                    time.sleep(2)
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", "2")
                self.end_headers()
                self.wfile.write(b"{}")
        except OSError:
            pass
        self.close_connection = True

    def log_message(self, *_):
        pass


def free_ports(count):
    sockets = [socket.create_server(("127.0.0.1", 0)) for _ in range(count)]
    ports = [s.getsockname()[1] for s in sockets]
    for s in sockets:
        s.close()
    return ports


def completion(args, prompt_tokens, max_tokens, stream):
    """Builds requests whose prompts share no prefix, or the engine would reuse its cache."""

    def body():
        return {
            "model": args.model,
            "prompt": [random.randrange(1000, 30000) for _ in range(prompt_tokens)],
            "max_tokens": max_tokens,
            "temperature": 0,
            "ignore_eos": True,
            "stream": stream,
        }

    return body


def shell(command):
    began = time.monotonic()
    subprocess.run(command, shell=True, check=True, stdout=subprocess.DEVNULL)
    return time.monotonic() - began


def upstream_id(url):
    """The `host:port` by which the proxy names this upstream in its metrics."""
    host = url.hostname  # Lower-cased, without the brackets of an IPv6 address.
    if ":" in host:
        host = f"[{ipaddress.IPv6Address(host)}]"
    return f"{host}:{url.port}"


def engine_health(engine):
    """Asks the engine itself, to tell a hang that /health sees from one that it does not."""
    connection = http.client.HTTPConnection(engine, timeout=2)
    try:
        connection.request("GET", "/health")
        return connection.getresponse().status
    except socket.timeout:
        # Caught by type: its name is `timeout` before Python 3.10 and `TimeoutError` since.
        return "timeout"
    except (OSError, http.client.HTTPException) as error:
        return type(error).__name__
    finally:
        connection.close()


def hung_idle(args, out, engine, after_traffic):
    """Suspends the engine at the start of a check interval, where detection takes longest."""
    name = "hung-idle" + ("-after-traffic" if after_traffic else "")
    intervals = 4 if after_traffic else 3
    bound = intervals * INTERVAL + CHECK_TIMEOUT
    proxy = Proxy(args, out, name, [f"http://{engine}"])
    monitor = Monitor(proxy, engine)
    monitor.start()
    try:
        if (
            monitor.wait_for(lambda: monitor.checks["ok"] >= 1, 2 * INTERVAL + CHECK_TIMEOUT)
            is None
        ):
            return {"verdict": "FAIL", "why": "the engine passed no check before the hang"}
        if after_traffic:
            warm = Client(proxy.address, completion(args, 8, 1, False), 0).exchange()
            monitor.note(f"one request completed: status {warm['status']}")
            if warm["status"] != 200 or warm["error"]:
                why = f"the request before the hang got status {warm['status']}, {warm['error']}"
                return {"verdict": "FAIL", "why": why}
        began = monitor.now()
        try:
            # Inside the `try`, because a command that fails or is interrupted may have suspended.
            shell(args.suspend)
            suspended = monitor.now()
            monitor.note(f"engine suspended (the command took {suspended - began:.2f}s)")
            ejected = monitor.wait_for(lambda: monitor.ejections["check"], bound + 15)
            health = engine_health(engine)
            monitor.note(f"engine's own /health while suspended: {health}")
        finally:
            shell(args.resume)
        resumed = monitor.now()
        monitor.note("engine resumed")
        result = {"bound_s": bound, "slack_s": SLACK, "engine_health_while_suspended": health}
        failures = []
        # A hung engine answers /health or leaves it waiting; a dead one refuses or drops it.
        if health not in (200, "timeout"):
            failures.append(f"the engine's /health gave {health}, so it did not just hang")
        if ejected is None:
            failures.append("never ejected by a check")
        else:
            recovered = monitor.wait_for(lambda: monitor.healthy, 120)
            # From before the command, so that its own duration is never hidden.
            result["ejected_after_s"] = round(ejected - began, 1)
            result["recovered_after_s"] = recovered and round(recovered - resumed, 1)
            served = Client(proxy.address, completion(args, 8, 1, False), 0).exchange()
            result["request_after_recovery"] = served["status"]
            if ejected - began > bound + SLACK:
                failures.append("ejected too late")
            if not recovered:
                failures.append("not healthy again after the resume")
            if served["status"] != 200:
                failures.append("the request after recovery failed")
        result["verdict"] = "FAIL" if failures else "PASS"
        if failures:
            result["why"] = "; ".join(failures)
        return result | monitor.summary()
    finally:
        monitor.stop()
        proxy.stop()


def progressed(results):
    """Whether every request of a client got each token, the first included, within one interval."""
    return any("ttft_s" in r for r in results) and all(
        r["error"] in (None, STOPPED)
        # A request without a token waited for one as long as it lasted.
        and r.get("ttft_s", r["seconds"]) < INTERVAL
        and r.get("max_gap_s", 0) < INTERVAL
        for r in results
    )


def under_load(args, out, engine, name, body, seconds):
    """Holds the slots for `seconds`, then lets go and waits for the upstream to be healthy."""
    upstreams = [f"http://{engine}"]
    saturated = name == "saturated"
    # One per slot: a client that waits for a slot would be taken for one that makes no progress.
    clients = args.slots if saturated else args.clients or args.slots
    stand_in = None
    if args.stand_in and not saturated:
        stand_in = http.server.ThreadingHTTPServer(("127.0.0.1", 0), StandIn)
        stand_in.daemon_threads = True
        threading.Thread(target=stand_in.serve_forever, daemon=True).start()
        upstreams.append(f"http://127.0.0.1:{stand_in.server_port}")
        clients += args.slots
        name += "-stand-in"
    proxy = Proxy(args, out, name, upstreams)
    monitor = Monitor(proxy, engine)
    monitor.start()
    load = [Client(proxy.address, body, i * args.stagger) for i in range(clients)]
    try:
        for client in load:
            client.start()
        if saturated:
            # The share of time with every slot held is judged without the ramp.
            monitor.wait_for(lambda: False, (clients - 1) * args.stagger + SLACK)
            monitor.in_flight.clear()
        monitor.wait_for(lambda: False, seconds)
        result = {"seconds": seconds, "clients": clients} | monitor.summary()
        result["healthy_at_the_end"] = monitor.healthy
        monitor.note("clients leave")
        left = monitor.now()
        for client in load:
            client.stop()
        for client in load:
            client.join(10)
        if not monitor.healthy:
            recovered = monitor.wait_for(lambda: monitor.healthy, 180)
            result["recovered_after_clients_left_s"] = recovered and round(recovered - left, 1)
    finally:
        for client in load:
            client.stop()
        monitor.stop()
        proxy.stop()
        if stand_in:
            stand_in.shutdown()
    requests = sorted((r for c in load for r in c.results), key=lambda r: r["began"])
    for request in requests:
        request["began"] = round(request["began"] - monitor.start_time, 1)
        request.pop("retry_after", None)
    (out / f"{name}.requests.json").write_text("\n".join(map(json.dumps, requests)) + "\n")
    result["clients_saw"] = dict(
        collections.Counter(f"{r['status']} {r['error'] or 'ok'}" for r in requests)
    )
    done = [r for r in requests if r["status"] == 200 and not r["error"]]
    result["completed_seconds"] = spread([r["seconds"] for r in done])
    result["ttft_seconds"] = spread([r["ttft_s"] for r in requests if "ttft_s" in r])
    result["longest_token_gap_s"] = max(
        (r["max_gap_s"] for r in requests if "max_gap_s" in r), default=None
    )
    result["chunks"] = sum(r["chunks"] for r in requests)
    result["proxy_outcomes"] = outcomes(proxy)
    if saturated:
        stalled = sum(not progressed(c.results) for c in load)
        result["clients_without_progress"] = stalled
        full = result["in_flight_max"] == args.slots and result["in_flight_at_max_share"] > 0.9
        kept = not result["ejections"] and result["healthy_at_the_end"]
        result["verdict"] = "PASS" if full and kept and not stalled else "FAIL"
    else:
        result["verdict"] = "recorded"
    return result


def spread(values):
    if not values:
        return None
    return {"n": len(values), "min": min(values), "max": max(values)}


def outcomes(proxy):
    counts = collections.Counter()
    for event in proxy.log_events():
        fields = event.get("fields", {})
        if fields.get("event.name") == "http.request.completed":
            counts[f"{fields.get('upstream.id', '-')} {fields['request.outcome']}"] += 1
    return dict(counts)


def main():
    parser = argparse.ArgumentParser(prog="real-engine-check.sh", usage=argparse.SUPPRESS)
    parser.add_argument("scenarios", nargs="*", metavar="SCENARIO", help=", ".join(SCENARIOS))
    parser.add_argument("--engine", required=True, help="address of the engine, http://host:port")
    parser.add_argument("--model", required=True, help="model name that the engine serves")
    parser.add_argument("--slots", required=True, type=int, help="the engine's real parallelism")
    parser.add_argument("--suspend", required=True, help="command that suspends the engine")
    parser.add_argument("--resume", required=True, help="command that resumes it")
    parser.add_argument("--proxy", required=True, help=argparse.SUPPRESS)
    parser.add_argument("--out", type=pathlib.Path, help="directory for logs (default: a new one)")
    parser.add_argument(
        "--seconds",
        type=int,
        default=150,
        help="length of a load; saturated: at least 60, from when its last client has started "
        "(default: 150)",
    )
    parser.add_argument(
        "--stream-tokens", type=int, default=2000, help="saturated: tokens per stream"
    )
    parser.add_argument(
        "--prefill-tokens", type=int, default=2000, help="prefill-only: prompt length"
    )
    parser.add_argument(
        "--unary-tokens", type=int, default=2000, help="unary-only: tokens per answer"
    )
    parser.add_argument(
        "--clients",
        type=int,
        help="clients of a load (default: one per slot); saturated always uses one per slot",
    )
    parser.add_argument("--stagger", type=float, default=2.0, help="seconds between client starts")
    parser.add_argument("--ttft", help="proxy timeout, e.g. 10s (default: the proxy's)")
    parser.add_argument("--request-total", help="proxy timeout, e.g. 30s (default: the proxy's)")
    parser.add_argument(
        "--stand-in",
        action="store_true",
        help="prefill-only, unary-only: add a second upstream that always works, and clients for it",
    )
    args = parser.parse_args()
    unknown = set(args.scenarios) - set(SCENARIOS)
    if unknown:
        parser.error(f"unknown scenario: {', '.join(sorted(unknown))}")
    if "saturated" in (args.scenarios or SCENARIOS) and args.seconds < 60:
        parser.error("saturated needs --seconds of at least 60")
    url = urllib.parse.urlsplit(args.engine)
    if url.scheme != "http" or not url.port:
        parser.error("--engine must be http://host:port")
    engine = upstream_id(url)
    out = args.out or pathlib.Path(tempfile.mkdtemp(prefix="real-engine-check-"))
    out.mkdir(parents=True, exist_ok=True)

    # So that a `kill` or a closed terminal also runs the cleanup that resumes the engine and stops
    # the proxy. An ignored SIGHUP stays ignored: that is how `nohup` keeps a run going.
    def terminate(number, _):
        sys.exit(128 + number)

    signal.signal(signal.SIGTERM, terminate)
    if signal.getsignal(signal.SIGHUP) != signal.SIG_IGN:
        signal.signal(signal.SIGHUP, terminate)

    runs = []
    for scenario in args.scenarios or SCENARIOS:
        if scenario == "hung-idle":
            runs.append((scenario, lambda: hung_idle(args, out, engine, False)))
            runs.append((scenario + "-after-traffic", lambda: hung_idle(args, out, engine, True)))
            continue
        body = {
            "saturated": completion(args, 8, args.stream_tokens, True),
            "prefill-only": completion(args, args.prefill_tokens, 1, True),
            "unary-only": completion(args, 8, args.unary_tokens, False),
        }[scenario]
        run = (args, out, engine, scenario, body, args.seconds)
        runs.append((scenario, lambda run=run: under_load(*run)))

    results = {}
    for name, run in runs:
        print(f"==> {name}", flush=True)
        results[name] = run()
        print(json.dumps(results[name], indent=2), flush=True)
    (out / "results.json").write_text(json.dumps(results, indent=2) + "\n")
    print("==> Summary")
    for name, result in results.items():
        print(f"{result['verdict']:9} {name}")
    print(f"logs: {out}")
    if any(result["verdict"] == "FAIL" for result in results.values()):
        sys.exit(1)


if __name__ == "__main__":
    main()
