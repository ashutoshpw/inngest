#!/usr/bin/env python3
"""Event-to-result smoke test: real TypeScript SDK app against the Rust CLI.

Starts an authenticated Valkey, `inngest start` and `inngest dev`, and the Node app in
app.mjs, registers through the SDK's normal PUT flow, sends events, polls
GET /native/v1/runs/{run_id} until terminal and asserts the outcome.
"""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import shutil
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

HERE = pathlib.Path(__file__).resolve().parent
RUST_DIR = HERE.parent.parent
VALKEY_DEFAULT = pathlib.Path.home() / ".cache/valkey-8.0.11/source/src/valkey-server"
SIGNING_KEY = "signkey-test-0123456789abcdef0123456789abcdef"
SERVICE_SIGNING_KEY = "0123456789abcdef0123456789abcdef"
EVENT_KEY = "e2e-event-key"
VALKEY_PASSWORD = "ts-sdk-e2e-valkey-password"
CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def stop(proc: subprocess.Popen | None) -> None:
    if proc is None or proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=8)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=3)


def http(method: str, url: str, body: object | None = None, key: str | None = SIGNING_KEY):
    data = None if body is None else json.dumps(body).encode()
    headers = {}
    if data is not None:
        headers["Content-Type"] = "application/json"
    if key:
        headers["Authorization"] = f"Bearer {key}"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def wait_for(fn, what: str, timeout: float):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            value = fn()
            if value:
                return value
        except Exception as e:  # noqa: BLE001
            last = e
        time.sleep(0.1)
    raise RuntimeError(f"timed out waiting for {what}: {last}")


def ulid(blob: bytes) -> str:
    n = int.from_bytes(blob, "big")
    return "".join(CROCKFORD[(n >> (5 * i)) & 31] for i in reversed(range(26)))


def build_service() -> pathlib.Path:
    cmd = ["flock", "/tmp/inngest-rust-core-01-cargo.lock", "cargo", "+1.94.0", "build",
           "--offline", "-p", "inngest-service", "--bin", "inngest"]
    subprocess.run(cmd, cwd=RUST_DIR, check=True)
    return RUST_DIR / "target/debug/inngest"


def slept_at_least_1s(output: object) -> bool:
    """The call after step.sleep("1s") came >= 1s after the call that returned Sleep."""
    try:
        ok = output["a"] == {"ran": True} and output["b"] == {"ran": True}
        waited = output["wokeAfterMs"]
    except (KeyError, TypeError):
        return False
    print(f"[sleeper] SDK call after the sleep came {waited} ms after the Sleep call")
    return ok and 1000 <= waited < 20000


def napped_in_parallel(output: object) -> bool:
    """The step after Promise.all([run, sleep("2s")]) ran >= ~2s after the first."""
    try:
        waited = output["waitedMs"]
    except (KeyError, TypeError):
        return False
    print(f"[parallel-sleep] step after the batch ran {waited} ms after the parallel step")
    return 1500 <= waited < 20000


def runs_overlapped(outputs: list[object]) -> bool:
    """Both 2s steps were running at the same moment, so the pair took ~1x."""
    try:
        starts = [o["start"] for o in outputs]
        ends = [o["end"] for o in outputs]
    except (KeyError, TypeError):
        return False
    print(f"[concurrent-runs] steps ran {starts[0]}..{ends[0]} and {starts[1]}..{ends[1]};"
          f" together {max(ends) - min(starts)} ms")
    return len(outputs) == 2 and max(starts) < min(ends)


def runs_serialized(outputs: list[object]) -> bool:
    """concurrency: 1: the second step began only after the first one ended."""
    try:
        spans = sorted((o["start"], o["end"]) for o in outputs)
    except (KeyError, TypeError):
        return False
    print(f"[concurrency-limit] steps ran {spans[0]} and {spans[1]}")
    return len(spans) == 2 and spans[1][0] >= spans[0][1]


def starts_throttled(outputs: list[object]) -> bool:
    """throttle 1 per 3s: the two step starts are >= ~3s apart (not dropped)."""
    try:
        gap = abs(outputs[0]["at"] - outputs[1]["at"])
    except (KeyError, TypeError, IndexError):
        return False
    print(f"[throttle] the two runs' steps started {gap} ms apart")
    return gap >= 2500


def steps_overlapped(output: object) -> bool:
    """The three 2s steps of one Promise.all ran at once: ~1x the hold, not 3x."""
    try:
        starts = [s["start"] for s in output["steps"]]
        ends = [s["end"] for s in output["steps"]]
    except (KeyError, TypeError):
        return False
    took = max(ends) - min(starts)
    print(f"[parallel-slow] 3 x 2000 ms steps took {took} ms together")
    return len(starts) == 3 and max(starts) < min(ends) and took < 4000


def caught_child_failure(output: object) -> bool:
    """step.invoke of a child that failed threw the child's own error (Go:
    function.finished `error` is the SDK's StandardError), which the invoking
    function caught. The child throws NonRetriableError("child boom")."""
    try:
        ok = (output["caught"] is True and output["name"] == "NonRetriableError"
              and output["message"] == "child boom")
    except (KeyError, TypeError):
        return False
    print(f"[invoke-catch] caught {output['name']}: {output['message']}")
    return bool(ok)


def valkey_reply(stream):
    marker = stream.read(1)
    line = stream.readline()
    if marker == b"+":
        return line[:-2].decode()
    if marker == b"-":
        raise RuntimeError(f"Valkey error: {line[:-2].decode(errors='replace')}")
    if marker == b":":
        return int(line[:-2])
    if marker == b"$":
        size = int(line[:-2])
        if size < 0:
            return None
        data = stream.read(size)
        stream.read(2)
        return data
    if marker == b"*":
        count = int(line[:-2])
        if count < 0:
            return None
        return [valkey_reply(stream) for _ in range(count)]
    raise RuntimeError(f"unexpected Valkey reply marker: {marker!r}")


def valkey_command(port: int, *args: str):
    encoded = [str(arg).encode() for arg in args]
    request = bytearray(f"*{len(encoded)}\r\n".encode())
    for arg in encoded:
        request.extend(f"${len(arg)}\r\n".encode())
        request.extend(arg)
        request.extend(b"\r\n")
    with socket.create_connection(("127.0.0.1", port), timeout=1) as conn:
        conn.settimeout(1)
        stream = conn.makefile("rb")
        password = VALKEY_PASSWORD.encode()
        auth = b"*2\r\n$4\r\nAUTH\r\n$" + str(len(password)).encode()
        auth += b"\r\n" + password + b"\r\n"
        conn.sendall(auth)
        if valkey_reply(stream) != "OK":
            raise RuntimeError("Valkey auth did not succeed")
        conn.sendall(request)
        return valkey_reply(stream)


def wait_for_pause(
    db: sqlite3.Connection,
    rid: str,
    *,
    direct: bool = False,
    valkey_port: int | None = None,
    direct_prefix: str | None = None,
) -> object:
    if not direct:
        return wait_for(
            lambda: db.execute("SELECT 1 FROM native_pauses WHERE run_id = ?", (rid,)).fetchone(),
            "waitForEvent/waitForSignal pause", 20,
        )
    if valkey_port is None or direct_prefix is None:
        raise ValueError("direct pause check requires a Valkey port and store prefix")

    return wait_for(
        lambda: direct_pause(valkey_port, direct_prefix, rid),
        "Valkey-backed waitForEvent/waitForSignal pause",
        20,
    )


def direct_pause(port: int, prefix: str, rid: str) -> dict | None:
    tag = f"{{{prefix}}}"
    ids = valkey_command(port, "SMEMBERS", f"{tag}:pr:{rid}") or []
    for pause_id in ids:
        raw = valkey_command(port, "GET", f"{tag}:pauses:{pause_id.decode()}")
        if raw:
            return json.loads(raw)
    return None


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--valkey-server", type=pathlib.Path, default=VALKEY_DEFAULT)
    ap.add_argument("--service-bin", type=pathlib.Path)
    ap.add_argument("--with-retry", action="store_true",
                    help="also run retry-then-ok (waits for the 15s+ Go default backoff)")
    ap.add_argument("--direct-worker", action="store_true",
                    help="force direct mode for the dev-server scenario")
    ap.add_argument("--direct-start", action="store_true",
                    help="run the start-server scenario with the isolated native worker")
    ap.add_argument("--keep-logs", action="store_true")
    args = ap.parse_args()

    if not (HERE / "node_modules/inngest").is_dir():
        subprocess.run(["npm", "ci", "--no-fund", "--no-audit"], cwd=HERE, check=True)
    service_bin = args.service_bin or build_service()

    vport, sport, aport = free_port(), free_port(), free_port()
    svc = f"http://127.0.0.1:{sport}"
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="ts-sdk-e2e-"))
    procs: list[subprocess.Popen] = []
    logs = []
    results: dict[str, str] = {}

    def spawn(argv, name, env):
        log = (tmp / f"{name}.log").open("wb")
        logs.append(log)
        p = subprocess.Popen(argv, env=env, stdout=log, stderr=subprocess.STDOUT)
        procs.append(p)
        return p

    ok = False
    try:
        conf = tmp / "valkey.conf"
        conf.write_text(f"port {vport}\nbind 127.0.0.1\nrequirepass {VALKEY_PASSWORD}\n"
                        f'dir {tmp}\nsave ""\nappendonly no\nlogfile ""\n')
        spawn([str(args.valkey_server), str(conf)], "valkey", os.environ.copy())
        wait_for(lambda: socket.create_connection(("127.0.0.1", vport), 0.2), "valkey", 8)

        env = {k: v for k, v in os.environ.items() if not k.startswith(("INGEST_", "INNGEST_"))}
        env.update({
            "INGEST_LISTEN_ADDR": f"127.0.0.1:{sport}",
            "INGEST_SQLITE_PATH": str(tmp / "e2e.sqlite"),
            "INGEST_SIGNING_KEY": SERVICE_SIGNING_KEY,
            "INGEST_EVENT_KEYS": EVENT_KEY,
            "INGEST_VALKEY_HOST": "127.0.0.1",
            "INGEST_VALKEY_PORT": str(vport),
            "INGEST_VALKEY_PASSWORD": VALKEY_PASSWORD,
            "RUST_LOG": "info",
        })
        start_args = [str(service_bin), "start"]
        if args.direct_start:
            start_args.append("--direct-worker")
        service = spawn(start_args, "service", env)
        wait_for(lambda: http("GET", f"{svc}/ready")[0] == 200, "service ready", 15)

        def verify_start_auth(label: str) -> None:
            status, _ = http("GET", f"{svc}/v1/events", key=None)
            if status != 401:
                raise RuntimeError(f"{label}: unauthenticated cloud request returned {status}, want 401")
            status, raw = http("GET", f"{svc}/v1/events", key=SERVICE_SIGNING_KEY)
            if status != 200:
                raise RuntimeError(f"{label}: configured signing key returned {status}: {raw[:200]!r}")
            results[label] = "PASS"

        verify_start_auth("start-auth-before-restart")
        node_env = {k: v for k, v in os.environ.items() if not k.startswith(("INGEST_", "INNGEST_"))}
        node_env.update({
            "PORT": str(aport),
            "INNGEST_DEV": "0",
            "INNGEST_BASE_URL": svc,
            "INNGEST_SIGNING_KEY": SIGNING_KEY,
            "INNGEST_EVENT_KEY": EVENT_KEY,
            "INNGEST_SERVE_ORIGIN": f"http://127.0.0.1:{aport}",
            "INNGEST_LOG_LEVEL": "debug",
        })
        spawn(["node", str(HERE / "app.mjs")], "app", node_env)
        app = f"http://127.0.0.1:{aport}/api/inngest"
        wait_for(lambda: socket.create_connection(("127.0.0.1", aport), 0.2), "node app", 10)

        status, raw = http("PUT", app, key=None)
        print(f"register: PUT {app} -> {status} {raw.decode()[:200]}")
        if status != 200 or not json.loads(raw).get("modified", True) is not None:
            raise RuntimeError("registration through the SDK failed")

        db = sqlite3.connect(f"file:{tmp / 'e2e.sqlite'}?mode=ro", uri=True, timeout=2)
        row = db.execute("SELECT store_id FROM native_direct_store WHERE singleton = 1").fetchone()
        if row is None:
            raise RuntimeError("fresh start did not select direct mode")
        start_is_direct = True
        results["start-worker-mode"] = (
            "PASS direct (explicit)" if args.direct_start
            else "PASS direct (automatic)"
        )
        direct_prefix = f"rust-direct:{row[0]}:state" if start_is_direct else None

        def run_ids() -> dict[str, str]:
            # Cron runs fire on their own schedule; the cases below own the rest.
            return {ulid(r[0]): r[1] for r in db.execute(
                "SELECT run_id, status FROM native_run_status"
                " WHERE run_id NOT IN (SELECT run_id FROM function_runs WHERE cron IS NOT NULL)")}

        def release_waiter(rid: str) -> None:
            """A non-matching event must not resume the run; the matching one does."""
            wait_for_pause(
                db,
                rid,
                direct=start_is_direct,
                valkey_port=vport,
                direct_prefix=direct_prefix,
            )
            for name, data in (("e2e/other", {"id": "w-123"}), ("e2e/continue", {"id": "someone-else"}),
                               ("e2e/continue", {"id": "w-123", "extra": 1})):
                status, raw = http("POST", f"{svc}/e/{EVENT_KEY}", {"name": name, "data": data}, key=None)
                if status != 200:
                    raise RuntimeError(f"continue event POST {status} {raw[:200]!r}")
                if data.get("extra") is None:
                    time.sleep(0.5)
                    state = (
                        direct_pause(vport, direct_prefix, rid)
                        if start_is_direct
                        else db.execute(
                            "SELECT state FROM native_pauses WHERE run_id = ?", (rid,)
                        ).fetchone()
                    )
                    unchanged = bool(state) if start_is_direct else state == ("pending",)
                    if not unchanged:
                        raise RuntimeError(f"non-matching event changed the pause: {state}")

        def release_cel_waiter(rid: str) -> None:
            """The `in` / concatenation expression rejects one event, then matches."""
            wait_for_pause(
                db,
                rid,
                direct=start_is_direct,
                valkey_port=vport,
                direct_prefix=direct_prefix,
            )
            send("e2e/cel-reply", {"kind": "rejected", "id": "cel-1-reply"})
            time.sleep(0.5)
            state = (
                direct_pause(vport, direct_prefix, rid)
                if start_is_direct
                else db.execute(
                    "SELECT state FROM native_pauses WHERE run_id = ?", (rid,)
                ).fetchone()
            )
            unchanged = bool(state) if start_is_direct else state == ("pending",)
            if not unchanged:
                raise RuntimeError(f"non-matching event changed the pause: {state}")
            send("e2e/cel-reply", {"kind": "approved", "id": "cel-1-reply", "tag": "GO", "n": 7})

        def release_frozen_waiter(rid: str) -> None:
            """The stored expression holds the trigger's values, not `event`."""
            pause = wait_for_pause(
                db,
                rid,
                direct=start_is_direct,
                valkey_port=vport,
                direct_prefix=direct_prefix,
            )
            if start_is_direct:
                stored = pause["expression"]
            else:
                (stored,) = db.execute(
                    "SELECT expression FROM native_pauses WHERE run_id = ?", (rid,)
                ).fetchone()
            if stored != 'async.data.id == "f-1" && async.data.nope == null':
                raise RuntimeError(f"stored expression: {stored}")
            send("e2e/frozen-reply", {"id": "f-1"})

        def cancel_pauses(rid: str) -> list[tuple[str]]:
            return db.execute("SELECT state FROM native_pauses WHERE run_id = ?", (rid,)).fetchall()

        def send(name: str, data: dict) -> None:
            status, raw = http("POST", f"{svc}/e/{EVENT_KEY}", {"name": name, "data": data}, key=None)
            if status != 200:
                raise RuntimeError(f"{name} event POST {status} {raw[:200]!r}")

        def cancel_during_sleep(match: bool):
            """The run's cancel pause exists from schedule; once the run sleeps, an
            e2e/cancel for another id leaves it pending, and a matching one (if
            `match`) cancels the run."""
            def follow(rid: str) -> None:
                wait_for(lambda: cancel_pauses(rid) == [("pending",)], "cancel pause", 20)
                time.sleep(2)  # step "a" ran; the run is in step.sleep
                send("e2e/cancel", {"id": "someone-else"})
                time.sleep(0.5)
                if cancel_pauses(rid) != [("pending",)]:
                    raise RuntimeError(f"non-matching cancel changed the pause: {cancel_pauses(rid)}")
                if match:
                    send("e2e/cancel", {"id": "c-1"})
            return follow

        def signal_over_http(rid: str) -> None:
            """Another signal leaves the wait pending; the right one resumes it."""
            wait_for_pause(
                db,
                rid,
                direct=start_is_direct,
                valkey_port=vport,
                direct_prefix=direct_prefix,
            )
            status, raw = http("POST", f"{svc}/v1/signals", {"signal": "sig-other", "data": {}})
            if status != 404:
                raise RuntimeError(f"signal nobody waits for: {status} {raw[:200]!r}")
            status, raw = http("POST", f"{svc}/v1/signals", {"signal": "sig-http", "data": {"hello": "world"}})
            if status != 200 or json.loads(raw)["data"]["run_id"] != rid:
                raise RuntimeError(f"signal POST {status} {raw[:200]!r}")

        def signal_from_sdk(rid: str) -> None:
            """A second function sends the signal with step.sendSignal."""
            wait_for_pause(
                db,
                rid,
                direct=start_is_direct,
                valkey_port=vport,
                direct_prefix=direct_prefix,
            )
            before = set(run_ids())
            send("e2e/signal-send", {"signal": "sig-sdk", "payload": {"via": "sdk"}})
            sender = wait_for(lambda: min(set(run_ids()) - before, default=None), "sender run", 15)

            def done():
                s, body = http("GET", f"{svc}/native/v1/runs/{sender}")
                j = json.loads(body)
                return j if s == 200 and j["status"] in ("completed", "failed") else None
            final = wait_for(done, "sender terminal", 30)
            if final["status"] != "completed" or final.get("output") != {"runId": rid}:
                raise RuntimeError(f"sendSignal run: {final}")

        cases = [
            ("multi-step", {"name": "e2e/multi", "data": {"n": 20}}, "completed",
             {"first": {"doubled": 40}, "second": {"total": 41}, "done": True}),
            ("caught-step-error", {"name": "e2e/caught", "data": {}}, "completed",
             {"caught": True, "message": "boom"}),
            ("sleeper", {"name": "e2e/sleep", "data": {}}, "completed", slept_at_least_1s),
            ("waiter", {"name": "e2e/wait", "data": {"id": "w-123"}}, "completed",
             {"a": {"ran": True}, "got": {"name": "e2e/continue", "data": {"id": "w-123", "extra": 1}}},
             release_waiter),
            ("waiter-timeout", {"name": "e2e/wait-timeout", "data": {"id": "t-1"}}, "completed",
             {"timedOut": True}),
            ("frozen-waiter", {"name": "e2e/frozen", "data": {"id": "f-1"}}, "completed",
             {"got": {"id": "f-1"}}, release_frozen_waiter),
            ("long-sleep", {"name": "e2e/long-sleep", "data": {}}, "failed", None),
            ("invalid-wait", {"name": "e2e/invalid-wait", "data": {"id": "i-1"}}, "failed", None),
            ("cel-waiter", {"name": "e2e/cel", "data": {"id": "cel-1", "tags": ["cel"]}}, "completed",
             {"got": {"kind": "approved", "id": "cel-1-reply", "tag": "GO", "n": 7}},
             release_cel_waiter),
            ("signal", {"name": "e2e/signal-wait", "data": {"signal": "sig-http"}}, "completed",
             {"a": {"ran": True}, "got": {"signal": "sig-http", "data": {"hello": "world"}}},
             signal_over_http),
            ("signal-sdk", {"name": "e2e/signal-wait", "data": {"signal": "sig-sdk"}}, "completed",
             {"a": {"ran": True}, "got": {"signal": "sig-sdk", "data": {"via": "sdk"}}},
             signal_from_sdk),
            ("signal-timeout", {"name": "e2e/signal-wait-timeout", "data": {"signal": "sig-never"}},
             "completed", {"timedOut": True}),
            ("parallel", {"name": "e2e/parallel", "data": {}}, "completed",
             {"sum": 6, "d": 7, "e": 8,
              "runs": {name: 1 for name in ("pa", "pb", "pc", "sum", "pd", "pe")}}),
            ("parallel-sleep", {"name": "e2e/parallel-sleep", "data": {}}, "completed",
             napped_in_parallel),
            ("parallel-error", {"name": "e2e/parallel-error", "data": {}}, "completed",
             {"caught": True, "message": "boom"}),
            ("parallel-slow", {"name": "e2e/parallel-slow", "data": {}}, "completed",
             steps_overlapped),
            ("invoke", {"name": "e2e/invoke", "data": {"n": 21}}, "completed",
             {"res": {"doubled": 42, "invoked": "inngest/function.invoked"}}),
            ("invoke-only", {"name": "e2e/invoke-only", "data": {}}, "completed",
             {"n": 5, "maxAttempts": 16}),
            ("wildcard-slash", {"name": "e2e/wildcard/a/b", "data": {}}, "completed",
             {"name": "e2e/wildcard/a/b"}),
            ("wildcard-dot", {"name": "e2e.wild.dotted", "data": {"ok": True}}, "completed",
             {"name": "e2e.wild.dotted"}),
            ("invoke-catch", {"name": "e2e/invoke-catch", "data": {}}, "completed",
             caught_child_failure),
            ("invoke-timeout", {"name": "e2e/invoke-timeout", "data": {}}, "completed",
             {"timedOut": True, "name": "InngestInvokeTimeoutError",
              "message": "Timed out waiting for invoked function to complete"}),
            ("cancel-on", {"name": "e2e/cancellable", "data": {"id": "c-1", "sleep": "20s"}},
             "cancelled", None, cancel_during_sleep(True)),
            ("cancel-on-non-matching", {"name": "e2e/cancellable", "data": {"id": "c-2", "sleep": "3s"}},
             "completed", {"a": {"ran": True}, "late": True}, cancel_during_sleep(False)),
            ("finish-timeout", {"name": "e2e/finish-timeout", "data": {}}, "cancelled", None),
            # A call over 20 s keeps its lease; a redirected SDK URL still runs.
            ("slow-step", {"name": "e2e/slow-step", "data": {}}, "completed", {"slept": True}),
            ("redirect", {"name": "e2e/moved", "data": {}}, "completed",
             lambda out: isinstance(out, dict) and out.get("redirected", 0) >= 1),
            # Over 4 MiB of step state: the SDK fetches it from /v0/runs.
            ("big-state", {"name": "e2e/big-state", "data": {"tag": "kept"}}, "completed",
             {"total": 68 * 63 * 1024, "tag": "kept", "usedApi": True}),
        ]
        if args.with_retry:
            cases.append(("retry-then-ok", {"name": "e2e/retry", "data": {}}, "completed",
                      {"out": {"attempt": 1}}))

        for name, event, want, expect, *follow in cases:
            before = set(run_ids())
            status, raw = http("POST", f"{svc}/e/{EVENT_KEY}", event, key=None)
            if status != 200:
                results[name] = f"FAIL event POST {status} {raw[:200]!r}"
                continue
            try:
                # The earliest new run: a step.invoke case also creates the
                # invoked run, later.
                rid = wait_for(lambda: min(set(run_ids()) - before, default=None), "run creation", 15)
                for step in follow:
                    step(rid)
                timeout = 90 if name == "retry-then-ok" else 60 if name == "slow-step" else 300 if name == "big-state" else 30

                def terminal():
                    s, body = http("GET", f"{svc}/native/v1/runs/{rid}")
                    j = json.loads(body)
                    return j if s == 200 and j["status"] in ("completed", "failed", "cancelled") else None

                final = wait_for(terminal, f"{name} terminal", timeout)
                got = final["status"]
                output = final.get("output")
                matches = expect(output) if callable(expect) else output == expect
                if name.startswith("cancel-on"):
                    # The run's cancel pause goes when it ends, either way.
                    pauses = cancel_pauses(rid)
                    print(f"[{name}] pauses after the run ended: {pauses}")
                    matches = matches and pauses == []
                good = got == want and matches
                print(f"[{name}] output: {json.dumps(output)}")
                expected = expect.__name__ if callable(expect) else json.dumps(expect)
                results[name] = ("PASS" if good else f"FAIL (want {want} {expected})") + f" run={rid} status={got}"
            except Exception as e:  # noqa: BLE001
                results[name] = f"FAIL {e}"

        # Event API (Go ReceiveEvent): the SDK's send([..]) gets one ID per event
        # in order, each event runs, and sessions reach the function. In a batch
        # with a rejected event the others are still handled.
        def outputs_of(ids: list[str]) -> list[object]:
            def finished(event_id: str):
                s, body = http("GET", f"{svc}/v1/events/{event_id}/runs")
                data = json.loads(body).get("data") if s == 200 else None
                return data[0] if data and data[0]["status"] == "Completed" else None
            return [wait_for(lambda: finished(i), f"run of event {i}", 30)["output"] for i in ids]

        try:
            before = set(run_ids())
            send("e2e/fan-out", {})
            rid = wait_for(lambda: min(set(run_ids()) - before, default=None), "run creation", 15)

            def sent():
                s, body = http("GET", f"{svc}/native/v1/runs/{rid}")
                j = json.loads(body)
                return j if s == 200 and j["status"] in ("completed", "failed") else None
            ids = wait_for(sent, "fan-out terminal", 30)["output"]
            got = outputs_of(ids)
            want = [{"i": 0, "sessions": None}, {"i": 1, "sessions": {"conversation": "c-1"}},
                    {"i": 2, "sessions": None}]
            results["send-many"] = "PASS" if got == want else f"FAIL {ids} {got}"
        except Exception as e:  # noqa: BLE001
            results["send-many"] = f"FAIL {e}"
        try:
            status, raw = http("POST", f"{svc}/e/{EVENT_KEY}", [
                {"name": "e2e/fan-in", "data": {"i": 3}},
                {"name": "inngest/function.finished", "data": {}},
                {"name": "e2e/fan-in", "data": {"i": 4}},
            ], key=None)
            reply = json.loads(raw)
            ids = reply["ids"]
            good = (status == 400 and reply["status"] == 400 and len(ids) == 3 and ids[1] == ""
                    and reply["error"] == "event name is reserved for internal use: inngest/function.finished"
                    and [o["i"] for o in outputs_of([ids[0], ids[2]])] == [3, 4])
            results["send-partial"] = "PASS" if good else f"FAIL {status} {reply}"
        except Exception as e:  # noqa: BLE001
            results["send-partial"] = f"FAIL {e}"

        # An event the run engine cannot take is refused at once, also when a
        # debounce or batch would only have scheduled it later.
        try:
            refused = []
            for name in ("e2e/fan-in", "e2e/debounce", "e2e/batch"):
                status, raw = http("POST", f"{svc}/e/{EVENT_KEY}",
                                   {"name": name, "data": {"user": "big", "v": "a" * (70 * 1024)}}, key=None)
                refused.append((status, json.loads(raw)["ids"]))
            good = refused == [(501, [""])] * 3
            results["send-too-large"] = "PASS" if good else f"FAIL {refused}"
        except Exception as e:  # noqa: BLE001
            results["send-too-large"] = f"FAIL {e}"

        def two_runs(name: str, event: str, ok) -> None:
            """Two events at once; both runs complete and `ok(outputs)` holds."""
            try:
                before = set(run_ids())
                for i in range(2):
                    status, raw = http("POST", f"{svc}/e/{EVENT_KEY}", {"name": event, "data": {"i": i}},
                                       key=None)
                    if status != 200:
                        raise RuntimeError(f"event POST {status} {raw[:200]!r}")
                rids = wait_for(lambda: (set(run_ids()) - before) if len(set(run_ids()) - before) == 2 else None,
                                "two run creations", 15)
                finals = []
                for rid in sorted(rids):
                    def done(rid=rid):
                        s, body = http("GET", f"{svc}/native/v1/runs/{rid}")
                        j = json.loads(body)
                        return j if s == 200 and j["status"] in ("completed", "failed") else None
                    finals.append(wait_for(done, f"{name} terminal", 30))
                good = all(f["status"] == "completed" for f in finals) and ok([f.get("output") for f in finals])
                results[name] = ("PASS" if good else "FAIL") + f" runs={sorted(rids)}"
            except Exception as e:  # noqa: BLE001
                results[name] = f"FAIL {e}"

        # Two runs at once: their SDK calls must overlap, not run back to back.
        two_runs("concurrent-runs", "e2e/slow", runs_overlapped)
        # Function concurrency 1: the same two events must run back to back.
        two_runs("concurrency-limit", "e2e/limited", runs_serialized)

        # One event runs the function on its name and the one whose wildcard
        # trigger matches it.
        try:
            before = set(run_ids())
            send("e2e/wildcard/neighbour", {})
            rids = wait_for(lambda: (set(run_ids()) - before) if len(set(run_ids()) - before) == 2 else None,
                            "two run creations", 15)
            finals = []
            for rid in sorted(rids):
                def done(rid=rid):
                    s, body = http("GET", f"{svc}/native/v1/runs/{rid}")
                    j = json.loads(body)
                    return j if s == 200 and j["status"] in ("completed", "failed") else None
                finals.append(wait_for(done, "wildcard neighbour terminal", 30))
            good = [f.get("output") for f in finals] == [{"name": "e2e/wildcard/neighbour"}] * 2
            results["wildcard-neighbour"] = ("PASS" if good else f"FAIL {finals}") + f" runs={sorted(rids)}"
        except Exception as e:  # noqa: BLE001
            results["wildcard-neighbour"] = f"FAIL {e}"

        # Rate limit 1/h per user: three events for u1 and one for u2 start
        # two runs; the dropped events are accepted but start nothing.
        def dropped_duplicates(name, event_name):
            # Events with a repeated key value are dropped: u1,u1,u1,u2 -> two runs.
            try:
                before = set(run_ids())
                for user in ("u1", "u1", "u1", "u2"):
                    send(event_name, {"user": user})
                time.sleep(3)
                started = set(run_ids()) - before
                finals = []
                for rid in sorted(started):
                    def done(rid=rid):
                        s, body = http("GET", f"{svc}/native/v1/runs/{rid}")
                        j = json.loads(body)
                        return j if s == 200 and j["status"] in ("completed", "failed") else None
                    finals.append(wait_for(done, f"{name} terminal", 30))
                users = sorted(f["output"]["user"] for f in finals)
                print(f"[{name}] runs started for users {users}")
                good = users == ["u1", "u2"] and all(f["status"] == "completed" for f in finals)
                results[name] = ("PASS" if good else f"FAIL users={users}") + f" runs={sorted(started)}"
            except Exception as e:  # noqa: BLE001
                results[name] = f"FAIL {e}"

        dropped_duplicates("rate-limit", "e2e/rate-limited")
        dropped_duplicates("idempotency", "e2e/idempotent")
        # Singleton (skip) keyed by user: u1,u1,u1,u2 -> one run per user.
        dropped_duplicates("singleton", "e2e/singleton")
        # Event batching (maxSize 3, timeout 2s): three events fill a batch and
        # start one run with all of them; two more start a run when the timeout
        # passes.
        try:
            before = set(run_ids())
            for n in (1, 2, 3):
                send("e2e/batch", {"n": n})
            def batch_done(known):
                new = set(run_ids()) - before - known
                if not new:
                    return None
                rid = sorted(new)[0]
                s, body = http("GET", f"{svc}/native/v1/runs/{rid}")
                j = json.loads(body)
                return (rid, j) if s == 200 and j["status"] in ("completed", "failed") else None
            first_id, full = wait_for(lambda: batch_done(set()), "full batch run", 30)
            for n in (4, 5):
                send("e2e/batch", {"n": n})
            second_id, partial = wait_for(lambda: batch_done({first_id}), "timed out batch run", 30)
            print(f"[batch] outputs {full['output']} {partial['output']}")
            good = (
                full["status"] == "completed" and partial["status"] == "completed"
                and full["output"] == {"first": 1, "count": 3, "ns": [1, 2, 3]}
                and partial["output"] == {"first": 4, "count": 2, "ns": [4, 5]}
            )
            results["batch"] = ("PASS" if good else f"FAIL {full['output']} {partial['output']}") + f" runs={[first_id, second_id]}"
        except Exception as e:  # noqa: BLE001
            results["batch"] = f"FAIL {e}"
        # Debounce 1s keyed by user: u1 x3 then u2 -> one run per user, each
        # with the last event of its key.
        try:
            before = set(run_ids())
            for user, n in (("u1", 1), ("u1", 2), ("u1", 3), ("u2", 1)):
                send("e2e/debounce", {"user": user, "n": n})
                time.sleep(0.1)
            started = wait_for(lambda: (set(run_ids()) - before) if len(set(run_ids()) - before) >= 2 else None,
                               "two debounced runs", 30)
            time.sleep(3)
            started = set(run_ids()) - before
            finals = []
            for rid in sorted(started):
                def done(rid=rid):
                    s, body = http("GET", f"{svc}/native/v1/runs/{rid}")
                    j = json.loads(body)
                    return j if s == 200 and j["status"] in ("completed", "failed") else None
                finals.append(wait_for(done, "debounce terminal", 30))
            outputs = sorted((f["output"]["user"], f["output"]["n"]) for f in finals)
            print(f"[debounce] runs {outputs}")
            good = outputs == [("u1", 3), ("u2", 1)] and all(f["status"] == "completed" for f in finals)
            results["debounce"] = ("PASS" if good else f"FAIL outputs={outputs}") + f" runs={sorted(started)}"
        except Exception as e:  # noqa: BLE001
            results["debounce"] = f"FAIL {e}"
        # Priority 600s for event.data.hi: with concurrency 1, "first" takes the
        # slot, then the later "high" event runs before the earlier "low" one.
        try:
            before = set(run_ids())
            for name, hi in (("first", False), ("low", False), ("high", True)):
                send("e2e/prioritized", {"name": name, "hi": hi})
                time.sleep(0.3 if name == "first" else 0.05)
            started = {}
            for rid in wait_for(lambda: (set(run_ids()) - before) if len(set(run_ids()) - before) == 3 else None,
                                "three run creations", 15):
                def done(rid=rid):
                    s, body = http("GET", f"{svc}/native/v1/runs/{rid}")
                    j = json.loads(body)
                    return j if s == 200 and j["status"] in ("completed", "failed") else None
                final = wait_for(done, "priority terminal", 60)
                started[final["output"]["name"]] = final["output"]["at"]
            order = sorted(started, key=started.get)
            print(f"[priority] execution order {order}")
            results["priority"] = ("PASS" if order == ["first", "high", "low"] else f"FAIL order={order}")
        except Exception as e:  # noqa: BLE001
            results["priority"] = f"FAIL {e}"
        # Throttle 1 per 3s: both events start a run, 3s apart.
        two_runs("throttle", "e2e/throttled", starts_throttled)

        # onFailure: the failing function ends Failed and, once, its registered
        # failure handler runs with the function.failed event.
        try:
            before = set(run_ids())
            send("e2e/failing", {"id": "f-1"})
            failed_rid = wait_for(lambda: min(set(run_ids()) - before, default=None), "failing run", 15)

            def failed_done():
                s, body = http("GET", f"{svc}/native/v1/runs/{failed_rid}")
                j = json.loads(body)
                return j if s == 200 and j["status"] in ("completed", "failed") else None
            failed = wait_for(failed_done, "failing run terminal", 30)
            handler_rids = wait_for(
                lambda: sorted(set(run_ids()) - before - {failed_rid}) or None, "the onFailure run", 15)

            def handler_done():
                s, body = http("GET", f"{svc}/native/v1/runs/{handler_rids[0]}")
                j = json.loads(body)
                return j if s == 200 and j["status"] in ("completed", "failed") else None
            handled = wait_for(handler_done, "onFailure run terminal", 30)
            time.sleep(1)
            extra = len(set(run_ids()) - before - {failed_rid})
            out = handled.get("output")
            print(f"[on-failure] run {failed_rid} {failed['status']}; handler {handled['status']} {json.dumps(out)}; handler runs {extra}")
            good = (failed["status"] == "failed" and handled["status"] == "completed" and extra == 1
                    and out == {"handled": True, "failedFunction": "ts-sdk-e2e-failing", "failedRun": failed_rid,
                                "originalEvent": "e2e/failing", "errorMessage": "handler boom"})
            results["on-failure"] = ("PASS" if good else f"FAIL {out}") + f" run={failed_rid}"
        except Exception as e:  # noqa: BLE001
            results["on-failure"] = f"FAIL {e}"

        # Cron trigger "* * * * *": registration starts the schedule and the
        # service fires the next minute's tick (inngest/scheduled.timer) exactly once.
        try:
            def cron_run():
                rows = db.execute(
                    "SELECT run_id FROM function_runs WHERE cron = 'TZ=UTC * * * * *' ORDER BY run_id").fetchall()
                return [ulid(r[0]) for r in rows] or None
            rids = wait_for(cron_run, "a cron tick", 100)
            rid = rids[0]

            def cron_done():
                s, body = http("GET", f"{svc}/native/v1/runs/{rid}")
                j = json.loads(body)
                return j if s == 200 and j["status"] in ("completed", "failed") else None
            final = wait_for(cron_done, "cron run terminal", 30)
            out = final.get("output") or {}
            events = db.execute(
                "SELECT event_id FROM events WHERE event_name = 'inngest/scheduled.timer' ORDER BY event_ts").fetchall()
            print(f"[cron] run {rid} output {json.dumps(out)}; timer events {events}")
            # One event per tick: every stored event ID (the tick time) is distinct.
            good = (final["status"] == "completed"
                    and out.get("name") == "inngest/scheduled.timer"
                    and out.get("cron") == "TZ=UTC * * * * *"
                    and out.get("scheduledAt") == events[0][0]
                    and len({e[0] for e in events}) == len(events))
            results["cron"] = ("PASS" if good else f"FAIL {out}") + f" run={rid}"
        except Exception as e:  # noqa: BLE001
            results["cron"] = f"FAIL {e}"

        # REST read API (Go pkg/api/apiv1): the multi-step run created above,
        # read back through the events, runs, jobs and functions endpoints.
        try:
            def get_json(path: str):
                s, body = http("GET", f"{svc}{path}")
                if s != 200:
                    raise RuntimeError(f"GET {path} -> {s} {body[:200]!r}")
                return json.loads(body)
            events = get_json("/v1/events?name=e2e/multi")["data"]
            runs = get_json(f"/v1/events/{events[0]['internal_id']}/runs")["data"]
            run = get_json(f"/v1/runs/{runs[0]['run_id']}")["data"]
            jobs = get_json(f"/v1/runs/{run['run_id']}/jobs")["data"]
            functions = get_json("/v1/functions")
            print(f"[rest-api] event {events[0]['internal_id']} run {run['run_id']} "
                  f"{run['status']} jobs={jobs} functions={len(functions)}")
            good = (len(events) == 1 and events[0]["name"] == "e2e/multi"
                    and events[0]["data"] == {"n": 20}
                    and run == runs[0] and run["status"] == "Completed"
                    and run["output"] == {"first": {"doubled": 40}, "second": {"total": 41}, "done": True}
                    and jobs == []
                    and any(f["name"] for f in functions) and len(functions) > 10)
            results["rest-api"] = "PASS" if good else f"FAIL {run}"
        except Exception as e:  # noqa: BLE001
            results["rest-api"] = f"FAIL {e}"
        # The server shell (Go pkg/api): /health and the server kind header.
        with urllib.request.urlopen(f"{svc}/health", timeout=5) as r:
            shell = (r.headers["X-Inngest-Server-Kind"], r.read())
        results["health"] = "PASS" if shell == ("cloud", b'{"status":200,"message":"OK"}\n') else f"FAIL {shell}"
        # App sync (Go devapi.register, RemoveApp): an unchanged app is not
        # rewritten, the SDK's expected server kind is checked, and a removed
        # app is synced again from scratch.
        try:
            def modified():
                status, raw = http("PUT", app, key=None)
                if status != 200:
                    raise RuntimeError(f"sync {status} {raw[:200]!r}")
                return json.loads(raw).get("modified")

            unchanged = modified()
            # Another spelling of the synced localhost URL, as Go accepts.
            remove = f"{svc}/fn/remove?url=http://127.0.0.1:{aport}/api/inngest"
            removed = http("DELETE", remove)[0]
            gone = http("DELETE", remove)[0]
            restored = modified()
            got = (unchanged, removed, gone, restored)
            results["app-sync"] = "PASS" if got == (False, 200, 404, True) else f"FAIL {got}"
        except Exception as e:  # noqa: BLE001
            results["app-sync"] = f"FAIL {e}"
        # A dev server needs no keys: the SDK registers and runs unsigned, and
        # any event key is taken. It is given the app's URL (Go `-u`), so the
        # app registers without anyone sending the PUT by hand, although it
        # starts after the server. No discovery: that would scan this machine.
        try:
            dsport, daport = free_port(), free_port()
            dev = f"http://127.0.0.1:{dsport}"
            dev_env = {k: v for k, v in env.items()
                       if k not in ("INGEST_SIGNING_KEY", "INGEST_EVENT_KEYS") and not k.startswith("INGEST_VALKEY_")}
            dev_env.update({
                "INGEST_SERVER_KIND": "dev",
                "INGEST_SDK_URLS": f"127.0.0.1:{daport}/api/inngest",
                "INGEST_NO_DISCOVERY": "true",
                "INGEST_POLL_INTERVAL": "1",
                "INGEST_LISTEN_ADDR": f"127.0.0.1:{dsport}",
                "INGEST_SQLITE_PATH": str(tmp / "dev.sqlite"),
                # Its own database: the two servers must not share a queue.
                "INGEST_REDIS_URI": f"redis://:{VALKEY_PASSWORD}@127.0.0.1:{vport}/1",
            })
            dev_args = [str(service_bin), "dev"]
            if args.direct_worker:
                dev_args.append("--direct-worker")
            dev_service = spawn(dev_args, "dev-service", dev_env)
            wait_for(lambda: http("GET", f"{dev}/ready")[0] == 200, "dev service ready", 15)
            dev_node_env = {k: v for k, v in node_env.items() if not k.startswith("INNGEST_")}
            dev_node_env.update({
                "PORT": str(daport),
                "INNGEST_DEV": dev,
                "INNGEST_SERVE_ORIGIN": f"http://127.0.0.1:{daport}",
            })
            spawn(["node", str(HERE / "app.mjs")], "dev-app", dev_node_env)
            wait_for(lambda: socket.create_connection(("127.0.0.1", daport), 0.2), "dev node app", 10)
            dev_db = sqlite3.connect(f"file:{tmp / 'dev.sqlite'}?mode=ro", uri=True, timeout=2)
            dev_marker = dev_db.execute(
                "SELECT store_id FROM native_direct_store WHERE singleton = 1").fetchone()
            if dev_marker is None:
                raise RuntimeError("fresh dev without mode flags did not select direct mode")
            dev_is_direct = True
            results["dev-worker-mode"] = (
                "PASS direct (explicit)" if args.direct_worker
                else "PASS direct (automatic)"
            )

            def dev_synced():
                # The URL-only placeholder row is replaced by the named app.
                apps = dev_db.execute(
                    "SELECT name, url, error FROM apps WHERE archived_at IS NULL").fetchall()
                url = f"http://localhost:{daport}/api/inngest"
                return apps == [("ts-sdk-e2e", url, None)]

            wait_for(dev_synced, "the app to sync without a manual PUT", 30)
            results["dev-poll-sync"] = "PASS"
            status, raw = http("POST", f"{dev}/e/any-key", {"name": "e2e/multi", "data": {"n": 20}}, key=None)
            if status != 200:
                raise RuntimeError(f"dev event POST {status} {raw[:200]!r}")

            def dev_done():
                # The app's cron function may run too; find the multi-step run.
                for (blob,) in dev_db.execute("SELECT run_id FROM native_run_status"):
                    s, body = http("GET", f"{dev}/native/v1/runs/{ulid(blob)}", key=None)
                    j = json.loads(body)
                    if s == 200 and j["status"] == "completed" and "second" in (j.get("output") or {}):
                        return j
                return None

            out = wait_for(dev_done, "dev run", 30)["output"]
            good = out == {"first": {"doubled": 40}, "second": {"total": 41}, "done": True}
            results["dev-keyless"] = "PASS" if good else f"FAIL {out}"

            if dev_is_direct:
                # Direct ownership persists after the process stops. A legacy
                # restart must refuse this DB rather than silently opening the
                # legacy queue; the matching direct restart must reuse its
                # saved native keyspace and continue serving SDK runs.
                stop(dev_service)
                legacy_probe = spawn(
                    [str(service_bin), "dev", "--legacy-worker"],
                    "dev-legacy-probe", dev_env)
                deadline = time.monotonic() + 10
                while legacy_probe.poll() is None and time.monotonic() < deadline:
                    time.sleep(0.05)
                if legacy_probe.poll() is None:
                    stop(legacy_probe)
                legacy_log = (tmp / "dev-legacy-probe.log").read_text(errors="replace")
                refused = (legacy_probe.returncode is not None and legacy_probe.returncode != 0
                           and "this SQLite store is direct-owned" in legacy_log)
                results["dev-legacy-downgrade"] = (
                    "PASS" if refused else
                    f"FAIL exit={legacy_probe.returncode} log={legacy_log[-500:]}"
                )

                dev_service = spawn([str(service_bin), "dev"], "dev-service-restart", dev_env)
                wait_for(lambda: http("GET", f"{dev}/ready")[0] == 200,
                         "direct service restart ready", 15)
                wait_for(dev_synced, "the app to resync after direct restart", 30)

                before = {ulid(row[0]) for row in dev_db.execute(
                    "SELECT run_id FROM native_run_status WHERE run_id NOT IN "
                    "(SELECT run_id FROM function_runs WHERE cron IS NOT NULL)")}
                status, raw = http("POST", f"{dev}/e/any-key",
                                   {"name": "e2e/multi", "data": {"n": 21}}, key=None)
                if status != 200:
                    raise RuntimeError(f"restart event POST {status} {raw[:200]!r}")

                def restarted_run():
                    for (blob,) in dev_db.execute(
                        "SELECT run_id FROM native_run_status WHERE run_id NOT IN "
                        "(SELECT run_id FROM function_runs WHERE cron IS NOT NULL)"):
                        rid = ulid(blob)
                        if rid in before:
                            continue
                        s, body = http("GET", f"{dev}/native/v1/runs/{rid}", key=None)
                        if s == 200:
                            run = json.loads(body)
                            if run["status"] == "completed" and "second" in (run.get("output") or {}):
                                return run
                    return None

                restarted = wait_for(restarted_run, "direct run after restart", 30)
                restarted_output = restarted["output"]
                expected_restart = {
                    "first": {"doubled": 42}, "second": {"total": 43}, "done": True,
                }
                results["dev-direct-restart"] = (
                    "PASS" if restarted_output == expected_restart
                    else f"FAIL {restarted_output}"
                )

            if args.with_retry:
                before = {ulid(row[0]) for row in dev_db.execute(
                    "SELECT run_id FROM native_run_status WHERE run_id NOT IN "
                    "(SELECT run_id FROM function_runs WHERE cron IS NOT NULL)")}
                status, raw = http("POST", f"{dev}/e/any-key",
                                   {"name": "e2e/retry", "data": {}}, key=None)
                if status != 200:
                    raise RuntimeError(f"dev retry event POST {status} {raw[:200]!r}")

                def dev_retry_done():
                    for (blob,) in dev_db.execute(
                        "SELECT run_id FROM native_run_status WHERE run_id NOT IN "
                        "(SELECT run_id FROM function_runs WHERE cron IS NOT NULL)"):
                        rid = ulid(blob)
                        if rid in before:
                            continue
                        s, body = http("GET", f"{dev}/native/v1/runs/{rid}", key=None)
                        if s == 200:
                            run = json.loads(body)
                            if run["status"] in ("completed", "failed"):
                                return run
                    return None

                retry_run = wait_for(dev_retry_done, "dev retry run", 90)
                retry_output = retry_run.get("output") or {}
                results["dev-retry"] = (
                    "PASS" if retry_run["status"] == "completed"
                    and retry_output == {"out": {"attempt": 1}}
                    else f"FAIL status={retry_run['status']} output={retry_output}"
                )
        except Exception as e:  # noqa: BLE001
            results["dev-keyless"] = f"FAIL {e}"

        # Both explicit direct startup and empty-store automatic startup
        # persist the same durable marker. Verify the signed cloud route and
        # downgrade refusal across either restart path.
        if row is not None:
            stop(service)
            legacy_probe = spawn(
                [str(service_bin), "start", "--legacy-worker"],
                "start-legacy-probe",
                env,
            )
            deadline = time.monotonic() + 10
            while legacy_probe.poll() is None and time.monotonic() < deadline:
                time.sleep(0.05)
            if legacy_probe.poll() is None:
                stop(legacy_probe)
            legacy_log = (tmp / "start-legacy-probe.log").read_text(errors="replace")
            refused = (legacy_probe.returncode is not None and legacy_probe.returncode != 0
                       and "this SQLite store is direct-owned" in legacy_log)
            results["start-legacy-downgrade"] = (
                "PASS" if refused else
                f"FAIL exit={legacy_probe.returncode} log={legacy_log[-500:]}"
            )

            service = spawn([str(service_bin), "start"], "start-service-restart", env)
            wait_for(lambda: http("GET", f"{svc}/ready")[0] == 200,
                     "direct start restart ready", 15)
            restarted_marker = db.execute(
                "SELECT store_id FROM native_direct_store WHERE singleton = 1").fetchone()
            if restarted_marker != row:
                raise RuntimeError("start restart changed the durable direct store identity")
            verify_start_auth("start-auth-after-restart")
            results["start-direct-restart"] = (
                "PASS marker-driven automatic restart"
            )

        db.close()
        print()
        for name, line in results.items():
            print(f"{name}: {line}")
        ok = bool(results) and all(v.startswith("PASS") for v in results.values())
        print("\nRESULT:", "PASS" if ok else "FAIL")
    finally:
        for p in reversed(procs):
            stop(p)
        for log in logs:
            log.close()
        if not ok:
            for f in sorted(tmp.glob("*.log")):
                if f.name != "valkey.log":
                    print(f"--- {f.name} (tail)")
                    print("\n".join(f.read_text(errors="replace").splitlines()[-40:]))
        if args.keep_logs:
            print("logs kept in", tmp)
        else:
            shutil.rmtree(tmp, ignore_errors=True)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
