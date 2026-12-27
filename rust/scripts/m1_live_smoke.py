#!/usr/bin/env python3
"""Exercise the M1 Rust service against an isolated authenticated Valkey."""

from __future__ import annotations

import argparse
import json
import os
import pathlib
import shutil
import socket
import sqlite3
import subprocess
import tempfile
import time
import urllib.error
import urllib.request


SIGNING_KEY = "0123456789abcdef0123456789abcdef"
EVENT_KEY = "m1-live-smoke-event-key"
VALKEY_PASSWORD = "m1-live-smoke-valkey-password"
EXPECTED_STEP_URI = "http://localhost:3000/api/inngest"
EXPECTED_FUNCTION_ID = "1717c08e-8f84-5587-b94b-8d26bda4bf3c"


def free_loopback_port() -> int:
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        return listener.getsockname()[1]


def stop_process(process: subprocess.Popen[bytes] | None, timeout: float = 8.0) -> int | None:
    if process is None:
        return None
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=3.0)
    return process.returncode


def request(base_url: str, method: str, path: str, body: object | None = None) -> tuple[int, bytes]:
    payload = None if body is None else json.dumps(body).encode()
    headers = {"Authorization": f"Bearer {SIGNING_KEY}"}
    if payload is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(
        f"{base_url}{path}", data=payload, headers=headers, method=method
    )
    try:
        with urllib.request.urlopen(req, timeout=3.0) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as error:
        return error.code, error.read()


def wait_ready(process: subprocess.Popen[bytes], base_url: str) -> dict[str, object]:
    deadline = time.monotonic() + 10.0
    last_error: object = "no response"
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"service exited before readiness with status {process.returncode}")
        try:
            status, raw = request(base_url, "GET", "/ready")
            response = json.loads(raw)
            if status == 200 and response == {"status": "ready", "sqlite": True, "valkey": True}:
                return response
            last_error = {"status": status, "body": response}
        except (OSError, urllib.error.URLError, json.JSONDecodeError) as error:
            last_error = str(error)
        time.sleep(0.05)
    raise RuntimeError(f"service failed to become ready: {last_error}")


def registration_request() -> dict[str, object]:
    return {
        "v": "1",
        "url": "http://127.0.0.1:3000/api/inngest",
        "deployType": "ping",
        "sdk": "js:v3.0.0",
        "framework": "smoke",
        "appName": "m1-live-smoke",
        "appVersion": "build-1",
        "functions": [
            {
                "name": "Hello World",
                "retries": 3,
                "triggers": [{"event": "test/event"}],
                "steps": {
                    "step-one": {
                        "id": "step-one",
                        "name": "step one",
                        "runtime": {
                            "url": "http://127.0.0.1:3000/api/inngest?probe=1"
                        },
                    }
                },
                "idempotency": "event.data.id",
            }
        ],
        "headers": {},
        "idempotencyKey": "",
        "capabilities": {},
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--valkey-server", required=True, type=pathlib.Path)
    parser.add_argument("--service-bin", required=True, type=pathlib.Path)
    parser.add_argument("--descriptor-output", type=pathlib.Path)
    args = parser.parse_args()
    if not args.valkey_server.is_file() or not args.service_bin.is_file():
        raise SystemExit("both --valkey-server and --service-bin must name executable files")

    valkey_port = free_loopback_port()
    service_port = free_loopback_port()
    while service_port == valkey_port:
        service_port = free_loopback_port()
    base_url = f"http://127.0.0.1:{service_port}"
    temp_dir = pathlib.Path(tempfile.mkdtemp(prefix="inngest-m1-smoke-"))
    valkey_log_path = temp_dir / "valkey.log"
    valkey_config = temp_dir / "valkey.conf"
    valkey_config.write_text(
        "\n".join(
            [
                f"port {valkey_port}",
                "bind 127.0.0.1",
                "protected-mode yes",
                f"requirepass {VALKEY_PASSWORD}",
                "daemonize no",
                "supervised no",
                f"dir {temp_dir}",
                "dbfilename dump.rdb",
                'save ""',
                "appendonly no",
                'logfile ""',
                "",
            ]
        )
    )
    valkey_config.chmod(0o600)

    service_logs: list[object] = []
    valkey_log = valkey_log_path.open("wb")
    valkey: subprocess.Popen[bytes] | None = None
    service: subprocess.Popen[bytes] | None = None
    service_exit_codes: list[int] = []

    def start_service() -> subprocess.Popen[bytes]:
        log = (temp_dir / f"service-{len(service_logs)}.log").open("wb")
        service_logs.append(log)
        env = {
            key: value for key, value in os.environ.items()
            if not key.startswith(("INGEST_", "INNGEST_"))
        }
        env.update(
            {
                "INGEST_LISTEN_ADDR": f"127.0.0.1:{service_port}",
                "INGEST_SQLITE_PATH": str(temp_dir / "m1.sqlite"),
                "INGEST_SIGNING_KEY": SIGNING_KEY,
                "INGEST_EVENT_KEYS": EVENT_KEY,
                "INGEST_VALKEY_HOST": "127.0.0.1",
                "INGEST_VALKEY_PORT": str(valkey_port),
                "INGEST_VALKEY_PASSWORD": VALKEY_PASSWORD,
                "INGEST_VALKEY_CONNECT_TIMEOUT_MS": "1000",
                "INGEST_VALKEY_COMMAND_TIMEOUT_MS": "1000",
            }
        )
        return subprocess.Popen(
            [str(args.service_bin), "start"], env=env, stdout=log, stderr=subprocess.STDOUT
        )

    try:
        valkey = subprocess.Popen(
            [str(args.valkey_server), str(valkey_config)],
            stdout=valkey_log,
            stderr=subprocess.STDOUT,
        )
        deadline = time.monotonic() + 8.0
        while time.monotonic() < deadline:
            if valkey.poll() is not None:
                raise RuntimeError(f"Valkey exited before binding with status {valkey.returncode}")
            try:
                with socket.create_connection(("127.0.0.1", valkey_port), timeout=0.2):
                    break
            except OSError:
                time.sleep(0.05)
        else:
            raise RuntimeError("Valkey failed to bind its temporary loopback port")

        service = start_service()
        wait_ready(service, base_url)
        health_status, _ = request(base_url, "GET", "/health")
        assert health_status == 200, f"health returned {health_status}"

        status, raw = request(base_url, "POST", "/fn/register", registration_request())
        assert status == 200, f"registration returned {status}: {raw!r}"
        reply = json.loads(raw)
        assert reply["ok"] is True and reply["modified"] is True
        app_id = reply["app_id"]
        status, raw = request(base_url, "GET", f"/v1/apps/{app_id}/functions")
        assert status == 200, f"readback returned {status}: {raw!r}"
        readback = json.loads(raw)
        descriptor = readback["functions"][0]["descriptor"]
        assert descriptor["steps"][0]["uri"] == EXPECTED_STEP_URI
        assert descriptor["id"] == EXPECTED_FUNCTION_ID
        if args.descriptor_output is not None:
            args.descriptor_output.write_text(
                json.dumps(
                    {"app": readback["app"], "app_id": app_id, "function": descriptor,
                     "registration": registration_request()},
                    sort_keys=True,
                    separators=(",", ":"),
                )
                + "\n"
            )

        service_exit = stop_process(service)
        service = None
        service_exit_codes.append(service_exit if service_exit is not None else -1)
        assert service_exit_codes[-1] == 0, f"service shutdown returned {service_exit_codes[-1]}"

        service = start_service()
        wait_ready(service, base_url)
        status, raw = request(base_url, "GET", f"/v1/apps/{app_id}/functions")
        assert status == 200, f"post-restart readback returned {status}: {raw!r}"
        restarted = json.loads(raw)["functions"][0]["descriptor"]
        assert restarted["id"] == EXPECTED_FUNCTION_ID
        assert restarted["steps"][0]["uri"] == EXPECTED_STEP_URI

        db = sqlite3.connect(temp_dir / "m1.sqlite")
        tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        counts = {
            name: db.execute(f'SELECT COUNT(*) FROM "{name}"').fetchone()[0]
            for name in ("apps", "functions", "events", "function_runs")
            if name in tables
        }
        status, raw = request(
            base_url,
            "POST",
            "/e/test-key",
            {"name": "test/event", "data": {"id": "1"}},
        )
        assert status == 401, f"event ingress with an unknown event key returned {status}: {raw!r}"
        error = json.loads(raw)
        assert error["status"] == 401
        assert error["error"] == "Event key not found"
        after = {
            name: db.execute(f'SELECT COUNT(*) FROM "{name}"').fetchone()[0]
            for name in counts
        }
        db.close()
        assert after == counts, f"unsupported event ingress mutated DB counts: {counts} -> {after}"

        service_exit = stop_process(service)
        service = None
        service_exit_codes.append(service_exit if service_exit is not None else -1)
        assert service_exit_codes[-1] == 0, f"second service shutdown returned {service_exit_codes[-1]}"
        print(
            json.dumps(
                {
                    "result": "passed",
                    "health_status": health_status,
                    "ready_before_and_after_restart": True,
                    "registration_readback_after_restart": True,
                    "step_uri": EXPECTED_STEP_URI,
                    "function_id": EXPECTED_FUNCTION_ID,
                    "unknown_event_key_status": status,
                    "database_counts_unchanged": counts == after,
                    "service_exit_codes": service_exit_codes,
                },
                sort_keys=True,
            )
        )
    finally:
        service_exit = stop_process(service)
        if service_exit is not None:
            service_exit_codes.append(service_exit)
        valkey_exit = stop_process(valkey)
        valkey_log.close()
        for log in service_logs:
            log.close()
        shutil.rmtree(temp_dir)
        if service is not None and service.poll() is None:
            raise RuntimeError("Rust service process survived cleanup")
        if valkey is not None and valkey.poll() is None:
            raise RuntimeError("Valkey process survived cleanup")
        if valkey_exit not in (None, 0):
            raise RuntimeError(f"Valkey shutdown returned {valkey_exit}")


if __name__ == "__main__":
    main()
