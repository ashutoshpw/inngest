#!/usr/bin/env python3
"""Qualify offline Go/Rust SQLite migration and typed-reader compatibility.

The service and Go migrator run sequentially, never as concurrent schema owners.
This does not execute a queue item or establish native history/trace parity.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import signal
import socket
import sqlite3
import subprocess
import time

from m1_live_smoke import SIGNING_KEY, free_loopback_port, request, stop_process, wait_ready


EVENT_KEY = "sqlite-compat-event-key"
VALKEY_PASSWORD = "sqlite-compat-valkey-password"
COMPAT_TABLES = ("events", "function_runs", "function_finishes")


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def source_fingerprints() -> dict[str, str]:
    root = Path(__file__).resolve().parents[2]
    files = [root / "rust/Cargo.toml", root / "rust/Cargo.lock",
             root / "rust/crates/inngest-service/Cargo.toml",
             root / "rust/scripts/m1_live_smoke.py", Path(__file__).resolve(),
             root / "rust/scripts/sqlite_compat/main.go"]
    for pattern in ("rust/crates/inngest-service/src/**/*.rs",
                    "rust/crates/inngest-service/migrations/*.sql",
                    "rust/crates/inngest-service/native_migrations/*.sql",
                    "pkg/db/sqlite/migrations/*.sql"):
        files.extend(root.glob(pattern))
    return {str(path.relative_to(root)): digest(path) for path in sorted(set(files))}


def database_snapshot(path: Path) -> dict[str, object]:
    with sqlite3.connect(path) as db:
        tables = [row[0] for row in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        )]
        return {
            table: [
                [f"blob:{value.hex()}" if isinstance(value, bytes) else value for value in row]
                for row in db.execute(f'SELECT * FROM "{table}" ORDER BY rowid')
            ]
            for table in tables
        }


def run_command(argv: list[str], output: Path, label: str) -> None:
    started = time.monotonic_ns()
    failure = None
    code = -1
    with (output / f"{label}.log").open("wb") as log:
        try:
            result = subprocess.run(argv, stdout=log, stderr=subprocess.STDOUT, timeout=30, check=False)
            code = result.returncode
        except (OSError, subprocess.TimeoutExpired) as error:
            failure = repr(error)
    (output / f"{label}.command.json").write_text(json.dumps({
        "argv": argv, "exit": code, "failure": failure,
        "elapsed_ns": time.monotonic_ns() - started,
        "log_sha256": digest(output / f"{label}.log"),
    }, indent=2) + "\n")
    if code != 0:
        raise RuntimeError(f"{label} failed; see {output / (label + '.log')}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--service-bin", type=Path, required=True)
    parser.add_argument("--valkey-server", type=Path, required=True)
    parser.add_argument("--go-checker", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    for name in ("service_bin", "valkey_server", "go_checker"):
        executable = getattr(args, name).resolve(strict=True)
        if not executable.is_file() or not os.access(executable, os.X_OK):
            raise SystemExit(f"{name} must name an executable file")
        setattr(args, name, executable)
    output = args.output_dir.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    valkey_port = free_loopback_port()
    service_port = free_loopback_port()
    while service_port == valkey_port:
        service_port = free_loopback_port()
    base_url = f"http://127.0.0.1:{service_port}"
    config = output / "valkey.conf"
    config.write_text(
        f"bind 127.0.0.1\nport {valkey_port}\nrequirepass {VALKEY_PASSWORD}\n"
        'protected-mode yes\ndaemonize no\nsave ""\nappendonly no\n'
        f"dir {output}\n"
    )
    config.chmod(0o600)
    service = None
    valkey = None
    handles = []
    children = []
    exits = []
    summary: dict[str, object] = {
        "result": "failed", "service_sha256": digest(args.service_bin),
        "go_checker_sha256": digest(args.go_checker),
        "valkey_sha256": digest(args.valkey_server),
        "source_script_sha256": digest(Path(__file__)),
        "queue_dispatches": 0,
        "sources": source_fingerprints(),
    }

    def start_service(database: Path) -> subprocess.Popen:
        log = (output / f"service-{len(handles)}.log").open("wb")
        handles.append(log)
        env = {
            key: value for key, value in os.environ.items()
            if not key.startswith(("INGEST_", "INNGEST_"))
        }
        # Unix startup must tolerate unrelated environment bytes without panic.
        env["UNRELATED_NON_UTF8"] = os.fsdecode(b"\xff")
        env.update({
            "INGEST_LISTEN_ADDR": f"127.0.0.1:{service_port}",
            "INGEST_SQLITE_PATH": str(database), "INGEST_SIGNING_KEY": SIGNING_KEY,
            "INGEST_EVENT_KEYS": EVENT_KEY, "INGEST_VALKEY_HOST": "127.0.0.1",
            "INGEST_VALKEY_PORT": str(valkey_port), "INGEST_VALKEY_PASSWORD": VALKEY_PASSWORD,
            "INGEST_VALKEY_CONNECT_TIMEOUT_MS": "500", "INGEST_VALKEY_COMMAND_TIMEOUT_MS": "500",
        })
        child = subprocess.Popen([str(args.service_bin), "start"], env=env, stdout=log, stderr=subprocess.STDOUT)
        children.append(child)
        try:
            wait_ready(child, base_url)
        except BaseException:
            stop_process(child)
            raise
        return child

    def stop_service(shutdown_signal: int = signal.SIGTERM) -> None:
        nonlocal service
        if service is None:
            raise RuntimeError("no service to stop")
        if shutdown_signal == signal.SIGTERM:
            code = stop_process(service)
        else:
            service.send_signal(shutdown_signal)
            try:
                code = service.wait(timeout=8)
            except subprocess.TimeoutExpired:
                stop_process(service)
                raise RuntimeError("SIGINT shutdown exceeded the proof timeout")
        service = None
        exits.append(code)
        if code != 0:
            raise RuntimeError(f"service shutdown returned {code}")

    try:
        rejected_database = output / "invalid-environment.sqlite"
        invalid_env = {
            key: value for key, value in os.environ.items()
            if not key.startswith(("INGEST_", "INNGEST_"))
        }
        invalid_env.update({"INGEST_SQLITE_PATH": str(rejected_database),
                            "INGEST_SIGNING_KEY": os.fsdecode(b"\xff-private-value")})
        invalid = subprocess.run([str(args.service_bin), "start"], env=invalid_env,
                                 stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=3, check=False)
        (output / "invalid-environment.log").write_bytes(invalid.stdout)
        if invalid.returncode != 1 or invalid.stdout.strip() != b"INGEST_SIGNING_KEY must contain UTF-8 text" or rejected_database.exists():
            raise RuntimeError("invalid owned environment did not fail cleanly before storage access")
        summary["invalid_owned_environment"] = {"exit": invalid.returncode, "database_absent": True}
        log = (output / "valkey.log").open("wb")
        handles.append(log)
        valkey = subprocess.Popen([str(args.valkey_server), str(config)], stdout=log, stderr=subprocess.STDOUT)
        children.append(valkey)
        deadline = time.monotonic() + 8
        while True:
            if valkey.poll() is not None:
                raise RuntimeError("Valkey exited before readiness")
            try:
                with socket.create_connection(("127.0.0.1", valkey_port), timeout=0.2):
                    break
            except OSError:
                if time.monotonic() >= deadline:
                    raise RuntimeError("Valkey readiness timed out")
                time.sleep(0.05)

        # Rust creates the shared ledger and BLOB identities through real HTTP intake.
        rust_db = output / "rust-first.sqlite"
        service = start_service(rust_db)
        registration = {
            "v": "1", "url": "http://localhost:3000/api/inngest", "deployType": "ping",
            "sdk": "js:v3.0.0", "framework": "sqlite-compat", "appName": "sqlite-compat",
            "functions": [{"id": "compat-function", "name": "Compat Function",
                "triggers": [{"event": "compat/event"}],
                "steps": {"step": {"id": "step", "name": "step", "runtime": {
                    "url": "http://localhost:3000/api/inngest"}}}}],
            "headers": {}, "capabilities": {},
        }
        status, raw = request(base_url, "POST", "/fn/register", registration)
        if status != 200 or json.loads(raw).get("ok") is not True:
            raise RuntimeError(f"Rust registration failed: {status} {raw!r}")
        status, raw = request(base_url, "POST", f"/e/{EVENT_KEY}", {
            "id": "rust-caller-id", "name": "compat/event", "data": {"origin": "rust", "n": 7},
        })
        if status != 200:
            raise RuntimeError(f"Rust intake failed: {status} {raw!r}")
        event_id = json.loads(raw)["ids"][0]
        stop_service(signal.SIGINT)
        with sqlite3.connect(rust_db) as db:
            (payload,) = db.execute("SELECT payload FROM native_outbox").fetchone()
        intent = json.loads(payload)
        rust_expected = output / "rust-expected.json"
        rust_expected.write_text(json.dumps({
            "eventId": event_id, "runId": intent["identity"]["runId"], "functionId": intent["identity"]["functionId"],
            "callerId": "rust-caller-id", "eventName": "compat/event",
            "eventData": {"origin": "rust", "n": 7}, "finish": False,
        }) + "\n")
        before = database_snapshot(rust_db)
        run_command([str(args.go_checker), "reopen", str(rust_db), str(rust_expected)], output, "rust-first-go-reopen")
        if database_snapshot(rust_db) != before:
            raise RuntimeError("Go reopen changed Rust-created rows or ledgers")
        service = start_service(rust_db)
        stop_service()
        if database_snapshot(rust_db) != before:
            raise RuntimeError("Rust second reopen changed existing rows or ledgers")
        summary["rust_first"] = {"go_typed_readers": True, "goose_and_native_ledgers_preserved": True,
                                  "rust_reopen_preserved_all_rows": True, "sigint_exit": 0}

        # Go creates its actual Goose ledger and writes typed compatibility records.
        go_db = output / "go-first.sqlite"
        go_expected = output / "go-expected.json"
        run_command([str(args.go_checker), "init", str(go_db), str(go_expected)], output, "go-first-init")
        before_go = database_snapshot(go_db)
        service = start_service(go_db)
        stop_service()
        after_go = database_snapshot(go_db)
        for table in (*COMPAT_TABLES, "goose_db_version"):
            if before_go[table] != after_go[table]:
                raise RuntimeError(f"Rust native migration changed Go-owned {table}")
        if not after_go.get("native_schema_version"):
            raise RuntimeError("Rust did not create its separate native ledger")
        run_command([str(args.go_checker), "reopen", str(go_db), str(go_expected)], output, "go-first-final-go-reopen")
        if database_snapshot(go_db) != after_go:
            raise RuntimeError("Final Go reopen changed rows or either ledger")
        service = start_service(go_db)
        stop_service()
        if database_snapshot(go_db) != after_go:
            raise RuntimeError("Final Rust reopen changed rows or either ledger")
        summary["go_first"] = {"go_fixture_preserved": True, "separate_native_ledger_added": True,
                                "go_and_rust_reopen_preserved_all_rows": True}
        if source_fingerprints() != summary["sources"]:
            raise RuntimeError("qualification source changed while the proof was running")
        if digest(args.service_bin) != summary["service_sha256"] or digest(args.go_checker) != summary["go_checker_sha256"]:
            raise RuntimeError("qualification executable changed while the proof was running")
        (output / "rust-first-snapshot.json").write_text(json.dumps(before, indent=2) + "\n")
        (output / "go-first-snapshot.json").write_text(json.dumps(after_go, indent=2) + "\n")
        summary["result"] = "passed"
    finally:
        if service is not None:
            exits.append(stop_process(service))
        valkey_exit = stop_process(valkey)
        for handle in handles:
            handle.close()
        summary["service_exit_codes"] = exits
        summary["valkey_exit"] = valkey_exit
        summary["owned_children_absent"] = all(child.poll() is not None for child in children)
        summary["children"] = [{"pid": child.pid, "exit": child.poll()} for child in children]
        (output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(json.dumps(summary, sort_keys=True))


if __name__ == "__main__":
    main()
