#!/usr/bin/env python3
"""Run one fixed Go SDK workload against the Go and Rust service processes.

This is the R118 comparison runner. It uses the repository's Go test SDK
fixture and test2json, fresh SQLite directories and fresh Valkey 8.0.3
containers for each trial, identical worker counts, and deterministic event
IDs. The default four-run invocation is a wiring smoke only; it is not a
performance result. Larger runs should be repeated on an otherwise idle host.

The Go service is built only for this test runner. Nothing is installed or
published. Requires Docker plus the local Rust toolchain for the Rust build.
Run with `sg docker -c 'python3 rust/scripts/r118_bench/run.py'` when the
current shell has not refreshed docker-group membership.
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import os
import pathlib
import platform
import re
import shutil
import signal
import subprocess
import sys
import time
import uuid

HERE = pathlib.Path(__file__).resolve().parent
RUST_DIR = HERE.parent.parent
REPO = RUST_DIR.parent
GO_IMAGE = "golang:1.26"
VALKEY_IMAGE = "valkey/valkey:8.0.3"
CARGO_LOCK = "/tmp/inngest-rust-core-01-cargo.lock"
LABEL = "inngest.r118_bench"
TEST_NAME = "TestR118ComparableWorkload"
SIGNALS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)


class BenchError(Exception):
    pass


class Interrupted(BaseException):
    pass


def interrupt(signum: int, _frame: object) -> None:
    raise Interrupted(signal.Signals(signum).name)


@contextlib.contextmanager
def signals_deferred():
    old = signal.pthread_sigmask(signal.SIG_BLOCK, SIGNALS)
    try:
        yield
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, old)


def docker(*args: str, check: bool = True, timeout: float = 60) -> subprocess.CompletedProcess:
    proc = subprocess.run(
        ["docker", *args], capture_output=True, text=True, errors="replace",
        timeout=timeout, start_new_session=True,
    )
    if check and proc.returncode != 0:
        detail = proc.stderr.strip() or proc.stdout.strip()
        raise BenchError(f"docker {' '.join(args[:3])} failed: {detail}")
    return proc


class Containers:
    def __init__(self) -> None:
        self.run_id = uuid.uuid4().hex[:12]
        self.names: list[str] = []

    def create(self, role: str, *args: str) -> str:
        name = f"r118-{self.run_id}-{role}"
        with signals_deferred():
            self.names.append(name)
            docker(
                "create", "--name", name, "--label", f"{LABEL}={self.run_id}",
                "--pull", "never", *args,
            )
        return name

    def remove(self) -> None:
        with signals_deferred():
            found = docker(
                "ps", "-aq", "--filter", f"label={LABEL}={self.run_id}", check=False
            ).stdout.split()
            if found:
                docker("rm", "-f", "-v", *found, check=False, timeout=120)
            self.names.clear()


def env_args(values: dict[str, str]) -> list[str]:
    return [arg for key, value in values.items() for arg in ("-e", f"{key}={value}")]


def volume(host: pathlib.Path, target: str, readonly: bool = False) -> str:
    suffix = ":ro" if readonly else ""
    return f"{host.resolve()}:{target}{suffix}"


def preflight() -> dict[str, str]:
    if shutil.which("docker") is None:
        raise BenchError("docker is not installed")
    version = docker("version", "--format", "{{.Server.Version}}", check=False)
    if version.returncode != 0:
        raise BenchError(
            "cannot reach Docker; if the user is in the docker group, run through "
            "`sg docker -c 'python3 rust/scripts/r118_bench/run.py ...'`"
        )
    images: dict[str, str] = {"docker_server": version.stdout.strip()}
    for image in (GO_IMAGE, VALKEY_IMAGE):
        result = docker("image", "inspect", image, check=False)
        if result.returncode != 0:
            raise BenchError(f"image {image} is missing; pull it before running this harness")
        detail = json.loads(result.stdout)[0]
        images[image] = detail.get("Id", "unknown")
    return images


def rust_binary(out: pathlib.Path, requested: pathlib.Path | None) -> pathlib.Path:
    source = requested
    if source is None:
        source = RUST_DIR / "target/release/inngest"
        cmd = ["flock", CARGO_LOCK, "cargo", "+1.94.0", "build", "--offline", "--release", "--locked", "--bin", "inngest"]
        if subprocess.run(cmd, cwd=RUST_DIR).returncode != 0:
            raise BenchError("cargo build failed; pass --rust-binary to use an existing binary")
    if not source.is_file():
        raise BenchError(f"Rust server binary does not exist: {source}")
    dest = out / "bin/rust-inngest"
    dest.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(source, dest)
    dest.chmod(0o755)
    return dest


def build_go_artifacts(containers: Containers, out: pathlib.Path, cache: pathlib.Path) -> None:
    bindir = out / "bin"
    bindir.mkdir(parents=True, exist_ok=True)
    cache.mkdir(parents=True, exist_ok=True)
    placeholder = bindir / "r118-empty-doc.md"
    placeholder.write_text("R118 comparison runner only: no documentation is benchmarked.\n")
    overlay = bindir / "go-overlay.json"
    overlay.write_text(json.dumps({
        "Replace": {
            "/src/internal/embeddocs/website/pages/docs/r118-empty-doc.md":
                "/out/r118-empty-doc.md",
        },
    }))
    script = (
        "go version > /out/go-version.txt\n"
        "go build -trimpath -buildvcs=false -o /out/go-inngest ./cmd\n"
        "go test -c -o /out/golang.test ./tests/golang\n"
    )
    env = {
        "GOFLAGS": "-mod=vendor -buildvcs=false -overlay=/out/go-overlay.json",
        "GOPROXY": "off",
        "GOTOOLCHAIN": "local",
        "GOCACHE": "/gocache",
    }
    name = containers.create(
        "build", "--network", "none", "--user", f"{os.getuid()}:{os.getgid()}",
        "-e", "HOME=/tmp", *env_args(env), "-v", volume(REPO, "/src", True),
        "-v", volume(bindir, "/out"), "-v", volume(cache, "/gocache"),
        "-w", "/src", GO_IMAGE, "sh", "-ec", script,
    )
    proc = docker("start", "-a", name, check=False, timeout=1800)
    if proc.returncode != 0:
        raise BenchError(f"building Go service and workload test failed:\n{proc.stdout}{proc.stderr}")
    for path in (bindir / "go-inngest", bindir / "golang.test"):
        if not path.is_file():
            raise BenchError(f"Go build did not produce {path.name}")


def wait_ready(name: str, timeout: float = 45) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = docker(
            "exec", name, "curl", "-fsS", "-m", "2",
            "http://127.0.0.1:8288/health", check=False, timeout=5,
        )
        if result.returncode == 0:
            return
        running = docker("inspect", "-f", "{{.State.Running}}", name, check=False)
        if running.stdout.strip() != "true":
            break
        time.sleep(0.2)
    logs = docker("logs", "--tail", "40", name, check=False)
    raise BenchError(f"server {name} did not become ready:\n{logs.stdout}{logs.stderr}")


def proc_metrics(pid: int) -> tuple[float, int] | None:
    try:
        stat = pathlib.Path(f"/proc/{pid}/stat").read_text()
        rest = stat.rsplit(")", 1)[1].split()
        ticks = int(rest[11]) + int(rest[12])
        status = pathlib.Path(f"/proc/{pid}/status").read_text()
        match = re.search(r"^VmRSS:\s+(\d+)\s+kB$", status, re.MULTILINE)
        rss = int(match.group(1)) * 1024 if match else 0
        return ticks / os.sysconf("SC_CLK_TCK"), rss
    except (OSError, ValueError, IndexError):
        return None


def run_trial(
    containers: Containers,
    out: pathlib.Path,
    backend: str,
    direct_worker: bool,
    cpuset_cpus: str | None,
    trial: int,
    runs: int,
    workers: int,
    send_concurrency: int,
    seed: str,
    timeout: int,
    images: dict[str, str],
    rust_lock: pathlib.Path,
    cpus: float,
    memory: str,
) -> dict[str, object]:
    bin_dir = out / "bin"
    data = out / "data" / backend / str(trial)
    result_dir = out / "results" / backend / str(trial)
    logs = out / "logs" / backend
    data.mkdir(parents=True, exist_ok=True)
    result_dir.mkdir(parents=True, exist_ok=True)
    logs.mkdir(parents=True, exist_ok=True)
    result_path = result_dir / "workload.json"
    timing_path = result_dir / "timing.json"
    events_path = logs / f"trial-{trial}.test2json.log"

    valkey = containers.create(
        f"{backend}-valkey-{trial}", *cpu_set_args(cpuset_cpus),
        "--cpus", str(cpus), "--memory", memory,
        "--network", "none", VALKEY_IMAGE,
        "valkey-server", "--save", "", "--appendonly", "no",
    )
    docker("start", valkey)
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if docker("exec", valkey, "valkey-cli", "ping", check=False).returncode == 0:
            break
        time.sleep(0.2)
    else:
        raise BenchError(f"Valkey for {backend} trial {trial} did not start")

    if backend == "go":
        server_cmd = [
            "/usr/local/bin/inngest", "dev", "--no-discovery", "--no-poll",
            "--port", "8288", "--sqlite-dir", "/data", "--queue-workers", str(workers),
            "--tick", "20",
        ]
        server_env = {
            "INNGEST_REDIS_URI": "redis://127.0.0.1:6379",
            "INNGEST_EVENT_KEY": "test",
            "INNGEST_LOG_LEVEL": "warn",
        }
        binary_path = bin_dir / "go-inngest"
    else:
        server_cmd = [
            "/usr/local/bin/inngest", "dev", "--host", "0.0.0.0", "--port", "8288",
            "--no-discovery", "--no-poll", "--sqlite-dir", "/data/state.sqlite",
            "--redis-uri", "redis://127.0.0.1:6379", "--queue-workers", str(workers),
            "--tick", "20",
        ]
        server_env = {
            "INGEST_SERVER_KIND": "dev",
            "INGEST_EVENT_KEYS": "test",
            "INGEST_LOG_LEVEL": "warn",
        }
        if direct_worker:
            server_cmd.append("--direct-worker")
        binary_path = bin_dir / "rust-inngest"

    server = containers.create(
        f"{backend}-server-{trial}", *cpu_set_args(cpuset_cpus),
        "--cpus", str(cpus), "--memory", memory,
        "--network", f"container:{valkey}",
        "--user", f"{os.getuid()}:{os.getgid()}", "-e", "HOME=/tmp",
        *env_args(server_env), "-v", volume(binary_path, "/usr/local/bin/inngest", True),
        "-v", volume(data, "/data"), GO_IMAGE, *server_cmd,
    )
    docker("start", server)
    wait_ready(server)
    server_pid_text = docker("inspect", "-f", "{{.State.Pid}}", server).stdout.strip()
    server_pid = int(server_pid_text) if server_pid_text.isdigit() else 0

    runner_env = {
        "API_URL": "http://127.0.0.1:8288",
        "INNGEST_EVENT_KEY": "test",
        "INNGEST_SIGNING_KEY": "7468697320697320612074657374206b6579",
        "INNGEST_DEV": "http://127.0.0.1:8288",
        "TEST_MODE": "true",
        "TEST_DATABASE": "sqlite",
        "R118_BENCH": "1",
        "R118_RUNS": str(runs),
        "R118_WORKERS": str(workers),
        "R118_SEND_CONCURRENCY": str(send_concurrency),
        "R118_WARMUP_RUNS": "2",
        "R118_SEED": seed,
        "R118_RESULT_PATH": "/bench/workload.json",
        "R118_TIMING_PATH": "/bench/timing.json",
    }
    test_timeout = max(timeout, 60)
    runner = containers.create(
        f"{backend}-test-{trial}", *cpu_set_args(cpuset_cpus),
        "--cpus", str(cpus), "--memory", memory,
        "--network", f"container:{valkey}",
        "--user", f"{os.getuid()}:{os.getgid()}", "-e", "HOME=/tmp", *env_args(runner_env),
        "-v", volume(REPO, "/src", True), "-v", volume(bin_dir, "/e2e", True),
        "-v", volume(result_dir, "/bench"), "-w", "/src/tests/golang", GO_IMAGE,
        "go", "tool", "test2json", "-t", "-p", "r118", "/e2e/golang.test",
        "-test.v=test2json", "-test.run", f"^{TEST_NAME}$", "-test.count=1",
        f"-test.timeout={test_timeout}s",
    )
    with events_path.open("wb") as sink:
        process = subprocess.Popen(
            ["docker", "start", "-a", runner], stdout=sink, stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        cpu_first: float | None = None
        cpu_last: float | None = None
        sample_first: float | None = None
        sample_last: float | None = None
        peak_rss = 0
        resource_samples = 0
        began = time.monotonic()
        measurement_started = False
        measurement_ended = False
        while process.poll() is None:
            now = time.monotonic()
            if timing_path.exists():
                try:
                    state = json.loads(timing_path.read_text()).get("state")
                except (json.JSONDecodeError, OSError):
                    state = None
                measurement_started = measurement_started or state in ("started", "finished")
                measurement_ended = state == "finished"
            sample = proc_metrics(server_pid) if server_pid and measurement_started and not measurement_ended else None
            if sample:
                cpu, rss = sample
                if cpu_first is None:
                    cpu_first = cpu
                    sample_first = now
                cpu_last = cpu
                sample_last = now
                peak_rss = max(peak_rss, rss)
                resource_samples += 1
            if now - began > timeout + 40:
                docker("kill", runner, check=False)
                process.kill()
                raise BenchError(f"{backend} workload exceeded {timeout + 40}s")
            time.sleep(0.1)
        code = process.wait()
    if code != 0:
        log = events_path.read_text(errors="replace")
        raise BenchError(f"{backend} workload test failed (exit {code}):\n{log[-12000:]}")
    if not result_path.is_file():
        raise BenchError(f"{backend} workload omitted its JSON result at {result_path}")
    if not measurement_started or not measurement_ended:
        raise BenchError(f"{backend} workload omitted measurement start/end boundaries")
    workload = json.loads(result_path.read_text())
    if workload.get("completed_runs") != runs or workload.get("completed_steps") != runs:
        raise BenchError(f"{backend} completed count mismatch: {workload}")
    if workload.get("warmup_runs") != 2:
        raise BenchError(f"{backend} warmup count mismatch: {workload}")
    if workload.get("step_body_calls") != runs:
        raise BenchError(f"{backend} actual SDK step body count mismatch: {workload}")
    if workload.get("step_output_checks", 0) < runs:
        raise BenchError(f"{backend} did not validate one output per logical step: {workload}")
    step_keys = workload.get("completed_step_keys")
    if not isinstance(step_keys, list) or len(step_keys) != runs or len(set(step_keys)) != runs:
        raise BenchError(f"{backend} actual run/step identities are missing or duplicated: {workload}")
    if not re.fullmatch(r"[0-9a-f]{64}", str(workload.get("step_output_sha256", ""))):
        raise BenchError(f"{backend} has no valid deterministic output digest: {workload}")
    if workload.get("errors") != 0 or workload.get("sdk_errors") != 0 or workload.get("retry_requests") != 0:
        raise BenchError(f"{backend} workload had errors or retries: {workload}")
    if not isinstance(workload.get("sdk_requests"), int) or workload["sdk_requests"] <= 0:
        raise BenchError(f"{backend} reported an invalid SDK request count: {workload}")
    if workload.get("input_sha256") != expected_input_digest(seed, runs):
        raise BenchError(f"{backend} workload input digest differs from runner manifest")

    wall_s = max(0.0, (sample_last or time.monotonic()) - (sample_first or began))
    cpu_seconds = max(0.0, (cpu_last or 0.0) - (cpu_first or 0.0))
    if resource_samples < 2 or wall_s <= 0 or peak_rss <= 0:
        raise BenchError(
            f"{backend} resource sampling incomplete: samples={resource_samples}, "
            f"wall_s={wall_s:.6f}, peak_rss_bytes={peak_rss}"
        )
    resources = {
        "server_process_cpu_seconds": cpu_seconds,
        "server_process_cpu_cores_mean": cpu_seconds / wall_s if wall_s else None,
        "server_process_rss_peak_bytes": peak_rss,
        "sample_count": resource_samples,
        "sampling_wall_seconds": wall_s,
        "sampling_source": "host /proc for container init PID, between Go fixture timing markers",
    }
    log_result = docker("logs", server, check=False)
    (logs / f"trial-{trial}.server.log").write_text(log_result.stdout + log_result.stderr)
    return {
        "trial": trial,
        "workload": workload,
        "resources": resources,
        "server_version": server_version(binary_path),
        "binary_sha256": file_sha256(binary_path),
        "server_log": str(logs / f"trial-{trial}.server.log"),
        "test_log": str(events_path),
        "valkey_image_id": images[VALKEY_IMAGE],
        "sqlite_driver": sqlite_driver(backend, rust_lock),
    }


def server_version(binary: pathlib.Path) -> str:
    proc = subprocess.run([str(binary), "--version"], capture_output=True, text=True, timeout=10)
    return (proc.stdout or proc.stderr).strip()


def file_sha256(path: pathlib.Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def expected_input_digest(seed: str, runs: int) -> str:
    digest = hashlib.sha256()
    for seq in range(runs):
        data = {
            "id": deterministic_event_id(seed, seq),
            "name": "r118/workload",
            "data": {"seed": seed, "seq": seq},
        }
        digest.update(json.dumps(data, separators=(",", ":")).encode())
        digest.update(b"\n")
    return digest.hexdigest()


def deterministic_event_id(seed: str, seq: int) -> str:
    digest = hashlib.sha256(f"r118:{seed}:{seq}".encode()).digest()
    timestamp_ms = 1_767_225_600_000  # 2026-01-01T00:00:00Z, same as the Go fixture.
    value = (timestamp_ms << 80) | int.from_bytes(digest[:10], "big")
    alphabet = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"
    chars = []
    for _ in range(26):
        chars.append(alphabet[value & 31])
        value >>= 5
    return "".join(reversed(chars))


def sqlite_driver(backend: str, rust_lock: pathlib.Path | None = None) -> str:
    if backend == "go":
        text = (REPO / "go.mod").read_text()
        match = re.search(r"^\s*modernc\.org/sqlite\s+(\S+)", text, re.MULTILINE)
        return f"modernc.org/sqlite {match.group(1)}" if match else "modernc.org/sqlite (version unknown)"
    cargo = (rust_lock or (RUST_DIR / "Cargo.lock")).read_text()
    sqlx = re.search(r'name = "sqlx-sqlite"\nversion = "([^"]+)"', cargo)
    sqlite = re.search(r'name = "libsqlite3-sys"\nversion = "([^"]+)"', cargo)
    return f"sqlx-sqlite {sqlx.group(1) if sqlx else '?'}; libsqlite3-sys {sqlite.group(1) if sqlite else '?'}"


def positive(value: str) -> int:
    parsed = int(value)
    if parsed <= 0:
        raise argparse.ArgumentTypeError("must be positive")
    return parsed


def cpu_set_args(cpu_set: str | None) -> list[str]:
    return ["--cpuset-cpus", cpu_set] if cpu_set else []


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--out", type=pathlib.Path, help="empty output directory (default rust/target/r118/<timestamp>)")
    parser.add_argument("--rust-binary", type=pathlib.Path, help="use a prebuilt Rust binary instead of cargo build")
    parser.add_argument("--rust-revision", help="source commit used for --rust-binary (required for provenance)")
    parser.add_argument("--rust-cargo-lock", type=pathlib.Path, help="Cargo.lock used to build --rust-binary")
    parser.add_argument("--runs", type=positive, default=4, help="events/runs per trial (default 4; smoke only)")
    parser.add_argument("--workers", type=positive, default=8, help="queue workers in both services")
    parser.add_argument("--send-concurrency", type=positive, default=2, help="concurrent event senders")
    parser.add_argument("--repeats", type=positive, default=1, help="fresh trials per service")
    parser.add_argument("--cpus", type=float, default=2.0, help="matched Docker CPU quota for server, Valkey and SDK client")
    parser.add_argument(
        "--cpuset-cpus",
        help="optional matched Docker CPU set for server, Valkey and SDK client (for example 4-7,13-14)",
    )
    parser.add_argument("--memory", default="2g", help="matched Docker memory limit for server, Valkey and SDK client")
    parser.add_argument("--rust-profile", choices=("debug", "release"), default="release", help="profile used for --rust-binary")
    parser.add_argument("--seed", default="inngest-r118-v1", help="fixed deterministic workload seed")
    parser.add_argument("--timeout", type=positive, default=120, help="seconds per trial")
    parser.add_argument("--backend", choices=("go", "rust", "both"), default="both", help="service(s) to run")
    parser.add_argument(
        "--direct-worker",
        action="store_true",
        help="start the Rust service with its opt-in direct worker",
    )
    args = parser.parse_args()
    if args.send_concurrency > 256 or args.workers > 10000 or args.runs > 10000:
        parser.error("runs/send-concurrency/workers exceed harness bounds")
    if args.rust_binary is not None and not args.rust_revision:
        parser.error("--rust-binary requires --rust-revision so results retain exact source provenance")
    if args.cpus <= 0 or not re.fullmatch(r"[1-9][0-9]*(?:[kKmMgG])?", args.memory):
        parser.error("--cpus must be positive and --memory must be a positive Docker size such as 2g")
    if args.cpuset_cpus and not re.fullmatch(r"\d+(?:-\d+)?(?:,\d+(?:-\d+)?)*", args.cpuset_cpus):
        parser.error("--cpuset-cpus must be a comma-separated CPU list or range")
    rust_profile_provenance = "cargo_build"
    if args.rust_binary is not None:
        profile_parts = [part for part in args.rust_binary.parts if part in {"debug", "release"}]
        if profile_parts and (len(profile_parts) != 1 or profile_parts[0] != args.rust_profile):
            parser.error(
                f"--rust-profile {args.rust_profile} conflicts with binary path profile "
                f"{'/'.join(profile_parts)}"
            )
        rust_profile_provenance = "binary_path" if profile_parts else "user_asserted_unknown_path"
    if args.rust_binary is None and args.rust_profile != "release":
        parser.error("the runner builds Rust with the release profile")

    for sig in SIGNALS:
        signal.signal(sig, interrupt)
    containers = Containers()
    try:
        images = preflight()
        rust_lock = (args.rust_cargo_lock or (RUST_DIR / "Cargo.lock")).resolve()
        if not rust_lock.is_file():
            raise BenchError(f"Rust Cargo.lock does not exist: {rust_lock}")
        root_out = args.out or (RUST_DIR / "target/r118" / f"{time.strftime('%Y%m%d-%H%M%S')}-{os.getpid()}")
        out = root_out.resolve()
        if out.exists() and any(out.iterdir()):
            raise BenchError(f"output directory is not empty: {out}")
        out.mkdir(parents=True, exist_ok=True)
        cache = RUST_DIR / "target/r118/gocache"
        rust = rust_binary(out, args.rust_binary)
        build_go_artifacts(containers, out, cache)
        backend_order = ("go", "rust") if args.backend == "both" else (args.backend,)
        results: dict[str, list[dict[str, object]]] = {backend: [] for backend in backend_order}
        for trial in range(1, args.repeats + 1):
            for backend in backend_order:
                print(
                    f"[{backend} {trial}/{args.repeats}] running {args.runs} runs, "
                    f"{args.workers} workers, seed={args.seed}", flush=True,
                )
                results[backend].append(
                    run_trial(
                        containers, out, backend, args.direct_worker, args.cpuset_cpus,
                        trial, args.runs, args.workers,
                        args.send_concurrency, args.seed, args.timeout, images, rust_lock,
                        args.cpus, args.memory,
                    )
                )
                metrics = results[backend][-1]["workload"]
                print(
                    f"[{backend} {trial}/{args.repeats}] completed="
                    f"{metrics['completed_runs']} steps={metrics['completed_steps']} "
                    f"sdk={metrics['sdk_requests']} errors={metrics['errors']} "
                    f"retries={metrics['retry_requests']} wall={metrics['wall_milliseconds']:.1f}ms",
                    flush=True,
                )
        if len(backend_order) == 2:
            for trial in range(args.repeats):
                go = results["go"][trial]["workload"]
                rust = results["rust"][trial]["workload"]
                for field in (
                    "requested_runs", "completed_runs", "completed_steps", "step_body_calls",
                    "warmup_runs", "step_output_sha256", "sdk_requests", "sdk_errors",
                    "retry_requests", "errors", "input_sha256",
                ):
                    if go[field] != rust[field]:
                        raise BenchError(
                            f"Go/Rust trial {trial + 1} workload mismatch for {field}: "
                            f"Go={go[field]!r}, Rust={rust[field]!r}"
                        )
        git_sha = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=REPO, capture_output=True,
            text=True, check=True,
        ).stdout.strip()
        manifest = {
            "schema_version": 1,
            "mode": "smoke_only" if args.runs <= 4 and args.repeats == 1 else "comparison_trial",
            "performance_claim": False,
            "metadata": {
                "git_head": git_sha,
                "rust_source_revision": args.rust_revision or git_sha,
                "rust_source_kind": (
                    "provided_binary" if args.rust_binary is not None else "current_worktree"
                ),
                "timestamp_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
                "host_os": platform.system(),
                "host_release": platform.release(),
                "host_arch": platform.machine(),
                "cpu_count": os.cpu_count(),
                "python": platform.python_version(),
                "go_toolchain": (out / "bin/go-version.txt").read_text().strip(),
                "docker_server": images["docker_server"],
                "images": images,
                "valkey_version": VALKEY_IMAGE,
                "worker_count": args.workers,
                "rust_profile": args.rust_profile,
                "rust_profile_provenance": rust_profile_provenance,
                "rust_worker_mode": "direct" if args.direct_worker else "default",
                "resource_limits": {
                    "cpus": args.cpus,
                    "cpuset_cpus": args.cpuset_cpus,
                    "memory": args.memory,
                },
                "warmup_runs_per_trial": 2,
                "warmup_policy": "two warmup runs are fully completed and output-validated before measurement; recorder counters and timing/resource markers are reset afterward",
                "resource_measurement": "service process sampled every 100ms between Go fixture timing markers; wall, CPU and peak RSS are per trial",
                "completion_measurement": "per-run latency ends at GraphQL run.endedAt after run.status and trace.status are COMPLETED; trial timing closes before StepRun/output GraphQL validation",
                "trial_wall_interval": "latest GraphQL run.endedAt minus the local stopwatch captured after the start marker and before the first measured event send; SDK completion and output validation are outside this wall interval",
                "percentile_method": "linear interpolation at position p * (n - 1) over sorted samples",
                "build_profiles": {
                    "go": "go build -trimpath -buildvcs=false (optimized, no -race)",
                    "rust": "cargo +1.94.0 build --release --locked",
                },
                "sqlite": {
                    "go_driver": sqlite_driver("go"),
                    "rust_driver": sqlite_driver("rust", rust_lock),
                },
            },
            "workload": {
                "seed": args.seed,
                "input_sha256": expected_input_digest(args.seed, args.runs),
                "run_count_per_trial": args.runs,
                "steps_per_run": 1,
                "send_concurrency": args.send_concurrency,
                "worker_count": args.workers,
                "repeats": args.repeats,
                "warmup_runs_per_trial": 2,
                "sdk_fixture": f"{TEST_NAME} in tests/golang (test only)",
            },
            "results": results,
        }
        path = out / "comparison.json"
        path.write_text(json.dumps(manifest, indent=2, sort_keys=True) + "\n")
        print(f"results: {path}", flush=True)
        if manifest["mode"] == "smoke_only":
            print("SMOKE ONLY: these measurements validate the runner and counts; they are not performance evidence.")
        return 0
    except (BenchError, subprocess.TimeoutExpired) as error:
        print(f"r118_bench: {error}", file=sys.stderr)
        return 2
    except Interrupted as error:
        print(f"r118_bench: interrupted by {error}", file=sys.stderr)
        return 130
    finally:
        try:
            containers.remove()
        except (BenchError, subprocess.TimeoutExpired) as error:
            print(f"r118_bench: cleanup failed: {error}", file=sys.stderr)


if __name__ == "__main__":
    sys.exit(main())
