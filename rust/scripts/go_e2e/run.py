#!/usr/bin/env python3
"""Run the Go e2e suite (tests/golang) against the Rust `inngest dev` or `inngest start` server.

The Rust binary is built on the host and tests/golang is compiled once in a
golang container. Every top-level test then gets its own Valkey, SQLite
directory and server, so one test cannot leak state or a panic into another.
All containers of a test share the Valkey container's network namespace, which
has only loopback: the tests keep their hard-coded 127.0.0.1:8288 and no host
port is used.

Results go to <out>/results.tsv (one row per test) and <out>/files.tsv, logs to
<out>/logs. Test failures do not fail the harness unless --strict is given.
Exit status: 0 completed, 1 failures with --strict, 2 harness error, 130
interrupted.

Needs access to the Docker daemon and the two images below already pulled.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import pathlib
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
TESTS = REPO / "tests/golang"

GO_IMAGE = "golang:1.26"
VALKEY_IMAGE = "valkey/valkey:8.0.3"
CARGO_LOCK = "/tmp/inngest-rust-core-01-cargo.lock"
LABEL = "inngest.go_e2e"

# The server command line, with Go's `inngest dev` flag names.
SERVER_ARGS = [
    "dev", "--no-discovery", "--no-poll",
    "--redis-uri", "redis://127.0.0.1:6379",
    "--sqlite-dir", "/data",
]
# No signing key: the Rust server enforces auth whenever one is set.
SERVER_ENV = {"TEST_MODE": "true", "RUST_LOG": "info"}
# The golang job of .github/workflows/e2e.yml (SQLite, key queues off).
TEST_ENV = {
    "API_URL": "http://127.0.0.1:8288",
    "INNGEST_EVENT_KEY": "test",
    "INNGEST_SIGNING_KEY": "7468697320697320612074657374206b6579",
    "INNGEST_DEV": "http://127.0.0.1:8288",
    "TEST_MODE": "true",
    "DEBUG": "1",
    "TEST_DATABASE": "sqlite",
    "EXPERIMENTAL_KEY_QUEUES_ENABLE": "false",
}

SIGNALS = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)
TEST_FUNC = re.compile(r"^func (Test\w*)\(\w+ \*testing\.T\)", re.MULTILINE)


class HarnessError(Exception):
    """The harness could not run a test; says nothing about the test itself."""


class Interrupted(BaseException):
    pass


def interrupt(signum: int, _frame: object) -> None:
    raise Interrupted(signal.Signals(signum).name)


@contextlib.contextmanager
def signals_deferred():
    """Hold signals while a container is created or removed, so none is lost."""
    old = signal.pthread_sigmask(signal.SIG_BLOCK, SIGNALS)
    try:
        yield
    finally:
        signal.pthread_sigmask(signal.SIG_SETMASK, old)


def docker(*args: str, check: bool = True, timeout: float = 60) -> subprocess.CompletedProcess:
    # Own session: a terminal's Ctrl-C must reach only the harness, which then
    # removes the containers itself.
    proc = subprocess.run(["docker", *args], capture_output=True, text=True, errors="replace",
                          timeout=timeout, start_new_session=True)
    if check and proc.returncode != 0:
        raise HarnessError(f"docker {' '.join(args[:3])} failed: {proc.stderr.strip()}")
    return proc


class Containers:
    """The containers of one harness run, all named and labelled with its ID."""

    def __init__(self) -> None:
        self.run_id = f"go-e2e-{uuid.uuid4().hex[:10]}"
        self.names: list[str] = []

    def create(self, role: str, *args: str) -> str:
        name = f"{self.run_id}-{role}"
        with signals_deferred():
            self.names.append(name)
            docker("create", "--name", name, "--label", f"{LABEL}={self.run_id}", "--pull", "never", *args)
        return name

    def remove(self) -> None:
        if not self.names:
            return
        with signals_deferred():
            left = docker("ps", "-aq", "--filter", f"label={LABEL}={self.run_id}").stdout.split()
            if left:
                docker("rm", "-f", "-v", *left)
            self.names.clear()


def env_args(env: dict[str, str]) -> list[str]:
    return [arg for key, value in env.items() for arg in ("-e", f"{key}={value}")]


def user_args() -> list[str]:
    # Files written to the mounts stay owned by the caller.
    return ["--user", f"{os.getuid()}:{os.getgid()}", "-e", "HOME=/tmp"]


def preflight() -> None:
    if shutil.which("docker") is None:
        raise HarnessError("docker is not installed")
    proc = docker("version", "--format", "{{.Server.Version}}", check=False)
    if proc.returncode != 0:
        raise HarnessError(f"cannot reach the Docker daemon: {proc.stderr.strip()}\n"
                           "If you are in the docker group but this shell predates it, "
                           "run the harness through `sg docker -c '...'`.")
    for image in (GO_IMAGE, VALKEY_IMAGE):
        if docker("image", "inspect", image, check=False).returncode != 0:
            raise HarnessError(f"image {image} is not present; pull it first: docker pull {image}")


def build_server() -> pathlib.Path:
    cmd = ["flock", CARGO_LOCK, "cargo", "+1.94.0", "build", "--offline", "--bin", "inngest"]
    if subprocess.run(cmd, cwd=RUST_DIR).returncode != 0:
        raise HarnessError("cargo could not build the `inngest` binary (see above); "
                           "--binary runs a prebuilt one")
    target = pathlib.Path(os.environ.get("CARGO_TARGET_DIR") or RUST_DIR / "target")
    # A relative CARGO_TARGET_DIR is relative to cargo's working directory.
    return RUST_DIR / target / "debug/inngest"


def compile_tests(containers: Containers, bin_dir: pathlib.Path, gocache: pathlib.Path) -> None:
    script = ("go test -c -o /out/golang.test ./tests/golang\n"
              "go build -o /out/test2json cmd/test2json\n"
              "cd tests/golang\n"
              "/out/golang.test -test.list '^Test' > /out/tests.txt\n")
    env = {"GOFLAGS": "-mod=vendor -buildvcs=false", "GOPROXY": "off",
           "GOTOOLCHAIN": "local", "GOCACHE": "/gocache"}
    name = containers.create(
        "build", "--network", "none", *user_args(), *env_args(env),
        "-v", f"{REPO}:/src:ro", "-v", f"{bin_dir}:/out", "-v", f"{gocache}:/gocache",
        "-w", "/src", GO_IMAGE, "sh", "-ec", script)
    try:
        proc = docker("start", "-a", name, check=False, timeout=1800)
        if proc.returncode != 0:
            raise HarnessError(f"compiling tests/golang failed:\n{proc.stdout}{proc.stderr}")
    finally:
        containers.remove()


def discover(listing: str) -> list[tuple[str, str]]:
    """(file, test) pairs in source order, checked against the compiled binary."""
    compiled = {line for line in listing.splitlines() if re.fullmatch(r"Test\w*", line)}
    found = [(path.name, name) for path in sorted(TESTS.glob("*_test.go"))
             for name in TEST_FUNC.findall(path.read_text())]
    source = {name for _, name in found}
    if source != compiled:
        raise HarnessError(f"tests in the source and in the test binary differ: "
                           f"only source {sorted(source - compiled)}, only binary {sorted(compiled - source)}")
    return found


def select(tests: list[tuple[str, str]], only: list[re.Pattern]) -> list[tuple[str, str]]:
    if not only:
        return tests
    chosen = [(f, t) for f, t in tests if any(p.search(t) or p.search(f) for p in only)]
    if not chosen:
        raise HarnessError(f"--only {[p.pattern for p in only]} matches no test")
    return chosen


def wait_ready(name: str, probe: list[str], timeout: float = 30) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if docker("exec", name, *probe, check=False, timeout=10).returncode == 0:
            return
        if docker("inspect", "-f", "{{.State.Running}}", name).stdout.strip() != "true":
            break
        time.sleep(0.2)
    logs = docker("logs", "--tail", "20", name, check=False)
    raise HarnessError(f"{name} did not become ready:\n{logs.stdout}{logs.stderr}")


def parse_events(raw: str, test: str) -> tuple[str, str | None, float | None]:
    """test2json lines -> (plain log, the test's final action, its elapsed seconds)."""
    text, action, elapsed = [], None, None
    for line in raw.splitlines(keepends=True):
        try:
            event = json.loads(line)
            text.append(event.get("Output", ""))
        except (json.JSONDecodeError, AttributeError):
            text.append(line)
            continue
        if event.get("Test") == test and event.get("Action") in ("pass", "fail", "skip"):
            action, elapsed = event["Action"], event.get("Elapsed")
    return "".join(text), action, elapsed


def run_test(containers: Containers, out: pathlib.Path, test: str, timeout: int,
             direct_worker: bool, legacy_worker: bool, direct_start: bool,
             debug_api: bool, preserve_test_data: bool) -> tuple[str, float]:
    logs, bin_dir = out / "logs", out / "bin"
    data = out / "data" / test
    data.mkdir(parents=True)
    events = logs / f"{test}.go.json"
    server = None
    valkey = None
    status = None
    try:
        valkey = containers.create("valkey", "--network", "none", VALKEY_IMAGE,
                                   "valkey-server", "--save", "", "--appendonly", "no")
        docker("start", valkey)
        wait_ready(valkey, ["valkey-cli", "ping"])
        network = ["--network", f"container:{valkey}"]

        if direct_start:
            server_args = [
                "start", "--direct-worker", "--redis-uri", "redis://127.0.0.1:6379",
                "--sqlite-dir", "/data", "--signing-key", TEST_ENV["INNGEST_SIGNING_KEY"],
                "--event-key", TEST_ENV["INNGEST_EVENT_KEY"],
            ]
            server_env = dict(SERVER_ENV)
        else:
            server_args = list(SERVER_ARGS)
            if direct_worker:
                server_args.append("--direct-worker")
            elif legacy_worker:
                server_args.append("--legacy-worker")
            if preserve_test_data:
                # Dev normally uses an in-memory SQLite store, so there is no
                # SQL state to preserve unless this diagnostic mode opts in.
                server_args.append("--persist")
            server_env = dict(SERVER_ENV)
        if debug_api:
            server_env["DEBUG"] = "1"
        server = containers.create(
            "server", *network, *user_args(), *env_args(server_env),
            "-v", f"{bin_dir / 'inngest'}:/usr/local/bin/inngest:ro", "-v", f"{data}:/data",
            GO_IMAGE, "/usr/local/bin/inngest", *server_args)
        docker("start", server)
        wait_ready(server, ["curl", "-fsS", "-m", "2", "http://127.0.0.1:8288/health"])

        test_env = dict(TEST_ENV)
        if direct_start:
            # Cloud `start` keeps normal signing-key auth enabled. The Go test
            # package's test-only transport adds this key to requests aimed at
            # its fixed server URL, while preserving explicit credentials.
            test_env["INNGEST_TEST_SERVER_AUTH"] = TEST_ENV["INNGEST_SIGNING_KEY"]
        runner = containers.create(
            "test", *network, *user_args(), *env_args(test_env),
            "-v", f"{REPO}:/src:ro", "-v", f"{bin_dir}:/e2e:ro", "-w", "/src/tests/golang",
            GO_IMAGE, "/e2e/test2json", "-t", "-p", "golang", "/e2e/golang.test",
            "-test.v=test2json", "-test.run", f"^{test}$", "-test.count=1",
            f"-test.timeout={timeout}s")
        started = time.monotonic()
        code, hung = None, False
        with events.open("wb") as sink:
            try:
                # The grace period lets Go's own -test.timeout report first.
                code = subprocess.run(["docker", "start", "-a", runner], stdout=sink,
                                      stderr=subprocess.STDOUT, timeout=timeout + 30,
                                      start_new_session=True).returncode
            except subprocess.TimeoutExpired:
                hung = True
        wall = time.monotonic() - started

        raw = events.read_text(errors="replace")
        text, action, elapsed = parse_events(raw, test)
        (logs / f"{test}.go.log").write_text(text)
        # test2json reports "start" before it runs anything.
        if not hung and '"Action":"start"' not in raw:
            raise HarnessError(f"the test container for {test} did not run:\n{text}")
        if hung or "panic: test timed out after" in text:
            status = "TIMEOUT"
        elif code == 0 and action in ("pass", "skip"):
            status = action.upper()
        else:
            # Includes a panic outside the test goroutine, which reports no action.
            status = "FAIL"
        return status, wall if elapsed is None else elapsed
    finally:
        with signals_deferred():
            if preserve_test_data:
                # Stop the service before copying its SQLite directory so any
                # WAL contents are checkpointed and the snapshot is readable.
                if server is not None:
                    docker("stop", server, check=False)
                snapshot = out / "preserved" / test
                if snapshot.exists():
                    shutil.rmtree(snapshot)
                snapshot.parent.mkdir(parents=True, exist_ok=True)
                shutil.copytree(data, snapshot)
                if valkey is not None:
                    saved = docker("exec", valkey, "valkey-cli", "SAVE", check=False)
                    if saved.returncode == 0:
                        copied = docker(
                            "cp", f"{valkey}:/data/dump.rdb", str(snapshot / "valkey.dump.rdb"),
                            check=False,
                        )
                        if copied.returncode != 0:
                            print(f"could not preserve Valkey dump for {test}: {copied.stderr.strip()}",
                                  file=sys.stderr)
                    else:
                        print(f"could not save Valkey dump for {test}: {saved.stderr.strip()}",
                              file=sys.stderr)
            if server is not None:
                proc = docker("logs", server, check=False)
                (logs / f"{test}.server.log").write_text(proc.stdout + proc.stderr)
            containers.remove()
            if not preserve_test_data:
                shutil.rmtree(data, ignore_errors=True)


def summarize(out: pathlib.Path, results: list[tuple[str, str, str]],
              all_tests: list[tuple[str, str]]) -> bool:
    expected: dict[str, int] = {}
    for file, _ in all_tests:
        expected[file] = expected.get(file, 0) + 1
    files: dict[str, list[str]] = {}
    for file, _, status in results:
        files.setdefault(file, []).append(status)
    rows = ["file\tstatus\tpassed\tskipped\tran\ttotal"]
    passed = partial = 0
    for file, statuses in files.items():
        complete = len(statuses) == expected[file]
        if not all(s in ("PASS", "SKIP") for s in statuses):
            state = "FAIL"
        elif complete:
            state = "PASS"
            passed += 1
        else:
            state = "PARTIAL"
            partial += 1
        rows.append(f"{file}\t{state}\t{statuses.count('PASS')}"
                    f"\t{statuses.count('SKIP')}\t{len(statuses)}\t{expected[file]}")
    (out / "files.tsv").write_text("\n".join(rows) + "\n")

    statuses = [status for _, _, status in results]
    counts = ", ".join(f"{statuses.count(s)} {s}" for s in ("PASS", "FAIL", "SKIP", "TIMEOUT"))
    print(f"\n{len(statuses)} tests: {counts}\n{passed}/{len(files)} full files passed, "
          f"{partial} partial\nresults: {out}")
    return all(s in ("PASS", "SKIP") for s in statuses)


def positive(value: str) -> int:
    number = int(value)
    if number <= 0:
        raise argparse.ArgumentTypeError("must be a positive number of seconds")
    return number


def regex(value: str) -> re.Pattern:
    try:
        return re.compile(value)
    except re.error as error:
        raise argparse.ArgumentTypeError(f"invalid regex {value!r}: {error}") from error


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--only", action="append", default=[], type=regex, metavar="REGEX",
                    help="run tests whose name or file name matches (repeatable)")
    ap.add_argument("--strict", action="store_true", help="exit 1 if any test fails or times out")
    ap.add_argument("--binary", type=pathlib.Path, help="server binary to use instead of building one")
    mode = ap.add_mutually_exclusive_group()
    mode.add_argument("--direct-worker", action="store_true",
                      help="force direct mode for each Rust dev server")
    mode.add_argument("--legacy-worker", action="store_true",
                      help="force the legacy dispatcher for each Rust dev server")
    ap.add_argument("--direct-start", action="store_true",
                    help="run the Rust server with `start --direct-worker` and signed cloud keys")
    ap.add_argument("--debug-api", action="store_true",
                    help="start the dev-only gRPC debug API on the isolated Rust test server")
    ap.add_argument("--preserve-test-data", "--preserve-failed-data", dest="preserve_test_data",
                    action="store_true",
                    help="run dev with --persist and keep SQLite plus Valkey state under <out>/preserved")
    ap.add_argument("--out", type=pathlib.Path,
                    help="new or empty results directory (default: rust/target/go_e2e/<time>-<pid>)")
    ap.add_argument("--timeout", type=positive, default=300, help="seconds per test (default: 300)")
    args = ap.parse_args()
    if args.legacy_worker and args.direct_start:
        ap.error("--legacy-worker cannot be combined with --direct-start")

    for sig in SIGNALS:
        signal.signal(sig, interrupt)
    containers = Containers()
    try:
        preflight()
        work = RUST_DIR / "target/go_e2e"
        out = (args.out or work / f"{time.strftime('%Y%m%d-%H%M%S')}-{os.getpid()}").resolve()
        if out.exists() and any(out.iterdir()):
            raise HarnessError(f"--out {out} is not empty")
        bin_dir, gocache = out / "bin", work / "gocache"
        for path in (bin_dir, out / "logs", out / "data", gocache):
            path.mkdir(parents=True, exist_ok=True)

        binary = args.binary or build_server()
        if not binary.is_file():
            raise HarnessError(f"no server binary at {binary}")
        # A copy, so a rebuild during the run cannot swap the server under it.
        shutil.copy(binary, bin_dir / "inngest")
        (bin_dir / "inngest").chmod(0o755)

        print("compiling tests/golang", flush=True)
        compile_tests(containers, bin_dir, gocache)
        all_tests = discover((bin_dir / "tests.txt").read_text())
        tests = select(all_tests, args.only)

        results: list[tuple[str, str, str]] = []
        with (out / "results.tsv").open("w") as tsv:
            tsv.write("file\ttest\tstatus\tseconds\n")
            for number, (file, test) in enumerate(tests, 1):
                status, seconds = run_test(
                    containers, out, test, args.timeout, args.direct_worker,
                    args.legacy_worker, args.direct_start, args.debug_api,
                    args.preserve_test_data
                )
                tsv.write(f"{file}\t{test}\t{status}\t{seconds:.2f}\n")
                tsv.flush()
                print(f"[{number}/{len(tests)}] {status:7} {seconds:7.2f}s {file} {test}", flush=True)
                results.append((file, test, status))
        ok = summarize(out, results, all_tests)
        return 1 if args.strict and not ok else 0
    except (HarnessError, subprocess.TimeoutExpired) as error:
        print(f"go_e2e: {error}", file=sys.stderr)
        return 2
    except Interrupted as error:
        print(f"go_e2e: interrupted by {error}", file=sys.stderr)
        return 130
    finally:
        # Sweeps anything a failure left behind, by this run's label.
        try:
            containers.remove()
        except (HarnessError, subprocess.TimeoutExpired) as error:
            print(f"go_e2e: cleanup failed: {error}\nremove containers labelled "
                  f"{LABEL}={containers.run_id}", file=sys.stderr)


if __name__ == "__main__":
    sys.exit(main())
