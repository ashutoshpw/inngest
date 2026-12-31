#![cfg(unix)]

use std::{
    fs::{self, File},
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, ExitStatus, Stdio},
    thread,
    time::{Duration, Instant},
};

const EXIT_BUDGET: Duration = Duration::from_secs(2);
const IO_BUDGET: Duration = Duration::from_secs(10);

// Every failure path kills and reaps the real service, including assertion failures.
struct Service {
    child: Child,
    artifacts: PathBuf,
    stderr_hold: Option<std::os::unix::net::UnixStream>,
    stderr_prefix: usize,
}

impl Service {
    fn start(port: u16, sqlite: &Path, artifacts: PathBuf) -> Self {
        Self::start_with_hold(port, sqlite, artifacts, false)
    }

    fn start_with_hold(port: u16, sqlite: &Path, artifacts: PathBuf, hold: bool) -> Self {
        use std::os::{fd::OwnedFd, unix::net::UnixStream};
        let (stderr, stderr_hold, stderr_prefix) = if hold {
            let (mut writer, reader) = UnixStream::pair().unwrap();
            writer.set_nonblocking(true).unwrap();
            let mut prefix = 0;
            loop {
                match writer.write(&[b'x'; 4096]) {
                    Ok(size) => prefix += size,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
                    Err(error) => panic!("stderr fill failed: {error}"),
                }
            }
            writer.set_nonblocking(false).unwrap();
            reader.set_read_timeout(Some(IO_BUDGET)).unwrap();
            (File::from(OwnedFd::from(writer)), Some(reader), prefix)
        } else {
            (File::create(artifacts.join("stderr.log")).unwrap(), None, 0)
        };
        let binary = std::env::var_os("INNGEST_STARTUP_TEST_BINARY")
            .unwrap_or_else(|| env!("CARGO_BIN_EXE_inngest").into());
        let mut command = Command::new(binary);
        command
            .arg("start")
            .env_clear()
            .env("INGEST_LISTEN_ADDR", "127.0.0.1:0")
            .env("INGEST_SQLITE_PATH", sqlite)
            .env("INGEST_SIGNING_KEY", "0123456789abcdef")
            .env("INGEST_EVENT_KEYS", "startup-test-event-key")
            .env("INGEST_VALKEY_HOST", "127.0.0.1")
            .env("INGEST_VALKEY_PORT", port.to_string())
            .env("INGEST_VALKEY_USERNAME", "default")
            .env("INGEST_VALKEY_PASSWORD", "startup-test-password")
            .env("INGEST_VALKEY_CONNECT_TIMEOUT_MS", "60000")
            .env("INGEST_VALKEY_COMMAND_TIMEOUT_MS", "60000")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(stderr);
        fs::write(artifacts.join("command.txt"), format!("{command:?}\n")).unwrap();
        eprintln!("startup process artifacts: {}", artifacts.display());
        Self {
            child: command.spawn().unwrap(),
            artifacts,
            stderr_hold,
            stderr_prefix,
        }
    }

    fn signal(&self, signal: &str) {
        assert!(
            Command::new("kill")
                .args(["-s", signal, "--", &self.child.id().to_string()])
                .status()
                .unwrap()
                .success()
        );
    }

    fn wait(&mut self, budget: Duration) -> ExitStatus {
        let deadline = Instant::now() + budget;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                fs::write(self.artifacts.join("exit.txt"), format!("{status}\n")).unwrap();
                if let Some(mut stderr) = self.stderr_hold.take() {
                    let mut log = Vec::new();
                    stderr.read_to_end(&mut log).unwrap();
                    fs::write(self.artifacts.join("stderr.log"), log).unwrap();
                }
                return status;
            }
            assert!(
                Instant::now() < deadline,
                "startup shutdown exceeded {budget:?}; artifacts: {}",
                self.artifacts.display()
            );
            thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
        }
        let _ = self.child.wait();
    }
}

fn accept(listener: &TcpListener, service: &mut Service) -> BufReader<TcpStream> {
    listener.set_nonblocking(true).unwrap();
    let deadline = Instant::now() + IO_BUDGET;
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                stream.set_read_timeout(Some(IO_BUDGET)).unwrap();
                stream.set_write_timeout(Some(IO_BUDGET)).unwrap();
                return BufReader::new(stream);
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                assert!(
                    service.child.try_wait().unwrap().is_none(),
                    "service exited before AUTH"
                );
                assert!(Instant::now() < deadline, "service did not connect");
                thread::sleep(Duration::from_millis(10));
            }
            Err(error) => panic!("accept failed: {error}"),
        }
    }
}

fn line(peer: &mut BufReader<TcpStream>) -> String {
    let mut value = String::new();
    assert!(
        peer.read_line(&mut value).unwrap() > 0,
        "unexpected peer EOF"
    );
    assert!(value.ends_with("\r\n"));
    value.truncate(value.len() - 2);
    value
}

fn command(peer: &mut BufReader<TcpStream>) -> Vec<String> {
    let count = line(peer)
        .strip_prefix('*')
        .unwrap()
        .parse::<usize>()
        .unwrap();
    (0..count)
        .map(|_| {
            let size = line(peer)
                .strip_prefix('$')
                .unwrap()
                .parse::<usize>()
                .unwrap();
            let mut bytes = vec![0; size + 2];
            peer.read_exact(&mut bytes).unwrap();
            assert_eq!(&bytes[size..], b"\r\n");
            String::from_utf8(bytes[..size].to_vec()).unwrap()
        })
        .collect()
}

fn stall(peer: &mut BufReader<TcpStream>, at: &str) {
    loop {
        let request = command(peer);
        match request[0].as_str() {
            "AUTH" => assert_eq!(request, ["AUTH", "default", "startup-test-password"]),
            "PING" | "CLIENT" => {}
            other => panic!("unexpected RESP command: {other}"),
        }
        if request[0] == at {
            return;
        }
        peer.get_mut().write_all(b"+OK\r\n").unwrap();
    }
}

fn startup_command(peer: &mut BufReader<TcpStream>, authenticated: &mut bool) -> Vec<String> {
    loop {
        let request = command(peer);
        match request[0].as_str() {
            "AUTH" => {
                assert!(!*authenticated, "startup must authenticate once");
                assert_eq!(request, ["AUTH", "default", "startup-test-password"]);
                *authenticated = true;
                peer.get_mut().write_all(b"+OK\r\n").unwrap();
            }
            "CLIENT" => {
                assert!(*authenticated, "CLIENT setup must follow AUTH");
                peer.get_mut().write_all(b"+OK\r\n").unwrap();
            }
            other => {
                assert!(*authenticated, "{other} must follow AUTH");
                return request;
            }
        }
    }
}

fn standalone_primary(peer: &mut BufReader<TcpStream>) {
    let mut authenticated = false;

    assert_eq!(startup_command(peer, &mut authenticated), ["PING"]);
    peer.get_mut().write_all(b"+PONG\r\n").unwrap();

    assert_eq!(
        startup_command(peer, &mut authenticated),
        ["INFO", "cluster"]
    );
    peer.get_mut()
        .write_all(b"$17\r\ncluster_enabled:0\r\n")
        .unwrap();

    assert_eq!(startup_command(peer, &mut authenticated), ["ROLE"]);
    peer.get_mut()
        .write_all(b"*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n")
        .unwrap();

    assert_eq!(startup_command(peer, &mut authenticated), ["PING"]);
    peer.get_mut().write_all(b"+PONG\r\n").unwrap();
}

fn assert_eof(peer: &mut BufReader<TcpStream>) {
    peer.get_ref().set_read_timeout(Some(EXIT_BUDGET)).unwrap();
    assert_eq!(peer.read(&mut [0]).unwrap(), 0, "startup socket must close");
}

fn stalled_dependency(signal: &str, at: &str) {
    let artifacts = tempfile::Builder::new()
        .prefix("inngest-startup-shutdown-")
        .tempdir()
        .unwrap()
        .keep();
    let sqlite = artifacts.join("fresh.sqlite");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut service = Service::start(listener.local_addr().unwrap().port(), &sqlite, artifacts);
    let mut peer = accept(&listener, &mut service);
    stall(&mut peer, at);
    assert!(
        !sqlite.exists(),
        "SQLite must follow authenticated startup PING"
    );
    service.signal(signal);
    let status = service.wait(EXIT_BUDGET);
    assert!(
        status.success(),
        "accepted {signal} must exit cleanly, got {status}"
    );
    assert_eof(&mut peer);
    assert!(
        !sqlite.exists(),
        "cancelled dependency startup must not touch SQLite"
    );
    assert_eq!(
        listener.accept().unwrap_err().kind(),
        std::io::ErrorKind::WouldBlock
    );
}

#[test]
fn sigterm_interrupts_stalled_auth() {
    stalled_dependency("TERM", "AUTH");
}

#[test]
fn sigint_interrupts_stalled_auth() {
    stalled_dependency("INT", "AUTH");
}

#[test]
fn sigterm_interrupts_stalled_startup_ping() {
    stalled_dependency("TERM", "PING");
}

#[test]
fn sigint_interrupts_stalled_startup_ping() {
    stalled_dependency("INT", "PING");
}

// /proc provides an independent acknowledgement that the child has reached SQLite
// connection setup before cancellation, rather than signalling during Valkey startup.
#[cfg(target_os = "linux")]
#[test]
fn sigterm_during_sqlite_open_does_not_race_existing_owner() {
    sqlite_open_shutdown(false);
}

#[cfg(all(target_os = "linux", target_arch = "x86_64"))]
#[test]
fn original_stop_cutoff_survives_late_sqlite_cleanup() {
    sqlite_open_shutdown(true);
}

#[cfg(target_os = "linux")]
fn sqlite_open_shutdown(hold_past_cutoff: bool) {
    use sqlx::{Connection, SqliteConnection, sqlite::SqliteConnectOptions};

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let artifacts = tempfile::Builder::new()
        .prefix("inngest-startup-sqlite-")
        .tempdir()
        .unwrap()
        .keep();
    let sqlite = artifacts.join("owned.sqlite");
    let options = SqliteConnectOptions::new()
        .filename(&sqlite)
        .create_if_missing(true);
    let mut owner = runtime
        .block_on(SqliteConnection::connect_with(&options))
        .unwrap();
    runtime
        .block_on(sqlx::query("BEGIN EXCLUSIVE").execute(&mut owner))
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut service = Service::start_with_hold(
        listener.local_addr().unwrap().port(),
        &sqlite,
        artifacts,
        hold_past_cutoff,
    );
    let mut peer = accept(&listener, &mut service);
    standalone_primary(&mut peer);

    let deadline = Instant::now() + IO_BUDGET;
    let descriptors = format!("/proc/{}/fd", service.child.id());
    loop {
        let opened = fs::read_dir(&descriptors)
            .unwrap()
            .filter_map(Result::ok)
            .any(|entry| fs::read_link(entry.path()).is_ok_and(|path| path == sqlite));
        if opened {
            break;
        }
        assert!(
            service.child.try_wait().unwrap().is_none(),
            "service exited before SQLite open"
        );
        assert!(Instant::now() < deadline, "service did not open SQLite");
        thread::sleep(Duration::from_millis(10));
    }
    let signal_at = Instant::now();
    service.signal("TERM");
    if hold_past_cutoff {
        use std::os::unix::fs::FileExt;
        let deadline = Instant::now() + Duration::from_secs(2);
        let syscall_path = format!("/proc/{}/syscall", service.child.id());
        let memory = File::open(format!("/proc/{}/mem", service.child.id())).unwrap();
        let (observed_syscall, observed_message) = loop {
            let syscall = fs::read_to_string(&syscall_path).unwrap();
            let fields: Vec<_> = syscall.split_whitespace().collect();
            if fields.len() >= 4 && fields[0] == "1" && fields[1] == "0x2" {
                let address = u64::from_str_radix(fields[2].trim_start_matches("0x"), 16).unwrap();
                let size = usize::from_str_radix(fields[3].trim_start_matches("0x"), 16).unwrap();
                assert!(size <= 4096);
                let mut message = vec![0; size];
                memory.read_exact_at(&mut message, address).unwrap();
                let message = String::from_utf8(message).unwrap();
                assert!(
                    message.contains("shutdown started (30s budget)"),
                    "wrong production write: {message}"
                );
                break (syscall, message);
            }
            assert!(
                service.child.try_wait().unwrap().is_none(),
                "exited before first-stop write"
            );
            assert!(
                Instant::now() < deadline,
                "real first-stop write hold was not reached"
            );
            thread::sleep(Duration::from_millis(1));
        };
        let latch_seen = Instant::now();
        eprintln!(
            "O1 REACHED SQLite FD / actual first-stop write BEFORE cleanup: signal-to-observation {:?}; syscall {observed_syscall:?}; message {observed_message:?}; artifacts {}",
            latch_seen.duration_since(signal_at),
            service.artifacts.display()
        );
        fs::write(
            service.artifacts.join("hold.txt"),
            format!(
                "signal-to-observation={:?}\nsyscall={observed_syscall}message={observed_message}",
                latch_seen.duration_since(signal_at)
            ),
        )
        .unwrap();
        thread::sleep(Duration::from_secs(31));
        assert!(latch_seen.elapsed() > Duration::from_secs(30));
        assert!(service.child.try_wait().unwrap().is_none());
        // Drain only bytes written by the harness. Production's own log and cleanup
        // run normally afterwards, while the external SQLite owner is still live.
        let mut prefix = vec![0; service.stderr_prefix];
        service
            .stderr_hold
            .as_mut()
            .unwrap()
            .read_exact(&mut prefix)
            .unwrap();
        assert!(prefix.iter().all(|byte| *byte == b'x'));
        eprintln!(
            "O1 REACHED resumed beyond original cutoff: elapsed {:?}",
            signal_at.elapsed()
        );
    }
    // SQLite's existing five-second busy timeout may finish before its worker
    // acknowledges closure. It must fit within the signal-triggered cleanup budget.
    let status = service.wait(Duration::from_secs(8));
    eprintln!(
        "O1 completion before harness cleanup: elapsed {:?}, status {status}",
        signal_at.elapsed()
    );
    if hold_past_cutoff {
        assert!(
            !status.success(),
            "original-stop cutoff must reject late Ready cleanup: {status}"
        );
        assert!(
            fs::read_to_string(service.artifacts.join("stderr.log"))
                .unwrap()
                .contains("ShutdownIncomplete")
        );
    } else {
        assert!(
            status.success(),
            "SQLite startup cancellation must exit cleanly: {status}"
        );
    }
    assert_eof(&mut peer);
    let tables: i64 = runtime
        .block_on(
            sqlx::query_scalar("SELECT COUNT(*) FROM sqlite_master WHERE type = 'table'")
                .fetch_one(&mut owner),
        )
        .unwrap();
    assert_eq!(
        tables, 0,
        "cancelled startup must not migrate through the owner's lock"
    );
    runtime
        .block_on(sqlx::query("COMMIT").execute(&mut owner))
        .unwrap();
    runtime.block_on(owner.close()).unwrap();

    // Reopen after the owner releases its lock: no detached initialization may
    // race a subsequent Go/SQLite owner or leave a partially recorded migration.
    let mut check = runtime
        .block_on(SqliteConnection::connect_with(&options))
        .unwrap();
    let integrity: String = runtime
        .block_on(sqlx::query_scalar("PRAGMA integrity_check").fetch_one(&mut check))
        .unwrap();
    assert_eq!(integrity, "ok");
    let tables: i64 = runtime
        .block_on(
            sqlx::query_scalar("SELECT COUNT(*) FROM sqlite_master WHERE type = 'table'")
                .fetch_one(&mut check),
        )
        .unwrap();
    assert_eq!(
        tables, 0,
        "cancelled startup must leave both migration ledgers absent"
    );
    runtime.block_on(check.close()).unwrap();
}
