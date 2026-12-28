// Shared actual SQLite/Valkey/RESP/process fixtures. Different owner binaries
// use subsets; no production test switches or proof constructors live here.
#![allow(dead_code)]
use inngest_service::{
    AppState, Config, ValkeyConfig,
    schedule_dispatch::{
        PrepareResult, PreparedDispatch,
        effect_dispatch::{EffectDispatcher, ObservedOwner, OperationDispatchResult},
        prepare_next,
    },
};
use native_step_state::{
    RunIdentity,
    schedule::{
        ScheduleClient, ScheduleEvent, ScheduleFunction, ScheduleSourceV1, ScheduleStoreConfig,
    },
};
use serde_json::json;
use sqlx::{
    SqlitePool,
    sqlite::{SqliteConnectOptions, SqlitePoolOptions},
};
use std::{
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant},
};
pub struct Store {
    pub child: Child,
    pub _dir: tempfile::TempDir,
    pub config: ScheduleStoreConfig,
}
impl Drop for Store {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
impl Store {
    pub async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let config = ScheduleStoreConfig {
            address,
            username: None,
            password: uuid::Uuid::new_v4().to_string(),
            uri: None,
        };
        let binary = std::env::var_os("NATIVE_SCHEDULE_VALKEY")
            .map(PathBuf::from)
            .unwrap_or_else(|| {
                PathBuf::from("/home/ashutosh/.cache/valkey-8.0.11/source/src/valkey-server")
            });
        let child = Command::new(binary)
            .args([
                "--bind",
                "127.0.0.1",
                "--port",
                &address.port().to_string(),
                "--requirepass",
                &config.password,
                "--appendonly",
                "yes",
                "--appendfsync",
                "always",
                "--save",
                "",
                "--dir",
                dir.path().to_str().unwrap(),
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let store = Self {
            child,
            _dir: dir,
            config,
        };
        let end = Instant::now() + Duration::from_secs(5);
        loop {
            if ScheduleClient::connect(&store.config).await.is_ok() {
                return store;
            }
            assert!(Instant::now() < end);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
    pub async fn connection(&self) -> redis::aio::MultiplexedConnection {
        redis::Client::open(format!(
            "redis://:{}@{}/",
            self.config.password, self.config.address
        ))
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap()
    }
}
pub struct Database {
    pub _dir: tempfile::TempDir,
    pub path: PathBuf,
    pub pool: SqlitePool,
}
impl Database {
    pub async fn open(store: &Store) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.sqlite");
        let state = AppState::open(&Config {
            listen_addr: "127.0.0.1:0".parse().unwrap(),
            server_kind: inngest_service::ServerKind::Cloud,
            sqlite_path: path.clone(),
            signing_key: "signkey-test-dispatch".into(),
            event_keys: vec!["events".into()],
            valkey: ValkeyConfig {
                host: "127.0.0.1".into(),
                port: store.config.address.port(),
                username: None,
                password: store.config.password.clone(),
                connect_timeout: Duration::from_millis(500),
                command_timeout: Duration::from_millis(500),
                uri: None,
            },
        })
        .await
        .unwrap();
        state.close().await;
        let pool = SqlitePoolOptions::new()
            .max_connections(3)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(&path)
                    .busy_timeout(Duration::from_millis(200)),
            )
            .await
            .unwrap();
        Self {
            _dir: dir,
            path,
            pool,
        }
    }
    pub async fn seed(&self, store: &Store, dedupe: &str) -> i64 {
        let mut client = ScheduleClient::connect(&store.config).await.unwrap();
        let now = client.server_time_ms().await.unwrap();
        let mut source = source(now);
        if dedupe == "lineage_nil_tenants" {
            let nil = "00000000-0000-0000-0000-000000000000";
            source.identity.account_id = nil.into();
            source.identity.env_id = nil.into();
            source.identity.app_id = nil.into();
        }
        if dedupe == "unrelated" {
            source.identity.run_id = "01JQDAE4RQF8MBCR55T5AK4KXV".into();
            source.internal_event_id = "01JQDAE4RQF8MBCR55T5AK4KXW".into();
        }
        let run = ulid(&source.identity.run_id);
        let event = ulid(&source.internal_event_id);
        sqlx::query("INSERT INTO function_runs(run_id,function_id,function_version,event_id,workspace_id) VALUES (?,?,?,?,?)").bind(run.as_slice()).bind(&source.identity.function_id).bind(1).bind(event.as_slice()).bind(&source.identity.env_id).execute(&self.pool).await.unwrap();
        sqlx::query("INSERT INTO native_run_status(run_id,function_id,event_internal_id,status) VALUES (?,?,?,'queued') ON CONFLICT DO NOTHING").bind(run.as_slice()).bind(&source.identity.function_id).bind(event.as_slice()).execute(&self.pool).await.unwrap();
        sqlx::query("INSERT INTO events(internal_id,event_id,event_name,event_data,event_user,event_v,event_ts) VALUES (?,?,?,?,?,?,strftime('%Y-%m-%dT%H:%M:%fZ', ? / 1000.0,'unixepoch'))")
            .bind(event.as_slice()).bind(&source.event.id).bind(&source.event.name).bind(source.event.data.to_string()).bind(source.event.user.to_string()).bind(&source.event.v).bind(source.event.ts).execute(&self.pool).await.unwrap();
        sqlx::query("INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload) VALUES (?,?,?,'schedule_run',?)").bind(&source.identity.account_id).bind(&source.identity.env_id).bind(format!("schedule:{}", source.identity.run_id)).bind(String::from_utf8(source.to_bytes().unwrap()).unwrap()).execute(&self.pool).await.unwrap().last_insert_rowid()
    }
    pub async fn prepared(&self, store: &Store) -> Box<PreparedDispatch> {
        let mut client = ScheduleClient::connect(&store.config).await.unwrap();
        match prepare_next(&self.pool, &mut client).await.unwrap() {
            PrepareResult::Ready(r) => r,
            _ => panic!("preparation not ready"),
        }
    }
    pub async fn dispatcher(&self, config: &ScheduleStoreConfig) -> EffectDispatcher {
        EffectDispatcher::connect(self.pool.clone(), config)
            .await
            .unwrap()
    }
}
pub fn source(now: i64) -> ScheduleSourceV1 {
    ScheduleSourceV1 {
        v: 1,
        identity: RunIdentity {
            run_id: "01JQDAE4RQF8MBCR55T5AK4KXS".into(),
            function_id: "10000000-0000-4000-8000-000000000001".into(),
            account_id: "10000000-0000-4000-8000-000000000002".into(),
            env_id: "10000000-0000-4000-8000-000000000003".into(),
            app_id: "10000000-0000-4000-8000-000000000004".into(),
        },
        internal_event_id: "01JQDAE4RQF8MBCR55T5AK4KXT".into(),
        function: ScheduleFunction {
            version: 1,
            name: "dispatch".into(),
            slug: "dispatch".into(),
            step_id: "step".into(),
            step_name: "step".into(),
            step_uri: "http://localhost:3000/serve".into(),
            retries: 0,
            priority_factor: None,
        },
        event: ScheduleEvent {
            id: "event".into(),
            name: "dispatch/event".into(),
            data: json!({}),
            ts: now,
            v: None,
            user: json!({}),
            meta: None,
        },
        constraints: None,
        received_at_ms: now,
        scheduled_at_ms: now,
        batch: None,
    }
}
pub fn ulid(s: &str) -> [u8; 16] {
    let alphabet = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    s.bytes()
        .fold(0u128, |n, c| {
            n * 32 + alphabet.iter().position(|v| *v == c).unwrap() as u128
        })
        .to_be_bytes()
}
pub struct Proxy {
    pub address: SocketAddr,
    pub stop: Arc<AtomicBool>,
    pub reached: Arc<AtomicBool>,
    pub after_prepare_time: Arc<AtomicBool>,
    pub release: Arc<AtomicBool>,
    pub captured: Arc<Mutex<Option<Vec<Vec<u8>>>>>,
    listener: Option<thread::JoinHandle<()>>,
}
impl Drop for Proxy {
    fn drop(&mut self) {
        self.release.store(true, Ordering::SeqCst);
        self.stop.store(true, Ordering::SeqCst);
        if let Some(h) = self.listener.take() {
            h.join().unwrap();
        }
    }
}
fn line(stream: &mut TcpStream) -> std::io::Result<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        let mut b = [0];
        stream.read_exact(&mut b)?;
        out.push(b[0]);
        if out.ends_with(b"\r\n") {
            return Ok(out);
        }
        if out.len() > 1024 {
            return Err(std::io::ErrorKind::InvalidData.into());
        }
    }
}
pub fn frame(stream: &mut TcpStream) -> std::io::Result<Vec<u8>> {
    let head = line(stream)?;
    let mut out = head.clone();
    if head[0] == b'$' {
        let n = std::str::from_utf8(&head[1..head.len() - 2])
            .unwrap()
            .parse::<i64>()
            .unwrap();
        if n >= 0 {
            assert!(n <= 2_097_152);
            let mut data = vec![0; n as usize + 2];
            stream.read_exact(&mut data)?;
            out.extend(data);
        }
    }
    if head[0] == b'*' {
        let n = std::str::from_utf8(&head[1..head.len() - 2])
            .unwrap()
            .parse::<i64>()
            .unwrap();
        assert!(n <= 64);
        for _ in 0..n {
            out.extend(frame(stream)?);
        }
    }
    Ok(out)
}
pub fn command(raw: &[u8]) -> Vec<Vec<u8>> {
    let mut pos = raw.iter().position(|b| *b == b'\n').unwrap() + 1;
    let mut args = Vec::new();
    while pos < raw.len() {
        assert_eq!(raw[pos], b'$');
        let end = pos + raw[pos..].iter().position(|b| *b == b'\n').unwrap();
        let n = std::str::from_utf8(&raw[pos + 1..end - 1])
            .unwrap()
            .parse::<usize>()
            .unwrap();
        pos = end + 1;
        args.push(raw[pos..pos + n].to_vec());
        pos += n + 2;
    }
    args
}
pub fn encode(args: &[Vec<u8>]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for a in args {
        out.extend(format!("${}\r\n", a.len()).as_bytes());
        out.extend(a);
        out.extend(b"\r\n");
    }
    out
}
impl Proxy {
    pub fn start(upstream: SocketAddr, mode: &'static str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let reached = Arc::new(AtomicBool::new(false));
        let release = Arc::new(AtomicBool::new(false));
        let after_prepare_time = Arc::new(AtomicBool::new(false));
        let time_observed = after_prepare_time.clone();
        let captured = Arc::new(Mutex::new(None));
        let fired = Arc::new(AtomicBool::new(false));
        let (s, r, l, c) = (
            stop.clone(),
            reached.clone(),
            release.clone(),
            captured.clone(),
        );
        let handle = thread::spawn(move || {
            let mut handlers = Vec::new();
            while !s.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((mut down, _)) => {
                        let (r, l, c, f, s, time_observed) = (
                            r.clone(),
                            l.clone(),
                            c.clone(),
                            fired.clone(),
                            s.clone(),
                            time_observed.clone(),
                        );
                        handlers.push(thread::spawn(move || {
                            down.set_read_timeout(Some(Duration::from_millis(200))).unwrap();
                            let mut up = TcpStream::connect(upstream).unwrap();
                            up.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
                            let mut fail_time = false;
                            while !s.load(Ordering::SeqCst) {
                                let raw = match frame(&mut down) {
                                    Ok(v) => v,
                                    Err(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => continue,
                                    Err(_) => break,
                                };
                                let mut args = command(&raw);
                                if fail_time && args[0] == b"TIME" { break; }
                                let eval = args[0] == b"EVAL";
                                let inspect = args[0] == b"EVAL_RO";
                                let ownership = (eval || inspect) && (args[2] == b"13" || args[2] == b"31" || args[2] == b"37");
                                let kind = if ownership {
                                    let keys = std::str::from_utf8(&args[2]).unwrap().parse::<usize>().unwrap();
                                    serde_json::from_slice::<serde_json::Value>(&args[3 + keys]).unwrap()["kind"].as_str().unwrap().to_owned()
                                } else { String::new() };
                                let target = if mode.starts_with("b_") || mode.starts_with("c_") || mode.starts_with("t_") {
                                    let kind_matches = if mode.starts_with("t_") { if mode.contains("terminal") { kind == "terminal_intent" } else { kind == "finalize_cleanup" } } else if mode.starts_with("c_") { kind == "continue" }
                                        else if mode.contains("started") || mode.contains("mark") { kind == "mark_started" }
                                        else if mode.contains("renew") { kind == "renew" }
                                        else if mode.contains("scavenge") { kind == "scavenge" } else { true };
                                    ownership && kind_matches && if mode == "t_cleanup_before_journal" || mode == "b_arm_pause" || mode == "c_arm_pause" { inspect && args.last().unwrap() == b"prepare" } else if mode == "b_inspect_reply" { inspect && args.last().unwrap() == b"inspect" } else { eval }
                                } else { (eval && mode != "inspect_reply") || (inspect && mode == "inspect_reply") };
                                let fault = target && !f.swap(true, Ordering::SeqCst);
                                if fault {
                                    *c.lock().unwrap() = Some(args.clone());
                                    r.store(true, Ordering::SeqCst);
                                    if mode.contains("delay") {
                                        while !l.load(Ordering::SeqCst) && !s.load(Ordering::SeqCst) { thread::sleep(Duration::from_millis(5)); }
                                        break;
                                    }
                                    if mode == "t_cleanup_before_journal" || mode == "t_cleanup_before_send" || mode.contains("partial") || matches!(mode, "b_pause" | "b_pause_mark" | "b_arm_pause" | "b_pause_renew" | "c_pause" | "c_arm_pause") {
                                        while !l.load(Ordering::SeqCst) && !s.load(Ordering::SeqCst) { thread::sleep(Duration::from_millis(5)); }
                                    }
                                    let needle = match mode {
                                        "partial_metadata" => Some("for _,n in ipairs(names) do redis.call('HSET',KEYS[4],n,m[n]) end"),
                                        "partial_queue" => Some("redis.call('HSET',q(1),itemid,a[1])"),
                                        "b_partial_item" => Some("redis.call('HSET',KEYS[2],itemid,newraw)"),
                                        "b_partial_ready" => Some("redis.call('ZREM',KEYS[4],itemid)"),
                                        "b_partial_scav" => Some("redis.call('ZADD',KEYS[5],nextscav,fn)"),
                                        "b_partial_started" => Some("redis.call('HSET',KEYS[13],'sat',decimal(started))"),
                                        "b_partial_scavenge" => Some("redis.call('ZREM',KEYS[6],itemid)"),
                                        "t_cleanup_partial_delete" => Some("redis.call('DEL',unpack(plan.state_keys))"),
                                        "t_cleanup_partial_dequeue" => Some("owned_dequeue_write(plan,w,22)"),
                                        "c_partial_output" => Some("redis.call('HSET',KEYS[14],c.opcode_id,e.semantic.saved_output)"),
                                        "c_partial_successor" => Some("redis.call('HSET',KEYS[2],c.successor_id,plan.raw)"),
                                        _ => None,
                                    };
                                    if let Some(needle) = needle {
                                        let script = String::from_utf8(args[1].clone()).unwrap();
                                        assert!(script.contains(needle));
                                        args[1] = script.replacen(needle, &format!("{needle}\nerror('injected partial effect')"), 1).into_bytes();
                                    }
                                    if let Some(code) = mode.strip_prefix("b_negative_") {
                                        let code = if code == "time_failed" { fail_time = true; "STALE" } else { code };
                                        let script = String::from_utf8(args[1].clone()).unwrap();
                                        let needle = "-- FIRST WRITE.";
                                        assert!(script.contains(needle));
                                        // Authenticated real server returns a fault-injected prewrite
                                        // protocol class after normal catalog/prestate validation.
                                        args[1] = script.replacen(needle, &format!("if true then return reply('{code}') end\n{needle}"), 1).into_bytes();
                                    }
                                    if let Some(code) = mode.strip_prefix("c_negative_") {
                                        let script = String::from_utf8(args[1].clone()).unwrap();
                                        let needle = "if kind=='continue' then\n  local plan=continue_plan";
                                        assert!(script.contains(needle));
                                        args[1] = script.replacen(needle, &format!("if kind=='continue' and mode=='apply' then return reply('{code}') end\n{needle}"), 1).into_bytes();
                                    }
                                }
                                if up.write_all(&encode(&args)).is_err() { break; }
                                let reply = match frame(&mut up) { Ok(r) => r, Err(_) => break };
                                if fault && mode.ends_with("after_apply") {
                                    time_observed.store(true, Ordering::SeqCst);
                                    while !l.load(Ordering::SeqCst) && !s.load(Ordering::SeqCst) { thread::sleep(Duration::from_millis(2)); }
                                }
                                if fault && matches!(mode, "t_terminal_lost_ack" | "t_cleanup_lost_ack" | "lost_ack" | "b_lost_ack" | "b_renew_lost_ack" | "b_started_lost_ack" | "c_lost_ack") { break; }
                                let reply = if fault && matches!(mode, "inspect_reply" | "invalid_reply" | "b_inspect_reply" | "b_invalid_reply") {
                                    b"*1\r\n$7\r\nINVALID\r\n".to_vec()
                                } else { reply };
                                if down.write_all(&reply).is_err() { break; }
                                if (mode == "b_arm_pause" || mode == "c_arm_pause") && args[0] == b"TIME" && f.load(Ordering::SeqCst) { time_observed.store(true, Ordering::SeqCst); }
                            }
                        }));
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5))
                    }
                    Err(e) => panic!("{e}"),
                }
            }
            for handler in handlers {
                handler.join().unwrap();
            }
        });
        Self {
            address,
            stop,
            reached,
            after_prepare_time,
            release,
            captured,
            listener: Some(handle),
        }
    }
    pub fn config(&self, store: &Store) -> ScheduleStoreConfig {
        ScheduleStoreConfig {
            address: self.address,
            username: None,
            password: store.config.password.clone(),
            uri: None,
        }
    }
    pub async fn wait_reached(&self) {
        let end = Instant::now() + Duration::from_secs(10);
        while !self.reached.load(Ordering::SeqCst) {
            assert!(Instant::now() < end, "proxy never reached EVAL");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}
pub struct Process {
    pub child: Child,
    pub result: PathBuf,
}
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
impl Process {
    pub fn start_sdk(
        db: &Database,
        config: &ScheduleStoreConfig,
        key_path: &std::path::Path,
    ) -> Self {
        let result = db
            ._dir
            .path()
            .join(format!("{}.result", uuid::Uuid::new_v4()));
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "dispatcher_process_child", "--nocapture"])
            .env("DISPATCH_CHILD_DB", &db.path)
            .env("DISPATCH_CHILD_ADDRESS", config.address.to_string())
            .env("DISPATCH_CHILD_PASSWORD", &config.password)
            .env("DISPATCH_CHILD_ACTION", "continue")
            .env("DISPATCH_CHILD_SDK_KEY", key_path)
            .env("DISPATCH_CHILD_RESULT", &result)
            .env("DISPATCH_CHILD_HOLD", "yes")
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        Self { child, result }
    }
    pub fn start(db: &Database, config: &ScheduleStoreConfig, action: &str, hold: bool) -> Self {
        let result = db
            ._dir
            .path()
            .join(format!("{}.result", uuid::Uuid::new_v4()));
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "dispatcher_process_child", "--nocapture"])
            .env("DISPATCH_CHILD_DB", &db.path)
            .env("DISPATCH_CHILD_ADDRESS", config.address.to_string())
            .env("DISPATCH_CHILD_PASSWORD", &config.password)
            .env("DISPATCH_CHILD_ACTION", action)
            .env("DISPATCH_CHILD_RESULT", &result)
            .env("DISPATCH_CHILD_HOLD", if hold { "yes" } else { "no" })
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        Self { child, result }
    }
    pub async fn result(&mut self) -> String {
        let end = Instant::now() + Duration::from_secs(12);
        loop {
            if let Ok(s) = std::fs::read_to_string(&self.result) {
                return s;
            }
            assert!(
                self.child.try_wait().unwrap().is_none(),
                "child exited before result"
            );
            assert!(
                Instant::now() < end,
                "child exceeded bounded proof deadline"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}
pub fn process_child() {
    let Some(path) = std::env::var_os("DISPATCH_CHILD_DB") else {
        return;
    };
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let config = ScheduleStoreConfig {
            address: std::env::var("DISPATCH_CHILD_ADDRESS")
                .unwrap()
                .parse()
                .unwrap(),
            username: None,
            password: std::env::var("DISPATCH_CHILD_PASSWORD").unwrap(),
            uri: None,
        };
        let pool = SqlitePoolOptions::new()
            .max_connections(2)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(path)
                    .busy_timeout(Duration::from_secs(5)),
            )
            .await
            .unwrap();
        let dispatcher = EffectDispatcher::connect(pool.clone(), &config)
            .await
            .unwrap();
        let result = match std::env::var("DISPATCH_CHILD_ACTION").unwrap().as_str() {
            "admit" => format!(
                "{:?}",
                dispatcher.admit_execution().await.map(|v| v.is_some())
            ),
            "claim" => format!("{:?}", dispatcher.claim_next().await),
            "mark" | "renew" => {
                let owner = confirmed_owner(dispatcher.claim_next().await.unwrap());
                if std::env::var("DISPATCH_CHILD_ACTION").unwrap() == "mark" {
                    format!("{:?}", dispatcher.mark_started(&owner).await)
                } else {
                    format!("{:?}", dispatcher.renew(&owner).await)
                }
            }
            "scavenge" => format!("{:?}", dispatcher.scavenge_next().await),
            "recover" => format!("{:?}", dispatcher.recover_operation().await),
            "continue" => {
                use inngest_service::schedule_dispatch::effect_dispatch::SdkExecutionConfig;
                use sdk_transport::sdk_http::AddressPolicy;
                let owner = confirmed_owner(dispatcher.claim_next().await.unwrap());
                let key =
                    std::fs::read(std::env::var_os("DISPATCH_CHILD_SDK_KEY").unwrap()).unwrap();
                let sdk = SdkExecutionConfig::new(&key, AddressPolicy::AllowLoopback).unwrap();
                let proposal = dispatcher.execute_owned_sdk(&owner, &sdk).await.unwrap();
                format!("{:?}", dispatcher.continue_owned_sdk(proposal).await)
            }
            _ => format!("{:?}", dispatcher.dispatch_next().await),
        };
        std::fs::write(std::env::var_os("DISPATCH_CHILD_RESULT").unwrap(), result).unwrap();
        if std::env::var("DISPATCH_CHILD_HOLD").unwrap() == "yes" {
            tokio::time::sleep(Duration::from_secs(45)).await;
        }
        pool.close().await;
    });
}
pub async fn wait_expiry(store: &Store, deadline: i64) {
    let mut clock = ScheduleClient::connect(&store.config).await.unwrap();
    let wall_deadline = Instant::now() + Duration::from_secs(40);
    loop {
        assert!(
            Instant::now() < wall_deadline,
            "expiry exceeded bounded wall deadline"
        );
        let now = clock.server_time_ms().await.unwrap();
        if now >= deadline {
            return;
        }
        tokio::time::sleep(Duration::from_millis((deadline - now).min(500) as u64)).await;
    }
}

pub fn confirmed_owner(result: OperationDispatchResult) -> ObservedOwner {
    match result {
        OperationDispatchResult::Confirmed {
            owner: Some(owner), ..
        } => owner,
        other => panic!("expected confirmed owner, got {other:?}"),
    }
}
