//! Real SQLite and Valkey fixture shared by direct event/signal replay tests.
#![allow(dead_code)]

use crate::executor::Executor;
use native_step_state::{
    RunIdentity,
    pause_store::{Pause, PauseIdentifier, PauseKeys, PauseStore},
    queue_store::{QueueKeys, QueueStore},
    run_state::{CreateState, Identifier, RunStateKeys, RunStateStore},
    schedule::{
        RerunProvenanceV1, ScheduleEvent, ScheduleFunction, ScheduleSource, ScheduleSourceRerunV3,
        ScheduleSourceV1,
    },
};
use redis::aio::MultiplexedConnection;
use sqlx::{
    SqlitePool,
    sqlite::{SqliteConnectOptions, SqlitePoolOptions},
};
use std::{
    net::TcpListener,
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
use tempfile::TempDir;
use ulid::Ulid;
use uuid::Uuid;

pub const ACCOUNT_ID: &str = "10000000-0000-4000-8000-000000000001";
pub const WORKSPACE_ID: &str = "10000000-0000-4000-8000-000000000002";
pub const FUNCTION_ID: &str = "10000000-0000-4000-8000-000000000003";
pub const APP_ID: &str = "10000000-0000-4000-8000-000000000004";

pub struct Valkey {
    pub address: std::net::SocketAddr,
    pub password: String,
    _dir: TempDir,
    child: Child,
}

impl Drop for Valkey {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Valkey {
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        let password = Uuid::new_v4().to_string();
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
                &password,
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
        let valkey = Self {
            address,
            password,
            _dir: dir,
            child,
        };
        let client =
            redis::Client::open(format!("redis://:{}@{}/", valkey.password, valkey.address))
                .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if client.get_multiplexed_async_connection().await.is_ok() {
                return valkey;
            }
            assert!(Instant::now() < deadline, "Valkey did not start");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn connection(&self) -> MultiplexedConnection {
        redis::Client::open(format!("redis://:{}@{}/", self.password, self.address))
            .unwrap()
            .get_multiplexed_async_connection()
            .await
            .unwrap()
    }

    async fn restart(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        self.child = Command::new(
            std::env::var_os("NATIVE_SCHEDULE_VALKEY")
                .map(PathBuf::from)
                .unwrap_or_else(|| {
                    PathBuf::from("/home/ashutosh/.cache/valkey-8.0.11/source/src/valkey-server")
                }),
        )
        .args([
            "--bind",
            "127.0.0.1",
            "--port",
            &self.address.port().to_string(),
            "--requirepass",
            &self.password,
            "--appendonly",
            "yes",
            "--appendfsync",
            "always",
            "--save",
            "",
            "--dir",
            self._dir.path().to_str().unwrap(),
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
        let client =
            redis::Client::open(format!("redis://:{}@{}/", self.password, self.address)).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if client.get_multiplexed_async_connection().await.is_ok() {
                return;
            }
            assert!(Instant::now() < deadline, "Valkey did not restart from AOF");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

pub struct Fixture {
    pub pool: SqlitePool,
    pub executor: Executor<MultiplexedConnection>,
    pub run_state: RunStateStore<MultiplexedConnection>,
    pub queue: QueueStore<MultiplexedConnection>,
    pub run_id: String,
    pub event_internal_id: [u8; 16],
    pub now_ms: i64,
    _valkey: Valkey,
    _sqlite_dir: Option<TempDir>,
    sqlite_path: Option<PathBuf>,
}

impl Fixture {
    pub(crate) async fn restart_valkey(&mut self) {
        self._valkey.restart().await;
    }

    pub(crate) async fn reopened_valkey_connection(&self) -> MultiplexedConnection {
        self._valkey.connection().await
    }

    pub(crate) async fn reopen_sqlite(&mut self) {
        let path = self
            .sqlite_path
            .as_ref()
            .expect("persistent SQLite fixture has a path");
        self.pool.close().await;
        self.pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(path)
                    .create_if_missing(true),
            )
            .await
            .unwrap();
    }

    pub(crate) async fn sqlite_blocker_pool(&self) -> SqlitePool {
        let path = self
            .sqlite_path
            .as_ref()
            .expect("persistent SQLite fixture has a path");
        SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(path)
                    .create_if_missing(true)
                    .busy_timeout(Duration::from_secs(30)),
            )
            .await
            .unwrap()
    }

    pub async fn new() -> Self {
        Self::new_with_rerun_source(false).await
    }

    pub async fn new_persistent() -> Self {
        Self::new_with_options(false, true).await
    }

    pub async fn new_rerun_v3() -> Self {
        Self::new_with_rerun_source(true).await
    }

    async fn new_with_rerun_source(rerun_v3: bool) -> Self {
        Self::new_with_options(rerun_v3, false).await
    }

    async fn new_with_options(rerun_v3: bool, persistent_sqlite: bool) -> Self {
        let valkey = Valkey::start().await;
        let sqlite_dir = persistent_sqlite.then(|| tempfile::tempdir().unwrap());
        let sqlite_path = sqlite_dir
            .as_ref()
            .map(|dir| dir.path().join("direct-delivery-test.sqlite"));
        let pool = if let Some(path) = &sqlite_path {
            SqlitePoolOptions::new()
                .max_connections(1)
                .connect_with(
                    SqliteConnectOptions::new()
                        .filename(path)
                        .create_if_missing(true),
                )
                .await
                .unwrap()
        } else {
            SqlitePoolOptions::new()
                .max_connections(1)
                .connect("sqlite::memory:")
                .await
                .unwrap()
        };
        crate::migrations::migrate(&pool).await.unwrap();

        let now_ms = chrono::Utc::now().timestamp_millis();
        let run_id = Ulid::from_parts((now_ms - 1000) as u64, 0).to_string();
        let event_internal_id = Ulid::from_parts(now_ms as u64, 0).to_bytes();
        let event_id = Ulid::from_bytes(event_internal_id).to_string();
        let schedule = ScheduleSourceV1 {
            v: 1,
            identity: RunIdentity {
                run_id: run_id.clone(),
                function_id: FUNCTION_ID.into(),
                account_id: ACCOUNT_ID.into(),
                env_id: WORKSPACE_ID.into(),
                app_id: APP_ID.into(),
            },
            internal_event_id: event_id.clone(),
            function: ScheduleFunction {
                version: 1,
                name: "direct-delivery-test".into(),
                slug: "direct-delivery-test".into(),
                step_id: "step".into(),
                step_name: "step".into(),
                step_uri: "http://localhost:3000/serve".into(),
                retries: 0,
                priority_factor: None,
            },
            event: ScheduleEvent {
                id: "trigger-event".into(),
                name: "direct/test.started".into(),
                data: serde_json::json!({}),
                ts: now_ms,
                v: None,
                user: serde_json::json!({}),
                meta: None,
            },
            constraints: None,
            received_at_ms: now_ms,
            scheduled_at_ms: now_ms.saturating_add(1),
            batch: None,
        };
        let source = if rerun_v3 {
            let parent_run_id =
                Ulid::from_parts(now_ms.saturating_sub(2_000) as u64, 0).to_string();
            ScheduleSource::RerunV3(Box::new(ScheduleSourceRerunV3 {
                v: 3,
                schedule,
                rerun: RerunProvenanceV1 {
                    source_run_id: parent_run_id.clone(),
                    original_run_id: parent_run_id,
                    parent_outbox_id: 1,
                    parent_source_sha256: "a".repeat(64),
                    parent_schedule_sha256: Some("b".repeat(64)),
                },
                from_step: None,
                debug_session_id: None,
                debug_run_id: None,
            }))
        } else {
            ScheduleSource::PublicV1(schedule)
        };
        sqlx::query(
            "INSERT INTO functions (id, app_id, name, slug, config)
             VALUES (?, ?, 'direct-delivery-test', 'direct-delivery-test', '{}')",
        )
        .bind(FUNCTION_ID)
        .bind(APP_ID)
        .execute(&pool)
        .await
        .unwrap();
        let owner_outbox = sqlx::query(
            "INSERT INTO native_outbox
             (account_id, workspace_id, dedupe_key, kind, payload)
             VALUES (?, ?, ?, 'schedule_run', ?)",
        )
        .bind(ACCOUNT_ID)
        .bind(WORKSPACE_ID)
        .bind(format!("schedule:{run_id}"))
        .bind(String::from_utf8(source.to_bytes().unwrap()).unwrap())
        .execute(&pool)
        .await
        .unwrap()
        .last_insert_rowid();
        sqlx::query("UPDATE native_run_owners SET owner = 'direct' WHERE outbox_id = ?")
            .bind(owner_outbox)
            .execute(&pool)
            .await
            .unwrap();
        let run_bytes = Ulid::from_string(&run_id).unwrap().to_bytes();
        sqlx::query(
            "INSERT INTO function_runs
             (run_id, function_id, function_version, event_id, workspace_id)
             VALUES (?, ?, 1, ?, ?)",
        )
        .bind(run_bytes.as_slice())
        .bind(FUNCTION_ID)
        .bind(event_internal_id.as_slice())
        .bind(WORKSPACE_ID)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO native_run_status (run_id, function_id, event_internal_id, status)
             VALUES (?, ?, ?, 'queued')",
        )
        .bind(run_bytes.as_slice())
        .bind(FUNCTION_ID)
        .bind(event_internal_id.as_slice())
        .execute(&pool)
        .await
        .unwrap();

        let store_id = Uuid::new_v4();
        let prefix = format!("direct-test:{store_id}");
        let connection = valkey.connection().await;
        let run_state = RunStateStore::new(
            connection.clone(),
            RunStateKeys {
                prefix: format!("{prefix}:estate"),
                sharded: true,
            },
        );
        let queue = QueueStore::new(
            connection.clone(),
            QueueKeys {
                prefix: format!("{prefix}:queue"),
            },
        );
        let pauses = PauseStore::new(
            connection.clone(),
            PauseKeys::new(format!("{prefix}:state")),
        );
        let executor = Executor {
            state: run_state.clone(),
            queue: queue.clone(),
            pauses,
        };

        let identifier = Identifier {
            run_id: run_id.clone(),
            function_id: FUNCTION_ID.into(),
            function_version: 1,
            event_id: event_id.clone(),
            event_ids: vec![event_id],
            account_id: ACCOUNT_ID.into(),
            env_id: WORKSPACE_ID.into(),
            app_id: APP_ID.into(),
            ..Identifier::default()
        };
        let trigger = serde_json::json!({
            "id":"trigger-event", "name":"direct/test.started", "ts":now_ms,
            "data":{}, "user":{}
        });
        let created = run_state
            .create(CreateState {
                identifier,
                events: vec![serde_json::to_vec(&trigger).unwrap()],
                request_version: -1,
                context: Some(serde_json::Map::new()),
                span_id: "1234567890abcdef".into(),
                scheduled_at_ms: now_ms,
                ..CreateState::default()
            })
            .await
            .unwrap();
        assert!(matches!(
            created,
            native_step_state::run_state::Created::New(_)
        ));

        Self {
            pool,
            executor,
            run_state,
            queue,
            run_id,
            event_internal_id,
            now_ms,
            _valkey: valkey,
            _sqlite_dir: sqlite_dir,
            sqlite_path,
        }
    }

    pub async fn add_event_pause(&self, pause_id: &str, event_name: &str) -> Pause {
        self.add_event_pause_at(pause_id, event_name, self.now_ms - 1000)
            .await
    }

    pub async fn add_event_pause_at(
        &self,
        pause_id: &str,
        event_name: &str,
        created_at_ms: i64,
    ) -> Pause {
        let pause = Pause {
            id: pause_id.into(),
            workspace_id: WORKSPACE_ID.into(),
            identifier: PauseIdentifier {
                run_id: self.run_id.clone(),
                function_id: FUNCTION_ID.into(),
                account_id: ACCOUNT_ID.into(),
            },
            outgoing: "wait".into(),
            incoming: "step".into(),
            step_name: "wait for event".into(),
            opcode: Some("WaitForEvent".into()),
            expires_ms: self.now_ms + 60_000,
            event: Some(event_name.into()),
            data_key: "wait".into(),
            created_at: chrono::DateTime::from_timestamp_millis(created_at_ms)
                .unwrap()
                .to_rfc3339(),
            ..Pause::default()
        };
        self.executor.pauses.save(pause.clone()).await.unwrap();
        pause
    }

    pub async fn add_signal_pause(&self, pause_id: &str, signal_id: &str) -> Pause {
        let pause = Pause {
            id: pause_id.into(),
            workspace_id: WORKSPACE_ID.into(),
            identifier: PauseIdentifier {
                run_id: self.run_id.clone(),
                function_id: FUNCTION_ID.into(),
                account_id: ACCOUNT_ID.into(),
            },
            outgoing: "wait".into(),
            incoming: "step".into(),
            step_name: "wait for signal".into(),
            opcode: Some("WaitForSignal".into()),
            expires_ms: self.now_ms + 60_000,
            signal_id: Some(signal_id.into()),
            data_key: "wait".into(),
            created_at: chrono::DateTime::from_timestamp_millis(self.now_ms - 1000)
                .unwrap()
                .to_rfc3339(),
            ..Pause::default()
        };
        self.executor.pauses.save(pause.clone()).await.unwrap();
        pause
    }

    pub async fn insert_event_receipt(&self, event_name: &str, data: &serde_json::Value) {
        let event_ts = chrono::DateTime::from_timestamp_millis(self.now_ms)
            .unwrap()
            .naive_utc()
            .format("%Y-%m-%d %H:%M:%S%.3f")
            .to_string();
        let received_at = event_ts.clone();
        let mut connection = self.pool.acquire().await.unwrap();
        let result = sqlx::query(
            "INSERT INTO events
             (internal_id, received_at, event_id, event_name, event_data, event_user, event_ts)
             VALUES (?, ?, 'external-event', ?, ?, '{}', ?)",
        )
        .bind(self.event_internal_id.as_slice())
        .bind(&received_at)
        .bind(event_name)
        .bind(serde_json::to_string(data).unwrap())
        .bind(event_ts)
        .execute(&mut *connection)
        .await
        .unwrap();
        crate::event_delivery::enqueue_if_direct_owner_in(
            &mut connection,
            result.last_insert_rowid(),
            &self.event_internal_id,
            ACCOUNT_ID,
            WORKSPACE_ID,
            self.now_ms,
            None,
        )
        .await
        .unwrap();
    }
}
