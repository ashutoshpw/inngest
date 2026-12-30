//! Test-only proof that a sealed no-match generated event can safely drive a
//! real Valkey WaitForEvent resume across a lost PostgreSQL acknowledgement.

use super::{add_valid_unrelated_registrations, fixture};
use crate::{
    event_run_store::{EventRunSchedulingRepository, tests::fixture as event_run_fixture},
    executor::Executor,
    postgres_event_run_store::PostgresEventRunRepository,
    postgres_terminal_store::PostgresTerminalError,
};
use native_step_state::{
    pause_store::{Pause, PauseIdentifier, PauseKeys, PauseStore},
    queue_item::hash_id,
    queue_store::{QueueKeys, QueueStore},
    run_state::{CreateState, Identifier, RunStateKeys, RunStateStore},
    schedule::ScheduleSource,
    terminal::{GeneratedEventV1, ProjectionEventV1, TerminalPayload},
};
use redis::aio::MultiplexedConnection;
use sha2::{Digest, Sha256};
use sqlx::{Acquire, Row, postgres::PgPool};
use std::{
    collections::HashMap,
    net::TcpListener,
    path::PathBuf,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};
use tempfile::TempDir;
use ulid::Ulid;
use uuid::Uuid;

const EVENT_PAUSE_STEP: &str = "wait-for-generated-event";
const LEASE_DURATION_MS: i64 = 100;

/// The fields that can cause Valkey writes are private and can only be
/// constructed by authenticating a sealed generated-event receipt in PG.
#[derive(Clone)]
struct AuthenticatedDelivery {
    account_id: String,
    workspace_id: String,
    parent_run_id: [u8; 16],
    generated_index: u16,
    lease: super::super::lease::DeliveryLease,
    event_json: String,
    event: serde_json::Value,
    event_internal_id: String,
    event_external_id: String,
    delivery_sha256: String,
    event_ts_ms: i64,
}

struct StoredDelivery {
    account_id: String,
    workspace_id: String,
    parent_run_id: Vec<u8>,
    generated_index: i32,
    event_row_id: i64,
    event_internal_id: Vec<u8>,
    event_external_id: String,
    event_ts_ms: i64,
    event_json: String,
    delivery_sha256: String,
}

struct DirectTarget {
    run_id: String,
    run_bytes: [u8; 16],
    function_id: String,
    account_id: String,
    workspace_id: String,
    outbox_id: i64,
    pause_step_id: String,
}

#[derive(Default)]
struct OwnedTargets {
    runs: HashMap<String, (String, String)>,
    direct_targets: Vec<DirectTarget>,
}

struct PreparedDelivery {
    delivery: AuthenticatedDelivery,
    targets: OwnedTargets,
    handling_now_ms: i64,
}

struct TargetFixture {
    run_id: String,
    function_id: String,
    account_id: String,
    workspace_id: String,
    app_id: String,
    event_internal_id: String,
    pause_account_id: String,
    pause_step_id: String,
}

struct ValkeyServer {
    address: std::net::SocketAddr,
    password: String,
    _dir: TempDir,
    child: Child,
}

impl Drop for ValkeyServer {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl ValkeyServer {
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
        let server = Self {
            address,
            password,
            _dir: dir,
            child,
        };
        let client =
            redis::Client::open(format!("redis://:{}@{}/", server.password, server.address))
                .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if client.get_multiplexed_async_connection().await.is_ok() {
                return server;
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
}

struct ValkeyFixture {
    executor: Executor<MultiplexedConnection>,
    run_state: RunStateStore<MultiplexedConnection>,
    queue: QueueStore<MultiplexedConnection>,
    target: TargetFixture,
    _server: ValkeyServer,
}

impl ValkeyFixture {
    async fn new(target: TargetFixture, event_ts_ms: i64) -> Self {
        let server = ValkeyServer::start().await;
        let connection = server.connection().await;
        let prefix = format!("generated-no-match-test:{}", Uuid::new_v4());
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
            PauseKeys::new(format!("{prefix}:pauses")),
        );
        let executor = Executor {
            state: run_state.clone(),
            queue: queue.clone(),
            pauses,
        };
        let trigger = serde_json::json!({
            "id":"trigger-event",
            "name":"sample/target.started",
            "ts":event_ts_ms,
            "data":{},
            "user":{}
        });
        let identifier = Identifier {
            run_id: target.run_id.clone(),
            function_id: target.function_id.clone(),
            function_version: 1,
            event_id: target.event_internal_id.clone(),
            event_ids: vec![target.event_internal_id.clone()],
            account_id: target.account_id.clone(),
            env_id: target.workspace_id.clone(),
            app_id: target.app_id.clone(),
            ..Identifier::default()
        };
        let created = run_state
            .create(CreateState {
                identifier,
                events: vec![serde_json::to_vec(&trigger).unwrap()],
                request_version: -1,
                context: Some(serde_json::Map::new()),
                span_id: "1234567890abcdef".into(),
                scheduled_at_ms: event_ts_ms,
                ..CreateState::default()
            })
            .await
            .unwrap();
        assert!(matches!(
            created,
            native_step_state::run_state::Created::New(_)
        ));

        Self {
            executor,
            run_state,
            queue,
            target,
            _server: server,
        }
    }

    async fn save_wait_pause(&self, event_name: &str, event_ts_ms: i64) {
        let created_at_ms = event_ts_ms.saturating_sub(1_000);
        let pause = Pause {
            id: self.target.pause_step_id.clone(),
            workspace_id: self.target.workspace_id.clone(),
            identifier: PauseIdentifier {
                run_id: self.target.run_id.clone(),
                function_id: self.target.function_id.clone(),
                account_id: self.target.pause_account_id.clone(),
            },
            outgoing: "wait".into(),
            incoming: "step".into(),
            step_name: "wait for generated event".into(),
            opcode: Some("WaitForEvent".into()),
            expires_ms: event_ts_ms + 60_000,
            event: Some(event_name.into()),
            data_key: EVENT_PAUSE_STEP.into(),
            created_at: chrono::DateTime::from_timestamp_millis(created_at_ms)
                .unwrap()
                .to_rfc3339(),
            ..Pause::default()
        };
        self.executor.pauses.save(pause).await.unwrap();
    }

    async fn assert_no_effects(&self) {
        assert!(
            self.run_state
                .load_steps(&self.target.function_id, &self.target.run_id)
                .await
                .unwrap()
                .is_empty(),
            "a rejected delivery must not save a step"
        );
        assert!(
            self.queue
                .run_jobs(&self.target.run_id, &self.target.workspace_id)
                .await
                .unwrap()
                .is_empty(),
            "a rejected delivery must not enqueue a run item"
        );
    }
}

async fn project_no_match(pool: &PgPool, terminal: &TerminalPayload, parent: &ScheduleSource) {
    add_valid_unrelated_registrations(pool, parent).await;
    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    super::super::project_no_matching_generated_for_test_in(&mut transaction, terminal)
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    super::super::lease::migrate(pool).await.unwrap();
}

fn generated_event(terminal: &TerminalPayload) -> GeneratedEventV1 {
    terminal
        .payload()
        .all_generated_events()
        .next()
        .expect("no-match terminal has one generated event")
        .clone()
}

async fn claim_authenticated_delivery(
    pool: &PgPool,
    terminal: &TerminalPayload,
    generated: &GeneratedEventV1,
    now_ms: i64,
) -> Result<AuthenticatedDelivery, String> {
    let parent = ScheduleSource::from_bytes(terminal.payload().source.source_payload.as_bytes())
        .map_err(|error| format!("could not parse retained parent source: {error}"))?;
    let account_id = parent.identity().account_id.clone();
    let workspace_id = parent.identity().env_id.clone();
    let parent_run_id = terminal.payload().source.run_id;
    let generated_index = u16::from(generated.generated_index);
    let mut connection = pool
        .acquire()
        .await
        .map_err(|error| format!("could not acquire no-match claim connection: {error}"))?;
    let mut transaction = connection
        .begin()
        .await
        .map_err(|error| format!("could not begin no-match claim: {error}"))?;
    let outcome = super::super::lease::claim_in(
        &mut transaction,
        &account_id,
        &workspace_id,
        parent_run_id,
        generated_index,
        || now_ms,
        LEASE_DURATION_MS,
    )
    .await
    .map_err(|error| format!("could not authenticate no-match claim: {error}"))?;
    let lease = match outcome {
        super::super::lease::ClaimOutcome::Claimed(lease) => lease,
        other => return Err(format!("expected a fresh no-match claim, got {other:?}")),
    };
    let stored = read_stored_delivery(
        &mut transaction,
        &account_id,
        &workspace_id,
        parent_run_id,
        generated_index,
        &lease.receipt,
    )
    .await?;
    let delivery = authenticated_from_stored(lease, stored)?;
    transaction
        .commit()
        .await
        .map_err(|error| format!("could not commit no-match claim: {error}"))?;
    Ok(delivery)
}

async fn read_stored_delivery(
    connection: &mut sqlx::PgConnection,
    account_id: &str,
    workspace_id: &str,
    parent_run_id: [u8; 16],
    generated_index: u16,
    receipt: &crate::postgres_event_delivery::GeneratedEventDeliveryReceipt,
) -> Result<StoredDelivery, String> {
    let row = sqlx::query(
        "SELECT account_id,workspace_id,parent_run_id,generated_index,event_row_id,
                event_internal_id,event_external_id,event_ts_ms,delivery_payload,delivery_sha256
         FROM native_generated_event_deliveries
         WHERE account_id=$1 AND workspace_id=$2 AND parent_run_id=$3
           AND generated_index=$4 AND event_row_id=$5 AND event_internal_id=$6
           AND event_external_id=$7 AND delivery_sha256=$8",
    )
    .bind(account_id)
    .bind(workspace_id)
    .bind(parent_run_id.as_slice())
    .bind(i32::from(generated_index))
    .bind(receipt.event_row_id)
    .bind(receipt.event_internal_id.as_slice())
    .bind(&receipt.event_external_id)
    .bind(&receipt.delivery_sha256)
    .fetch_optional(&mut *connection)
    .await
    .map_err(|error| format!("could not read authenticated generated event: {error}"))?
    .ok_or_else(|| "generated event receipt did not match its stored row".to_owned())?;
    let stored = StoredDelivery {
        account_id: row
            .try_get::<String, _>("account_id")
            .map_err(|error| error.to_string())?
            .trim()
            .to_owned(),
        workspace_id: row
            .try_get::<String, _>("workspace_id")
            .map_err(|error| error.to_string())?
            .trim()
            .to_owned(),
        parent_run_id: row
            .try_get("parent_run_id")
            .map_err(|error: sqlx::Error| error.to_string())?,
        generated_index: row
            .try_get("generated_index")
            .map_err(|error: sqlx::Error| error.to_string())?,
        event_row_id: row
            .try_get("event_row_id")
            .map_err(|error: sqlx::Error| error.to_string())?,
        event_internal_id: row
            .try_get("event_internal_id")
            .map_err(|error: sqlx::Error| error.to_string())?,
        event_external_id: row
            .try_get("event_external_id")
            .map_err(|error: sqlx::Error| error.to_string())?,
        event_ts_ms: row
            .try_get("event_ts_ms")
            .map_err(|error: sqlx::Error| error.to_string())?,
        event_json: row
            .try_get("delivery_payload")
            .map_err(|error: sqlx::Error| error.to_string())?,
        delivery_sha256: row
            .try_get("delivery_sha256")
            .map_err(|error: sqlx::Error| error.to_string())?,
    };
    if stored.account_id != account_id
        || stored.workspace_id != workspace_id
        || stored.parent_run_id.as_slice() != parent_run_id
        || stored.generated_index != i32::from(generated_index)
        || stored.event_row_id != receipt.event_row_id
        || stored.event_internal_id.as_slice() != receipt.event_internal_id
        || stored.event_external_id != receipt.event_external_id
        || stored.delivery_sha256 != receipt.delivery_sha256
        || digest(stored.event_json.as_bytes()) != stored.delivery_sha256
    {
        return Err("stored generated event did not match its authenticated receipt".into());
    }
    Ok(stored)
}

fn authenticated_from_stored(
    lease: super::super::lease::DeliveryLease,
    stored: StoredDelivery,
) -> Result<AuthenticatedDelivery, String> {
    let event = ProjectionEventV1::from_json(&stored.event_json)
        .map_err(|error| format!("stored generated event is invalid: {error}"))?;
    let event_value: serde_json::Value = serde_json::from_str(&stored.event_json)
        .map_err(|error| format!("stored generated event is invalid JSON: {error}"))?;
    let event_internal_id = Ulid::from_bytes(
        stored
            .event_internal_id
            .as_slice()
            .try_into()
            .map_err(|_| "stored generated event internal ID is invalid")?,
    )
    .to_string();
    if event.id != stored.event_external_id || event.ts != stored.event_ts_ms {
        return Err("stored generated event identity did not match its receipt".into());
    }
    Ok(AuthenticatedDelivery {
        account_id: stored.account_id,
        workspace_id: stored.workspace_id,
        parent_run_id: stored
            .parent_run_id
            .as_slice()
            .try_into()
            .map_err(|_| "stored generated parent run ID is invalid")?,
        generated_index: u16::try_from(stored.generated_index)
            .map_err(|_| "stored generated event index is invalid")?,
        lease,
        event_json: stored.event_json,
        event: event_value,
        event_internal_id,
        event_external_id: stored.event_external_id,
        delivery_sha256: stored.delivery_sha256,
        event_ts_ms: stored.event_ts_ms,
    })
}

async fn prepare_delivery(
    pool: &PgPool,
    delivery: AuthenticatedDelivery,
    lease_now_ms: i64,
) -> Result<PreparedDelivery, String> {
    let mut connection = pool
        .acquire()
        .await
        .map_err(|error| format!("could not acquire claim validation connection: {error}"))?;
    let mut transaction = connection
        .begin()
        .await
        .map_err(|error| format!("could not begin claim validation: {error}"))?;
    let current_receipt = super::super::lease::retry_in(
        &mut transaction,
        &delivery.account_id,
        &delivery.workspace_id,
        delivery.parent_run_id,
        delivery.generated_index,
        delivery.lease.token,
        delivery.lease.generation,
        || lease_now_ms,
    )
    .await
    .map_err(|error| format!("no-match claim is no longer live: {error}"))?;
    if current_receipt != delivery.lease.receipt {
        return Err("no-match claim receipt changed".into());
    }
    let stored = read_stored_delivery(
        &mut transaction,
        &delivery.account_id,
        &delivery.workspace_id,
        delivery.parent_run_id,
        delivery.generated_index,
        &current_receipt,
    )
    .await?;
    validate_delivery_binding(&delivery, &stored)?;
    transaction
        .commit()
        .await
        .map_err(|error| format!("could not release no-match claim locks: {error}"))?;

    let targets = resolve_direct_owned_runs(pool, &delivery).await?;
    Ok(PreparedDelivery {
        handling_now_ms: delivery.event_ts_ms,
        delivery,
        targets,
    })
}

fn validate_delivery_binding(
    delivery: &AuthenticatedDelivery,
    stored: &StoredDelivery,
) -> Result<(), String> {
    let parsed = ProjectionEventV1::from_json(&delivery.event_json)
        .map_err(|error| format!("authenticated event body was tampered: {error}"))?;
    if stored.account_id != delivery.account_id
        || stored.workspace_id != delivery.workspace_id
        || stored.parent_run_id.as_slice() != delivery.parent_run_id
        || stored.generated_index != i32::from(delivery.generated_index)
        || stored.event_row_id != delivery.lease.receipt.event_row_id
        || stored.event_internal_id.as_slice() != delivery.lease.receipt.event_internal_id
        || stored.event_external_id != delivery.event_external_id
        || stored.delivery_sha256 != delivery.delivery_sha256
        || stored.event_json != delivery.event_json
        || digest(delivery.event_json.as_bytes()) != delivery.delivery_sha256
        || parsed.id != delivery.event_external_id
        || parsed.ts != delivery.event_ts_ms
        || delivery.event.get("id").and_then(serde_json::Value::as_str)
            != Some(delivery.event_external_id.as_str())
        || serde_json::from_str::<serde_json::Value>(&delivery.event_json)
            .map_err(|error| format!("authenticated event body was tampered: {error}"))?
            != delivery.event
        || Ulid::from_string(&delivery.event_internal_id)
            .map(|id| id.to_bytes())
            .ok()
            .as_ref()
            != Some(&delivery.lease.receipt.event_internal_id)
    {
        return Err("authenticated no-match delivery binding was tampered".into());
    }
    Ok(())
}

async fn resolve_direct_owned_runs(
    pool: &PgPool,
    delivery: &AuthenticatedDelivery,
) -> Result<OwnedTargets, String> {
    let event_name = delivery
        .event
        .get("name")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| "authenticated generated event has no name".to_owned())?;
    let mut connection = pool
        .acquire()
        .await
        .map_err(|error| format!("could not acquire direct ownership connection: {error}"))?;
    let mut transaction = connection
        .begin()
        .await
        .map_err(|error| format!("could not begin direct ownership lookup: {error}"))?;
    let candidates = sqlx::query(
        "SELECT p.run_id,p.step_id,p.function_id,p.account_id,p.workspace_id,
                ro.outbox_id,o.account_id AS source_account_id,
                o.workspace_id AS source_workspace_id,o.kind,o.dedupe_key,o.payload
         FROM native_pauses p
         JOIN native_run_owners ro ON ro.run_id=p.run_id AND ro.owner='direct'
         JOIN native_outbox o ON o.id=ro.outbox_id
         WHERE p.account_id=$1 AND p.workspace_id=$2 AND p.event_name=$3
           AND p.state='pending' AND p.opcode='WaitForEvent' AND NOT p.cancel
           AND p.signal_id IS NULL AND o.kind='schedule_run'
           AND o.account_id=$1 AND o.workspace_id=$2
           AND o.dedupe_key='schedule:' || p.run_id
         FOR SHARE OF p,ro,o",
    )
    .bind(&delivery.account_id)
    .bind(&delivery.workspace_id)
    .bind(event_name)
    .fetch_all(&mut *transaction)
    .await
    .map_err(|error| format!("could not load direct-owned event waits: {error}"))?;

    let mut targets = OwnedTargets::default();
    for row in candidates {
        let run_id: String = row
            .try_get("run_id")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let run_bytes = match Ulid::from_string(run_id.trim()) {
            Ok(run_id) => run_id.to_bytes(),
            Err(_) => continue,
        };
        let function_id: String = row
            .try_get("function_id")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let pause_account: String = row
            .try_get::<String, _>("account_id")
            .map_err(|error| error.to_string())?
            .trim()
            .to_owned();
        let pause_workspace: String = row
            .try_get::<String, _>("workspace_id")
            .map_err(|error| error.to_string())?
            .trim()
            .to_owned();
        let source_account: String = row
            .try_get::<String, _>("source_account_id")
            .map_err(|error| error.to_string())?
            .trim()
            .to_owned();
        let source_workspace: String = row
            .try_get::<String, _>("source_workspace_id")
            .map_err(|error| error.to_string())?
            .trim()
            .to_owned();
        let source_kind: String = row
            .try_get("kind")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let dedupe_key: String = row
            .try_get("dedupe_key")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let outbox_id: i64 = row
            .try_get("outbox_id")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let pause_step_id: String = row
            .try_get("step_id")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let source_payload: String = row
            .try_get("payload")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let source = match ScheduleSource::from_bytes(source_payload.as_bytes()) {
            Ok(source) => source,
            Err(_) => continue,
        };
        let source_identity = source.identity();
        if source_account != delivery.account_id
            || source_workspace != delivery.workspace_id
            || pause_account != delivery.account_id
            || pause_workspace != delivery.workspace_id
            || dedupe_key != format!("schedule:{}", run_id.trim())
            || source_kind != "schedule_run"
            || source_identity.run_id != run_id.trim()
            || source_identity.account_id != delivery.account_id
            || source_identity.env_id != delivery.workspace_id
            || source_identity.function_id != function_id
        {
            continue;
        }

        let status = sqlx::query(
            "SELECT n.function_id AS status_function_id,n.status,n.blocked_reason,
                    n.event_internal_id,fr.function_id AS run_function_id,
                    fr.workspace_id::text AS run_workspace_id,fr.event_id
             FROM native_run_status n
             JOIN function_runs fr ON fr.run_id=n.run_id
             WHERE n.run_id=$1
             FOR SHARE OF n,fr",
        )
        .bind(run_bytes.as_slice())
        .fetch_optional(&mut *transaction)
        .await
        .map_err(|error| format!("could not verify direct-owned run: {error}"))?;
        let Some(status) = status else {
            continue;
        };
        let status_function: String = status
            .try_get("status_function_id")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let run_function: String = status
            .try_get("run_function_id")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let run_workspace: Option<String> = status
            .try_get("run_workspace_id")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let run_status: String = status
            .try_get("status")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let blocked_reason: Option<String> = status
            .try_get("blocked_reason")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let status_event: Vec<u8> = status
            .try_get("event_internal_id")
            .map_err(|error: sqlx::Error| error.to_string())?;
        let function_run_event: Vec<u8> = status
            .try_get("event_id")
            .map_err(|error: sqlx::Error| error.to_string())?;
        if status_function != function_id
            || run_function != function_id
            || run_workspace.as_deref() != Some(delivery.workspace_id.as_str())
            || !matches!(run_status.as_str(), "queued" | "running")
            || blocked_reason.is_some()
            || status_event != function_run_event
        {
            continue;
        }
        targets.runs.insert(
            run_id.trim().to_owned(),
            (delivery.account_id.clone(), function_id.clone()),
        );
        targets.direct_targets.push(DirectTarget {
            run_id: run_id.trim().to_owned(),
            run_bytes,
            function_id,
            account_id: delivery.account_id.clone(),
            workspace_id: delivery.workspace_id.clone(),
            outbox_id,
            pause_step_id,
        });
    }
    transaction
        .commit()
        .await
        .map_err(|error| format!("could not release direct ownership locks: {error}"))?;
    Ok(targets)
}

async fn apply_prepared_delivery(
    executor: &Executor<MultiplexedConnection>,
    prepared: &PreparedDelivery,
) -> Result<usize, String> {
    executor
        .handle_event_for_owned_runs(
            &prepared.delivery.workspace_id,
            &prepared.delivery.event,
            &prepared.delivery.event_internal_id,
            prepared.delivery.event_ts_ms,
            prepared.handling_now_ms,
            &prepared.targets.runs,
        )
        .await
        .map(|resumed| resumed.len())
        .map_err(|error| format!("could not apply authenticated event to Valkey: {error:?}"))
}

async fn ack_delivery(
    pool: &PgPool,
    delivery: &AuthenticatedDelivery,
    now_ms: i64,
) -> Result<super::super::lease::AckOutcome, PostgresTerminalError> {
    let mut connection = pool.acquire().await?;
    let mut transaction = connection.begin().await?;
    let outcome = super::super::lease::ack_in(
        &mut transaction,
        &delivery.account_id,
        &delivery.workspace_id,
        delivery.parent_run_id,
        delivery.generated_index,
        delivery.lease.token,
        delivery.lease.generation,
        || now_ms,
    )
    .await?;
    transaction.commit().await?;
    Ok(outcome)
}

async fn seed_wait_target(
    pool: &PgPool,
    event_name: &str,
    event_ts_ms: i64,
    owner_direct: bool,
    pause_account_id: Option<&str>,
) -> TargetFixture {
    let (event, reservation, run) = event_run_fixture();
    let source = ScheduleSource::from_bytes(run.source_payload.as_bytes()).unwrap();
    let identity = source.identity().clone();
    let pause_account_id = pause_account_id.unwrap_or(&identity.account_id).to_owned();
    let pause_step_id = format!("{}-wait", identity.run_id);
    let repository = PostgresEventRunRepository;
    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    repository
        .insert_event(&mut transaction, &event)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO functions(id,app_id,name,slug,config)
         VALUES($1,$2,$3,$4,'{}')",
    )
    .bind(&identity.function_id)
    .bind(&identity.app_id)
    .bind(&source.function().name)
    .bind(&source.function().slug)
    .execute(&mut *transaction)
    .await
    .unwrap();
    assert!(
        repository
            .reserve_function_event(&mut transaction, &reservation)
            .await
            .unwrap()
    );
    repository
        .persist_scheduled_run(&mut transaction, &run)
        .await
        .unwrap();
    if owner_direct {
        sqlx::query(
            "UPDATE native_run_owners SET owner='direct'
             WHERE run_id=$1 AND owner='legacy'",
        )
        .bind(&identity.run_id)
        .execute(&mut *transaction)
        .await
        .unwrap();
    }
    let target_outbox_id: i64 =
        sqlx::query_scalar("SELECT outbox_id FROM native_run_owners WHERE run_id=$1")
            .bind(&identity.run_id)
            .fetch_one(&mut *transaction)
            .await
            .unwrap();
    sqlx::query(
        "UPDATE native_outbox SET outcome='applied',completed_at=CURRENT_TIMESTAMP
         WHERE id=$1 AND outcome IS NULL AND completed_at IS NULL",
    )
    .bind(target_outbox_id)
    .execute(&mut *transaction)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO native_pauses
         (run_id,step_id,function_id,account_id,workspace_id,event_name,expression,
          trigger_event,created_at_ms,expires_at_ms,state,opcode,cancel)
         VALUES($1,$2,$3,$4,$5,$6,NULL,$7,$8,$9,'pending','WaitForEvent',FALSE)",
    )
    .bind(&identity.run_id)
    .bind(&pause_step_id)
    .bind(&identity.function_id)
    .bind(&pause_account_id)
    .bind(&identity.env_id)
    .bind(event_name)
    .bind(r#"{"id":"target-trigger","name":"sample/target.started","data":{},"ts":1}"#)
    .bind(event_ts_ms.saturating_sub(1_000))
    .bind(event_ts_ms.saturating_add(60_000))
    .execute(&mut *transaction)
    .await
    .unwrap();
    transaction.commit().await.unwrap();
    TargetFixture {
        run_id: identity.run_id,
        function_id: identity.function_id,
        account_id: identity.account_id,
        workspace_id: identity.env_id,
        app_id: identity.app_id,
        event_internal_id: source.internal_event_id().to_owned(),
        pause_account_id,
        pause_step_id,
    }
}

fn digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

async fn assert_no_effects(fixture: &ValkeyFixture) {
    fixture.assert_no_effects().await;
}

#[tokio::test]
async fn postgres_generated_no_match_delivery_to_valkey_wait_lost_ack_replays_once() {
    let (pool, terminal, parent) = fixture().await;
    project_no_match(&pool, &terminal, &parent).await;
    let generated = generated_event(&terminal);
    let expected_event = ProjectionEventV1::from_json(&generated.delivery_event_json).unwrap();
    let expected_event_value: serde_json::Value =
        serde_json::from_str(&generated.delivery_event_json).unwrap();
    let target = seed_wait_target(&pool, &expected_event.name, expected_event.ts, true, None).await;
    let valkey = ValkeyFixture::new(target, expected_event.ts).await;
    valkey
        .save_wait_pause(&expected_event.name, expected_event.ts)
        .await;

    // A held observer guarantees the claim is committed and visible to another
    // PostgreSQL connection before any Valkey state or queue write can occur.
    let mut observer = pool.acquire().await.unwrap();
    let first = claim_authenticated_delivery(&pool, &terminal, &generated, 1_000)
        .await
        .unwrap();
    let visible_generation: i64 = sqlx::query_scalar(
        "SELECT generation FROM native_no_match_delivery_lease_test
         WHERE account_id=$1 AND workspace_id=$2 AND parent_run_id=$3 AND generated_index=$4",
    )
    .bind(&first.account_id)
    .bind(&first.workspace_id)
    .bind(first.parent_run_id.as_slice())
    .bind(i32::from(first.generated_index))
    .fetch_one(&mut *observer)
    .await
    .unwrap();
    assert_eq!(visible_generation, first.lease.generation);

    let prepared = prepare_delivery(&pool, first.clone(), 1_000).await.unwrap();
    assert!(prepared.targets.runs.contains_key(&valkey.target.run_id));
    assert!(prepared.targets.direct_targets.iter().any(|target| {
        target.run_id == valkey.target.run_id && target.function_id == valkey.target.function_id
    }));
    // The target resolver takes shared row locks while checking every matching
    // wait, direct owner, outbox source, run status, and function_runs workspace.
    // A second connection must acquire conflicting row locks before Valkey runs.
    for target in &prepared.targets.direct_targets {
        assert_eq!(target.account_id, first.account_id);
        assert_eq!(target.workspace_id, first.workspace_id);
        sqlx::query("SELECT run_id FROM native_run_status WHERE run_id=$1 FOR UPDATE NOWAIT")
            .bind(target.run_bytes.as_slice())
            .fetch_one(&mut *observer)
            .await
            .expect("target run status lock was released before Valkey");
        sqlx::query("SELECT run_id FROM function_runs WHERE run_id=$1 FOR UPDATE NOWAIT")
            .bind(target.run_bytes.as_slice())
            .fetch_one(&mut *observer)
            .await
            .expect("function run lock was released before Valkey");
        sqlx::query(
            "SELECT run_id FROM native_pauses WHERE run_id=$1 AND step_id=$2 FOR UPDATE NOWAIT",
        )
        .bind(&target.run_id)
        .bind(&target.pause_step_id)
        .fetch_one(&mut *observer)
        .await
        .expect("pause lock was released before Valkey");
        sqlx::query("SELECT run_id FROM native_run_owners WHERE run_id=$1 FOR UPDATE NOWAIT")
            .bind(&target.run_id)
            .fetch_one(&mut *observer)
            .await
            .expect("owner lock was released before Valkey");
        sqlx::query("SELECT id FROM native_outbox WHERE id=$1 FOR UPDATE NOWAIT")
            .bind(target.outbox_id)
            .fetch_one(&mut *observer)
            .await
            .expect("outbox lock was released before Valkey");
    }

    assert!(
        valkey
            .run_state
            .load_steps(&valkey.target.function_id, &valkey.target.run_id)
            .await
            .unwrap()
            .is_empty(),
        "claiming and verifying must not save a Valkey step"
    );
    assert!(
        valkey
            .queue
            .run_jobs(&valkey.target.run_id, &valkey.target.workspace_id)
            .await
            .unwrap()
            .is_empty(),
        "claiming and verifying must not enqueue a Valkey item"
    );

    assert_eq!(
        apply_prepared_delivery(&valkey.executor, &prepared)
            .await
            .unwrap(),
        1
    );
    let saved_steps = valkey
        .run_state
        .load_steps(&valkey.target.function_id, &valkey.target.run_id)
        .await
        .unwrap();
    assert_eq!(saved_steps.len(), 1);
    assert_eq!(saved_steps.keys().next().unwrap(), EVENT_PAUSE_STEP);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&saved_steps[EVENT_PAUSE_STEP]).unwrap(),
        expected_event_value
    );
    let expected_job_id = format!(
        "{}:{}-{EVENT_PAUSE_STEP}-event",
        valkey.target.function_id, valkey.target.run_id
    );
    let expected_queue_id = hash_id(&expected_job_id);
    let jobs = valkey
        .queue
        .run_jobs(&valkey.target.run_id, &valkey.target.workspace_id)
        .await
        .unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].id, expected_queue_id);
    assert_eq!(
        jobs[0].data.job_id.as_deref(),
        Some(expected_queue_id.as_str())
    );

    // The Valkey effect committed, then the acknowledgement response was lost.
    // At lease expiry a new generation authenticates and replays the same body.
    let replay_now_ms = first.lease.lease_until_ms;
    let replay = claim_authenticated_delivery(&pool, &terminal, &generated, replay_now_ms)
        .await
        .unwrap();
    assert_eq!(replay.lease.generation, first.lease.generation + 1);
    assert_eq!(replay.event_json, first.event_json);
    assert_eq!(replay.delivery_sha256, first.delivery_sha256);
    assert_eq!(replay.event_internal_id, first.event_internal_id);
    assert_eq!(replay.event_external_id, first.event_external_id);
    assert_eq!(replay.account_id, first.account_id);
    assert_eq!(replay.workspace_id, first.workspace_id);

    assert!(matches!(
        ack_delivery(&pool, &first, replay_now_ms).await,
        Err(PostgresTerminalError::Conflict)
    ));
    let replay_prepared = prepare_delivery(&pool, replay.clone(), replay_now_ms)
        .await
        .unwrap();
    assert_eq!(
        apply_prepared_delivery(&valkey.executor, &replay_prepared)
            .await
            .unwrap(),
        1
    );
    let replay_steps = valkey
        .run_state
        .load_steps(&valkey.target.function_id, &valkey.target.run_id)
        .await
        .unwrap();
    assert_eq!(replay_steps.len(), 1);
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&replay_steps[EVENT_PAUSE_STEP]).unwrap(),
        expected_event_value
    );
    let replay_jobs = valkey
        .queue
        .run_jobs(&valkey.target.run_id, &valkey.target.workspace_id)
        .await
        .unwrap();
    assert_eq!(replay_jobs.len(), 1);
    assert_eq!(replay_jobs[0].id, expected_queue_id);
    assert_eq!(
        replay_jobs[0].data.job_id.as_deref(),
        Some(expected_queue_id.as_str())
    );

    assert_eq!(
        ack_delivery(&pool, &replay, replay_now_ms).await.unwrap(),
        super::super::lease::AckOutcome::Acknowledged
    );
    assert_eq!(
        ack_delivery(&pool, &replay, replay_now_ms + 1)
            .await
            .unwrap(),
        super::super::lease::AckOutcome::AlreadyAcknowledged
    );
}

#[tokio::test]
async fn postgres_generated_no_match_delivery_rejects_wrong_tenant_without_valkey_effect() {
    let (pool, terminal, parent) = fixture().await;
    project_no_match(&pool, &terminal, &parent).await;
    let generated = generated_event(&terminal);
    let expected_event = ProjectionEventV1::from_json(&generated.delivery_event_json).unwrap();
    let target = seed_wait_target(&pool, &expected_event.name, expected_event.ts, true, None).await;
    let valkey = ValkeyFixture::new(target, expected_event.ts).await;
    valkey
        .save_wait_pause(&expected_event.name, expected_event.ts)
        .await;
    let parent_run_id = terminal.payload().source.run_id;
    let account_id = Uuid::new_v4().to_string();
    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    let wrong_tenant = super::super::lease::claim_in(
        &mut transaction,
        &account_id,
        &parent.identity().env_id,
        parent_run_id,
        u16::from(generated.generated_index),
        || 1_000,
        LEASE_DURATION_MS,
    )
    .await;
    assert!(matches!(wrong_tenant, Err(PostgresTerminalError::Conflict)));
    transaction.commit().await.unwrap();
    let lease_rows: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM native_no_match_delivery_lease_test
         WHERE parent_run_id=$1 AND generated_index=$2",
    )
    .bind(parent_run_id.as_slice())
    .bind(i32::from(generated.generated_index))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(lease_rows, 0);
    assert_no_effects(&valkey).await;
}

#[tokio::test]
async fn postgres_generated_no_match_delivery_ignores_legacy_owned_wait_without_effects() {
    let (pool, terminal, parent) = fixture().await;
    project_no_match(&pool, &terminal, &parent).await;
    let generated = generated_event(&terminal);
    let expected_event = ProjectionEventV1::from_json(&generated.delivery_event_json).unwrap();
    let target =
        seed_wait_target(&pool, &expected_event.name, expected_event.ts, false, None).await;
    let valkey = ValkeyFixture::new(target, expected_event.ts).await;
    valkey
        .save_wait_pause(&expected_event.name, expected_event.ts)
        .await;
    let delivery = claim_authenticated_delivery(&pool, &terminal, &generated, 1_000)
        .await
        .unwrap();
    let prepared = prepare_delivery(&pool, delivery, 1_000).await.unwrap();
    assert!(prepared.targets.runs.is_empty());
    assert_eq!(
        apply_prepared_delivery(&valkey.executor, &prepared)
            .await
            .unwrap(),
        0
    );
    assert_no_effects(&valkey).await;
}

#[tokio::test]
async fn postgres_generated_no_match_delivery_rejects_tampered_body_and_tenant() {
    let (pool, terminal, parent) = fixture().await;
    project_no_match(&pool, &terminal, &parent).await;
    let generated = generated_event(&terminal);
    let expected_event = ProjectionEventV1::from_json(&generated.delivery_event_json).unwrap();
    let target = seed_wait_target(&pool, &expected_event.name, expected_event.ts, true, None).await;
    let valkey = ValkeyFixture::new(target, expected_event.ts).await;
    valkey
        .save_wait_pause(&expected_event.name, expected_event.ts)
        .await;

    let delivery = claim_authenticated_delivery(&pool, &terminal, &generated, 1_000)
        .await
        .unwrap();
    let mut tampered_body = delivery.clone();
    tampered_body.event_json = r#"{"id":"forged","name":"forged/event","data":{},"ts":1}"#.into();
    tampered_body.event = serde_json::from_str(&tampered_body.event_json).unwrap();
    assert!(prepare_delivery(&pool, tampered_body, 1_000).await.is_err());
    assert_no_effects(&valkey).await;

    let mut tampered_tenant = delivery;
    tampered_tenant.account_id = Uuid::new_v4().to_string();
    assert!(
        prepare_delivery(&pool, tampered_tenant, 1_000)
            .await
            .is_err()
    );
    assert_no_effects(&valkey).await;
}
