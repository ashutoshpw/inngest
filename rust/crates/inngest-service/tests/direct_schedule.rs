//! Isolated direct schedule delivery against the real native run-state and
//! queue stores. These tests do not activate the service worker or the legacy
//! schedule effect dispatcher.
mod support;

use native_step_state::{
    queue_item::{Edge, Item, KIND_START, PayloadEdge, QueueItem, hash_id},
    queue_store::{QueueKeys, QueueStore},
    run_state::{CreateState, Created, Identifier, RunStateKeys, RunStateStore},
    schedule::{
        PreparedScheduleV1, RerunProvenanceV1, ScheduleBatch, ScheduleBatchEvent, ScheduleClient,
        ScheduleEvent, ScheduleSource, ScheduleSourceRerunV3, ScheduleSourceV1,
    },
};
use serde_json::{Value, value::RawValue};
use sha2::{Digest, Sha256};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use std::{path::PathBuf, process::Stdio, time::Instant};
use support::{Database, Store};

async fn restart_database(db: &mut Database) {
    db.pool.close().await;
    db.pool = SqlitePoolOptions::new()
        .max_connections(3)
        .connect_with(
            SqliteConnectOptions::new()
                .filename(&db.path)
                .busy_timeout(std::time::Duration::from_millis(200)),
        )
        .await
        .unwrap();
}

async fn restart_store(store: &mut Store) {
    store.child.kill().unwrap();
    store.child.wait().unwrap();

    let binary = std::env::var_os("NATIVE_SCHEDULE_VALKEY")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from("/home/ashutosh/.cache/valkey-8.0.11/source/src/valkey-server")
        });
    let port = store.config.address.port().to_string();
    let data_dir = store._dir.path().to_path_buf();
    store.child = std::process::Command::new(binary)
        .args(["--bind", "127.0.0.1", "--port"])
        .arg(port)
        .arg("--requirepass")
        .arg(&store.config.password)
        .args([
            "--appendonly",
            "yes",
            "--appendfsync",
            "always",
            "--save",
            "",
            "--dir",
        ])
        .arg(data_dir)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    let deadline = Instant::now() + std::time::Duration::from_secs(5);
    loop {
        if ScheduleClient::connect(&store.config).await.is_ok() {
            return;
        }
        assert!(Instant::now() < deadline, "Valkey did not reload its AOF");
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

fn direct_inputs(source: &ScheduleSourceV1, witness: &PreparedScheduleV1) -> CreateState {
    let metadata = witness.metadata();
    let identifier: Identifier = serde_json::from_str(metadata.get("id").unwrap()).unwrap();
    let context: Value = serde_json::from_str(metadata.get("ctx").unwrap()).unwrap();
    let context = context.as_object().unwrap().clone();
    let events: Vec<Box<RawValue>> = serde_json::from_str(witness.events()).unwrap();
    CreateState {
        identifier,
        events: events
            .iter()
            .map(|event| event.get().as_bytes().to_vec())
            .collect(),
        steps: Vec::new(),
        step_inputs: Vec::new(),
        request_version: metadata.get("rv").unwrap().parse().unwrap(),
        context: Some(context),
        span_id: metadata.get("sid").unwrap().clone(),
        scheduled_at_ms: source.scheduled_at_ms,
    }
}

async fn source_for(db: &Database, id: i64) -> ScheduleSourceV1 {
    let payload: String = sqlx::query_scalar("SELECT payload FROM native_outbox WHERE id = ?")
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
    ScheduleSourceV1::from_bytes(payload.as_bytes()).unwrap()
}

async fn seed_unique(db: &Database, store: &Store, event_name: &str) -> i64 {
    let mut client = ScheduleClient::connect(&store.config).await.unwrap();
    let now = client.server_time_ms().await.unwrap();
    let mut source = support::source(now);
    let run_id = ulid::Ulid::new();
    let scheduled_at_ms = now.max(run_id.timestamp_ms() as i64);
    source.identity.run_id = run_id.to_string();
    source.internal_event_id = ulid::Ulid::new().to_string();
    source.event.id = event_name.to_owned();
    source.received_at_ms = scheduled_at_ms;
    source.event.ts = scheduled_at_ms;
    source.scheduled_at_ms = scheduled_at_ms;
    let run_id = support::ulid(&source.identity.run_id);
    let event_id = support::ulid(&source.internal_event_id);
    sqlx::query(
        "INSERT INTO function_runs(run_id,function_id,function_version,event_id,workspace_id)
         VALUES (?,?,?,?,?)",
    )
    .bind(run_id.as_slice())
    .bind(&source.identity.function_id)
    .bind(i64::from(source.function.version))
    .bind(event_id.as_slice())
    .bind(&source.identity.env_id)
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO native_run_status(run_id,function_id,event_internal_id,status)
         VALUES (?,?,?,'queued')",
    )
    .bind(run_id.as_slice())
    .bind(&source.identity.function_id)
    .bind(event_id.as_slice())
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO events(internal_id,event_id,event_name,event_data,event_user,event_v,event_ts)
         VALUES (?,?,?,?,?,?,strftime('%Y-%m-%dT%H:%M:%fZ', ? / 1000.0,'unixepoch'))",
    )
    .bind(event_id.as_slice())
    .bind(&source.event.id)
    .bind(&source.event.name)
    .bind(source.event.data.to_string())
    .bind(source.event.user.to_string())
    .bind(&source.event.v)
    .bind(source.event.ts)
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload)
         VALUES (?,?,?,'schedule_run',?)",
    )
    .bind(&source.identity.account_id)
    .bind(&source.identity.env_id)
    .bind(format!("schedule:{}", source.identity.run_id))
    .bind(String::from_utf8(source.to_bytes().unwrap()).unwrap())
    .execute(&db.pool)
    .await
    .unwrap()
    .last_insert_rowid()
}

async fn add_consumed_cancel(db: &Database, outbox_id: i64, source: &ScheduleSourceV1) {
    sqlx::query("UPDATE native_run_owners SET owner = 'direct' WHERE outbox_id = ?")
        .bind(outbox_id)
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO native_pauses
           (run_id, step_id, function_id, account_id, event_name, trigger_event,
            created_at_ms, expires_at_ms, state, opcode, cancel)
         VALUES (?, 'cancel:0', ?, ?, NULL, '{}', ?, ?, 'consumed', 'WaitForEvent', 1)",
    )
    .bind(&source.identity.run_id)
    .bind(&source.identity.function_id)
    .bind(&source.identity.account_id)
    .bind(source.scheduled_at_ms)
    .bind(source.scheduled_at_ms + 60_000)
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT OR IGNORE INTO functions (id, app_id, name, slug, config)
         VALUES (?, ?, 'dispatch', 'dispatch', '{}')",
    )
    .bind(&source.identity.function_id)
    .bind(&source.identity.app_id)
    .execute(&db.pool)
    .await
    .unwrap();
}

async fn store_witness(
    db: &Database,
    store: &Store,
    id: i64,
    source: &ScheduleSourceV1,
) -> PreparedScheduleV1 {
    // Model a direct owner that selected the run before the first Valkey
    // effect, then crashed after the immutable witness commit. The expired
    // claim lets dispatch_next recover through the direct-only lane.
    sqlx::query("UPDATE native_run_owners SET owner = 'direct' WHERE outbox_id = ?")
        .bind(id)
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE native_outbox
         SET attempts = 1, claim_token = 'expired-direct-test-claim', claim_until_ms = 0
         WHERE id = ? AND attempts = 0 AND claim_token IS NULL",
    )
    .bind(id)
    .execute(&db.pool)
    .await
    .unwrap();
    let mut client = ScheduleClient::connect(&store.config).await.unwrap();
    let now = client.server_time_ms().await.unwrap();
    let witness =
        native_step_state::schedule::prepare_source(&ScheduleSource::PublicV1(source.clone()), now)
            .unwrap();
    let payload = String::from_utf8(witness.as_bytes().to_vec()).unwrap();
    sqlx::query("UPDATE native_outbox SET prepared_payload = ?, prepared_sha256 = ? WHERE id = ?")
        .bind(payload)
        .bind(witness.digest())
        .bind(id)
        .execute(&db.pool)
        .await
        .unwrap();
    witness
}

async fn seed_batched_schedule(
    db: &Database,
    store: &Store,
    suffix: &str,
) -> (i64, ScheduleSourceV1) {
    let mut client = ScheduleClient::connect(&store.config).await.unwrap();
    let now = client.server_time_ms().await.unwrap();
    let mut source = support::source(now);
    let run_id = ulid::Ulid::new();
    let run_id_text = run_id.to_string();
    let scheduled_at_ms = now.max(run_id.timestamp_ms() as i64);
    let primary_internal_id = ulid::Ulid::new().to_string();
    let batch_internal_id = ulid::Ulid::new().to_string();
    let batch_id = ulid::Ulid::new().to_string();
    source.identity.run_id = run_id_text;
    source.internal_event_id = primary_internal_id.clone();
    source.received_at_ms = scheduled_at_ms;
    source.scheduled_at_ms = scheduled_at_ms;
    source.event.ts = scheduled_at_ms;
    let batch_event = ScheduleEvent {
        id: format!("batch-event-{suffix}"),
        name: source.event.name.clone(),
        data: serde_json::json!({"batch": suffix}),
        ts: scheduled_at_ms,
        v: None,
        user: serde_json::json!({}),
        meta: None,
    };
    source.batch = Some(ScheduleBatch {
        id: batch_id.clone(),
        events: vec![ScheduleBatchEvent {
            internal_event_id: batch_internal_id.clone(),
            event: batch_event.clone(),
        }],
    });

    let run = support::ulid(&source.identity.run_id);
    let primary_event = support::ulid(&primary_internal_id);
    let batch = support::ulid(&batch_id);
    sqlx::query(
        "INSERT INTO function_runs(run_id,function_id,function_version,event_id,workspace_id,batch_id)
         VALUES (?,?,?,?,?,?)",
    )
    .bind(run.as_slice())
    .bind(&source.identity.function_id)
    .bind(i64::from(source.function.version))
    .bind(primary_event.as_slice())
    .bind(&source.identity.env_id)
    .bind(batch.as_slice())
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO native_run_status(run_id,function_id,event_internal_id,status)
         VALUES (?,?,?,'queued')",
    )
    .bind(run.as_slice())
    .bind(&source.identity.function_id)
    .bind(primary_event.as_slice())
    .execute(&db.pool)
    .await
    .unwrap();
    for (internal_id, event) in [
        (primary_internal_id.as_str(), &source.event),
        (batch_internal_id.as_str(), &batch_event),
    ] {
        sqlx::query(
            "INSERT INTO events(internal_id,event_id,event_name,event_data,event_user,event_v,event_ts)
             VALUES (?,?,?,?,?,?,strftime('%Y-%m-%dT%H:%M:%fZ', ? / 1000.0,'unixepoch'))",
        )
        .bind(support::ulid(internal_id).as_slice())
        .bind(&event.id)
        .bind(&event.name)
        .bind(event.data.to_string())
        .bind(event.user.to_string())
        .bind(&event.v)
        .bind(event.ts)
        .execute(&db.pool)
        .await
        .unwrap();
    }
    let outbox_id = sqlx::query(
        "INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload)
         VALUES (?,?,?,'schedule_run',?)",
    )
    .bind(&source.identity.account_id)
    .bind(&source.identity.env_id)
    .bind(format!("schedule:{}", source.identity.run_id))
    .bind(String::from_utf8(source.to_bytes().unwrap()).unwrap())
    .execute(&db.pool)
    .await
    .unwrap()
    .last_insert_rowid();
    (outbox_id, source)
}

async fn assert_batched_schedule_recovered(
    db: &mut Database,
    store: &mut Store,
    outbox_id: i64,
    source: &ScheduleSourceV1,
    witness: &PreparedScheduleV1,
    interrupt_after_queue: bool,
) {
    assert!(
        source
            .batch
            .as_ref()
            .is_some_and(|batch| !batch.events.is_empty()),
        "the fixture must exercise an active batched schedule"
    );
    let witness_bytes = witness.as_bytes().to_vec();
    let witness_digest = witness.digest().to_owned();
    let expected_state_id: Identifier =
        serde_json::from_str(witness.metadata().get("id").unwrap()).unwrap();
    let witness_item: QueueItem = serde_json::from_str(witness.queue_item()).unwrap();
    assert!(expected_state_id.batch_id.is_none());
    assert!(witness_item.data.identifier.batch_id.is_none());

    if interrupt_after_queue {
        // The schedule dispatcher has already written the real Valkey run
        // state and start item when this existing SQL fault seam stops its
        // outbox acknowledgement transaction.
        sqlx::query(
            "CREATE TRIGGER fail_direct_schedule_ack BEFORE UPDATE OF outcome ON native_outbox
             BEGIN SELECT RAISE(ABORT, 'injected schedule acknowledgement failure'); END",
        )
        .execute(&db.pool)
        .await
        .unwrap();
        let connection = store.connection().await;
        let interrupted = inngest_service::schedule_dispatch::direct::DirectScheduleConsumer::new(
            db.pool.clone(),
            connection,
        );
        let error = interrupted
            .dispatch_next()
            .await
            .expect_err("the injected SQLite trigger must fail the outbox acknowledgement");
        let error_debug = format!("{error:?}");
        assert!(
            error_debug.contains("injected schedule acknowledgement failure"),
            "expected the injected SQLite acknowledgement error, got {error_debug}"
        );
        drop(interrupted);
        sqlx::query("DROP TRIGGER fail_direct_schedule_ack")
            .execute(&db.pool)
            .await
            .unwrap();
        let outcome: Option<String> =
            sqlx::query_scalar("SELECT outcome FROM native_outbox WHERE id=?")
                .bind(outbox_id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
        assert_eq!(
            outcome, None,
            "the failed acknowledgement must leave outcome unset"
        );
    } else {
        // Model the process stopping after the exact pre-change legacy run
        // state has reached Valkey and before the queue write begins.
        let connection = store.connection().await;
        let state = RunStateStore::new(connection.clone(), RunStateKeys::default());
        assert!(matches!(
            state.create(direct_inputs(source, witness)).await.unwrap(),
            Created::New(_)
        ));
        drop(state);
        drop(connection);
    }

    let connection = store.connection().await;
    let state = RunStateStore::new(connection.clone(), RunStateKeys::default());
    let queue = QueueStore::new(connection.clone(), QueueKeys::default());
    assert!(state.exists(&source.identity.run_id).await.unwrap());
    let jobs_after_interrupt = queue
        .run_jobs(&source.identity.run_id, &source.identity.env_id)
        .await
        .unwrap();
    assert_eq!(
        jobs_after_interrupt.len(),
        if interrupt_after_queue { 1 } else { 0 }
    );
    if let Some(job) = jobs_after_interrupt.first() {
        assert_eq!(job.id, witness.item_id());
        assert_eq!(job.data.identifier, witness_item.data.identifier);
        assert!(job.data.identifier.batch_id.is_none());
    }
    let before_restart: (String, String) =
        sqlx::query_as("SELECT prepared_payload,prepared_sha256 FROM native_outbox WHERE id=?")
            .bind(outbox_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(before_restart.0.as_bytes(), witness_bytes);
    assert_eq!(before_restart.1, witness_digest);
    drop(queue);
    drop(state);
    drop(connection);

    restart_store(store).await;
    restart_database(db).await;

    let reloaded_connection = store.connection().await;
    let reloaded_state = RunStateStore::new(reloaded_connection.clone(), RunStateKeys::default());
    let reloaded_queue = QueueStore::new(reloaded_connection.clone(), QueueKeys::default());
    assert!(
        reloaded_state
            .exists(&source.identity.run_id)
            .await
            .unwrap()
    );
    let reloaded_jobs = reloaded_queue
        .run_jobs(&source.identity.run_id, &source.identity.env_id)
        .await
        .unwrap();
    assert_eq!(
        reloaded_jobs.len(),
        if interrupt_after_queue { 1 } else { 0 },
        "Valkey AOF reload must preserve the interrupted queue state"
    );
    if let Some(job) = reloaded_jobs.first() {
        assert_eq!(job.id, witness.item_id());
        assert_eq!(job.data.identifier, witness_item.data.identifier);
        assert!(job.data.identifier.batch_id.is_none());
    }
    let retained_witness: (String, String) =
        sqlx::query_as("SELECT prepared_payload,prepared_sha256 FROM native_outbox WHERE id=?")
            .bind(outbox_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(retained_witness.0.as_bytes(), witness_bytes);
    assert_eq!(retained_witness.1, witness_digest);
    drop(reloaded_queue);
    drop(reloaded_state);
    drop(reloaded_connection);

    if interrupt_after_queue {
        sqlx::query("UPDATE native_outbox SET claim_until_ms=0 WHERE id=?")
            .bind(outbox_id)
            .execute(&db.pool)
            .await
            .unwrap();
    }
    let restarted_connection = store.connection().await;
    let restarted = inngest_service::schedule_dispatch::direct::DirectScheduleConsumer::new(
        db.pool.clone(),
        restarted_connection.clone(),
    );
    assert_eq!(
        restarted.dispatch_next().await.unwrap(),
        inngest_service::schedule_dispatch::direct::DirectScheduleOutcome::Applied { outbox_id }
    );
    drop(restarted);

    let state = RunStateStore::new(restarted_connection.clone(), RunStateKeys::default());
    let queue = QueueStore::new(restarted_connection, QueueKeys::default());
    let run = state.load_state(&source.identity.run_id).await.unwrap();
    assert_eq!(run.metadata.identifier, expected_state_id);
    assert!(run.metadata.identifier.batch_id.is_none());
    assert_eq!(
        run.events,
        serde_json::from_str::<Vec<Box<RawValue>>>(witness.events())
            .unwrap()
            .iter()
            .map(|event| event.get().to_owned())
            .collect::<Vec<_>>()
    );
    let jobs = queue
        .run_jobs(&source.identity.run_id, &source.identity.env_id)
        .await
        .unwrap();
    assert_eq!(jobs.len(), 1, "recovery must leave one start item");
    assert_eq!(jobs[0].id, witness.item_id());
    assert_eq!(jobs[0].data.identifier, witness_item.data.identifier);
    assert!(jobs[0].data.identifier.batch_id.is_none());
    assert_eq!(jobs[0].data.kind, KIND_START);
    let after_restart: (String, String, Option<String>, Option<String>, i64) = sqlx::query_as(
        "SELECT prepared_payload,prepared_sha256,outcome,recovery_halt,had_unknown
         FROM native_outbox WHERE id=?",
    )
    .bind(outbox_id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(after_restart.0.as_bytes(), witness_bytes);
    assert_eq!(after_restart.1, witness_digest);
    assert_eq!(after_restart.2.as_deref(), Some("applied"));
    assert_eq!(after_restart.3, None, "recovery must not halt");
    assert_eq!(after_restart.4, 0);
}

async fn reserve_foreign_queue_item(
    store: &Store,
    source: &ScheduleSourceV1,
) -> redis::aio::MultiplexedConnection {
    let connection = store.connection().await;
    let queue = QueueStore::new(connection.clone(), QueueKeys::default());
    let logical = format!(
        "{}-{}",
        hash_id(&source.identity.function_id),
        hash_id(&source.event.id)
    );
    let foreign_id = "01JQDAE4RQF8MBCR55T5AK4KXV";
    let foreign = Item {
        job_id: Some(format!("{}:{logical}", source.identity.function_id)),
        group_id: "00000000-0000-4000-8000-000000000001".into(),
        env_id: source.identity.env_id.clone(),
        kind: KIND_START.into(),
        identifier: Identifier {
            run_id: foreign_id.into(),
            function_id: source.identity.function_id.clone(),
            function_version: i64::from(source.function.version),
            event_id: source.internal_event_id.clone(),
            event_ids: vec![source.internal_event_id.clone()],
            account_id: source.identity.account_id.clone(),
            env_id: source.identity.env_id.clone(),
            app_id: source.identity.app_id.clone(),
            ..Identifier::default()
        },
        payload: Some(
            serde_json::value::to_raw_value(&PayloadEdge {
                edge: Edge {
                    incoming: "$trigger".into(),
                    outgoing: String::new(),
                    ..Edge::default()
                },
            })
            .unwrap(),
        ),
        ..Item::default()
    };
    let mut client = ScheduleClient::connect(&store.config).await.unwrap();
    let now = client.server_time_ms().await.unwrap();
    queue
        .enqueue(foreign, source.scheduled_at_ms, now, None)
        .await
        .unwrap();
    connection
}

#[tokio::test]
async fn direct_schedule_creates_native_state_and_start_item_then_applies_outbox() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let outbox_id = db.seed(&store, "direct-created").await;
    let source = source_for(&db, outbox_id).await;
    let connection = store.connection().await;
    let state = RunStateStore::new(connection.clone(), RunStateKeys::default());
    let queue = QueueStore::new(connection.clone(), QueueKeys::default());
    let consumer = inngest_service::schedule_dispatch::direct::DirectScheduleConsumer::new(
        db.pool.clone(),
        connection,
    );

    assert_eq!(
        consumer.dispatch_next().await.unwrap(),
        inngest_service::schedule_dispatch::direct::DirectScheduleOutcome::Applied { outbox_id }
    );
    let owner: String =
        sqlx::query_scalar("SELECT owner FROM native_run_owners WHERE outbox_id = ?")
            .bind(outbox_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(owner, "direct");
    let run = state.load_state(&source.identity.run_id).await.unwrap();
    assert_eq!(
        run.metadata.identifier.function_id,
        source.identity.function_id
    );
    assert_eq!(run.events.len(), 1);
    let jobs = queue
        .run_jobs(&source.identity.run_id, &source.identity.env_id)
        .await
        .unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].data.kind, KIND_START);
    assert_eq!(jobs[0].data.identifier.run_id, source.identity.run_id);

    let outcome: Option<String> =
        sqlx::query_scalar("SELECT outcome FROM native_outbox WHERE id = ?")
            .bind(outbox_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(outcome.as_deref(), Some("applied"));
}

#[tokio::test]
async fn direct_schedule_uses_batch_id_for_prepared_queue_identity() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let mut client = ScheduleClient::connect(&store.config).await.unwrap();
    let now = client.server_time_ms().await.unwrap();
    let mut source = support::source(now);
    let batch_id = "01JQDAE4RQF8MBCR55T5AK4KXW";
    let extra_internal_id = "01JQDAE4RQF8MBCR55T5AK4KXX";
    let extra_event = ScheduleEvent {
        id: "event-second".into(),
        name: source.event.name.clone(),
        data: serde_json::json!({"idx": 2}),
        ts: source.event.ts,
        v: None,
        user: serde_json::json!({}),
        meta: None,
    };
    source.batch = Some(ScheduleBatch {
        id: batch_id.into(),
        events: vec![ScheduleBatchEvent {
            internal_event_id: extra_internal_id.into(),
            event: extra_event,
        }],
    });
    let run_id = support::ulid(&source.identity.run_id);
    let first_event_id = support::ulid(&source.internal_event_id);
    let batch_id_bytes = support::ulid(batch_id);
    sqlx::query(
        "INSERT INTO function_runs(run_id,function_id,function_version,event_id,workspace_id,batch_id)
         VALUES (?,?,?,?,?,?)",
    )
    .bind(run_id.as_slice())
    .bind(&source.identity.function_id)
    .bind(i64::from(source.function.version))
    .bind(first_event_id.as_slice())
    .bind(&source.identity.env_id)
    .bind(batch_id_bytes.as_slice())
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO native_run_status(run_id,function_id,event_internal_id,status)
         VALUES (?,?,?,'queued')",
    )
    .bind(run_id.as_slice())
    .bind(&source.identity.function_id)
    .bind(first_event_id.as_slice())
    .execute(&db.pool)
    .await
    .unwrap();
    for (internal_id, event) in [
        (source.internal_event_id.as_str(), &source.event),
        (
            extra_internal_id,
            &source.batch.as_ref().unwrap().events[0].event,
        ),
    ] {
        sqlx::query(
            "INSERT INTO events(internal_id,event_id,event_name,event_data,event_user,event_v,event_ts)
             VALUES (?,?,?,?,?,?,strftime('%Y-%m-%dT%H:%M:%fZ', ? / 1000.0,'unixepoch'))",
        )
        .bind(support::ulid(internal_id).as_slice())
        .bind(&event.id)
        .bind(&event.name)
        .bind(event.data.to_string())
        .bind(event.user.to_string())
        .bind(&event.v)
        .bind(event.ts)
        .execute(&db.pool)
        .await
        .unwrap();
    }
    let outbox_id = sqlx::query(
        "INSERT INTO native_outbox(account_id,workspace_id,dedupe_key,kind,payload)
         VALUES (?,?,?,'schedule_run',?)",
    )
    .bind(&source.identity.account_id)
    .bind(&source.identity.env_id)
    .bind(format!("schedule:{}", source.identity.run_id))
    .bind(String::from_utf8(source.to_bytes().unwrap()).unwrap())
    .execute(&db.pool)
    .await
    .unwrap()
    .last_insert_rowid();

    let connection = store.connection().await;
    let state = RunStateStore::new(connection.clone(), RunStateKeys::default());
    let queue = QueueStore::new(connection.clone(), QueueKeys::default());
    let consumer = inngest_service::schedule_dispatch::direct::DirectScheduleConsumer::new(
        db.pool.clone(),
        connection,
    );

    assert_eq!(
        consumer.dispatch_next().await.unwrap(),
        inngest_service::schedule_dispatch::direct::DirectScheduleOutcome::Applied { outbox_id }
    );
    let run = state.load_state(&source.identity.run_id).await.unwrap();
    assert_eq!(run.events.len(), 2);
    let jobs = queue
        .run_jobs(&source.identity.run_id, &source.identity.env_id)
        .await
        .unwrap();
    assert_eq!(jobs.len(), 1);
    let logical_key = format!(
        "{}-{}",
        hash_id(&source.identity.function_id),
        hash_id(batch_id)
    );
    let expected_job = format!("{}:{logical_key}", source.identity.function_id);
    assert_eq!(jobs[0].id, hash_id(&expected_job));
    assert_eq!(
        jobs[0].data.identifier.event_ids,
        vec![source.internal_event_id, extra_internal_id.into()]
    );
}

#[tokio::test]
async fn direct_schedule_claims_cron_timer_source_through_native_owner_lane() {
    // `cron::fire_due` publishes this timer-shaped public source through the
    // normal schedule outbox; DirectScheduleConsumer must CAS its legacy
    // default owner before creating the native state and start item.
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let mut client = ScheduleClient::connect(&store.config).await.unwrap();
    let now = client.server_time_ms().await.unwrap();
    let mut source = support::source(now);
    let expression = "* * * * *";
    let scheduled_at = "2026-12-27T14:00:00Z";
    let fire_at = "2026-12-27T14:00:00Z";
    source.event.id = scheduled_at.into();
    source.event.name = native_step_state::schedule::CRON_EVENT_NAME.into();
    source.event.data = serde_json::json!({
        "cron": expression,
        "scheduledAt": scheduled_at,
        "fireAt": fire_at,
    });
    source.event.ts = now;
    source.received_at_ms = now;
    source.scheduled_at_ms = now;

    let run_id = support::ulid(&source.identity.run_id);
    let internal_event_id = support::ulid(&source.internal_event_id);
    sqlx::query(
        "INSERT INTO function_runs
         (run_id, function_id, function_version, trigger_type, event_id, workspace_id, cron)
         VALUES (?, ?, ?, 'event', ?, ?, ?)",
    )
    .bind(run_id.as_slice())
    .bind(&source.identity.function_id)
    .bind(i64::from(source.function.version))
    .bind(internal_event_id.as_slice())
    .bind(&source.identity.env_id)
    .bind(expression)
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO native_run_status(run_id, function_id, event_internal_id, status)
         VALUES (?, ?, ?, 'queued')",
    )
    .bind(run_id.as_slice())
    .bind(&source.identity.function_id)
    .bind(internal_event_id.as_slice())
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO events(internal_id, event_id, event_name, event_data, event_user, event_v, event_ts)
         VALUES (?, ?, ?, ?, ?, ?, strftime('%Y-%m-%dT%H:%M:%fZ', ? / 1000.0, 'unixepoch'))",
    )
    .bind(internal_event_id.as_slice())
    .bind(&source.event.id)
    .bind(&source.event.name)
    .bind(source.event.data.to_string())
    .bind(source.event.user.to_string())
    .bind(&source.event.v)
    .bind(source.event.ts)
    .execute(&db.pool)
    .await
    .unwrap();
    let outbox_id = sqlx::query(
        "INSERT INTO native_outbox(account_id, workspace_id, dedupe_key, kind, payload, available_at)
         VALUES (?, ?, ?, 'schedule_run', ?, strftime('%Y-%m-%d %H:%M:%f', ? / 1000.0, 'unixepoch'))",
    )
    .bind(&source.identity.account_id)
    .bind(&source.identity.env_id)
    .bind(format!("schedule:{}", source.identity.run_id))
    .bind(String::from_utf8(source.to_bytes().unwrap()).unwrap())
    .bind(now)
    .execute(&db.pool)
    .await
    .unwrap()
    .last_insert_rowid();

    let connection = store.connection().await;
    let state = RunStateStore::new(connection.clone(), RunStateKeys::default());
    let consumer = inngest_service::schedule_dispatch::direct::DirectScheduleConsumer::new(
        db.pool.clone(),
        connection,
    );
    assert_eq!(
        consumer.dispatch_next().await.unwrap(),
        inngest_service::schedule_dispatch::direct::DirectScheduleOutcome::Applied { outbox_id }
    );
    let owner: String =
        sqlx::query_scalar("SELECT owner FROM native_run_owners WHERE outbox_id = ?")
            .bind(outbox_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(owner, "direct");
    assert_eq!(
        state
            .load_state(&source.identity.run_id)
            .await
            .unwrap()
            .metadata
            .identifier
            .run_id,
        source.identity.run_id
    );
}

#[tokio::test]
async fn direct_schedule_blocks_owner_run_id_mismatch_before_native_effects() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let original_id = db.seed(&store, "owner-binding-original").await;
    let source = source_for(&db, original_id).await;
    let wrong_run_id = "01JQDAE4RQF8MBCR55T5AK4KXW";
    assert_ne!(source.identity.run_id, wrong_run_id);

    sqlx::query("UPDATE native_outbox SET available_at = '2100-01-01' WHERE id = ?")
        .bind(original_id)
        .execute(&db.pool)
        .await
        .unwrap();
    let bad_id = sqlx::query(
        "INSERT INTO native_outbox (account_id, workspace_id, dedupe_key, kind, payload)
         VALUES (?, ?, ?, 'schedule_run', ?)",
    )
    .bind(&source.identity.account_id)
    .bind(&source.identity.env_id)
    .bind(format!("schedule:{wrong_run_id}"))
    .bind(String::from_utf8(source.to_bytes().unwrap()).unwrap())
    .execute(&db.pool)
    .await
    .unwrap()
    .last_insert_rowid();
    let connection = store.connection().await;
    let state = RunStateStore::new(connection.clone(), RunStateKeys::default());
    let queue = QueueStore::new(connection.clone(), QueueKeys::default());
    let consumer = inngest_service::schedule_dispatch::direct::DirectScheduleConsumer::new(
        db.pool.clone(),
        connection,
    );

    assert_eq!(
        consumer.dispatch_next().await.unwrap(),
        inngest_service::schedule_dispatch::direct::DirectScheduleOutcome::Blocked {
            outbox_id: bad_id,
        }
    );
    assert!(matches!(
        state.load_state(&source.identity.run_id).await,
        Err(native_step_state::run_state::RunStateError::RunNotFound)
    ));
    assert!(
        queue
            .run_jobs(&source.identity.run_id, &source.identity.env_id)
            .await
            .unwrap()
            .is_empty()
    );
    let owner: String =
        sqlx::query_scalar("SELECT owner FROM native_run_owners WHERE outbox_id = ?")
            .bind(bad_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(owner, "direct");
}

#[tokio::test]
async fn direct_schedule_replays_state_to_queue_gap_from_persisted_witness() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let outbox_id = db.seed(&store, "direct-gap").await;
    let source = source_for(&db, outbox_id).await;
    let witness = store_witness(&db, &store, outbox_id, &source).await;
    let connection = store.connection().await;
    let state = RunStateStore::new(connection.clone(), RunStateKeys::default());
    let created = state
        .create(direct_inputs(&source, &witness))
        .await
        .unwrap();
    assert!(matches!(created, Created::New(_)));

    let consumer = inngest_service::schedule_dispatch::direct::DirectScheduleConsumer::new(
        db.pool.clone(),
        connection.clone(),
    );
    assert_eq!(
        consumer.dispatch_next().await.unwrap(),
        inngest_service::schedule_dispatch::direct::DirectScheduleOutcome::Applied { outbox_id }
    );
    let queue = QueueStore::new(connection, QueueKeys::default());
    let jobs = queue
        .run_jobs(&source.identity.run_id, &source.identity.env_id)
        .await
        .unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].data.identifier.run_id, source.identity.run_id);
}

#[tokio::test]
async fn direct_schedule_recovers_prechange_batches_after_lost_state_and_queue_acks() {
    let mut store = Store::start().await;
    let mut db = Database::open(&store).await;

    let (state_outbox_id, state_source) = seed_batched_schedule(&db, &store, "state-crash").await;
    let state_witness = store_witness(&db, &store, state_outbox_id, &state_source).await;
    assert_batched_schedule_recovered(
        &mut db,
        &mut store,
        state_outbox_id,
        &state_source,
        &state_witness,
        false,
    )
    .await;

    let (queue_outbox_id, queue_source) = seed_batched_schedule(&db, &store, "queue-crash").await;
    let queue_witness = store_witness(&db, &store, queue_outbox_id, &queue_source).await;
    assert_batched_schedule_recovered(
        &mut db,
        &mut store,
        queue_outbox_id,
        &queue_source,
        &queue_witness,
        true,
    )
    .await;
}

#[tokio::test]
async fn direct_schedule_halts_when_existing_run_state_disagrees_with_witness() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let outbox_id = db.seed(&store, "direct-state-mismatch").await;
    let source = source_for(&db, outbox_id).await;
    let witness = store_witness(&db, &store, outbox_id, &source).await;
    let connection = store.connection().await;
    let state = RunStateStore::new(connection.clone(), RunStateKeys::default());
    let mut conflicting = direct_inputs(&source, &witness);
    conflicting
        .context
        .as_mut()
        .unwrap()
        .insert("out-of-band".into(), serde_json::Value::Bool(true));
    assert!(matches!(
        state.create(conflicting).await.unwrap(),
        Created::New(_)
    ));

    let consumer = inngest_service::schedule_dispatch::direct::DirectScheduleConsumer::new(
        db.pool.clone(),
        connection,
    );
    assert!(matches!(
        consumer.dispatch_next().await,
        Err(inngest_service::schedule_dispatch::direct::DirectScheduleError::Invariant)
    ));
    let recovery_halt: Option<String> =
        sqlx::query_scalar("SELECT recovery_halt FROM native_outbox WHERE id = ?")
            .bind(outbox_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        recovery_halt.as_deref(),
        Some("direct_schedule_existing_state_mismatch")
    );
    let outcome: Option<String> =
        sqlx::query_scalar("SELECT outcome FROM native_outbox WHERE id = ?")
            .bind(outbox_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(outcome, None);
}

#[tokio::test]
async fn direct_schedule_refuses_foreign_queue_item_collision_and_skips_sql_run() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let outbox_id = db.seed(&store, "direct-collision").await;
    let source = source_for(&db, outbox_id).await;
    let connection = reserve_foreign_queue_item(&store, &source).await;
    let state = RunStateStore::new(connection.clone(), RunStateKeys::default());
    let consumer = inngest_service::schedule_dispatch::direct::DirectScheduleConsumer::new(
        db.pool.clone(),
        connection,
    );
    assert_eq!(
        consumer.dispatch_next().await.unwrap(),
        inngest_service::schedule_dispatch::direct::DirectScheduleOutcome::Skipped { outbox_id }
    );
    let status: String =
        sqlx::query_scalar("SELECT status FROM native_run_status WHERE run_id = ?")
            .bind(support::ulid(&source.identity.run_id).as_slice())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(status, "skipped");
    let runs: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM function_runs WHERE run_id = ?")
        .bind(support::ulid(&source.identity.run_id).as_slice())
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(runs, 0);
    assert!(!state.exists(&source.identity.run_id).await.unwrap());
}

#[tokio::test]
async fn direct_schedule_preserves_preexisting_unprogressed_state_on_foreign_queue_collision() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let outbox_id = db.seed(&store, "direct-preexisting-collision").await;
    let source = source_for(&db, outbox_id).await;
    let witness = store_witness(&db, &store, outbox_id, &source).await;
    let connection = store.connection().await;
    let state = RunStateStore::new(connection.clone(), RunStateKeys::default());
    assert!(matches!(
        state
            .create(direct_inputs(&source, &witness))
            .await
            .unwrap(),
        Created::New(_)
    ));
    drop(connection);

    let connection = reserve_foreign_queue_item(&store, &source).await;
    let state = RunStateStore::new(connection.clone(), RunStateKeys::default());
    let consumer = inngest_service::schedule_dispatch::direct::DirectScheduleConsumer::new(
        db.pool.clone(),
        connection,
    );
    assert_eq!(
        consumer.dispatch_next().await.unwrap(),
        inngest_service::schedule_dispatch::direct::DirectScheduleOutcome::Applied { outbox_id }
    );
    assert!(state.exists(&source.identity.run_id).await.unwrap());
}

#[tokio::test]
async fn one_cancel_batch_leaves_older_cancellation_behind_survivor_start() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let cancelled_id = db.seed(&store, "direct-cancel-batch").await;
    let cancelled_source = source_for(&db, cancelled_id).await;
    add_consumed_cancel(&db, cancelled_id, &cancelled_source).await;
    let remaining_cancelled_id = seed_unique(&db, &store, "remaining-cancel").await;
    let remaining_cancelled_source = source_for(&db, remaining_cancelled_id).await;
    add_consumed_cancel(&db, remaining_cancelled_id, &remaining_cancelled_source).await;
    let normal_id = db.seed(&store, "unrelated").await;
    let normal_source = source_for(&db, normal_id).await;

    let connection = store.connection().await;
    let state = RunStateStore::new(connection.clone(), RunStateKeys::default());
    let queue = QueueStore::new(connection.clone(), QueueKeys::default());
    let consumer = inngest_service::schedule_dispatch::direct::DirectScheduleConsumer::new(
        db.pool.clone(),
        connection,
    );

    assert_eq!(
        consumer.dispatch_cancelled_batch().await.unwrap(),
        vec![
            inngest_service::schedule_dispatch::direct::DirectScheduleOutcome::Applied {
                outbox_id: cancelled_id,
            }
        ]
    );
    let terminal: String =
        sqlx::query_scalar("SELECT status FROM function_finishes WHERE run_id = ?")
            .bind(support::ulid(&cancelled_source.identity.run_id).as_slice())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(terminal, "Cancelled");
    assert!(
        !state
            .exists(&cancelled_source.identity.run_id)
            .await
            .unwrap()
    );
    assert!(
        queue
            .run_jobs(
                &cancelled_source.identity.run_id,
                &cancelled_source.identity.env_id
            )
            .await
            .unwrap()
            .is_empty()
    );
    let remaining_finishes: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM function_finishes WHERE run_id = ?")
            .bind(support::ulid(&remaining_cancelled_source.identity.run_id).as_slice())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        remaining_finishes, 0,
        "the one-item lane left a cancel queued"
    );
    let remaining_attempts: i64 =
        sqlx::query_scalar("SELECT attempts FROM native_outbox WHERE id = ?")
            .bind(remaining_cancelled_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(remaining_attempts, 0);

    assert_eq!(
        consumer.dispatch_next().await.unwrap(),
        inngest_service::schedule_dispatch::direct::DirectScheduleOutcome::Applied {
            outbox_id: normal_id,
        }
    );
    assert!(state.exists(&normal_source.identity.run_id).await.unwrap());
}

#[tokio::test]
async fn existing_start_hands_cancelled_claim_to_live_start_consumer() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let outbox_id = db.seed(&store, "direct-existing-start-cancel").await;
    let source = source_for(&db, outbox_id).await;
    let witness = store_witness(&db, &store, outbox_id, &source).await;

    let connection = store.connection().await;
    let state = RunStateStore::new_direct(connection.clone(), RunStateKeys::default());
    let queue = QueueStore::new_direct(connection.clone(), QueueKeys::default());
    assert!(matches!(
        state
            .create(direct_inputs(&source, &witness))
            .await
            .unwrap(),
        Created::New(_)
    ));
    let queue_item: QueueItem = serde_json::from_str(witness.queue_item()).unwrap();
    let logical = format!(
        "{}-{}",
        hash_id(&source.identity.function_id),
        hash_id(&source.event.id)
    );
    let mut item = queue_item.data;
    item.job_id = Some(format!("{}:{logical}", source.identity.function_id));
    let mut client = ScheduleClient::connect(&store.config).await.unwrap();
    let now = client.server_time_ms().await.unwrap();
    queue
        .enqueue(item, source.scheduled_at_ms, now, None)
        .await
        .unwrap();
    add_consumed_cancel(&db, outbox_id, &source).await;

    let consumer = inngest_service::schedule_dispatch::direct::DirectScheduleConsumer::new(
        db.pool.clone(),
        connection,
    );
    assert_eq!(
        consumer.dispatch_next().await.unwrap(),
        inngest_service::schedule_dispatch::direct::DirectScheduleOutcome::NeedsClaim { outbox_id }
    );
    assert!(state.exists(&source.identity.run_id).await.unwrap());
    assert_eq!(
        queue
            .run_jobs(&source.identity.run_id, &source.identity.env_id)
            .await
            .unwrap()
            .len(),
        1
    );
    let finishes: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM function_finishes WHERE run_id = ?")
            .bind(support::ulid(&source.identity.run_id).as_slice())
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        finishes, 0,
        "the existing start won the cancellation handoff"
    );
}

#[tokio::test]
async fn direct_schedule_rejects_rerun_with_changed_parent_before_native_effects() {
    let store = Store::start().await;
    let db = Database::open(&store).await;
    let parent_id = db.seed(&store, "rerun-parent").await;
    let parent = source_for(&db, parent_id).await;
    let parent_payload: String =
        sqlx::query_scalar("SELECT payload FROM native_outbox WHERE id = ?")
            .bind(parent_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    let mut parent_source_sha256 = format!("{:x}", Sha256::digest(parent_payload.as_bytes()));
    let mut digest_bytes = parent_source_sha256.into_bytes();
    digest_bytes[0] = if digest_bytes[0] == b'0' { b'1' } else { b'0' };
    parent_source_sha256 = String::from_utf8(digest_bytes).unwrap();
    sqlx::query("UPDATE native_run_owners SET owner = 'direct' WHERE outbox_id = ?")
        .bind(parent_id)
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE native_outbox SET available_at = '2100-01-01' WHERE id = ?")
        .bind(parent_id)
        .execute(&db.pool)
        .await
        .unwrap();

    let child_run_id = "01JQDAE4RQF8MBCR55T5AK4KXW";
    let mut child_schedule = parent.clone();
    child_schedule.identity.run_id = child_run_id.into();
    let child = ScheduleSource::RerunV3(Box::new(ScheduleSourceRerunV3 {
        v: 3,
        schedule: child_schedule,
        rerun: RerunProvenanceV1 {
            source_run_id: parent.identity.run_id.clone(),
            original_run_id: parent.identity.run_id.clone(),
            parent_outbox_id: parent_id,
            // Keep the digest syntactically valid but bind it to different
            // source bytes, so dispatch must reject the parent chain.
            parent_source_sha256,
            parent_schedule_sha256: None,
        },
        from_step: None,
        debug_session_id: None,
        debug_run_id: None,
    }));
    let child_payload = String::from_utf8(child.to_bytes().unwrap()).unwrap();
    let child_run = support::ulid(child_run_id);
    let parent_run = support::ulid(&parent.identity.run_id);
    let event_id = support::ulid(&parent.internal_event_id);
    sqlx::query(
        "INSERT INTO function_runs
         (run_id, function_id, function_version, trigger_type, event_id,
          original_run_id, workspace_id)
         VALUES (?, ?, ?, 'event', ?, ?, ?)",
    )
    .bind(child_run.as_slice())
    .bind(&parent.identity.function_id)
    .bind(i64::from(parent.function.version))
    .bind(event_id.as_slice())
    .bind(parent_run.as_slice())
    .bind(&parent.identity.env_id)
    .execute(&db.pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO native_run_status(run_id, function_id, event_internal_id, status)
         VALUES (?, ?, ?, 'queued')",
    )
    .bind(child_run.as_slice())
    .bind(&parent.identity.function_id)
    .bind(event_id.as_slice())
    .execute(&db.pool)
    .await
    .unwrap();
    let child_outbox_id = sqlx::query(
        "INSERT INTO native_outbox(account_id, workspace_id, dedupe_key, kind, payload)
         VALUES (?, ?, ?, 'schedule_run', ?)",
    )
    .bind(&parent.identity.account_id)
    .bind(&parent.identity.env_id)
    .bind(format!("schedule:{child_run_id}"))
    .bind(child_payload)
    .execute(&db.pool)
    .await
    .unwrap()
    .last_insert_rowid();

    let connection = store.connection().await;
    let state = RunStateStore::new(connection.clone(), RunStateKeys::default());
    let queue = QueueStore::new(connection.clone(), QueueKeys::default());
    let consumer = inngest_service::schedule_dispatch::direct::DirectScheduleConsumer::new(
        db.pool.clone(),
        connection,
    );

    assert!(matches!(
        consumer.dispatch_next().await,
        Err(inngest_service::schedule_dispatch::direct::DirectScheduleError::Invariant)
    ));
    assert!(matches!(
        state.load_state(child_run_id).await,
        Err(native_step_state::run_state::RunStateError::RunNotFound)
    ));
    assert!(
        queue
            .run_jobs(child_run_id, &parent.identity.env_id)
            .await
            .unwrap()
            .is_empty()
    );
    let (halt, outcome): (Option<String>, Option<String>) =
        sqlx::query_as("SELECT recovery_halt, outcome FROM native_outbox WHERE id = ?")
            .bind(child_outbox_id)
            .fetch_one(&db.pool)
            .await
            .unwrap();
    assert_eq!(halt.as_deref(), Some("rerun_parent_binding_mismatch"));
    assert_eq!(outcome, None);
}
