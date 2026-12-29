//! The executor over Go's run state and queue on a real Valkey, driven by the
//! queue consumer and answered with decoded SDK responses.
use inngest_service::executor::{
    Executor, Handled, Reply, Run,
    gateway::{GatewayClient, GatewayKind, GatewayRequest, GatewayResponse, GatewayTransportError},
    invoke_direct::{InvokeCompletionBridge, SqliteInvokeCompletionBridge, SqliteInvokePublisher},
};
use native_step_state::pause_store::{PauseKeys, PauseStore};
use native_step_state::queue_consumer::{ConsumerOptions, Retry, consume};
use native_step_state::queue_item::{
    Item, KIND_EDGE, KIND_EDGE_ERROR, KIND_PAUSE, KIND_SLEEP, PayloadPauseTimeout, hash_id,
};
use native_step_state::queue_store::{QueueKeys, QueueStore};
use native_step_state::{
    RunIdentity,
    run_state::{CreateState, Identifier, RunStateKeys, RunStateStore},
    schedule::{ScheduleEvent, ScheduleFunction, ScheduleSource, ScheduleSourceV1},
};
use redis::aio::MultiplexedConnection;
use sdk_transport::sdk_http::SdkHttpResponse;
use sdk_transport::sdk_response::{self, GeneratorOpcode, SdkDisposition};
use serde_json::{Value, json, value::RawValue};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::oneshot;
use ulid::Ulid;
use uuid::Uuid;

#[path = "../../native-step-state/tests/common/mod.rs"]
mod common;
use common::{Valkey, valkey};

const FUNCTION: &str = "11222222-2222-4222-8222-222222222222";
const ACCOUNT: &str = "33333333-3333-4333-8333-333333333333";
const ENV: &str = "44444444-4444-4444-8444-444444444444";
const APP: &str = "55555555-5555-4555-8555-555555555555";
const MAX_RESUME_DATA: usize = 65_000;

struct FixedGatewayClient {
    calls: AtomicUsize,
}

struct PendingGatewayClient {
    calls: AtomicUsize,
    started: tokio::sync::mpsc::UnboundedSender<()>,
}

struct MixedGatewayClient {
    calls: AtomicUsize,
}

struct BoundedGatewayClient {
    started: tokio::sync::mpsc::UnboundedSender<String>,
    release: Arc<tokio::sync::Semaphore>,
    in_flight: AtomicUsize,
    max_in_flight: AtomicUsize,
}

impl GatewayClient for PendingGatewayClient {
    async fn send(
        &self,
        _request: GatewayRequest,
    ) -> Result<GatewayResponse, GatewayTransportError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let _ = self.started.send(());
        std::future::pending().await
    }
}

impl GatewayClient for FixedGatewayClient {
    async fn send(
        &self,
        request: GatewayRequest,
    ) -> Result<GatewayResponse, GatewayTransportError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        assert_eq!(request.kind, GatewayKind::Gateway);
        assert_eq!(request.method, "POST");
        assert_eq!(request.url, "https://provider.test/api");
        assert_eq!(request.body, br#"{"prompt":"hello"}"#);
        assert_eq!(
            request.headers.get("Authorization").map(String::as_str),
            Some("Bearer private-token")
        );
        Ok(GatewayResponse {
            status: 201,
            headers: std::collections::BTreeMap::from([(
                "Content-Type".into(),
                "application/json".into(),
            )]),
            body: br#"{"accepted":true}"#.to_vec(),
        })
    }
}

impl GatewayClient for MixedGatewayClient {
    async fn send(
        &self,
        request: GatewayRequest,
    ) -> Result<GatewayResponse, GatewayTransportError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if request.url.ends_with("/fail") {
            return Err(GatewayTransportError::RequestFailed);
        }
        Ok(GatewayResponse {
            status: 200,
            headers: std::collections::BTreeMap::new(),
            body: br#"{"ok":true}"#.to_vec(),
        })
    }
}

impl GatewayClient for BoundedGatewayClient {
    async fn send(
        &self,
        request: GatewayRequest,
    ) -> Result<GatewayResponse, GatewayTransportError> {
        let current = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.max_in_flight.fetch_max(current, Ordering::SeqCst);
        let _ = self.started.send(request.url);
        let permit = self
            .release
            .acquire()
            .await
            .map_err(|_| GatewayTransportError::RequestFailed)?;
        drop(permit);
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        Ok(GatewayResponse {
            status: 200,
            headers: std::collections::BTreeMap::new(),
            body: br#"{"ok":true}"#.to_vec(),
        })
    }
}

type Exec = Executor<MultiplexedConnection>;

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

fn assert_invalid_expression_standard_error(handled: Handled, expression: &str, message: &str) {
    let Handled::FailedStandard {
        error,
        name,
        message: actual_message,
        stack,
    } = handled
    else {
        panic!("invalid expression did not produce a standard error: {handled:?}");
    };
    assert_eq!(error, format!("InvalidExpression: {message}"));
    assert_eq!(name, "InvalidExpression");
    assert_eq!(actual_message, message);
    assert!(stack.starts_with("error compiling expression:"));
    assert!(
        stack.contains(expression),
        "parser stack omitted source: {stack}"
    );
}

fn sqlite_timestamp_ms(timestamp: &str) -> i64 {
    chrono::NaiveDateTime::parse_from_str(timestamp, "%Y-%m-%d %H:%M:%S%.f")
        .unwrap()
        .and_utc()
        .timestamp_millis()
}

fn incoming_event(name: &str, data: Value, id: &str) -> Value {
    json!({
        "name": name,
        "data": data,
        "user": {},
        "id": id,
        "ts": now_ms(),
    })
}

fn event_with_resume_size(name: &str, size: usize) -> Value {
    let empty = json!({"name": name, "data": ""});
    let base_size = serde_json::to_vec(&empty).unwrap().len();
    assert!(size >= base_size);
    let event = json!({"name": name, "data": "x".repeat(size - base_size)});
    assert_eq!(serde_json::to_vec(&event).unwrap().len(), size);
    event
}

fn signal_data_with_resume_size(signal: &str, size: usize) -> Box<serde_json::value::RawValue> {
    let empty = json!({"data": {"signal": signal, "data": ""}});
    let base_size = serde_json::to_vec(&empty).unwrap().len();
    assert!(size >= base_size);
    serde_json::value::to_raw_value(&json!("x".repeat(size - base_size))).unwrap()
}

fn executor(valkey: &Valkey) -> Exec {
    Executor {
        state: RunStateStore::new(valkey.connection.clone(), RunStateKeys::default()),
        queue: QueueStore::new(valkey.connection.clone(), QueueKeys::default()),
        pauses: PauseStore::new(valkey.connection.clone(), PauseKeys::default()),
    }
}

async fn invoke_database() -> sqlx::SqlitePool {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    sqlx::raw_sql(
        "CREATE TABLE apps (id TEXT PRIMARY KEY, method TEXT NOT NULL, archived_at TEXT);
         CREATE TABLE functions (
           id TEXT, app_id TEXT, slug TEXT, config TEXT, archived_at TEXT
         );
         CREATE TABLE function_runs (
           run_id BLOB, function_id TEXT, event_id BLOB
         );
         CREATE TABLE events (
           internal_id BLOB, account_id TEXT, workspace_id TEXT,
           source TEXT, source_id TEXT,
           received_at TEXT NOT NULL, event_id TEXT NOT NULL, event_name TEXT NOT NULL,
           event_data TEXT NOT NULL DEFAULT '{}', event_user TEXT NOT NULL DEFAULT '{}',
           event_v TEXT, event_ts TEXT NOT NULL
         );
         CREATE TABLE native_outbox (
           id INTEGER PRIMARY KEY AUTOINCREMENT, account_id TEXT NOT NULL,
           workspace_id TEXT NOT NULL, dedupe_key TEXT NOT NULL, kind TEXT NOT NULL,
           payload TEXT NOT NULL
         );
         CREATE TABLE native_run_owners (
           run_id TEXT PRIMARY KEY NOT NULL, outbox_id INTEGER NOT NULL, owner TEXT NOT NULL
         );
         CREATE TABLE native_run_status (
           run_id BLOB PRIMARY KEY NOT NULL, function_id TEXT NOT NULL,
           event_internal_id BLOB NOT NULL,
           status TEXT NOT NULL, blocked_reason TEXT
         );
         CREATE TABLE native_pauses (
           run_id TEXT NOT NULL, function_id TEXT NOT NULL, account_id TEXT NOT NULL,
           cancel INTEGER NOT NULL, state TEXT NOT NULL
         );
         CREATE TABLE native_direct_event_deliveries (
           event_rowid INTEGER NOT NULL, event_internal_id BLOB NOT NULL,
           account_id TEXT NOT NULL, workspace_id TEXT NOT NULL, received_at_ms INTEGER NOT NULL,
           event_meta TEXT, event_sha256 TEXT NOT NULL
         );
         CREATE TABLE spans (
           span_id TEXT NOT NULL, trace_id TEXT NOT NULL, parent_span_id TEXT,
           name TEXT NOT NULL, start_time DATETIME NOT NULL, end_time DATETIME NOT NULL,
           attributes JSON, links JSON, dynamic_span_id TEXT,
           account_id TEXT NOT NULL, app_id TEXT NOT NULL, function_id TEXT NOT NULL,
           run_id TEXT NOT NULL, env_id TEXT NOT NULL, output JSON,
           debug_run_id CHAR(36), debug_session_id CHAR(36), status TEXT,
           input JSON, event_ids JSON, PRIMARY KEY (trace_id, span_id)
         );",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool
}

/// Creates a run and returns its start item, as Go's `schedule` enqueues it.
async fn start(executor: &Exec) -> Item {
    let identifier = Identifier {
        run_id: Ulid::new().to_string(),
        function_id: FUNCTION.into(),
        function_version: 1,
        account_id: ACCOUNT.into(),
        env_id: ENV.into(),
        app_id: APP.into(),
        event_ids: vec![Ulid::new().to_string()],
        ..Identifier::default()
    };
    executor
        .state
        .create(CreateState {
            identifier: identifier.clone(),
            events: vec![br#"{"name":"test/run"}"#.to_vec()],
            ..CreateState::default()
        })
        .await
        .unwrap();
    Item {
        job_id: Some(format!("start-{}", identifier.run_id)),
        kind: "start".into(),
        identifier,
        payload: Some(
            serde_json::value::to_raw_value(
                &json!({"edge": {"incoming": "$trigger", "outgoing": "$trigger"}}),
            )
            .unwrap(),
        ),
        ..Item::default()
    }
}

async fn seed_invoke_parent_source(pool: &sqlx::SqlitePool, run: &Run) {
    let identifier = &run.metadata.identifier;
    let event_id = identifier.event_ids[0].clone();
    let timestamp = now_ms();
    let source = ScheduleSource::PublicV1(ScheduleSourceV1 {
        v: 1,
        identity: RunIdentity {
            run_id: identifier.run_id.clone(),
            function_id: identifier.function_id.clone(),
            account_id: identifier.account_id.clone(),
            env_id: identifier.env_id.clone(),
            app_id: identifier.app_id.clone(),
        },
        internal_event_id: event_id.clone(),
        function: ScheduleFunction {
            version: u32::try_from(identifier.function_version).unwrap(),
            name: "test function".into(),
            slug: "test-function".into(),
            step_id: "step".into(),
            step_name: "step".into(),
            step_uri: "http://localhost:3000/serve".into(),
            retries: 1,
            priority_factor: None,
        },
        event: ScheduleEvent {
            id: event_id.clone(),
            name: "test/run".into(),
            data: json!({}),
            ts: timestamp,
            v: None,
            user: json!({}),
            meta: None,
        },
        constraints: None,
        received_at_ms: timestamp,
        scheduled_at_ms: timestamp,
        batch: None,
    });
    let payload = String::from_utf8(source.to_bytes().unwrap()).unwrap();
    let outbox_id = sqlx::query(
        "INSERT INTO native_outbox (account_id, workspace_id, dedupe_key, kind, payload)
         VALUES (?, ?, ?, 'schedule_run', ?)",
    )
    .bind(identifier.account_id.as_str())
    .bind(identifier.env_id.as_str())
    .bind(format!("schedule:{}", identifier.run_id))
    .bind(payload)
    .execute(pool)
    .await
    .unwrap()
    .last_insert_rowid();
    let run_id_bytes = Ulid::from_string(&identifier.run_id).unwrap().to_bytes();
    let event_id_bytes = Ulid::from_string(&event_id).unwrap().to_bytes();
    let event_timestamp = chrono::DateTime::from_timestamp_millis(timestamp)
        .unwrap()
        .naive_utc()
        .format("%Y-%m-%d %H:%M:%S%.3f")
        .to_string();
    sqlx::query(
        "INSERT INTO events
         (internal_id, received_at, event_id, event_name, event_data, event_user, event_v, event_ts)
         VALUES (?, ?, ?, 'test/run', '{}', '{}', NULL, ?)",
    )
    .bind(event_id_bytes.as_slice())
    .bind(&event_timestamp)
    .bind(&event_id)
    .bind(&event_timestamp)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO function_runs (run_id, function_id, event_id) VALUES (?, ?, ?)")
        .bind(run_id_bytes.as_slice())
        .bind(&identifier.function_id)
        .bind(event_id_bytes.as_slice())
        .execute(pool)
        .await
        .unwrap();
    sqlx::query("INSERT INTO native_run_owners (run_id, outbox_id, owner) VALUES (?, ?, 'direct')")
        .bind(&identifier.run_id)
        .bind(outbox_id)
        .execute(pool)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO native_run_status
         (run_id, function_id, event_internal_id, status, blocked_reason)
         VALUES (?, ?, ?, 'running', NULL)",
    )
    .bind(run_id_bytes.as_slice())
    .bind(&identifier.function_id)
    .bind(event_id_bytes.as_slice())
    .execute(pool)
    .await
    .unwrap();
}

/// The opcodes of a `206` response body, through the SDK transport's decoder.
fn ops(body: Value) -> Vec<GeneratorOpcode> {
    let response = SdkHttpResponse {
        status: 206,
        body: serde_json::to_vec(&body).unwrap(),
        sdk_version: None,
        request_version: 2,
        is_sdk: true,
        no_retry: false,
        retry_after: None,
        retry_at_ms: None,
        content_type: None,
    };
    match sdk_response::decode(response).unwrap().disposition {
        SdkDisposition::StepRun(op)
        | SdkDisposition::StepError(op)
        | SdkDisposition::StepFailed(op)
        | SdkDisposition::Sleep(op)
        | SdkDisposition::WaitForEvent(op)
        | SdkDisposition::WaitForSignal(op)
        | SdkDisposition::InvokeFunction(op) => vec![op],
        SdkDisposition::Parallel(ops) => ops,
        other => panic!("unexpected disposition: {other:?}"),
    }
}

fn reply(ops: &[GeneratorOpcode]) -> Reply<'_> {
    Reply {
        ops,
        request_version: 2,
        no_retry: false,
        retry_at_ms: None,
    }
}

fn unchecked_op(op: &str, id: &str) -> GeneratorOpcode {
    GeneratorOpcode {
        op: op.into(),
        id: id.into(),
        name: String::new(),
        display_name: None,
        data: None,
        opts: None,
        error: None,
        raw: RawValue::from_string(json!({"op": op, "id": id}).to_string()).unwrap(),
    }
}

fn gateway_op(id: &str, url: &str) -> GeneratorOpcode {
    let mut op = unchecked_op("Gateway", id);
    op.name = id.to_owned();
    op.opts = Some(
        RawValue::from_string(json!({"url": url, "method": "POST", "body": "{}"}).to_string())
            .unwrap(),
    );
    op
}

async fn prepare(executor: &Exec, item: Item) -> Run {
    executor.prepare(item, "step", 4).await.unwrap().unwrap()
}

/// The queued item with this unhashed job ID.
async fn queued(executor: &Exec, job_id: &str) -> Item {
    executor.queue.load(&hash_id(job_id)).await.unwrap().data
}

fn defer_op(op: &str, id: &str, opts: Value, userland_id: &str) -> GeneratorOpcode {
    let raw = json!({
        "op": op,
        "id": id,
        "userland": {"id": userland_id},
        "opts": opts,
    });
    GeneratorOpcode {
        op: op.into(),
        id: id.into(),
        name: id.into(),
        display_name: None,
        data: None,
        opts: Some(RawValue::from_string(raw["opts"].to_string()).unwrap()),
        error: None,
        raw: RawValue::from_string(raw.to_string()).unwrap(),
    }
}

#[tokio::test]
async fn lazy_defer_ops_apply_in_order_and_only_lazy_response_rediscovers() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let run = prepare(&executor, start(&executor).await).await;

    let add = defer_op(
        "DeferAdd",
        "defer-hash",
        json!({
            "fn_slug": "app-child",
            "input": {"large": 9007199254740993_i64},
            "meta": {"session": "opaque"}
        }),
        "user-defer-id",
    );
    let abort = defer_op(
        "DeferAbort",
        "abort-op",
        json!({
            "target_hashed_id": "defer-hash",
            "fn_slug": "app-child"
        }),
        "user-abort-id",
    );
    let handling = executor.handle_lazy_ops(&run, &[add, abort], false).await;
    assert!(handling.failures.is_empty());
    assert!(!handling.fenced);
    assert_eq!(handling.facts.len(), 2);
    assert_eq!(handling.facts[0].status.as_str(), "after_run");
    assert_eq!(handling.facts[0].userland_id, "user-defer-id");
    assert_eq!(handling.facts[0].fn_slug, "app-child");
    assert!(!handling.facts[0].update_status);
    assert_eq!(handling.facts[1].status.as_str(), "aborted");
    assert_eq!(handling.facts[1].hashed_id, "defer-hash");
    assert!(handling.facts[1].update_status);

    let stored = executor
        .state
        .load_defers(
            &run.metadata.identifier.function_id,
            &run.metadata.identifier.run_id,
        )
        .await
        .unwrap();
    assert_eq!(stored["defer-hash"].schedule_status.as_str(), "aborted");
    assert_eq!(stored["defer-hash"].input, None);

    let before = queue_size(&valkey).await;
    let only_defer = defer_op(
        "DeferAdd",
        "defer-only",
        json!({"fn_slug":"app-child","input":{"ok":true}}),
        "",
    );
    let fallback = executor.handle_lazy_ops(&run, &[only_defer], true).await;
    assert!(fallback.failures.is_empty());
    assert_eq!(queue_size(&valkey).await, before + 1);
}

#[tokio::test]
async fn gateway_opcode_dispatches_once_and_saves_go_wrapped_output() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let run = prepare(&executor, start(&executor).await).await;
    let pool = invoke_database().await;
    let opts = RawValue::from_string(
        r#"{"url":"https://provider.test/api","method":"POST","headers":{"Authorization":"Bearer private-token"},"body":"{\"prompt\":\"hello\"}"}"#.to_owned(),
    )
    .unwrap();
    let op = GeneratorOpcode {
        op: "Gateway".into(),
        id: "gateway-step".into(),
        name: "gateway step".into(),
        display_name: None,
        data: None,
        opts: Some(opts),
        error: None,
        raw: RawValue::from_string(r#"{"op":"Gateway","id":"gateway-step"}"#.to_owned()).unwrap(),
    };
    let ops = vec![op];
    let client = FixedGatewayClient {
        calls: AtomicUsize::new(0),
    };
    let handled = executor
        .handle_response_with_gateways(
            &run,
            Reply {
                ops: &ops,
                request_version: 2,
                no_retry: false,
                retry_at_ms: None,
            },
            &SqliteInvokePublisher::new(pool),
            &client,
            std::future::pending::<()>(),
        )
        .await
        .unwrap();
    assert_eq!(handled, Handled::Continued);
    assert_eq!(client.calls.load(Ordering::SeqCst), 1);

    let outputs = executor
        .state
        .load_step_outputs(
            &run.metadata.identifier.function_id,
            &run.metadata.identifier.run_id,
        )
        .await
        .unwrap();
    let output = outputs.get("gateway-step").unwrap();
    let output: Value = serde_json::from_slice(output).unwrap();
    assert_eq!(output["data"]["status_code"], 201);
    assert_eq!(output["data"]["body"], "{\"accepted\":true}");
    assert!(
        !serde_json::to_string(&output)
            .unwrap()
            .contains("private-token")
    );
}

#[tokio::test]
async fn cancelled_gateway_dispatch_drops_the_provider_future_without_saving_output() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let run = prepare(&executor, start(&executor).await).await;
    let pool = invoke_database().await;
    let op = GeneratorOpcode {
        op: "Gateway".into(),
        id: "gateway-step".into(),
        name: "gateway step".into(),
        display_name: None,
        data: None,
        opts: Some(
            RawValue::from_string(
                r#"{"url":"https://provider.test/api","method":"POST","body":"{}"}"#.to_owned(),
            )
            .unwrap(),
        ),
        error: None,
        raw: RawValue::from_string(r#"{"op":"Gateway","id":"gateway-step"}"#.to_owned()).unwrap(),
    };
    let ops = vec![op];
    let (started_tx, mut started_rx) = tokio::sync::mpsc::unbounded_channel();
    let client = PendingGatewayClient {
        calls: AtomicUsize::new(0),
        started: started_tx,
    };
    let (cancel_tx, cancel_rx) = oneshot::channel();
    let publisher = SqliteInvokePublisher::new(pool);
    let operation = executor.handle_response_with_gateways(
        &run,
        Reply {
            ops: &ops,
            request_version: 2,
            no_retry: false,
            retry_at_ms: None,
        },
        &publisher,
        &client,
        async move {
            let _ = cancel_rx.await;
        },
    );
    tokio::pin!(operation);
    tokio::select! {
        _ = started_rx.recv() => {}
        result = &mut operation => panic!("Gateway dispatch completed before cancellation: {result:?}"),
    }
    cancel_tx.send(()).unwrap();
    let error = operation.await.unwrap_err();
    assert_eq!(error.retry, Retry::Always);
    assert_eq!(
        error.message,
        inngest_service::executor::gateway::DIRECT_GATEWAY_REQUEST_CANCELLED
    );
    assert_eq!(client.calls.load(Ordering::SeqCst), 1);
    assert!(
        executor
            .state
            .load_step_outputs(
                &run.metadata.identifier.function_id,
                &run.metadata.identifier.run_id
            )
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn mixed_gateway_batch_reports_only_the_failed_gateway_and_keeps_successes() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let run = prepare(&executor, start(&executor).await).await;
    let pool = invoke_database().await;
    let mut planned = unchecked_op("StepPlanned", "planned-step");
    planned.name = "planned-step".into();
    let ops = vec![
        gateway_op("gateway-fail", "https://provider.test/fail"),
        gateway_op("gateway-ok", "https://provider.test/ok"),
        planned,
    ];
    let client = MixedGatewayClient {
        calls: AtomicUsize::new(0),
    };

    let report = executor
        .handle_response_with_gateway_report(
            &run,
            reply(&ops),
            &SqliteInvokePublisher::new(pool),
            &client,
            std::future::pending(),
        )
        .await;

    assert!(report.result.is_err());
    assert_eq!(report.gateway_failures.len(), 1);
    assert_eq!(report.gateway_failures[0].op_index, 0);
    let accepted: std::collections::BTreeSet<_> = report.accepted_op_indices.into_iter().collect();
    assert_eq!(accepted, std::collections::BTreeSet::from([1, 2]));
    assert_eq!(client.calls.load(Ordering::SeqCst), 2);

    let outputs = executor
        .state
        .load_step_outputs(
            &run.metadata.identifier.function_id,
            &run.metadata.identifier.run_id,
        )
        .await
        .unwrap();
    assert!(outputs.contains_key("gateway-ok"));
    assert!(!outputs.contains_key("gateway-fail"));
    let planned = queued(
        &executor,
        &format!(
            "{}:{}-planned-step-plan",
            FUNCTION, run.metadata.identifier.run_id
        ),
    )
    .await;
    assert_eq!(planned.kind, KIND_EDGE);
}

#[tokio::test]
async fn gateway_batch_fanout_is_bounded_to_32_in_flight() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let run = prepare(&executor, start(&executor).await).await;
    let pool = invoke_database().await;
    let ops: Vec<_> = (0..33)
        .map(|index| {
            gateway_op(
                &format!("gateway-{index}"),
                &format!("https://provider.test/{index}"),
            )
        })
        .collect();
    let (started_tx, mut started_rx) = tokio::sync::mpsc::unbounded_channel();
    let release = Arc::new(tokio::sync::Semaphore::new(0));
    let client = BoundedGatewayClient {
        started: started_tx,
        release: release.clone(),
        in_flight: AtomicUsize::new(0),
        max_in_flight: AtomicUsize::new(0),
    };
    let publisher = SqliteInvokePublisher::new(pool);
    let operation = executor.handle_response_with_gateway_report(
        &run,
        reply(&ops),
        &publisher,
        &client,
        std::future::pending(),
    );
    tokio::pin!(operation);

    let mut first_wave = std::collections::BTreeSet::new();
    for _ in 0..32 {
        first_wave.insert(
            tokio::time::timeout(Duration::from_secs(2), async {
                tokio::select! {
                    started = started_rx.recv() => started,
                    report = &mut operation => panic!(
                        "provider batch returned before filling its first wave: {:?}",
                        report.result.err().map(|error| error.message)
                    ),
                }
            })
            .await
            .expect("provider fanout did not start 32 operations")
            .expect("provider start channel closed"),
        );
    }
    assert_eq!(first_wave.len(), 32);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), async {
            tokio::select! {
                started = started_rx.recv() => Some(started),
                report = &mut operation => panic!(
                    "provider batch returned before slot release: {:?}",
                    report.result.err().map(|error| error.message)
                ),
            }
        })
        .await
        .is_err(),
        "33rd provider operation started before a slot was released"
    );

    release.add_permits(1);
    let last = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::select! {
            started = started_rx.recv() => started,
            report = &mut operation => panic!(
                "provider batch returned before refilling the released slot: {:?}",
                report.result.err().map(|error| error.message)
            ),
        }
    })
    .await
    .expect("provider fanout did not refill the released slot")
    .expect("provider start channel closed");
    assert!(!first_wave.contains(&last));
    release.add_permits(32);

    let report = operation.await;
    assert!(report.result.is_ok());
    assert_eq!(client.max_in_flight.load(Ordering::SeqCst), 32);
}

async fn queue_size(valkey: &Valkey) -> usize {
    redis::cmd("HLEN")
        .arg("{queue}:queue:item")
        .query_async(&mut valkey.connection.clone())
        .await
        .unwrap()
}

async fn stored(executor: &Exec, run: &str, step: &str) -> Option<String> {
    let steps = executor.state.load_steps(FUNCTION, run).await.unwrap();
    steps
        .get(step)
        .map(|value| String::from_utf8(value.clone()).unwrap())
}

fn edge(item: &Item) -> Value {
    serde_json::from_str::<Value>(item.payload.as_ref().unwrap().get()).unwrap()["edge"].take()
}

/// A function of one step, one sleep and two parallel steps, run to the end by
/// the queue consumer.
#[tokio::test]
async fn consumer_runs_a_function_through_steps_sleep_and_parallel() {
    let valkey = valkey().await;
    let executor = Arc::new(executor(&valkey));
    let item = start(&executor).await;
    let run_id = item.identifier.run_id.clone();
    executor
        .queue
        .enqueue(item, now_ms(), now_ms(), None)
        .await
        .unwrap();

    // (what the request asked for, the stack, force_step_plan) per request.
    let calls = Arc::new(Mutex::new(Vec::<(String, Vec<String>, bool)>::new()));
    let (done, finished) = oneshot::channel::<()>();
    let done = Arc::new(Mutex::new(Some(done)));
    let run = {
        let (executor, calls, done) = (executor.clone(), calls.clone(), done.clone());
        move |_, item: Item| {
            let (executor, calls, done) = (executor.clone(), calls.clone(), done.clone());
            async move {
                let Some(run) = executor.prepare(item, "step", 4).await? else {
                    return Ok(());
                };
                let step = run.edge.generator_step.clone();
                let stack = run.metadata.stack.clone();
                calls.lock().unwrap().push((
                    step.clone(),
                    stack.clone(),
                    run.metadata.force_step_plan,
                ));
                let body = if !step.is_empty() {
                    json!([{"op": "StepRun", "id": step, "data": step}])
                } else if !stack.contains(&"first".into()) {
                    json!([{"op": "StepRun", "id": "first", "data": "<1>"}])
                } else if !stack.contains(&"nap".into()) {
                    json!([{"op": "Sleep", "id": "nap", "name": "1s"}])
                } else if !stack.contains(&"a".into()) {
                    json!([
                        {"op": "StepPlanned", "id": "a", "name": "a"},
                        {"op": "StepPlanned", "id": "b", "name": "b"},
                    ])
                } else {
                    if let Some(done) = done.lock().unwrap().take() {
                        done.send(()).unwrap();
                    }
                    return Ok(());
                };
                let handled = executor.handle_response(&run, reply(&ops(body))).await?;
                assert_eq!(handled, Handled::Continued);
                Ok(())
            }
        }
    };
    let options = ConsumerOptions {
        poll_tick: Duration::from_millis(10),
        sequential: false,
        scavenger: false,
        ..ConsumerOptions::default()
    };
    tokio::time::timeout(
        Duration::from_secs(30),
        consume(executor.queue.clone(), options, run, async {
            finished.await.unwrap();
        }),
    )
    .await
    .expect("run did not finish")
    .unwrap();

    let calls = calls.lock().unwrap().clone();
    let asked: Vec<&str> = calls.iter().map(|call| call.0.as_str()).collect();
    // Trigger, after "first", after the sleep, the two planned steps in either
    // order, and one coalesced discovery.
    assert_eq!(calls.len(), 6, "{calls:?}");
    assert_eq!(&asked[..3], ["", "", ""]);
    assert!(asked[3..5].contains(&"a") && asked[3..5].contains(&"b"));
    assert_eq!(asked[5], "");
    assert_eq!(calls[2].1, ["first", "nap"]);
    assert_eq!(calls[5].1.len(), 4);
    // Parallel steps force planning; the discovery after them resets it.
    assert!(calls[3].2 && calls[4].2);
    assert!(!calls[5].2);
    assert_eq!(
        stored(&executor, &run_id, "first").await.unwrap(),
        r#"{"data":"\u003c1\u003e"}"#
    );
    assert_eq!(stored(&executor, &run_id, "nap").await.unwrap(), "null");
}

#[tokio::test]
async fn follow_up_items_have_gos_job_ids_and_fields() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let mut item = start(&executor).await;
    item.priority_factor = Some(7);
    let run = prepare(&executor, item).await;
    let id = &run.metadata.identifier;
    let prefix = format!("{FUNCTION}:{}", id.run_id);
    assert_eq!(run.edge.incoming, "step");
    assert_eq!(run.edge.outgoing, "$trigger");
    assert_eq!(run.stack_index, 0);
    assert_eq!(run.metadata.request_version, -1);
    assert_eq!(run.item.max_attempts, Some(4));

    let step = ops(json!([{"op": "StepRun", "id": "one", "data": 1}]));
    executor.handle_response(&run, reply(&step)).await.unwrap();
    // A redelivered response saves nothing new and enqueues nothing new.
    executor.handle_response(&run, reply(&step)).await.unwrap();
    assert_eq!(queue_size(&valkey).await, 1);
    let next = queued(&executor, &format!("{prefix}-one")).await;
    assert_eq!(next.kind, KIND_EDGE);
    assert_eq!(edge(&next), json!({"incoming": "step", "outgoing": "one"}));
    assert_eq!(next.max_attempts, Some(4));
    assert_eq!(next.attempt, 0);
    assert_eq!(next.priority_factor, Some(7));
    assert_eq!(next.identifier.run_id, id.run_id);
    assert!(!next.group_id.is_empty());
    let metadata = executor.state.load_metadata(&id.run_id).await.unwrap();
    assert_eq!(metadata.request_version, 2);

    let sleep = ops(json!([{"op": "Sleep", "id": "nap", "name": "1h"}]));
    let before = now_ms();
    executor.handle_response(&run, reply(&sleep)).await.unwrap();
    let id_hash = hash_id(&format!("{prefix}-nap"));
    let asleep = executor.queue.load(&id_hash).await.unwrap();
    assert_eq!(asleep.data.kind, KIND_SLEEP);
    assert!(asleep.at_ms >= before + 3_600_000 - 7_000);
    assert_eq!(edge(&asleep.data)["outgoing"], "nap");

    let failed = ops(json!([
        {"op": "StepFailed", "id": "bad", "error": {"name": "Error", "message": "no"}}
    ]));
    executor
        .handle_response(&run, reply(&failed))
        .await
        .unwrap();
    let catch = queued(&executor, &format!("{prefix}-bad-failure")).await;
    assert_eq!(catch.kind, KIND_EDGE_ERROR);
    assert_eq!(
        stored(&executor, &id.run_id, "bad").await.unwrap(),
        r#"{"error":{"name":"Error","message":"no"}}"#
    );

    let planned = ops(json!([
        {"op": "StepPlanned", "id": "x", "name": "x", "displayName": "X"},
        {"op": "StepPlanned", "id": "y", "name": "y"},
    ]));
    let run = prepare_again(&executor, &run).await;
    executor
        .handle_response(&run, reply(&planned))
        .await
        .unwrap();
    let plan = queued(&executor, &format!("{prefix}-x-plan")).await;
    assert_eq!(
        edge(&plan),
        json!({"incoming": "step", "outgoing": "$trigger", "gen": "x", "gen_name": "X"})
    );
    let key = plan.parallel_coalesce_key.clone().unwrap();
    let pending = executor
        .state
        .load_pending(FUNCTION, &id.run_id)
        .await
        .unwrap();
    assert_eq!(pending.len(), 2);

    // Both planned steps report; only the last one discovers, under the key.
    for step in ["x", "y"] {
        let item = queued(&executor, &format!("{prefix}-{step}-plan")).await;
        let run = prepare(&executor, item).await;
        let ran = ops(json!([{"op": "StepRun", "id": step, "data": null}]));
        let before = queue_size(&valkey).await;
        executor.handle_response(&run, reply(&ran)).await.unwrap();
        assert_eq!(queue_size(&valkey).await - before, usize::from(step == "y"));
    }
    let discovery = queued(&executor, &format!("{}-{key}-discover", id.run_id)).await;
    assert_eq!(edge(&discovery)["outgoing"], "y");
}

/// The same request again, from the run's current metadata.
async fn prepare_again(executor: &Exec, run: &Run) -> Run {
    let mut item = run.item.clone();
    item.attempt = 1;
    let mut again = prepare(executor, item).await;
    again.edge = run.edge.clone();
    again
}

#[tokio::test]
async fn step_errors_retry_until_the_last_attempt() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let item = start(&executor).await;
    let mut run = prepare(&executor, item).await;
    let run_id = run.metadata.identifier.run_id.clone();
    let error = ops(json!([
        {"op": "StepError", "id": "s", "error": {"name": "Error", "message": "boom"}}
    ]));

    let retried = executor
        .handle_response(&run, reply(&error))
        .await
        .unwrap_err();
    assert_eq!(
        (retried.retry, retried.retry_at_ms),
        (Retry::Attempts, None)
    );
    let retried = executor
        .handle_response(
            &run,
            Reply {
                retry_at_ms: Some(42),
                ..reply(&error)
            },
        )
        .await
        .unwrap_err();
    assert_eq!(retried.retry_at_ms, Some(42));
    let refused = executor
        .handle_response(
            &run,
            Reply {
                no_retry: true,
                ..reply(&error)
            },
        )
        .await
        .unwrap_err();
    assert_eq!(refused.retry, Retry::Never);
    assert_eq!(stored(&executor, &run_id, "s").await, None);
    assert_eq!(queue_size(&valkey).await, 0);

    run.item.attempt = 3;
    executor.handle_response(&run, reply(&error)).await.unwrap();
    assert_eq!(
        stored(&executor, &run_id, "s").await.unwrap(),
        r#"{"error":{"name":"Error","message":"boom"}}"#
    );
    queued(&executor, &format!("{FUNCTION}:{run_id}-s-failure")).await;
}

#[tokio::test]
async fn a_sleep_ending_beside_pending_steps_sends_no_request() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let item = start(&executor).await;
    let run = prepare(&executor, item).await;
    let batch = ops(json!([
        {"op": "Sleep", "id": "nap", "name": "1s"},
        {"op": "StepPlanned", "id": "x", "name": "x"},
    ]));
    executor.handle_response(&run, reply(&batch)).await.unwrap();
    let prefix = format!("{FUNCTION}:{}", run.metadata.identifier.run_id);
    let sleep = queued(&executor, &format!("{prefix}-nap")).await;
    assert!(
        executor
            .prepare(sleep.clone(), "step", 4)
            .await
            .unwrap()
            .is_none()
    );
    // Its retry finds the sleep already saved and still asks nothing.
    assert!(executor.prepare(sleep, "step", 4).await.unwrap().is_none());
}

#[tokio::test]
async fn limits_and_unsupported_opcodes_change_nothing() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let item = start(&executor).await;
    let mut run = prepare(&executor, item).await;
    let step = ops(json!([{"op": "StepRun", "id": "one", "data": 1}]));

    let mut wait = ops(json!([{"op": "Sleep", "id": "nap", "name": "1s"}]));
    wait.push(unchecked_op("NotSupported", "unsupported"));
    let error = executor
        .handle_response(&run, reply(&wait))
        .await
        .unwrap_err();
    assert_eq!(error.message, "unsupported opcode: NotSupported");
    assert_eq!(queue_size(&valkey).await, 0);

    run.metadata.state_size = 32 * 1024 * 1024;
    let handled = executor.handle_response(&run, reply(&step)).await.unwrap();
    assert!(matches!(
        handled,
        Handled::Failed {
            name: "InngestErrStateOverflowed",
            ..
        }
    ));
    assert_eq!(queue_size(&valkey).await, 0);
}

#[tokio::test]
async fn invoke_publishes_once_and_resumes_from_a_persisted_finish_receipt() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let pool = invoke_database().await;
    let publisher = SqliteInvokePublisher::new(pool.clone());
    let bridge = SqliteInvokeCompletionBridge::new(pool.clone());
    let run = prepare(&executor, start(&executor).await).await;
    seed_invoke_parent_source(&pool, &run).await;
    let run_id = run.metadata.identifier.run_id.clone();
    let correlation_id = format!("{run_id}.invoke");
    let invoke = ops(json!([{
        "op": "InvokeFunction",
        "id": "invoke",
        "name": "child call",
        "opts": {
            "function_id": "missing-child",
            "payload": {"data": {"input": 7}},
            "timeout": "30s"
        }
    }]));

    assert_eq!(
        executor
            .handle_response_with_invoke_publisher(&run, reply(&invoke), &publisher)
            .await
            .unwrap(),
        Handled::Continued
    );
    let pause = executor
        .pauses
        .by_invoke_correlation_id(ENV, &correlation_id)
        .await
        .unwrap()
        .unwrap();
    let pause_created_at = chrono::DateTime::parse_from_rfc3339(&pause.created_at)
        .unwrap()
        .timestamp_millis();
    let timeout = queued(&executor, &format!("{FUNCTION}:{run_id}-invoke")).await;
    assert_eq!(timeout.kind, KIND_PAUSE);

    // Replaying the same SDK response loads the original pause timestamp and
    // finds the durable event receipt instead of duplicating either event.
    executor
        .handle_response_with_invoke_publisher(&run, reply(&invoke), &publisher)
        .await
        .unwrap();
    let event_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM events WHERE event_name IN (?, ?)")
            .bind(native_step_state::schedule::INVOKE_EVENT_NAME)
            .bind("inngest/function.finished")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(event_count, 2);
    let receipt: String = sqlx::query_scalar(
        "SELECT received_at FROM events WHERE event_name = ? ORDER BY rowid LIMIT 1",
    )
    .bind(native_step_state::schedule::INVOKE_EVENT_NAME)
    .fetch_one(&pool)
    .await
    .unwrap();
    let stored_event_ts: String = sqlx::query_scalar(
        "SELECT event_ts FROM events WHERE event_name = ? ORDER BY rowid LIMIT 1",
    )
    .bind(native_step_state::schedule::INVOKE_EVENT_NAME)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(sqlite_timestamp_ms(&receipt), pause_created_at);
    assert_eq!(sqlite_timestamp_ms(&stored_event_ts), pause_created_at);

    let finished_receipt: String = sqlx::query_scalar(
        "SELECT received_at FROM events WHERE event_name = ? ORDER BY rowid DESC LIMIT 1",
    )
    .bind("inngest/function.finished")
    .fetch_one(&pool)
    .await
    .unwrap();
    let finished_event_ts: String = sqlx::query_scalar(
        "SELECT event_ts FROM events WHERE event_name = ? ORDER BY rowid DESC LIMIT 1",
    )
    .bind("inngest/function.finished")
    .fetch_one(&pool)
    .await
    .unwrap();
    let completion = bridge
        .find_completion(ACCOUNT, ENV, &correlation_id)
        .await
        .unwrap()
        .unwrap();
    assert!(
        bridge
            .find_completion(ACCOUNT, "other-workspace", &correlation_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(completion.received_at_ms >= pause_created_at);
    assert_eq!(
        completion.received_at_ms,
        sqlite_timestamp_ms(&finished_receipt)
    );
    assert_eq!(
        completion.event["ts"].as_i64().unwrap(),
        sqlite_timestamp_ms(&finished_event_ts)
    );
    assert_eq!(completion.event["name"], "inngest/function.finished");
    assert_eq!(completion.event["data"]["correlation_id"], correlation_id);
    assert_eq!(
        executor
            .handle_persisted_invoke_completion(ACCOUNT, ENV, &correlation_id, &bridge, now_ms())
            .await
            .unwrap(),
        Some(run_id.clone())
    );
    assert_eq!(
        serde_json::from_str::<Value>(&stored(&executor, &run_id, "invoke").await.unwrap())
            .unwrap(),
        json!({
            "error": {
                "name": "Error",
                "message": "could not find function with ID: missing-child"
            }
        })
    );
    assert!(
        executor
            .pauses
            .by_invoke_correlation_id(ENV, &correlation_id)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        executor
            .handle_response_with_invoke_publisher(&run, reply(&invoke), &publisher)
            .await
            .unwrap(),
        Handled::Continued
    );
    assert!(
        executor
            .pauses
            .by_invoke_correlation_id(ENV, &correlation_id)
            .await
            .unwrap()
            .is_none()
    );
    queued(&executor, &format!("{FUNCTION}:{run_id}-invoke-event")).await;
}

#[tokio::test]
async fn invoke_timeout_saves_the_go_timeout_error() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let pool = invoke_database().await;
    let publisher = SqliteInvokePublisher::new(pool.clone());
    let run = prepare(&executor, start(&executor).await).await;
    seed_invoke_parent_source(&pool, &run).await;
    let run_id = run.metadata.identifier.run_id.clone();
    let invoke = ops(json!([{
        "op": "InvokeFunction",
        "id": "invoke",
        "opts": {"function_id": "missing-child", "timeout": "30s"}
    }]));
    executor
        .handle_response_with_invoke_publisher(&run, reply(&invoke), &publisher)
        .await
        .unwrap();
    let timeout = queued(&executor, &format!("{FUNCTION}:{run_id}-invoke")).await;

    executor.handle_pause_timeout(&timeout).await.unwrap();

    assert_eq!(
        stored(&executor, &run_id, "invoke").await.unwrap(),
        native_step_state::continuation::INVOKE_TIMEOUT_OUTPUT
    );
}

#[tokio::test]
async fn invoke_without_a_publisher_fails_before_writing_pause_or_timeout() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let run = prepare(&executor, start(&executor).await).await;
    let run_id = run.metadata.identifier.run_id.clone();
    let invoke = ops(json!([{
        "op": "InvokeFunction",
        "id": "invoke",
        "opts": {"function_id": "child", "timeout": "30s"}
    }]));

    let error = executor
        .handle_response(&run, reply(&invoke))
        .await
        .unwrap_err();

    assert_eq!(error.retry, Retry::Never);
    assert_eq!(queue_size(&valkey).await, 0);
    let correlation_id = format!("{run_id}.invoke");
    assert!(
        executor
            .pauses
            .by_invoke_correlation_id(ENV, &correlation_id)
            .await
            .unwrap()
            .is_none()
    );
}

/// Go `shouldFailEarly`: `ErrTimeoutTooLong` fails the run without a retry.
#[tokio::test]
async fn a_sleep_past_one_year_fails_the_run() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let item = start(&executor).await;
    let run = prepare(&executor, item).await;
    let sleep = ops(json!([{"op": "Sleep", "id": "nap", "name": "367d"}]));
    let handled = executor.handle_response(&run, reply(&sleep)).await.unwrap();
    assert_eq!(
        handled,
        Handled::Failed {
            name: "InngestErrTimeoutTooLong",
            message: "The sleep \"367d\" ends more than one year in the future; \
                      sleeps may last at most one year."
                .into(),
        }
    );
    assert_eq!(queue_size(&valkey).await, 0);
}

#[tokio::test]
async fn wait_for_event_persists_pause_and_timeout_payload() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let item = start(&executor).await;
    let run = prepare(&executor, item).await;
    let run_id = run.metadata.identifier.run_id.clone();
    let op = ops(json!([{
        "op": "WaitForEvent",
        "id": "wait",
        "name": "svc/continue",
        "displayName": "Continue",
        "opts": {
            "timeout": "30s",
            "if": "event.name == 'test/run' && async.data.ok == true"
        }
    }]));

    executor.handle_response(&run, reply(&op)).await.unwrap();

    let pause_id = Uuid::new_v5(&Uuid::NAMESPACE_OID, format!("{run_id}wait").as_bytes());
    let pause = executor
        .pauses
        .by_id(&pause_id.to_string())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pause.id, pause_id.to_string());
    assert_eq!(pause.workspace_id, ENV);
    assert_eq!(pause.identifier.run_id, run_id);
    assert_eq!(pause.identifier.function_id, FUNCTION);
    assert_eq!(pause.identifier.account_id, ACCOUNT);
    assert_eq!(pause.outgoing, "wait");
    assert_eq!(pause.incoming, "step");
    assert_eq!(pause.step_name, "Continue");
    assert_eq!(pause.opcode.as_deref(), Some("WaitForEvent"));
    assert_eq!(pause.event.as_deref(), Some("svc/continue"));
    assert_eq!(pause.expression.as_deref(), Some("async.data.ok == true"));
    assert_eq!(pause.data_key, "wait");
    assert_eq!(pause.max_attempts, Some(4));
    assert_eq!(pause.group_id, run.item.group_id);
    assert_eq!(pause.parallel_mode, None);
    assert!(pause.created_at.ends_with('Z'));

    let timeout_queue_item = executor
        .queue
        .load(&hash_id(&format!("{FUNCTION}:{run_id}-wait")))
        .await
        .unwrap();
    let timeout = timeout_queue_item.data;
    assert_eq!(timeout.kind, KIND_PAUSE);
    assert_eq!(timeout.group_id, run.item.group_id);
    assert!(timeout_queue_item.at_ms >= now_ms() + 29_000);
    let payload: PayloadPauseTimeout =
        serde_json::from_str(timeout.payload.as_ref().unwrap().get()).unwrap();
    assert_eq!(payload.pause_id, pause_id.to_string());
    assert_eq!(payload.pause, pause);
    let raw: Value = serde_json::from_str(timeout.payload.unwrap().get()).unwrap();
    assert_eq!(raw["pauseID"], pause_id.to_string());
    assert_eq!(raw["pause"]["Metadata"], Value::Null);
    assert_eq!(raw["pause"]["expires"], timeout_queue_item.at_ms);
}

#[tokio::test]
async fn malformed_wait_expressions_fail_before_writes_with_or_without_trigger_event() {
    let valkey = valkey().await;
    let executor = executor(&valkey);

    for (expression, has_trigger) in [("1 ==", true), ("event.data.id ==", false)] {
        let item = start(&executor).await;
        let mut run = prepare(&executor, item).await;
        if !has_trigger {
            run.events.clear();
        }
        let metadata_before = executor
            .state
            .load_metadata(&run.metadata.identifier.run_id)
            .await
            .unwrap();
        let op = ops(json!([{
            "op": "WaitForEvent",
            "id": "wait",
            "name": "svc/continue",
            "opts": {"timeout": "30s", "if": expression}
        }]));

        assert_invalid_expression_standard_error(
            executor.handle_response(&run, reply(&op)).await.unwrap(),
            expression,
            "Wait for event If expression failed to compile",
        );
        assert_eq!(queue_size(&valkey).await, 0);
        assert_eq!(
            executor
                .pauses
                .event_pause_count(ENV, "svc/continue")
                .await
                .unwrap(),
            0
        );
        assert!(
            executor
                .state
                .load_pending(FUNCTION, &run.metadata.identifier.run_id)
                .await
                .unwrap()
                .is_empty()
        );
        let metadata_after = executor
            .state
            .load_metadata(&run.metadata.identifier.run_id)
            .await
            .unwrap();
        assert_eq!(
            metadata_after.request_version,
            metadata_before.request_version
        );
        assert_eq!(
            metadata_after.force_step_plan,
            metadata_before.force_step_plan
        );
    }
}

#[tokio::test]
async fn invalid_wait_expression_precedes_too_long_timeout() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let item = start(&executor).await;
    let run = prepare(&executor, item).await;
    let op = ops(json!([{
        "op": "WaitForEvent",
        "id": "wait",
        "name": "svc/continue",
        "opts": {"timeout": "367d", "if": "1 =="}
    }]));

    assert_invalid_expression_standard_error(
        executor.handle_response(&run, reply(&op)).await.unwrap(),
        "1 ==",
        "Wait for event If expression failed to compile",
    );
    assert_eq!(queue_size(&valkey).await, 0);
    assert_eq!(
        executor
            .pauses
            .event_pause_count(ENV, "svc/continue")
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn wait_for_signal_persists_timeout_and_resumes_with_wrapped_data() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let item = start(&executor).await;
    let run = prepare(&executor, item).await;
    let run_id = run.metadata.identifier.run_id.clone();
    let op = ops(json!([{
        "op": "WaitForSignal",
        "id": "signal-step",
        "opts": {"signal": "approve-42", "timeout": "30s"}
    }]));
    assert_eq!(
        executor.handle_response(&run, reply(&op)).await.unwrap(),
        Handled::Continued
    );

    let timeout = queued(&executor, &format!("{FUNCTION}:{run_id}-signal-step")).await;
    let payload: PayloadPauseTimeout =
        serde_json::from_str(timeout.payload.as_ref().unwrap().get()).unwrap();
    assert_eq!(payload.pause.opcode.as_deref(), Some("WaitForSignal"));
    assert_eq!(payload.pause.signal_id.as_deref(), Some("approve-42"));
    assert_eq!(payload.pause.data_key, "signal-step");
    assert_eq!(
        executor
            .pauses
            .by_signal_id(ENV, "approve-42")
            .await
            .unwrap()
            .unwrap()
            .id,
        payload.pause_id
    );

    let data = serde_json::value::to_raw_value(&json!({"approved": true})).unwrap();
    assert_eq!(
        executor
            .handle_signal(ENV, "approve-42", Some(&data), now_ms())
            .await
            .unwrap(),
        Some(run_id.clone())
    );
    assert_eq!(
        stored(&executor, &run_id, "signal-step").await,
        Some(r#"{"data":{"signal":"approve-42","data":{"approved":true}}}"#.into())
    );
    let successor = queued(&executor, &format!("{FUNCTION}:{run_id}-signal-step-event")).await;
    assert_eq!(
        edge(&successor),
        json!({"incoming": "step", "outgoing": "signal-step"})
    );
    assert!(
        executor
            .pauses
            .by_signal_id(ENV, "approve-42")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        executor
            .handle_signal(ENV, "approve-42", Some(&data), now_ms())
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn signal_conflict_fails_before_response_metadata_or_pending_writes() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let first = prepare(&executor, start(&executor).await).await;
    let first_run_id = first.metadata.identifier.run_id.clone();
    let first_op = ops(json!([{
        "op": "WaitForSignal", "id": "first", "opts": {"signal": "one-owner"}
    }]));
    executor
        .handle_response(&first, reply(&first_op))
        .await
        .unwrap();

    let contender = prepare(&executor, start(&executor).await).await;
    let contender_id = contender.metadata.identifier.run_id.clone();
    let before = executor.state.load_metadata(&contender_id).await.unwrap();
    let conflict = ops(json!([{
        "op": "WaitForSignal", "id": "second", "opts": {"signal": "one-owner"}
    }]));
    let handled = executor
        .handle_response(&contender, reply(&conflict))
        .await
        .unwrap();
    assert_eq!(
        handled,
        Handled::Failed {
            name: "Error",
            message: "Signal conflict; signal wait already exists for another run".into(),
        }
    );
    let after = executor.state.load_metadata(&contender_id).await.unwrap();
    assert_eq!(after.request_version, before.request_version);
    assert_eq!(after.force_step_plan, before.force_step_plan);
    assert!(
        executor
            .state
            .load_pending(FUNCTION, &contender_id)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        executor
            .pauses
            .by_signal_id(ENV, "one-owner")
            .await
            .unwrap()
            .unwrap()
            .identifier
            .run_id,
        first_run_id
    );
    assert_eq!(queue_size(&valkey).await, 1);
}

#[tokio::test]
async fn old_replaced_signal_timeout_does_not_remove_new_mapping() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let first = prepare(&executor, start(&executor).await).await;
    let first_run_id = first.metadata.identifier.run_id.clone();
    let first_op = ops(json!([{
        "op": "WaitForSignal", "id": "wait", "opts": {"signal": "replace-me"}
    }]));
    executor
        .handle_response(&first, reply(&first_op))
        .await
        .unwrap();
    let old_timeout = queued(&executor, &format!("{FUNCTION}:{first_run_id}-wait")).await;

    let replacement = prepare(&executor, start(&executor).await).await;
    let replacement_id = replacement.metadata.identifier.run_id.clone();
    let replacement_op = ops(json!([{
        "op": "WaitForSignal",
        "id": "wait",
        "opts": {"signal": "replace-me", "conflict": "replace"}
    }]));
    executor
        .handle_response(&replacement, reply(&replacement_op))
        .await
        .unwrap();
    let replacement_pause = executor
        .pauses
        .by_signal_id(ENV, "replace-me")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(replacement_pause.identifier.run_id, replacement_id);

    executor.handle_pause_timeout(&old_timeout).await.unwrap();
    let still_waiting = executor
        .pauses
        .by_signal_id(ENV, "replace-me")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(still_waiting.id, replacement_pause.id);
    assert_eq!(still_waiting.identifier.run_id, replacement_id);
}

#[tokio::test]
async fn signal_and_timeout_race_save_and_enqueue_one_resume() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let run = prepare(&executor, start(&executor).await).await;
    let run_id = run.metadata.identifier.run_id.clone();
    let op = ops(json!([{
        "op": "WaitForSignal", "id": "race", "opts": {"signal": "race-signal", "timeout": "30s"}
    }]));
    executor.handle_response(&run, reply(&op)).await.unwrap();
    let timeout = queued(&executor, &format!("{FUNCTION}:{run_id}-race")).await;
    let data = serde_json::value::to_raw_value(&json!({"ok": true})).unwrap();
    let now = now_ms();

    let (signal_result, timeout_result) = tokio::join!(
        executor.handle_signal(ENV, "race-signal", Some(&data), now),
        executor.handle_pause_timeout(&timeout)
    );
    assert!(signal_result.unwrap().is_none_or(|id| id == run_id));
    timeout_result.unwrap();

    let saved: Value =
        serde_json::from_str(&stored(&executor, &run_id, "race").await.unwrap()).unwrap();
    assert!(
        saved == Value::Null
            || saved == json!({"data": {"signal": "race-signal", "data": {"ok": true}}})
    );
    assert_eq!(queue_size(&valkey).await, 2);
}

#[tokio::test]
async fn function_step_limit_precedes_wait_expression_preflight() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let item = start(&executor).await;
    let run = prepare(&executor, item).await;
    let metadata_before = executor
        .state
        .load_metadata(&run.metadata.identifier.run_id)
        .await
        .unwrap();
    // The transport admits at most 1,000 parallel ops, so append one decoded
    // wait to a 1,000-op batch to exercise the executor's limit precedence.
    let planned: Vec<Value> = (0..1_000)
        .map(|index| json!({"op": "StepPlanned", "id": format!("step-{index}")}))
        .collect();
    let mut too_many = ops(json!(planned));
    too_many.push(
        ops(json!([{
            "op": "WaitForEvent",
            "id": "wait",
            "name": "svc/continue",
            "opts": {"timeout": "30s", "if": "1 =="}
        }]))
        .pop()
        .unwrap(),
    );

    assert_eq!(
        executor
            .handle_response(&run, reply(&too_many))
            .await
            .unwrap(),
        Handled::Failed {
            name: "InngestErrFunctionOverflowed",
            message: "The function run exceeded the step limit of 1000 steps.".into(),
        }
    );
    assert_eq!(queue_size(&valkey).await, 0);
    assert!(
        executor
            .state
            .load_pending(FUNCTION, &run.metadata.identifier.run_id)
            .await
            .unwrap()
            .is_empty()
    );
    let metadata_after = executor
        .state
        .load_metadata(&run.metadata.identifier.run_id)
        .await
        .unwrap();
    assert_eq!(
        metadata_after.request_version,
        metadata_before.request_version
    );
    assert_eq!(
        metadata_after.force_step_plan,
        metadata_before.force_step_plan
    );
}

#[tokio::test]
async fn wait_for_event_policy_violation_warns_but_stores_pause() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let item = start(&executor).await;
    let run = prepare(&executor, item).await;
    let op = ops(json!([{
        "op": "WaitForEvent",
        "id": "wait",
        "name": "svc/continue",
        "opts": {"timeout": "30s", "if": "[1, 2].exists(x, x == 1)"}
    }]));

    assert_eq!(
        executor.handle_response(&run, reply(&op)).await.unwrap(),
        Handled::Continued
    );
    let pause_id = Uuid::new_v5(
        &Uuid::NAMESPACE_OID,
        format!("{}wait", run.metadata.identifier.run_id).as_bytes(),
    )
    .to_string();
    let pause = executor.pauses.by_id(&pause_id).await.unwrap().unwrap();
    assert_eq!(
        pause.expression.as_deref(),
        Some("[1, 2].exists(x, x == 1)")
    );
}

#[tokio::test]
async fn wait_for_event_beyond_one_year_fails_before_writing_a_pause() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let item = start(&executor).await;
    let run = prepare(&executor, item).await;
    let op = ops(json!([{
        "op": "WaitForEvent", "id": "wait", "name": "svc/continue",
        "opts": {"timeout": "367d"}
    }]));

    let handled = executor.handle_response(&run, reply(&op)).await.unwrap();
    assert_eq!(
        handled,
        Handled::Failed {
            name: "InngestErrTimeoutTooLong",
            message: "The wait-for-event timeout \"367d\" expires more than one year in the future; timeouts may last at most one year."
                .into(),
        }
    );
    assert_eq!(queue_size(&valkey).await, 0);
    assert_eq!(
        executor
            .pauses
            .event_pause_count(ENV, "svc/continue")
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn pause_timeout_redelivery_after_save_enqueues_once_and_saves_null() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let item = start(&executor).await;
    let run = prepare(&executor, item).await;
    let run_id = run.metadata.identifier.run_id.clone();
    let op = ops(json!([{
        "op": "WaitForEvent", "id": "wait", "name": "svc/continue",
        "opts": {"timeout": "30s"}
    }]));
    executor.handle_response(&run, reply(&op)).await.unwrap();
    let timeout = queued(&executor, &format!("{FUNCTION}:{run_id}-wait")).await;

    // Simulate the timeout worker stopping after SaveStep committed but before
    // the successor enqueue. A retry sees an identical response and must finish
    // the enqueue instead of treating it as already complete.
    assert!(matches!(
        executor
            .state
            .save_step(FUNCTION, &run_id, "wait", b"null", 0)
            .await
            .unwrap(),
        native_step_state::run_state::SavedStep::New { .. }
    ));
    executor.handle_pause_timeout(&timeout).await.unwrap();
    assert_eq!(
        stored(&executor, &run_id, "wait").await.as_deref(),
        Some("null")
    );
    let successor_id = format!("{FUNCTION}:{run_id}-wait-timeout");
    let successor = queued(&executor, &successor_id).await;
    assert_eq!(successor.kind, KIND_EDGE);
    assert_eq!(
        edge(&successor),
        json!({"incoming": "step", "outgoing": "wait"})
    );
    assert_eq!(queue_size(&valkey).await, 2);
    assert!(
        executor
            .pauses
            .by_id(
                &Uuid::new_v5(&Uuid::NAMESPACE_OID, format!("{run_id}wait").as_bytes()).to_string()
            )
            .await
            .unwrap()
            .is_none()
    );

    // A redelivery after the enqueue has landed is idempotent too.
    executor.handle_pause_timeout(&timeout).await.unwrap();
    assert_eq!(queue_size(&valkey).await, 2);
}

#[tokio::test]
async fn event_response_winning_the_timeout_does_not_enqueue_a_timeout_edge() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let item = start(&executor).await;
    let run = prepare(&executor, item).await;
    let run_id = run.metadata.identifier.run_id.clone();
    let op = ops(json!([{
        "op": "WaitForEvent", "id": "wait", "name": "svc/continue",
        "opts": {"timeout": "30s"}
    }]));
    executor.handle_response(&run, reply(&op)).await.unwrap();
    let timeout = queued(&executor, &format!("{FUNCTION}:{run_id}-wait")).await;

    executor
        .state
        .save_step(FUNCTION, &run_id, "wait", br#"{"data":{"ok":true}}"#, 0)
        .await
        .unwrap();
    executor.handle_pause_timeout(&timeout).await.unwrap();
    assert_eq!(
        stored(&executor, &run_id, "wait").await.as_deref(),
        Some(r#"{"data":{"ok":true}}"#)
    );
    assert_eq!(queue_size(&valkey).await, 1);
}

#[tokio::test]
async fn wait_for_event_timeout_joins_parallel_discovery_coalescing() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let item = start(&executor).await;
    let run = prepare(&executor, item).await;
    let run_id = run.metadata.identifier.run_id.clone();
    let batch = ops(json!([
        {
            "op": "WaitForEvent", "id": "wait", "name": "svc/continue",
            "opts": {"timeout": "30s", "parallelMode": "wait"}
        },
        {
            "op": "StepPlanned", "id": "planned", "name": "planned",
            "opts": {"parallelMode": "wait"}
        }
    ]));
    executor.handle_response(&run, reply(&batch)).await.unwrap();
    let timeout = queued(&executor, &format!("{FUNCTION}:{run_id}-wait")).await;
    let payload: PayloadPauseTimeout =
        serde_json::from_str(timeout.payload.as_ref().unwrap().get()).unwrap();
    let coalesce = payload.pause.parallel_coalesce_key.clone();
    assert!(!coalesce.is_empty());
    assert_eq!(payload.pause.parallel_mode.as_deref(), Some("Wait"));
    assert_eq!(
        executor
            .state
            .load_pending(FUNCTION, &run_id)
            .await
            .unwrap()
            .len(),
        2
    );

    executor.handle_pause_timeout(&timeout).await.unwrap();
    assert_eq!(queue_size(&valkey).await, 2);
    let planned = queued(&executor, &format!("{FUNCTION}:{run_id}-planned-plan")).await;
    let planned_run = prepare(&executor, planned).await;
    let output = ops(json!([{"op": "StepRun", "id": "planned", "data": true}]));
    executor
        .handle_response(&planned_run, reply(&output))
        .await
        .unwrap();

    let discovery = queued(&executor, &format!("{run_id}-{coalesce}-discover")).await;
    assert_eq!(
        edge(&discovery),
        json!({"incoming": "step", "outgoing": "planned"})
    );
    assert_eq!(queue_size(&valkey).await, 3);
}

#[tokio::test]
async fn event_resumes_an_ordinary_wait_with_event_data_and_event_job_id() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let item = start(&executor).await;
    let run = prepare(&executor, item).await;
    let run_id = run.metadata.identifier.run_id.clone();
    let op = ops(json!([{
        "op": "WaitForEvent",
        "id": "wait",
        "name": "svc/continue",
        "opts": {
            "timeout": "30s",
            "if": "event.name == 'test/run' && async.data.ok == true"
        }
    }]));
    executor.handle_response(&run, reply(&op)).await.unwrap();

    // Cancellation pauses share the event index but this route must leave them
    // to the cancellation handler.
    let mut cancellation = executor
        .pauses
        .by_event(ENV, "svc/continue")
        .await
        .unwrap()
        .pop()
        .unwrap();
    cancellation.id = Uuid::new_v4().to_string();
    cancellation.opcode = None;
    cancellation.cancel = true;
    cancellation.data_key = "cancel".into();
    let cancellation_id = cancellation.id.clone();
    executor.pauses.save(cancellation).await.unwrap();

    let event = incoming_event("svc/continue", json!({"ok": true}), "event-1");
    let resumed = executor
        .handle_event(ENV, &event, &Ulid::new().to_string(), now_ms(), now_ms())
        .await
        .unwrap();
    assert_eq!(resumed, 1);
    assert_eq!(
        stored(&executor, &run_id, "wait").await,
        Some(serde_json::to_string(&event).unwrap())
    );

    let successor = queued(&executor, &format!("{FUNCTION}:{run_id}-wait-event")).await;
    assert_eq!(successor.kind, KIND_EDGE);
    assert_eq!(
        edge(&successor),
        json!({"incoming": "step", "outgoing": "wait"})
    );
    assert_eq!(queue_size(&valkey).await, 2);
    let pause_id = Uuid::new_v5(&Uuid::NAMESPACE_OID, format!("{run_id}wait").as_bytes());
    assert!(
        executor
            .pauses
            .by_id(&pause_id.to_string())
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        executor
            .pauses
            .by_id(&cancellation_id)
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn event_matching_filters_expression_and_received_at() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let item = start(&executor).await;
    let run = prepare(&executor, item).await;
    let run_id = run.metadata.identifier.run_id.clone();
    let op = ops(json!([{
        "op": "WaitForEvent",
        "id": "wait",
        "name": "svc/continue",
        "opts": {"timeout": "30s", "if": "async.data.ok == true"}
    }]));
    executor.handle_response(&run, reply(&op)).await.unwrap();

    let mismatch = incoming_event("svc/continue", json!({"ok": false}), "event-1");
    assert_eq!(
        executor
            .handle_event(ENV, &mismatch, &Ulid::new().to_string(), now_ms(), now_ms())
            .await
            .unwrap(),
        0
    );
    let pause = executor
        .pauses
        .by_event(ENV, "svc/continue")
        .await
        .unwrap()
        .pop()
        .unwrap();
    let created_at_ms = chrono::DateTime::parse_from_rfc3339(&pause.created_at)
        .unwrap()
        .timestamp_millis();
    let too_early = incoming_event("svc/continue", json!({"ok": true}), "event-2");
    assert_eq!(
        executor
            .handle_event(
                ENV,
                &too_early,
                &Ulid::new().to_string(),
                created_at_ms - 5_001,
                created_at_ms,
            )
            .await
            .unwrap(),
        0
    );
    assert!(stored(&executor, &run_id, "wait").await.is_none());
    assert_eq!(
        executor
            .pauses
            .event_pause_count(ENV, "svc/continue")
            .await
            .unwrap(),
        1
    );

    // Go Pause.CreatedAfter rejects only when the pause is more than five
    // seconds newer than event receipt; the exact +5s boundary still matches.
    let matching = incoming_event("svc/continue", json!({"ok": true}), "event-3");
    assert_eq!(
        executor
            .handle_event(
                ENV,
                &matching,
                &Ulid::new().to_string(),
                created_at_ms - 5_000,
                created_at_ms,
            )
            .await
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn event_resume_data_over_65000_bytes_is_saved() {
    let valkey = valkey().await;
    let executor = executor(&valkey);

    let exact = prepare(&executor, start(&executor).await).await;
    let exact_id = exact.metadata.identifier.run_id.clone();
    let exact_op = ops(json!([{
        "op": "WaitForEvent", "id": "exact", "name": "svc/exact",
        "opts": {"timeout": "30s"}
    }]));
    executor
        .handle_response(&exact, reply(&exact_op))
        .await
        .unwrap();
    let exact_event = event_with_resume_size("svc/exact", MAX_RESUME_DATA);
    assert_eq!(
        executor
            .handle_event(
                ENV,
                &exact_event,
                &Ulid::new().to_string(),
                now_ms(),
                now_ms()
            )
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        stored(&executor, &exact_id, "exact").await.unwrap().len(),
        MAX_RESUME_DATA
    );

    let oversized = prepare(&executor, start(&executor).await).await;
    let oversized_id = oversized.metadata.identifier.run_id.clone();
    let oversized_op = ops(json!([{
        "op": "WaitForEvent", "id": "oversized", "name": "svc/oversized",
        "opts": {"timeout": "30s"}
    }]));
    executor
        .handle_response(&oversized, reply(&oversized_op))
        .await
        .unwrap();
    let oversized_event = event_with_resume_size("svc/oversized", MAX_RESUME_DATA + 1);
    assert_eq!(
        executor
            .handle_event(
                ENV,
                &oversized_event,
                &Ulid::new().to_string(),
                now_ms(),
                now_ms(),
            )
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        stored(&executor, &oversized_id, "oversized")
            .await
            .unwrap()
            .len(),
        MAX_RESUME_DATA + 1
    );
    assert_eq!(
        executor
            .pauses
            .event_pause_count(ENV, "svc/oversized")
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn signal_resume_data_over_65000_bytes_is_saved() {
    let valkey = valkey().await;
    let executor = executor(&valkey);

    let exact = prepare(&executor, start(&executor).await).await;
    let exact_id = exact.metadata.identifier.run_id.clone();
    let exact_op = ops(json!([{
        "op": "WaitForSignal", "id": "exact", "opts": {"signal": "signal-exact"}
    }]));
    executor
        .handle_response(&exact, reply(&exact_op))
        .await
        .unwrap();
    let exact_data = signal_data_with_resume_size("signal-exact", MAX_RESUME_DATA);
    assert_eq!(
        executor
            .handle_signal(ENV, "signal-exact", Some(&exact_data), now_ms())
            .await
            .unwrap(),
        Some(exact_id.clone())
    );
    assert_eq!(
        stored(&executor, &exact_id, "exact").await.unwrap().len(),
        MAX_RESUME_DATA
    );

    let oversized = prepare(&executor, start(&executor).await).await;
    let oversized_id = oversized.metadata.identifier.run_id.clone();
    let oversized_op = ops(json!([{
        "op": "WaitForSignal", "id": "oversized", "opts": {"signal": "signal-oversized"}
    }]));
    executor
        .handle_response(&oversized, reply(&oversized_op))
        .await
        .unwrap();
    let oversized_data = signal_data_with_resume_size("signal-oversized", MAX_RESUME_DATA + 1);
    assert_eq!(
        executor
            .handle_signal(ENV, "signal-oversized", Some(&oversized_data), now_ms())
            .await
            .unwrap(),
        Some(oversized_id.clone())
    );
    assert_eq!(
        stored(&executor, &oversized_id, "oversized")
            .await
            .unwrap()
            .len(),
        MAX_RESUME_DATA + 1
    );
    assert!(
        executor
            .pauses
            .by_signal_id(ENV, "signal-oversized")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn event_and_timeout_race_saves_and_enqueues_one_resume() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let item = start(&executor).await;
    let run = prepare(&executor, item).await;
    let run_id = run.metadata.identifier.run_id.clone();
    let op = ops(json!([{
        "op": "WaitForEvent", "id": "wait", "name": "svc/continue",
        "opts": {"timeout": "30s"}
    }]));
    executor.handle_response(&run, reply(&op)).await.unwrap();
    let timeout = queued(&executor, &format!("{FUNCTION}:{run_id}-wait")).await;
    let event = incoming_event("svc/continue", json!({"ok": true}), "event-1");
    let event_id = Ulid::new().to_string();
    let now = now_ms();

    let (event_result, timeout_result) = tokio::join!(
        executor.handle_event(ENV, &event, &event_id, now, now),
        executor.handle_pause_timeout(&timeout)
    );
    assert!(event_result.unwrap() <= 1);
    timeout_result.unwrap();

    let saved: Value =
        serde_json::from_str(&stored(&executor, &run_id, "wait").await.unwrap()).unwrap();
    assert!(saved == Value::Null || saved == event);
    assert_eq!(queue_size(&valkey).await, 2);
    let pause_id = Uuid::new_v5(&Uuid::NAMESPACE_OID, format!("{run_id}wait").as_bytes());
    assert!(
        executor
            .pauses
            .by_id(&pause_id.to_string())
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn event_enqueue_failure_keeps_pause_for_redelivery() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let item = start(&executor).await;
    let run = prepare(&executor, item).await;
    let run_id = run.metadata.identifier.run_id.clone();
    let op = ops(json!([{
        "op": "WaitForEvent", "id": "wait", "name": "svc/continue",
        "opts": {"timeout": "30s"}
    }]));
    executor.handle_response(&run, reply(&op)).await.unwrap();
    let event = incoming_event("svc/continue", json!({"ok": true}), "event-1");
    let event_id = Ulid::new().to_string();
    let received_at = now_ms();

    // Force the queue script to fail before it can store its successor.
    let _: () = redis::cmd("SET")
        .arg("{queue}:queue:item")
        .arg("wrong-type")
        .query_async(&mut valkey.connection.clone())
        .await
        .unwrap();
    let error = executor
        .handle_event(ENV, &event, &event_id, received_at, now_ms())
        .await
        .unwrap_err();
    assert_eq!(error.retry, Retry::Always);
    assert_eq!(
        executor
            .pauses
            .event_pause_count(ENV, "svc/continue")
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        stored(&executor, &run_id, "wait").await,
        Some(serde_json::to_string(&event).unwrap())
    );

    let _: i64 = redis::cmd("DEL")
        .arg("{queue}:queue:item")
        .query_async(&mut valkey.connection.clone())
        .await
        .unwrap();
    assert_eq!(
        executor
            .handle_event(ENV, &event, &event_id, received_at, now_ms())
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        edge(&queued(&executor, &format!("{FUNCTION}:{run_id}-wait-event")).await),
        json!({"incoming": "step", "outgoing": "wait"})
    );
}

#[tokio::test]
async fn missing_trigger_event_retries_an_expression_wait() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let item = start(&executor).await;
    let mut run = prepare(&executor, item).await;
    run.events.clear();
    let op = ops(json!([{
        "op": "WaitForEvent", "id": "wait", "name": "svc/continue",
        "opts": {"timeout": "30s", "if": "async.data.ok == true"}
    }]));

    let error = executor
        .handle_response(&run, reply(&op))
        .await
        .unwrap_err();
    assert_eq!(error.retry, Retry::Attempts);
    assert!(error.message.contains("trigger event is missing"));
    assert_eq!(queue_size(&valkey).await, 0);
    assert_eq!(
        executor
            .pauses
            .event_pause_count(ENV, "svc/continue")
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn residual_wait_interpolation_errors_retry_instead_of_failing_early() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let item = start(&executor).await;
    let mut run = prepare(&executor, item).await;
    run.events[0] = r#"{"name":"test/run","data":{"z":null}}"#.into();
    let op = ops(json!([{
        "op": "WaitForEvent", "id": "wait", "name": "svc/continue",
        "opts": {"timeout": "30s", "if": "event.data.z > 5"}
    }]));

    let error = executor
        .handle_response(&run, reply(&op))
        .await
        .unwrap_err();
    assert_eq!(error.retry, Retry::Attempts);
    assert!(
        error
            .message
            .starts_with("error interpolating wait for event expression:")
    );
    assert_eq!(queue_size(&valkey).await, 0);
    assert_eq!(
        executor
            .pauses
            .event_pause_count(ENV, "svc/continue")
            .await
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn event_resume_joins_parallel_discovery_coalescing() {
    let valkey = valkey().await;
    let executor = executor(&valkey);
    let item = start(&executor).await;
    let run = prepare(&executor, item).await;
    let run_id = run.metadata.identifier.run_id.clone();
    let batch = ops(json!([
        {
            "op": "WaitForEvent", "id": "wait", "name": "svc/continue",
            "opts": {"timeout": "30s", "parallelMode": "wait"}
        },
        {
            "op": "StepPlanned", "id": "planned", "name": "planned",
            "opts": {"parallelMode": "wait"}
        }
    ]));
    executor.handle_response(&run, reply(&batch)).await.unwrap();
    let timeout = queued(&executor, &format!("{FUNCTION}:{run_id}-wait")).await;
    let payload: PayloadPauseTimeout =
        serde_json::from_str(timeout.payload.as_ref().unwrap().get()).unwrap();
    let coalesce = payload.pause.parallel_coalesce_key;
    let event = incoming_event("svc/continue", json!({"ok": true}), "event-1");

    executor
        .handle_event(ENV, &event, &Ulid::new().to_string(), now_ms(), now_ms())
        .await
        .unwrap();
    assert_eq!(queue_size(&valkey).await, 2);
    assert_eq!(
        executor
            .state
            .load_pending(FUNCTION, &run_id)
            .await
            .unwrap(),
        vec!["planned"]
    );

    let planned = queued(&executor, &format!("{FUNCTION}:{run_id}-planned-plan")).await;
    let planned_run = prepare(&executor, planned).await;
    let output = ops(json!([{"op": "StepRun", "id": "planned", "data": true}]));
    executor
        .handle_response(&planned_run, reply(&output))
        .await
        .unwrap();
    let discovery = queued(&executor, &format!("{run_id}-{coalesce}-discover")).await;
    assert_eq!(
        edge(&discovery),
        json!({"incoming": "step", "outgoing": "planned"})
    );
    assert_eq!(queue_size(&valkey).await, 3);
}
