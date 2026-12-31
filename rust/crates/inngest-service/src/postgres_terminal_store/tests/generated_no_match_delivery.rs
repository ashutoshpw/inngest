//! Test-only proofs that sealed no-match generated events safely resume real
//! Valkey WaitForEvent and InvokeFunction pauses across lost PG acknowledgements.

use super::{add_valid_unrelated_registrations, fixture};
use crate::{
    event_run_store::{EventRunSchedulingRepository, tests::fixture as event_run_fixture},
    executor::{
        Executor, Handled, Reply, Run,
        invoke_direct::{
            InvokePublication, InvokePublishError, InvokePublishOutcome, InvokePublisher,
        },
    },
    postgres_event_run_store::PostgresEventRunRepository,
    postgres_history::{
        generated_event_consumer::{self, AuthenticatedDeliveryView, PreparedDelivery},
        multiple_children_delivery::{self, AuthenticatedMultipleChildrenDelivery},
        no_match_delivery::{self, AuthenticatedNoMatchDelivery},
        single_child_delivery::{self, AuthenticatedSingleChildDelivery},
    },
    postgres_terminal_store::PostgresTerminalError,
};
use native_step_state::{
    pause_store::{Pause, PauseIdentifier, PauseKeys, PauseStore},
    queue_item::{Edge, Item, hash_id},
    queue_store::{QueueKeys, QueueStore},
    run_state::{CreateState, Identifier, RunStateKeys, RunStateStore},
    schedule::ScheduleSource,
    terminal::{GeneratedEventV1, ProjectionEventV1, TerminalPayload},
};
use redis::aio::MultiplexedConnection;
use sdk_transport::sdk_response::GeneratorOpcode;
use sqlx::{
    Acquire, Row,
    postgres::{PgConnection, PgPool},
};
use std::{
    net::TcpListener,
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::Mutex,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tempfile::TempDir;
use ulid::Ulid;
use uuid::Uuid;

const EVENT_PAUSE_STEP: &str = "wait-for-generated-event";
const LEASE_DURATION_MS: i64 = 100;

fn wait_pause_id(run_id: &str, step_id: &str) -> String {
    Uuid::new_v5(
        &Uuid::NAMESPACE_OID,
        format!("{run_id}{step_id}").as_bytes(),
    )
    .to_string()
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system time is after the Unix epoch")
        .as_millis() as i64
}

async fn wait_until_ms(target_ms: i64) {
    while now_ms() < target_ms {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

struct TargetFixture {
    run_id: String,
    function_id: String,
    account_id: String,
    workspace_id: String,
    app_id: String,
    function_version: i64,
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
            function_version: target.function_version,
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
        self.save_wait_pause_at_step(event_name, event_ts_ms, EVENT_PAUSE_STEP)
            .await;
    }

    async fn save_wait_pause_at_step(&self, event_name: &str, event_ts_ms: i64, step_id: &str) {
        self.save_wait_pause_at_step_with_expression(event_name, event_ts_ms, step_id, None)
            .await;
    }

    async fn save_wait_pause_at_step_with_expression(
        &self,
        event_name: &str,
        event_ts_ms: i64,
        step_id: &str,
        expression: Option<&str>,
    ) {
        self.save_wait_pause_at_times_with_expression(
            event_name,
            event_ts_ms.saturating_sub(1_000),
            event_ts_ms.saturating_add(60_000),
            step_id,
            expression,
        )
        .await;
    }

    async fn save_wait_pause_at_times(
        &self,
        event_name: &str,
        created_at_ms: i64,
        expires_at_ms: i64,
        step_id: &str,
    ) {
        self.save_wait_pause_at_times_with_expression(
            event_name,
            created_at_ms,
            expires_at_ms,
            step_id,
            None,
        )
        .await;
    }

    async fn save_wait_pause_at_times_with_expression(
        &self,
        event_name: &str,
        created_at_ms: i64,
        expires_at_ms: i64,
        step_id: &str,
        expression: Option<&str>,
    ) {
        let pause = Pause {
            id: wait_pause_id(&self.target.run_id, step_id),
            workspace_id: self.target.workspace_id.clone(),
            identifier: PauseIdentifier {
                run_id: self.target.run_id.clone(),
                function_id: self.target.function_id.clone(),
                account_id: self.target.pause_account_id.clone(),
            },
            outgoing: step_id.into(),
            incoming: "step".into(),
            step_name: "wait for generated event".into(),
            opcode: Some("WaitForEvent".into()),
            expires_ms: expires_at_ms,
            event: Some(event_name.into()),
            expression: expression.map(str::to_owned),
            data_key: step_id.into(),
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
) -> Result<AuthenticatedNoMatchDelivery, String> {
    let parent = ScheduleSource::from_bytes(terminal.payload().source.source_payload.as_bytes())
        .map_err(|error| format!("could not parse retained parent source: {error}"))?;
    no_match_delivery::claim_no_match_delivery(
        pool,
        &parent.identity().account_id,
        &parent.identity().env_id,
        terminal.payload().source.run_id,
        u16::from(generated.generated_index),
        || now_ms,
        LEASE_DURATION_MS,
    )
    .await
    .map_err(|error| format!("could not authenticate no-match delivery claim: {error}"))
}

async fn project_single_child_delivery(
    pool: &PgPool,
    terminal: &TerminalPayload,
    parent: &ScheduleSource,
) {
    add_valid_unrelated_registrations(pool, parent).await;
    let generated = generated_event(terminal);
    let event_name = ProjectionEventV1::from_json(&generated.delivery_event_json)
        .unwrap()
        .name;
    super::add_matching_registration(pool, parent, &event_name, "delivery-single").await;
    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    super::super::project_single_generated_child_for_test_in(&mut transaction, terminal)
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    super::super::lease::migrate(pool).await.unwrap();
}

async fn project_multiple_children_delivery(
    pool: &PgPool,
    terminal: &TerminalPayload,
    parent: &ScheduleSource,
) {
    add_valid_unrelated_registrations(pool, parent).await;
    let event_names = terminal
        .payload()
        .all_generated_events()
        .map(|generated| {
            ProjectionEventV1::from_json(&generated.delivery_event_json)
                .unwrap()
                .name
        })
        .collect::<Vec<_>>();
    super::add_matching_registration_for_events(pool, parent, &event_names, "delivery-multiple")
        .await;
    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    super::super::project_multiple_generated_children_for_test_in(&mut transaction, terminal)
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    super::super::lease::migrate(pool).await.unwrap();
}

async fn claim_single_child_authenticated_delivery(
    pool: &PgPool,
    terminal: &TerminalPayload,
    generated: &GeneratedEventV1,
    now_ms: i64,
) -> Result<AuthenticatedSingleChildDelivery, String> {
    let parent = ScheduleSource::from_bytes(terminal.payload().source.source_payload.as_bytes())
        .map_err(|error| format!("could not parse retained parent source: {error}"))?;
    single_child_delivery::claim_single_child_delivery(
        pool,
        &parent.identity().account_id,
        &parent.identity().env_id,
        terminal.payload().source.run_id,
        u16::from(generated.generated_index),
        || now_ms,
        LEASE_DURATION_MS,
    )
    .await
    .map_err(|error| format!("could not authenticate single-child delivery claim: {error}"))
}

async fn claim_multiple_children_authenticated_delivery(
    pool: &PgPool,
    terminal: &TerminalPayload,
    generated: &GeneratedEventV1,
    now_ms: i64,
) -> Result<AuthenticatedMultipleChildrenDelivery, String> {
    let parent = ScheduleSource::from_bytes(terminal.payload().source.source_payload.as_bytes())
        .map_err(|error| format!("could not parse retained parent source: {error}"))?;
    multiple_children_delivery::claim_multiple_children_delivery(
        pool,
        &parent.identity().account_id,
        &parent.identity().env_id,
        terminal.payload().source.run_id,
        u16::from(generated.generated_index),
        || now_ms,
        LEASE_DURATION_MS,
    )
    .await
    .map_err(|error| format!("could not authenticate multiple-children delivery claim: {error}"))
}

#[derive(Debug, Eq, PartialEq)]
struct DeliverySideEffectCounts {
    function_runs: i64,
    outbox_rows: i64,
    reservations: i64,
}

async fn delivery_side_effect_counts(pool: &PgPool) -> DeliverySideEffectCounts {
    let function_runs: i64 = sqlx::query_scalar("SELECT count(*)::bigint FROM function_runs")
        .fetch_one(pool)
        .await
        .unwrap();
    let outbox_rows: i64 = sqlx::query_scalar("SELECT count(*)::bigint FROM native_outbox")
        .fetch_one(pool)
        .await
        .unwrap();
    let reservations: i64 =
        sqlx::query_scalar("SELECT count(*)::bigint FROM native_function_event_dedupe")
            .fetch_one(pool)
            .await
            .unwrap();
    DeliverySideEffectCounts {
        function_runs,
        outbox_rows,
        reservations,
    }
}

async fn assert_target_locks_are_released<T: AuthenticatedDeliveryView>(
    observer: &mut PgConnection,
    prepared: &PreparedDelivery<T>,
) {
    assert!(!prepared.direct_targets().is_empty());
    for target in prepared.direct_targets() {
        assert_eq!(target.account_id(), prepared.delivery().account_id());
        assert_eq!(target.workspace_id(), prepared.delivery().workspace_id());
        sqlx::query("SELECT run_id FROM native_run_status WHERE run_id=$1 FOR UPDATE NOWAIT")
            .bind(target.run_bytes().as_slice())
            .fetch_one(&mut *observer)
            .await
            .expect("target run status lock was released before Valkey");
        sqlx::query("SELECT run_id FROM function_runs WHERE run_id=$1 FOR UPDATE NOWAIT")
            .bind(target.run_bytes().as_slice())
            .fetch_one(&mut *observer)
            .await
            .expect("function run lock was released before Valkey");
        sqlx::query(
            "SELECT run_id FROM native_pauses WHERE run_id=$1 AND step_id=$2 FOR UPDATE NOWAIT",
        )
        .bind(target.run_id())
        .bind(target.pause_step_id())
        .fetch_one(&mut *observer)
        .await
        .expect("pause lock was released before Valkey");
        sqlx::query("SELECT run_id FROM native_run_owners WHERE run_id=$1 FOR UPDATE NOWAIT")
            .bind(target.run_id())
            .fetch_one(&mut *observer)
            .await
            .expect("owner lock was released before Valkey");
        sqlx::query("SELECT id FROM native_outbox WHERE id=$1 FOR UPDATE NOWAIT")
            .bind(target.outbox_id())
            .fetch_one(&mut *observer)
            .await
            .expect("outbox lock was released before Valkey");
    }
}

async fn mark_target_wait_complete(pool: &PgPool, target: &TargetFixture) {
    let updated = sqlx::query(
        "UPDATE native_pauses SET state='consumed'
         WHERE run_id=$1 AND step_id=$2 AND state='pending'",
    )
    .bind(&target.run_id)
    .bind(&target.pause_step_id)
    .execute(pool)
    .await
    .unwrap();
    assert_eq!(updated.rows_affected(), 1);
}

async fn replace_delivery_payload(
    pool: &PgPool,
    parent_run_id: [u8; 16],
    generated_index: u16,
    payload: &str,
) {
    sqlx::query(
        "ALTER TABLE native_generated_event_deliveries
         DISABLE TRIGGER native_generated_event_delivery_immutable",
    )
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE native_generated_event_deliveries SET delivery_payload=$1
         WHERE parent_run_id=$2 AND generated_index=$3",
    )
    .bind(payload)
    .bind(parent_run_id.as_slice())
    .bind(i32::from(generated_index))
    .execute(pool)
    .await
    .unwrap();
    sqlx::query(
        "ALTER TABLE native_generated_event_deliveries
         ENABLE TRIGGER native_generated_event_delivery_immutable",
    )
    .execute(pool)
    .await
    .unwrap();
}

async fn read_delivery_lease_state(
    pool: &PgPool,
    parent_run_id: [u8; 16],
    generated_index: u16,
) -> (Option<i64>, Option<Uuid>, i64, Option<i64>) {
    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    let state =
        super::generated_delivery_lease_state(&mut transaction, parent_run_id, generated_index)
            .await;
    transaction.commit().await.unwrap();
    state
}

async fn prepare_delivery(
    pool: &PgPool,
    delivery: AuthenticatedNoMatchDelivery,
    lease_now_ms: i64,
) -> Result<PreparedDelivery<AuthenticatedNoMatchDelivery>, String> {
    let delivery =
        no_match_delivery::retry_and_prepare_no_match_delivery(pool, delivery, || lease_now_ms)
            .await
            .map_err(|error| format!("no-match claim is no longer live: {error}"))?;
    generated_event_consumer::prepare_authenticated_delivery(pool, delivery).await
}

async fn prepare_single_child_delivery(
    pool: &PgPool,
    delivery: AuthenticatedSingleChildDelivery,
    lease_now_ms: i64,
) -> Result<PreparedDelivery<AuthenticatedSingleChildDelivery>, String> {
    let delivery =
        single_child_delivery::retry_and_prepare_single_child_delivery(pool, delivery, || {
            lease_now_ms
        })
        .await
        .map_err(|error| format!("single-child claim is no longer live: {error}"))?;
    generated_event_consumer::prepare_authenticated_delivery(pool, delivery).await
}

async fn prepare_multiple_children_delivery(
    pool: &PgPool,
    delivery: AuthenticatedMultipleChildrenDelivery,
    lease_now_ms: i64,
) -> Result<PreparedDelivery<AuthenticatedMultipleChildrenDelivery>, String> {
    let delivery = multiple_children_delivery::retry_and_prepare_multiple_children_delivery(
        pool,
        delivery,
        || lease_now_ms,
    )
    .await
    .map_err(|error| format!("multiple-children claim is no longer live: {error}"))?;
    generated_event_consumer::prepare_authenticated_delivery(pool, delivery).await
}

async fn apply_prepared_delivery<T: AuthenticatedDeliveryView>(
    executor: &Executor<MultiplexedConnection>,
    prepared: &PreparedDelivery<T>,
) -> Result<Vec<Pause>, String> {
    apply_prepared_delivery_with_clock(executor, prepared, now_ms).await
}

async fn apply_prepared_delivery_with_clock<T, F>(
    executor: &Executor<MultiplexedConnection>,
    prepared: &PreparedDelivery<T>,
    processing_clock: F,
) -> Result<Vec<Pause>, String>
where
    T: AuthenticatedDeliveryView,
    F: FnOnce() -> i64,
{
    generated_event_consumer::apply_prepared_delivery(executor, prepared, processing_clock).await
}

async fn ack_delivery(
    pool: &PgPool,
    delivery: &AuthenticatedNoMatchDelivery,
    now_ms: i64,
) -> Result<super::super::lease::AckOutcome, PostgresTerminalError> {
    no_match_delivery::acknowledge_no_match_delivery(pool, delivery, || now_ms).await
}

async fn ack_single_child_delivery(
    pool: &PgPool,
    delivery: &AuthenticatedSingleChildDelivery,
    now_ms: i64,
) -> Result<super::super::lease::AckOutcome, PostgresTerminalError> {
    single_child_delivery::acknowledge_single_child_delivery(pool, delivery, || now_ms).await
}

async fn ack_multiple_children_delivery(
    pool: &PgPool,
    delivery: &AuthenticatedMultipleChildrenDelivery,
    now_ms: i64,
) -> Result<super::super::lease::AckOutcome, PostgresTerminalError> {
    multiple_children_delivery::acknowledge_multiple_children_delivery(pool, delivery, || now_ms)
        .await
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
    let pause_step_id = EVENT_PAUSE_STEP.to_owned();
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
        function_version: i64::from(source.function().version),
        event_internal_id: source.internal_event_id().to_owned(),
        pause_account_id,
        pause_step_id,
    }
}

async fn assert_no_effects(fixture: &ValkeyFixture) {
    fixture.assert_no_effects().await;
}

#[derive(Default)]
struct RecordingInvokePublisher {
    publications: Mutex<Vec<InvokePublication>>,
}

impl InvokePublisher for RecordingInvokePublisher {
    async fn publish(
        &self,
        publication: &InvokePublication,
    ) -> Result<InvokePublishOutcome, InvokePublishError> {
        self.publications.lock().unwrap().push(publication.clone());
        Ok(InvokePublishOutcome::Published)
    }
}

fn invoke_caller_target(
    waiter: &super::super::invoke_caller_proof::InvokeWaiterEvidence,
) -> TargetFixture {
    TargetFixture {
        run_id: waiter.caller.run_id.clone(),
        function_id: waiter.caller.function_id.clone(),
        account_id: waiter.caller.account_id.clone(),
        workspace_id: waiter.caller.workspace_id.clone(),
        app_id: waiter.caller.app_id.clone(),
        function_version: waiter.source_function_version,
        event_internal_id: waiter.triggering_event_id.clone(),
        pause_account_id: waiter.caller.account_id.clone(),
        pause_step_id: waiter.step_id.clone(),
    }
}

async fn start_real_invoke(
    fixture: &mut super::super::invoke_caller_proof::Fixture,
    valkey: &ValkeyFixture,
) -> (Pause, InvokePublication) {
    let waiter = &fixture.waiter;
    let metadata = valkey
        .run_state
        .load_metadata(&waiter.caller.run_id)
        .await
        .unwrap();
    let events = valkey
        .run_state
        .load_events(&waiter.caller.function_id, &waiter.caller.run_id)
        .await
        .unwrap();
    assert_eq!(metadata.identifier.event_id, waiter.triggering_event_id);
    assert_eq!(
        metadata.identifier.function_version,
        waiter.source_function_version
    );
    let run = Run {
        metadata,
        item: Item {
            kind: "edge".into(),
            identifier: valkey.target_identifier(),
            ..Item::default()
        },
        edge: Edge {
            incoming: "trigger".into(),
            outgoing: "$trigger".into(),
            ..Edge::default()
        },
        stack_index: 0,
        events,
    };
    let options = serde_json::json!({
        "function_id": waiter.target_function_id,
        "payload": {"data": {"value": 1}},
        "timeout": "120s"
    });
    let op = GeneratorOpcode {
        op: "InvokeFunction".into(),
        id: waiter.step_id.clone(),
        name: waiter.step_name.clone(),
        display_name: Some(waiter.step_name.clone()),
        data: None,
        opts: Some(serde_json::value::RawValue::from_string(options.to_string()).unwrap()),
        error: None,
        raw: serde_json::value::RawValue::from_string(
            serde_json::json!({
                "op": "InvokeFunction",
                "id": waiter.step_id,
                "name": waiter.step_name,
                "opts": options
            })
            .to_string(),
        )
        .unwrap(),
    };
    let publisher = RecordingInvokePublisher::default();
    assert_eq!(
        valkey
            .executor
            .handle_response_with_invoke_publisher(
                &run,
                Reply {
                    ops: std::slice::from_ref(&op),
                    request_version: 2,
                    no_retry: false,
                    retry_at_ms: None,
                },
                &publisher,
            )
            .await
            .unwrap(),
        Handled::Continued
    );
    let publication = publisher
        .publications
        .lock()
        .unwrap()
        .first()
        .cloned()
        .expect("real InvokeFunction response records one publication");
    assert_eq!(publisher.publications.lock().unwrap().len(), 1);
    let pause = valkey
        .executor
        .pauses
        .by_invoke_correlation_id(
            &waiter.caller.workspace_id,
            &format!("{}.{}", waiter.caller.run_id, waiter.step_id),
        )
        .await
        .unwrap()
        .expect("InvokeFunction creates a live Valkey pause by correlation ID");
    assert_eq!(pause.opcode.as_deref(), Some("InvokeFunction"));
    assert_eq!(
        pause.invoke_correlation_id.as_deref(),
        Some(publication.correlation_id.as_str())
    );
    assert_eq!(
        pause.invoke_target_fn_id.as_deref(),
        Some(waiter.target_function_id.as_str())
    );
    assert_eq!(pause.identifier.run_id, waiter.caller.run_id);
    assert_eq!(pause.identifier.function_id, waiter.caller.function_id);
    assert_eq!(pause.identifier.account_id, waiter.caller.account_id);
    assert_eq!(pause.workspace_id, waiter.caller.workspace_id);
    assert_eq!(pause.data_key, waiter.step_id);
    assert_eq!(pause.expires_ms, publication.expires_at_ms);
    assert_eq!(publication.dedupe_key, pause.id);
    assert_eq!(publication.group_id, pause.group_id);
    assert_eq!(pause.step_name, waiter.step_name);
    assert_eq!(
        pause.event.as_deref(),
        Some(crate::executor::invoke_direct::FUNCTION_FINISHED)
    );

    let pause_started_at_ms = chrono::DateTime::parse_from_rfc3339(&pause.created_at)
        .unwrap()
        .timestamp_millis();
    fixture.waiter.started_at_ms = pause_started_at_ms;
    fixture.waiter.expires_at_ms = pause.expires_ms;
    fixture.waiter.correlation_id = publication.correlation_id.clone();
    fixture.waiter.target_function_id = publication.target_function_id.clone();
    fixture.waiter.step_name = pause.step_name.clone();
    fixture.waiter.function_attempt = publication.function_attempt;
    assert_eq!(publication.run_id, fixture.waiter.caller.run_id);
    assert_eq!(publication.step_id, fixture.waiter.step_id);
    assert_eq!(publication.function_id, fixture.waiter.caller.function_id);
    assert_eq!(publication.account_id, fixture.waiter.caller.account_id);
    assert_eq!(publication.workspace_id, fixture.waiter.caller.workspace_id);
    assert_eq!(publication.source_app_id, fixture.waiter.caller.app_id);
    assert_eq!(
        serde_json::Value::Object(publication.payload.data.clone()),
        serde_json::json!({"value": 1})
    );
    assert_eq!(
        publication.source_function_version,
        fixture.waiter.source_function_version
    );
    assert_eq!(publication.receipt_at_ms, fixture.waiter.started_at_ms);
    assert_eq!(publication.expires_at_ms, fixture.waiter.expires_at_ms);
    assert_eq!(
        publication.function_attempt,
        fixture.waiter.function_attempt
    );

    let attributes =
        super::super::invoke_caller_proof::waiting_attributes(&fixture.waiter).to_string();
    let updated = sqlx::query(
        "UPDATE spans SET
           start_time=TIMESTAMP WITH TIME ZONE 'epoch' + ($1::double precision * INTERVAL '1 millisecond'),
           end_time=TIMESTAMP WITH TIME ZONE 'epoch' + ($1::double precision * INTERVAL '1 millisecond'),
           attributes=$2::jsonb
         WHERE run_id=$3 AND span_id=$4 AND status='Invoking'",
    )
    .bind(pause_started_at_ms)
    .bind(attributes)
    .bind(&fixture.waiter.caller.run_id)
    .bind(super::super::invoke_caller_proof::span_id(&fixture.waiter.step_id))
    .execute(&fixture.pool)
    .await
    .unwrap();
    assert_eq!(updated.rows_affected(), 1);
    (pause, publication)
}

impl ValkeyFixture {
    fn target_identifier(&self) -> Identifier {
        Identifier {
            run_id: self.target.run_id.clone(),
            function_id: self.target.function_id.clone(),
            function_version: self.target.function_version,
            event_id: self.target.event_internal_id.clone(),
            event_ids: vec![self.target.event_internal_id.clone()],
            account_id: self.target.account_id.clone(),
            env_id: self.target.workspace_id.clone(),
            app_id: self.target.app_id.clone(),
            ..Identifier::default()
        }
    }
}

async fn authenticate_invoke(
    fixture: &super::super::invoke_caller_proof::Fixture,
    lease: &super::super::invoke_caller_proof::ReceiptLease,
    handling_now_ms: i64,
) -> super::super::invoke_caller_proof::AuthenticatedInvokeCompletion {
    let mut connection = fixture.pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    let authenticated =
        super::super::invoke_caller_proof::authenticate_finished_invoke_for_test_in(
            &mut transaction,
            &fixture.tenant,
            lease,
            0,
            handling_now_ms,
            Some(&fixture.waiter),
        )
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    authenticated
}

async fn assert_invoke_auth_locks_released(
    fixture: &super::super::invoke_caller_proof::Fixture,
    authenticated: &super::super::invoke_caller_proof::AuthenticatedInvokeCompletion,
) {
    let mut connection = fixture.pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    let producer_bytes = Ulid::from_string(&authenticated.producer.run_id)
        .unwrap()
        .to_bytes();
    let caller_bytes = Ulid::from_string(&authenticated.waiter.caller.run_id)
        .unwrap()
        .to_bytes();
    sqlx::query(
        "SELECT parent_run_id FROM native_generated_event_delivery_leases
         WHERE account_id=$1 AND workspace_id=$2 AND parent_run_id=$3 AND generated_index=0
         FOR UPDATE NOWAIT",
    )
    .bind(&fixture.tenant.account_id)
    .bind(&fixture.tenant.workspace_id)
    .bind(fixture.receipt_lease.producer_run_id.as_slice())
    .fetch_one(&mut *transaction)
    .await
    .expect("receipt lease lock is released before Valkey");
    for run_bytes in [&producer_bytes, &caller_bytes] {
        let run_id = Ulid::from_bytes(*run_bytes).to_string();
        sqlx::query("SELECT run_id FROM native_run_owners WHERE run_id=$1 FOR UPDATE NOWAIT")
            .bind(&run_id)
            .fetch_one(&mut *transaction)
            .await
            .expect("owner lock is released before Valkey");
        sqlx::query("SELECT id FROM native_outbox WHERE dedupe_key=$1 FOR UPDATE NOWAIT")
            .bind(format!("schedule:{run_id}"))
            .fetch_one(&mut *transaction)
            .await
            .expect("schedule outbox lock is released before Valkey");
        sqlx::query("SELECT run_id FROM native_run_status WHERE run_id=$1 FOR UPDATE NOWAIT")
            .bind(run_bytes.as_slice())
            .fetch_one(&mut *transaction)
            .await
            .expect("run status lock is released before Valkey");
        sqlx::query("SELECT run_id FROM function_runs WHERE run_id=$1 FOR UPDATE NOWAIT")
            .bind(run_bytes.as_slice())
            .fetch_one(&mut *transaction)
            .await
            .expect("function run lock is released before Valkey");
    }
    for (function_id, app_id) in [
        (
            authenticated.producer.function_id.as_str(),
            authenticated.producer.app_id.as_str(),
        ),
        (
            authenticated.waiter.caller.function_id.as_str(),
            authenticated.waiter.caller.app_id.as_str(),
        ),
    ] {
        sqlx::query("SELECT id FROM functions WHERE id=$1 FOR UPDATE NOWAIT")
            .bind(function_id)
            .fetch_one(&mut *transaction)
            .await
            .expect("canonical function lock is released before Valkey");
        sqlx::query("SELECT id FROM apps WHERE id=$1 FOR UPDATE NOWAIT")
            .bind(app_id)
            .fetch_one(&mut *transaction)
            .await
            .expect("canonical app lock is released before Valkey");
    }
    let event_bytes = Ulid::from_string(&authenticated.completion.internal_id)
        .unwrap()
        .to_bytes();
    sqlx::query("SELECT rust_row_id FROM events WHERE internal_id=$1 FOR UPDATE NOWAIT")
        .bind(event_bytes.as_slice())
        .fetch_one(&mut *transaction)
        .await
        .expect("authenticated event lock is released before Valkey");
    sqlx::query(
        "SELECT event_row_id FROM native_generated_event_deliveries
         WHERE event_internal_id=$1 FOR UPDATE NOWAIT",
    )
    .bind(event_bytes.as_slice())
    .fetch_one(&mut *transaction)
    .await
    .expect("stored delivery body lock is released before Valkey");
    let caller_trace_id = crate::run_trace::trace_id(&authenticated.waiter.caller.run_id);
    sqlx::query("SELECT run_id FROM trace_runs WHERE run_id=$1 FOR UPDATE NOWAIT")
        .bind(&authenticated.waiter.caller.run_id)
        .fetch_one(&mut *transaction)
        .await
        .expect("caller trace root lock is released before Valkey");
    sqlx::query("SELECT span_id FROM spans WHERE trace_id=$1 AND span_id=$2 FOR UPDATE NOWAIT")
        .bind(&caller_trace_id)
        .bind(crate::run_trace::root_span_id(
            &authenticated.waiter.caller.run_id,
        ))
        .fetch_one(&mut *transaction)
        .await
        .expect("caller root span lock is released before Valkey");
    sqlx::query("SELECT span_id FROM spans WHERE trace_id=$1 AND span_id=$2 FOR UPDATE NOWAIT")
        .bind(&caller_trace_id)
        .bind(super::super::invoke_caller_proof::span_id(
            &authenticated.waiter.step_id,
        ))
        .fetch_one(&mut *transaction)
        .await
        .expect("caller invoke span lock is released before Valkey");
    transaction.rollback().await.unwrap();
}

async fn assert_invoke_trace_status(
    fixture: &super::super::invoke_caller_proof::Fixture,
    expected: &str,
) {
    let status: Option<String> =
        sqlx::query_scalar("SELECT status FROM spans WHERE run_id=$1 AND span_id=$2")
            .bind(&fixture.waiter.caller.run_id)
            .bind(super::super::invoke_caller_proof::span_id(
                &fixture.waiter.step_id,
            ))
            .fetch_optional(&fixture.pool)
            .await
            .unwrap();
    assert_eq!(status.as_deref(), Some(expected));
}

async fn assert_invoke_unacknowledged(fixture: &super::super::invoke_caller_proof::Fixture) {
    let acknowledged: Option<i64> = sqlx::query_scalar(
        "SELECT acknowledged_at_ms FROM native_generated_event_delivery_leases
         WHERE parent_run_id=$1 AND account_id=$2 AND workspace_id=$3 AND generated_index=0",
    )
    .bind(fixture.receipt_lease.producer_run_id.as_slice())
    .bind(&fixture.tenant.account_id)
    .bind(&fixture.tenant.workspace_id)
    .fetch_one(&fixture.pool)
    .await
    .unwrap();
    assert_eq!(acknowledged, None);
}

async fn acknowledge_invoke(
    fixture: &super::super::invoke_caller_proof::Fixture,
    lease: &super::super::invoke_caller_proof::ReceiptLease,
    now_ms: i64,
) -> Result<super::super::lease::AckOutcome, PostgresTerminalError> {
    let mut connection = fixture.pool.acquire().await?;
    let mut transaction = connection.begin().await?;
    let outcome = super::super::lease::ack_in(
        &mut transaction,
        &fixture.tenant.account_id,
        &fixture.tenant.workspace_id,
        lease.producer_run_id,
        0,
        lease.token,
        lease.generation,
        || now_ms,
    )
    .await?;
    transaction.commit().await?;
    Ok(outcome)
}

async fn assert_exact_invoke_valkey_effects(
    valkey: &ValkeyFixture,
    fixture: &super::super::invoke_caller_proof::Fixture,
    expected_output: &str,
) {
    let steps = valkey
        .run_state
        .load_steps(
            &fixture.waiter.caller.function_id,
            &fixture.waiter.caller.run_id,
        )
        .await
        .unwrap();
    assert_eq!(steps.len(), 1);
    assert_eq!(
        steps.get(&fixture.waiter.step_id).map(Vec::as_slice),
        Some(expected_output.as_bytes())
    );
    let jobs = valkey
        .queue
        .run_jobs(
            &fixture.waiter.caller.run_id,
            &fixture.waiter.caller.workspace_id,
        )
        .await
        .unwrap();
    let expected_job = format!(
        "{}:{}-{}-event",
        fixture.waiter.caller.function_id, fixture.waiter.caller.run_id, fixture.waiter.step_id,
    );
    let expected_queue_id = hash_id(&expected_job);
    let matching: Vec<_> = jobs
        .iter()
        .filter(|job| job.id == expected_queue_id)
        .collect();
    assert_eq!(matching.len(), 1, "invoke retry enqueues one continuation");
    assert_eq!(
        matching[0].data.job_id.as_deref(),
        Some(expected_queue_id.as_str())
    );
    assert_eq!(
        matching[0].data.identifier.run_id,
        fixture.waiter.caller.run_id
    );
    assert_eq!(
        matching[0].data.identifier.function_id,
        fixture.waiter.caller.function_id
    );
}

async fn apply_live_invoke_completion(
    fixture: &super::super::invoke_caller_proof::Fixture,
    valkey: &ValkeyFixture,
    authenticated: &super::super::invoke_caller_proof::AuthenticatedInvokeCompletion,
    now_ms: i64,
) -> (Pause, String) {
    let resumed = valkey
        .executor
        .handle_direct_invoke_completion(
            &fixture.waiter.caller.run_id,
            &fixture.waiter.caller.function_id,
            &fixture.waiter.caller.account_id,
            &fixture.waiter.caller.workspace_id,
            &authenticated.completion,
            now_ms,
        )
        .await
        .unwrap()
        .expect("direct completion must find the InvokeFunction pause by correlation");
    let expected_output = serde_json::to_string(&crate::pause::resume_data(
        "InvokeFunction",
        &authenticated.completion.event,
    ))
    .unwrap();
    assert_eq!(resumed.1, expected_output);
    (resumed.0, expected_output)
}

async fn test_caller_valkey_fixture(
    fixture: &super::super::invoke_caller_proof::Fixture,
    event_ts_ms: i64,
) -> ValkeyFixture {
    ValkeyFixture::new(invoke_caller_target(&fixture.waiter), event_ts_ms).await
}

async fn reclaim_invoke_receipt(
    fixture: &super::super::invoke_caller_proof::Fixture,
    now_ms: i64,
) -> super::super::invoke_caller_proof::ReceiptLease {
    let mut connection = fixture.pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    let outcome = super::super::lease::claim_in(
        &mut transaction,
        &fixture.tenant.account_id,
        &fixture.tenant.workspace_id,
        fixture.receipt_lease.producer_run_id,
        0,
        || now_ms,
        3_600_000,
    )
    .await
    .unwrap();
    let super::super::lease::ClaimOutcome::Claimed(lease) = outcome else {
        panic!("expired invoke receipt lease must be reclaimable");
    };
    transaction.commit().await.unwrap();
    super::super::invoke_caller_proof::ReceiptLease {
        producer_run_id: fixture.receipt_lease.producer_run_id,
        token: lease.token,
        generation: lease.generation,
        lease_until_ms: lease.lease_until_ms,
    }
}

#[tokio::test]
async fn postgres_generated_no_match_invoke_recovers_valkey_effects_before_fenced_ack() {
    let mut fixture = super::super::invoke_caller_proof::make_fixture(true).await;
    let valkey = test_caller_valkey_fixture(&fixture, now_ms()).await;
    let (pause, publication) = start_real_invoke(&mut fixture, &valkey).await;
    let handling_now_ms = now_ms();
    let first = authenticate_invoke(&fixture, &fixture.receipt_lease, handling_now_ms).await;
    let pause_created_at_ms = chrono::DateTime::parse_from_rfc3339(&pause.created_at)
        .unwrap()
        .timestamp_millis();
    assert!(
        first.completion.received_at_ms >= pause_created_at_ms,
        "the generated completion receipt must be at or after the live invoke pause"
    );
    assert_ne!(
        first.completion.received_at_ms, handling_now_ms,
        "InvokeCompletion must preserve PG receipt time instead of using handling time"
    );
    assert_eq!(first.waiter.correlation_id, publication.correlation_id);
    assert_eq!(
        first.waiter.target_function_id,
        publication.target_function_id
    );
    assert_eq!(first.producer.run_id, fixture.waiter.invoked_run_id);
    assert_eq!(first.producer.function_id, publication.target_function_id);
    assert_eq!(
        publication.source_function_version,
        fixture.waiter.source_function_version
    );
    assert_eq!(
        valkey
            .executor
            .pauses
            .ids_for_run(&fixture.waiter.caller.run_id)
            .await
            .unwrap(),
        vec![pause.id.clone()],
        "the live caller has one InvokeFunction pause"
    );
    let pg_pause_count: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM native_pauses WHERE run_id=$1 AND step_id=$2",
    )
    .bind(&fixture.waiter.caller.run_id)
    .bind(&fixture.waiter.step_id)
    .fetch_one(&fixture.pool)
    .await
    .unwrap();
    assert_eq!(pg_pause_count, 0, "the caller pause is Valkey-only");
    assert_invoke_auth_locks_released(&fixture, &first).await;

    let (live_pause, expected_output) =
        apply_live_invoke_completion(&fixture, &valkey, &first, handling_now_ms).await;
    assert_eq!(live_pause, pause);
    assert_exact_invoke_valkey_effects(&valkey, &fixture, &expected_output).await;

    let suffix = Uuid::new_v4().simple().to_string();
    let function_name = format!("reject_valkey_invoke_trace_{suffix}");
    let trigger_name = format!("reject_valkey_invoke_trace_{suffix}");
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE FUNCTION {function_name}() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF NEW.status='Completed' THEN
                 RAISE EXCEPTION 'injected invoke trace failure after Valkey effects';
             END IF;
             RETURN NEW;
         END;
         $$;
         CREATE TRIGGER {trigger_name} BEFORE UPDATE ON spans
         FOR EACH ROW EXECUTE FUNCTION {function_name}();"
    )))
    .execute(&fixture.pool)
    .await
    .unwrap();

    let mut connection = fixture.pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    let reauthenticated =
        super::super::invoke_caller_proof::authenticate_finished_invoke_for_test_in(
            &mut transaction,
            &fixture.tenant,
            &fixture.receipt_lease,
            0,
            handling_now_ms,
            Some(&fixture.waiter),
        )
        .await
        .unwrap();
    assert_eq!(reauthenticated, first);
    assert!(
        super::super::invoke_caller_proof::project_authenticated_invoke_for_test_in(
            &mut transaction,
            &reauthenticated,
        )
        .await
        .is_err(),
        "trace failure must happen after the Valkey step and continuation exist"
    );
    transaction.rollback().await.unwrap();
    drop(connection);
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP TRIGGER {trigger_name} ON spans; DROP FUNCTION {function_name}();"
    )))
    .execute(&fixture.pool)
    .await
    .unwrap();

    assert_invoke_trace_status(&fixture, "Invoking").await;
    assert_invoke_unacknowledged(&fixture).await;
    assert_eq!(
        valkey
            .executor
            .pauses
            .by_invoke_correlation_id(
                &fixture.waiter.caller.workspace_id,
                &fixture.waiter.correlation_id,
            )
            .await
            .unwrap()
            .as_ref(),
        Some(&pause),
        "a failed trace commit leaves the exact invoke pause for retry"
    );
    assert_exact_invoke_valkey_effects(&valkey, &fixture, &expected_output).await;

    let (retry_pause, retry_output) =
        apply_live_invoke_completion(&fixture, &valkey, &first, handling_now_ms).await;
    assert_eq!(retry_pause, pause);
    assert_eq!(retry_output, expected_output);
    let mut connection = fixture.pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    let reauthenticated =
        super::super::invoke_caller_proof::authenticate_finished_invoke_for_test_in(
            &mut transaction,
            &fixture.tenant,
            &fixture.receipt_lease,
            0,
            handling_now_ms,
            Some(&fixture.waiter),
        )
        .await
        .unwrap();
    assert_eq!(reauthenticated, first);
    assert!(
        super::super::invoke_caller_proof::project_authenticated_invoke_for_test_in(
            &mut transaction,
            &reauthenticated,
        )
        .await
        .unwrap(),
        "retry projects the waiting span after the Valkey side is idempotent"
    );
    transaction.commit().await.unwrap();
    drop(connection);

    assert_invoke_trace_status(&fixture, "Completed").await;
    assert_exact_invoke_valkey_effects(&valkey, &fixture, &expected_output).await;
    assert!(
        valkey
            .executor
            .pauses
            .by_invoke_correlation_id(
                &fixture.waiter.caller.workspace_id,
                &fixture.waiter.correlation_id,
            )
            .await
            .unwrap()
            .is_some(),
        "pause remains until the trace transaction commits"
    );
    valkey.executor.pauses.delete(&retry_pause).await.unwrap();
    assert!(
        valkey
            .executor
            .pauses
            .by_invoke_correlation_id(
                &fixture.waiter.caller.workspace_id,
                &fixture.waiter.correlation_id,
            )
            .await
            .unwrap()
            .is_none(),
        "the exact pause is removed after trace commit"
    );
    assert_invoke_unacknowledged(&fixture).await;

    // Simulate process loss after pause removal but before the fenced PG ack.
    let replay_now_ms = fixture.receipt_lease.lease_until_ms;
    assert!(matches!(
        acknowledge_invoke(&fixture, &fixture.receipt_lease, replay_now_ms).await,
        Err(PostgresTerminalError::Conflict)
    ));
    let replay_lease = reclaim_invoke_receipt(&fixture, replay_now_ms).await;
    assert_eq!(
        replay_lease.generation,
        fixture.receipt_lease.generation + 1
    );
    assert!(
        valkey
            .executor
            .pauses
            .by_invoke_correlation_id(
                &fixture.waiter.caller.workspace_id,
                &fixture.waiter.correlation_id,
            )
            .await
            .unwrap()
            .is_none()
    );
    let replay_auth = authenticate_invoke(&fixture, &replay_lease, replay_now_ms).await;
    let mut connection = fixture.pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    assert!(
        !super::super::invoke_caller_proof::project_authenticated_invoke_for_test_in(
            &mut transaction,
            &replay_auth,
        )
        .await
        .unwrap(),
        "pause-free recovery accepts only an exact already-completed trace"
    );
    transaction.commit().await.unwrap();
    drop(connection);
    assert_exact_invoke_valkey_effects(&valkey, &fixture, &expected_output).await;
    assert_eq!(
        acknowledge_invoke(&fixture, &replay_lease, replay_now_ms + 1)
            .await
            .unwrap(),
        super::super::lease::AckOutcome::Acknowledged
    );
    assert_eq!(
        acknowledge_invoke(&fixture, &replay_lease, replay_now_ms + 2)
            .await
            .unwrap(),
        super::super::lease::AckOutcome::AlreadyAcknowledged
    );
}

#[tokio::test]
async fn postgres_generated_no_match_invoke_rejects_receipt_older_than_live_pause() {
    let mut fixture =
        super::super::invoke_caller_proof::make_fixture_with_completion_delay(true, 3_000).await;
    let before_pause = authenticate_invoke(&fixture, &fixture.receipt_lease, now_ms()).await;
    let received_at_ms = before_pause.completion.received_at_ms;
    wait_until_ms(received_at_ms + 1).await;

    let valkey = test_caller_valkey_fixture(&fixture, now_ms()).await;
    let (pause, _) = start_real_invoke(&mut fixture, &valkey).await;
    let pause_created_at_ms = chrono::DateTime::parse_from_rfc3339(&pause.created_at)
        .unwrap()
        .timestamp_millis();
    assert!(
        received_at_ms < pause_created_at_ms,
        "the persisted function.finished receipt must predate the real Valkey invoke pause"
    );
    let handling_now_ms = now_ms();
    assert!(handling_now_ms >= pause_created_at_ms);
    let retry = authenticate_invoke(&fixture, &fixture.receipt_lease, handling_now_ms).await;
    assert_eq!(
        retry.completion, before_pause.completion,
        "PG receipt time and event identity stay fixed across recovery retries"
    );
    assert_invoke_auth_locks_released(&fixture, &retry).await;

    assert!(
        valkey
            .executor
            .handle_direct_invoke_completion(
                &fixture.waiter.caller.run_id,
                &fixture.waiter.caller.function_id,
                &fixture.waiter.caller.account_id,
                &fixture.waiter.caller.workspace_id,
                &retry.completion,
                handling_now_ms,
            )
            .await
            .unwrap()
            .is_none(),
        "the executor receipt-time guard rejects a completion older than its live pause"
    );
    assert!(
        valkey
            .run_state
            .load_steps(
                &fixture.waiter.caller.function_id,
                &fixture.waiter.caller.run_id,
            )
            .await
            .unwrap()
            .is_empty(),
        "an old completion cannot save the invoke step"
    );
    let jobs = valkey
        .queue
        .run_jobs(
            &fixture.waiter.caller.run_id,
            &fixture.waiter.caller.workspace_id,
        )
        .await
        .unwrap();
    let expected_job = format!(
        "{}:{}-{}-event",
        fixture.waiter.caller.function_id, fixture.waiter.caller.run_id, fixture.waiter.step_id,
    );
    assert!(
        jobs.iter().all(|job| job.id != hash_id(&expected_job)),
        "an old completion cannot enqueue an invoke continuation"
    );
    assert_eq!(
        valkey
            .executor
            .pauses
            .by_invoke_correlation_id(
                &fixture.waiter.caller.workspace_id,
                &fixture.waiter.correlation_id,
            )
            .await
            .unwrap()
            .as_ref(),
        Some(&pause),
        "an old completion leaves the exact live pause in place"
    );
    assert_invoke_trace_status(&fixture, "Invoking").await;
    assert_invoke_unacknowledged(&fixture).await;
}

#[tokio::test]
async fn postgres_generated_no_match_invoke_rejects_waiter_mismatches_expiry_and_missing_pause() {
    let mut fixture = super::super::invoke_caller_proof::make_fixture(true).await;
    let valkey = test_caller_valkey_fixture(&fixture, now_ms()).await;
    let (pause, _) = start_real_invoke(&mut fixture, &valkey).await;
    let handling_now_ms = now_ms();

    let mut wrong_tenant = fixture.tenant.clone();
    wrong_tenant.workspace_id = Uuid::new_v4().to_string();
    let mut connection = fixture.pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    assert!(
        super::super::invoke_caller_proof::authenticate_finished_invoke_for_test_in(
            &mut transaction,
            &wrong_tenant,
            &fixture.receipt_lease,
            0,
            handling_now_ms,
            Some(&fixture.waiter),
        )
        .await
        .is_err()
    );
    transaction.rollback().await.unwrap();

    let mut mismatches = Vec::new();
    let mut wrong_correlation = fixture.waiter.clone();
    wrong_correlation.correlation_id = "other-run.other-step".into();
    mismatches.push(wrong_correlation);
    let mut wrong_target = fixture.waiter.clone();
    wrong_target.target_function_id = Uuid::new_v4().to_string();
    mismatches.push(wrong_target);
    let mut wrong_producer = fixture.waiter.clone();
    wrong_producer.invoked_run_id = Ulid::new().to_string();
    mismatches.push(wrong_producer);
    let mut wrong_caller = fixture.waiter.clone();
    wrong_caller.caller.function_id = Uuid::new_v4().to_string();
    mismatches.push(wrong_caller);
    let mut wrong_start_time = fixture.waiter.clone();
    wrong_start_time.started_at_ms += 1;
    mismatches.push(wrong_start_time);
    let mut expired = fixture.waiter.clone();
    expired.expires_at_ms = handling_now_ms - 1;
    mismatches.push(expired);
    for waiter in mismatches {
        let mut connection = fixture.pool.acquire().await.unwrap();
        let mut transaction = connection.begin().await.unwrap();
        assert!(
            super::super::invoke_caller_proof::authenticate_finished_invoke_for_test_in(
                &mut transaction,
                &fixture.tenant,
                &fixture.receipt_lease,
                0,
                handling_now_ms,
                Some(&waiter),
            )
            .await
            .is_err(),
            "mismatched caller, producer, target, correlation, or time must fail closed"
        );
        transaction.rollback().await.unwrap();
    }

    let authenticated =
        authenticate_invoke(&fixture, &fixture.receipt_lease, handling_now_ms).await;
    let pause_created_at_ms = chrono::DateTime::parse_from_rfc3339(&pause.created_at)
        .unwrap()
        .timestamp_millis();
    assert!(authenticated.completion.received_at_ms >= pause_created_at_ms);
    let mut wrong_attempt = fixture.waiter.clone();
    wrong_attempt.function_attempt += 1;
    let mut connection = fixture.pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    assert!(
        super::super::invoke_caller_proof::authenticate_finished_invoke_for_test_in(
            &mut transaction,
            &fixture.tenant,
            &fixture.receipt_lease,
            0,
            handling_now_ms,
            Some(&wrong_attempt),
        )
        .await
        .is_err(),
        "step attempt must match the waiting span written by InvokeFunction"
    );
    transaction.rollback().await.unwrap();

    let mismatched_event = {
        let mut event = authenticated.completion.clone();
        event.event["data"]["correlation_id"] = "not-the-live-correlation".into();
        event
    };
    assert!(
        valkey
            .executor
            .handle_direct_invoke_completion(
                &fixture.waiter.caller.run_id,
                &fixture.waiter.caller.function_id,
                &fixture.waiter.caller.account_id,
                &fixture.waiter.caller.workspace_id,
                &mismatched_event,
                handling_now_ms,
            )
            .await
            .unwrap()
            .is_none(),
        "completion only looks up the live pause by its exact correlation"
    );
    assert!(
        valkey
            .executor
            .handle_direct_invoke_completion(
                &fixture.waiter.caller.run_id,
                &fixture.waiter.caller.function_id,
                &fixture.waiter.caller.account_id,
                &fixture.waiter.caller.workspace_id,
                &authenticated.completion,
                pause.expires_ms + 1,
            )
            .await
            .unwrap()
            .is_none(),
        "expired Valkey invoke pause must not save a step"
    );
    assert!(
        valkey
            .run_state
            .load_steps(
                &fixture.waiter.caller.function_id,
                &fixture.waiter.caller.run_id,
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        valkey
            .executor
            .pauses
            .by_invoke_correlation_id(
                &fixture.waiter.caller.workspace_id,
                &fixture.waiter.correlation_id,
            )
            .await
            .unwrap()
            .as_ref()
            == Some(&pause)
    );
    valkey.executor.pauses.delete(&pause).await.unwrap();
    assert!(
        valkey
            .executor
            .handle_direct_invoke_completion(
                &fixture.waiter.caller.run_id,
                &fixture.waiter.caller.function_id,
                &fixture.waiter.caller.account_id,
                &fixture.waiter.caller.workspace_id,
                &authenticated.completion,
                handling_now_ms,
            )
            .await
            .unwrap()
            .is_none(),
        "missing pause cannot be treated as a successful Valkey completion"
    );
    assert!(
        valkey
            .run_state
            .load_steps(
                &fixture.waiter.caller.function_id,
                &fixture.waiter.caller.run_id,
            )
            .await
            .unwrap()
            .is_empty()
    );
    assert_invoke_trace_status(&fixture, "Invoking").await;
    assert_invoke_unacknowledged(&fixture).await;
}

#[tokio::test]
async fn postgres_generated_no_match_invoke_rejects_conflicting_valkey_output() {
    let mut fixture = super::super::invoke_caller_proof::make_fixture(true).await;
    let valkey = test_caller_valkey_fixture(&fixture, now_ms()).await;
    let (pause, _) = start_real_invoke(&mut fixture, &valkey).await;
    let handling_now_ms = now_ms();
    let authenticated =
        authenticate_invoke(&fixture, &fixture.receipt_lease, handling_now_ms).await;
    let pause_created_at_ms = chrono::DateTime::parse_from_rfc3339(&pause.created_at)
        .unwrap()
        .timestamp_millis();
    assert!(authenticated.completion.received_at_ms >= pause_created_at_ms);
    let conflicting = serde_json::to_vec(&serde_json::json!({
        "data": {"wrong": true}
    }))
    .unwrap();
    valkey
        .run_state
        .save_step(
            &fixture.waiter.caller.function_id,
            &fixture.waiter.caller.run_id,
            &fixture.waiter.step_id,
            &conflicting,
            0,
        )
        .await
        .unwrap();
    assert!(
        valkey
            .executor
            .handle_direct_invoke_completion(
                &fixture.waiter.caller.run_id,
                &fixture.waiter.caller.function_id,
                &fixture.waiter.caller.account_id,
                &fixture.waiter.caller.workspace_id,
                &authenticated.completion,
                handling_now_ms,
            )
            .await
            .unwrap()
            .is_none(),
        "conflicting output under the invoke step key must not proceed"
    );
    let jobs = valkey
        .queue
        .run_jobs(
            &fixture.waiter.caller.run_id,
            &fixture.waiter.caller.workspace_id,
        )
        .await
        .unwrap();
    let expected_job = format!(
        "{}:{}-{}-event",
        fixture.waiter.caller.function_id, fixture.waiter.caller.run_id, fixture.waiter.step_id,
    );
    assert!(
        jobs.iter().all(|job| job.id != hash_id(&expected_job)),
        "conflicting step output must not enqueue a continuation"
    );
    assert!(
        valkey
            .executor
            .pauses
            .by_invoke_correlation_id(
                &fixture.waiter.caller.workspace_id,
                &fixture.waiter.correlation_id,
            )
            .await
            .unwrap()
            .as_ref()
            == Some(&pause)
    );
    assert_invoke_trace_status(&fixture, "Invoking").await;
    assert_invoke_unacknowledged(&fixture).await;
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
        "SELECT generation FROM native_generated_event_delivery_leases
         WHERE account_id=$1 AND workspace_id=$2 AND parent_run_id=$3 AND generated_index=$4",
    )
    .bind(first.account_id())
    .bind(first.workspace_id())
    .bind(first.parent_run_id().as_slice())
    .bind(i32::from(first.generated_index()))
    .fetch_one(&mut *observer)
    .await
    .unwrap();
    assert_eq!(visible_generation, first.lease_generation());

    let prepared = prepare_delivery(&pool, first.clone(), 1_000).await.unwrap();
    assert!(
        prepared
            .direct_targets()
            .iter()
            .any(|target| target.run_id() == valkey.target.run_id)
    );
    assert!(prepared.direct_targets().iter().any(|target| {
        target.run_id() == valkey.target.run_id && target.function_id() == valkey.target.function_id
    }));
    // The target resolver takes shared row locks while checking every matching
    // wait, direct owner, outbox source, run status, and function_runs workspace.
    // A second connection must acquire conflicting row locks before Valkey runs.
    for target in prepared.direct_targets() {
        assert_eq!(target.account_id(), first.account_id());
        assert_eq!(target.workspace_id(), first.workspace_id());
        sqlx::query("SELECT run_id FROM native_run_status WHERE run_id=$1 FOR UPDATE NOWAIT")
            .bind(target.run_bytes().as_slice())
            .fetch_one(&mut *observer)
            .await
            .expect("target run status lock was released before Valkey");
        sqlx::query("SELECT run_id FROM function_runs WHERE run_id=$1 FOR UPDATE NOWAIT")
            .bind(target.run_bytes().as_slice())
            .fetch_one(&mut *observer)
            .await
            .expect("function run lock was released before Valkey");
        sqlx::query(
            "SELECT run_id FROM native_pauses WHERE run_id=$1 AND step_id=$2 FOR UPDATE NOWAIT",
        )
        .bind(target.run_id())
        .bind(target.pause_step_id())
        .fetch_one(&mut *observer)
        .await
        .expect("pause lock was released before Valkey");
        sqlx::query("SELECT run_id FROM native_run_owners WHERE run_id=$1 FOR UPDATE NOWAIT")
            .bind(target.run_id())
            .fetch_one(&mut *observer)
            .await
            .expect("owner lock was released before Valkey");
        sqlx::query("SELECT id FROM native_outbox WHERE id=$1 FOR UPDATE NOWAIT")
            .bind(target.outbox_id())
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
            .unwrap()
            .len(),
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
    let replay_now_ms = first.lease_until_ms();
    let replay = claim_authenticated_delivery(&pool, &terminal, &generated, replay_now_ms)
        .await
        .unwrap();
    assert_eq!(replay.lease_generation(), first.lease_generation() + 1);
    assert_eq!(replay.event_json(), first.event_json());
    assert_eq!(replay.delivery_sha256(), first.delivery_sha256());
    assert_eq!(replay.event_internal_id(), first.event_internal_id());
    assert_eq!(replay.event_external_id(), first.event_external_id());
    assert_eq!(replay.account_id(), first.account_id());
    assert_eq!(replay.workspace_id(), first.workspace_id());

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
            .unwrap()
            .len(),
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
    let completed_pause = valkey
        .executor
        .pauses
        .by_id(&wait_pause_id(&valkey.target.run_id, EVENT_PAUSE_STEP))
        .await
        .unwrap()
        .expect("the receipt path leaves pause cleanup to its caller");
    valkey
        .executor
        .pauses
        .delete(&completed_pause)
        .await
        .unwrap();
    assert!(
        apply_prepared_delivery(&valkey.executor, &replay_prepared)
            .await
            .unwrap()
            .is_empty(),
        "an already-saved exact step with a settled pause is a legitimate no-op"
    );
    assert_eq!(
        valkey
            .queue
            .run_jobs(&valkey.target.run_id, &valkey.target.workspace_id)
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn postgres_generated_no_match_delivery_z_false_expression_is_a_noop_for_exact_pause() {
    let (pool, terminal, parent) = fixture().await;
    project_no_match(&pool, &terminal, &parent).await;
    let generated = generated_event(&terminal);
    let expected_event = ProjectionEventV1::from_json(&generated.delivery_event_json).unwrap();
    let target = seed_wait_target(&pool, &expected_event.name, expected_event.ts, true, None).await;
    let valkey = ValkeyFixture::new(target, expected_event.ts).await;
    valkey
        .save_wait_pause_at_step_with_expression(
            &expected_event.name,
            expected_event.ts,
            EVENT_PAUSE_STEP,
            Some("false"),
        )
        .await;
    let pause_id = wait_pause_id(&valkey.target.run_id, EVENT_PAUSE_STEP);
    let live_pause = valkey
        .executor
        .pauses
        .by_id(&pause_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(live_pause.identifier.run_id, valkey.target.run_id);
    assert_eq!(live_pause.identifier.function_id, valkey.target.function_id);
    assert_eq!(live_pause.identifier.account_id, valkey.target.account_id);
    assert_eq!(live_pause.workspace_id, valkey.target.workspace_id);
    assert_eq!(live_pause.data_key, EVENT_PAUSE_STEP);
    assert!(live_pause.expires_ms >= expected_event.ts);
    assert_eq!(live_pause.expression.as_deref(), Some("false"));

    let delivery = claim_authenticated_delivery(&pool, &terminal, &generated, 1_000)
        .await
        .unwrap();
    let prepared = prepare_delivery(&pool, delivery, 1_000).await.unwrap();
    assert!(
        prepared.direct_targets().iter().any(|direct| {
            direct.run_id() == valkey.target.run_id
                && direct.function_id() == valkey.target.function_id
                && direct.account_id() == valkey.target.account_id
                && direct.workspace_id() == valkey.target.workspace_id
                && direct.pause_step_id() == EVENT_PAUSE_STEP
        }),
        "the PostgreSQL lookup must authenticate this run's exact pause identity"
    );
    let resumed =
        apply_prepared_delivery_with_clock(&valkey.executor, &prepared, || expected_event.ts)
            .await
            .unwrap();

    assert!(
        resumed.is_empty(),
        "a false expression is a successful no-op"
    );
    assert_no_effects(&valkey).await;
    let pause_after = valkey.executor.pauses.by_id(&pause_id).await.unwrap();
    assert_eq!(
        pause_after,
        Some(live_pause),
        "the unmatched pause must remain live"
    );
}

#[tokio::test]
async fn postgres_generated_no_match_delivery_only_resumes_the_exact_step_for_a_run() {
    let (pool, terminal, parent) = fixture().await;
    project_no_match(&pool, &terminal, &parent).await;
    let generated = generated_event(&terminal);
    let expected_event = ProjectionEventV1::from_json(&generated.delivery_event_json).unwrap();
    let target = seed_wait_target(&pool, &expected_event.name, expected_event.ts, true, None).await;
    let valkey = ValkeyFixture::new(target, expected_event.ts).await;
    valkey
        .save_wait_pause(&expected_event.name, expected_event.ts)
        .await;
    let wrong_step = "another-wait-step";
    valkey
        .save_wait_pause_at_step(&expected_event.name, expected_event.ts, wrong_step)
        .await;

    let delivery = claim_authenticated_delivery(&pool, &terminal, &generated, 1_000)
        .await
        .unwrap();
    let prepared = prepare_delivery(&pool, delivery, 1_000).await.unwrap();
    let resumed = apply_prepared_delivery(&valkey.executor, &prepared)
        .await
        .unwrap();
    assert_eq!(resumed.len(), 1);
    assert_eq!(resumed[0].data_key, EVENT_PAUSE_STEP);

    let saved_steps = valkey
        .run_state
        .load_steps(&valkey.target.function_id, &valkey.target.run_id)
        .await
        .unwrap();
    assert_eq!(
        saved_steps.keys().map(String::as_str).collect::<Vec<_>>(),
        vec![EVENT_PAUSE_STEP]
    );
    let jobs = valkey
        .queue
        .run_jobs(&valkey.target.run_id, &valkey.target.workspace_id)
        .await
        .unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(
        valkey
            .executor
            .pauses
            .by_id(&wait_pause_id(&valkey.target.run_id, wrong_step))
            .await
            .unwrap()
            .as_ref()
            .map(|pause| pause.data_key.as_str()),
        Some(wrong_step),
        "a same-run pause outside the authorized step set must not be deleted"
    );
    assert!(
        valkey
            .executor
            .pauses
            .by_id(&wait_pause_id(&valkey.target.run_id, EVENT_PAUSE_STEP))
            .await
            .unwrap()
            .is_some(),
        "the direct receipt path leaves pause cleanup to its caller"
    );
}

#[tokio::test]
async fn postgres_generated_no_match_delivery_rejects_a_missing_exact_step_mismatch() {
    let (pool, terminal, parent) = fixture().await;
    project_no_match(&pool, &terminal, &parent).await;
    let generated = generated_event(&terminal);
    let expected_event = ProjectionEventV1::from_json(&generated.delivery_event_json).unwrap();
    let target = seed_wait_target(&pool, &expected_event.name, expected_event.ts, true, None).await;
    let valkey = ValkeyFixture::new(target, expected_event.ts).await;
    let wrong_step = "another-wait-step";
    valkey
        .save_wait_pause_at_step(&expected_event.name, expected_event.ts, wrong_step)
        .await;

    let delivery = claim_authenticated_delivery(&pool, &terminal, &generated, 1_000)
        .await
        .unwrap();
    let prepared = prepare_delivery(&pool, delivery, 1_000).await.unwrap();
    let error = apply_prepared_delivery(&valkey.executor, &prepared)
        .await
        .expect_err("a still-live SQL target missing from Valkey must remain unacknowledged");
    assert!(error.contains("missing from Valkey"), "{error}");
    assert_no_effects(&valkey).await;
    assert!(
        valkey
            .executor
            .pauses
            .by_id(&wait_pause_id(&valkey.target.run_id, wrong_step))
            .await
            .unwrap()
            .is_some(),
        "a mismatched same-run pause must not be deleted"
    );
}

#[tokio::test]
async fn postgres_generated_no_match_delivery_rejects_changed_still_eligible_pause() {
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
    let prepared = prepare_delivery(&pool, delivery, 1_000).await.unwrap();

    let pause_id = wait_pause_id(&valkey.target.run_id, EVENT_PAUSE_STEP);
    let mut changed = valkey
        .executor
        .pauses
        .by_id(&pause_id)
        .await
        .unwrap()
        .unwrap();
    changed.step_name.push_str(" changed while still eligible");
    let mut connection = valkey._server.connection().await;
    redis::cmd("SET")
        .arg(valkey.executor.pauses.keys().pause(&pause_id))
        .arg(serde_json::to_string(&changed).unwrap())
        .query_async::<()>(&mut connection)
        .await
        .unwrap();

    let error = apply_prepared_delivery(&valkey.executor, &prepared)
        .await
        .expect_err("a changed but still-eligible target must remain unacknowledged");
    assert!(error.contains("changed while still eligible"), "{error}");
    assert_no_effects(&valkey).await;
}

#[tokio::test]
async fn postgres_generated_no_match_delivery_rejects_pause_disappearance_before_mutation() {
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
    let prepared = prepare_delivery(&pool, delivery, 1_000).await.unwrap();

    // Keep the event-index payload to model a pause disappearing after the
    // executor's candidate read but before its immediate by-ID recheck.
    let mut connection = valkey._server.connection().await;
    let deleted: i64 = redis::cmd("DEL")
        .arg(
            valkey
                .executor
                .pauses
                .keys()
                .pause(&wait_pause_id(&valkey.target.run_id, EVENT_PAUSE_STEP)),
        )
        .query_async(&mut connection)
        .await
        .unwrap();
    assert_eq!(deleted, 1);

    let error = apply_prepared_delivery(&valkey.executor, &prepared)
        .await
        .expect_err("the vanished, still-live target must not be acknowledged");
    assert!(error.contains("disappeared before mutation"), "{error}");
    assert_no_effects(&valkey).await;
    assert_eq!(
        valkey
            .executor
            .pauses
            .by_event(&valkey.target.workspace_id, &expected_event.name)
            .await
            .unwrap()
            .len(),
        1,
        "the stale event index demonstrates the read/delete race without removing another pause"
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
        "SELECT count(*)::bigint FROM native_generated_event_delivery_leases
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
    assert!(prepared.direct_targets().is_empty());
    assert_eq!(
        apply_prepared_delivery(&valkey.executor, &prepared)
            .await
            .unwrap()
            .len(),
        0
    );
    assert_no_effects(&valkey).await;
}

#[tokio::test]
async fn postgres_generated_no_match_delivery_rejects_wrong_app_without_valkey_effect() {
    let (pool, terminal, parent) = fixture().await;
    project_no_match(&pool, &terminal, &parent).await;
    let generated = generated_event(&terminal);
    let expected_event = ProjectionEventV1::from_json(&generated.delivery_event_json).unwrap();
    let target = seed_wait_target(&pool, &expected_event.name, expected_event.ts, true, None).await;
    let valkey = ValkeyFixture::new(target, expected_event.ts).await;
    valkey
        .save_wait_pause(&expected_event.name, expected_event.ts)
        .await;
    let wrong_app_id = Uuid::new_v4().to_string();
    let update = sqlx::query("UPDATE functions SET app_id=$1 WHERE id=$2")
        .bind(&wrong_app_id)
        .bind(&valkey.target.function_id)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(update.rows_affected(), 1);
    let stored_app_id: String = sqlx::query_scalar("SELECT app_id FROM functions WHERE id=$1")
        .bind(&valkey.target.function_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(stored_app_id.trim(), wrong_app_id);
    assert_ne!(stored_app_id.trim(), valkey.target.app_id);

    let delivery = claim_authenticated_delivery(&pool, &terminal, &generated, 1_000)
        .await
        .unwrap();
    let prepared = prepare_delivery(&pool, delivery, 1_000).await.unwrap();
    assert!(
        prepared
            .direct_targets()
            .iter()
            .all(|candidate| candidate.run_id() != valkey.target.run_id)
    );
    assert!(
        apply_prepared_delivery(&valkey.executor, &prepared)
            .await
            .unwrap()
            .is_empty()
    );
    assert_no_effects(&valkey).await;
}

#[tokio::test]
async fn postgres_generated_no_match_delivery_rejects_finalized_or_finished_targets() {
    let (pool, terminal, parent) = fixture().await;
    project_no_match(&pool, &terminal, &parent).await;
    let generated = generated_event(&terminal);
    let expected_event = ProjectionEventV1::from_json(&generated.delivery_event_json).unwrap();
    let finalized_target =
        seed_wait_target(&pool, &expected_event.name, expected_event.ts, true, None).await;
    let finished_target =
        seed_wait_target(&pool, &expected_event.name, expected_event.ts, true, None).await;
    let finalized_valkey = ValkeyFixture::new(finalized_target, expected_event.ts).await;
    finalized_valkey
        .save_wait_pause(&expected_event.name, expected_event.ts)
        .await;
    let finished_valkey = ValkeyFixture::new(finished_target, expected_event.ts).await;
    finished_valkey
        .save_wait_pause(&expected_event.name, expected_event.ts)
        .await;

    let finalization_payload = b"terminal";
    let finalized_run_bytes = Ulid::from_string(&finalized_valkey.target.run_id)
        .unwrap()
        .to_bytes();
    let finished_run_bytes = Ulid::from_string(&finished_valkey.target.run_id)
        .unwrap()
        .to_bytes();
    sqlx::query(
        "INSERT INTO native_finalizations(run_id,payload,payload_sha256,created_at_ms)
         VALUES($1,$2,$3,0)",
    )
    .bind(finalized_run_bytes.as_slice())
    .bind(finalization_payload.as_slice())
    .bind(crate::postgres_terminal_store::digest(finalization_payload))
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO function_finishes(run_id,status,output,completed_step_count)
         VALUES($1,'Completed','{}',1)",
    )
    .bind(finished_run_bytes.as_slice())
    .execute(&pool)
    .await
    .unwrap();

    let delivery = claim_authenticated_delivery(&pool, &terminal, &generated, 1_000)
        .await
        .unwrap();
    let finalized_prepared = prepare_delivery(&pool, delivery.clone(), 1_000)
        .await
        .unwrap();
    assert!(
        finalized_prepared
            .direct_targets()
            .iter()
            .all(|candidate| candidate.run_id() != finalized_valkey.target.run_id),
        "a finalized run must not appear among live delivery targets"
    );
    assert!(
        apply_prepared_delivery(&finalized_valkey.executor, &finalized_prepared)
            .await
            .unwrap()
            .is_empty()
    );
    assert_no_effects(&finalized_valkey).await;

    let finished_prepared = prepare_delivery(&pool, delivery, 1_000).await.unwrap();
    assert!(
        finished_prepared
            .direct_targets()
            .iter()
            .all(|candidate| candidate.run_id() != finished_valkey.target.run_id),
        "a finished run must not appear among live delivery targets"
    );
    assert!(
        apply_prepared_delivery(&finished_valkey.executor, &finished_prepared)
            .await
            .unwrap()
            .is_empty()
    );
    assert_no_effects(&finished_valkey).await;
}

#[tokio::test]
async fn postgres_generated_no_match_delivery_uses_processing_time_for_expiry() {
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
    let processing_clock_ms = std::cell::Cell::new(expected_event.ts);
    let clock_reads = std::cell::Cell::new(0);
    let prepared = prepare_delivery(&pool, delivery, 1_000).await.unwrap();
    let expired_at_ms = expected_event.ts + 60_001;
    processing_clock_ms.set(expired_at_ms);
    assert!(
        prepared.delivery().event_ts_ms() < expired_at_ms,
        "event timestamp and processing-time expiry clock must remain distinct"
    );
    assert!(
        prepared
            .direct_targets()
            .iter()
            .any(|candidate| candidate.run_id() == valkey.target.run_id)
    );
    assert!(
        apply_prepared_delivery_with_clock(&valkey.executor, &prepared, || {
            clock_reads.set(clock_reads.get() + 1);
            processing_clock_ms.get()
        })
        .await
        .unwrap()
        .is_empty(),
        "the pause is expired at apply time even though the event predates expiry"
    );
    assert_eq!(
        clock_reads.get(),
        1,
        "apply samples the injected clock once"
    );
    assert_no_effects(&valkey).await;
}

#[tokio::test]
async fn postgres_generated_no_match_delivery_uses_receipt_time_for_creation_grace() {
    let (pool, terminal, parent) = fixture().await;
    project_no_match(&pool, &terminal, &parent).await;
    let generated = generated_event(&terminal);
    let expected_event = ProjectionEventV1::from_json(&generated.delivery_event_json).unwrap();
    let target = seed_wait_target(&pool, &expected_event.name, expected_event.ts, true, None).await;
    let delivery = claim_authenticated_delivery(&pool, &terminal, &generated, 1_000)
        .await
        .unwrap();

    let receipt_received_at_ms = expected_event.ts + 20_000;
    let processing_now_ms = receipt_received_at_ms + 20_000;
    let late_step_id = "wait-for-generated-event-late";
    let expiry_ms = processing_now_ms + 1_000;
    sqlx::query(
        "UPDATE events
         SET received_at = TIMESTAMP 'epoch'
             + (INTERVAL '1 day' * (($4::bigint / 86400000)::integer))
             + (INTERVAL '1 millisecond' * (($4::bigint % 86400000)::integer))
         WHERE rust_row_id=$1 AND account_id=$2 AND workspace_id=$3",
    )
    .bind(delivery.event_row_id())
    .bind(delivery.account_id())
    .bind(delivery.workspace_id())
    .bind(receipt_received_at_ms)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE native_pauses SET created_at_ms=$3,expires_at_ms=$4
         WHERE run_id=$1 AND step_id=$2",
    )
    .bind(&target.run_id)
    .bind(&target.pause_step_id)
    .bind(receipt_received_at_ms + 5_000)
    .bind(expiry_ms)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO native_pauses
         (run_id,step_id,function_id,account_id,workspace_id,event_name,expression,
          trigger_event,created_at_ms,expires_at_ms,state,resume_data,opcode,cancel,signal_id)
         SELECT run_id,$3,function_id,account_id,workspace_id,event_name,expression,
                trigger_event,$4,$5,state,resume_data,opcode,cancel,signal_id
         FROM native_pauses WHERE run_id=$1 AND step_id=$2",
    )
    .bind(&target.run_id)
    .bind(&target.pause_step_id)
    .bind(late_step_id)
    .bind(receipt_received_at_ms + 5_001)
    .bind(expiry_ms)
    .execute(&pool)
    .await
    .unwrap();

    let valkey = ValkeyFixture::new(target, expected_event.ts).await;
    valkey
        .save_wait_pause_at_times(
            &expected_event.name,
            receipt_received_at_ms + 5_000,
            expiry_ms,
            EVENT_PAUSE_STEP,
        )
        .await;
    valkey
        .save_wait_pause_at_times(
            &expected_event.name,
            receipt_received_at_ms + 5_001,
            expiry_ms,
            late_step_id,
        )
        .await;

    let prepared = generated_event_consumer::prepare_authenticated_delivery(&pool, delivery)
        .await
        .unwrap();
    assert_eq!(prepared.received_at_ms(), receipt_received_at_ms);
    assert_ne!(prepared.delivery().event_ts_ms(), prepared.received_at_ms());
    assert_ne!(processing_now_ms, prepared.received_at_ms());
    assert_eq!(
        prepared
            .delivery()
            .event()
            .get("ts")
            .and_then(serde_json::Value::as_i64),
        Some(expected_event.ts),
        "the original payload timestamp stays intact"
    );

    assert_eq!(
        apply_prepared_delivery_with_clock(&valkey.executor, &prepared, || processing_now_ms)
            .await
            .unwrap()
            .len(),
        1,
        "the exact +5000 ms creation boundary is eligible"
    );
    let steps = valkey
        .run_state
        .load_steps(&valkey.target.function_id, &valkey.target.run_id)
        .await
        .unwrap();
    assert!(steps.contains_key(EVENT_PAUSE_STEP));
    assert!(!steps.contains_key(late_step_id));
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&steps[EVENT_PAUSE_STEP]).unwrap(),
        *prepared.delivery().event()
    );
    sqlx::query("UPDATE native_pauses SET state='consumed' WHERE run_id=$1 AND state='pending'")
        .bind(&valkey.target.run_id)
        .execute(&pool)
        .await
        .unwrap();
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
    let wrong_account_id = Uuid::new_v4().to_string();
    let wrong_tenant = no_match_delivery::claim_no_match_delivery(
        &pool,
        &wrong_account_id,
        delivery.workspace_id(),
        delivery.parent_run_id(),
        delivery.generated_index(),
        || 1_000,
        LEASE_DURATION_MS,
    )
    .await;
    assert!(matches!(wrong_tenant, Err(PostgresTerminalError::Conflict)));

    sqlx::query(
        "ALTER TABLE native_generated_event_deliveries
         DISABLE TRIGGER native_generated_event_delivery_immutable",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE native_generated_event_deliveries
         SET delivery_payload=jsonb_set(delivery_payload::jsonb, '{name}',
             to_jsonb('tampered/event'::text))::text
         WHERE parent_run_id=$1 AND generated_index=$2",
    )
    .bind(delivery.parent_run_id().as_slice())
    .bind(i32::from(delivery.generated_index()))
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "ALTER TABLE native_generated_event_deliveries
         ENABLE TRIGGER native_generated_event_delivery_immutable",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(
        prepare_delivery(&pool, delivery.clone(), 1_000)
            .await
            .is_err(),
        "an invalid stored delivery payload must be rejected during preparation"
    );
    let generation: i64 = sqlx::query_scalar(
        "SELECT generation FROM native_generated_event_delivery_leases
         WHERE account_id=$1 AND workspace_id=$2 AND parent_run_id=$3 AND generated_index=$4",
    )
    .bind(delivery.account_id())
    .bind(delivery.workspace_id())
    .bind(delivery.parent_run_id().as_slice())
    .bind(i32::from(delivery.generated_index()))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(generation, delivery.lease_generation());
    assert_no_effects(&valkey).await;
}

#[tokio::test]
async fn postgres_generated_no_match_failed_retry_rolls_back_without_changing_claim() {
    let (pool, terminal, _) = fixture().await;
    let parent =
        ScheduleSource::from_bytes(terminal.payload().source.source_payload.as_bytes()).unwrap();
    project_no_match(&pool, &terminal, &parent).await;
    let generated = generated_event(&terminal);
    let delivery = claim_authenticated_delivery(&pool, &terminal, &generated, 1_000)
        .await
        .unwrap();
    let parent_run_id = delivery.parent_run_id();
    let generated_index = delivery.generated_index();

    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    let before =
        super::generated_delivery_lease_state(&mut transaction, parent_run_id, generated_index)
            .await;
    transaction.commit().await.unwrap();

    sqlx::query(
        "ALTER TABLE native_generated_event_deliveries
         DISABLE TRIGGER native_generated_event_delivery_immutable",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE native_generated_event_deliveries
         SET delivery_payload=jsonb_set(delivery_payload::jsonb, '{name}',
             to_jsonb('tampered/retry'::text))::text
         WHERE parent_run_id=$1 AND generated_index=$2",
    )
    .bind(parent_run_id.as_slice())
    .bind(i32::from(generated_index))
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "ALTER TABLE native_generated_event_deliveries
         ENABLE TRIGGER native_generated_event_delivery_immutable",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert!(
        prepare_delivery(&pool, delivery.clone(), 1_000)
            .await
            .is_err(),
        "a retry with a changed stored body must fail"
    );

    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    let after =
        super::generated_delivery_lease_state(&mut transaction, parent_run_id, generated_index)
            .await;
    transaction.rollback().await.unwrap();
    assert_eq!(
        after, before,
        "failed retry must leave the live claim unchanged"
    );
    assert_eq!(after.0, Some(delivery.lease_until_ms()));
    assert_eq!(after.1, Some(delivery.lease_token()));
    assert_eq!(after.2, delivery.lease_generation());
    assert_eq!(after.3, None);
}

#[tokio::test]
async fn postgres_generated_no_match_delivery_rolls_back_invalid_payload_claim() {
    let (pool, terminal, parent) = fixture().await;
    project_no_match(&pool, &terminal, &parent).await;
    let generated = generated_event(&terminal);
    sqlx::query(
        "ALTER TABLE native_generated_event_deliveries
         DISABLE TRIGGER native_generated_event_delivery_immutable",
    )
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE native_generated_event_deliveries
         SET delivery_payload=jsonb_set(delivery_payload::jsonb, '{name}',
             to_jsonb('tampered/event'::text))::text
         WHERE parent_run_id=$1 AND generated_index=$2",
    )
    .bind(terminal.payload().source.run_id.as_slice())
    .bind(i32::from(generated.generated_index))
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "ALTER TABLE native_generated_event_deliveries
         ENABLE TRIGGER native_generated_event_delivery_immutable",
    )
    .execute(&pool)
    .await
    .unwrap();

    assert!(
        claim_authenticated_delivery(&pool, &terminal, &generated, 1_000)
            .await
            .is_err(),
        "an invalid stored delivery payload must be rejected"
    );
    assert_eq!(
        super::lease_row_count(&pool, terminal.payload().source.run_id).await,
        0,
        "rolling back an invalid claimed payload must remove its claim"
    );
}

async fn claim_no_match_payload_lease(
    pool: &PgPool,
    terminal: &TerminalPayload,
    parent: &ScheduleSource,
    generated_index: u16,
    now_ms: i64,
    lease_duration_ms: i64,
) -> super::super::lease::DeliveryLease {
    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    let super::super::lease::ClaimOutcome::Claimed(lease) = super::super::lease::claim_in(
        &mut transaction,
        &parent.identity().account_id,
        &parent.identity().env_id,
        terminal.payload().source.run_id,
        generated_index,
        || now_ms,
        lease_duration_ms,
    )
    .await
    .unwrap() else {
        panic!("no-match payload lease should be claimable");
    };
    transaction.commit().await.unwrap();
    lease
}

#[tokio::test]
async fn postgres_generated_delivery_payload_read_returns_exact_bytes_for_each_family_and_rolls_back()
 {
    let (pool, terminal, parent) = fixture().await;
    project_no_match(&pool, &terminal, &parent).await;
    let generated = terminal
        .payload()
        .all_generated_events()
        .collect::<Vec<_>>();
    let generated_index = u16::from(generated[0].generated_index);
    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    let super::super::lease::ClaimOutcome::Claimed(lease) = super::super::lease::claim_in(
        &mut transaction,
        &parent.identity().account_id,
        &parent.identity().env_id,
        terminal.payload().source.run_id,
        generated_index,
        || 100,
        LEASE_DURATION_MS,
    )
    .await
    .unwrap() else {
        panic!("no-match payload lease should be claimable");
    };
    let before = super::generated_delivery_lease_state(
        &mut transaction,
        terminal.payload().source.run_id,
        generated_index,
    )
    .await;
    let payload = super::super::lease::read_claimed_payload_in(
        &mut transaction,
        &parent.identity().account_id,
        &parent.identity().env_id,
        terminal.payload().source.run_id,
        generated_index,
        lease.token,
        lease.generation,
        || 110,
    )
    .await
    .unwrap();
    assert_eq!(
        payload.as_bytes(),
        generated[0].delivery_event_json.as_bytes()
    );
    assert_eq!(
        super::generated_delivery_lease_state(
            &mut transaction,
            terminal.payload().source.run_id,
            generated_index,
        )
        .await,
        before,
        "reading the no-match payload must leave lease state unchanged"
    );
    transaction.rollback().await.unwrap();
    assert_eq!(
        super::lease_row_count(&pool, terminal.payload().source.run_id).await,
        0,
        "rolling back the caller transaction must remove its claim"
    );
    drop(connection);

    let (pool, terminal, parent, child) = super::sealed_single_child_lease_fixture().await;
    let generated = terminal
        .payload()
        .all_generated_events()
        .find(|event| u16::from(event.generated_index) == child.generated_index)
        .unwrap();
    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    let super::super::lease::ClaimOutcome::Claimed(lease) =
        super::super::lease::claim_single_child_delivery_in(
            &mut transaction,
            &parent.identity().account_id,
            &parent.identity().env_id,
            terminal.payload().source.run_id,
            child.generated_index,
            || 200,
            LEASE_DURATION_MS,
        )
        .await
        .unwrap()
    else {
        panic!("single-child payload lease should be claimable");
    };
    let before = super::generated_delivery_lease_state(
        &mut transaction,
        terminal.payload().source.run_id,
        child.generated_index,
    )
    .await;
    let payload = super::super::lease::read_single_child_claimed_payload_in(
        &mut transaction,
        &parent.identity().account_id,
        &parent.identity().env_id,
        terminal.payload().source.run_id,
        child.generated_index,
        lease.token,
        lease.generation,
        || 210,
    )
    .await
    .unwrap();
    assert_eq!(payload.as_bytes(), generated.delivery_event_json.as_bytes());
    assert_eq!(
        super::generated_delivery_lease_state(
            &mut transaction,
            terminal.payload().source.run_id,
            child.generated_index,
        )
        .await,
        before,
        "reading the single-child payload must leave lease state unchanged"
    );
    transaction.commit().await.unwrap();
    drop(connection);

    let (pool, terminal, parent) = super::sealed_multiple_children_lease_fixture().await;
    let generated = terminal
        .payload()
        .all_generated_events()
        .collect::<Vec<_>>();
    assert!(generated.len() > 1);
    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    for (index, event) in generated.iter().enumerate() {
        let generated_index = u16::from(event.generated_index);
        assert_eq!(generated_index as usize, index);
        let super::super::lease::ClaimOutcome::Claimed(lease) =
            super::super::lease::claim_multiple_children_delivery_in(
                &mut transaction,
                &parent.identity().account_id,
                &parent.identity().env_id,
                terminal.payload().source.run_id,
                generated_index,
                || 300 + index as i64,
                LEASE_DURATION_MS,
            )
            .await
            .unwrap()
        else {
            panic!("multiple-child payload lease should be claimable");
        };
        let before = super::generated_delivery_lease_state(
            &mut transaction,
            terminal.payload().source.run_id,
            generated_index,
        )
        .await;
        let payload = super::super::lease::read_multiple_children_claimed_payload_in(
            &mut transaction,
            &parent.identity().account_id,
            &parent.identity().env_id,
            terminal.payload().source.run_id,
            generated_index,
            lease.token,
            lease.generation,
            || 310 + index as i64,
        )
        .await
        .unwrap();
        assert_eq!(payload.as_bytes(), event.delivery_event_json.as_bytes());
        assert_eq!(
            super::generated_delivery_lease_state(
                &mut transaction,
                terminal.payload().source.run_id,
                generated_index,
            )
            .await,
            before,
            "reading a multiple-child payload must leave lease state unchanged"
        );
    }
    transaction.commit().await.unwrap();
}

#[tokio::test]
async fn postgres_generated_delivery_payload_read_rejects_stale_expired_wrong_token_tenant_family_and_index()
 {
    let (pool, terminal, parent) = fixture().await;
    project_no_match(&pool, &terminal, &parent).await;
    let generated = generated_event(&terminal);
    let generated_index = u16::from(generated.generated_index);
    let first = claim_no_match_payload_lease(
        &pool,
        &terminal,
        &parent,
        generated_index,
        100,
        LEASE_DURATION_MS,
    )
    .await;

    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    let before = super::generated_delivery_lease_state(
        &mut transaction,
        terminal.payload().source.run_id,
        generated_index,
    )
    .await;
    let account_id = &parent.identity().account_id;
    let workspace_id = &parent.identity().env_id;
    let parent_run_id = terminal.payload().source.run_id;
    for result in [
        super::super::lease::read_claimed_payload_in(
            &mut transaction,
            account_id,
            workspace_id,
            parent_run_id,
            generated_index,
            Uuid::new_v4(),
            first.generation,
            || 110,
        )
        .await,
        super::super::lease::read_claimed_payload_in(
            &mut transaction,
            account_id,
            workspace_id,
            parent_run_id,
            generated_index,
            first.token,
            first.generation + 1,
            || 110,
        )
        .await,
        super::super::lease::read_claimed_payload_in(
            &mut transaction,
            &Uuid::new_v4().to_string(),
            workspace_id,
            parent_run_id,
            generated_index,
            first.token,
            first.generation,
            || 110,
        )
        .await,
        super::super::lease::read_claimed_payload_in(
            &mut transaction,
            account_id,
            &Uuid::new_v4().to_string(),
            parent_run_id,
            generated_index,
            first.token,
            first.generation,
            || 110,
        )
        .await,
        super::super::lease::read_claimed_payload_in(
            &mut transaction,
            account_id,
            workspace_id,
            parent_run_id,
            u16::MAX,
            first.token,
            first.generation,
            || 110,
        )
        .await,
        super::super::lease::read_single_child_claimed_payload_in(
            &mut transaction,
            account_id,
            workspace_id,
            parent_run_id,
            generated_index,
            first.token,
            first.generation,
            || 110,
        )
        .await,
        super::super::lease::read_multiple_children_claimed_payload_in(
            &mut transaction,
            account_id,
            workspace_id,
            parent_run_id,
            generated_index,
            first.token,
            first.generation,
            || 110,
        )
        .await,
        super::super::lease::read_claimed_payload_in(
            &mut transaction,
            account_id,
            workspace_id,
            parent_run_id,
            generated_index,
            first.token,
            first.generation,
            || first.lease_until_ms,
        )
        .await,
    ] {
        assert!(matches!(result, Err(PostgresTerminalError::Conflict)));
    }
    assert_eq!(
        super::generated_delivery_lease_state(&mut transaction, parent_run_id, generated_index,)
            .await,
        before,
        "rejected payload reads must not mutate lease state"
    );

    let super::super::lease::ClaimOutcome::Claimed(reclaimed) = super::super::lease::claim_in(
        &mut transaction,
        account_id,
        workspace_id,
        parent_run_id,
        generated_index,
        || first.lease_until_ms,
        LEASE_DURATION_MS,
    )
    .await
    .unwrap() else {
        panic!("expired no-match payload lease should be reclaimed");
    };
    assert_eq!(reclaimed.generation, first.generation + 1);
    assert!(matches!(
        super::super::lease::read_claimed_payload_in(
            &mut transaction,
            account_id,
            workspace_id,
            parent_run_id,
            generated_index,
            first.token,
            first.generation,
            || first.lease_until_ms + 1,
        )
        .await,
        Err(PostgresTerminalError::Conflict)
    ));
    let before_live_read =
        super::generated_delivery_lease_state(&mut transaction, parent_run_id, generated_index)
            .await;
    let payload = super::super::lease::read_claimed_payload_in(
        &mut transaction,
        account_id,
        workspace_id,
        parent_run_id,
        generated_index,
        reclaimed.token,
        reclaimed.generation,
        || first.lease_until_ms + 1,
    )
    .await
    .unwrap();
    assert_eq!(payload.as_bytes(), generated.delivery_event_json.as_bytes());
    assert_eq!(
        super::generated_delivery_lease_state(&mut transaction, parent_run_id, generated_index,)
            .await,
        before_live_read,
        "a successful payload read must not renew or otherwise change the lease"
    );
    transaction.commit().await.unwrap();
}

#[tokio::test]
async fn postgres_generated_delivery_payload_read_fails_closed_for_tampering_missing_rows_and_identity_mismatch()
 {
    let (pool, terminal, parent) = fixture().await;
    project_no_match(&pool, &terminal, &parent).await;
    let generated = generated_event(&terminal);
    let generated_index = u16::from(generated.generated_index);
    let lease = claim_no_match_payload_lease(
        &pool,
        &terminal,
        &parent,
        generated_index,
        100,
        LEASE_DURATION_MS,
    )
    .await;
    sqlx::query("ALTER TABLE native_generated_event_deliveries DISABLE TRIGGER native_generated_event_delivery_immutable")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE native_generated_event_deliveries
         SET delivery_payload=jsonb_set(delivery_payload::jsonb, '{name}', to_jsonb('tampered/event'::text))::text
         WHERE parent_run_id=$1 AND generated_index=$2",
    )
    .bind(terminal.payload().source.run_id.as_slice())
    .bind(i32::from(generated_index))
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("ALTER TABLE native_generated_event_deliveries ENABLE TRIGGER native_generated_event_delivery_immutable")
        .execute(&pool)
        .await
        .unwrap();
    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    assert!(matches!(
        super::super::lease::read_claimed_payload_in(
            &mut transaction,
            &parent.identity().account_id,
            &parent.identity().env_id,
            terminal.payload().source.run_id,
            generated_index,
            lease.token,
            lease.generation,
            || 110,
        )
        .await,
        Err(PostgresTerminalError::Conflict)
    ));
    transaction.rollback().await.unwrap();

    let (pool, terminal, parent) = fixture().await;
    project_no_match(&pool, &terminal, &parent).await;
    let generated = generated_event(&terminal);
    let generated_index = u16::from(generated.generated_index);
    let lease = claim_no_match_payload_lease(
        &pool,
        &terminal,
        &parent,
        generated_index,
        200,
        LEASE_DURATION_MS,
    )
    .await;
    sqlx::query("ALTER TABLE native_generated_event_deliveries DISABLE TRIGGER native_generated_event_delivery_immutable")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE native_generated_event_deliveries
         SET event_ts_ms=event_ts_ms+1
         WHERE parent_run_id=$1 AND generated_index=$2",
    )
    .bind(terminal.payload().source.run_id.as_slice())
    .bind(i32::from(generated_index))
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("ALTER TABLE native_generated_event_deliveries ENABLE TRIGGER native_generated_event_delivery_immutable")
        .execute(&pool)
        .await
        .unwrap();
    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    assert!(matches!(
        super::super::lease::read_claimed_payload_in(
            &mut transaction,
            &parent.identity().account_id,
            &parent.identity().env_id,
            terminal.payload().source.run_id,
            generated_index,
            lease.token,
            lease.generation,
            || 210,
        )
        .await,
        Err(PostgresTerminalError::Conflict)
    ));
    transaction.rollback().await.unwrap();

    let (pool, terminal, parent) = fixture().await;
    project_no_match(&pool, &terminal, &parent).await;
    let generated = generated_event(&terminal);
    let generated_index = u16::from(generated.generated_index);
    let lease = claim_no_match_payload_lease(
        &pool,
        &terminal,
        &parent,
        generated_index,
        300,
        LEASE_DURATION_MS,
    )
    .await;
    sqlx::query("ALTER TABLE native_generated_event_deliveries DISABLE TRIGGER native_generated_event_delivery_immutable")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE native_generated_event_deliveries SET event_internal_id=$3
         WHERE parent_run_id=$1 AND generated_index=$2",
    )
    .bind(terminal.payload().source.run_id.as_slice())
    .bind(i32::from(generated_index))
    .bind(Ulid::new().to_bytes().as_slice())
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("ALTER TABLE native_generated_event_deliveries ENABLE TRIGGER native_generated_event_delivery_immutable")
        .execute(&pool)
        .await
        .unwrap();
    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    assert!(matches!(
        super::super::lease::read_claimed_payload_in(
            &mut transaction,
            &parent.identity().account_id,
            &parent.identity().env_id,
            terminal.payload().source.run_id,
            generated_index,
            lease.token,
            lease.generation,
            || 310,
        )
        .await,
        Err(PostgresTerminalError::Conflict)
    ));
    transaction.rollback().await.unwrap();

    let (pool, terminal, parent) = fixture().await;
    project_no_match(&pool, &terminal, &parent).await;
    let generated = generated_event(&terminal);
    let generated_index = u16::from(generated.generated_index);
    sqlx::query("ALTER TABLE native_generated_event_deliveries DISABLE TRIGGER native_generated_event_delivery_immutable")
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(
        "DELETE FROM native_generated_event_deliveries
         WHERE parent_run_id=$1 AND generated_index=$2",
    )
    .bind(terminal.payload().source.run_id.as_slice())
    .bind(i32::from(generated_index))
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query("ALTER TABLE native_generated_event_deliveries ENABLE TRIGGER native_generated_event_delivery_immutable")
        .execute(&pool)
        .await
        .unwrap();
    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    assert!(matches!(
        super::super::lease::read_claimed_payload_in(
            &mut transaction,
            &parent.identity().account_id,
            &parent.identity().env_id,
            terminal.payload().source.run_id,
            generated_index,
            Uuid::new_v4(),
            1,
            || 410,
        )
        .await,
        Err(PostgresTerminalError::Conflict)
    ));
    transaction.rollback().await.unwrap();
    assert_eq!(
        super::lease_row_count(&pool, terminal.payload().source.run_id).await,
        0,
        "a missing delivery row must not create lease state"
    );
}

async fn backend_waits_on_backend(
    observer: &mut sqlx::PgConnection,
    waiting_pid: i32,
    blocking_pid: i32,
) -> bool {
    sqlx::query_scalar(
        "SELECT COALESCE(activity.wait_event_type = 'Lock'
                            AND $2 = ANY(pg_blocking_pids(activity.pid)), FALSE)
         FROM pg_stat_activity AS activity
         WHERE activity.pid = $1",
    )
    .bind(waiting_pid)
    .bind(blocking_pid)
    .fetch_one(&mut *observer)
    .await
    .unwrap()
}

#[tokio::test]
async fn postgres_generated_delivery_resolver_leaves_pause_unlocked_while_waiting_on_status() {
    let (pool, terminal, parent) = fixture().await;
    project_no_match(&pool, &terminal, &parent).await;
    let generated = generated_event(&terminal);
    let expected_event = ProjectionEventV1::from_json(&generated.delivery_event_json).unwrap();
    let target = seed_wait_target(&pool, &expected_event.name, expected_event.ts, true, None).await;
    let delivery = claim_authenticated_delivery(&pool, &terminal, &generated, 1_000)
        .await
        .unwrap();
    let run_bytes = Ulid::from_string(&target.run_id).unwrap().to_bytes();

    let mut blocker_connection = pool.acquire().await.unwrap();
    let mut blocker_transaction = blocker_connection.begin().await.unwrap();
    let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *blocker_transaction)
        .await
        .unwrap();
    sqlx::query("SELECT run_id FROM native_run_status WHERE run_id=$1 FOR UPDATE")
        .bind(run_bytes.as_slice())
        .fetch_one(&mut *blocker_transaction)
        .await
        .unwrap();

    let resolver_pool = pool.clone();
    let mut resolver = Box::pin(generated_event_consumer::prepare_authenticated_delivery(
        &resolver_pool,
        delivery,
    ));
    let mut observer = pool.acquire().await.unwrap();
    let resolver_pid = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(pid) = sqlx::query_scalar::<_, i32>(
                "SELECT pid FROM pg_stat_activity
                 WHERE wait_event_type='Lock'
                   AND $1 = ANY(pg_blocking_pids(pid))
                   AND POSITION('status_function_id' IN query) > 0
                 ORDER BY query_start DESC LIMIT 1",
            )
            .bind(blocker_pid)
            .fetch_optional(&mut *observer)
            .await
            .unwrap()
            {
                break pid;
            }
            tokio::select! {
                biased;
                result = &mut resolver => match result {
                    Ok(_) => panic!("resolver finished before reaching the blocked status lock"),
                    Err(error) => panic!("resolver failed before reaching the blocked status lock: {error}"),
                },
                _ = tokio::time::sleep(Duration::from_millis(10)) => {}
            }
        }
    })
    .await
    .expect("resolver should reach the held run-status lock");
    assert!(backend_waits_on_backend(&mut observer, resolver_pid, blocker_pid).await);

    let pause_lock = sqlx::query(
        "SELECT run_id FROM native_pauses WHERE run_id=$1 AND step_id=$2 FOR UPDATE NOWAIT",
    )
    .bind(&target.run_id)
    .bind(&target.pause_step_id)
    .fetch_one(&mut *observer)
    .await;
    assert!(
        pause_lock.is_ok(),
        "resolver must not hold its pause lock while waiting for status: {:?}",
        pause_lock.err()
    );

    blocker_transaction.commit().await.unwrap();
    let prepared = resolver.await.unwrap();
    assert!(
        prepared
            .direct_targets()
            .iter()
            .any(|candidate| candidate.run_id() == target.run_id)
    );
    mark_target_wait_complete(&pool, &target).await;
}

#[tokio::test]
async fn postgres_generated_delivery_payload_read_holds_lease_lock_until_caller_transaction_ends() {
    let (pool, terminal, parent) = fixture().await;
    project_no_match(&pool, &terminal, &parent).await;
    let generated = generated_event(&terminal);
    let generated_index = u16::from(generated.generated_index);
    let lease = claim_no_match_payload_lease(
        &pool,
        &terminal,
        &parent,
        generated_index,
        100,
        LEASE_DURATION_MS,
    )
    .await;

    let mut reader_connection = pool.acquire().await.unwrap();
    let mut reader_transaction = reader_connection.begin().await.unwrap();
    let reader_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *reader_transaction)
        .await
        .unwrap();
    let payload = super::super::lease::read_claimed_payload_in(
        &mut reader_transaction,
        &parent.identity().account_id,
        &parent.identity().env_id,
        terminal.payload().source.run_id,
        generated_index,
        lease.token,
        lease.generation,
        || 110,
    )
    .await
    .unwrap();
    assert_eq!(payload.as_bytes(), generated.delivery_event_json.as_bytes());

    let mut writer_connection = pool.acquire().await.unwrap();
    let mut writer_transaction = writer_connection.begin().await.unwrap();
    let writer_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *writer_transaction)
        .await
        .unwrap();
    let mut update = Box::pin(
        sqlx::query(
            "UPDATE native_generated_event_delivery_leases
             SET lease_until_ms=$1
             WHERE parent_run_id=$2 AND generated_index=$3",
        )
        .bind(lease.lease_until_ms + 1)
        .bind(terminal.payload().source.run_id.as_slice())
        .bind(i32::from(generated_index))
        .execute(&mut *writer_transaction),
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            tokio::select! {
                biased;
                result = &mut update => {
                    panic!("writer completed before caller transaction ended (ok={})", result.is_ok());
                }
                _ = tokio::task::yield_now() => {}
            }
            if backend_waits_on_backend(&mut reader_transaction, writer_pid, reader_pid).await {
                break;
            }
        }
    })
    .await
    .expect("writer should wait on the payload reader's lease lock");

    reader_transaction.commit().await.unwrap();
    let updated = update.await.unwrap();
    assert_eq!(updated.rows_affected(), 1);
    writer_transaction.commit().await.unwrap();
}

#[tokio::test]
async fn postgres_generated_delivery_payload_read_samples_expiry_after_waiting_for_lease_lock() {
    use std::sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    };

    let (pool, terminal, parent) = fixture().await;
    project_no_match(&pool, &terminal, &parent).await;
    let generated = generated_event(&terminal);
    let generated_index = u16::from(generated.generated_index);
    let lease = claim_no_match_payload_lease(
        &pool,
        &terminal,
        &parent,
        generated_index,
        100,
        LEASE_DURATION_MS,
    )
    .await;

    for sampled_now_ms in [lease.lease_until_ms, lease.lease_until_ms + 1] {
        let mut blocker_connection = pool.acquire().await.unwrap();
        let mut blocker_transaction = blocker_connection.begin().await.unwrap();
        let blocker_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *blocker_transaction)
            .await
            .unwrap();
        sqlx::query(
            "SELECT receipt_id FROM native_generated_event_delivery_leases
             WHERE account_id=$1 AND workspace_id=$2 AND parent_run_id=$3
               AND generated_index=$4 FOR UPDATE",
        )
        .bind(&parent.identity().account_id)
        .bind(&parent.identity().env_id)
        .bind(terminal.payload().source.run_id.as_slice())
        .bind(i32::from(generated_index))
        .fetch_one(&mut *blocker_transaction)
        .await
        .unwrap();

        let mut reader_connection = pool.acquire().await.unwrap();
        let mut reader_transaction = reader_connection.begin().await.unwrap();
        let reader_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *reader_transaction)
            .await
            .unwrap();
        let clock = Arc::new(AtomicI64::new(lease.lease_until_ms - 1));
        let sampled_clock = Arc::clone(&clock);
        let mut payload_read = Box::pin(super::super::lease::read_claimed_payload_in(
            &mut reader_transaction,
            &parent.identity().account_id,
            &parent.identity().env_id,
            terminal.payload().source.run_id,
            generated_index,
            lease.token,
            lease.generation,
            move || sampled_clock.load(Ordering::SeqCst),
        ));
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                tokio::select! {
                    biased;
                    result = &mut payload_read => {
                        panic!("payload read completed before its lease lock was released (ok={})", result.is_ok());
                    }
                    _ = tokio::task::yield_now() => {}
                }
                if backend_waits_on_backend(&mut blocker_transaction, reader_pid, blocker_pid).await {
                    break;
                }
            }
        })
        .await
        .expect("payload read should wait on the lease lock");

        clock.store(sampled_now_ms, Ordering::SeqCst);
        blocker_transaction.commit().await.unwrap();
        assert!(matches!(
            payload_read.await,
            Err(PostgresTerminalError::Conflict)
        ));
        reader_transaction.commit().await.unwrap();
    }
}

#[tokio::test]
async fn postgres_generated_delivery_payload_read_holds_authenticated_payload_row_lock_until_caller_transaction_ends()
 {
    let (pool, terminal, parent) = fixture().await;
    project_no_match(&pool, &terminal, &parent).await;
    let generated = generated_event(&terminal);
    let generated_index = u16::from(generated.generated_index);
    let lease = claim_no_match_payload_lease(
        &pool,
        &terminal,
        &parent,
        generated_index,
        100,
        LEASE_DURATION_MS,
    )
    .await;

    let mut reader_connection = pool.acquire().await.unwrap();
    let mut reader_transaction = reader_connection.begin().await.unwrap();
    let reader_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *reader_transaction)
        .await
        .unwrap();
    let payload = super::super::lease::read_claimed_payload_in(
        &mut reader_transaction,
        &parent.identity().account_id,
        &parent.identity().env_id,
        terminal.payload().source.run_id,
        generated_index,
        lease.token,
        lease.generation,
        || 110,
    )
    .await
    .unwrap();
    assert_eq!(payload.as_bytes(), generated.delivery_event_json.as_bytes());

    let mut writer_connection = pool.acquire().await.unwrap();
    let mut writer_transaction = writer_connection.begin().await.unwrap();
    let writer_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *writer_transaction)
        .await
        .unwrap();
    let authenticated_rows = sqlx::query(
        "SELECT id FROM native_generated_event_deliveries
         WHERE account_id=$1 AND workspace_id=$2 AND parent_run_id=$3
           AND generated_index=$4 AND event_row_id=$5 AND event_internal_id=$6
           AND event_external_id=$7 AND delivery_sha256=$8",
    )
    .bind(&parent.identity().account_id)
    .bind(&parent.identity().env_id)
    .bind(terminal.payload().source.run_id.as_slice())
    .bind(i32::from(generated_index))
    .bind(lease.receipt.event_row_id)
    .bind(lease.receipt.event_internal_id.as_slice())
    .bind(&lease.receipt.event_external_id)
    .bind(&lease.receipt.delivery_sha256)
    .fetch_all(&mut *writer_transaction)
    .await
    .unwrap();
    assert_eq!(
        authenticated_rows.len(),
        1,
        "the authenticated delivery identity must resolve to exactly one payload row"
    );
    let delivery_id: i64 = authenticated_rows[0].try_get("id").unwrap();

    // The immutable trigger rejects even a no-op UPDATE. Matching the primary
    // key plus authenticated identity keeps this probe scoped to the one row.
    let mut update = Box::pin(
        sqlx::query(
            "UPDATE native_generated_event_deliveries
             SET delivery_payload=delivery_payload
             WHERE id=$1 AND account_id=$2 AND workspace_id=$3 AND parent_run_id=$4
               AND generated_index=$5 AND event_row_id=$6 AND event_internal_id=$7
               AND event_external_id=$8 AND delivery_sha256=$9",
        )
        .bind(delivery_id)
        .bind(&parent.identity().account_id)
        .bind(&parent.identity().env_id)
        .bind(terminal.payload().source.run_id.as_slice())
        .bind(i32::from(generated_index))
        .bind(lease.receipt.event_row_id)
        .bind(lease.receipt.event_internal_id.as_slice())
        .bind(&lease.receipt.event_external_id)
        .bind(&lease.receipt.delivery_sha256)
        .execute(&mut *writer_transaction),
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            tokio::select! {
                biased;
                result = &mut update => {
                    panic!("payload-row writer completed before caller transaction ended (ok={})", result.is_ok());
                }
                _ = tokio::task::yield_now() => {}
            }
            if backend_waits_on_backend(&mut reader_transaction, writer_pid, reader_pid).await {
                break;
            }
        }
    })
    .await
    .expect("payload-row writer should wait on the payload reader's row lock");

    reader_transaction.commit().await.unwrap();
    let update_error = update
        .await
        .expect_err("immutable delivery trigger should reject the no-op payload update");
    assert!(
        update_error.as_database_error().is_some_and(|error| error
            .message()
            .contains("native generated event deliveries are immutable")),
        "the blocked writer should reach the immutable delivery trigger, got: {update_error}"
    );
    writer_transaction.rollback().await.unwrap();
}

#[tokio::test]
async fn postgres_generated_single_child_delivery_to_valkey_wait_lost_ack_replays_once() {
    let (pool, terminal, parent) = super::single_child_fixture().await;
    project_single_child_delivery(&pool, &terminal, &parent).await;
    let generated = generated_event(&terminal);
    let expected_event = ProjectionEventV1::from_json(&generated.delivery_event_json).unwrap();
    let expected_event_value: serde_json::Value =
        serde_json::from_str(&generated.delivery_event_json).unwrap();
    let target = seed_wait_target(&pool, &expected_event.name, expected_event.ts, true, None).await;
    let valkey = ValkeyFixture::new(target, expected_event.ts).await;
    valkey
        .save_wait_pause(&expected_event.name, expected_event.ts)
        .await;
    let side_effects = delivery_side_effect_counts(&pool).await;
    let parent_run_id = terminal.payload().source.run_id;
    let generated_index = u16::from(generated.generated_index);

    let wrong_account_id = Uuid::new_v4().to_string();
    assert!(matches!(
        single_child_delivery::claim_single_child_delivery(
            &pool,
            &wrong_account_id,
            &parent.identity().env_id,
            parent_run_id,
            generated_index,
            || 1_000,
            LEASE_DURATION_MS,
        )
        .await,
        Err(PostgresTerminalError::Conflict)
    ));
    assert!(matches!(
        multiple_children_delivery::claim_multiple_children_delivery(
            &pool,
            &parent.identity().account_id,
            &parent.identity().env_id,
            parent_run_id,
            generated_index,
            || 1_000,
            LEASE_DURATION_MS,
        )
        .await,
        Err(PostgresTerminalError::Conflict)
    ));
    let lease_rows: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM native_generated_event_delivery_leases
         WHERE parent_run_id=$1 AND generated_index=$2",
    )
    .bind(parent_run_id.as_slice())
    .bind(i32::from(generated_index))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        lease_rows, 0,
        "wrong tenant and family must not create a lease"
    );

    let mut observer = pool.acquire().await.unwrap();
    let first = claim_single_child_authenticated_delivery(&pool, &terminal, &generated, 1_000)
        .await
        .unwrap();
    let visible_generation: i64 = sqlx::query_scalar(
        "SELECT generation FROM native_generated_event_delivery_leases
         WHERE account_id=$1 AND workspace_id=$2 AND parent_run_id=$3 AND generated_index=$4",
    )
    .bind(first.account_id())
    .bind(first.workspace_id())
    .bind(first.parent_run_id().as_slice())
    .bind(i32::from(first.generated_index()))
    .fetch_one(&mut *observer)
    .await
    .unwrap();
    assert_eq!(visible_generation, first.lease_generation());
    assert_eq!(delivery_side_effect_counts(&pool).await, side_effects);
    assert_no_effects(&valkey).await;

    let prepared = prepare_single_child_delivery(&pool, first.clone(), 1_000)
        .await
        .unwrap();
    assert!(
        prepared
            .direct_targets()
            .iter()
            .any(|target| target.run_id() == valkey.target.run_id)
    );
    assert_target_locks_are_released(&mut observer, &prepared).await;
    assert_no_effects(&valkey).await;
    assert_eq!(delivery_side_effect_counts(&pool).await, side_effects);

    assert_eq!(
        apply_prepared_delivery(&valkey.executor, &prepared)
            .await
            .unwrap()
            .len(),
        1
    );
    let saved_steps = valkey
        .run_state
        .load_steps(&valkey.target.function_id, &valkey.target.run_id)
        .await
        .unwrap();
    assert_eq!(saved_steps.len(), 1);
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

    let replay_now_ms = first.lease_until_ms();
    let replay =
        claim_single_child_authenticated_delivery(&pool, &terminal, &generated, replay_now_ms)
            .await
            .unwrap();
    assert_eq!(replay.lease_generation(), first.lease_generation() + 1);
    assert_eq!(
        replay.event_json().as_bytes(),
        first.event_json().as_bytes()
    );
    assert_eq!(replay.event_json(), generated.delivery_event_json);
    assert_eq!(replay.delivery_sha256(), first.delivery_sha256());
    assert_eq!(replay.event_internal_id(), first.event_internal_id());
    assert_eq!(replay.event_external_id(), first.event_external_id());
    assert_eq!(replay.account_id(), first.account_id());
    assert_eq!(replay.workspace_id(), first.workspace_id());
    assert!(matches!(
        ack_single_child_delivery(&pool, &first, replay_now_ms).await,
        Err(PostgresTerminalError::Conflict)
    ));

    let replay_prepared = prepare_single_child_delivery(&pool, replay.clone(), replay_now_ms)
        .await
        .unwrap();
    assert_eq!(
        apply_prepared_delivery(&valkey.executor, &replay_prepared)
            .await
            .unwrap()
            .len(),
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
        ack_single_child_delivery(&pool, &replay, replay_now_ms)
            .await
            .unwrap(),
        super::super::lease::AckOutcome::Acknowledged
    );
    assert_eq!(
        ack_single_child_delivery(&pool, &replay, replay_now_ms + 1)
            .await
            .unwrap(),
        super::super::lease::AckOutcome::AlreadyAcknowledged
    );
    assert_eq!(delivery_side_effect_counts(&pool).await, side_effects);
    mark_target_wait_complete(&pool, &valkey.target).await;
}

#[tokio::test]
async fn postgres_generated_multiple_children_delivery_to_valkey_wait_lost_ack_replays_once() {
    let (pool, terminal, parent) = super::fixture().await;
    project_multiple_children_delivery(&pool, &terminal, &parent).await;
    let generated = generated_event(&terminal);
    let expected_event = ProjectionEventV1::from_json(&generated.delivery_event_json).unwrap();
    let expected_event_value: serde_json::Value =
        serde_json::from_str(&generated.delivery_event_json).unwrap();
    let target = seed_wait_target(&pool, &expected_event.name, expected_event.ts, true, None).await;
    let valkey = ValkeyFixture::new(target, expected_event.ts).await;
    valkey
        .save_wait_pause(&expected_event.name, expected_event.ts)
        .await;
    let side_effects = delivery_side_effect_counts(&pool).await;
    let parent_run_id = terminal.payload().source.run_id;
    let generated_index = u16::from(generated.generated_index);

    let wrong_account_id = Uuid::new_v4().to_string();
    assert!(matches!(
        multiple_children_delivery::claim_multiple_children_delivery(
            &pool,
            &wrong_account_id,
            &parent.identity().env_id,
            parent_run_id,
            generated_index,
            || 1_000,
            LEASE_DURATION_MS,
        )
        .await,
        Err(PostgresTerminalError::Conflict)
    ));
    assert!(matches!(
        single_child_delivery::claim_single_child_delivery(
            &pool,
            &parent.identity().account_id,
            &parent.identity().env_id,
            parent_run_id,
            generated_index,
            || 1_000,
            LEASE_DURATION_MS,
        )
        .await,
        Err(PostgresTerminalError::Conflict)
    ));
    let lease_rows: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM native_generated_event_delivery_leases
         WHERE parent_run_id=$1 AND generated_index=$2",
    )
    .bind(parent_run_id.as_slice())
    .bind(i32::from(generated_index))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        lease_rows, 0,
        "wrong tenant and family must not create a lease"
    );

    let mut observer = pool.acquire().await.unwrap();
    let first = claim_multiple_children_authenticated_delivery(&pool, &terminal, &generated, 1_000)
        .await
        .unwrap();
    let visible_generation: i64 = sqlx::query_scalar(
        "SELECT generation FROM native_generated_event_delivery_leases
         WHERE account_id=$1 AND workspace_id=$2 AND parent_run_id=$3 AND generated_index=$4",
    )
    .bind(first.account_id())
    .bind(first.workspace_id())
    .bind(first.parent_run_id().as_slice())
    .bind(i32::from(first.generated_index()))
    .fetch_one(&mut *observer)
    .await
    .unwrap();
    assert_eq!(visible_generation, first.lease_generation());
    assert_eq!(delivery_side_effect_counts(&pool).await, side_effects);
    assert_no_effects(&valkey).await;

    let prepared = prepare_multiple_children_delivery(&pool, first.clone(), 1_000)
        .await
        .unwrap();
    assert!(
        prepared
            .direct_targets()
            .iter()
            .any(|target| target.run_id() == valkey.target.run_id)
    );
    assert_target_locks_are_released(&mut observer, &prepared).await;
    assert_no_effects(&valkey).await;
    assert_eq!(delivery_side_effect_counts(&pool).await, side_effects);

    assert_eq!(
        apply_prepared_delivery(&valkey.executor, &prepared)
            .await
            .unwrap()
            .len(),
        1
    );
    let saved_steps = valkey
        .run_state
        .load_steps(&valkey.target.function_id, &valkey.target.run_id)
        .await
        .unwrap();
    assert_eq!(saved_steps.len(), 1);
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

    let replay_now_ms = first.lease_until_ms();
    let replay =
        claim_multiple_children_authenticated_delivery(&pool, &terminal, &generated, replay_now_ms)
            .await
            .unwrap();
    assert_eq!(replay.lease_generation(), first.lease_generation() + 1);
    assert_eq!(
        replay.event_json().as_bytes(),
        first.event_json().as_bytes()
    );
    assert_eq!(replay.event_json(), generated.delivery_event_json);
    assert_eq!(replay.delivery_sha256(), first.delivery_sha256());
    assert_eq!(replay.event_internal_id(), first.event_internal_id());
    assert_eq!(replay.event_external_id(), first.event_external_id());
    assert_eq!(replay.account_id(), first.account_id());
    assert_eq!(replay.workspace_id(), first.workspace_id());
    assert!(matches!(
        ack_multiple_children_delivery(&pool, &first, replay_now_ms).await,
        Err(PostgresTerminalError::Conflict)
    ));

    let replay_prepared = prepare_multiple_children_delivery(&pool, replay.clone(), replay_now_ms)
        .await
        .unwrap();
    assert_eq!(
        apply_prepared_delivery(&valkey.executor, &replay_prepared)
            .await
            .unwrap()
            .len(),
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
        ack_multiple_children_delivery(&pool, &replay, replay_now_ms)
            .await
            .unwrap(),
        super::super::lease::AckOutcome::Acknowledged
    );
    assert_eq!(
        ack_multiple_children_delivery(&pool, &replay, replay_now_ms + 1)
            .await
            .unwrap(),
        super::super::lease::AckOutcome::AlreadyAcknowledged
    );
    assert_eq!(delivery_side_effect_counts(&pool).await, side_effects);
    mark_target_wait_complete(&pool, &valkey.target).await;
}

#[tokio::test]
async fn postgres_generated_multiple_children_delivery_claims_every_all_deduplicated_index() {
    let (pool, terminal, parent) = super::fixture().await;
    add_valid_unrelated_registrations(&pool, &parent).await;
    let generated = terminal
        .payload()
        .all_generated_events()
        .collect::<Vec<_>>();
    let event_names = generated
        .iter()
        .map(|event| {
            ProjectionEventV1::from_json(&event.delivery_event_json)
                .unwrap()
                .name
        })
        .collect::<Vec<_>>();
    let function_id = super::add_matching_registration_for_events(
        &pool,
        &parent,
        &event_names,
        "delivery-all-deduplicated",
    )
    .await;
    for event in &generated {
        super::insert_live_reservation(
            &pool,
            &parent,
            &function_id,
            &event.external_id,
            terminal.payload().finished_at_ms,
        )
        .await;
    }
    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    super::super::project_multiple_generated_children_for_test_in(&mut transaction, &terminal)
        .await
        .unwrap();
    transaction.commit().await.unwrap();
    super::super::lease::migrate(&pool).await.unwrap();
    let side_effects = delivery_side_effect_counts(&pool).await;

    for event in &generated {
        let delivery =
            claim_multiple_children_authenticated_delivery(&pool, &terminal, event, 1_000)
                .await
                .unwrap();
        assert_eq!(delivery.event_json(), event.delivery_event_json);
        assert_eq!(delivery.event_external_id(), event.external_id);
        assert_eq!(
            ack_multiple_children_delivery(&pool, &delivery, 1_001)
                .await
                .unwrap(),
            super::super::lease::AckOutcome::Acknowledged
        );
    }
    let lease_rows: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM native_generated_event_delivery_leases
         WHERE parent_run_id=$1",
    )
    .bind(terminal.payload().source.run_id.as_slice())
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(lease_rows, i64::try_from(generated.len()).unwrap());
    assert_eq!(delivery_side_effect_counts(&pool).await, side_effects);
}

#[tokio::test]
async fn postgres_generated_single_child_delivery_rejects_bad_payload_and_rolls_back() {
    let (pool, terminal, parent) = super::single_child_fixture().await;
    project_single_child_delivery(&pool, &terminal, &parent).await;
    let generated = generated_event(&terminal);
    let parent_run_id = terminal.payload().source.run_id;
    let generated_index = u16::from(generated.generated_index);
    let mut tampered: serde_json::Value =
        serde_json::from_str(&generated.delivery_event_json).unwrap();
    tampered["name"] = serde_json::json!("tampered/single-child");
    let tampered = tampered.to_string();

    replace_delivery_payload(&pool, parent_run_id, generated_index, &tampered).await;
    assert!(
        claim_single_child_authenticated_delivery(&pool, &terminal, &generated, 1_000)
            .await
            .is_err()
    );
    let lease_rows: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM native_generated_event_delivery_leases
         WHERE parent_run_id=$1 AND generated_index=$2",
    )
    .bind(parent_run_id.as_slice())
    .bind(i32::from(generated_index))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        lease_rows, 0,
        "invalid claim must roll its lease insert back"
    );

    replace_delivery_payload(
        &pool,
        parent_run_id,
        generated_index,
        &generated.delivery_event_json,
    )
    .await;
    let delivery = claim_single_child_authenticated_delivery(&pool, &terminal, &generated, 1_000)
        .await
        .unwrap();
    let before = read_delivery_lease_state(&pool, parent_run_id, generated_index).await;
    replace_delivery_payload(&pool, parent_run_id, generated_index, &tampered).await;
    assert!(matches!(
        single_child_delivery::retry_and_prepare_single_child_delivery(
            &pool,
            delivery.clone(),
            || 1_001,
        )
        .await,
        Err(PostgresTerminalError::Conflict)
    ));
    let after = read_delivery_lease_state(&pool, parent_run_id, generated_index).await;
    assert_eq!(after, before, "invalid retry must preserve the live claim");
    replace_delivery_payload(
        &pool,
        parent_run_id,
        generated_index,
        &generated.delivery_event_json,
    )
    .await;
}

#[tokio::test]
async fn postgres_generated_multiple_children_delivery_rejects_bad_payload_and_rolls_back() {
    let (pool, terminal, parent) = super::fixture().await;
    project_multiple_children_delivery(&pool, &terminal, &parent).await;
    let generated = generated_event(&terminal);
    let parent_run_id = terminal.payload().source.run_id;
    let generated_index = u16::from(generated.generated_index);
    let mut tampered: serde_json::Value =
        serde_json::from_str(&generated.delivery_event_json).unwrap();
    tampered["name"] = serde_json::json!("tampered/multiple-children");
    let tampered = tampered.to_string();

    replace_delivery_payload(&pool, parent_run_id, generated_index, &tampered).await;
    assert!(
        claim_multiple_children_authenticated_delivery(&pool, &terminal, &generated, 1_000)
            .await
            .is_err()
    );
    let lease_rows: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM native_generated_event_delivery_leases
         WHERE parent_run_id=$1 AND generated_index=$2",
    )
    .bind(parent_run_id.as_slice())
    .bind(i32::from(generated_index))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        lease_rows, 0,
        "invalid claim must roll its lease insert back"
    );

    replace_delivery_payload(
        &pool,
        parent_run_id,
        generated_index,
        &generated.delivery_event_json,
    )
    .await;
    let delivery =
        claim_multiple_children_authenticated_delivery(&pool, &terminal, &generated, 1_000)
            .await
            .unwrap();
    let before = read_delivery_lease_state(&pool, parent_run_id, generated_index).await;
    replace_delivery_payload(&pool, parent_run_id, generated_index, &tampered).await;
    assert!(matches!(
        multiple_children_delivery::retry_and_prepare_multiple_children_delivery(
            &pool,
            delivery.clone(),
            || 1_001,
        )
        .await,
        Err(PostgresTerminalError::Conflict)
    ));
    let after = read_delivery_lease_state(&pool, parent_run_id, generated_index).await;
    assert_eq!(after, before, "invalid retry must preserve the live claim");
    replace_delivery_payload(
        &pool,
        parent_run_id,
        generated_index,
        &generated.delivery_event_json,
    )
    .await;
}
