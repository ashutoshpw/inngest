//! PostgreSQL-only proof for routing a sealed `function.finished` receipt to
//! its separately retained direct invoke caller. Waiter evidence here is a
//! typed test input; Valkey remains the live pause authority.

use super::lease::ClaimOutcome;
use crate::{
    postgres_event_delivery::{
        GeneratedEventDeliveryReceipt, PostgresGeneratedEventDeliveryRepository,
    },
    postgres_terminal_store::{
        PostgresTerminalStore, generated_no_match::project_no_matching_generated_for_test_in,
    },
    run_trace::{RUN_RUNNING, RunIdentity, root_span_id, span_output_id, trace_id},
};
use native_step_state::schedule::ScheduleSource;
use serde_json::{Value, json};
use sqlx::{
    Acquire, Row,
    postgres::{PgConnection, PgPool},
};
use std::{
    env,
    time::{SystemTime, UNIX_EPOCH},
};
use ulid::Ulid;
use uuid::Uuid;

const FUNCTION_FINISHED: &str = "inngest/function.finished";
const MAX_EXACT_MS: i64 = (1_i64 << 53) - 1;
const STEP_ID: &str = "invoke-child";

#[derive(Clone, Debug, Eq, PartialEq)]
struct TenantBinding {
    account_id: String,
    workspace_id: String,
}

/// Test evidence mirrors one InvokeFunction pause and the waiting span written
/// by run_trace.rs. It is not persisted as a PostgreSQL pause or used as live
/// pause authority.
#[derive(Clone, Debug, Eq, PartialEq)]
struct InvokeWaiterEvidence {
    caller: RunIdentity,
    step_id: String,
    step_name: String,
    correlation_id: String,
    target_function_id: String,
    invoked_run_id: String,
    function_attempt: u32,
    expires_at_ms: i64,
    triggering_event_id: String,
    started_at_ms: i64,
}

#[derive(Clone)]
struct ReceiptLease {
    producer_run_id: [u8; 16],
    token: Uuid,
    generation: i64,
}

struct Fixture {
    pool: PgPool,
    tenant: TenantBinding,
    receipt_lease: ReceiptLease,
    waiter: InvokeWaiterEvidence,
}

struct VerifiedSchedule {
    identity: RunIdentity,
    function_slug: String,
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system time is after the Unix epoch")
        .as_millis() as i64
}

fn span_id(step_id: &str) -> String {
    native_step_state::trace::deterministic_span_config(step_id.as_bytes()).1
}

fn waiting_attributes(waiter: &InvokeWaiterEvidence) -> Value {
    json!({
        "dynamic.status": "Invoking",
        "run.id": waiter.caller.run_id,
        "function.id": waiter.caller.function_id,
        "app.id": waiter.caller.app_id,
        "account.id": waiter.caller.account_id,
        "env.id": waiter.caller.workspace_id,
        "step.id": waiter.step_id,
        "step.name": waiter.step_name,
        "step.op": "InvokeFunction",
        "step.attempt": waiter.function_attempt,
        "started_at": waiter.started_at_ms,
        "queued_at": waiter.started_at_ms,
        "step.invoke.correlation_id": waiter.correlation_id,
        "step.invoke.function.id": waiter.target_function_id,
        "step.wait.expiry": waiter.expires_at_ms,
        "step.invoke.trigger.event.id": waiter.triggering_event_id,
        "step.invoke.run.id": waiter.invoked_run_id,
        "step.wait.expired": false
    })
}

async fn insert_waiting_invoke_span(pool: &PgPool, waiter: &InvokeWaiterEvidence) {
    let trace_id = trace_id(&waiter.caller.run_id);
    let root_span_id = root_span_id(&waiter.caller.run_id);
    let span_id = span_id(&waiter.step_id);
    sqlx::query(
        "INSERT INTO spans
         (span_id,trace_id,parent_span_id,name,start_time,end_time,attributes,links,
          dynamic_span_id,account_id,app_id,function_id,run_id,env_id,output,status,input,event_ids,is_deferred)
         VALUES ($1,$2,$3,'executor.step',
           TIMESTAMP WITH TIME ZONE 'epoch' + ($4::double precision * INTERVAL '1 millisecond'),
           TIMESTAMP WITH TIME ZONE 'epoch' + ($4::double precision * INTERVAL '1 millisecond'),
           $5::jsonb,NULL,$1,$6,$7,$8,$9,$10,NULL,'Invoking',NULL,NULL,FALSE)",
    )
    .bind(&span_id)
    .bind(&trace_id)
    .bind(&root_span_id)
    .bind(waiter.started_at_ms)
    .bind(waiting_attributes(waiter).to_string())
    .bind(&waiter.caller.account_id)
    .bind(&waiter.caller.app_id)
    .bind(&waiter.caller.function_id)
    .bind(&waiter.caller.run_id)
    .bind(&waiter.caller.workspace_id)
    .execute(pool)
    .await
    .unwrap();
}

async fn make_fixture(direct_owner: bool) -> Fixture {
    let Some(uri) = env::var("RUST_TERMINAL_TEST_FRESH_URI").ok() else {
        panic!("run rust/scripts/test-postgres-history.sh for PostgreSQL 17 tests");
    };
    let pool = crate::postgres_terminal_store::tests::database(&uri).await;
    crate::postgres_terminal_store::tests::require_pg17(&pool).await;
    PostgresTerminalStore::new(pool.clone())
        .migrate()
        .await
        .unwrap();
    PostgresGeneratedEventDeliveryRepository::migrate(&pool)
        .await
        .unwrap();

    let caller_draft = crate::postgres_terminal_store::tests::invoke_caller_draft();
    let caller_id = caller_draft.source.identity().run_id.clone();
    let step_id = STEP_ID.to_owned();
    let correlation_id = format!("{caller_id}.{step_id}");
    let (terminal, producer_source) =
        crate::postgres_terminal_store::tests::generated_invoke_terminal_fixture(
            &pool,
            &correlation_id,
        )
        .await;
    let caller_source = crate::postgres_terminal_store::tests::persist_invoke_caller_draft(
        &pool,
        caller_draft,
        direct_owner,
    )
    .await;
    crate::postgres_terminal_store::tests::seed_running_trace(&pool, &producer_source).await;
    sqlx::query("UPDATE functions SET archived_at=CURRENT_TIMESTAMP WHERE id=$1")
        .bind(&caller_source.identity().function_id)
        .execute(&pool)
        .await
        .unwrap();
    super::tests::add_valid_unrelated_registrations(&pool, &producer_source).await;
    super::lease::migrate(&pool).await.unwrap();

    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    let sealed = project_no_matching_generated_for_test_in(&mut transaction, &terminal)
        .await
        .unwrap();
    assert!(
        !sealed.replayed,
        "fixture should create its no-match receipt"
    );
    transaction.commit().await.unwrap();
    drop(connection);

    let tenant = TenantBinding {
        account_id: caller_source.identity().account_id.clone(),
        workspace_id: caller_source.identity().env_id.clone(),
    };
    assert_eq!(tenant.account_id, producer_source.identity().account_id);
    assert_eq!(tenant.workspace_id, producer_source.identity().env_id);

    let claim_at_ms = now_ms();
    let mut connection = pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    let ClaimOutcome::Claimed(lease) = super::lease::claim_in(
        &mut transaction,
        &tenant.account_id,
        &tenant.workspace_id,
        terminal.payload().source.run_id,
        0,
        || claim_at_ms,
        3_600_000,
    )
    .await
    .unwrap() else {
        panic!("the generated function.finished receipt must have a fresh test lease");
    };
    transaction.commit().await.unwrap();
    drop(connection);

    let started_at_ms = caller_source.scheduled_at_ms() + 1_500;
    let waiter = InvokeWaiterEvidence {
        caller: RunIdentity {
            run_id: caller_source.identity().run_id.clone(),
            account_id: caller_source.identity().account_id.clone(),
            workspace_id: caller_source.identity().env_id.clone(),
            app_id: caller_source.identity().app_id.clone(),
            function_id: caller_source.identity().function_id.clone(),
        },
        step_id,
        step_name: "invoke child".to_owned(),
        correlation_id,
        target_function_id: producer_source.identity().function_id.clone(),
        invoked_run_id: producer_source.identity().run_id.clone(),
        function_attempt: 0,
        expires_at_ms: claim_at_ms + 120_000,
        triggering_event_id: caller_source.internal_event_id().to_owned(),
        started_at_ms,
    };
    insert_waiting_invoke_span(&pool, &waiter).await;

    Fixture {
        pool,
        tenant,
        receipt_lease: ReceiptLease {
            producer_run_id: terminal.payload().source.run_id,
            token: lease.token,
            generation: lease.generation,
        },
        waiter,
    }
}

async fn load_canonical_schedule_in(
    connection: &mut PgConnection,
    run_id: &str,
    tenant: &TenantBinding,
    expected_status: &str,
) -> Result<VerifiedSchedule, String> {
    let run_bytes = Ulid::from_string(run_id)
        .map_err(|_| "schedule run ID is not a canonical ULID".to_owned())?
        .to_bytes();
    let row = sqlx::query(
        "SELECT owner.owner, outbox.account_id, outbox.workspace_id, outbox.kind,
                outbox.dedupe_key, outbox.payload, outbox.prepared_payload,
                outbox.prepared_sha256, outbox.completed_at IS NOT NULL AS completed,
                outbox.outcome, status.status, status.function_id, status.event_internal_id
         FROM native_run_owners owner
         JOIN native_outbox outbox ON outbox.id=owner.outbox_id
         JOIN native_run_status status ON status.run_id=$2
         WHERE owner.run_id=$1
         FOR UPDATE OF owner,outbox,status",
    )
    .bind(run_id)
    .bind(run_bytes.as_slice())
    .fetch_optional(&mut *connection)
    .await
    .map_err(|error| format!("could not lock retained schedule: {error}"))?
    .ok_or_else(|| "retained schedule is missing".to_owned())?;

    let owner: String = row.try_get("owner").map_err(sql_error)?;
    let account_id: String = row.try_get("account_id").map_err(sql_error)?;
    let workspace_id: String = row.try_get("workspace_id").map_err(sql_error)?;
    let kind: String = row.try_get("kind").map_err(sql_error)?;
    let dedupe_key: String = row.try_get("dedupe_key").map_err(sql_error)?;
    let payload: String = row.try_get("payload").map_err(sql_error)?;
    let prepared_payload: Option<String> = row.try_get("prepared_payload").map_err(sql_error)?;
    let prepared_sha256: Option<String> = row.try_get("prepared_sha256").map_err(sql_error)?;
    let completed: bool = row.try_get("completed").map_err(sql_error)?;
    let outcome: Option<String> = row.try_get("outcome").map_err(sql_error)?;
    let status: String = row.try_get("status").map_err(sql_error)?;
    let status_function_id: String = row.try_get("function_id").map_err(sql_error)?;
    let status_event_internal_id: Vec<u8> = row.try_get("event_internal_id").map_err(sql_error)?;
    if owner != "direct"
        || account_id != tenant.account_id
        || workspace_id != tenant.workspace_id
        || kind != "schedule_run"
        || dedupe_key != format!("schedule:{run_id}")
        || !completed
        || outcome.as_deref() != Some("applied")
        || status != expected_status
    {
        return Err("retained schedule is not the expected direct-owned run".to_owned());
    }

    let prepared_payload = prepared_payload
        .ok_or_else(|| "direct schedule has no prepared source witness".to_owned())?;
    let prepared_sha256 = prepared_sha256
        .ok_or_else(|| "direct schedule has no prepared source digest".to_owned())?;
    let actual_digest = crate::postgres_terminal_store::digest(prepared_payload.as_bytes());
    if actual_digest != prepared_sha256 {
        return Err("direct schedule prepared source digest does not match".to_owned());
    }

    let source = ScheduleSource::from_bytes(payload.as_bytes())
        .map_err(|_| "retained schedule source is invalid".to_owned())?;
    if source
        .to_bytes()
        .map_err(|_| "retained schedule is not canonical".to_owned())?
        != payload.as_bytes()
    {
        return Err("retained schedule source is not canonical".to_owned());
    }
    let source_identity = source.identity();
    if source_identity.run_id != run_id
        || source_identity.account_id != tenant.account_id
        || source_identity.env_id != tenant.workspace_id
        || source_identity.function_id != status_function_id
        || Ulid::from_string(source.internal_event_id())
            .map_err(|_| "schedule event ID is not a canonical ULID".to_owned())?
            .to_bytes()
            .as_slice()
            != status_event_internal_id.as_slice()
    {
        return Err("retained schedule identity does not match its SQL owner".to_owned());
    }

    let function_run = sqlx::query(
        "SELECT function_id, workspace_id::text AS workspace_id, function_version::bigint AS function_version
         FROM function_runs WHERE run_id=$1 FOR UPDATE",
    )
    .bind(run_bytes.as_slice())
    .fetch_optional(&mut *connection)
    .await
    .map_err(|error| format!("could not lock function run: {error}"))?
    .ok_or_else(|| "retained function run is missing".to_owned())?;
    let run_function_id: String = function_run.try_get("function_id").map_err(sql_error)?;
    let run_workspace_id: Option<String> =
        function_run.try_get("workspace_id").map_err(sql_error)?;
    let run_function_version: i64 = function_run
        .try_get("function_version")
        .map_err(sql_error)?;
    if run_function_id != source_identity.function_id
        || run_workspace_id.as_deref() != Some(source_identity.env_id.as_str())
        || run_function_version != i64::from(source.function().version)
    {
        return Err("function run does not match its canonical schedule".to_owned());
    }

    let function = sqlx::query("SELECT app_id,slug FROM functions WHERE id=$1 FOR KEY SHARE")
        .bind(&source_identity.function_id)
        .fetch_optional(&mut *connection)
        .await
        .map_err(|error| format!("could not lock canonical function: {error}"))?
        .ok_or_else(|| "canonical function is missing".to_owned())?;
    let app_id: Option<String> = function.try_get("app_id").map_err(sql_error)?;
    let function_slug: String = function.try_get("slug").map_err(sql_error)?;
    if app_id.as_deref() != Some(source_identity.app_id.as_str()) {
        return Err("canonical function app does not match its schedule".to_owned());
    }
    let app = sqlx::query("SELECT id FROM apps WHERE id=$1 FOR KEY SHARE")
        .bind(&source_identity.app_id)
        .fetch_optional(&mut *connection)
        .await
        .map_err(|error| format!("could not lock canonical app: {error}"))?;
    if app.is_none() {
        return Err("canonical app is missing".to_owned());
    }

    Ok(VerifiedSchedule {
        identity: RunIdentity {
            run_id: source_identity.run_id.clone(),
            account_id: source_identity.account_id.clone(),
            workspace_id: source_identity.env_id.clone(),
            app_id: source_identity.app_id.clone(),
            function_id: source_identity.function_id.clone(),
        },
        function_slug,
    })
}

fn sql_error(error: sqlx::Error) -> String {
    format!("PostgreSQL invoke proof query failed: {error}")
}

async fn verify_running_trace_root_in(
    connection: &mut PgConnection,
    caller: &RunIdentity,
) -> Result<(), String> {
    let expected_trace_id = trace_id(&caller.run_id);
    let expected_root_span_id = root_span_id(&caller.run_id);
    let trace_run = sqlx::query(
        "SELECT account_id,workspace_id,app_id,function_id,trace_id,status::bigint AS status
         FROM trace_runs WHERE run_id=$1 FOR UPDATE",
    )
    .bind(&caller.run_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(|error| format!("could not lock caller trace run: {error}"))?
    .ok_or_else(|| "caller trace run is missing".to_owned())?;
    let trace_account: String = trace_run.try_get("account_id").map_err(sql_error)?;
    let trace_workspace: String = trace_run.try_get("workspace_id").map_err(sql_error)?;
    let trace_app: String = trace_run.try_get("app_id").map_err(sql_error)?;
    let trace_function: String = trace_run.try_get("function_id").map_err(sql_error)?;
    let trace_bytes: Vec<u8> = trace_run.try_get("trace_id").map_err(sql_error)?;
    let trace_status: i64 = trace_run.try_get("status").map_err(sql_error)?;
    if trace_account != caller.account_id
        || trace_workspace != caller.workspace_id
        || trace_app != caller.app_id
        || trace_function != caller.function_id
        || trace_bytes.as_slice() != expected_trace_id.as_bytes()
        || trace_status != RUN_RUNNING
    {
        return Err("caller trace root does not match its active schedule".to_owned());
    }

    let root = sqlx::query(
        "SELECT name,parent_span_id,account_id,app_id,function_id,run_id,env_id,status,dynamic_span_id
         FROM spans WHERE trace_id=$1 AND span_id=$2 FOR UPDATE",
    )
    .bind(&expected_trace_id)
    .bind(&expected_root_span_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(|error| format!("could not lock caller root span: {error}"))?
    .ok_or_else(|| "caller root span is missing".to_owned())?;
    if root.try_get::<String, _>("name").map_err(sql_error)? != "executor.run"
        || root
            .try_get::<Option<String>, _>("parent_span_id")
            .map_err(sql_error)?
            .is_some()
        || root.try_get::<String, _>("account_id").map_err(sql_error)? != caller.account_id
        || root.try_get::<String, _>("app_id").map_err(sql_error)? != caller.app_id
        || root
            .try_get::<String, _>("function_id")
            .map_err(sql_error)?
            != caller.function_id
        || root.try_get::<String, _>("run_id").map_err(sql_error)? != caller.run_id
        || root.try_get::<String, _>("env_id").map_err(sql_error)? != caller.workspace_id
        || root
            .try_get::<Option<String>, _>("status")
            .map_err(sql_error)?
            .as_deref()
            != Some("Running")
        || root
            .try_get::<Option<String>, _>("dynamic_span_id")
            .map_err(sql_error)?
            .as_deref()
            != Some(expected_root_span_id.as_str())
    {
        return Err("caller root span does not match its canonical identity".to_owned());
    }
    Ok(())
}

async fn project_finished_invoke_for_test_in(
    connection: &mut PgConnection,
    tenant: &TenantBinding,
    receipt_lease: &ReceiptLease,
    generated_index: u16,
    now_ms: i64,
    waiter: Option<&InvokeWaiterEvidence>,
) -> Result<bool, String> {
    let producer_run_id = Ulid::from_bytes(receipt_lease.producer_run_id).to_string();
    let receipt: GeneratedEventDeliveryReceipt = super::lease::retry_in(
        connection,
        &tenant.account_id,
        &tenant.workspace_id,
        receipt_lease.producer_run_id,
        generated_index,
        receipt_lease.token,
        receipt_lease.generation,
        || now_ms,
    )
    .await
    .map_err(|_| "generated function.finished receipt lease did not authenticate".to_owned())?;

    let producer =
        load_canonical_schedule_in(connection, &producer_run_id, tenant, "completed").await?;
    let event_row = sqlx::query(
        "SELECT internal_id,account_id,workspace_id,event_id,event_name,event_data
         FROM events WHERE rust_row_id=$1 FOR UPDATE",
    )
    .bind(receipt.event_row_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(|error| format!("could not lock generated function.finished event: {error}"))?
    .ok_or_else(|| "generated function.finished event is missing".to_owned())?;
    let internal_id: Vec<u8> = event_row.try_get("internal_id").map_err(sql_error)?;
    let event_account: Option<String> = event_row.try_get("account_id").map_err(sql_error)?;
    let event_workspace: Option<String> = event_row.try_get("workspace_id").map_err(sql_error)?;
    let event_id: String = event_row.try_get("event_id").map_err(sql_error)?;
    let event_name: String = event_row.try_get("event_name").map_err(sql_error)?;
    let event_data: String = event_row.try_get("event_data").map_err(sql_error)?;
    if internal_id.as_slice() != receipt.event_internal_id.as_slice()
        || event_account.as_deref() != Some(tenant.account_id.as_str())
        || event_workspace.as_deref() != Some(tenant.workspace_id.as_str())
        || event_id != receipt.event_external_id
        || event_name != FUNCTION_FINISHED
    {
        return Err("generated receipt event does not match its tenant or identity".to_owned());
    }
    let event_data: Value = serde_json::from_str(&event_data)
        .map_err(|_| "generated function.finished data is invalid JSON".to_owned())?;
    let data = event_data
        .as_object()
        .ok_or_else(|| "generated function.finished data is missing".to_owned())?;
    if data.get("run_id").and_then(Value::as_str) != Some(producer.identity.run_id.as_str())
        || data.get("function_id").and_then(Value::as_str) != Some(producer.function_slug.as_str())
        || data
            .get("_inngest")
            .and_then(Value::as_object)
            .and_then(|status| status.get("status"))
            .and_then(Value::as_str)
            != Some("Completed")
    {
        return Err("generated function.finished payload does not match its producer".to_owned());
    }

    let waiter = waiter.ok_or_else(|| "matching invoke waiter is missing".to_owned())?;
    let caller =
        load_canonical_schedule_in(connection, &waiter.caller.run_id, tenant, "running").await?;
    if caller.identity != waiter.caller {
        return Err("invoke waiter does not match the canonical caller source".to_owned());
    }
    if waiter.step_id.is_empty()
        || waiter.step_id.len() > 1024
        || waiter.expires_at_ms < 0
        || waiter.expires_at_ms > MAX_EXACT_MS
        || now_ms > waiter.expires_at_ms
        || waiter.correlation_id != format!("{}.{}", caller.identity.run_id, waiter.step_id)
        || waiter.correlation_id
            != data
                .get("correlation_id")
                .and_then(Value::as_str)
                .unwrap_or_default()
        || waiter.target_function_id != producer.identity.function_id
        || waiter.invoked_run_id != producer.identity.run_id
    {
        return Err("invoke waiter evidence does not match the live completion".to_owned());
    }
    verify_running_trace_root_in(connection, &caller.identity).await?;

    let expected_trace_id = trace_id(&caller.identity.run_id);
    let expected_span_id = span_id(&waiter.step_id);
    let expected_root_span_id = root_span_id(&caller.identity.run_id);
    let span = sqlx::query(
        "SELECT parent_span_id,name,attributes::text AS attributes_text,status,output::text AS output_text,
                account_id,app_id,function_id,run_id,env_id,dynamic_span_id,
                FLOOR(EXTRACT(EPOCH FROM start_time)*1000)::BIGINT AS start_time_ms,
                FLOOR(EXTRACT(EPOCH FROM end_time)*1000)::BIGINT AS end_time_ms
         FROM spans WHERE trace_id=$1 AND span_id=$2 FOR UPDATE",
    )
    .bind(&expected_trace_id)
    .bind(&expected_span_id)
    .fetch_optional(&mut *connection)
    .await
    .map_err(|error| format!("could not lock waiting invoke span: {error}"))?
    .ok_or_else(|| "waiting invoke span is missing".to_owned())?;
    let attributes_text: String = span.try_get("attributes_text").map_err(sql_error)?;
    let attributes: Value = serde_json::from_str(&attributes_text)
        .map_err(|_| "invoke span attributes are invalid JSON".to_owned())?;
    let span_status: Option<String> = span.try_get("status").map_err(sql_error)?;
    if span
        .try_get::<Option<String>, _>("parent_span_id")
        .map_err(sql_error)?
        .as_deref()
        != Some(expected_root_span_id.as_str())
        || span.try_get::<String, _>("name").map_err(sql_error)? != "executor.step"
        || span.try_get::<String, _>("account_id").map_err(sql_error)? != caller.identity.account_id
        || span.try_get::<String, _>("app_id").map_err(sql_error)? != caller.identity.app_id
        || span
            .try_get::<String, _>("function_id")
            .map_err(sql_error)?
            != caller.identity.function_id
        || span.try_get::<String, _>("run_id").map_err(sql_error)? != caller.identity.run_id
        || span.try_get::<String, _>("env_id").map_err(sql_error)? != caller.identity.workspace_id
        || span
            .try_get::<Option<String>, _>("dynamic_span_id")
            .map_err(sql_error)?
            .as_deref()
            != Some(expected_span_id.as_str())
        || span.try_get::<i64, _>("start_time_ms").map_err(sql_error)? != waiter.started_at_ms
    {
        return Err("waiting invoke span does not match typed waiter evidence".to_owned());
    }

    let failed = data.contains_key("error");
    let output = if failed {
        json!({"error": data.get("error").cloned().unwrap_or(Value::Null)}).to_string()
    } else {
        json!({"data": data.get("result").cloned().unwrap_or(Value::Null)}).to_string()
    };
    let return_event_id = Ulid::from_bytes(receipt.event_internal_id).to_string();
    let dynamic_status = if failed { "Errored" } else { "Completed" };
    let expected_output: Value = serde_json::from_str(&output)
        .map_err(|_| "invoke resume output is invalid JSON".to_owned())?;
    let expected_output_id = span_output_id(
        &caller.identity.run_id,
        &expected_trace_id,
        &expected_span_id,
    );

    if matches!(
        span_status.as_deref(),
        Some("Completed" | "TimedOut" | "Failed" | "Cancelled" | "Skipped")
    ) {
        let mut expected = waiting_attributes(waiter);
        let object = expected
            .as_object_mut()
            .expect("waiting attributes are an object");
        object.insert("dynamic.status".into(), dynamic_status.into());
        object.insert("ended_at".into(), now_ms.into());
        object.insert("step.wait.expired".into(), false.into());
        object.insert("step.invoke.finish.event.id".into(), return_event_id.into());
        object.insert(
            "step.invoke.run.id".into(),
            producer.identity.run_id.clone().into(),
        );
        object.insert("step.output".into(), output.clone().into());
        object.insert("output.id".into(), expected_output_id.into());
        let stored_output: Option<String> = span.try_get("output_text").map_err(sql_error)?;
        let stored_output = stored_output
            .map(|text| serde_json::from_str::<Value>(&text))
            .transpose()
            .map_err(|_| "stored invoke output is invalid JSON".to_owned())?;
        if span_status.as_deref() != Some("Completed")
            || attributes != expected
            || stored_output.as_ref() != Some(&expected_output)
            || span.try_get::<i64, _>("end_time_ms").map_err(sql_error)? != now_ms
        {
            return Err("invoke trace already has a conflicting terminal result".to_owned());
        }
        return Ok(false);
    }
    if span_status.as_deref() != Some("Invoking")
        || attributes != waiting_attributes(waiter)
        || span.try_get::<i64, _>("end_time_ms").map_err(sql_error)? != waiter.started_at_ms
        || span
            .try_get::<Option<String>, _>("output_text")
            .map_err(sql_error)?
            .is_some()
    {
        return Err("waiting invoke span is not in its canonical pending state".to_owned());
    }

    let mut completed_attributes = waiting_attributes(waiter);
    let object = completed_attributes
        .as_object_mut()
        .ok_or_else(|| "invoke span attributes are not an object".to_owned())?;
    object.insert("dynamic.status".into(), dynamic_status.into());
    object.insert("ended_at".into(), now_ms.into());
    object.insert("step.wait.expired".into(), false.into());
    object.insert("step.invoke.finish.event.id".into(), return_event_id.into());
    object.insert("step.invoke.run.id".into(), producer.identity.run_id.into());
    object.insert("step.output".into(), output.clone().into());
    object.insert("output.id".into(), expected_output_id.into());
    let updated = sqlx::query(
        "UPDATE spans SET
           end_time=TIMESTAMP WITH TIME ZONE 'epoch' + ($1::double precision * INTERVAL '1 millisecond'),
           attributes=$2::jsonb, output=$3::jsonb, status='Completed'
         WHERE trace_id=$4 AND span_id=$5 AND run_id=$6 AND status='Invoking'",
    )
    .bind(now_ms)
    .bind(completed_attributes.to_string())
    .bind(&output)
    .bind(&expected_trace_id)
    .bind(&expected_span_id)
    .bind(&caller.identity.run_id)
    .execute(&mut *connection)
    .await
    .map_err(|error| format!("could not project invoke completion span: {error}"))?;
    if updated.rows_affected() != 1 {
        return Err("waiting invoke span changed during completion projection".to_owned());
    }
    Ok(true)
}

async fn assert_waiting_span(pool: &PgPool, waiter: &InvokeWaiterEvidence) {
    let status: Option<String> =
        sqlx::query_scalar("SELECT status FROM spans WHERE run_id=$1 AND span_id=$2")
            .bind(&waiter.caller.run_id)
            .bind(span_id(&waiter.step_id))
            .fetch_optional(pool)
            .await
            .unwrap();
    assert_eq!(status.as_deref(), Some("Invoking"));
}

async fn assert_receipt_not_acknowledged(pool: &PgPool, fixture: &Fixture) {
    let acknowledged: Option<i64> = sqlx::query_scalar(
        "SELECT acknowledged_at_ms FROM native_no_match_delivery_lease_test
         WHERE parent_run_id=$1 AND account_id=$2 AND workspace_id=$3 AND generated_index=0",
    )
    .bind(fixture.receipt_lease.producer_run_id.as_slice())
    .bind(&fixture.tenant.account_id)
    .bind(&fixture.tenant.workspace_id)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(acknowledged, None, "SQL invoke proof does not ack delivery");
}

#[tokio::test]
async fn postgres_invoke_finished_projects_exact_waiting_caller_and_exact_retry() {
    let fixture = make_fixture(true).await;
    let completion_at_ms = now_ms();
    let mut connection = fixture.pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    assert!(
        project_finished_invoke_for_test_in(
            &mut transaction,
            &fixture.tenant,
            &fixture.receipt_lease,
            0,
            completion_at_ms,
            Some(&fixture.waiter),
        )
        .await
        .unwrap()
    );
    transaction.commit().await.unwrap();
    drop(connection);

    let mut connection = fixture.pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    assert!(
        !project_finished_invoke_for_test_in(
            &mut transaction,
            &fixture.tenant,
            &fixture.receipt_lease,
            0,
            completion_at_ms,
            Some(&fixture.waiter),
        )
        .await
        .unwrap(),
        "an exact completion retry is idempotent"
    );
    transaction.commit().await.unwrap();
    drop(connection);

    let conflicting: serde_json::Value = json!({"data": {"conflict": true}});
    sqlx::query(
        "UPDATE spans SET output=$1::jsonb
         WHERE run_id=$2 AND span_id=$3",
    )
    .bind(conflicting.to_string())
    .bind(&fixture.waiter.caller.run_id)
    .bind(span_id(&fixture.waiter.step_id))
    .execute(&fixture.pool)
    .await
    .unwrap();
    let mut connection = fixture.pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    assert!(
        project_finished_invoke_for_test_in(
            &mut transaction,
            &fixture.tenant,
            &fixture.receipt_lease,
            0,
            completion_at_ms,
            Some(&fixture.waiter),
        )
        .await
        .is_err(),
        "a retry whose persisted completion conflicts must fail"
    );
    transaction.rollback().await.unwrap();
    drop(connection);
    assert_receipt_not_acknowledged(&fixture.pool, &fixture).await;
}

#[tokio::test]
async fn postgres_invoke_finished_rejects_tenant_owner_correlation_and_waiter_gaps() {
    let fixture = make_fixture(true).await;
    let mut wrong_tenant = fixture.tenant.clone();
    wrong_tenant.workspace_id = Uuid::new_v4().to_string();
    let mut connection = fixture.pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    assert!(
        project_finished_invoke_for_test_in(
            &mut transaction,
            &wrong_tenant,
            &fixture.receipt_lease,
            0,
            now_ms(),
            Some(&fixture.waiter),
        )
        .await
        .is_err()
    );
    transaction.rollback().await.unwrap();
    drop(connection);

    let mut wrong_correlation = fixture.waiter.clone();
    wrong_correlation.correlation_id = "wrong-run.wrong-step".to_owned();
    let mut connection = fixture.pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    assert!(
        project_finished_invoke_for_test_in(
            &mut transaction,
            &fixture.tenant,
            &fixture.receipt_lease,
            0,
            now_ms(),
            Some(&wrong_correlation),
        )
        .await
        .is_err()
    );
    transaction.rollback().await.unwrap();
    drop(connection);

    let mut connection = fixture.pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    assert!(
        project_finished_invoke_for_test_in(
            &mut transaction,
            &fixture.tenant,
            &fixture.receipt_lease,
            0,
            fixture.waiter.expires_at_ms + 1,
            None,
        )
        .await
        .is_err(),
        "missing waiter evidence must fail closed"
    );
    transaction.rollback().await.unwrap();
    drop(connection);

    let mut connection = fixture.pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    assert!(
        project_finished_invoke_for_test_in(
            &mut transaction,
            &fixture.tenant,
            &fixture.receipt_lease,
            0,
            fixture.waiter.expires_at_ms + 1,
            Some(&fixture.waiter),
        )
        .await
        .is_err(),
        "expired waiter evidence must fail closed"
    );
    transaction.rollback().await.unwrap();
    drop(connection);
    assert_waiting_span(&fixture.pool, &fixture.waiter).await;
    assert_receipt_not_acknowledged(&fixture.pool, &fixture).await;

    let legacy_fixture = make_fixture(false).await;
    let mut connection = legacy_fixture.pool.acquire().await.unwrap();
    let mut transaction = connection.begin().await.unwrap();
    assert!(
        project_finished_invoke_for_test_in(
            &mut transaction,
            &legacy_fixture.tenant,
            &legacy_fixture.receipt_lease,
            0,
            now_ms(),
            Some(&legacy_fixture.waiter),
        )
        .await
        .is_err(),
        "a running caller with legacy ownership is not a direct caller"
    );
    transaction.rollback().await.unwrap();
    drop(connection);
    assert_waiting_span(&legacy_fixture.pool, &legacy_fixture.waiter).await;
    assert_receipt_not_acknowledged(&legacy_fixture.pool, &legacy_fixture).await;
}

#[tokio::test]
async fn postgres_invoke_finished_rolls_back_late_trace_projection_failure() {
    let fixture = make_fixture(true).await;
    let suffix = Uuid::new_v4().simple().to_string();
    let function_name = format!("reject_invoke_projection_{suffix}");
    let trigger_name = format!("reject_invoke_projection_{suffix}");
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "CREATE FUNCTION {function_name}() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             IF NEW.status='Completed' THEN
                 RAISE EXCEPTION 'injected late invoke trace projection failure';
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
    assert!(
        project_finished_invoke_for_test_in(
            &mut transaction,
            &fixture.tenant,
            &fixture.receipt_lease,
            0,
            now_ms(),
            Some(&fixture.waiter),
        )
        .await
        .is_err()
    );
    transaction.rollback().await.unwrap();
    drop(connection);
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
        "DROP TRIGGER {trigger_name} ON spans; DROP FUNCTION {function_name}();"
    )))
    .execute(&fixture.pool)
    .await
    .unwrap();

    assert_waiting_span(&fixture.pool, &fixture.waiter).await;
    assert_receipt_not_acknowledged(&fixture.pool, &fixture).await;
}
