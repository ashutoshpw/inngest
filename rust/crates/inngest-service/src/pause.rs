//! `step.waitForEvent` pauses. Go: handleGeneratorWaitForEvent writes a
//! state.Pause and a KindPause timeout queue item; event intake
//! (executor.HandlePauses) evaluates the pause expression against the incoming
//! event and Resume consumes the pause, saving the event as the step output
//! and enqueueing the next edge; the timeout item resumes with null.
//!
//! Differences: pauses live in SQLite (`native_pauses`) and are matched and
//! consumed in the intake transaction. There is no separate timeout item: the
//! successor edge is enqueued when the opcode is handled with the step saved as
//! `{"data":null}` (the timeout result) and its queue score held at the
//! timeout. A match rewrites the step output and makes that edge due now; the
//! timeout is the edge firing while the pause is still pending. Exactly one
//! queue item exists, and the pause state (pending, consumed, timed_out) is
//! decided by one conditional UPDATE, so an event and the timeout never both
//! resume the run.
//!
//! A wait inside a parallel batch saves no placeholder: its step is in the
//! run's pending set and its parked item is the held edge. A match saves the
//! event, clears the step from pending and, as Go's shouldEnqueueDiscovery,
//! only wakes the item when nothing else is pending. Resumption runs in the
//! worker, between queue operations.
//!
//! As in Go, the trigger event's values are written into a wait or cancel
//! expression when its pause is created (`expression::interpolate`), so
//! matching binds only `async`. The `trigger_event` column is no longer read.
//!
//! `step.invoke` (Go handleGeneratorInvokeFunction) uses the same pauses with
//! opcode `InvokeFunction`: event `inngest/function.finished`, expression
//! `async.data.correlation_id == "<run>.<step>"`. A match resumes with the
//! finished run's `{"data": result}` or `{"error": error}` (Go
//! Pause.GetResumeData) and the timeout placeholder is the
//! InngestInvokeTimeoutError step error (Go handlePauseTimeout).
//!
//! `step.waitForSignal` (Go handleGeneratorWaitForSignal / ResumeSignal) uses
//! pauses with opcode `WaitForSignal`, no event name and the signal ID. The
//! signal API (`resume_signal`) consumes the pending pause of a signal with
//! `{"data":{"signal":<id>,"data":<payload>}}` (Go SignalStepReturn); the
//! signal ID is unique among pending pauses, so a second wait is a conflict
//! (Go ErrSignalConflict) unless it replaces the first.
//!
//! Function `cancelOn` (Go createCancellationPauses / HandlePauses with
//! `pause.Cancel`) writes one cancel pause per `cancel` entry when the run is
//! scheduled, in the scheduling transaction. A matching event marks it
//! consumed; the run is then cancelled by the worker from one of its own
//! queue items (`cancellation_requested`), whose held items the Resumer makes
//! due (`cancel_wake.lua`). Every pause of a run is removed when it ends.
use crate::expression::{Expression, interpolate};
use native_step_state::{
    pause_store::PauseKeys, queue_store::QueueKeys, redis_connection::RedisConnectionTarget,
    run_state::RunStateKeys, schedule::ScheduleStoreConfig,
};
use redis::aio::MultiplexedConnection;
use serde_json::Value;
use sqlx::{Row, SqliteConnection, SqlitePool};
use std::time::Duration;

const RESUME_SCRIPT: &str = include_str!("pause_resume.lua");
const CANCEL_WAKE_SCRIPT: &str = include_str!("cancel_wake.lua");
/// Go consts.CancelTimeout: a cancel pause without `timeout` lasts a year.
const CANCEL_TIMEOUT_MS: i64 = 365 * 24 * 60 * 60 * 1000;
/// Go event.FnFinishedName.
pub(crate) const FUNCTION_FINISHED: &str = "inngest/function.finished";
/// Valkey step values are read back with a 64 KiB bound.
const MAX_RESUME_DATA: usize = 65_000;
/// A matched event whose run state never appears (the run ended first).
const ABANDON_AFTER_MS: i64 = 60_000;
pub(crate) fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// Go state.Pause.Opcode for the pauses this service writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PauseOpcode {
    WaitForEvent,
    InvokeFunction,
    WaitForSignal,
}

impl PauseOpcode {
    fn as_str(self) -> &'static str {
        match self {
            Self::WaitForEvent => "WaitForEvent",
            Self::InvokeFunction => "InvokeFunction",
            Self::WaitForSignal => "WaitForSignal",
        }
    }

    /// The step output saved with the held edge, which a match replaces.
    fn placeholder(opcode: &str) -> &'static str {
        if opcode == Self::InvokeFunction.as_str() {
            native_step_state::continuation::INVOKE_TIMEOUT_OUTPUT
        } else {
            r#"{"data":null}"#
        }
    }
}

pub(crate) struct NewPause<'a> {
    pub run_id: &'a str,
    pub step_id: &'a str,
    pub function_id: &'a str,
    pub account_id: &'a str,
    /// The event a wait or invoke matches; None for a signal.
    pub event_name: Option<&'a str>,
    pub expression: Option<&'a str>,
    /// The run's trigger event JSON, the expression's `event` variable.
    pub trigger_event: &'a str,
    pub expires_at_ms: i64,
    pub opcode: PauseOpcode,
    /// The signal a WaitForSignal pause waits for.
    pub signal_id: Option<&'a str>,
}

/// The stored trigger event (`raw`) as Go's `Event.Map()`, the `event`
/// variable of a waitForEvent expression.
pub(crate) fn trigger_event_map(raw: &[u8]) -> Option<Value> {
    let event: Value = serde_json::from_slice(raw).ok()?;
    let object = |name: &str| {
        event
            .get(name)
            .filter(|value| value.is_object())
            .cloned()
            .unwrap_or_else(|| serde_json::json!({}))
    };
    let text = |name: &str| event.get(name).and_then(Value::as_str).unwrap_or_default();
    let mut map = serde_json::json!({
        "name": text("name"),
        "data": object("data"),
        "user": object("user"),
        "id": text("id"),
        "ts": event.get("ts").and_then(Value::as_i64).unwrap_or(0),
    });
    if !text("v").is_empty() {
        map["v"] = text("v").into();
    }
    if let Some(sessions) = event
        .pointer("/meta/sessions")
        .filter(|sessions| sessions.as_object().is_none_or(|s| !s.is_empty()))
        .filter(|sessions| !sessions.is_null())
    {
        map["meta"] = serde_json::json!({ "sessions": sessions });
    }
    Some(map)
}

/// Writes the pause and returns its expiry. Idempotent per (run, step): when
/// the opcode is delivered again the existing pause, state and expiry win (Go
/// ignores ErrPauseAlreadyExists).
pub(crate) async fn create(pool: &SqlitePool, pause: &NewPause<'_>) -> Result<i64, sqlx::Error> {
    let mut connection = pool.acquire().await?;
    Ok(insert(&mut connection, pause).await?.1)
}

/// Inserts the pause unless (run, step) already has one; returns whether this
/// call wrote it, and the stored expiry.
pub(crate) async fn insert(
    connection: &mut SqliteConnection,
    pause: &NewPause<'_>,
) -> Result<(bool, i64), sqlx::Error> {
    if let Some(expression) = pause.expression.filter(|text| !text.is_empty())
        && let Err(error) = Expression::parse(expression)
    {
        eprintln!(
            "inngest-service: run {} step {}: {error}; this wait can only time out",
            pause.run_id, pause.step_id
        );
    }
    let inserted = sqlx::query(
        "INSERT OR IGNORE INTO native_pauses
         (run_id, step_id, function_id, account_id, event_name, expression, trigger_event,
          created_at_ms, expires_at_ms, state, opcode, signal_id)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?, ?)",
    )
    .bind(pause.run_id)
    .bind(pause.step_id)
    .bind(pause.function_id)
    .bind(pause.account_id)
    .bind(pause.event_name)
    .bind(pause.expression)
    .bind(pause.trigger_event)
    .bind(now_ms())
    .bind(pause.expires_at_ms)
    .bind(pause.opcode.as_str())
    .bind(pause.signal_id)
    .execute(&mut *connection)
    .await?
    .rows_affected()
        == 1;
    let expires_at_ms = sqlx::query_scalar(
        "SELECT expires_at_ms FROM native_pauses WHERE run_id = ? AND step_id = ?",
    )
    .bind(pause.run_id)
    .bind(pause.step_id)
    .fetch_one(&mut *connection)
    .await?;
    Ok((inserted, expires_at_ms))
}

/// The outcome of writing a WaitForSignal pause.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum SignalWrite {
    /// The pause exists (written now or by an earlier delivery of the
    /// opcode); its expiry.
    Written(i64),
    /// Another pause still waits for the signal (Go ErrSignalConflict).
    Conflict,
}

/// Go savePause.lua for a signal: one pending pause per signal ID. A second
/// wait for the same signal is a conflict, except when it is the same
/// run/step (an idempotent retry, as Go compares pause IDs) or `replace` is
/// set, which makes the new wait the signal's pause; the superseded pause
/// keeps waiting until its own timeout but can no longer be signalled.
pub(crate) async fn create_signal(
    pool: &SqlitePool,
    pause: &NewPause<'_>,
    replace: bool,
) -> Result<SignalWrite, sqlx::Error> {
    let signal = pause.signal_id.unwrap_or_default();
    let mut connection = pool.acquire().await?;
    let mut transaction = sqlx::Connection::begin_with(&mut *connection, "BEGIN IMMEDIATE").await?;
    let waiting: Option<(String, String)> = sqlx::query_as(
        "SELECT run_id, step_id FROM native_pauses WHERE signal_id = ? AND state = 'pending'",
    )
    .bind(signal)
    .fetch_optional(&mut *transaction)
    .await?;
    if let Some((run_id, step_id)) = waiting
        && (run_id != pause.run_id || step_id != pause.step_id)
    {
        if !replace {
            return Ok(SignalWrite::Conflict);
        }
        sqlx::query("UPDATE native_pauses SET signal_id = NULL WHERE run_id = ? AND step_id = ?")
            .bind(&run_id)
            .bind(&step_id)
            .execute(&mut *transaction)
            .await?;
    }
    let (_, expires_at_ms) = insert(&mut transaction, pause).await?;
    transaction.commit().await?;
    Ok(SignalWrite::Written(expires_at_ms))
}

/// Whether a pending pause already waits for `signal` for another run/step,
/// and this wait would therefore conflict.
pub(crate) async fn signal_conflicts(
    pool: &SqlitePool,
    run_id: &str,
    step_id: &str,
    signal: &str,
) -> Result<bool, sqlx::Error> {
    let waiting: Option<(String, String)> = sqlx::query_as(
        "SELECT run_id, step_id FROM native_pauses WHERE signal_id = ? AND state = 'pending'",
    )
    .bind(signal)
    .fetch_optional(pool)
    .await?;
    Ok(waiting.is_some_and(|(run, step)| run != run_id || step != step_id))
}

/// Go executor.ResumeSignal: consumes the pending, unexpired pause waiting
/// for `signal` and returns its run, or None when nothing waits (a missing or
/// expired pause). `data` is the request's JSON payload. The matched pause is
/// resumed like an event match: the worker saves
/// `{"data":{"signal":<id>,"data":<payload>}}` (Go SignalStepReturn) as the
/// step output and wakes the run.
pub(crate) async fn resume_signal(
    pool: &SqlitePool,
    signal: &str,
    data: Option<&serde_json::value::RawValue>,
    now_ms: i64,
) -> Result<Option<String>, ResumeSignalError> {
    #[derive(serde::Serialize)]
    struct SignalStepReturn<'a> {
        signal: &'a str,
        data: &'a serde_json::value::RawValue,
    }
    #[derive(serde::Serialize)]
    struct Resumed<'a> {
        data: SignalStepReturn<'a>,
    }
    let null = serde_json::value::RawValue::from_string("null".into()).expect("null is JSON");
    let resume_data = serde_json::to_string(&Resumed {
        data: SignalStepReturn {
            signal,
            data: data.unwrap_or(&null),
        },
    })
    .map_err(|_| ResumeSignalError::TooLarge)?;
    if resume_data.len() > MAX_RESUME_DATA {
        return Err(ResumeSignalError::TooLarge);
    }
    let mut connection = pool.acquire().await?;
    let mut transaction = sqlx::Connection::begin_with(&mut *connection, "BEGIN IMMEDIATE").await?;
    let waiting: Option<(String, String)> = sqlx::query_as(
        "SELECT run_id, step_id FROM native_pauses
         WHERE signal_id = ? AND state = 'pending' AND expires_at_ms >= ?
           AND NOT EXISTS (
               SELECT 1 FROM native_run_owners ro
               WHERE ro.run_id = native_pauses.run_id AND ro.owner = 'direct'
           )",
    )
    .bind(signal)
    .bind(now_ms)
    .fetch_optional(&mut *transaction)
    .await?;
    let Some((run_id, step_id)) = waiting else {
        return Ok(None);
    };
    let consumed = sqlx::query(
        "UPDATE native_pauses SET state = 'consumed', resume_data = ?
         WHERE run_id = ? AND step_id = ? AND state = 'pending'
           AND NOT EXISTS (
               SELECT 1 FROM native_run_owners ro
               WHERE ro.run_id = native_pauses.run_id AND ro.owner = 'direct'
           )",
    )
    .bind(&resume_data)
    .bind(&run_id)
    .bind(&step_id)
    .execute(&mut *transaction)
    .await?
    .rows_affected();
    if consumed > 0 {
        crate::run_trace::finish_wait_for_signal_in(
            &mut transaction,
            &run_id,
            &step_id,
            now_ms,
            &resume_data,
        )
        .await?;
    }
    transaction.commit().await?;
    Ok(Some(run_id))
}

#[derive(Debug)]
pub(crate) enum ResumeSignalError {
    /// The payload does not fit in a step output.
    TooLarge,
    Store(sqlx::Error),
}

impl From<sqlx::Error> for ResumeSignalError {
    fn from(error: sqlx::Error) -> Self {
        Self::Store(error)
    }
}

/// Whether the run's pause for `step_id` is a step.invoke.
pub(crate) async fn is_invoke(
    pool: &SqlitePool,
    run_id: &str,
    step_id: &str,
) -> Result<bool, sqlx::Error> {
    let opcode: Option<String> =
        sqlx::query_scalar("SELECT opcode FROM native_pauses WHERE run_id = ? AND step_id = ?")
            .bind(run_id)
            .bind(step_id)
            .fetch_optional(pool)
            .await?;
    Ok(opcode.as_deref() == Some(PauseOpcode::InvokeFunction.as_str()))
}

/// Go state.Pause.GetResumeData: the step data a matched event resumes with.
/// A waitForEvent resumes with the event; an invoke resumed by
/// function.finished unwraps it to `{"error": error}` when the invoked run
/// failed, else `{"data": result}`. With neither field (the run returned
/// nothing) the event itself is the data, as in Go.
pub(crate) fn resume_data(opcode: &str, incoming: &Value) -> Value {
    if opcode == PauseOpcode::InvokeFunction.as_str()
        && incoming.get("name").and_then(Value::as_str) == Some(FUNCTION_FINISHED)
        && let Some(data) = incoming.get("data").and_then(Value::as_object)
    {
        if let Some(error) = data.get("error") {
            return serde_json::json!({ "error": error });
        }
        if let Some(result) = data.get("result") {
            return serde_json::json!({ "data": result });
        }
    }
    incoming.clone()
}

/// Go: executor.HandlePauses for one accepted event. Consumes every pending,
/// unexpired pause for the event name whose expression is true, in the
/// caller's transaction. An expression that cannot be parsed or evaluated does
/// not match (Go logs and skips it). `incoming` is the event as Go's
/// `Event.Map()`; it is also the step output saved for the SDK.
///
/// A cancel pause (Go `pause.Cancel`) is consumed without resume data; the
/// worker then cancels its run. As in Go handlePause, an event whose internal
/// ULID does not sort after the run ID (received before the run) never
/// cancels it.
pub(crate) async fn match_event(
    connection: &mut SqliteConnection,
    incoming: &Value,
    event_internal_id: &str,
    received_at_ms: i64,
    now_ms: i64,
) -> Result<usize, sqlx::Error> {
    Ok(match_incoming(
        connection,
        incoming,
        event_internal_id,
        received_at_ms,
        now_ms,
    )
    .await?
    .consumed)
}

/// Matches the SQL-owned `cancelOn` rows belonging to direct schedules. Direct
/// event and signal waits live in Valkey and never pass through this function.
/// The event receipt is durable, so retrying after a crash is safe: only still
/// pending, direct-owned cancellation rows can transition to consumed.
pub(crate) async fn match_direct_cancellations(
    pool: &SqlitePool,
    account_id: &str,
    workspace_id: &str,
    incoming: &Value,
    event_internal_id: &str,
    received_at_ms: i64,
    now_ms: i64,
) -> Result<usize, sqlx::Error> {
    let Some(name) = incoming.get("name").and_then(Value::as_str) else {
        return Ok(0);
    };
    let mut connection = pool.acquire().await?;
    let mut transaction = sqlx::Connection::begin_with(&mut *connection, "BEGIN IMMEDIATE").await?;
    let rows = sqlx::query(
        "SELECT p.run_id, p.step_id, p.function_id, p.expression, p.created_at_ms
         FROM native_pauses p
         JOIN native_run_owners ro ON ro.run_id = p.run_id AND ro.owner = 'direct'
         JOIN native_outbox o ON o.id = ro.outbox_id
         WHERE p.cancel = 1 AND p.event_name = ? AND p.state = 'pending'
           AND p.expires_at_ms >= ? AND p.account_id = o.account_id AND o.account_id = ?
           AND o.workspace_id = ? AND o.kind = 'schedule_run'
           AND o.dedupe_key = 'schedule:' || ro.run_id
         ORDER BY p.created_at_ms",
    )
    .bind(name)
    .bind(now_ms)
    .bind(account_id)
    .bind(workspace_id)
    .fetch_all(&mut *transaction)
    .await?;
    let mut consumed = 0;
    for row in rows {
        let run_id: String = row.try_get("run_id")?;
        let step_id: String = row.try_get("step_id")?;
        let function_id: String = row.try_get("function_id")?;
        let expression: Option<String> = row.try_get("expression")?;
        let created_at_ms: i64 = row.try_get("created_at_ms")?;
        let Some(run_bytes) = crate::run_status::ulid_bytes(&run_id) else {
            continue;
        };
        if created_at_ms > received_at_ms.saturating_add(5_000)
            || event_internal_id <= run_id.as_str()
        {
            continue;
        }
        let active: i64 = sqlx::query_scalar(
            "SELECT EXISTS(
                 SELECT 1 FROM native_run_owners ro
                 JOIN native_outbox o ON o.id = ro.outbox_id
                 JOIN native_run_status n ON n.run_id = ?
                 JOIN function_runs fr
                   ON fr.run_id = n.run_id AND fr.function_id = n.function_id
                 JOIN functions f ON f.id = n.function_id
                 WHERE ro.run_id = ? AND ro.owner = 'direct'
                   AND o.kind = 'schedule_run' AND o.account_id = ? AND o.workspace_id = ?
                   AND o.dedupe_key = 'schedule:' || ro.run_id
                   AND n.function_id = ? AND n.status IN ('queued', 'running')
                   AND fr.workspace_id = ?
                   AND json_valid(o.payload)
                   AND CASE WHEN json_valid(o.payload)
                            THEN CASE json_extract(o.payload, '$.v') WHEN 1 THEN json_extract(o.payload, '$.identity.runId') WHEN 2 THEN json_extract(o.payload, '$.identity.runId') WHEN 3 THEN json_extract(o.payload, '$.schedule.identity.runId') WHEN 4 THEN json_extract(o.payload, '$.schedule.identity.runId') END END = ro.run_id
                   AND CASE WHEN json_valid(o.payload)
                            THEN CASE json_extract(o.payload, '$.v') WHEN 1 THEN json_extract(o.payload, '$.identity.functionId') WHEN 2 THEN json_extract(o.payload, '$.identity.functionId') WHEN 3 THEN json_extract(o.payload, '$.schedule.identity.functionId') WHEN 4 THEN json_extract(o.payload, '$.schedule.identity.functionId') END END = n.function_id
                   AND CASE WHEN json_valid(o.payload)
                            THEN CASE json_extract(o.payload, '$.v') WHEN 1 THEN json_extract(o.payload, '$.identity.accountId') WHEN 2 THEN json_extract(o.payload, '$.identity.accountId') WHEN 3 THEN json_extract(o.payload, '$.schedule.identity.accountId') WHEN 4 THEN json_extract(o.payload, '$.schedule.identity.accountId') END END = o.account_id
                   AND CASE WHEN json_valid(o.payload)
                            THEN CASE json_extract(o.payload, '$.v') WHEN 1 THEN json_extract(o.payload, '$.identity.envId') WHEN 2 THEN json_extract(o.payload, '$.identity.envId') WHEN 3 THEN json_extract(o.payload, '$.schedule.identity.envId') WHEN 4 THEN json_extract(o.payload, '$.schedule.identity.envId') END END = o.workspace_id
                   AND CASE WHEN json_valid(o.payload)
                            THEN CASE json_extract(o.payload, '$.v') WHEN 1 THEN json_extract(o.payload, '$.identity.appId') WHEN 2 THEN json_extract(o.payload, '$.identity.appId') WHEN 3 THEN json_extract(o.payload, '$.schedule.identity.appId') WHEN 4 THEN json_extract(o.payload, '$.schedule.identity.appId') END END = f.app_id
                   AND NOT EXISTS (
                       SELECT 1 FROM native_finalizations t WHERE t.run_id = n.run_id
                   )
                   AND NOT EXISTS (
                       SELECT 1 FROM function_finishes f WHERE f.run_id = n.run_id
                   )
             )",
        )
        .bind(run_bytes.as_slice())
        .bind(&run_id)
        .bind(account_id)
        .bind(workspace_id)
        .bind(&function_id)
        .bind(workspace_id)
        .fetch_one(&mut *transaction)
        .await?;
        if active == 0 {
            continue;
        }
        if let Some(expression) = expression.filter(|text| !text.is_empty()) {
            match Expression::parse(&expression)
                .and_then(|parsed| parsed.matches(&Value::Null, incoming))
            {
                Ok(true) => {}
                Ok(false) => continue,
                Err(error) => {
                    eprintln!("inngest-service: run {run_id} step {step_id}: {error}");
                    continue;
                }
            }
        }
        let changed = sqlx::query(
            "UPDATE native_pauses SET state = 'consumed'
             WHERE run_id = ? AND step_id = ? AND cancel = 1 AND state = 'pending'
               AND EXISTS (
                   SELECT 1 FROM native_run_owners ro
                   JOIN native_outbox o ON o.id = ro.outbox_id
                   JOIN native_run_status n ON n.run_id = ?
                   JOIN function_runs fr
                     ON fr.run_id = n.run_id AND fr.function_id = n.function_id
                   JOIN functions f ON f.id = n.function_id
                   WHERE ro.run_id = native_pauses.run_id AND ro.owner = 'direct'
                     AND o.kind = 'schedule_run'
                     AND o.dedupe_key = 'schedule:' || ro.run_id
                     AND o.account_id = native_pauses.account_id AND o.account_id = ?
                     AND o.workspace_id = ? AND n.function_id = native_pauses.function_id
                     AND n.status IN ('queued', 'running')
                     AND fr.workspace_id = ?
                     AND json_valid(o.payload)
                     AND CASE WHEN json_valid(o.payload)
                              THEN CASE json_extract(o.payload, '$.v') WHEN 1 THEN json_extract(o.payload, '$.identity.runId') WHEN 2 THEN json_extract(o.payload, '$.identity.runId') WHEN 3 THEN json_extract(o.payload, '$.schedule.identity.runId') WHEN 4 THEN json_extract(o.payload, '$.schedule.identity.runId') END END = ro.run_id
                     AND CASE WHEN json_valid(o.payload)
                              THEN CASE json_extract(o.payload, '$.v') WHEN 1 THEN json_extract(o.payload, '$.identity.functionId') WHEN 2 THEN json_extract(o.payload, '$.identity.functionId') WHEN 3 THEN json_extract(o.payload, '$.schedule.identity.functionId') WHEN 4 THEN json_extract(o.payload, '$.schedule.identity.functionId') END END = n.function_id
                     AND CASE WHEN json_valid(o.payload)
                              THEN CASE json_extract(o.payload, '$.v') WHEN 1 THEN json_extract(o.payload, '$.identity.accountId') WHEN 2 THEN json_extract(o.payload, '$.identity.accountId') WHEN 3 THEN json_extract(o.payload, '$.schedule.identity.accountId') WHEN 4 THEN json_extract(o.payload, '$.schedule.identity.accountId') END END = o.account_id
                     AND CASE WHEN json_valid(o.payload)
                              THEN CASE json_extract(o.payload, '$.v') WHEN 1 THEN json_extract(o.payload, '$.identity.envId') WHEN 2 THEN json_extract(o.payload, '$.identity.envId') WHEN 3 THEN json_extract(o.payload, '$.schedule.identity.envId') WHEN 4 THEN json_extract(o.payload, '$.schedule.identity.envId') END END = o.workspace_id
                     AND CASE WHEN json_valid(o.payload)
                              THEN CASE json_extract(o.payload, '$.v') WHEN 1 THEN json_extract(o.payload, '$.identity.appId') WHEN 2 THEN json_extract(o.payload, '$.identity.appId') WHEN 3 THEN json_extract(o.payload, '$.schedule.identity.appId') WHEN 4 THEN json_extract(o.payload, '$.schedule.identity.appId') END END = f.app_id
                     AND NOT EXISTS (
                         SELECT 1 FROM native_finalizations t WHERE t.run_id = n.run_id
                     )
                     AND NOT EXISTS (
                         SELECT 1 FROM function_finishes f WHERE f.run_id = n.run_id
                     )
               )",
        )
        .bind(&run_id)
        .bind(&step_id)
        .bind(run_bytes.as_slice())
        .bind(account_id)
        .bind(workspace_id)
        .bind(workspace_id)
        .execute(&mut *transaction)
        .await?
        .rows_affected() as usize;
        if changed != 0 {
            eprintln!("inngest-service: run {run_id} cancellation requested by {name}");
            consumed += changed;
        }
    }
    transaction.commit().await?;
    Ok(consumed)
}

/// What [`match_incoming`] did with an event.
#[derive(Default)]
pub(crate) struct Matches {
    pub consumed: usize,
    /// A wait matched whose step output cannot hold the event.
    pub too_large: bool,
}

/// [`match_event`], also reporting a wait the event is too large to resume so
/// that intake can refuse it.
pub(crate) async fn match_incoming(
    connection: &mut SqliteConnection,
    incoming: &Value,
    event_internal_id: &str,
    received_at_ms: i64,
    now_ms: i64,
) -> Result<Matches, sqlx::Error> {
    let mut matches = Matches::default();
    let Some(name) = incoming.get("name").and_then(Value::as_str) else {
        return Ok(matches);
    };
    let rows = sqlx::query(
        "SELECT run_id, step_id, expression, opcode, cancel, created_at_ms, expires_at_ms FROM native_pauses
         WHERE event_name = ? AND state = 'pending' AND expires_at_ms >= ?
           AND NOT EXISTS (
               SELECT 1 FROM native_run_owners ro
               WHERE ro.run_id = native_pauses.run_id AND ro.owner = 'direct'
           )
         ORDER BY created_at_ms",
    )
    .bind(name)
    .bind(now_ms)
    .fetch_all(&mut *connection)
    .await?;
    if rows.is_empty() {
        return Ok(matches);
    }
    for row in rows {
        let run_id: String = row.try_get("run_id")?;
        let step_id: String = row.try_get("step_id")?;
        let expression: Option<String> = row.try_get("expression")?;
        let opcode: String = row.try_get("opcode")?;
        let cancel: bool = row.try_get("cancel")?;
        let created_at_ms: i64 = row.try_get("created_at_ms")?;
        // Go Pause.CreatedAfter allows a five-second receipt/creation skew.
        // Use the service's receipt clock, not the user event timestamp or
        // the timestamp embedded in a seeded internal ULID.
        if created_at_ms > received_at_ms.saturating_add(5_000) {
            continue;
        }
        // Crockford ULID strings sort like their bytes.
        if cancel && event_internal_id <= run_id.as_str() {
            continue;
        }
        // The trigger event's values were written into the expression when
        // the pause was, so only `async` is bound (Go HandlePauses). An empty
        // expression matches everything (Go's aggregate engine).
        if let Some(expression) = expression.filter(|text| !text.is_empty()) {
            let outcome = Expression::parse(&expression)
                .and_then(|parsed| parsed.matches(&Value::Null, incoming));
            match outcome {
                Ok(true) => {}
                Ok(false) => continue,
                Err(error) => {
                    eprintln!("inngest-service: run {run_id} step {step_id}: {error}");
                    continue;
                }
            }
        }
        if cancel {
            let cancelled = sqlx::query(
                "UPDATE native_pauses SET state = 'consumed'
                 WHERE run_id = ? AND step_id = ? AND state = 'pending'",
            )
            .bind(&run_id)
            .bind(&step_id)
            .execute(&mut *connection)
            .await?
            .rows_affected() as usize;
            if cancelled > 0 {
                eprintln!("inngest-service: run {run_id} cancellation requested by {name}");
            }
            matches.consumed += cancelled;
            continue;
        }
        let resume_data = resume_data(&opcode, incoming).to_string();
        if resume_data.len() > MAX_RESUME_DATA {
            eprintln!(
                "inngest-service: run {run_id} step {step_id}: matched event is {} bytes, over the {MAX_RESUME_DATA} byte step limit; not resuming",
                resume_data.len()
            );
            matches.too_large = true;
            continue;
        }
        let consumed = sqlx::query(
            "UPDATE native_pauses SET state = 'consumed', resume_data = ?
             WHERE run_id = ? AND step_id = ? AND state = 'pending'",
        )
        .bind(&resume_data)
        .bind(&run_id)
        .bind(&step_id)
        .execute(&mut *connection)
        .await?
        .rows_affected() as usize;
        if consumed > 0 && opcode == PauseOpcode::WaitForEvent.as_str() {
            crate::run_trace::finish_wait_for_pause_in(
                connection,
                &run_id,
                &step_id,
                now_ms,
                event_internal_id,
                &resume_data,
            )
            .await?;
        }
        matches.consumed += consumed;
    }
    Ok(matches)
}

/// What a function's `cancel` configuration needs at schedule time.
pub(crate) struct NewCancellations<'a> {
    pub run_id: &'a str,
    pub function_id: &'a str,
    pub account_id: &'a str,
    /// The registered function's `cancel` entries.
    pub cancel: &'a [Value],
    /// The run's trigger event as Go's `Event.Map()`, the expressions'
    /// `event` variable.
    pub trigger_event: &'a Value,
}

/// Go executor.createCancellationPauses, in the caller's scheduling
/// transaction: one cancel pause per `cancel` entry, on its event, expiring
/// at `timeout` (strtimeout.ParseTimeout) or after consts.CancelTimeout.
///
/// The trigger event's values are written into the expression
/// (expressions.Interpolate), and no pause is created when that leaves the
/// literal `false`. When interpolation fails Go logs and keeps the original.
pub(crate) async fn create_cancellations(
    connection: &mut SqliteConnection,
    cancellations: &NewCancellations<'_>,
    now_ms: i64,
) -> Result<(), sqlx::Error> {
    let entries = cancellations.cancel;
    if entries.is_empty() {
        return Ok(());
    }
    let trigger_event = cancellations.trigger_event.to_string();
    for (index, entry) in entries.iter().enumerate() {
        let Some(event_name) = entry.get("event").and_then(Value::as_str) else {
            continue;
        };
        let expression = entry.get("if").and_then(Value::as_str).map(|text| {
            interpolate(text, cancellations.trigger_event).unwrap_or_else(|error| {
                eprintln!(
                    "inngest-service: run {} cancellation {index}: error interpolating: {error}",
                    cancellations.run_id
                );
                text.to_owned()
            })
        });
        let expires_at_ms = match entry.get("timeout").and_then(Value::as_str) {
            // Intake refuses to start a run with an unparseable timeout.
            Some(timeout) => sdk_transport::wait_for_event::parse_timeout_ms(timeout, now_ms)
                .unwrap_or(now_ms.saturating_add(CANCEL_TIMEOUT_MS)),
            None => now_ms.saturating_add(CANCEL_TIMEOUT_MS),
        };
        if expression.as_deref() == Some("false") {
            continue;
        }
        sqlx::query(
            "INSERT OR IGNORE INTO native_pauses
             (run_id, step_id, function_id, account_id, event_name, expression, trigger_event,
              created_at_ms, expires_at_ms, state, cancel)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', 1)",
        )
        .bind(cancellations.run_id)
        .bind(format!("cancel:{index}"))
        .bind(cancellations.function_id)
        .bind(cancellations.account_id)
        .bind(event_name)
        .bind(&expression)
        .bind(&trigger_event)
        .bind(now_ms)
        .bind(expires_at_ms)
        .execute(&mut *connection)
        .await?;
    }
    Ok(())
}

/// Whether a matching event has cancelled the run (Go: the run's metadata
/// is marked cancelled; checked before and after each SDK call here).
pub(crate) async fn cancellation_requested(
    pool: &SqlitePool,
    run_id: &str,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM native_pauses
         WHERE run_id = ? AND cancel = 1 AND state = 'consumed'
           AND NOT EXISTS (
               SELECT 1 FROM native_run_owners ro
               WHERE ro.run_id = native_pauses.run_id AND ro.owner = 'direct'
           ))",
    )
    .bind(run_id)
    .fetch_one(pool)
    .await
}

/// Removes the pauses of a run that has ended, in its finalization
/// transaction: its cancel pauses and the waits still pending (a signal sent
/// to an ended run finds nothing, as Go's run pause cleanup), or every pause
/// when it was `cancelled`. Settled wait/invoke rows of a finished run stay.
pub(crate) async fn remove_run(
    connection: &mut SqliteConnection,
    run_id: &str,
    cancelled: bool,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "DELETE FROM native_pauses WHERE run_id = ? AND (cancel = 1 OR state = 'pending' OR ?)",
    )
    .bind(run_id)
    .bind(cancelled)
    .execute(&mut *connection)
    .await?;
    crate::timeouts::remove_run(&mut *connection, run_id).await?;
    crate::singleton::release(connection, run_id).await?;
    Ok(())
}

struct Consumed {
    run_id: String,
    step_id: String,
    function_id: String,
    account_id: String,
    resume_data: String,
    created_at_ms: i64,
    opcode: String,
}

/// Decides timeouts and moves consumed pauses into run state in Valkey. Owned
/// by the worker, which keeps one connection.
pub(crate) struct Resumer {
    pool: SqlitePool,
    config: ScheduleStoreConfig,
    connection: Option<MultiplexedConnection>,
    direct_keys: Option<(RunStateKeys, PauseKeys, QueueKeys)>,
    direct_timeout_after: Option<String>,
}

/// Decides due pauses atomically with the persisted wait-span transition.
async fn settle_due_pauses(
    db: &SqlitePool,
    due_at_ms: i64,
    settled_at_ms: i64,
) -> Result<(), sqlx::Error> {
    let mut connection = db.acquire().await?;
    let mut transaction = sqlx::Connection::begin_with(&mut *connection, "BEGIN IMMEDIATE").await?;

    // Cancel waits expire without resuming their run. Ordinary wait timeouts
    // save null and finish their trace span in this same transaction.
    sqlx::query(
        "DELETE FROM native_pauses
         WHERE cancel = 1 AND state = 'pending' AND expires_at_ms <= ?
           AND NOT EXISTS (
               SELECT 1 FROM native_run_owners ro
               WHERE ro.run_id = native_pauses.run_id AND ro.owner = 'direct'
           )",
    )
    .bind(due_at_ms)
    .execute(&mut *transaction)
    .await?;

    let due_waits: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT run_id, step_id, opcode FROM native_pauses
         WHERE cancel = 0 AND state = 'pending' AND expires_at_ms <= ?
           AND NOT EXISTS (
               SELECT 1 FROM native_run_owners ro
               WHERE ro.run_id = native_pauses.run_id AND ro.owner = 'direct'
           )",
    )
    .bind(due_at_ms)
    .fetch_all(&mut *transaction)
    .await?;
    for (run_id, step_id, opcode) in due_waits {
        let changed = sqlx::query(
            "UPDATE native_pauses SET state = 'timed_out', applied = 1
             WHERE run_id = ? AND step_id = ? AND cancel = 0
               AND state = 'pending' AND expires_at_ms <= ?
               AND NOT EXISTS (
                   SELECT 1 FROM native_run_owners ro
                   WHERE ro.run_id = native_pauses.run_id AND ro.owner = 'direct'
               )",
        )
        .bind(&run_id)
        .bind(&step_id)
        .bind(due_at_ms)
        .execute(&mut *transaction)
        .await?
        .rows_affected();
        if changed != 0 && matches!(opcode.as_str(), "WaitForEvent" | "WaitForSignal") {
            crate::run_trace::finish_timed_out_wait_in(
                &mut transaction,
                &run_id,
                &step_id,
                &opcode,
                settled_at_ms,
            )
            .await?;
        }
    }
    transaction.commit().await
}

impl Resumer {
    pub(crate) fn new(pool: SqlitePool, config: ScheduleStoreConfig) -> Self {
        Self {
            pool,
            config,
            connection: None,
            direct_keys: None,
            direct_timeout_after: None,
        }
    }

    /// Direct mode owns SQL cancellation rows only. Event and signal waits use
    /// the direct Valkey PauseStore and are never selected by this resumer.
    pub(crate) fn new_direct(
        pool: SqlitePool,
        config: ScheduleStoreConfig,
        state_keys: RunStateKeys,
        pause_keys: PauseKeys,
        queue_keys: QueueKeys,
    ) -> Self {
        Self {
            pool,
            config,
            connection: None,
            direct_keys: Some((state_keys, pause_keys, queue_keys)),
            direct_timeout_after: None,
        }
    }

    /// Called by the worker before each claim, so a held item that is about to
    /// become due has a decided pause: still pending ones whose timeout has
    /// come are timed out (Go: ResumePauseTimeout; the step result is `null`),
    /// then consumed ones are applied while no item of theirs is leased.
    pub(crate) async fn settle_due(&mut self) -> Result<(), String> {
        let settled_at = now_ms();
        if let Some((state_keys, pause_keys, queue_keys)) = self.direct_keys.clone() {
            self.settle_due_direct(&state_keys, &pause_keys, &queue_keys, settled_at)
                .await?;
            return Ok(());
        }
        let due = settled_at;
        let any: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM native_pauses
             WHERE state = 'pending' AND expires_at_ms <= ?
               AND NOT EXISTS (
                   SELECT 1 FROM native_run_owners ro
                   WHERE ro.run_id = native_pauses.run_id AND ro.owner = 'direct'
               ))",
        )
        .bind(due)
        .fetch_one(&self.pool)
        .await
        .map_err(|error| format!("read due pauses: {error}"))?;
        if any {
            settle_due_pauses(&self.pool, due, settled_at)
                .await
                .map_err(|error| format!("settle due pauses: {error}"))?;
        }
        // Go: the eager cancellation jobs of start and finish timeouts.
        crate::timeouts::cancel_due(&self.pool, now_ms())
            .await
            .map_err(|error| format!("cancel timed out runs: {error}"))?;
        self.wake_cancelled().await?;
        self.resume_consumed().await
    }

    async fn settle_due_direct(
        &mut self,
        state_keys: &RunStateKeys,
        pause_keys: &PauseKeys,
        queue_keys: &QueueKeys,
        settled_at_ms: i64,
    ) -> Result<(), String> {
        let due = settled_at_ms;
        sqlx::query(
            "DELETE FROM native_pauses
             WHERE cancel = 1 AND state = 'pending' AND expires_at_ms <= ?
               AND EXISTS (
                   SELECT 1 FROM native_run_owners ro
                   WHERE ro.run_id = native_pauses.run_id AND ro.owner = 'direct'
               )",
        )
        .bind(due)
        .execute(&self.pool)
        .await
        .map_err(|error| format!("expire direct cancellation pauses: {error}"))?;

        let sweep = record_direct_timeout_cancellations(
            &self.pool,
            self.direct_timeout_after.as_deref(),
            settled_at_ms,
        )
        .await?;
        self.direct_timeout_after = sweep.more.then_some(sweep.last_run_id);

        let cancelled: Vec<(String, String, String, String, String)> = sqlx::query_as(
            "SELECT p.run_id, p.function_id, p.account_id, o.workspace_id, f.app_id
             FROM native_pauses p
             JOIN native_run_owners ro ON ro.run_id = p.run_id AND ro.owner = 'direct'
             JOIN native_outbox o ON o.id = ro.outbox_id
             JOIN functions f ON f.id = p.function_id
             WHERE p.cancel = 1 AND p.state = 'consumed'
               AND o.kind = 'schedule_run' AND o.account_id = p.account_id
               AND o.dedupe_key = 'schedule:' || ro.run_id
             GROUP BY p.run_id, p.function_id, p.account_id, o.workspace_id, f.app_id
             ORDER BY min(p.created_at_ms) LIMIT 64",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(|error| format!("read direct cancelled runs: {error}"))?;
        for (run_id, function_id, account_id, workspace_id, app_id) in cancelled {
            let Some(run_bytes) = crate::run_status::ulid_bytes(&run_id) else {
                continue;
            };
            let active: i64 = sqlx::query_scalar(
                "SELECT EXISTS(
                     SELECT 1 FROM native_run_owners ro
                     JOIN native_outbox o ON o.id = ro.outbox_id
                     JOIN native_run_status n ON n.run_id = ?
                     JOIN function_runs fr
                       ON fr.run_id = n.run_id AND fr.function_id = n.function_id
                     JOIN functions f ON f.id = n.function_id
                     WHERE ro.run_id = ? AND ro.owner = 'direct'
                       AND o.kind = 'schedule_run' AND o.dedupe_key = 'schedule:' || ro.run_id
                       AND o.account_id = ? AND o.workspace_id = ?
                       AND n.function_id = ?
                       AND n.status IN ('queued', 'running')
                       AND fr.workspace_id = ?
                       AND json_valid(o.payload)
                       AND CASE WHEN json_valid(o.payload)
                                THEN CASE json_extract(o.payload, '$.v') WHEN 1 THEN json_extract(o.payload, '$.identity.runId') WHEN 2 THEN json_extract(o.payload, '$.identity.runId') WHEN 3 THEN json_extract(o.payload, '$.schedule.identity.runId') WHEN 4 THEN json_extract(o.payload, '$.schedule.identity.runId') END END = ro.run_id
                       AND CASE WHEN json_valid(o.payload)
                                THEN CASE json_extract(o.payload, '$.v') WHEN 1 THEN json_extract(o.payload, '$.identity.functionId') WHEN 2 THEN json_extract(o.payload, '$.identity.functionId') WHEN 3 THEN json_extract(o.payload, '$.schedule.identity.functionId') WHEN 4 THEN json_extract(o.payload, '$.schedule.identity.functionId') END END = n.function_id
                       AND CASE WHEN json_valid(o.payload)
                                THEN CASE json_extract(o.payload, '$.v') WHEN 1 THEN json_extract(o.payload, '$.identity.accountId') WHEN 2 THEN json_extract(o.payload, '$.identity.accountId') WHEN 3 THEN json_extract(o.payload, '$.schedule.identity.accountId') WHEN 4 THEN json_extract(o.payload, '$.schedule.identity.accountId') END END = o.account_id
                       AND CASE WHEN json_valid(o.payload)
                                THEN CASE json_extract(o.payload, '$.v') WHEN 1 THEN json_extract(o.payload, '$.identity.envId') WHEN 2 THEN json_extract(o.payload, '$.identity.envId') WHEN 3 THEN json_extract(o.payload, '$.schedule.identity.envId') WHEN 4 THEN json_extract(o.payload, '$.schedule.identity.envId') END END = o.workspace_id
                       AND CASE WHEN json_valid(o.payload)
                                THEN CASE json_extract(o.payload, '$.v') WHEN 1 THEN json_extract(o.payload, '$.identity.appId') WHEN 2 THEN json_extract(o.payload, '$.identity.appId') WHEN 3 THEN json_extract(o.payload, '$.schedule.identity.appId') WHEN 4 THEN json_extract(o.payload, '$.schedule.identity.appId') END END = f.app_id
                       AND NOT EXISTS (
                           SELECT 1 FROM native_finalizations t WHERE t.run_id = n.run_id
                       )
                       AND NOT EXISTS (
                           SELECT 1 FROM function_finishes f WHERE f.run_id = n.run_id
                       )
                 )",
            )
            .bind(run_bytes.as_slice())
            .bind(&run_id)
            .bind(&account_id)
            .bind(&workspace_id)
            .bind(&function_id)
            .bind(&workspace_id)
            .fetch_one(&self.pool)
            .await
            .map_err(|error| format!("check direct cancellation status: {error}"))?;
            if active == 0 {
                continue;
            }
            let target = crate::direct_fence::DirectFenceTarget {
                run_id: run_id.clone(),
                function_id: function_id.clone(),
                account_id: account_id.clone(),
                workspace_id: workspace_id.clone(),
                app_id,
            };
            let pool = self.pool.clone();
            let connection = self.connection().await?;
            if !crate::direct_fence::ensure_consumed_cancel_fenced(
                &pool, connection, state_keys, pause_keys, queue_keys, &target,
            )
            .await?
            {
                continue;
            }
            let connection = self.connection().await?;
            let woken = crate::executor::direct_cancel::wake_native_cancel(
                connection,
                queue_keys,
                &function_id,
                &account_id,
                &run_id,
            )
            .await
            .map_err(|error| format!("wake direct cancelled run: {error}"))?;
            if woken != 0 {
                eprintln!(
                    "inngest-service: direct run {run_id} cancelled; {woken} held item(s) due now"
                );
            }
        }
        Ok(())
    }

    /// Makes the held items of cancelled runs due, so the worker claims one
    /// and finalizes the run as cancelled. Repeated until the run ends (its
    /// pauses are then removed): an item enqueued by a step that was in
    /// flight when the cancellation matched is woken the same way.
    async fn wake_cancelled(&mut self) -> Result<(), String> {
        let runs: Vec<(String, String, String)> = sqlx::query_as(
            "SELECT run_id, function_id, account_id FROM native_pauses
             WHERE cancel = 1 AND state = 'consumed'
               AND NOT EXISTS (
                   SELECT 1 FROM native_run_owners ro
                   WHERE ro.run_id = native_pauses.run_id AND ro.owner = 'direct'
               )
             GROUP BY run_id ORDER BY min(created_at_ms) LIMIT 64",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(|error| format!("read cancelled runs: {error}"))?;
        for (run, function, account) in runs {
            let connection = self.connection().await?;
            let result = redis::Script::new(CANCEL_WAKE_SCRIPT)
                .key("{queue}:queue:item")
                .key(format!("{{queue}}:queue:sorted:{function}"))
                .key(format!("{{queue}}:idx:run:{run}"))
                .key(format!("{{queue}}:queue:status:{function}:in-progress"))
                .key("{queue}:partition:sorted")
                .key(format!("{{queue}}:accounts:{account}:partition:sorted"))
                .key("{queue}:accounts:sorted")
                .key(format!("{{queue}}:queue:status:{function}:start"))
                .arg(&function)
                .arg(&account)
                .invoke_async::<i64>(connection)
                .await;
            match result {
                Ok(0) => {}
                Ok(woken) => {
                    eprintln!("inngest-service: run {run} cancelled; {woken} held item(s) due now")
                }
                Err(error) => {
                    self.connection = None;
                    return Err(format!("wake cancelled run {run}: {error}"));
                }
            }
        }
        Ok(())
    }

    async fn connection(&mut self) -> Result<&mut MultiplexedConnection, String> {
        if self.connection.is_none() {
            self.connection = Some(connect(&self.config).await?);
        }
        Ok(self.connection.as_mut().expect("connected above"))
    }

    /// Applies matched events that are not yet in run state, waking the held
    /// edge so the run continues now rather than at the timeout. Go: Resume.
    async fn resume_consumed(&mut self) -> Result<(), String> {
        for pause in self.consumed().await? {
            self.apply(&pause).await?;
        }
        Ok(())
    }

    async fn consumed(&self) -> Result<Vec<Consumed>, String> {
        let rows = sqlx::query(
            "SELECT run_id, step_id, function_id, account_id, resume_data, created_at_ms, opcode
             FROM native_pauses
             WHERE cancel = 0 AND state = 'consumed' AND applied = 0
               AND NOT EXISTS (
                   SELECT 1 FROM native_run_owners ro
                   WHERE ro.run_id = native_pauses.run_id AND ro.owner = 'direct'
               )
             ORDER BY created_at_ms LIMIT 64",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(|error| format!("read consumed pauses: {error}"))?;
        rows.into_iter()
            .map(|row| {
                Ok(Consumed {
                    run_id: row.try_get("run_id")?,
                    step_id: row.try_get("step_id")?,
                    function_id: row.try_get("function_id")?,
                    account_id: row.try_get("account_id")?,
                    resume_data: row.try_get("resume_data")?,
                    created_at_ms: row.try_get("created_at_ms")?,
                    opcode: row.try_get("opcode")?,
                })
            })
            .collect::<Result<_, sqlx::Error>>()
            .map_err(|error| format!("decode consumed pause: {error}"))
    }

    async fn apply(&mut self, pause: &Consumed) -> Result<(), String> {
        let Consumed {
            run_id,
            step_id,
            function_id,
            account_id,
            resume_data,
            created_at_ms,
            opcode,
        } = pause;
        let reply = self
            .run_script(
                run_id,
                step_id,
                function_id,
                account_id,
                resume_data,
                PauseOpcode::placeholder(opcode),
            )
            .await?;
        let applied = match reply.as_str() {
            "WOKEN" | "NOT_WOKEN" => 1,
            // The step is saved with the held edge; absent only until the
            // continuation lands, or for good when the run ended first.
            "NO_STEP" if now_ms() - created_at_ms > ABANDON_AFTER_MS => 2,
            "NO_STEP" | "LEASED" => return Ok(()),
            other => {
                eprintln!("inngest-service: run {run_id} step {step_id}: pause resume {other}");
                2
            }
        };
        sqlx::query(
            "UPDATE native_pauses SET applied = ? WHERE run_id = ? AND step_id = ? AND applied = 0
               AND NOT EXISTS (
                   SELECT 1 FROM native_run_owners ro
                   WHERE ro.run_id = native_pauses.run_id AND ro.owner = 'direct'
               )",
        )
        .bind(applied)
        .bind(run_id)
        .bind(step_id)
        .execute(&self.pool)
        .await
        .map_err(|error| format!("mark pause applied: {error}"))?;
        if reply == "WOKEN" {
            eprintln!("inngest-service: run {run_id} step {step_id} resumed by event");
        }
        Ok(())
    }

    async fn run_script(
        &mut self,
        run: &str,
        step: &str,
        function: &str,
        account: &str,
        data: &str,
        placeholder: &str,
    ) -> Result<String, String> {
        let connection = self.connection().await?;
        let result = redis::Script::new(RESUME_SCRIPT)
            .key(format!("{{estate:{run}}}:actions:{function}:{run}"))
            .key(format!("{{estate:{run}}}:metadata:{run}"))
            .key("{queue}:queue:item")
            .key(format!("{{queue}}:queue:sorted:{function}"))
            .key(format!("{{queue}}:idx:run:{run}"))
            .key(format!("{{queue}}:queue:status:{function}:in-progress"))
            .key("{queue}:partition:sorted")
            .key(format!("{{queue}}:accounts:{account}:partition:sorted"))
            .key("{queue}:accounts:sorted")
            .key(format!("{{estate:{run}}}:pending:{function}:{run}"))
            .key(format!("{{estate:{run}}}:stack:{run}"))
            .arg(step)
            .arg(data)
            .arg(function)
            .arg(account)
            .arg(placeholder)
            .invoke_async::<String>(connection)
            .await;
        match result {
            Ok(reply) => Ok(reply),
            Err(error) => {
                // Reconnect on the next attempt.
                self.connection = None;
                Err(format!("resume pause of run {run}: {error}"))
            }
        }
    }
}

const DIRECT_TIMEOUT_PAGE: usize = 64;

struct DirectTimeoutSweep {
    last_run_id: String,
    more: bool,
}

/// Reloads current function timeouts while holding SQLite's writer lock and
/// records due cancellation pauses only for the exact active direct owner.
/// A lexicographic run-ID cursor keeps the 64-row cap from repeatedly scanning
/// the same not-yet-due rows when registration shortens a timeout.
async fn record_direct_timeout_cancellations(
    pool: &SqlitePool,
    after_run_id: Option<&str>,
    settled_at_ms: i64,
) -> Result<DirectTimeoutSweep, String> {
    let mut connection = pool
        .acquire()
        .await
        .map_err(|error| format!("open direct timeout transaction: {error}"))?;
    let mut transaction = sqlx::Connection::begin_with(&mut *connection, "BEGIN IMMEDIATE")
        .await
        .map_err(|error| format!("begin direct timeout transaction: {error}"))?;
    let rows = sqlx::query(
        "SELECT t.run_id, t.function_id, t.account_id, t.started_at_ms,
                o.dedupe_key, o.payload, o.account_id AS outbox_account_id,
                o.workspace_id AS outbox_workspace_id
         FROM native_run_timeouts t
         JOIN native_run_owners ro
           ON ro.run_id = t.run_id AND ro.owner = 'direct'
         JOIN native_outbox o ON o.id = ro.outbox_id AND o.kind = 'schedule_run'
         WHERE (?1 IS NULL OR t.run_id > ?1)
         ORDER BY t.run_id LIMIT 64",
    )
    .bind(after_run_id)
    .fetch_all(&mut *transaction)
    .await
    .map_err(|error| format!("read direct timeout registrations: {error}"))?;
    let count = rows.len();
    let mut last_run_id = None;
    for row in rows {
        let run_id: String = row
            .try_get("run_id")
            .map_err(|error| format!("read direct timeout run ID: {error}"))?;
        last_run_id = Some(run_id.clone());
        let function_id: String = row
            .try_get("function_id")
            .map_err(|error| format!("read direct timeout function ID: {error}"))?;
        let account_id: String = row
            .try_get("account_id")
            .map_err(|error| format!("read direct timeout account ID: {error}"))?;
        let started_at_ms: Option<i64> = row
            .try_get("started_at_ms")
            .map_err(|error| format!("read direct timeout start time: {error}"))?;
        let dedupe_key: String = row
            .try_get("dedupe_key")
            .map_err(|error| format!("read direct timeout dedupe key: {error}"))?;
        let source_bytes: String = row
            .try_get("payload")
            .map_err(|error| format!("read direct timeout source: {error}"))?;
        let outbox_account_id: String = row
            .try_get("outbox_account_id")
            .map_err(|error| format!("read direct timeout outbox account: {error}"))?;
        let outbox_workspace_id: String = row
            .try_get("outbox_workspace_id")
            .map_err(|error| format!("read direct timeout outbox workspace: {error}"))?;
        let source =
            native_step_state::schedule::ScheduleSource::from_bytes(source_bytes.as_bytes())
                .map_err(|_| format!("direct timeout source is invalid for run {run_id}"))?;
        let canonical = source
            .to_bytes()
            .map_err(|_| format!("direct timeout source is invalid for run {run_id}"))?;
        if canonical.as_slice() != source_bytes.as_bytes()
            || dedupe_key != format!("schedule:{run_id}")
            || source.identity().run_id != run_id
            || source.identity().function_id != function_id
            || source.identity().account_id != account_id
            || source.identity().account_id != outbox_account_id
            || source.identity().env_id != outbox_workspace_id
        {
            return Err(format!(
                "direct timeout source binding changed for run {run_id}"
            ));
        }
        let run = ulid::Ulid::from_string(&run_id)
            .map_err(|_| format!("direct timeout run ID is invalid: {run_id}"))?;
        let run_bytes = run.to_bytes();
        let mut statuses = sqlx::query(
            "SELECT n.status, n.blocked_reason, n.event_internal_id,
                    fr.workspace_id, fr.event_id, f.app_id, f.config
             FROM native_run_status n
             JOIN function_runs fr
               ON fr.run_id = n.run_id AND fr.function_id = n.function_id
             JOIN functions f ON f.id = n.function_id AND f.archived_at IS NULL
             WHERE n.run_id = ? AND n.function_id = ?",
        )
        .bind(run_bytes.as_slice())
        .bind(&function_id)
        .fetch_all(&mut *transaction)
        .await
        .map_err(|error| format!("read direct timeout run status: {error}"))?;
        if statuses.len() != 1 {
            continue;
        }
        let status = statuses.remove(0);
        let status_name: String = status
            .try_get("status")
            .map_err(|error| format!("read direct timeout status: {error}"))?;
        let blocked_reason: Option<String> = status
            .try_get("blocked_reason")
            .map_err(|error| format!("read direct timeout block: {error}"))?;
        let event_internal_id: Vec<u8> = status
            .try_get("event_internal_id")
            .map_err(|error| format!("read direct timeout event ID: {error}"))?;
        let run_workspace_id: String = status
            .try_get("workspace_id")
            .map_err(|error| format!("read direct timeout run workspace: {error}"))?;
        let run_event_id: Vec<u8> = status
            .try_get("event_id")
            .map_err(|error| format!("read direct timeout event association: {error}"))?;
        let app_id: String = status
            .try_get("app_id")
            .map_err(|error| format!("read direct timeout app: {error}"))?;
        if !matches!(status_name.as_str(), "queued" | "running")
            || blocked_reason.is_some()
            || run_workspace_id != source.identity().env_id
            || app_id != source.identity().app_id
            || event_internal_id != run_event_id
            || event_internal_id
                != ulid::Ulid::from_string(source.internal_event_id())
                    .map_err(|_| format!("direct timeout event ID is invalid: {run_id}"))?
                    .to_bytes()
        {
            continue;
        }
        let finalized: i64 = sqlx::query_scalar(
            "SELECT EXISTS(
                 SELECT 1 FROM native_finalizations WHERE run_id = ?
                 UNION ALL
                 SELECT 1 FROM function_finishes WHERE run_id = ?
             )",
        )
        .bind(run_bytes.as_slice())
        .bind(run_bytes.as_slice())
        .fetch_one(&mut *transaction)
        .await
        .map_err(|error| format!("check direct timeout finalization: {error}"))?;
        if finalized != 0 {
            continue;
        }
        let config: String = status
            .try_get("config")
            .map_err(|error| format!("read current direct timeout config: {error}"))?;
        let config: Value = serde_json::from_str(&config)
            .map_err(|error| format!("parse current direct timeout config: {error}"))?;
        let timeout_config = config.get("timeouts").unwrap_or(&Value::Null);
        let due = if let Some(started_at_ms) = started_at_ms {
            current_timeout_ms(timeout_config, "finish")
                .map(|finish_ms| started_at_ms.saturating_add(finish_ms) < settled_at_ms)
                .unwrap_or(false)
                .then_some("timeout:finish")
        } else {
            let run_started_at_ms = i64::try_from(run.timestamp_ms()).unwrap_or(i64::MAX);
            current_timeout_ms(timeout_config, "start")
                .map(|start_ms| run_started_at_ms.saturating_add(start_ms) < settled_at_ms)
                .unwrap_or(false)
                .then_some("timeout:start")
        };
        let Some(reason) = due else {
            continue;
        };
        crate::timeouts::request_cancellation(
            &mut transaction,
            &run_id,
            &function_id,
            &account_id,
            reason,
            settled_at_ms,
        )
        .await
        .map_err(|error| format!("record direct timeout cancellation: {error}"))?;
    }
    let Some(last_run_id) = last_run_id else {
        transaction
            .commit()
            .await
            .map_err(|error| format!("commit direct timeout scan: {error}"))?;
        return Ok(DirectTimeoutSweep {
            last_run_id: String::new(),
            more: false,
        });
    };
    transaction
        .commit()
        .await
        .map_err(|error| format!("commit direct timeout scan: {error}"))?;
    Ok(DirectTimeoutSweep {
        last_run_id,
        more: count == DIRECT_TIMEOUT_PAGE,
    })
}

fn current_timeout_ms(config: &Value, name: &str) -> Option<i64> {
    let timeout = config.get(name)?.as_str()?;
    let nanoseconds = sdk_transport::sleep::parse_duration_ns(timeout)?;
    let milliseconds = nanoseconds / 1_000_000;
    (milliseconds > 0).then(|| i64::try_from(milliseconds).unwrap_or(i64::MAX))
}

async fn connect(config: &ScheduleStoreConfig) -> Result<MultiplexedConnection, String> {
    let target = config
        .connection_target()
        .map_err(|error| format!("pause valkey address: {error}"))?;
    let mut connection = target
        .connect(Duration::from_secs(2), Duration::from_secs(2))
        .await
        .map_err(|error| format!("pause valkey connect: {error}"))?;
    RedisConnectionTarget::verify_standalone_primary(&mut connection, Duration::from_secs(2))
        .await
        .map_err(|error| format!("pause valkey topology: {error}"))?;
    Ok(connection)
}

#[cfg(test)]
mod tests {
    use super::*;
    use native_step_state::{
        RunIdentity,
        schedule::{ScheduleEvent, ScheduleFunction, ScheduleSourceV1},
    };
    use serde_json::json;

    /// An event ULID that sorts after every test run ID.
    const EVENT: &str = "7ZZZZZZZZZZZZZZZZZZZZZZZZZ";

    async fn pool() -> SqlitePool {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::raw_sql(include_str!("../native_migrations/000007_pauses.sql"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::raw_sql(include_str!(
            "../native_migrations/000008_invoke_pauses.sql"
        ))
        .execute(&pool)
        .await
        .unwrap();
        // Migration 9's pause part; the rest rewrites terminal triggers.
        let cancellations = include_str!("../native_migrations/000009_cancellations.sql")
            .split("DROP TRIGGER")
            .next()
            .unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(cancellations))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::raw_sql(include_str!(
            "../native_migrations/000012_signal_pauses.sql"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::raw_sql(include_str!("../native_migrations/000013_run_timeouts.sql"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::raw_sql(include_str!("../native_migrations/000014_singletons.sql"))
            .execute(&pool)
            .await
            .unwrap();
        sqlx::raw_sql(
            "CREATE TABLE native_run_owners (
                run_id TEXT PRIMARY KEY NOT NULL, owner TEXT NOT NULL
            )",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::raw_sql(
            "CREATE TABLE spans (
                span_id TEXT NOT NULL, trace_id TEXT NOT NULL, parent_span_id TEXT,
                name TEXT NOT NULL, start_time DATETIME NOT NULL, end_time DATETIME NOT NULL,
                attributes JSON, links JSON, dynamic_span_id TEXT,
                account_id TEXT NOT NULL, app_id TEXT NOT NULL, function_id TEXT NOT NULL,
                run_id TEXT NOT NULL, env_id TEXT NOT NULL, output JSON,
                debug_run_id CHAR(36), debug_session_id CHAR(36), status TEXT,
                input JSON, event_ids JSON, is_deferred BOOLEAN,
                PRIMARY KEY (trace_id, span_id)
            );",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool
    }

    async fn direct_timeout_pool() -> SqlitePool {
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&pool).await.unwrap();
        pool
    }

    async fn direct_timeout_run(
        pool: &SqlitePool,
        config: Value,
        start_deadline_ms: Option<i64>,
        finish_ms: Option<i64>,
        started_at_ms: Option<i64>,
        direct_owner: bool,
    ) -> (String, String, String) {
        const BASE_MS: u64 = 1_700_000_000_000;
        const FUNCTION_ID: &str = "10000000-0000-4000-8000-000000000003";
        const ACCOUNT_ID: &str = "10000000-0000-4000-8000-000000000001";
        const WORKSPACE_ID: &str = "10000000-0000-4000-8000-000000000002";
        const APP_ID: &str = "10000000-0000-4000-8000-000000000004";

        static RUN_SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let sequence = RUN_SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let run_id = ulid::Ulid::from_parts(BASE_MS, u128::from(sequence)).to_string();
        let event_internal_id =
            ulid::Ulid::from_parts(BASE_MS + 1, u128::from(sequence)).to_string();
        let run_bytes = ulid::Ulid::from_string(&run_id).unwrap().to_bytes();
        let event_bytes = ulid::Ulid::from_string(&event_internal_id)
            .unwrap()
            .to_bytes();
        let source = ScheduleSourceV1 {
            v: 1,
            identity: RunIdentity {
                run_id: run_id.clone(),
                function_id: FUNCTION_ID.into(),
                account_id: ACCOUNT_ID.into(),
                env_id: WORKSPACE_ID.into(),
                app_id: APP_ID.into(),
            },
            internal_event_id: event_internal_id.clone(),
            function: ScheduleFunction {
                version: 1,
                name: "timeout-test".into(),
                slug: "timeout-test".into(),
                step_id: "step".into(),
                step_name: "step".into(),
                step_uri: "http://localhost:3000/serve".into(),
                retries: 0,
                priority_factor: None,
            },
            event: ScheduleEvent {
                id: "event".into(),
                name: "timeout/test".into(),
                data: json!({}),
                ts: BASE_MS as i64,
                v: None,
                user: json!({}),
                meta: None,
            },
            constraints: None,
            received_at_ms: BASE_MS as i64,
            scheduled_at_ms: BASE_MS as i64 + 1,
            batch: None,
        };
        let source_bytes = source.to_bytes().unwrap();
        let config_json = config.to_string();

        sqlx::query(
            "INSERT INTO functions (id, app_id, name, slug, config)
             VALUES (?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
        )
        .bind(FUNCTION_ID)
        .bind(APP_ID)
        .bind("timeout-test")
        .bind("timeout-test")
        .bind(&config_json)
        .execute(pool)
        .await
        .unwrap();
        let outbox_id = sqlx::query(
            "INSERT INTO native_outbox
             (account_id, workspace_id, dedupe_key, kind, payload)
             VALUES (?, ?, ?, 'schedule_run', ?)",
        )
        .bind(ACCOUNT_ID)
        .bind(WORKSPACE_ID)
        .bind(format!("schedule:{run_id}"))
        .bind(String::from_utf8(source_bytes).unwrap())
        .execute(pool)
        .await
        .unwrap()
        .last_insert_rowid();
        if direct_owner {
            sqlx::query("UPDATE native_run_owners SET owner = 'direct' WHERE outbox_id = ?")
                .bind(outbox_id)
                .execute(pool)
                .await
                .unwrap();
        }
        sqlx::query(
            "INSERT INTO function_runs
             (run_id, function_id, function_version, event_id, workspace_id)
             VALUES (?, ?, 1, ?, ?)",
        )
        .bind(run_bytes.as_slice())
        .bind(FUNCTION_ID)
        .bind(event_bytes.as_slice())
        .bind(WORKSPACE_ID)
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO native_run_status (run_id, function_id, event_internal_id, status)
             VALUES (?, ?, ?, 'queued')",
        )
        .bind(run_bytes.as_slice())
        .bind(FUNCTION_ID)
        .bind(event_bytes.as_slice())
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO native_run_timeouts
             (run_id, function_id, account_id, start_deadline_ms, finish_ms, started_at_ms)
             VALUES (?, ?, ?, ?, ?, ?)",
        )
        .bind(&run_id)
        .bind(FUNCTION_ID)
        .bind(ACCOUNT_ID)
        .bind(start_deadline_ms)
        .bind(finish_ms)
        .bind(started_at_ms)
        .execute(pool)
        .await
        .unwrap();
        (run_id, FUNCTION_ID.into(), ACCOUNT_ID.into())
    }

    async fn timeout_cancellation_reason(pool: &SqlitePool, run_id: &str) -> Option<String> {
        sqlx::query_scalar(
            "SELECT step_id FROM native_pauses
             WHERE run_id = ? AND cancel = 1 AND state = 'consumed'",
        )
        .bind(run_id)
        .fetch_optional(pool)
        .await
        .unwrap()
    }

    async fn trace_pool() -> SqlitePool {
        let pool = pool().await;
        sqlx::raw_sql(
            "CREATE TABLE function_runs (
                run_id BLOB NOT NULL, event_id BLOB NOT NULL, batch_id BLOB, cron TEXT
            );",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::raw_sql(
            "CREATE TABLE trace_runs (
                run_id CHAR(26) PRIMARY KEY, account_id CHAR(36) NOT NULL,
                workspace_id CHAR(36) NOT NULL, app_id CHAR(36) NOT NULL,
                function_id CHAR(36) NOT NULL, trace_id BLOB NOT NULL,
                queued_at INT NOT NULL, started_at INT NOT NULL, ended_at INT NOT NULL,
                status INT NOT NULL, source_id VARCHAR NOT NULL, trigger_ids BLOB NOT NULL,
                output BLOB, is_debounce BOOLEAN NOT NULL, batch_id BLOB,
                cron_schedule TEXT, has_ai BOOLEAN NOT NULL DEFAULT FALSE
            );",
        )
        .execute(&pool)
        .await
        .unwrap();
        pool
    }

    fn pause<'a>(run: &'a str, expression: Option<&'a str>, expires: i64) -> NewPause<'a> {
        NewPause {
            run_id: run,
            step_id: "wait",
            function_id: "fn",
            account_id: "acct",
            event_name: Some("e2e/continue"),
            expression,
            trigger_event: r#"{"name":"e2e/start","data":{"id":"u1"}}"#,
            expires_at_ms: expires,
            opcode: PauseOpcode::WaitForEvent,
            signal_id: None,
        }
    }

    fn signal_pause<'a>(
        run: &'a str,
        step: &'a str,
        signal: &'a str,
        expires: i64,
    ) -> NewPause<'a> {
        NewPause {
            step_id: step,
            event_name: None,
            expression: None,
            opcode: PauseOpcode::WaitForSignal,
            signal_id: Some(signal),
            ..pause(run, None, expires)
        }
    }

    async fn state(pool: &SqlitePool, run: &str) -> (String, Option<String>) {
        sqlx::query_as("SELECT state, resume_data FROM native_pauses WHERE run_id = ?")
            .bind(run)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn direct_timeout_sweep_reloads_current_start_registration() {
        const BASE_MS: i64 = 1_700_000_000_000;
        let pool = direct_timeout_pool().await;
        let (run_id, _, _) = direct_timeout_run(
            &pool,
            json!({"timeouts":{"start":"1s"}}),
            Some(BASE_MS + 1_000),
            None,
            None,
            true,
        )
        .await;

        // The schedule-time snapshot is already overdue, but the live
        // registration was extended and later removed. Neither may cancel.
        sqlx::query("UPDATE functions SET config = ?")
            .bind(json!({"timeouts":{"start":"60s"}}).to_string())
            .execute(&pool)
            .await
            .unwrap();
        record_direct_timeout_cancellations(&pool, None, BASE_MS + 2_000)
            .await
            .unwrap();
        assert_eq!(timeout_cancellation_reason(&pool, &run_id).await, None);

        sqlx::query("UPDATE functions SET config = ?")
            .bind(json!({"timeouts":{}}).to_string())
            .execute(&pool)
            .await
            .unwrap();
        record_direct_timeout_cancellations(&pool, None, BASE_MS + 90_000)
            .await
            .unwrap();
        assert_eq!(timeout_cancellation_reason(&pool, &run_id).await, None);
    }

    #[tokio::test]
    async fn direct_timeout_sweep_applies_shortened_start_registration() {
        const BASE_MS: i64 = 1_700_000_000_000;
        let pool = direct_timeout_pool().await;
        let (run_id, _, _) = direct_timeout_run(
            &pool,
            json!({"timeouts":{"start":"60s"}}),
            Some(BASE_MS + 60_000),
            None,
            None,
            true,
        )
        .await;
        sqlx::query("UPDATE functions SET config = ?")
            .bind(json!({"timeouts":{"start":"1s"}}).to_string())
            .execute(&pool)
            .await
            .unwrap();

        record_direct_timeout_cancellations(&pool, None, BASE_MS + 2_000)
            .await
            .unwrap();
        assert_eq!(
            timeout_cancellation_reason(&pool, &run_id).await.as_deref(),
            Some("timeout:start")
        );
    }

    #[tokio::test]
    async fn direct_finish_timeout_uses_recorded_first_call_time_and_live_config() {
        const BASE_MS: i64 = 1_700_000_000_000;
        const WORKSPACE_ID: &str = "10000000-0000-4000-8000-000000000002";
        let pool = direct_timeout_pool().await;
        let started_at_ms = BASE_MS + 40_000;
        let (run_id, function_id, account_id) = direct_timeout_run(
            &pool,
            json!({"timeouts":{"finish":"60s"}}),
            None,
            Some(60_000),
            None,
            true,
        )
        .await;
        assert_eq!(
            crate::timeouts::direct_before_first_call(
                &pool,
                &run_id,
                &function_id,
                &account_id,
                WORKSPACE_ID,
                started_at_ms,
            )
            .await
            .unwrap(),
            crate::timeouts::DirectStartTimeout::Started
        );
        sqlx::query("UPDATE functions SET config = ?")
            .bind(json!({"timeouts":{"finish":"5s"}}).to_string())
            .execute(&pool)
            .await
            .unwrap();

        record_direct_timeout_cancellations(&pool, None, started_at_ms + 6_000)
            .await
            .unwrap();
        assert_eq!(
            timeout_cancellation_reason(&pool, &run_id).await.as_deref(),
            Some("timeout:finish")
        );
    }

    #[tokio::test]
    async fn direct_timeout_sweep_requires_exact_direct_owner_and_active_run() {
        const BASE_MS: i64 = 1_700_000_000_000;
        let pool = direct_timeout_pool().await;
        let (legacy_run, _, _) = direct_timeout_run(
            &pool,
            json!({"timeouts":{"start":"1s"}}),
            Some(BASE_MS + 1_000),
            None,
            None,
            false,
        )
        .await;
        let (finished_run, _, _) = direct_timeout_run(
            &pool,
            json!({"timeouts":{"start":"1s"}}),
            Some(BASE_MS + 1_000),
            None,
            None,
            true,
        )
        .await;
        let finished_bytes = ulid::Ulid::from_string(&finished_run).unwrap().to_bytes();
        sqlx::query("UPDATE native_run_status SET status = 'completed' WHERE run_id = ?")
            .bind(finished_bytes.as_slice())
            .execute(&pool)
            .await
            .unwrap();
        let (ambiguous_run, _, _) = direct_timeout_run(
            &pool,
            json!({"timeouts":{"start":"1s"}}),
            Some(BASE_MS + 1_000),
            None,
            None,
            true,
        )
        .await;
        let ambiguous_bytes = ulid::Ulid::from_string(&ambiguous_run).unwrap().to_bytes();
        sqlx::query(
            "INSERT INTO function_runs
             (run_id, function_id, function_version, event_id, workspace_id)
             SELECT run_id, function_id, function_version, event_id, workspace_id
             FROM function_runs WHERE run_id = ?",
        )
        .bind(ambiguous_bytes.as_slice())
        .execute(&pool)
        .await
        .unwrap();

        record_direct_timeout_cancellations(&pool, None, BASE_MS + 2_000)
            .await
            .unwrap();
        assert_eq!(timeout_cancellation_reason(&pool, &legacy_run).await, None);
        assert_eq!(
            timeout_cancellation_reason(&pool, &finished_run).await,
            None
        );
        assert_eq!(
            timeout_cancellation_reason(&pool, &ambiguous_run).await,
            None
        );
    }

    #[tokio::test]
    async fn event_consumes_only_matching_pending_pauses() {
        let pool = pool().await;
        let later = now_ms() + 60_000;
        create(
            &pool,
            &pause("r-match", Some("\"u1\" == async.data.id"), later),
        )
        .await
        .unwrap();
        create(
            &pool,
            &pause("r-other", Some("\"u9\" == async.data.id"), later),
        )
        .await
        .unwrap();
        create(&pool, &pause("r-open", None, later)).await.unwrap();
        create(
            &pool,
            &pause("r-unsupported", Some("nope(async.data.id) > 0"), later),
        )
        .await
        .unwrap();
        let wrong_name = json!({"name":"e2e/other","data":{"id":"u1"}});
        let event = json!({"name":"e2e/continue","data":{"id":"u1"},"id":"x"});
        let mut connection = pool.acquire().await.unwrap();
        assert_eq!(
            match_event(&mut connection, &wrong_name, EVENT, now_ms(), now_ms())
                .await
                .unwrap(),
            0
        );
        assert_eq!(
            match_event(&mut connection, &event, EVENT, now_ms(), now_ms())
                .await
                .unwrap(),
            2
        );
        // A consumed pause is not matched again.
        assert_eq!(
            match_event(&mut connection, &event, EVENT, now_ms(), now_ms())
                .await
                .unwrap(),
            0
        );
        drop(connection);
        let (matched, data) = state(&pool, "r-match").await;
        assert_eq!(matched, "consumed");
        assert_eq!(
            serde_json::from_str::<Value>(&data.unwrap()).unwrap(),
            event
        );
        assert_eq!(state(&pool, "r-open").await.0, "consumed");
        assert_eq!(state(&pool, "r-other").await.0, "pending");
        assert_eq!(state(&pool, "r-unsupported").await.0, "pending");
    }

    #[tokio::test]
    async fn event_receipt_time_uses_go_pause_created_after_tolerance() {
        let pool = pool().await;
        let received_at = now_ms();
        for (run, created_at) in [
            ("r-boundary", received_at + 5_000),
            ("r-after", received_at + 5_001),
        ] {
            create(&pool, &pause(run, None, received_at + 60_000))
                .await
                .unwrap();
            sqlx::query("UPDATE native_pauses SET created_at_ms = ? WHERE run_id = ?")
                .bind(created_at)
                .bind(run)
                .execute(&pool)
                .await
                .unwrap();
        }

        // The user event timestamp is future-dated; only service receipt time
        // participates in Go's pause.CreatedAfter check.
        let event = json!({
            "name": "e2e/continue",
            "data": {},
            "ts": received_at + 86_400_000
        });
        let mut connection = pool.acquire().await.unwrap();
        assert_eq!(
            match_event(&mut connection, &event, EVENT, received_at, received_at,)
                .await
                .unwrap(),
            1
        );
        drop(connection);
        // At receipt + 5s is still valid. At +5.001s is skipped. A delayed
        // event received ten seconds before the pause is also skipped.
        assert_eq!(state(&pool, "r-boundary").await.0, "consumed");
        assert_eq!(state(&pool, "r-after").await.0, "pending");

        create(&pool, &pause("r-old-receipt", None, received_at + 60_000))
            .await
            .unwrap();
        sqlx::query("UPDATE native_pauses SET created_at_ms = ? WHERE run_id = ?")
            .bind(received_at + 10_000)
            .bind("r-old-receipt")
            .execute(&pool)
            .await
            .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        assert_eq!(
            match_event(
                &mut connection,
                &event,
                EVENT,
                received_at,
                received_at + 10_000,
            )
            .await
            .unwrap(),
            0
        );
        drop(connection);
        assert_eq!(state(&pool, "r-old-receipt").await.0, "pending");
    }

    #[tokio::test]
    async fn event_received_at_expiry_boundary_matches_like_go() {
        let pool = pool().await;
        let received_at = now_ms();
        create(&pool, &pause("r-expiry-equal", None, received_at))
            .await
            .unwrap();
        create(&pool, &pause("r-expired-by-one", None, received_at - 1))
            .await
            .unwrap();
        sqlx::query(
            "UPDATE native_pauses SET created_at_ms = ? WHERE run_id IN ('r-expiry-equal', 'r-expired-by-one')",
        )
        .bind(received_at - 10_000)
        .execute(&pool)
        .await
        .unwrap();
        let event = json!({"name":"e2e/continue","data":{"matched":true}});
        let mut connection = pool.acquire().await.unwrap();
        assert_eq!(
            match_event(&mut connection, &event, EVENT, received_at, received_at)
                .await
                .unwrap(),
            1
        );
        drop(connection);
        assert_eq!(state(&pool, "r-expiry-equal").await.0, "consumed");
        assert_eq!(state(&pool, "r-expired-by-one").await.0, "pending");
    }

    #[tokio::test]
    async fn matched_event_finishes_the_persisted_wait_trace_in_its_transaction() {
        let pool = trace_pool().await;
        let run_id = ulid::Ulid::new().to_string();
        let identity = crate::run_trace::RunIdentity {
            run_id: run_id.clone(),
            account_id: "00000000-0000-4000-8000-000000000001".into(),
            workspace_id: "00000000-0000-4000-8000-000000000002".into(),
            app_id: "00000000-0000-4000-8000-000000000003".into(),
            function_id: "00000000-0000-4000-8000-000000000004".into(),
        };
        let started_at = now_ms();
        crate::run_trace::start_run(&pool, &identity, started_at, started_at)
            .await
            .unwrap();
        crate::run_trace::record_waiting_step(
            &pool,
            &identity,
            "wait",
            "wait",
            0,
            started_at,
            crate::run_trace::WaitingStep::WaitForEvent {
                event_name: "e2e/continue",
                expression: None,
                timeout_ms: started_at + 60_000,
            },
        )
        .await
        .unwrap();
        crate::run_trace::mark_step_waiting(&pool, &run_id, "wait", 0)
            .await
            .unwrap();
        create(&pool, &pause(&run_id, None, started_at + 60_000))
            .await
            .unwrap();

        let event_id = ulid::Ulid::new().to_string();
        let incoming = json!({
            "id": event_id.clone(),
            "name": "e2e/continue",
            "data": {"resume": true}
        });
        let mut connection = pool.acquire().await.unwrap();
        assert_eq!(
            match_event(
                &mut connection,
                &incoming,
                &event_id,
                started_at + 1,
                started_at + 1,
            )
            .await
            .unwrap(),
            1
        );
        let (status, attributes, output): (String, String, String) = sqlx::query_as(
            r#"SELECT status, attributes, output FROM spans
             WHERE run_id = ? AND json_extract(attributes, '$."step.id"') = 'wait'"#,
        )
        .bind(&run_id)
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        let attributes: Value = serde_json::from_str(&attributes).unwrap();
        assert_eq!(status, "Completed");
        assert_eq!(attributes["step.found_event_id"], event_id);
        assert_eq!(attributes["step.timed_out"], false);
        assert_eq!(serde_json::from_str::<Value>(&output).unwrap(), incoming);
    }

    #[tokio::test]
    async fn matched_signal_finishes_the_persisted_wait_trace_in_its_transaction() {
        let pool = trace_pool().await;
        let run_id = ulid::Ulid::new().to_string();
        let identity = crate::run_trace::RunIdentity {
            run_id: run_id.clone(),
            account_id: "00000000-0000-4000-8000-000000000001".into(),
            workspace_id: "00000000-0000-4000-8000-000000000002".into(),
            app_id: "00000000-0000-4000-8000-000000000003".into(),
            function_id: "00000000-0000-4000-8000-000000000004".into(),
        };
        let started_at = now_ms();
        crate::run_trace::start_run(&pool, &identity, started_at, started_at)
            .await
            .unwrap();
        crate::run_trace::record_waiting_step(
            &pool,
            &identity,
            "signal-wait",
            "signal wait",
            0,
            started_at,
            crate::run_trace::WaitingStep::WaitForSignal {
                signal: "approve",
                timeout_ms: started_at + 60_000,
            },
        )
        .await
        .unwrap();
        crate::run_trace::mark_step_waiting(&pool, &run_id, "signal-wait", 0)
            .await
            .unwrap();
        create_signal(
            &pool,
            &signal_pause(&run_id, "signal-wait", "approve", started_at + 60_000),
            false,
        )
        .await
        .unwrap();

        let data = serde_json::value::RawValue::from_string(r#"{"approved":true}"#.into()).unwrap();
        assert_eq!(
            resume_signal(&pool, "approve", Some(&data), started_at + 500)
                .await
                .unwrap(),
            Some(run_id.clone())
        );
        let (span_id, status, attributes, output): (String, String, String, String) =
            sqlx::query_as(
                r#"SELECT span_id, status, attributes, output FROM spans
             WHERE run_id = ? AND json_extract(attributes, '$."step.id"') = 'signal-wait'"#,
            )
            .bind(&run_id)
            .fetch_one(&pool)
            .await
            .unwrap();
        let attributes: Value = serde_json::from_str(&attributes).unwrap();
        assert_eq!(status, "Completed");
        assert_eq!(attributes["dynamic.status"], "Completed");
        assert_eq!(attributes["step.timed_out"], false);
        assert!(attributes.get("step.found_event_id").is_none());
        assert_eq!(
            serde_json::from_str::<Value>(&output).unwrap(),
            json!({"data": {"signal": "approve", "data": {"approved": true}}})
        );
        assert_eq!(
            attributes["output.id"],
            crate::run_trace::span_output_id(
                &run_id,
                &crate::run_trace::trace_id(&run_id),
                &span_id
            )
        );
    }

    #[tokio::test]
    async fn expired_or_timed_out_pauses_do_not_match() {
        let pool = pool().await;
        create(&pool, &pause("r-expired", None, now_ms() - 1))
            .await
            .unwrap();
        create(&pool, &pause("r-timed-out", None, now_ms() + 60_000))
            .await
            .unwrap();
        sqlx::query("UPDATE native_pauses SET state = 'timed_out' WHERE run_id = 'r-timed-out'")
            .execute(&pool)
            .await
            .unwrap();
        let event = json!({"name":"e2e/continue","data":{}});
        let mut connection = pool.acquire().await.unwrap();
        assert_eq!(
            match_event(&mut connection, &event, EVENT, now_ms(), now_ms())
                .await
                .unwrap(),
            0
        );
        drop(connection);
        assert_eq!(state(&pool, "r-expired").await.0, "pending");
        assert_eq!(state(&pool, "r-timed-out").await.0, "timed_out");
    }

    #[tokio::test]
    async fn pause_timeout_is_not_settled_before_its_expiry() {
        let pool = trace_pool().await;
        let run_id = ulid::Ulid::new().to_string();
        let started_at = now_ms();
        let expires_at = started_at + 10_000;
        let identity = crate::run_trace::RunIdentity {
            run_id: run_id.clone(),
            account_id: "00000000-0000-4000-8000-000000000001".into(),
            workspace_id: "00000000-0000-4000-8000-000000000002".into(),
            app_id: "00000000-0000-4000-8000-000000000003".into(),
            function_id: "00000000-0000-4000-8000-000000000004".into(),
        };
        crate::run_trace::start_run(&pool, &identity, started_at, started_at)
            .await
            .unwrap();
        crate::run_trace::record_waiting_step(
            &pool,
            &identity,
            "wait",
            "wait",
            0,
            started_at,
            crate::run_trace::WaitingStep::WaitForEvent {
                event_name: "e2e/continue",
                expression: None,
                timeout_ms: expires_at,
            },
        )
        .await
        .unwrap();
        crate::run_trace::mark_step_waiting(&pool, &run_id, "wait", 0)
            .await
            .unwrap();
        create(&pool, &pause(&run_id, None, expires_at))
            .await
            .unwrap();

        // A queue item scheduled for the timeout can be leased while future,
        // but the timeout result must not advance until the exact deadline.
        settle_due_pauses(&pool, expires_at - 1, expires_at - 1)
            .await
            .unwrap();
        assert_eq!(state(&pool, &run_id).await.0, "pending");
        let (before_status, before_output): (String, Option<String>) = sqlx::query_as(
            r#"SELECT status, output FROM spans
               WHERE run_id = ? AND json_extract(attributes, '$."step.id"') = 'wait'"#,
        )
        .bind(&run_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(before_status, "Waiting");
        assert_eq!(before_output, None);

        settle_due_pauses(&pool, expires_at, expires_at)
            .await
            .unwrap();
        assert_eq!(state(&pool, &run_id).await.0, "timed_out");
        let (after_status, attributes, after_output): (String, String, Option<String>) =
            sqlx::query_as(
                r#"SELECT status, attributes, output FROM spans
                   WHERE run_id = ? AND json_extract(attributes, '$."step.id"') = 'wait'"#,
            )
            .bind(&run_id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(after_status, "Completed");
        assert_eq!(
            serde_json::from_str::<Value>(&attributes).unwrap()["step.timed_out"],
            true
        );
        assert_eq!(after_output.as_deref(), Some("null"));
    }

    #[tokio::test]
    async fn resumer_timeout_finishes_event_and_signal_wait_trace_spans() {
        let pool = trace_pool().await;
        let now = now_ms();
        let started_at = now - 20_000;
        let expires_at = now - 5_000;
        let cases = [
            (
                ulid::Ulid::new().to_string(),
                "wait".to_owned(),
                "WaitForEvent",
            ),
            (
                ulid::Ulid::new().to_string(),
                "signal-wait".to_owned(),
                "WaitForSignal",
            ),
        ];
        for (run_id, step_id, opcode) in &cases {
            let identity = crate::run_trace::RunIdentity {
                run_id: run_id.clone(),
                account_id: "00000000-0000-4000-8000-000000000001".into(),
                workspace_id: "00000000-0000-4000-8000-000000000002".into(),
                app_id: "00000000-0000-4000-8000-000000000003".into(),
                function_id: "00000000-0000-4000-8000-000000000004".into(),
            };
            crate::run_trace::start_run(&pool, &identity, started_at, started_at)
                .await
                .unwrap();
            let waiting_step = match *opcode {
                "WaitForEvent" => crate::run_trace::WaitingStep::WaitForEvent {
                    event_name: "e2e/continue",
                    expression: None,
                    timeout_ms: expires_at,
                },
                _ => crate::run_trace::WaitingStep::WaitForSignal {
                    signal: "approve",
                    timeout_ms: expires_at,
                },
            };
            crate::run_trace::record_waiting_step(
                &pool,
                &identity,
                step_id,
                step_id,
                0,
                started_at,
                waiting_step,
            )
            .await
            .unwrap();
            crate::run_trace::mark_step_waiting(&pool, run_id, step_id, 0)
                .await
                .unwrap();
            if *opcode == "WaitForEvent" {
                create(&pool, &pause(run_id, None, expires_at))
                    .await
                    .unwrap();
            } else {
                create(&pool, &signal_pause(run_id, step_id, "approve", expires_at))
                    .await
                    .unwrap();
            }
        }

        let config = ScheduleStoreConfig {
            address: "127.0.0.1:1".parse().unwrap(),
            username: None,
            password: String::new(),
            uri: None,
        };
        Resumer::new(pool.clone(), config)
            .settle_due()
            .await
            .unwrap();

        for (run_id, step_id, _) in &cases {
            let (pause_state, applied): (String, i64) =
                sqlx::query_as("SELECT state, applied FROM native_pauses WHERE run_id = ?")
                    .bind(run_id)
                    .fetch_one(&pool)
                    .await
                    .unwrap();
            assert_eq!(pause_state, "timed_out");
            assert_eq!(applied, 1);

            let (status, attributes, output): (String, String, Option<String>) = sqlx::query_as(
                r#"SELECT status, attributes, output FROM spans
                   WHERE run_id = ? AND json_extract(attributes, '$."step.id"') = ?"#,
            )
            .bind(run_id)
            .bind(step_id)
            .fetch_one(&pool)
            .await
            .unwrap();
            let attributes: Value = serde_json::from_str(&attributes).unwrap();
            assert_eq!(status, "Completed");
            assert_eq!(attributes["step.timed_out"], true);
            assert!(attributes.get("step.found_event_id").is_none());
            assert_eq!(output.as_deref(), Some("null"));
        }
    }

    async fn cancel(pool: &SqlitePool, run: &str, cancel: Value, trigger: Value) {
        let mut connection = pool.acquire().await.unwrap();
        create_cancellations(
            &mut connection,
            &NewCancellations {
                run_id: run,
                function_id: "fn",
                account_id: "acct",
                cancel: cancel.as_array().unwrap(),
                trigger_event: &trigger,
            },
            now_ms(),
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn cancel_pauses_follow_create_cancellation_pauses() {
        // Go createCancellationPauses: one pause per entry, default timeout a
        // year, `timeout` parsed from now, and none when the expression only
        // reads the trigger event and is false.
        let pool = pool().await;
        let trigger = json!({"name":"app/start","data":{"id":"u1"}});
        cancel(
            &pool,
            "01AAAAAAAAAAAAAAAAAAAAAAAA",
            json!([
                {"event":"app/cancel","if":"event.data.id == async.data.id"},
                {"event":"app/stop","timeout":"1h"},
                {"event":"app/never","if":"event.data.id == 'other'"},
            ]),
            trigger,
        )
        .await;
        let rows: Vec<(String, String, i64, i64)> = sqlx::query_as(
            "SELECT step_id, event_name, expires_at_ms - created_at_ms, cancel
             FROM native_pauses ORDER BY step_id",
        )
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            rows,
            vec![
                ("cancel:0".into(), "app/cancel".into(), CANCEL_TIMEOUT_MS, 1),
                ("cancel:1".into(), "app/stop".into(), 3_600_000, 1),
            ]
        );
    }

    #[tokio::test]
    async fn matching_event_requests_cancellation_of_older_runs_only() {
        let pool = pool().await;
        let trigger = json!({"name":"app/start","data":{"id":"u1"}});
        let entry = json!([{"event":"app/cancel","if":"event.data.id == async.data.id"}]);
        let (older, newer) = ("01AAAAAAAAAAAAAAAAAAAAAAAA", "01CCCCCCCCCCCCCCCCCCCCCCCC");
        cancel(&pool, older, entry.clone(), trigger.clone()).await;
        cancel(&pool, newer, entry, trigger).await;
        let event_between = "01BBBBBBBBBBBBBBBBBBBBBBBB";
        let mut connection = pool.acquire().await.unwrap();
        let other = json!({"name":"app/cancel","data":{"id":"u2"}});
        assert_eq!(
            match_event(&mut connection, &other, EVENT, now_ms(), now_ms())
                .await
                .unwrap(),
            0
        );
        let matching = json!({"name":"app/cancel","data":{"id":"u1"}});
        // Go handlePause: an event received before the run never cancels it.
        assert_eq!(
            match_event(
                &mut connection,
                &matching,
                event_between,
                now_ms(),
                now_ms(),
            )
            .await
            .unwrap(),
            1
        );
        drop(connection);
        assert!(cancellation_requested(&pool, older).await.unwrap());
        assert!(!cancellation_requested(&pool, newer).await.unwrap());
        // The run's end removes its pauses.
        let mut connection = pool.acquire().await.unwrap();
        remove_run(&mut connection, older, false).await.unwrap();
        drop(connection);
        assert!(!cancellation_requested(&pool, older).await.unwrap());
    }

    #[tokio::test]
    async fn legacy_event_matching_leaves_direct_owned_cancel_for_receipt_delivery() {
        let pool = pool().await;
        let run = "01AAAAAAAAAAAAAAAAAAAAAAAA";
        sqlx::query("INSERT INTO native_run_owners (run_id, owner) VALUES (?, 'direct')")
            .bind(run)
            .execute(&pool)
            .await
            .unwrap();
        cancel(
            &pool,
            run,
            json!([{"event":"app/cancel"}]),
            json!({"name":"app/start","data":{}}),
        )
        .await;

        let mut connection = pool.acquire().await.unwrap();
        let matched = match_incoming(
            &mut connection,
            &json!({"name":"app/cancel","data":{}}),
            EVENT,
            now_ms(),
            now_ms(),
        )
        .await
        .unwrap();
        assert_eq!(matched.consumed, 0);
        let state: String = sqlx::query_scalar(
            "SELECT state FROM native_pauses WHERE run_id = ? AND step_id = 'cancel:0'",
        )
        .bind(run)
        .fetch_one(&mut *connection)
        .await
        .unwrap();
        assert_eq!(state, "pending");
    }

    #[tokio::test]
    async fn legacy_signal_resume_leaves_direct_owned_sql_pause_pending() {
        let pool = pool().await;
        let run = "01AAAAAAAAAAAAAAAAAAAAAAAA";
        sqlx::query("INSERT INTO native_run_owners (run_id, owner) VALUES (?, 'direct')")
            .bind(run)
            .execute(&pool)
            .await
            .unwrap();
        create_signal(
            &pool,
            &signal_pause(run, "signal-step", "direct-signal", now_ms() + 60_000),
            false,
        )
        .await
        .unwrap();

        let output = serde_json::value::RawValue::from_string(r#"{"ok":true}"#.into()).unwrap();
        assert!(
            resume_signal(&pool, "direct-signal", Some(&output), now_ms())
                .await
                .unwrap()
                .is_none()
        );
        let state: String = sqlx::query_scalar(
            "SELECT state FROM native_pauses WHERE run_id = ? AND step_id = 'signal-step'",
        )
        .bind(run)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(state, "pending");
    }

    #[tokio::test]
    async fn legacy_timeout_cleanup_leaves_direct_cancel_pause_pending() {
        let pool = pool().await;
        let run = "01AAAAAAAAAAAAAAAAAAAAAAAA";
        sqlx::query("INSERT INTO native_run_owners (run_id, owner) VALUES (?, 'direct')")
            .bind(run)
            .execute(&pool)
            .await
            .unwrap();
        cancel(
            &pool,
            run,
            json!([{"event":"app/cancel","timeout":"1h"}]),
            json!({"name":"app/start","data":{}}),
        )
        .await;

        let due = now_ms() + 2 * 60 * 60 * 1000;
        settle_due_pauses(&pool, due, due).await.unwrap();
        let state: String = sqlx::query_scalar(
            "SELECT state FROM native_pauses WHERE run_id = ? AND step_id = 'cancel:0'",
        )
        .bind(run)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(state, "pending");
    }

    #[tokio::test]
    async fn expired_cancel_pauses_are_removed() {
        let pool = pool().await;
        cancel(
            &pool,
            "01AAAAAAAAAAAAAAAAAAAAAAAA",
            json!([{"event":"app/cancel"}]),
            json!({"name":"app/start","data":{}}),
        )
        .await;
        sqlx::query("UPDATE native_pauses SET expires_at_ms = ?")
            .bind(now_ms() - 1)
            .execute(&pool)
            .await
            .unwrap();
        let config = ScheduleStoreConfig {
            address: "127.0.0.1:1".parse().unwrap(),
            username: None,
            password: String::new(),
            uri: None,
        };
        let mut resumer = Resumer::new(pool.clone(), config);
        resumer.settle_due().await.unwrap();
        let left: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM native_pauses")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(left, 0);
    }

    #[tokio::test]
    async fn create_is_idempotent_and_keeps_the_first_expiry() {
        let pool = pool().await;
        let first = create(&pool, &pause("r", None, 1_000_000)).await.unwrap();
        let second = create(&pool, &pause("r", None, 2_000_000)).await.unwrap();
        assert_eq!((first, second), (1_000_000, 1_000_000));
    }

    async fn signalled(pool: &SqlitePool, signal: &str, data: Option<&str>) -> Option<String> {
        let raw = data.map(|data| serde_json::value::RawValue::from_string(data.into()).unwrap());
        resume_signal(pool, signal, raw.as_deref(), now_ms())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn signal_resumes_the_pending_pause_with_go_signal_step_return() {
        let pool = pool().await;
        let later = now_ms() + 60_000;
        let written = create_signal(&pool, &signal_pause("r1", "wait", "approve", later), false)
            .await
            .unwrap();
        assert_eq!(written, SignalWrite::Written(later));
        assert_eq!(signalled(&pool, "other", None).await, None);
        assert_eq!(
            signalled(&pool, "approve", Some(r#"{"n": 5}"#)).await,
            Some("r1".into())
        );
        let (settled, data) = state(&pool, "r1").await;
        assert_eq!(settled, "consumed");
        assert_eq!(
            serde_json::from_str::<Value>(&data.unwrap()).unwrap(),
            json!({"data": {"signal": "approve", "data": {"n": 5}}})
        );
        // Consumed: nothing waits any more, and the signal is free again.
        assert_eq!(signalled(&pool, "approve", None).await, None);
        assert_eq!(
            create_signal(&pool, &signal_pause("r2", "wait", "approve", later), false)
                .await
                .unwrap(),
            SignalWrite::Written(later)
        );
        // A signal without data resumes with null data (Go: nil RawMessage).
        assert_eq!(signalled(&pool, "approve", None).await, Some("r2".into()));
        assert_eq!(
            state(&pool, "r2").await.1.unwrap(),
            r#"{"data":{"signal":"approve","data":null}}"#
        );
    }

    #[tokio::test]
    async fn expired_signal_pause_is_not_resumed() {
        let pool = pool().await;
        create_signal(
            &pool,
            &signal_pause("r1", "wait", "approve", now_ms() - 1),
            false,
        )
        .await
        .unwrap();
        assert_eq!(signalled(&pool, "approve", None).await, None);
        assert_eq!(state(&pool, "r1").await.0, "pending");
    }

    #[tokio::test]
    async fn signal_received_at_expiry_boundary_matches_like_go() {
        let pool = pool().await;
        let expires_at = now_ms();
        create_signal(
            &pool,
            &signal_pause("r-equal", "wait", "approve", expires_at),
            false,
        )
        .await
        .unwrap();
        assert_eq!(
            resume_signal(&pool, "approve", None, expires_at)
                .await
                .unwrap(),
            Some("r-equal".into())
        );
        assert_eq!(state(&pool, "r-equal").await.0, "consumed");
    }

    #[tokio::test]
    async fn signal_conflicts_follow_save_pause() {
        // Go savePause.lua: a second pause for a waited-on signal is a
        // conflict unless it is the same pause again (idempotent retry) or
        // replaces it; a replaced pause can no longer be signalled.
        let pool = pool().await;
        let later = now_ms() + 60_000;
        let wait = |run, replace| {
            let pool = pool.clone();
            async move {
                create_signal(&pool, &signal_pause(run, "wait", "approve", later), replace)
                    .await
                    .unwrap()
            }
        };
        assert_eq!(wait("r1", false).await, SignalWrite::Written(later));
        assert_eq!(wait("r1", false).await, SignalWrite::Written(later));
        assert_eq!(wait("r2", false).await, SignalWrite::Conflict);
        assert!(
            signal_conflicts(&pool, "r2", "wait", "approve")
                .await
                .unwrap()
        );
        assert!(
            !signal_conflicts(&pool, "r1", "wait", "approve")
                .await
                .unwrap()
        );
        assert!(
            signal_conflicts(&pool, "r1", "other-step", "approve")
                .await
                .unwrap()
        );
        assert!(
            !signal_conflicts(&pool, "r2", "wait", "elsewhere")
                .await
                .unwrap()
        );
        // The conflicting wait wrote nothing.
        let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM native_pauses")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(rows, 1);
        assert_eq!(wait("r2", true).await, SignalWrite::Written(later));
        assert_eq!(signalled(&pool, "approve", None).await, Some("r2".into()));
        // The superseded pause is still pending (it ends at its timeout).
        assert_eq!(state(&pool, "r1").await.0, "pending");
    }

    #[tokio::test]
    async fn a_timed_out_signal_pause_frees_its_signal_and_ended_runs_drop_pending_waits() {
        let pool = pool().await;
        let later = now_ms() + 60_000;
        create_signal(&pool, &signal_pause("r1", "wait", "approve", later), false)
            .await
            .unwrap();
        sqlx::query("UPDATE native_pauses SET state = 'timed_out' WHERE run_id = 'r1'")
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(
            create_signal(&pool, &signal_pause("r2", "wait", "approve", later), false)
                .await
                .unwrap(),
            SignalWrite::Written(later)
        );
        let mut connection = pool.acquire().await.unwrap();
        remove_run(&mut connection, "r2", false).await.unwrap();
        drop(connection);
        // The ended run's pending wait is gone; the settled one stays.
        let runs: Vec<String> = sqlx::query_scalar("SELECT run_id FROM native_pauses")
            .fetch_all(&pool)
            .await
            .unwrap();
        assert_eq!(runs, ["r1"]);
        assert_eq!(signalled(&pool, "approve", None).await, None);
    }
}
