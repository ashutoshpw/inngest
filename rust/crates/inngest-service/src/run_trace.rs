//! Persist and read the first real run-trace lifecycle slice.
//!
//! Rows are written only from admitted SDK execution and terminal paths. This
//! is intentionally smaller than the Go tracing pipeline: it records a run
//! root and executed SDK steps, then advances the root with the run terminal.

use base64::Engine as _;
use sha2::{Digest, Sha256};
use sqlx::{Row, SqliteConnection, SqlitePool};
use ulid::Ulid;

pub(crate) const RUN_SCHEDULED: i64 = 100;
pub(crate) const RUN_RUNNING: i64 = 200;
pub(crate) const RUN_COMPLETED: i64 = 300;
pub(crate) const RUN_FAILED: i64 = 400;
pub(crate) const RUN_CANCELLED: i64 = 500;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct RunIdentity {
    pub run_id: String,
    pub account_id: String,
    pub workspace_id: String,
    pub app_id: String,
    pub function_id: String,
}

#[derive(Clone, Debug)]
pub(crate) enum WaitingStep<'a> {
    Sleep {
        sleep_until_ms: i64,
    },
    WaitForEvent {
        event_name: &'a str,
        expression: Option<&'a str>,
        timeout_ms: i64,
    },
    WaitForSignal {
        signal: &'a str,
        timeout_ms: i64,
    },
}

pub(crate) fn trace_id(run_id: &str) -> String {
    let bytes = Ulid::from_string(run_id)
        .expect("retained run IDs are valid ULIDs")
        .to_bytes();
    deterministic_span_config(&bytes).0
}

pub(crate) fn root_span_id(run_id: &str) -> String {
    let bytes = Ulid::from_string(run_id)
        .expect("retained run IDs are valid ULIDs")
        .to_bytes();
    deterministic_span_config(&bytes).1
}

/// Go `event.DeferEventID`: a stable ULID derived from parent run and defer ID.
pub(crate) fn defer_event_id(
    parent_run_id: &str,
    hashed_defer_id: &str,
) -> Result<String, sqlx::Error> {
    let parent = Ulid::from_string(parent_run_id).map_err(|error| {
        sqlx::Error::Protocol(format!("defer parent run ID is not a ULID: {error}"))
    })?;
    if hashed_defer_id.is_empty() || hashed_defer_id.len() > 1024 {
        return Err(sqlx::Error::Protocol("defer hashed ID is invalid".into()));
    }
    let seed = format!("defer-event:{parent_run_id}:{hashed_defer_id}");
    Ok(deterministic_ulid(parent.timestamp_ms(), seed.as_bytes()).to_string())
}

/// A separate deterministic internal identity keeps terminal replays
/// idempotent while leaving the Go-compatible event ID unchanged.
pub(crate) fn defer_internal_event_id(
    parent_run_id: &str,
    hashed_defer_id: &str,
) -> Result<String, sqlx::Error> {
    let parent = Ulid::from_string(parent_run_id).map_err(|error| {
        sqlx::Error::Protocol(format!("defer parent run ID is not a ULID: {error}"))
    })?;
    if hashed_defer_id.is_empty() || hashed_defer_id.len() > 1024 {
        return Err(sqlx::Error::Protocol("defer hashed ID is invalid".into()));
    }
    let seed = format!("defer-internal-event:{parent_run_id}:{hashed_defer_id}");
    Ok(deterministic_ulid(parent.timestamp_ms(), seed.as_bytes()).to_string())
}

pub(crate) fn defer_span_id(parent_run_id: &str, hashed_defer_id: &str) -> String {
    deterministic_span_config(format!("defer-span:{parent_run_id}:{hashed_defer_id}").as_bytes()).1
}

fn deterministic_ulid(timestamp_ms: u64, seed: &[u8]) -> Ulid {
    let digest = Sha256::digest(seed);
    let mut random = [0_u8; 16];
    random[6..].copy_from_slice(&digest[..10]);
    Ulid::from_parts(timestamp_ms, u128::from_be_bytes(random))
}

/// Encode a Go-compatible span identifier for the preview output reader.
/// Including the run ID keeps deterministic span IDs scoped to their run.
pub(crate) fn span_output_id(run_id: &str, trace_id: &str, span_id: &str) -> String {
    // Match Go's cqrs.SpanIdentifier struct field order and its non-omitempty
    // zero tenant UUIDs. The inputs are canonical run/trace/span identifiers,
    // so none can contain JSON string escapes.
    let identifier = format!(
        "{{\"acctID\":\"00000000-0000-0000-0000-000000000000\",\"wsID\":\"00000000-0000-0000-0000-000000000000\",\"appID\":\"00000000-0000-0000-0000-000000000000\",\"fnID\":\"00000000-0000-0000-0000-000000000000\",\"tid\":\"{trace_id}\",\"sid\":\"{span_id}\",\"rid\":\"{run_id}\",\"preview\":true}}"
    );
    base64::engine::general_purpose::STANDARD.encode(identifier)
}

struct TriggerSource {
    event_ids: Vec<String>,
    batch_id: Option<Vec<u8>>,
    cron_schedule: Option<String>,
}

async fn load_trigger_source(
    connection: &mut SqliteConnection,
    run_id: &str,
) -> Result<TriggerSource, sqlx::Error> {
    let run_bytes = Ulid::from_string(run_id)
        .expect("retained run IDs are valid ULIDs")
        .to_bytes();
    let rows = sqlx::query(
        "SELECT event_id, batch_id, cron FROM function_runs
         WHERE run_id = ? ORDER BY event_id",
    )
    .bind(run_bytes.as_slice())
    .fetch_all(&mut *connection)
    .await?;
    let mut event_ids = Vec::new();
    let mut batch_id = None;
    let mut cron_schedule = None;
    for row in rows {
        let event_id: Vec<u8> = row.try_get("event_id")?;
        if let Ok(bytes) = <[u8; 16]>::try_from(event_id.as_slice()) {
            event_ids.push(Ulid::from_bytes(bytes).to_string());
        }
        if batch_id.is_none() {
            batch_id = row.try_get("batch_id")?;
        }
        if cron_schedule.is_none() {
            cron_schedule = row.try_get("cron")?;
        }
    }

    if let Some(batch_bytes) = batch_id.as_deref()
        && let Ok(bytes) = <[u8; 16]>::try_from(batch_bytes)
    {
        let batch_ulid = Ulid::from_bytes(bytes).to_string();
        let raw_event_ids: Option<Vec<u8>> = sqlx::query_scalar(
            "SELECT event_ids FROM event_batches WHERE id = ? ORDER BY started_at LIMIT 1",
        )
        .bind(batch_ulid)
        .fetch_optional(&mut *connection)
        .await?;
        if let Some(raw_event_ids) = raw_event_ids {
            let raw_event_ids = String::from_utf8(raw_event_ids).map_err(|error| {
                sqlx::Error::Decode(Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    error,
                )))
            })?;
            let batch_ids = raw_event_ids
                .split(',')
                .filter_map(|id| Ulid::from_string(id).ok().map(|id| id.to_string()))
                .collect::<Vec<_>>();
            if !batch_ids.is_empty() {
                event_ids = batch_ids;
            }
        }
    }
    Ok(TriggerSource {
        event_ids,
        batch_id,
        cron_schedule,
    })
}

/// Idempotently persist the root when an admitted run starts its first SDK
/// request. Both times come from the retained schedule and service clock.
pub(crate) async fn start_run(
    db: &SqlitePool,
    identity: &RunIdentity,
    queued_at_ms: i64,
    started_at_ms: i64,
) -> Result<(), sqlx::Error> {
    start_run_with_debug(db, identity, None, None, queued_at_ms, started_at_ms).await
}

/// Idempotently persist a run root with optional debugger correlation IDs.
/// These facts come only from the validated retained schedule source.
pub(crate) async fn start_run_with_debug(
    db: &SqlitePool,
    identity: &RunIdentity,
    debug_session_id: Option<&str>,
    debug_run_id: Option<&str>,
    queued_at_ms: i64,
    started_at_ms: i64,
) -> Result<(), sqlx::Error> {
    start_run_with_deferred_parent(
        db,
        identity,
        debug_session_id,
        debug_run_id,
        None,
        queued_at_ms,
        started_at_ms,
    )
    .await
}

/// Start the trace root from a validated retained schedule source. Deferred
/// events carry their parent relationship in `_inngest`; keeping this path
/// source-bound prevents unrelated event data from manufacturing linkage.
pub(crate) async fn start_run_from_source(
    db: &SqlitePool,
    identity: &RunIdentity,
    source: &native_step_state::schedule::ScheduleSource,
    queued_at_ms: i64,
    started_at_ms: i64,
) -> Result<(), sqlx::Error> {
    source
        .to_bytes()
        .map_err(|_| deferred_trace_source_error())?;
    let source_identity = source.identity();
    if source_identity.run_id != identity.run_id
        || source_identity.account_id != identity.account_id
        || source_identity.env_id != identity.workspace_id
        || source_identity.app_id != identity.app_id
        || source_identity.function_id != identity.function_id
    {
        return Err(deferred_trace_source_error());
    }
    let deferred_parent = deferred_parent_from_source(source)?;
    start_run_with_deferred_parent(
        db,
        identity,
        source.debug_session_id(),
        source.debug_run_id(),
        deferred_parent,
        queued_at_ms,
        started_at_ms,
    )
    .await
}

/// Test-only entry for the inactive V2/V4 worker path. It reads the validated
/// versioned source directly and preserves its deferred parent linkage without
/// converting it into the legacy source codec.
#[cfg(test)]
pub(crate) async fn start_run_from_versioned_source(
    db: &SqlitePool,
    identity: &RunIdentity,
    source: &native_step_state::schedule::VersionedScheduleSource,
    queued_at_ms: i64,
    started_at_ms: i64,
) -> Result<(), sqlx::Error> {
    source
        .to_bytes()
        .map_err(|_| deferred_trace_source_error())?;
    let source_identity = source.identity();
    if source_identity.run_id != identity.run_id
        || source_identity.account_id != identity.account_id
        || source_identity.env_id != identity.workspace_id
        || source_identity.app_id != identity.app_id
        || source_identity.function_id != identity.function_id
    {
        return Err(deferred_trace_source_error());
    }
    let deferred_parent = deferred_parent_from_versioned_source(source)?;
    start_run_with_deferred_parent(
        db,
        identity,
        None,
        None,
        deferred_parent,
        queued_at_ms,
        started_at_ms,
    )
    .await
}

async fn start_run_with_deferred_parent(
    db: &SqlitePool,
    identity: &RunIdentity,
    debug_session_id: Option<&str>,
    debug_run_id: Option<&str>,
    deferred_parent: Option<DeferredTraceParent>,
    queued_at_ms: i64,
    started_at_ms: i64,
) -> Result<(), sqlx::Error> {
    let mut tx = db.begin().await?;
    ensure_run_root_in(
        &mut tx,
        identity,
        debug_session_id,
        debug_run_id,
        deferred_parent.as_ref(),
        queued_at_ms,
        started_at_ms,
    )
    .await?;
    let trace_id = trace_id(&identity.run_id);
    let root_span_id = root_span_id(&identity.run_id);
    let started_at = sqlite_timestamp(started_at_ms);
    sqlx::query(
        "UPDATE trace_runs SET status = ?, started_at = ?
         WHERE run_id = ? AND status = ?",
    )
    .bind(RUN_RUNNING)
    .bind(started_at_ms)
    .bind(&identity.run_id)
    .bind(RUN_SCHEDULED)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "UPDATE spans
         SET start_time = ?, end_time = ?, status = 'Running',
             attributes = json_set(attributes, '$.dynamic.status', 'Running', '$.started_at', ?)
         WHERE trace_id = ? AND span_id = ? AND run_id = ? AND status = 'Queued'",
    )
    .bind(&started_at)
    .bind(&started_at)
    .bind(started_at_ms)
    .bind(&trace_id)
    .bind(&root_span_id)
    .bind(&identity.run_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct DeferredTraceParent {
    run_ids: Vec<String>,
    function_slug: String,
}

fn deferred_parent_from_source(
    source: &native_step_state::schedule::ScheduleSource,
) -> Result<Option<DeferredTraceParent>, sqlx::Error> {
    let mut run_ids = Vec::new();
    let mut function_slug = None;
    if let Some(internal) = source.internal() {
        let event = source.event().map_err(|_| deferred_trace_source_error())?;
        if let Some((run_id, slug)) = deferred_parent_member(source, &event, &internal.provenance)?
        {
            run_ids.push(run_id);
            function_slug = Some(slug);
        }
    } else if let Some(batch) = source.internal_batch() {
        let schedule_batch = batch
            .schedule
            .batch
            .as_ref()
            .ok_or_else(deferred_trace_source_error)?;
        let mut events = vec![batch.schedule.event.clone()];
        events.extend(
            schedule_batch
                .events
                .iter()
                .map(|event| event.event.clone()),
        );
        if events.len() != batch.members.len() {
            return Err(deferred_trace_source_error());
        }
        for (event, member) in events.iter().zip(&batch.members) {
            match (&member.event_json, &member.provenance) {
                (Some(event_json), Some(provenance)) => {
                    let exact = crate::internal_source::terminal_event(event_json)
                        .map_err(|_| deferred_trace_source_error())?;
                    if exact.id != event.id || exact.name != event.name {
                        return Err(deferred_trace_source_error());
                    }
                    if let Some((run_id, slug)) =
                        deferred_parent_member(source, &exact, provenance)?
                    {
                        run_ids.push(run_id);
                        function_slug = Some(slug);
                    }
                }
                (None, None) => {}
                _ => return Err(deferred_trace_source_error()),
            }
        }
    }
    let Some(function_slug) = function_slug else {
        return Ok(None);
    };
    Ok(Some(DeferredTraceParent {
        run_ids,
        function_slug,
    }))
}

#[cfg(test)]
fn deferred_parent_from_versioned_source(
    source: &native_step_state::schedule::VersionedScheduleSource,
) -> Result<Option<DeferredTraceParent>, sqlx::Error> {
    let bytes = source
        .to_bytes()
        .map_err(|_| deferred_trace_source_error())?;
    let value: serde_json::Value =
        serde_json::from_slice(&bytes).map_err(|_| deferred_trace_source_error())?;
    let version = value
        .get("v")
        .and_then(serde_json::Value::as_u64)
        .ok_or_else(deferred_trace_source_error)?;
    let members = match version {
        2 => vec![(
            value
                .get("event_json")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(deferred_trace_source_error)?,
            value
                .pointer("/provenance/parent_run_id")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(deferred_trace_source_error)?,
        )],
        4 => {
            let members = value
                .get("members")
                .and_then(serde_json::Value::as_array)
                .ok_or_else(deferred_trace_source_error)?;
            let mut retained = Vec::new();
            for member in members {
                match (
                    member.get("event_json").and_then(serde_json::Value::as_str),
                    member
                        .pointer("/provenance/parent_run_id")
                        .and_then(serde_json::Value::as_str),
                ) {
                    (None, None) => {}
                    (Some(event_json), Some(parent_run_id)) => {
                        retained.push((event_json, parent_run_id));
                    }
                    _ => return Err(deferred_trace_source_error()),
                }
            }
            retained
        }
        _ => return Err(deferred_trace_source_error()),
    };

    let mut run_ids = Vec::new();
    let mut function_slug = None;
    for (event_json, provenance_parent_run_id) in members {
        let event = crate::internal_source::terminal_event(event_json)
            .map_err(|_| deferred_trace_source_error())?;
        if let Some((run_id, slug)) = deferred_parent_member_for_run(
            &source.identity().run_id,
            &event,
            provenance_parent_run_id,
        )? {
            run_ids.push(run_id);
            function_slug = Some(slug);
        }
    }
    let Some(function_slug) = function_slug else {
        return Ok(None);
    };
    Ok(Some(DeferredTraceParent {
        run_ids,
        function_slug,
    }))
}

fn deferred_parent_member(
    source: &native_step_state::schedule::ScheduleSource,
    event: &native_step_state::schedule::ScheduleEvent,
    provenance: &native_step_state::terminal::TerminalProvenanceV1,
) -> Result<Option<(String, String)>, sqlx::Error> {
    deferred_parent_member_for_run(&source.identity().run_id, event, &provenance.parent_run_id)
}

fn deferred_parent_member_for_run(
    source_run_id: &str,
    event: &native_step_state::schedule::ScheduleEvent,
    provenance_parent_run_id: &str,
) -> Result<Option<(String, String)>, sqlx::Error> {
    if event.name != "inngest/deferred.schedule" {
        return Ok(None);
    }
    let data = event
        .data
        .as_object()
        .ok_or_else(deferred_trace_source_error)?;
    let metadata = data
        .get("_inngest")
        .and_then(serde_json::Value::as_object)
        .ok_or_else(deferred_trace_source_error)?;
    let metadata_parent_run_id = metadata
        .get("parent_run_id")
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty() && value.len() <= 26)
        .ok_or_else(deferred_trace_source_error)?;
    let parent_run_id = Ulid::from_string(provenance_parent_run_id)
        .map_err(|_| deferred_trace_source_error())?
        .to_string();
    if parent_run_id == source_run_id
        || metadata_parent_run_id != parent_run_id
        || provenance_parent_run_id != parent_run_id
    {
        return Err(deferred_trace_source_error());
    }
    let function_slug = metadata
        .get("parent_fn_slug")
        .and_then(serde_json::Value::as_str)
        .filter(|value| !value.is_empty() && value.len() <= 1024)
        .ok_or_else(deferred_trace_source_error)?
        .to_owned();
    Ok(Some((parent_run_id, function_slug)))
}

fn deferred_trace_source_error() -> sqlx::Error {
    sqlx::Error::Protocol("retained deferred schedule metadata is invalid".into())
}

/// Return a retryable direct run to queued status when no Connect worker can
/// accept its request. The retained queue item remains authoritative; this
/// only corrects trace readback until a later dispatch actually starts.
pub(crate) async fn mark_run_queued(
    db: &SqlitePool,
    identity: &RunIdentity,
) -> Result<(), sqlx::Error> {
    let mut tx = db.begin().await?;
    let trace_id = trace_id(&identity.run_id);
    let root_span_id = root_span_id(&identity.run_id);
    sqlx::query("UPDATE trace_runs SET status = ? WHERE run_id = ? AND status = ?")
        .bind(RUN_SCHEDULED)
        .bind(&identity.run_id)
        .bind(RUN_RUNNING)
        .execute(&mut *tx)
        .await?;
    sqlx::query(
        "UPDATE spans
         SET status = 'Queued', attributes = json_set(attributes, '$.dynamic.status', 'Queued')
         WHERE trace_id = ? AND span_id = ? AND run_id = ? AND status = 'Running'",
    )
    .bind(&trace_id)
    .bind(&root_span_id)
    .bind(&identity.run_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await
}

/// A pre-start cancellation still needs the canonical run root for event and
/// trace readback. Its root covers the queued interval without claiming a
/// function start or creating an SDK-attempt child span. Existing rows are
/// checked against the retained run identity and terminal receipt before a
/// replay is accepted.
pub(crate) async fn ensure_cancelled_run_trace_in(
    tx: &mut SqliteConnection,
    identity: &RunIdentity,
    queued_at_ms: i64,
    cancelled_at_ms: i64,
    output: Option<&[u8]>,
) -> Result<bool, sqlx::Error> {
    let trace = trace_id(&identity.run_id);
    let root = root_span_id(&identity.run_id);
    let trace_run = sqlx::query(
        "SELECT account_id, workspace_id, app_id, function_id, trace_id,
                status, output
         FROM trace_runs WHERE run_id = ?",
    )
    .bind(&identity.run_id)
    .fetch_optional(&mut *tx)
    .await?;
    if let Some(row) = &trace_run {
        let account_id: String = row.try_get("account_id")?;
        let workspace_id: String = row.try_get("workspace_id")?;
        let app_id: String = row.try_get("app_id")?;
        let function_id: String = row.try_get("function_id")?;
        let trace_id_bytes: Vec<u8> = row.try_get("trace_id")?;
        let status: i64 = row.try_get("status")?;
        let stored_output: Option<Vec<u8>> = row.try_get("output")?;
        if account_id != identity.account_id
            || workspace_id != identity.workspace_id
            || app_id != identity.app_id
            || function_id != identity.function_id
            || trace_id_bytes != trace.as_bytes()
            || status != RUN_CANCELLED
            || stored_output.as_deref() != output
        {
            return Err(cancelled_trace_conflict());
        }
    }
    let root_rows = sqlx::query(
        "SELECT span_id, trace_id, parent_span_id, name, dynamic_span_id,
                account_id, app_id, function_id, run_id, env_id, status, output
         FROM spans
         WHERE (trace_id = ? AND span_id = ?) OR (run_id = ? AND span_id = ?)",
    )
    .bind(&trace)
    .bind(&root)
    .bind(&identity.run_id)
    .bind(&root)
    .fetch_all(&mut *tx)
    .await?;
    if root_rows.len() > 1 {
        return Err(cancelled_trace_conflict());
    }
    if let Some(row) = root_rows.first() {
        let span_id: String = row.try_get("span_id")?;
        let trace_id_value: String = row.try_get("trace_id")?;
        let parent_span_id: Option<String> = row.try_get("parent_span_id")?;
        let name: String = row.try_get("name")?;
        let dynamic_span_id: Option<String> = row.try_get("dynamic_span_id")?;
        let account_id: String = row.try_get("account_id")?;
        let app_id: String = row.try_get("app_id")?;
        let function_id: String = row.try_get("function_id")?;
        let run_id: String = row.try_get("run_id")?;
        let env_id: String = row.try_get("env_id")?;
        let status: Option<String> = row.try_get("status")?;
        let stored_output: Option<Vec<u8>> = row.try_get("output")?;
        if span_id != root
            || trace_id_value != trace
            || parent_span_id.is_some()
            || name != "executor.run"
            || dynamic_span_id.as_deref() != Some(root.as_str())
            || account_id != identity.account_id
            || app_id != identity.app_id
            || function_id != identity.function_id
            || run_id != identity.run_id
            || env_id != identity.workspace_id
            || status.as_deref() != Some("Cancelled")
            || stored_output.as_deref() != output
        {
            return Err(cancelled_trace_conflict());
        }
    }
    if trace_run.is_some() && !root_rows.is_empty() {
        return Ok(false);
    }
    let trigger_source = load_trigger_source(tx, &identity.run_id).await?;
    let trigger_ids = trigger_source.event_ids.join(",");
    let start_time = sqlite_timestamp(queued_at_ms);
    let end_time = sqlite_timestamp(cancelled_at_ms);
    let mut attributes = serde_json::json!({
        "dynamic.status": "Cancelled",
        "run.id": identity.run_id,
        "function.id": identity.function_id,
        "app.id": identity.app_id,
        "account.id": identity.account_id,
        "env.id": identity.workspace_id,
        "queued_at": queued_at_ms,
        "ended_at": cancelled_at_ms
    });
    if output.is_some() {
        attributes["output.id"] = span_output_id(&identity.run_id, &trace, &root).into();
    }
    sqlx::query(
        "INSERT INTO trace_runs
         (run_id, account_id, workspace_id, app_id, function_id, trace_id,
          queued_at, started_at, ended_at, status, source_id, trigger_ids,
          output, is_debounce, batch_id, cron_schedule, has_ai)
         VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, ?, '', ?, ?, 0, ?, ?, 0)
         ON CONFLICT(run_id) DO NOTHING",
    )
    .bind(&identity.run_id)
    .bind(&identity.account_id)
    .bind(&identity.workspace_id)
    .bind(&identity.app_id)
    .bind(&identity.function_id)
    .bind(trace.as_bytes())
    .bind(queued_at_ms)
    .bind(cancelled_at_ms)
    .bind(RUN_CANCELLED)
    .bind(trigger_ids.as_bytes())
    .bind(output)
    .bind(trigger_source.batch_id)
    .bind(trigger_source.cron_schedule)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO spans
         (span_id, trace_id, parent_span_id, name, start_time, end_time,
          attributes, links, dynamic_span_id, account_id, app_id, function_id,
          run_id, env_id, output, status, input, event_ids)
         VALUES (?, ?, NULL, 'executor.run', ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, 'Cancelled', NULL, NULL)
         ON CONFLICT(trace_id, span_id) DO NOTHING",
    )
    .bind(&root)
    .bind(&trace)
    .bind(&start_time)
    .bind(&end_time)
    .bind(attributes.to_string())
    .bind(&root)
    .bind(&identity.account_id)
    .bind(&identity.app_id)
    .bind(&identity.function_id)
    .bind(&identity.run_id)
    .bind(&identity.workspace_id)
    .bind(output)
    .execute(&mut *tx)
    .await?;
    Ok(true)
}

fn cancelled_trace_conflict() -> sqlx::Error {
    sqlx::Error::Protocol(
        "existing cancelled trace conflicts with canonical run identity or terminal data".into(),
    )
}

async fn ensure_run_root_in(
    tx: &mut SqliteConnection,
    identity: &RunIdentity,
    debug_session_id: Option<&str>,
    debug_run_id: Option<&str>,
    deferred_parent: Option<&DeferredTraceParent>,
    queued_at_ms: i64,
    started_at_ms: i64,
) -> Result<(), sqlx::Error> {
    let trace_id = trace_id(&identity.run_id);
    let root_span_id = root_span_id(&identity.run_id);
    let timestamp = sqlite_timestamp(started_at_ms);
    let mut root_attributes = serde_json::json!({
        "dynamic.status": "Running",
        "run.id": identity.run_id,
        "function.id": identity.function_id,
        "app.id": identity.app_id,
        "account.id": identity.account_id,
        "env.id": identity.workspace_id,
        "queued_at": queued_at_ms,
        "started_at": started_at_ms
    });
    if let Some(debug_session_id) = debug_session_id {
        root_attributes["debug.session.id"] = debug_session_id.into();
    }
    if let Some(debug_run_id) = debug_run_id {
        root_attributes["debug.run.id"] = debug_run_id.into();
    }
    if let Some(deferred_parent) = deferred_parent {
        root_attributes["defer.parent_run_ids"] = serde_json::json!(deferred_parent.run_ids);
        root_attributes["defer.parent_fn_slug"] = deferred_parent.function_slug.clone().into();
    }

    let trigger_source = load_trigger_source(tx, &identity.run_id).await?;
    let trigger_ids = trigger_source.event_ids.join(",");
    sqlx::query(
        "INSERT INTO trace_runs
         (run_id, account_id, workspace_id, app_id, function_id, trace_id,
          queued_at, started_at, ended_at, status, source_id, trigger_ids,
          output, is_debounce, batch_id, cron_schedule, has_ai)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?, '', ?, NULL, 0, ?, ?, 0)
         ON CONFLICT(run_id) DO NOTHING",
    )
    .bind(&identity.run_id)
    .bind(&identity.account_id)
    .bind(&identity.workspace_id)
    .bind(&identity.app_id)
    .bind(&identity.function_id)
    .bind(trace_id.as_bytes())
    .bind(queued_at_ms)
    .bind(started_at_ms)
    .bind(RUN_RUNNING)
    .bind(trigger_ids.as_bytes())
    .bind(trigger_source.batch_id)
    .bind(trigger_source.cron_schedule)
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        "INSERT INTO spans
         (span_id, trace_id, parent_span_id, name, start_time, end_time,
          attributes, links, dynamic_span_id, account_id, app_id, function_id,
          run_id, env_id, output, debug_run_id, debug_session_id, status, input,
          event_ids, is_deferred)
         VALUES (?, ?, NULL, 'executor.run', ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, NULL, ?, ?, 'Running', NULL, NULL, ?)
         ON CONFLICT(trace_id, span_id) DO NOTHING",
    )
    .bind(&root_span_id)
    .bind(&trace_id)
    .bind(&timestamp)
    .bind(&timestamp)
    .bind(root_attributes.to_string())
    .bind(&root_span_id)
    .bind(&identity.account_id)
    .bind(&identity.app_id)
    .bind(&identity.function_id)
    .bind(&identity.run_id)
    .bind(&identity.workspace_id)
    .bind(debug_run_id)
    .bind(debug_session_id)
    .bind(i64::from(deferred_parent.is_some()))
    .execute(&mut *tx)
    .await?;
    let existing_root = sqlx::query(
        "SELECT debug_run_id, debug_session_id, attributes, is_deferred
         FROM spans WHERE trace_id = ? AND span_id = ?",
    )
    .bind(&trace_id)
    .bind(&root_span_id)
    .fetch_one(&mut *tx)
    .await?;
    let stored_debug_run_id: Option<String> = existing_root.try_get("debug_run_id")?;
    let stored_debug_session_id: Option<String> = existing_root.try_get("debug_session_id")?;
    let stored_attributes: String = existing_root.try_get("attributes")?;
    let stored_attributes: serde_json::Value = serde_json::from_str(&stored_attributes)
        .map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
    let attribute_debug_run_id = optional_debug_attribute(&stored_attributes, "debug.run.id")?;
    let attribute_debug_session_id =
        optional_debug_attribute(&stored_attributes, "debug.session.id")?;
    let attribute_deferred_parent = deferred_parent_from_attributes(&stored_attributes)?;
    let stored_is_deferred: i64 = existing_root.try_get("is_deferred")?;
    if stored_debug_run_id.as_deref() != debug_run_id
        || stored_debug_session_id.as_deref() != debug_session_id
        || attribute_debug_run_id.as_deref() != debug_run_id
        || attribute_debug_session_id.as_deref() != debug_session_id
        || attribute_deferred_parent != deferred_parent.cloned()
        || stored_is_deferred != i64::from(deferred_parent.is_some())
    {
        return Err(run_root_debug_conflict());
    }
    Ok(())
}

fn deferred_parent_from_attributes(
    attributes: &serde_json::Value,
) -> Result<Option<DeferredTraceParent>, sqlx::Error> {
    let run_ids = attributes.get("defer.parent_run_ids");
    let function_slug = attributes.get("defer.parent_fn_slug");
    match (run_ids, function_slug) {
        (None, None) => Ok(None),
        (Some(run_ids), Some(function_slug)) => {
            let run_ids = run_ids
                .as_array()
                .filter(|ids| !ids.is_empty())
                .and_then(|ids| {
                    ids.iter()
                        .map(|id| {
                            let id = id.as_str()?;
                            let parsed = Ulid::from_string(id).ok()?;
                            (parsed.to_string() == id).then(|| id.to_owned())
                        })
                        .collect::<Option<Vec<_>>>()
                })
                .ok_or_else(deferred_trace_source_error)?;
            let function_slug = function_slug
                .as_str()
                .filter(|slug| !slug.is_empty() && slug.len() <= 1024)
                .ok_or_else(deferred_trace_source_error)?
                .to_owned();
            Ok(Some(DeferredTraceParent {
                run_ids,
                function_slug,
            }))
        }
        _ => Err(deferred_trace_source_error()),
    }
}

fn optional_debug_attribute(
    attributes: &serde_json::Value,
    key: &str,
) -> Result<Option<String>, sqlx::Error> {
    match attributes.get(key) {
        None => Ok(None),
        Some(serde_json::Value::String(value)) => Ok(Some(value.clone())),
        Some(_) => Err(run_root_debug_conflict()),
    }
}

fn run_root_debug_conflict() -> sqlx::Error {
    sqlx::Error::Protocol("run root debug metadata conflicts with retained schedule source".into())
}

/// Record only a real StepRun response. Planned, sleeping, waiting, and
/// synthetic timeout steps do not create an executed-step span here.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn record_step(
    db: &SqlitePool,
    identity: &RunIdentity,
    step_id: &str,
    step_name: &str,
    attempt: u32,
    started_at_ms: i64,
    ended_at_ms: i64,
    output: Option<&str>,
) -> Result<(), sqlx::Error> {
    let trace_id = trace_id(&identity.run_id);
    let root_span_id = root_span_id(&identity.run_id);
    let span_id = step_span_id(step_id, 0, false);
    let output_id = output.map(|_| span_output_id(&identity.run_id, &trace_id, &span_id));
    let start_time = sqlite_timestamp(started_at_ms);
    let end_time = sqlite_timestamp(ended_at_ms);
    let attributes = serde_json::json!({
        "dynamic.status": "Queued",
        "run.id": identity.run_id,
        "function.id": identity.function_id,
        "app.id": identity.app_id,
        "account.id": identity.account_id,
        "env.id": identity.workspace_id,
        "step.id": step_id,
        "step.name": step_name,
        "step.op": "StepRun",
        "step.attempt": attempt,
        "started_at": started_at_ms,
        "ended_at": ended_at_ms,
        "output.id": output_id
    })
    .to_string();

    sqlx::query(
        "INSERT INTO spans
         (span_id, trace_id, parent_span_id, name, start_time, end_time,
          attributes, links, dynamic_span_id, account_id, app_id, function_id,
          run_id, env_id, output, status, input, event_ids)
         VALUES (?, ?, ?, 'executor.step', ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, 'Queued', NULL, NULL)
         ON CONFLICT(trace_id, span_id) DO UPDATE SET
           start_time = excluded.start_time, end_time = excluded.end_time,
           attributes = excluded.attributes, output = excluded.output, status = 'Queued'
         WHERE spans.status = 'Queued'",
    )
    .bind(&span_id)
    .bind(&trace_id)
    .bind(&root_span_id)
    .bind(&start_time)
    .bind(&end_time)
    .bind(attributes)
    .bind(&span_id)
    .bind(&identity.account_id)
    .bind(&identity.app_id)
    .bind(&identity.function_id)
    .bind(&identity.run_id)
    .bind(&identity.workspace_id)
    .bind(output)
    .execute(db)
    .await?;
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StepErrorStatus {
    Errored,
    Failed,
}

// Every admitted opcode field, including step metadata, comes from an SDK body
// capped at 8 MiB. The receipt serializes selected fields into attributes and
// then serializes that JSON as a string, so reserve a second full body budget;
// the final MiB covers receipt framing and output wrappers (outputs are capped
// at 4 MiB before this JSON-string escaping).
const MAX_TRACE_RECEIPT_PAYLOAD_BYTES: usize = sdk_transport::sdk_http::MAX_SDK_RESPONSE_BODY_SIZE
    + sdk_transport::sdk_http::MAX_SDK_RESPONSE_BODY_SIZE
    + 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct TraceProjectionReceipt {
    #[serde(default = "step_trace_receipt_kind")]
    kind: String,
    receipt_key: String,
    identity: RunIdentity,
    span_id: String,
    trace_id: String,
    parent_span_id: String,
    name: String,
    start_time_ms: i64,
    end_time_ms: i64,
    attributes: String,
    output: Option<String>,
    input: Option<String>,
    status: String,
    #[serde(default)]
    group_id: Option<String>,
    #[serde(default)]
    user_otel_ctx: Option<String>,
}

fn step_trace_receipt_kind() -> String {
    "step".to_owned()
}

impl StepErrorStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Errored => "Errored",
            Self::Failed => "Failed",
        }
    }
}

/// Persist the exact completed StepRun span facts after state acceptance.
/// A retrying adapter can project the receipt without rerunning the SDK.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn enqueue_step_run_trace_receipt(
    db: &SqlitePool,
    identity: &RunIdentity,
    group_id: Option<&str>,
    step_id: &str,
    step_name: &str,
    step_op: &str,
    attempt: u32,
    started_at_ms: i64,
    ended_at_ms: i64,
    output: Option<&str>,
) -> Result<(), sqlx::Error> {
    let output = Some(output.unwrap_or("null"));
    enqueue_trace_receipt(
        db,
        step_trace_receipt(
            identity,
            group_id,
            step_id,
            step_name,
            step_op,
            attempt,
            started_at_ms,
            ended_at_ms,
            "Completed",
            output,
            None,
        ),
        ended_at_ms,
    )
    .await
}

/// Persist a real StepError/StepFailed response with Go's retry or finalized
/// span identity. Replaying a response for the same attempt is idempotent.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn enqueue_step_error_trace_receipt(
    db: &SqlitePool,
    identity: &RunIdentity,
    group_id: Option<&str>,
    step_id: &str,
    step_name: &str,
    step_op: &str,
    attempt: u32,
    started_at_ms: i64,
    ended_at_ms: i64,
    status: StepErrorStatus,
    output: &str,
) -> Result<(), sqlx::Error> {
    enqueue_trace_receipt(
        db,
        step_trace_receipt(
            identity,
            group_id,
            step_id,
            step_name,
            step_op,
            attempt,
            started_at_ms,
            ended_at_ms,
            status.as_str(),
            Some(output),
            None,
        ),
        ended_at_ms,
    )
    .await
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ExecutionAttemptStatus {
    Completed,
    Errored,
    Failed,
}

impl ExecutionAttemptStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "Completed",
            Self::Errored => "Errored",
            Self::Failed => "Failed",
        }
    }
}

/// Exact SDK response facts for one queue attempt. The serialized carrier
/// binds its discovery parent to this run's canonical trace identity.
pub(crate) struct ExecutionAttempt<'a> {
    pub group_id: &'a str,
    pub user_otel_ctx: &'a str,
    pub attempt: u32,
    pub started_at_ms: i64,
    pub ended_at_ms: i64,
    pub status: ExecutionAttemptStatus,
    /// The response output is retained for every request attempt, including
    /// step request failures. Only function-level outputs classify their
    /// execution group as Finalization in the Go trace reader.
    pub output: Option<&'a str>,
    pub is_function_output: bool,
    pub retryable: bool,
    pub response_status_code: Option<u16>,
    pub response_output_size: usize,
}

/// Persist a defer lifecycle fact after its Redis mutation has committed.
/// Add/reject rows are insert-only; abort only changes the original span's
/// status attribute, matching Go's deterministic DeferSpanRef update.
pub(crate) async fn record_defer_fact(
    db: &SqlitePool,
    identity: &RunIdentity,
    fact: &crate::executor::DeferTraceFact,
) -> Result<(), sqlx::Error> {
    if fact.hashed_id.is_empty()
        || fact.hashed_id.len() > 1024
        || fact.fn_slug.len() > 1024
        || fact.userland_id.len() > 1024
    {
        return Err(sqlx::Error::Protocol(
            "defer trace facts are outside their bounds".into(),
        ));
    }
    let trace_id = trace_id(&identity.run_id);
    let root_span_id = root_span_id(&identity.run_id);
    let span_id = defer_span_id(&identity.run_id, &fact.hashed_id);
    if fact.update_status {
        let row = sqlx::query(
            "SELECT parent_span_id, name, account_id, app_id, function_id, run_id, env_id, attributes
             FROM spans WHERE trace_id = ? AND span_id = ?",
        )
        .bind(&trace_id)
        .bind(&span_id)
        .fetch_optional(db)
        .await?;
        let Some(row) = row else {
            // Go's UpdateSpan is best effort and does not create a missing Add span.
            return Ok(());
        };
        validate_defer_span_row(&row, identity, &root_span_id, &fact.hashed_id)?;
        sqlx::query(
            "UPDATE spans
             SET attributes = json_set(attributes, '$.\"defer.status\"', ?)
             WHERE trace_id = ? AND span_id = ? AND name = 'executor.defer'",
        )
        .bind(fact.status.as_str())
        .bind(&trace_id)
        .bind(&span_id)
        .execute(db)
        .await?;
        return Ok(());
    }

    let event_id = defer_event_id(&identity.run_id, &fact.hashed_id)?;
    let attributes = serde_json::json!({
        "dynamic.status": "Completed",
        "run.id": identity.run_id,
        "function.id": identity.function_id,
        "app.id": identity.app_id,
        "account.id": identity.account_id,
        "env.id": identity.workspace_id,
        "defer.hashed_id": fact.hashed_id,
        "defer.userland_id": fact.userland_id,
        "defer.fn_slug": fact.fn_slug,
        "defer.status": fact.status.as_str(),
        "defer.event_id": event_id
    })
    .to_string();
    let timestamp = sqlite_timestamp(fact.occurred_at_ms);
    sqlx::query(
        "INSERT INTO spans
         (span_id, trace_id, parent_span_id, name, start_time, end_time,
          attributes, links, dynamic_span_id, account_id, app_id, function_id,
          run_id, env_id, output, status, input, event_ids)
         VALUES (?, ?, ?, 'executor.defer', ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, NULL,
                 'Completed', NULL, NULL)
         ON CONFLICT(trace_id, span_id) DO NOTHING",
    )
    .bind(&span_id)
    .bind(&trace_id)
    .bind(&root_span_id)
    .bind(&timestamp)
    .bind(&timestamp)
    .bind(attributes)
    .bind(&span_id)
    .bind(&identity.account_id)
    .bind(&identity.app_id)
    .bind(&identity.function_id)
    .bind(&identity.run_id)
    .bind(&identity.workspace_id)
    .execute(db)
    .await?;
    let row = sqlx::query(
        "SELECT parent_span_id, name, account_id, app_id, function_id, run_id, env_id, attributes
         FROM spans WHERE trace_id = ? AND span_id = ?",
    )
    .bind(&trace_id)
    .bind(&span_id)
    .fetch_one(db)
    .await?;
    validate_defer_span_row(&row, identity, &root_span_id, &fact.hashed_id)
}

fn validate_defer_span_row(
    row: &sqlx::sqlite::SqliteRow,
    identity: &RunIdentity,
    root_span_id: &str,
    hashed_defer_id: &str,
) -> Result<(), sqlx::Error> {
    let parent_span_id: Option<String> = row.try_get("parent_span_id")?;
    let name: String = row.try_get("name")?;
    let account_id: String = row.try_get("account_id")?;
    let app_id: String = row.try_get("app_id")?;
    let function_id: String = row.try_get("function_id")?;
    let run_id: String = row.try_get("run_id")?;
    let workspace_id: String = row.try_get("env_id")?;
    let raw_attributes: String = row.try_get("attributes")?;
    let attributes: serde_json::Value = serde_json::from_str(&raw_attributes)
        .map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
    if parent_span_id.as_deref() != Some(root_span_id)
        || name != "executor.defer"
        || account_id != identity.account_id
        || app_id != identity.app_id
        || function_id != identity.function_id
        || run_id != identity.run_id
        || workspace_id != identity.workspace_id
        || attributes
            .get("defer.hashed_id")
            .and_then(serde_json::Value::as_str)
            != Some(hashed_defer_id)
    {
        return Err(sqlx::Error::Protocol(
            "existing defer span conflicts with its run identity".into(),
        ));
    }
    Ok(())
}

pub(crate) async fn enqueue_execution_attempt_trace_receipt(
    db: &SqlitePool,
    identity: &RunIdentity,
    attempt: ExecutionAttempt<'_>,
) -> Result<(), sqlx::Error> {
    let created_at_ms = attempt.ended_at_ms;
    enqueue_trace_receipt(
        db,
        execution_attempt_trace_receipt(identity, attempt)?,
        created_at_ms,
    )
    .await
}

fn execution_attempt_trace_receipt(
    identity: &RunIdentity,
    attempt: ExecutionAttempt<'_>,
) -> Result<TraceProjectionReceipt, sqlx::Error> {
    if attempt.group_id.is_empty()
        || attempt.group_id.len() > 256
        || (attempt.is_function_output && attempt.output.is_none())
        || attempt
            .output
            .is_some_and(|output| output.len() > 8 * 1024 * 1024)
    {
        return Err(sqlx::Error::Protocol(
            "execution attempt trace facts are outside their bounds".into(),
        ));
    }
    let trace_id = trace_id(&identity.run_id);
    let parent_span_id = execution_parent_span_id(&identity.run_id, attempt.user_otel_ctx)?;
    let span_id = execution_attempt_span_id(attempt.group_id, attempt.attempt);
    let output_id = attempt
        .output
        .map(|_| span_output_id(&identity.run_id, &trace_id, &span_id));
    let mut attributes = serde_json::json!({
        "dynamic.status": attempt.status.as_str(),
        "run.id": identity.run_id,
        "function.id": identity.function_id,
        "app.id": identity.app_id,
        "account.id": identity.account_id,
        "env.id": identity.workspace_id,
        "group.id": attempt.group_id,
        "step.attempt": attempt.attempt,
        "started_at": attempt.started_at_ms,
        "ended_at": attempt.ended_at_ms,
        "retryable": attempt.retryable,
        "response.status_code": attempt.response_status_code,
        "response.output_size": attempt.response_output_size
    });
    if !attempt.retryable {
        attributes
            .as_object_mut()
            .expect("trace attributes are a JSON object")
            .remove("retryable");
    }
    if let Some(output_id) = output_id {
        let attributes = attributes
            .as_object_mut()
            .expect("trace attributes are a JSON object");
        if attempt.is_function_output {
            attributes.insert(
                "is.function.output".to_owned(),
                serde_json::Value::Bool(true),
            );
        }
        attributes.insert("output.id".to_owned(), serde_json::Value::String(output_id));
    }
    Ok(TraceProjectionReceipt {
        kind: "execution".to_owned(),
        receipt_key: span_id.clone(),
        identity: identity.clone(),
        span_id,
        trace_id,
        parent_span_id,
        name: "executor.execution".to_owned(),
        start_time_ms: attempt.started_at_ms,
        end_time_ms: attempt.ended_at_ms,
        attributes: attributes.to_string(),
        output: attempt.output.map(str::to_owned),
        input: None,
        status: attempt.status.as_str().to_owned(),
        group_id: Some(attempt.group_id.to_owned()),
        user_otel_ctx: Some(attempt.user_otel_ctx.to_owned()),
    })
}

pub(crate) fn execution_attempt_span_id(group_id: &str, attempt: u32) -> String {
    deterministic_span_config(format!("executor.execution:{group_id}:{attempt}").as_bytes()).1
}

/// Preserve the authenticated discovery span while aligning legacy prepared
/// carriers to the canonical trace ID used by `trace_runs`. New schedule
/// witnesses already carry that ID; rebasing keeps older retained witnesses
/// compatible without changing their persisted bytes.
pub(crate) fn canonicalize_execution_trace_carrier(
    run_id: &str,
    carrier: &str,
) -> Result<String, sqlx::Error> {
    let mut carrier: serde_json::Value =
        serde_json::from_str(carrier).map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
    let context = carrier
        .get_mut("ctx")
        .and_then(serde_json::Value::as_object_mut)
        .ok_or_else(|| sqlx::Error::Protocol("execution trace carrier has no ctx".into()))?;
    let span_id = context
        .get("sid")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| sqlx::Error::Protocol("execution trace carrier has no span ID".into()))?;
    let traceparent = context
        .get("traceparent")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| {
            sqlx::Error::Protocol("execution trace carrier has no traceparent".into())
        })?;
    let parts = traceparent.split('-').collect::<Vec<_>>();
    if parts.len() != 4
        || parts[0] != "00"
        || parts[1].len() != 32
        || !parts[1].bytes().all(|byte| byte.is_ascii_hexdigit())
        || parts[1].bytes().all(|byte| byte == b'0')
        || parts[2] != span_id
        || span_id.len() != 16
        || !span_id.bytes().all(|byte| byte.is_ascii_hexdigit())
        || span_id.bytes().all(|byte| byte == b'0')
        || parts[3].len() != 2
        || !parts[3].bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(sqlx::Error::Protocol(
            "execution trace carrier IDs are invalid".into(),
        ));
    }
    let span_id = span_id.to_owned();
    let flags = parts[3].to_owned();
    let canonical_trace_id = trace_id(run_id);
    context.insert(
        "traceparent".to_owned(),
        serde_json::Value::String(format!("00-{canonical_trace_id}-{span_id}-{flags}")),
    );
    serde_json::to_string(&carrier).map_err(|error| sqlx::Error::Encode(Box::new(error)))
}

/// A metadata-free continuation still needs a stable discovery parent. Its
/// group seed keeps independent successful boundaries in separate groups.
pub(crate) fn fallback_execution_trace_carrier(run_id: &str, group_id: &str) -> String {
    let trace_id = trace_id(run_id);
    let span_id =
        deterministic_span_config(format!("executor.step.discovery:{group_id}").as_bytes()).1;
    format!(
        r#"{{"ctx":{{"sid":"{span_id}","traceparent":"00-{trace_id}-{span_id}-01"}},"ts":"0001-01-01T00:00:00Z"}}"#
    )
}

fn execution_parent_span_id(run_id: &str, carrier: &str) -> Result<String, sqlx::Error> {
    let carrier: serde_json::Value =
        serde_json::from_str(carrier).map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
    let context = carrier
        .get("ctx")
        .ok_or_else(|| sqlx::Error::Protocol("execution trace carrier has no ctx".into()))?;
    let span_id = context
        .get("sid")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| sqlx::Error::Protocol("execution trace carrier has no span ID".into()))?;
    let traceparent = context
        .get("traceparent")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| {
            sqlx::Error::Protocol("execution trace carrier has no traceparent".into())
        })?;
    let parts = traceparent.split('-').collect::<Vec<_>>();
    let expected_trace_id = trace_id(run_id);
    if parts.len() != 4
        || parts[0] != "00"
        || parts[1].len() != 32
        || parts[1] != expected_trace_id
        || parts[2] != span_id
        || span_id.len() != 16
        || !span_id.bytes().all(|byte| byte.is_ascii_hexdigit())
        || parts[3].len() != 2
        || !parts[3].bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(sqlx::Error::Protocol(
            "execution trace carrier does not match the canonical run trace".into(),
        ));
    }
    Ok(span_id.to_owned())
}

#[allow(clippy::too_many_arguments)]
fn step_trace_receipt(
    identity: &RunIdentity,
    group_id: Option<&str>,
    step_id: &str,
    step_name: &str,
    step_op: &str,
    attempt: u32,
    started_at_ms: i64,
    ended_at_ms: i64,
    status: &str,
    output: Option<&str>,
    input: Option<&str>,
) -> TraceProjectionReceipt {
    let trace_id = trace_id(&identity.run_id);
    let parent_span_id = root_span_id(&identity.run_id);
    let span_id = match status {
        "Errored" => retry_step_span_id(step_id, attempt),
        _ => step_span_id(step_id, 0, false),
    };
    let output_id = output.map(|_| span_output_id(&identity.run_id, &trace_id, &span_id));
    let mut attributes = serde_json::json!({
        "dynamic.status": status,
        "run.id": identity.run_id,
        "function.id": identity.function_id,
        "app.id": identity.app_id,
        "account.id": identity.account_id,
        "env.id": identity.workspace_id,
        "step.id": step_id,
        "step.name": step_name,
        "step.op": step_op,
        "step.attempt": attempt,
        "started_at": started_at_ms,
        "ended_at": ended_at_ms,
        "output.id": output_id
    });
    if let Some(group_id) = group_id.filter(|group_id| !group_id.is_empty()) {
        attributes
            .as_object_mut()
            .expect("step trace attributes are an object")
            .insert(
                "sys.step.group.id".to_owned(),
                serde_json::Value::String(group_id.to_owned()),
            );
    }
    TraceProjectionReceipt {
        kind: "step".to_owned(),
        receipt_key: span_id.clone(),
        identity: identity.clone(),
        span_id,
        trace_id,
        parent_span_id,
        name: "executor.step".to_owned(),
        start_time_ms: started_at_ms,
        end_time_ms: ended_at_ms,
        attributes: attributes.to_string(),
        output: output.map(str::to_owned),
        input: input.map(str::to_owned),
        status: status.to_owned(),
        group_id: group_id
            .filter(|group_id| !group_id.is_empty())
            .map(str::to_owned),
        user_otel_ctx: None,
    }
}

async fn enqueue_trace_receipt(
    db: &SqlitePool,
    receipt: TraceProjectionReceipt,
    created_at_ms: i64,
) -> Result<(), sqlx::Error> {
    let payload =
        serde_json::to_string(&receipt).map_err(|error| sqlx::Error::Encode(Box::new(error)))?;
    if payload.len() > MAX_TRACE_RECEIPT_PAYLOAD_BYTES {
        return Err(sqlx::Error::Protocol(
            "serialized trace receipt exceeds the accepted SDK response bound".into(),
        ));
    }
    sqlx::query(
        "INSERT INTO native_run_trace_receipts (run_id, receipt_key, payload, created_at_ms)
         VALUES (?, ?, ?, ?)
         ON CONFLICT(run_id, receipt_key) DO UPDATE SET
           payload=excluded.payload, created_at_ms=excluded.created_at_ms
         WHERE native_run_trace_receipts.created_at_ms <= excluded.created_at_ms",
    )
    .bind(&receipt.identity.run_id)
    .bind(&receipt.receipt_key)
    .bind(payload)
    .bind(created_at_ms)
    .execute(db)
    .await?;
    Ok(())
}

/// Project a bounded batch of pending exact span receipts for one run. Each
/// span write and its receipt deletion commit in the same SQLite transaction.
pub(crate) async fn project_pending_trace_receipts(
    db: &SqlitePool,
    run_id: &str,
) -> Result<usize, sqlx::Error> {
    let mut tx = db.begin().await?;
    let mut projected = 0;
    for _ in 0..128 {
        // Keep only one potentially large (up to 17 MiB) receipt in memory at
        // a time while preserving one transaction for span write + receipt ack.
        let Some(row) = sqlx::query(
            "SELECT receipt_key, payload FROM native_run_trace_receipts
             WHERE run_id = ? ORDER BY created_at_ms, receipt_key LIMIT 1",
        )
        .bind(run_id)
        .fetch_optional(&mut *tx)
        .await?
        else {
            break;
        };
        let receipt_key: String = row.try_get("receipt_key")?;
        let payload: String = row.try_get("payload")?;
        let receipt: TraceProjectionReceipt =
            serde_json::from_str(&payload).map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
        validate_trace_receipt(&mut tx, run_id, &receipt_key, &receipt).await?;
        if receipt.kind == "execution" {
            ensure_execution_parent_in(&mut tx, &receipt).await?;
        }
        sqlx::query(
            "INSERT INTO spans
             (span_id, trace_id, parent_span_id, name, start_time, end_time,
              attributes, links, dynamic_span_id, account_id, app_id, function_id,
              run_id, env_id, output, status, input, event_ids)
             VALUES (?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)
             ON CONFLICT(trace_id, span_id) DO UPDATE SET
               parent_span_id=excluded.parent_span_id,
               name=excluded.name,
               start_time=excluded.start_time,
               end_time=excluded.end_time,
               attributes=excluded.attributes,
               dynamic_span_id=excluded.dynamic_span_id,
               account_id=excluded.account_id,
               app_id=excluded.app_id,
               function_id=excluded.function_id,
               run_id=excluded.run_id,
               env_id=excluded.env_id,
               output=excluded.output,
               status=excluded.status
             WHERE spans.status IS NULL OR spans.status IN ('Queued','Waiting','Running','Sleeping','Invoking')
                OR spans.status=excluded.status",
        )
        .bind(&receipt.span_id)
        .bind(&receipt.trace_id)
        .bind(&receipt.parent_span_id)
        .bind(&receipt.name)
        .bind(sqlite_timestamp(receipt.start_time_ms))
        .bind(sqlite_timestamp(receipt.end_time_ms))
        .bind(&receipt.attributes)
        .bind(&receipt.span_id)
        .bind(&receipt.identity.account_id)
        .bind(&receipt.identity.app_id)
        .bind(&receipt.identity.function_id)
        .bind(&receipt.identity.run_id)
        .bind(&receipt.identity.workspace_id)
        .bind(&receipt.output)
        .bind(&receipt.status)
        .bind(receipt.input)
        .execute(&mut *tx)
        .await?;
        sqlx::query(
            "DELETE FROM native_run_trace_receipts
             WHERE run_id = ? AND receipt_key = ? AND payload = ?",
        )
        .bind(run_id)
        .bind(receipt_key)
        .bind(payload)
        .execute(&mut *tx)
        .await?;
        projected += 1;
    }
    tx.commit().await?;
    Ok(projected)
}

async fn validate_trace_receipt(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    row_run_id: &str,
    row_receipt_key: &str,
    receipt: &TraceProjectionReceipt,
) -> Result<(), sqlx::Error> {
    if receipt.identity.run_id != row_run_id || receipt.receipt_key != row_receipt_key {
        return Err(sqlx::Error::Protocol(
            "trace receipt identity or key does not match its stored row".into(),
        ));
    }

    let canonical = sqlx::query(
        "SELECT account_id, workspace_id, app_id, function_id, trace_id
         FROM trace_runs WHERE run_id = ?",
    )
    .bind(row_run_id)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| sqlx::Error::Protocol("trace receipt has no canonical trace run".into()))?;
    let account_id: String = canonical.try_get("account_id")?;
    let workspace_id: String = canonical.try_get("workspace_id")?;
    let app_id: String = canonical.try_get("app_id")?;
    let function_id: String = canonical.try_get("function_id")?;
    let canonical_trace_id: Vec<u8> = canonical.try_get("trace_id")?;
    let run_ulid = Ulid::from_string(row_run_id).map_err(|error| {
        sqlx::Error::Protocol(format!("trace receipt run ID is not a ULID: {error}"))
    })?;
    let (expected_trace_id, expected_root_span_id) =
        deterministic_span_config(&run_ulid.to_bytes());
    let expected_parent_span_id = match receipt.kind.as_str() {
        "step" => expected_root_span_id,
        "execution" => execution_parent_span_id(
            row_run_id,
            receipt.user_otel_ctx.as_deref().ok_or_else(|| {
                sqlx::Error::Protocol("execution trace receipt has no carrier".into())
            })?,
        )?,
        _ => {
            return Err(sqlx::Error::Protocol(
                "trace receipt kind is unsupported".into(),
            ));
        }
    };
    if receipt.identity.account_id != account_id
        || receipt.identity.workspace_id != workspace_id
        || receipt.identity.app_id != app_id
        || receipt.identity.function_id != function_id
        || canonical_trace_id.as_slice() != expected_trace_id.as_bytes()
        || receipt.trace_id != expected_trace_id
        || receipt.parent_span_id != expected_parent_span_id
    {
        return Err(sqlx::Error::Protocol(
            "trace receipt identity does not match its canonical trace run".into(),
        ));
    }

    let attributes: serde_json::Value = serde_json::from_str(&receipt.attributes)
        .map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
    if receipt.kind == "execution" {
        return validate_execution_trace_receipt(receipt, &attributes);
    }
    let step_id = receipt_string_attribute(&attributes, "step.id")?;
    let step_name = receipt_string_attribute(&attributes, "step.name")?;
    let step_op = receipt_string_attribute(&attributes, "step.op")?;
    let attempt = attributes
        .get("step.attempt")
        .and_then(serde_json::Value::as_u64)
        .and_then(|attempt| u32::try_from(attempt).ok())
        .ok_or_else(|| sqlx::Error::Protocol("trace receipt attempt is invalid".into()))?;
    let group_id = receipt.group_id.as_deref();
    if attributes
        .get("sys.step.group.id")
        .and_then(serde_json::Value::as_str)
        != group_id
    {
        return Err(sqlx::Error::Protocol(
            "trace receipt group ID does not match its step attributes".into(),
        ));
    }
    let status_matches_op = matches!(
        (receipt.status.as_str(), step_op),
        ("Completed", "Step" | "StepRun" | "Gateway" | "AIGateway")
            | ("Errored", "StepError" | "Gateway" | "AIGateway")
            | ("Failed", "StepFailed" | "Gateway" | "AIGateway")
    );
    if !status_matches_op {
        return Err(sqlx::Error::Protocol(
            "trace receipt status does not match its step operation".into(),
        ));
    }

    let expected = step_trace_receipt(
        &receipt.identity,
        group_id,
        step_id,
        step_name,
        step_op,
        attempt,
        receipt.start_time_ms,
        receipt.end_time_ms,
        &receipt.status,
        receipt.output.as_deref(),
        receipt.input.as_deref(),
    );
    if receipt != &expected {
        return Err(sqlx::Error::Protocol(
            "trace receipt fields or deterministic span ID are inconsistent".into(),
        ));
    }
    Ok(())
}

fn receipt_string_attribute<'a>(
    attributes: &'a serde_json::Value,
    key: &str,
) -> Result<&'a str, sqlx::Error> {
    attributes
        .get(key)
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| sqlx::Error::Protocol(format!("trace receipt has no {key} attribute")))
}

fn validate_execution_trace_receipt(
    receipt: &TraceProjectionReceipt,
    attributes: &serde_json::Value,
) -> Result<(), sqlx::Error> {
    let group_id = receipt
        .group_id
        .as_deref()
        .ok_or_else(|| sqlx::Error::Protocol("execution trace receipt has no group ID".into()))?;
    let user_otel_ctx = receipt
        .user_otel_ctx
        .as_deref()
        .ok_or_else(|| sqlx::Error::Protocol("execution trace receipt has no carrier".into()))?;
    let attempt = attributes
        .get("step.attempt")
        .and_then(serde_json::Value::as_u64)
        .and_then(|attempt| u32::try_from(attempt).ok())
        .ok_or_else(|| sqlx::Error::Protocol("execution trace attempt is invalid".into()))?;
    let status = match receipt.status.as_str() {
        "Completed" => ExecutionAttemptStatus::Completed,
        "Errored" => ExecutionAttemptStatus::Errored,
        "Failed" => ExecutionAttemptStatus::Failed,
        _ => {
            return Err(sqlx::Error::Protocol(
                "execution trace status is unsupported".into(),
            ));
        }
    };
    let retryable = attributes
        .get("retryable")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let response_status_code = match attributes.get("response.status_code") {
        Some(serde_json::Value::Null) => None,
        Some(value) => Some(
            value
                .as_u64()
                .and_then(|status| u16::try_from(status).ok())
                .ok_or_else(|| {
                    sqlx::Error::Protocol("execution response status is invalid".into())
                })?,
        ),
        None => {
            return Err(sqlx::Error::Protocol(
                "execution trace has no response status attribute".into(),
            ));
        }
    };
    let response_output_size = attributes
        .get("response.output_size")
        .and_then(serde_json::Value::as_u64)
        .and_then(|size| usize::try_from(size).ok())
        .ok_or_else(|| sqlx::Error::Protocol("execution response size is invalid".into()))?;
    let is_function_output = attributes
        .get("is.function.output")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let output = receipt.output.as_deref();
    if let Some(output) = output {
        let output_value: serde_json::Value =
            serde_json::from_str(output).map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
        if !output_value.is_object() {
            return Err(sqlx::Error::Protocol(
                "function output trace payload must be a JSON object".into(),
            ));
        }
    }
    if (is_function_output && output.is_none())
        || output.is_some()
            != attributes
                .get("output.id")
                .and_then(serde_json::Value::as_str)
                .is_some()
        || attributes
            .get("group.id")
            .and_then(serde_json::Value::as_str)
            != Some(group_id)
        || attributes
            .get("started_at")
            .and_then(serde_json::Value::as_i64)
            != Some(receipt.start_time_ms)
        || attributes
            .get("ended_at")
            .and_then(serde_json::Value::as_i64)
            != Some(receipt.end_time_ms)
    {
        return Err(sqlx::Error::Protocol(
            "execution trace attributes do not match the stored response facts".into(),
        ));
    }
    let expected = execution_attempt_trace_receipt(
        &receipt.identity,
        ExecutionAttempt {
            group_id,
            user_otel_ctx,
            attempt,
            started_at_ms: receipt.start_time_ms,
            ended_at_ms: receipt.end_time_ms,
            status,
            output,
            is_function_output,
            retryable,
            response_status_code,
            response_output_size,
        },
    )?;
    if receipt != &expected {
        return Err(sqlx::Error::Protocol(
            "execution trace receipt fields or deterministic span ID are inconsistent".into(),
        ));
    }
    Ok(())
}

async fn ensure_execution_parent_in(
    tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>,
    receipt: &TraceProjectionReceipt,
) -> Result<(), sqlx::Error> {
    let group_id = receipt
        .group_id
        .as_deref()
        .ok_or_else(|| sqlx::Error::Protocol("execution trace receipt has no group ID".into()))?;
    let root_span_id = root_span_id(&receipt.identity.run_id);
    let attributes = serde_json::json!({
        "dynamic.status": "Queued",
        "run.id": receipt.identity.run_id,
        "function.id": receipt.identity.function_id,
        "app.id": receipt.identity.app_id,
        "account.id": receipt.identity.account_id,
        "env.id": receipt.identity.workspace_id,
        "group.id": group_id,
        "queued_at": receipt.start_time_ms,
        "direct.execution.group": true
    })
    .to_string();
    sqlx::query(
        "INSERT INTO spans
         (span_id, trace_id, parent_span_id, name, start_time, end_time,
          attributes, links, dynamic_span_id, account_id, app_id, function_id,
          run_id, env_id, output, status, input, event_ids)
         VALUES (?, ?, ?, 'executor.step.discovery', ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, NULL, 'Queued', NULL, NULL)
         ON CONFLICT(trace_id, span_id) DO NOTHING",
    )
    .bind(&receipt.parent_span_id)
    .bind(&receipt.trace_id)
    .bind(&root_span_id)
    .bind(sqlite_timestamp(receipt.start_time_ms))
    .bind(sqlite_timestamp(receipt.start_time_ms))
    .bind(&attributes)
    .bind(&receipt.parent_span_id)
    .bind(&receipt.identity.account_id)
    .bind(&receipt.identity.app_id)
    .bind(&receipt.identity.function_id)
    .bind(&receipt.identity.run_id)
    .bind(&receipt.identity.workspace_id)
    .execute(&mut **tx)
    .await?;
    let parent = sqlx::query(
        "SELECT parent_span_id, name, account_id, env_id AS workspace_id, app_id, function_id,
                json_extract(attributes, '$.\"group.id\"') AS group_id
         FROM spans WHERE trace_id = ? AND span_id = ?",
    )
    .bind(&receipt.trace_id)
    .bind(&receipt.parent_span_id)
    .fetch_optional(&mut **tx)
    .await?
    .ok_or_else(|| sqlx::Error::Protocol("execution discovery parent was not persisted".into()))?;
    let parent_of_parent: Option<String> = parent.try_get("parent_span_id")?;
    let name: String = parent.try_get("name")?;
    let account_id: String = parent.try_get("account_id")?;
    let workspace_id: String = parent.try_get("workspace_id")?;
    let app_id: String = parent.try_get("app_id")?;
    let function_id: String = parent.try_get("function_id")?;
    let stored_group_id: Option<String> = parent.try_get("group_id")?;
    if parent_of_parent.as_deref() != Some(root_span_id.as_str())
        || name != "executor.step.discovery"
        || account_id != receipt.identity.account_id
        || workspace_id != receipt.identity.workspace_id
        || app_id != receipt.identity.app_id
        || function_id != receipt.identity.function_id
        || stored_group_id.as_deref() != Some(group_id)
    {
        return Err(sqlx::Error::Protocol(
            "execution discovery parent conflicts with its run identity".into(),
        ));
    }
    Ok(())
}

const MAX_TRACE_RECEIPT_RUN_PAGE: usize = 128;

/// Return a bounded, keyset-paged list of runs with pending span receipts.
/// The direct session can sweep these IDs after terminal work has left its
/// normal recovery index, so a failed final projection is retried later.
pub(crate) async fn pending_trace_receipt_run_page(
    db: &SqlitePool,
    after_run_id: Option<&str>,
    limit: usize,
) -> Result<Vec<String>, sqlx::Error> {
    if !(1..=MAX_TRACE_RECEIPT_RUN_PAGE).contains(&limit) {
        return Err(sqlx::Error::Protocol(
            "trace receipt run page is outside its bound".into(),
        ));
    }
    let rows = if let Some(after_run_id) = after_run_id {
        sqlx::query_scalar(
            "SELECT DISTINCT run_id FROM native_run_trace_receipts
             WHERE run_id > ? ORDER BY run_id LIMIT ?",
        )
        .bind(after_run_id)
        .bind(limit as i64)
        .fetch_all(db)
        .await?
    } else {
        sqlx::query_scalar(
            "SELECT DISTINCT run_id FROM native_run_trace_receipts
             ORDER BY run_id LIMIT ?",
        )
        .bind(limit as i64)
        .fetch_all(db)
        .await?
    };
    Ok(rows)
}

/// Persist a real StepError/StepFailed response with Go's retry or finalized
/// span identity. Replaying a response for the same attempt is idempotent.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn record_error_step(
    db: &SqlitePool,
    identity: &RunIdentity,
    step_id: &str,
    step_name: &str,
    step_op: &str,
    attempt: u32,
    started_at_ms: i64,
    ended_at_ms: i64,
    status: StepErrorStatus,
    output: Option<&str>,
) -> Result<(), sqlx::Error> {
    let trace_id = trace_id(&identity.run_id);
    let root_span_id = root_span_id(&identity.run_id);
    let span_id = match status {
        StepErrorStatus::Errored => retry_step_span_id(step_id, attempt),
        StepErrorStatus::Failed => step_span_id(step_id, 0, false),
    };
    let output_id = output.map(|_| span_output_id(&identity.run_id, &trace_id, &span_id));
    let span_status = status.as_str();
    let attributes = serde_json::json!({
        "dynamic.status": span_status,
        "run.id": identity.run_id,
        "function.id": identity.function_id,
        "app.id": identity.app_id,
        "account.id": identity.account_id,
        "env.id": identity.workspace_id,
        "step.id": step_id,
        "step.name": step_name,
        "step.op": step_op,
        "step.attempt": attempt,
        "started_at": started_at_ms,
        "ended_at": ended_at_ms,
        "output.id": output_id
    })
    .to_string();

    sqlx::query(
        "INSERT INTO spans
         (span_id, trace_id, parent_span_id, name, start_time, end_time,
          attributes, links, dynamic_span_id, account_id, app_id, function_id,
          run_id, env_id, output, status, input, event_ids)
         VALUES (?, ?, ?, 'executor.step', ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL)
         ON CONFLICT(trace_id, span_id) DO NOTHING",
    )
    .bind(&span_id)
    .bind(&trace_id)
    .bind(&root_span_id)
    .bind(sqlite_timestamp(started_at_ms))
    .bind(sqlite_timestamp(ended_at_ms))
    .bind(attributes)
    .bind(&span_id)
    .bind(&identity.account_id)
    .bind(&identity.app_id)
    .bind(&identity.function_id)
    .bind(&identity.run_id)
    .bind(&identity.workspace_id)
    .bind(output)
    .bind(span_status)
    .execute(db)
    .await?;
    Ok(())
}

/// Persist a real StepPlanned response before its continuation is applied.
/// Go creates the deterministic step span while handling this opcode, so a
/// cancellation after enqueue still has an honest queued child to read back.
/// A later StepRun response updates this same finalized step identity.
pub(crate) async fn record_step_planned(
    db: &SqlitePool,
    identity: &RunIdentity,
    step_id: &str,
    step_name: &str,
    handled_at_ms: i64,
) -> Result<bool, sqlx::Error> {
    let trace_id = trace_id(&identity.run_id);
    let root_span_id = root_span_id(&identity.run_id);
    let span_id = step_span_id(step_id, 0, false);
    let start_time = sqlite_timestamp(handled_at_ms.saturating_sub(1));
    let end_time = sqlite_timestamp(handled_at_ms);
    let attributes = serde_json::json!({
        "dynamic.status": "Queued",
        "run.id": identity.run_id,
        "function.id": identity.function_id,
        "app.id": identity.app_id,
        "account.id": identity.account_id,
        "env.id": identity.workspace_id,
        "step.id": step_id,
        "step.name": step_name,
        "step.op": "StepPlanned",
        "step.attempt": 0,
        "queued_at": handled_at_ms,
        "scheduled_at": handled_at_ms
    })
    .to_string();

    let result = sqlx::query(
        "INSERT INTO spans
         (span_id, trace_id, parent_span_id, name, start_time, end_time,
          attributes, links, dynamic_span_id, account_id, app_id, function_id,
          run_id, env_id, output, status, input, event_ids)
         VALUES (?, ?, ?, 'executor.step', ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, NULL, 'Queued', NULL, NULL)
         ON CONFLICT(trace_id, span_id) DO NOTHING",
    )
    .bind(&span_id)
    .bind(&trace_id)
    .bind(&root_span_id)
    .bind(start_time)
    .bind(end_time)
    .bind(attributes)
    .bind(&span_id)
    .bind(&identity.account_id)
    .bind(&identity.app_id)
    .bind(&identity.function_id)
    .bind(&identity.run_id)
    .bind(&identity.workspace_id)
    .execute(db)
    .await?;
    Ok(result.rows_affected() == 1)
}

/// A confirmed StepRun is complete. If this update fails, its queued row
/// retains the real response and can be completed from a later saved-state
/// snapshot without repeating SDK work.
pub(crate) async fn finish_step(
    db: &SqlitePool,
    run_id: &str,
    step_id: &str,
    _attempt: u32,
    ended_at_ms: i64,
) -> Result<(), sqlx::Error> {
    let trace_id = trace_id(run_id);
    let span_id = step_span_id(step_id, 0, false);
    update_span_status(
        db,
        &trace_id,
        &span_id,
        "Completed",
        Some(ended_at_ms),
        None,
    )
    .await
}

pub(crate) async fn finish_saved_step_spans(
    db: &SqlitePool,
    run_id: &str,
    saved_step_ids: &[String],
) -> Result<(), sqlx::Error> {
    if saved_step_ids.is_empty() {
        return Ok(());
    }
    let trace_id = trace_id(run_id);
    let mut tx = db.begin().await?;
    let rows = sqlx::query(
        "SELECT span_id, attributes FROM spans WHERE run_id = ? AND trace_id = ?
         AND status = 'Queued' ORDER BY start_time DESC, span_id DESC",
    )
    .bind(run_id)
    .bind(&trace_id)
    .fetch_all(&mut *tx)
    .await?;
    for row in rows {
        let Some(raw): Option<String> = row.try_get("attributes")? else {
            continue;
        };
        let mut attributes: serde_json::Value =
            serde_json::from_str(&raw).map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
        if attributes
            .get("step.op")
            .and_then(serde_json::Value::as_str)
            != Some("StepRun")
        {
            continue;
        }
        let Some(step_id) = attributes
            .get("step.id")
            .and_then(serde_json::Value::as_str)
        else {
            continue;
        };
        if !saved_step_ids.iter().any(|saved| saved == step_id) {
            continue;
        }
        let ended_at_ms = attributes
            .get("ended_at")
            .and_then(serde_json::Value::as_i64)
            .ok_or_else(|| {
                sqlx::Error::Decode(Box::new(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "StepRun trace has no ended_at",
                )))
            })?;
        let span_id: String = row.try_get("span_id")?;
        attributes["dynamic.status"] = "Completed".into();
        sqlx::query(
            "UPDATE spans SET end_time = ?, status = 'Completed', attributes = ?
             WHERE run_id = ? AND trace_id = ? AND span_id = ? AND status = 'Queued'",
        )
        .bind(sqlite_timestamp(ended_at_ms))
        .bind(attributes.to_string())
        .bind(run_id)
        .bind(&trace_id)
        .bind(span_id)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await
}

/// Persist a real sleep/wait returned by the SDK before creating a pause or
/// applying its queue continuation. A failed trace write therefore cannot
/// leave those effects without their durable trace row.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn record_waiting_step(
    db: &SqlitePool,
    identity: &RunIdentity,
    step_id: &str,
    step_name: &str,
    attempt: u32,
    started_at_ms: i64,
    step: WaitingStep<'_>,
) -> Result<(), sqlx::Error> {
    let trace_id = trace_id(&identity.run_id);
    let root_span_id = root_span_id(&identity.run_id);
    let span_id = step_span_id(step_id, attempt, matches!(&step, WaitingStep::Sleep { .. }));
    let start_time = sqlite_timestamp(started_at_ms);
    let (step_op, extra) = match step {
        WaitingStep::Sleep { sleep_until_ms } => (
            "Sleep",
            serde_json::json!({ "step.sleep_until_ms": sleep_until_ms }),
        ),
        WaitingStep::WaitForEvent {
            event_name,
            expression,
            timeout_ms,
        } => (
            "WaitForEvent",
            serde_json::json!({
                "step.event_name": event_name,
                "step.expression": expression,
                "step.timeout_ms": timeout_ms
            }),
        ),
        WaitingStep::WaitForSignal { signal, timeout_ms } => (
            "WaitForSignal",
            serde_json::json!({
                "step.signal": signal,
                "step.timeout_ms": timeout_ms
            }),
        ),
    };
    let mut attributes = serde_json::json!({
        "dynamic.status": "Queued",
        "run.id": identity.run_id,
        "function.id": identity.function_id,
        "app.id": identity.app_id,
        "account.id": identity.account_id,
        "env.id": identity.workspace_id,
        "step.id": step_id,
        "step.name": step_name,
        "step.op": step_op,
        "step.attempt": attempt,
        "started_at": started_at_ms
    });
    if let (Some(base), Some(additions)) = (attributes.as_object_mut(), extra.as_object()) {
        base.extend(additions.clone());
    }

    sqlx::query(
        "INSERT INTO spans
         (span_id, trace_id, parent_span_id, name, start_time, end_time,
          attributes, links, dynamic_span_id, account_id, app_id, function_id,
          run_id, env_id, output, status, input, event_ids)
         VALUES (?, ?, ?, 'executor.step', ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, NULL, 'Queued', NULL, NULL)
         ON CONFLICT(trace_id, span_id) DO NOTHING",
    )
    .bind(&span_id)
    .bind(&trace_id)
    .bind(&root_span_id)
    .bind(&start_time)
    .bind(&start_time)
    .bind(attributes.to_string())
    .bind(&span_id)
    .bind(&identity.account_id)
    .bind(&identity.app_id)
    .bind(&identity.function_id)
    .bind(&identity.run_id)
    .bind(&identity.workspace_id)
    .execute(db)
    .await?;
    Ok(())
}

/// Persist an invoke span in the same SQL transaction as its accepted
/// publication. The invoked event and child schedule are durable before the
/// direct event consumer can observe a function.finished receipt.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn record_invoke_waiting_in(
    connection: &mut SqliteConnection,
    identity: &RunIdentity,
    step_id: &str,
    step_name: &str,
    correlation_id: &str,
    target_function_id: &str,
    function_attempt: u32,
    expires_at_ms: i64,
    triggering_event_id: &str,
    invoked_run_id: Option<&str>,
    started_at_ms: i64,
) -> Result<(), sqlx::Error> {
    let trace_id = trace_id(&identity.run_id);
    let root_span_id = root_span_id(&identity.run_id);
    let span_id = step_span_id(step_id, 0, false);
    let attributes = serde_json::json!({
        "dynamic.status": "Invoking",
        "run.id": identity.run_id,
        "function.id": identity.function_id,
        "app.id": identity.app_id,
        "account.id": identity.account_id,
        "env.id": identity.workspace_id,
        "step.id": step_id,
        "step.name": step_name,
        "step.op": "InvokeFunction",
        "step.attempt": function_attempt,
        "started_at": started_at_ms,
        "queued_at": started_at_ms,
        "step.invoke.correlation_id": correlation_id,
        "step.invoke.function.id": target_function_id,
        "step.wait.expiry": expires_at_ms,
        "step.invoke.trigger.event.id": triggering_event_id,
        "step.invoke.run.id": invoked_run_id,
        "step.wait.expired": false
    })
    .to_string();
    sqlx::query(
        "INSERT INTO spans
         (span_id, trace_id, parent_span_id, name, start_time, end_time,
          attributes, links, dynamic_span_id, account_id, app_id, function_id,
          run_id, env_id, output, status, input, event_ids)
         VALUES (?, ?, ?, 'executor.step', ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, NULL, 'Invoking', NULL, NULL)
         ON CONFLICT(trace_id, span_id) DO UPDATE SET
           parent_span_id=excluded.parent_span_id,
           name=excluded.name,
           start_time=excluded.start_time,
           end_time=excluded.end_time,
           attributes=excluded.attributes,
           dynamic_span_id=excluded.dynamic_span_id,
           account_id=excluded.account_id,
           app_id=excluded.app_id,
           function_id=excluded.function_id,
           run_id=excluded.run_id,
           env_id=excluded.env_id,
           output=NULL,
           status='Invoking'
         WHERE spans.status IN ('Queued','Invoking','Running')",
    )
    .bind(&span_id)
    .bind(&trace_id)
    .bind(&root_span_id)
    .bind(sqlite_timestamp(started_at_ms))
    .bind(sqlite_timestamp(started_at_ms))
    .bind(attributes)
    .bind(&span_id)
    .bind(&identity.account_id)
    .bind(&identity.app_id)
    .bind(&identity.function_id)
    .bind(&identity.run_id)
    .bind(&identity.workspace_id)
    .execute(&mut *connection)
    .await?;
    Ok(())
}

/// Finish a persisted invoke span only after SaveStep and its continuation are
/// durable. A retry can apply the same completion again without changing a
/// terminal span.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn finish_invoke_step_in(
    connection: &mut SqliteConnection,
    run_id: &str,
    step_id: &str,
    correlation_id: &str,
    ended_at_ms: i64,
    return_event_id: Option<&str>,
    invoked_run_id: Option<&str>,
    timed_out: bool,
    failed: bool,
    output: &str,
) -> Result<bool, sqlx::Error> {
    let trace_id = trace_id(run_id);
    let span_id = step_span_id(step_id, 0, false);
    let Some(row) = sqlx::query(
        "SELECT attributes, status, output FROM spans
         WHERE run_id = ? AND trace_id = ? AND span_id = ? LIMIT 1",
    )
    .bind(run_id)
    .bind(&trace_id)
    .bind(&span_id)
    .fetch_optional(&mut *connection)
    .await?
    else {
        return Err(sqlx::Error::Protocol(
            "invoke trace span is missing for accepted completion".into(),
        ));
    };
    let raw_attributes: String = row.try_get("attributes")?;
    let mut attributes: serde_json::Value = serde_json::from_str(&raw_attributes)
        .map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
    if attributes
        .get("step.op")
        .and_then(serde_json::Value::as_str)
        != Some("InvokeFunction")
        || attributes
            .get("step.invoke.correlation_id")
            .and_then(serde_json::Value::as_str)
            != Some(correlation_id)
    {
        return Err(sqlx::Error::Protocol(
            "invoke trace does not match the completion correlation".into(),
        ));
    }
    let status: String = row.try_get("status")?;
    let span_status = if timed_out { "TimedOut" } else { "Completed" };
    let dynamic_status = if failed || timed_out {
        "Errored"
    } else {
        "Completed"
    };
    if matches!(
        status.as_str(),
        "Completed" | "Failed" | "Cancelled" | "Skipped" | "TimedOut"
    ) {
        let current_output: Option<String> = row.try_get("output")?;
        let current_dynamic_status = attributes
            .get("dynamic.status")
            .and_then(serde_json::Value::as_str);
        if status != span_status
            || current_dynamic_status != Some(dynamic_status)
            || current_output.as_deref() != Some(output)
        {
            return Err(sqlx::Error::Protocol(
                "invoke trace already has a conflicting terminal result".into(),
            ));
        }
        return Ok(false);
    }
    let Some(values) = attributes.as_object_mut() else {
        return Err(sqlx::Error::Protocol(
            "invoke trace attributes are not an object".into(),
        ));
    };
    values.insert("dynamic.status".into(), dynamic_status.into());
    values.insert("ended_at".into(), ended_at_ms.into());
    values.insert("step.wait.expired".into(), timed_out.into());
    if let Some(event_id) = return_event_id {
        values.insert("step.invoke.finish.event.id".into(), event_id.into());
    }
    if let Some(run_id) = invoked_run_id {
        values.insert("step.invoke.run.id".into(), run_id.into());
    }
    values.insert("step.output".into(), output.into());
    values.insert(
        "output.id".into(),
        span_output_id(run_id, &trace_id, &span_id).into(),
    );
    let updated = sqlx::query(
        "UPDATE spans SET end_time = ?, attributes = ?, output = ?, status = ?
         WHERE run_id = ? AND trace_id = ? AND span_id = ?
           AND status IN ('Queued','Invoking','Running')",
    )
    .bind(sqlite_timestamp(ended_at_ms))
    .bind(attributes.to_string())
    .bind(output)
    .bind(span_status)
    .bind(run_id)
    .bind(&trace_id)
    .bind(&span_id)
    .execute(&mut *connection)
    .await?
    .rows_affected();
    Ok(updated == 1)
}

/// Mark a persisted queued sleep/wait after its continuation has been
/// confirmed. Failure leaves the durable queued trace row for replay or the
/// terminal resume hook to repair.
pub(crate) async fn mark_step_waiting(
    db: &SqlitePool,
    run_id: &str,
    step_id: &str,
    attempt: u32,
) -> Result<(), sqlx::Error> {
    let trace_id = trace_id(run_id);
    let mut connection = db.acquire().await?;
    let rows = sqlx::query(
        "SELECT span_id, attributes FROM spans
         WHERE run_id = ? AND trace_id = ? AND status = 'Queued'
         ORDER BY start_time DESC, span_id DESC",
    )
    .bind(run_id)
    .bind(&trace_id)
    .fetch_all(&mut *connection)
    .await?;
    let mut span_id = None;
    for row in rows {
        let span: String = row.try_get("span_id")?;
        let raw: Option<String> = row.try_get("attributes")?;
        let Some(raw) = raw else {
            continue;
        };
        let attributes: serde_json::Value =
            serde_json::from_str(&raw).map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
        if attributes
            .get("step.id")
            .and_then(serde_json::Value::as_str)
            == Some(step_id)
            && attributes
                .get("step.attempt")
                .and_then(serde_json::Value::as_u64)
                == Some(u64::from(attempt))
        {
            span_id = Some(span);
            break;
        }
    }
    drop(connection);
    let Some(span_id) = span_id else {
        return Ok(());
    };
    update_span_status(db, &trace_id, &span_id, "Waiting", None, None).await
}

#[cfg(test)]
pub(crate) async fn finish_sleep(
    db: &SqlitePool,
    run_id: &str,
    step_id: &str,
    attempt: u32,
    ended_at_ms: i64,
) -> Result<(), sqlx::Error> {
    let trace_id = trace_id(run_id);
    let span_id = step_span_id(step_id, attempt, true);
    update_span_status(
        db,
        &trace_id,
        &span_id,
        "Completed",
        Some(ended_at_ms),
        None,
    )
    .await
}

/// A due held step is either a finished sleep or a timed out wait. The
/// operation confirmation occurs first; a trace update failure leaves the
/// queued/waiting row intact for an idempotent retry.
pub(crate) async fn finish_held_step(
    db: &SqlitePool,
    run_id: &str,
    step_id: &str,
    _attempt: u32,
    ended_at_ms: i64,
) -> Result<(), sqlx::Error> {
    let trace_id = trace_id(run_id);
    let mut connection = db.acquire().await?;
    let rows = sqlx::query(
        "SELECT span_id, attributes, status FROM spans WHERE run_id = ?
         ORDER BY start_time DESC, span_id DESC",
    )
    .bind(run_id)
    .fetch_all(&mut *connection)
    .await?;
    let mut pending = None;
    for row in rows {
        let status: Option<String> = row.try_get("status")?;
        if !matches!(status.as_deref(), Some("Queued" | "Waiting")) {
            continue;
        }
        let raw: Option<String> = row.try_get("attributes")?;
        let Some(raw) = raw else {
            continue;
        };
        let attributes: serde_json::Value =
            serde_json::from_str(&raw).map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
        if attributes
            .get("step.id")
            .and_then(serde_json::Value::as_str)
            != Some(step_id)
        {
            continue;
        }
        let span_id: String = row.try_get("span_id")?;
        pending = Some((span_id, attributes));
        break;
    }
    let Some((span_id, attributes)) = pending else {
        return Ok(());
    };
    match attributes
        .get("step.op")
        .and_then(serde_json::Value::as_str)
    {
        Some("Sleep") => {
            drop(connection);
            update_span_status(
                db,
                &trace_id,
                &span_id,
                "Completed",
                Some(ended_at_ms),
                None,
            )
            .await
        }
        Some("WaitForEvent" | "WaitForSignal") => {
            finish_wait_span_in(
                &mut connection,
                run_id,
                &span_id,
                WaitOutcome {
                    ended_at_ms,
                    found_event_id: None,
                    timed_out: true,
                    output: Some("null"),
                },
            )
            .await
        }
        _ => Ok(()),
    }
}

/// A normal sleep resumes with a new SDK request instead of a held step
/// operation. The resumed snapshot contains the saved sleep action, which is
/// proof that the timer handler started. Use the observed wake time for the
/// span end; `step.sleep_until_ms` remains the scheduled deadline attribute.
/// Finish only those persisted sleep spans and leave every other step untouched.
pub(crate) async fn finish_saved_sleep_steps(
    db: &SqlitePool,
    run_id: &str,
    saved_step_ids: &[String],
    ended_at_ms: i64,
) -> Result<(), sqlx::Error> {
    if saved_step_ids.is_empty() {
        return Ok(());
    }
    let trace_id = trace_id(run_id);
    let mut tx = db.begin().await?;
    let rows = sqlx::query(
        "SELECT span_id, attributes, status FROM spans WHERE run_id = ? AND trace_id = ?
         AND status IN ('Queued', 'Waiting') ORDER BY start_time DESC, span_id DESC",
    )
    .bind(run_id)
    .bind(&trace_id)
    .fetch_all(&mut *tx)
    .await?;
    for row in rows {
        let Some(raw): Option<String> = row.try_get("attributes")? else {
            continue;
        };
        let mut attributes: serde_json::Value =
            serde_json::from_str(&raw).map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
        if attributes
            .get("step.op")
            .and_then(serde_json::Value::as_str)
            != Some("Sleep")
        {
            continue;
        }
        let Some(step_id) = attributes
            .get("step.id")
            .and_then(serde_json::Value::as_str)
        else {
            continue;
        };
        if !saved_step_ids.iter().any(|saved| saved == step_id) {
            continue;
        }
        let span_id: String = row.try_get("span_id")?;
        attributes["dynamic.status"] = "Completed".into();
        attributes["ended_at"] = ended_at_ms.into();
        sqlx::query(
            "UPDATE spans SET end_time = ?, status = 'Completed', attributes = ?
             WHERE run_id = ? AND trace_id = ? AND span_id = ?
               AND status IN ('Queued', 'Waiting')",
        )
        .bind(sqlite_timestamp(ended_at_ms))
        .bind(attributes.to_string())
        .bind(run_id)
        .bind(&trace_id)
        .bind(span_id)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await
}

/// A matched pause stores the step ID but not the SDK attempt. Locate its
/// durable span by run and step, then finish it inside the event transaction.
pub(crate) async fn finish_wait_for_pause_in(
    connection: &mut SqliteConnection,
    run_id: &str,
    step_id: &str,
    ended_at_ms: i64,
    found_event_id: &str,
    output: &str,
) -> Result<(), sqlx::Error> {
    finish_wait_for_step_in(
        connection,
        run_id,
        step_id,
        "WaitForEvent",
        WaitOutcome {
            ended_at_ms,
            found_event_id: Some(found_event_id),
            timed_out: false,
            output: Some(output),
        },
    )
    .await
}

pub(crate) async fn finish_wait_for_signal_in(
    connection: &mut SqliteConnection,
    run_id: &str,
    step_id: &str,
    ended_at_ms: i64,
    output: &str,
) -> Result<(), sqlx::Error> {
    finish_wait_for_step_in(
        connection,
        run_id,
        step_id,
        "WaitForSignal",
        WaitOutcome {
            ended_at_ms,
            found_event_id: None,
            timed_out: false,
            output: Some(output),
        },
    )
    .await
}

/// A pending wait timed out and its step output is the Go `null` result. Keep
/// the span completion in the same SQLite transaction as the pause transition.
pub(crate) async fn finish_timed_out_wait_in(
    connection: &mut SqliteConnection,
    run_id: &str,
    step_id: &str,
    step_op: &str,
    ended_at_ms: i64,
) -> Result<(), sqlx::Error> {
    if !matches!(step_op, "WaitForEvent" | "WaitForSignal") {
        return Ok(());
    }
    finish_wait_for_step_in(
        connection,
        run_id,
        step_id,
        step_op,
        WaitOutcome {
            ended_at_ms,
            found_event_id: None,
            timed_out: true,
            output: Some("null"),
        },
    )
    .await
}

struct WaitOutcome<'a> {
    ended_at_ms: i64,
    found_event_id: Option<&'a str>,
    timed_out: bool,
    output: Option<&'a str>,
}

async fn finish_wait_for_step_in(
    connection: &mut SqliteConnection,
    run_id: &str,
    step_id: &str,
    step_op: &str,
    outcome: WaitOutcome<'_>,
) -> Result<(), sqlx::Error> {
    let span_id: Option<String> = sqlx::query_scalar(
        r#"SELECT span_id FROM spans
           WHERE run_id = ? AND status IN ('Queued', 'Waiting') AND json_valid(attributes)
             AND json_extract(attributes, '$."step.id"') = ?
             AND json_extract(attributes, '$."step.op"') = ?
           ORDER BY start_time DESC, span_id DESC LIMIT 1"#,
    )
    .bind(run_id)
    .bind(step_id)
    .bind(step_op)
    .fetch_optional(&mut *connection)
    .await?;
    let Some(span_id) = span_id else {
        return Ok(());
    };
    finish_wait_span_in(connection, run_id, &span_id, outcome).await
}

async fn finish_wait_span_in(
    connection: &mut SqliteConnection,
    run_id: &str,
    span_id: &str,
    outcome: WaitOutcome<'_>,
) -> Result<(), sqlx::Error> {
    let trace_id = trace_id(run_id);
    let Some(mut attributes) = read_span_attributes(connection, &trace_id, span_id).await? else {
        return Ok(());
    };
    attributes["dynamic.status"] = "Completed".into();
    attributes["ended_at"] = outcome.ended_at_ms.into();
    attributes["step.timed_out"] = outcome.timed_out.into();
    if let Some(event_id) = outcome.found_event_id {
        attributes["step.found_event_id"] = event_id.into();
    }
    if outcome.output.is_some() {
        attributes["output.id"] = span_output_id(run_id, &trace_id, span_id).into();
    }
    sqlx::query(
        "UPDATE spans SET end_time = ?, status = 'Completed', attributes = ?, output = ?
         WHERE trace_id = ? AND span_id = ? AND status IN ('Queued', 'Waiting')",
    )
    .bind(sqlite_timestamp(outcome.ended_at_ms))
    .bind(attributes.to_string())
    .bind(outcome.output)
    .bind(trace_id)
    .bind(span_id)
    .execute(&mut *connection)
    .await?;
    Ok(())
}

async fn update_span_status(
    db: &SqlitePool,
    trace_id: &str,
    span_id: &str,
    status: &str,
    ended_at_ms: Option<i64>,
    output: Option<&str>,
) -> Result<(), sqlx::Error> {
    let mut connection = db.acquire().await?;
    let Some(mut attributes) = read_span_attributes(&mut connection, trace_id, span_id).await?
    else {
        return Ok(());
    };
    attributes["dynamic.status"] = status.into();
    if let Some(ended_at_ms) = ended_at_ms {
        attributes["ended_at"] = ended_at_ms.into();
    }
    if let Some(output) = output {
        attributes["output.id"] = span_id.into();
        sqlx::query(
            "UPDATE spans SET end_time = ?, status = ?, attributes = ?, output = ?
             WHERE trace_id = ? AND span_id = ? AND status IN ('Queued', 'Waiting')",
        )
        .bind(sqlite_timestamp(ended_at_ms.unwrap_or_default()))
        .bind(status)
        .bind(attributes.to_string())
        .bind(output)
        .bind(trace_id)
        .bind(span_id)
        .execute(&mut *connection)
        .await?;
    } else if let Some(ended_at_ms) = ended_at_ms {
        sqlx::query(
            "UPDATE spans SET end_time = ?, status = ?, attributes = ?
             WHERE trace_id = ? AND span_id = ? AND status IN ('Queued', 'Waiting')",
        )
        .bind(sqlite_timestamp(ended_at_ms))
        .bind(status)
        .bind(attributes.to_string())
        .bind(trace_id)
        .bind(span_id)
        .execute(&mut *connection)
        .await?;
    } else {
        sqlx::query(
            "UPDATE spans SET status = ?, attributes = ?
             WHERE trace_id = ? AND span_id = ? AND status IN ('Queued', 'Waiting')",
        )
        .bind(status)
        .bind(attributes.to_string())
        .bind(trace_id)
        .bind(span_id)
        .execute(&mut *connection)
        .await?;
    }
    Ok(())
}

async fn read_span_attributes(
    connection: &mut SqliteConnection,
    trace_id: &str,
    span_id: &str,
) -> Result<Option<serde_json::Value>, sqlx::Error> {
    let raw: Option<String> =
        sqlx::query_scalar("SELECT attributes FROM spans WHERE trace_id = ? AND span_id = ?")
            .bind(trace_id)
            .bind(span_id)
            .fetch_optional(&mut *connection)
            .await?;
    raw.map(|raw| serde_json::from_str(&raw).map_err(|error| sqlx::Error::Decode(Box::new(error))))
        .transpose()
}

#[cfg(test)]
pub(crate) async fn finish_run(
    db: &SqlitePool,
    run_id: &str,
    status: i64,
    ended_at_ms: i64,
    output: Option<&[u8]>,
) -> Result<(), sqlx::Error> {
    let mut tx = db.begin().await?;
    finish_run_in(&mut tx, run_id, status, ended_at_ms, output).await?;
    tx.commit().await
}

#[cfg(test)]
pub(crate) async fn finish_run_in(
    tx: &mut SqliteConnection,
    run_id: &str,
    status: i64,
    ended_at_ms: i64,
    output: Option<&[u8]>,
) -> Result<(), sqlx::Error> {
    finish_run_with_error_in(tx, run_id, status, ended_at_ms, output, None).await
}

pub(crate) async fn finish_run_with_error_in(
    tx: &mut SqliteConnection,
    run_id: &str,
    status: i64,
    ended_at_ms: i64,
    output: Option<&[u8]>,
    error_output: Option<&[u8]>,
) -> Result<(), sqlx::Error> {
    let trace_id = trace_id(run_id);
    let timestamp = sqlite_timestamp(ended_at_ms);
    let status_name = match status {
        RUN_COMPLETED => "Completed",
        RUN_FAILED => "Failed",
        RUN_CANCELLED => "Cancelled",
        RUN_SCHEDULED => "Scheduled",
        RUN_RUNNING => "Running",
        _ => "Unknown",
    };
    let root_span_id = root_span_id(run_id);
    let span_output = if matches!(status, RUN_COMPLETED | RUN_FAILED) {
        output
            .map(|output| finalization_output(status, output, error_output))
            .transpose()?
            .map(String::into_bytes)
    } else {
        output.map(<[u8]>::to_vec)
    };

    sqlx::query("UPDATE trace_runs SET status = ?, ended_at = ?, output = ? WHERE run_id = ?")
        .bind(status)
        .bind(ended_at_ms)
        .bind(output)
        .bind(run_id)
        .execute(&mut *tx)
        .await?;

    let root_attributes: Option<String> =
        sqlx::query_scalar("SELECT attributes FROM spans WHERE trace_id = ? AND span_id = ?")
            .bind(&trace_id)
            .bind(&root_span_id)
            .fetch_optional(&mut *tx)
            .await?;
    let Some(root_attributes) = root_attributes else {
        return Ok(());
    };
    let mut attributes: serde_json::Value = serde_json::from_str(&root_attributes)
        .map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
    attributes["dynamic.status"] = status_name.into();
    attributes["ended_at"] = ended_at_ms.into();
    if span_output.is_some() {
        attributes["output.id"] = span_output_id(run_id, &trace_id, &root_span_id).into();
    }
    sqlx::query(
        "UPDATE spans SET end_time = ?, status = ?, attributes = ?, output = ?
         WHERE trace_id = ? AND span_id = ?",
    )
    .bind(&timestamp)
    .bind(status_name)
    .bind(attributes.to_string())
    .bind(span_output.as_deref())
    .bind(&trace_id)
    .bind(&root_span_id)
    .execute(&mut *tx)
    .await?;
    finish_finalization_span_in(tx, run_id, status, ended_at_ms, output, error_output).await?;
    Ok(())
}

/// Persist the terminal output child only when the run actually finished with
/// a function result. Completion and failure are the Go Finalization
/// lifecycle; cancellation leaves its real waiting/cancelled step children in
/// place and does not invent an output span.
async fn finish_finalization_span_in(
    tx: &mut SqliteConnection,
    run_id: &str,
    status: i64,
    ended_at_ms: i64,
    output: Option<&[u8]>,
    error_output: Option<&[u8]>,
) -> Result<(), sqlx::Error> {
    if !matches!(status, RUN_COMPLETED | RUN_FAILED) {
        return Ok(());
    }
    let Some(output) = output else {
        return Ok(());
    };
    let status_name = if status == RUN_COMPLETED {
        "Completed"
    } else {
        "Failed"
    };
    let output = finalization_output(status, output, error_output)?;
    let trace_id = trace_id(run_id);
    let root_span_id = root_span_id(run_id);
    let root: Option<(String, String, String, String, i64)> = sqlx::query_as(
        "SELECT account_id, app_id, function_id, workspace_id, queued_at
         FROM trace_runs WHERE run_id = ?",
    )
    .bind(run_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((account_id, app_id, function_id, env_id, queued_at_ms)) = root else {
        return Ok(());
    };
    let root_span_exists: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM spans WHERE trace_id = ? AND span_id = ?)")
            .bind(&trace_id)
            .bind(&root_span_id)
            .fetch_one(&mut *tx)
            .await?;
    if !root_span_exists {
        return Ok(());
    }

    // A real SDK output span may already exist from response handling. Reuse
    // it instead of creating a second visible Finalization group on replay.
    let existing_output: bool = sqlx::query_scalar(
        r#"SELECT EXISTS(
               SELECT 1 FROM spans
               WHERE run_id = ? AND trace_id = ?
                 AND (name = 'Finalization' OR
                      (json_valid(attributes)
                       AND json_extract(attributes, '$."is.function.output"') = 1))
           )"#,
    )
    .bind(run_id)
    .bind(&trace_id)
    .fetch_one(&mut *tx)
    .await?;
    if existing_output {
        return Ok(());
    }

    // The source queue's random GroupID is not retained in SQLite, so use a
    // stable run-scoped seed for this terminal projection identity.
    let span_id = finalization_span_id(run_id);
    let output_id = span_output_id(run_id, &trace_id, &span_id);
    let attributes = serde_json::json!({
        "dynamic.status": status_name,
        "run.id": run_id,
        "function.id": function_id,
        "app.id": app_id,
        "account.id": account_id,
        "env.id": env_id,
        "is.function.output": true,
        "step.attempt": 0,
        "queued_at": queued_at_ms,
        "started_at": queued_at_ms,
        "ended_at": ended_at_ms,
        "output.id": output_id
    })
    .to_string();
    sqlx::query(
        "INSERT INTO spans
         (span_id, trace_id, parent_span_id, name, start_time, end_time,
          attributes, links, dynamic_span_id, account_id, app_id, function_id,
          run_id, env_id, output, status, input, event_ids)
         VALUES (?, ?, ?, 'Finalization', ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL)
         ON CONFLICT(trace_id, span_id) DO NOTHING",
    )
    .bind(&span_id)
    .bind(&trace_id)
    .bind(&root_span_id)
    .bind(sqlite_timestamp(queued_at_ms))
    .bind(sqlite_timestamp(ended_at_ms))
    .bind(attributes)
    .bind(&span_id)
    .bind(account_id)
    .bind(app_id)
    .bind(function_id)
    .bind(run_id)
    .bind(env_id)
    .bind(output)
    .bind(status_name)
    .execute(&mut *tx)
    .await?;
    Ok(())
}

/// Return the deterministic span ID used for a run's terminal output child.
/// Keep this shared with other terminal backends so SQLite and PostgreSQL
/// project the same Finalization identity for the same run.
pub(crate) fn finalization_span_id(run_id: &str) -> String {
    deterministic_span_config(format!("finalization:{run_id}").as_bytes()).1
}

/// Wrap raw terminal output with the Go-compatible function-output envelope.
/// An existing StandardError envelope is preserved without nesting.
pub(crate) fn finalization_output(
    status: i64,
    output: &[u8],
    error_output: Option<&[u8]>,
) -> Result<String, sqlx::Error> {
    let value = if status == RUN_FAILED {
        error_output.unwrap_or(output)
    } else {
        output
    };
    let value = std::str::from_utf8(value).map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
    let parsed = serde_json::from_slice::<serde_json::Value>(value.as_bytes())
        .map_err(|error| sqlx::Error::Decode(Box::new(error)))?;
    // Go DriverResponse.GetTraceFunctionOutput preserves a StandardError
    // envelope that is already wrapped instead of nesting it under another
    // `error` key.
    if parsed
        .get("error")
        .and_then(|error| error.get("message"))
        .is_some_and(serde_json::Value::is_string)
    {
        return Ok(value.to_owned());
    }
    let key = if status == RUN_FAILED {
        "error"
    } else {
        "data"
    };
    Ok(format!("{{\"{key}\":{value}}}"))
}

fn step_span_id(step_id: &str, attempt: u32, sleep: bool) -> String {
    let seed = if sleep {
        format!("sleep-step:{step_id}")
    } else if attempt == 0 {
        step_id.to_owned()
    } else {
        format!("{step_id}:{attempt}")
    };
    deterministic_span_config(seed.as_bytes()).1
}

fn retry_step_span_id(step_id: &str, attempt: u32) -> String {
    deterministic_span_config(format!("{step_id}:{attempt}").as_bytes()).1
}

/// Go's tracing.DeterministicSpanConfig hashes the seed and feeds that digest
/// to math/rand/v2 ChaCha8. Go's ChaCha8 random stream interleaves four
/// ChaCha blocks by word, so implementing the first 24 stream bytes here
/// preserves the trace/span IDs used by existing run and step spans.
fn deterministic_span_config(seed: &[u8]) -> (String, String) {
    native_step_state::trace::deterministic_span_config(seed)
}

pub(crate) fn sqlite_timestamp(ms: i64) -> String {
    chrono::DateTime::<chrono::Utc>::from_timestamp_millis(ms)
        .unwrap_or(chrono::DateTime::<chrono::Utc>::UNIX_EPOCH)
        .format("%Y-%m-%d %H:%M:%S%.3f")
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::{Connection, sqlite::SqlitePoolOptions};

    #[test]
    fn deterministic_span_config_matches_go_tracing_vector() {
        assert_eq!(
            deterministic_span_config(b"whatever"),
            (
                "b9f5a2dd4a1235e85b5d67e2b5f7394b".into(),
                "3ef37e678cd5f60a".into()
            )
        );
        let run_id = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
        assert_eq!(trace_id(run_id), "de2e49fed675a885515e09b9185d1f2f");
        assert_eq!(root_span_id(run_id), "9eeb205ddee9ada3");
        assert_eq!(
            step_span_id("my-step-id", 0, false),
            deterministic_span_config(b"my-step-id").1
        );
        assert_eq!(
            step_span_id("my-step-id", 2, false),
            deterministic_span_config(b"my-step-id:2").1
        );
        assert_eq!(
            step_span_id("my-step-id", 2, true),
            deterministic_span_config(b"sleep-step:my-step-id").1
        );
        assert_eq!(
            defer_event_id("01HKQJZ5R7XR4MNTQGZ8Z3KPAB", "fixed-hashed-id").unwrap(),
            "01HKQJZ5R7GC5N0NPVNFBX80JK"
        );
        assert_eq!(
            defer_span_id("01ARZ3NDEKTSV4RRFFQ69G5FAV", "fixed-hashed-id"),
            deterministic_span_config(b"defer-span:01ARZ3NDEKTSV4RRFFQ69G5FAV:fixed-hashed-id").1
        );
    }

    #[test]
    fn public_batch_defer_metadata_does_not_create_parent_linkage() {
        use native_step_state::schedule::{
            ScheduleBatch, ScheduleBatchEvent, ScheduleEvent, ScheduleFunction, ScheduleSource,
            ScheduleSourceV1,
        };

        let deferred_event = |id: &str, parent_run_id: &str| ScheduleEvent {
            id: id.into(),
            name: "inngest/deferred.schedule".into(),
            data: serde_json::json!({
                "_inngest": {
                    "fn_slug": "child",
                    "parent_app_id": "00000000-0000-4000-8000-000000000003",
                    "parent_defer_span": {"tp": "00-trace-span-00"},
                    "parent_fn_id": "00000000-0000-4000-8000-000000000004",
                    "parent_fn_slug": "parent",
                    "parent_run_id": parent_run_id
                }
            }),
            ts: 1_800_000_000_000,
            v: None,
            user: serde_json::json!({}),
            meta: None,
        };
        let source = ScheduleSource::PublicV1(ScheduleSourceV1 {
            v: 1,
            identity: native_step_state::RunIdentity {
                run_id: "01HF7YAT000000000000000001".into(),
                function_id: "00000000-0000-4000-8000-000000000004".into(),
                account_id: "00000000-0000-4000-8000-000000000001".into(),
                env_id: "00000000-0000-4000-8000-000000000002".into(),
                app_id: "00000000-0000-4000-8000-000000000003".into(),
            },
            internal_event_id: "01HF7YAT000000000000000002".into(),
            function: ScheduleFunction {
                version: 1,
                name: "child".into(),
                slug: "child".into(),
                step_id: "step".into(),
                step_name: "step".into(),
                step_uri: "http://localhost:3000/serve".into(),
                retries: 0,
                priority_factor: None,
            },
            event: deferred_event("defer-first", "01HF7YAT000000000000000003"),
            constraints: None,
            received_at_ms: 1_800_000_000_000,
            scheduled_at_ms: 1_800_000_000_100,
            batch: Some(ScheduleBatch {
                id: "01HF7YAT000000000000000005".into(),
                events: vec![ScheduleBatchEvent {
                    internal_event_id: "01HF7YAT000000000000000006".into(),
                    event: deferred_event("defer-second", "01HF7YAT000000000000000007"),
                }],
            }),
        });

        assert!(
            source.to_bytes().is_err(),
            "public V1 must reject internal defer data"
        );
        assert_eq!(deferred_parent_from_source(&source).unwrap(), None);
    }

    #[tokio::test]
    async fn defer_trace_add_abort_and_replay_keep_one_deterministic_span() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&db).await.unwrap();
        let identity = RunIdentity {
            run_id: "01HKQJZ5R7XR4MNTQGZ8Z3KPAB".into(),
            account_id: "00000000-0000-4000-8000-000000000001".into(),
            workspace_id: "00000000-0000-4000-8000-000000000002".into(),
            app_id: "00000000-0000-4000-8000-000000000003".into(),
            function_id: "00000000-0000-4000-8000-000000000004".into(),
        };
        start_run(&db, &identity, 1_800_000_000_000, 1_800_000_000_001)
            .await
            .unwrap();

        let add = crate::executor::DeferTraceFact {
            hashed_id: "defer-hash".into(),
            fn_slug: "other/function".into(),
            userland_id: "user-defer-id".into(),
            status: native_step_state::run_state::DeferStatus::AfterRun,
            reject_reason: None,
            update_status: false,
            occurred_at_ms: 1_800_000_000_010,
        };
        record_defer_fact(&db, &identity, &add).await.unwrap();
        let span_id = defer_span_id(&identity.run_id, &add.hashed_id);
        let (name, parent, attributes): (String, String, String) = sqlx::query_as(
            "SELECT name, parent_span_id, attributes FROM spans WHERE trace_id = ? AND span_id = ?",
        )
        .bind(trace_id(&identity.run_id))
        .bind(&span_id)
        .fetch_one(&db)
        .await
        .unwrap();
        assert_eq!(name, "executor.defer");
        assert_eq!(parent, root_span_id(&identity.run_id));
        let attributes: serde_json::Value = serde_json::from_str(&attributes).unwrap();
        assert_eq!(
            attributes["defer.event_id"],
            defer_event_id(&identity.run_id, &add.hashed_id).unwrap()
        );
        assert_eq!(attributes["defer.status"], "after_run");

        let aborted = crate::executor::DeferTraceFact {
            status: native_step_state::run_state::DeferStatus::Aborted,
            update_status: true,
            occurred_at_ms: 1_800_000_000_020,
            ..add.clone()
        };
        record_defer_fact(&db, &identity, &aborted).await.unwrap();
        record_defer_fact(&db, &identity, &add).await.unwrap();
        let status: String = sqlx::query_scalar(
            "SELECT json_extract(attributes, '$.\"defer.status\"') FROM spans WHERE trace_id = ? AND span_id = ?",
        )
        .bind(trace_id(&identity.run_id))
        .bind(&span_id)
        .fetch_one(&db)
        .await
        .unwrap();
        assert_eq!(status, "aborted");
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM spans WHERE trace_id = ? AND name = 'executor.defer'",
        )
        .bind(trace_id(&identity.run_id))
        .fetch_one(&db)
        .await
        .unwrap();
        assert_eq!(count, 1);
    }

    #[tokio::test]
    async fn connect_unavailable_returns_trace_to_queued_until_a_worker_accepts() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&db).await.unwrap();
        let identity = RunIdentity {
            run_id: Ulid::new().to_string(),
            account_id: "00000000-0000-4000-8000-000000000001".into(),
            workspace_id: "00000000-0000-4000-8000-000000000002".into(),
            app_id: "00000000-0000-4000-8000-000000000003".into(),
            function_id: "00000000-0000-4000-8000-000000000004".into(),
        };

        start_run(&db, &identity, 1_800_000_000_000, 1_800_000_000_100)
            .await
            .unwrap();
        mark_run_queued(&db, &identity).await.unwrap();
        let status: i64 = sqlx::query_scalar("SELECT status FROM trace_runs WHERE run_id = ?")
            .bind(&identity.run_id)
            .fetch_one(&db)
            .await
            .unwrap();
        assert_eq!(status, RUN_SCHEDULED);
        let span_status: String =
            sqlx::query_scalar("SELECT status FROM spans WHERE trace_id = ? AND span_id = ?")
                .bind(trace_id(&identity.run_id))
                .bind(root_span_id(&identity.run_id))
                .fetch_one(&db)
                .await
                .unwrap();
        assert_eq!(span_status, "Queued");

        start_run(&db, &identity, 1_800_000_000_000, 1_800_000_000_200)
            .await
            .unwrap();
        let (status, started_at): (i64, i64) =
            sqlx::query_as("SELECT status, started_at FROM trace_runs WHERE run_id = ?")
                .bind(&identity.run_id)
                .fetch_one(&db)
                .await
                .unwrap();
        assert_eq!(status, RUN_RUNNING);
        assert_eq!(started_at, 1_800_000_000_200);
        let span_status: String =
            sqlx::query_scalar("SELECT status FROM spans WHERE trace_id = ? AND span_id = ?")
                .bind(trace_id(&identity.run_id))
                .bind(root_span_id(&identity.run_id))
                .fetch_one(&db)
                .await
                .unwrap();
        assert_eq!(span_status, "Running");
    }

    #[tokio::test]
    async fn run_root_replay_rejects_conflicting_debug_ids() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&db).await.unwrap();
        let identity = RunIdentity {
            run_id: Ulid::new().to_string(),
            account_id: "00000000-0000-4000-8000-000000000001".into(),
            workspace_id: "00000000-0000-4000-8000-000000000002".into(),
            app_id: "00000000-0000-4000-8000-000000000003".into(),
            function_id: "00000000-0000-4000-8000-000000000004".into(),
        };
        let debug_session_id = "01HF7YAT000000000000000008";
        let debug_run_id = "01HF7YAT000000000000000009";
        start_run_with_debug(
            &db,
            &identity,
            Some(debug_session_id),
            Some(debug_run_id),
            1_800_000_000_000,
            1_800_000_000_100,
        )
        .await
        .unwrap();

        sqlx::query("UPDATE spans SET debug_run_id = ? WHERE run_id = ?")
            .bind("01HF7YAT00000000000000000A")
            .bind(&identity.run_id)
            .execute(&db)
            .await
            .unwrap();

        let error = start_run_with_debug(
            &db,
            &identity,
            Some(debug_session_id),
            Some(debug_run_id),
            1_800_000_000_000,
            1_800_000_000_200,
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("debug metadata conflicts"));
    }

    #[tokio::test]
    async fn cancelled_trace_replay_rejects_tampered_identity_status_and_output() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&db).await.unwrap();
        let run_id = Ulid::new().to_string();
        let identity = RunIdentity {
            run_id: run_id.clone(),
            account_id: "00000000-0000-4000-8000-000000000001".into(),
            workspace_id: "00000000-0000-4000-8000-000000000002".into(),
            app_id: "00000000-0000-4000-8000-000000000003".into(),
            function_id: "00000000-0000-4000-8000-000000000004".into(),
        };
        let event_id = Ulid::new();
        let run_bytes = Ulid::from_string(&run_id).unwrap().to_bytes();
        sqlx::query(
            "INSERT INTO function_runs(run_id, function_id, function_version, event_id, workspace_id)
             VALUES (?, ?, 1, ?, ?)",
        )
        .bind(run_bytes.as_slice())
        .bind(&identity.function_id)
        .bind(event_id.to_bytes().as_slice())
        .bind(&identity.workspace_id)
        .execute(&db)
        .await
        .unwrap();

        let queued_at_ms = 1_800_000_000_000;
        let cancelled_at_ms = queued_at_ms + 25;
        let output = b"cancelled";
        let mut tx = db.begin().await.unwrap();
        assert!(
            ensure_cancelled_run_trace_in(
                &mut tx,
                &identity,
                queued_at_ms,
                cancelled_at_ms,
                Some(output),
            )
            .await
            .unwrap()
        );
        tx.commit().await.unwrap();

        async fn assert_replay_rejected(
            db: &sqlx::SqlitePool,
            identity: &RunIdentity,
            queued_at_ms: i64,
            cancelled_at_ms: i64,
            output: &[u8],
        ) {
            let mut connection = db.acquire().await.unwrap();
            let error = ensure_cancelled_run_trace_in(
                &mut connection,
                identity,
                queued_at_ms,
                cancelled_at_ms,
                Some(output),
            )
            .await
            .unwrap_err();
            assert!(
                matches!(error, sqlx::Error::Protocol(_)),
                "tampered cancelled trace should fail with an invariant error: {error}"
            );
        }

        let trace_id = trace_id(&run_id);
        let root = root_span_id(&run_id);
        for (column, bad, expected) in [
            (
                "account_id",
                "00000000-0000-4000-8000-000000000010",
                identity.account_id.as_str(),
            ),
            (
                "workspace_id",
                "00000000-0000-4000-8000-000000000020",
                identity.workspace_id.as_str(),
            ),
            (
                "app_id",
                "00000000-0000-4000-8000-000000000030",
                identity.app_id.as_str(),
            ),
            (
                "function_id",
                "00000000-0000-4000-8000-000000000040",
                identity.function_id.as_str(),
            ),
        ] {
            let update = format!("UPDATE trace_runs SET {column} = ? WHERE run_id = ?");
            sqlx::query(sqlx::AssertSqlSafe(update.clone()))
                .bind(bad)
                .bind(&run_id)
                .execute(&db)
                .await
                .unwrap();
            assert_replay_rejected(&db, &identity, queued_at_ms, cancelled_at_ms, output).await;
            sqlx::query(sqlx::AssertSqlSafe(update))
                .bind(expected)
                .bind(&run_id)
                .execute(&db)
                .await
                .unwrap();
        }
        sqlx::query("UPDATE trace_runs SET status = ? WHERE run_id = ?")
            .bind(RUN_RUNNING)
            .bind(&run_id)
            .execute(&db)
            .await
            .unwrap();
        assert_replay_rejected(&db, &identity, queued_at_ms, cancelled_at_ms, output).await;
        sqlx::query("UPDATE trace_runs SET status = ? WHERE run_id = ?")
            .bind(RUN_CANCELLED)
            .bind(&run_id)
            .execute(&db)
            .await
            .unwrap();
        sqlx::query("UPDATE trace_runs SET output = ? WHERE run_id = ?")
            .bind(b"tampered".as_slice())
            .bind(&run_id)
            .execute(&db)
            .await
            .unwrap();
        assert_replay_rejected(&db, &identity, queued_at_ms, cancelled_at_ms, output).await;
        sqlx::query("UPDATE trace_runs SET output = ? WHERE run_id = ?")
            .bind(output.as_slice())
            .bind(&run_id)
            .execute(&db)
            .await
            .unwrap();

        for (column, bad, expected) in [
            (
                "account_id",
                "00000000-0000-4000-8000-000000000010",
                identity.account_id.as_str(),
            ),
            (
                "env_id",
                "00000000-0000-4000-8000-000000000020",
                identity.workspace_id.as_str(),
            ),
            (
                "app_id",
                "00000000-0000-4000-8000-000000000030",
                identity.app_id.as_str(),
            ),
            (
                "function_id",
                "00000000-0000-4000-8000-000000000040",
                identity.function_id.as_str(),
            ),
        ] {
            let update =
                format!("UPDATE spans SET {column} = ? WHERE trace_id = ? AND span_id = ?");
            sqlx::query(sqlx::AssertSqlSafe(update.clone()))
                .bind(bad)
                .bind(&trace_id)
                .bind(&root)
                .execute(&db)
                .await
                .unwrap();
            assert_replay_rejected(&db, &identity, queued_at_ms, cancelled_at_ms, output).await;
            sqlx::query(sqlx::AssertSqlSafe(update))
                .bind(expected)
                .bind(&trace_id)
                .bind(&root)
                .execute(&db)
                .await
                .unwrap();
        }
        sqlx::query("UPDATE spans SET status = 'Running' WHERE trace_id = ? AND span_id = ?")
            .bind(&trace_id)
            .bind(&root)
            .execute(&db)
            .await
            .unwrap();
        assert_replay_rejected(&db, &identity, queued_at_ms, cancelled_at_ms, output).await;
        sqlx::query("UPDATE spans SET status = 'Cancelled' WHERE trace_id = ? AND span_id = ?")
            .bind(&trace_id)
            .bind(&root)
            .execute(&db)
            .await
            .unwrap();
        sqlx::query("UPDATE spans SET output = ? WHERE trace_id = ? AND span_id = ?")
            .bind(b"tampered".as_slice())
            .bind(&trace_id)
            .bind(&root)
            .execute(&db)
            .await
            .unwrap();
        assert_replay_rejected(&db, &identity, queued_at_ms, cancelled_at_ms, output).await;
        sqlx::query("UPDATE spans SET output = ? WHERE trace_id = ? AND span_id = ?")
            .bind(output.as_slice())
            .bind(&trace_id)
            .bind(&root)
            .execute(&db)
            .await
            .unwrap();

        let mut connection = db.acquire().await.unwrap();
        assert!(
            !ensure_cancelled_run_trace_in(
                &mut connection,
                &identity,
                queued_at_ms,
                cancelled_at_ms,
                Some(output),
            )
            .await
            .unwrap()
        );
    }

    #[test]
    fn legacy_execution_carrier_is_rebased_to_canonical_run_trace() {
        let run_id = "01ARZ3NDEKTSV4RRFFQ69G5FAV";
        let span_id = "0123456789abcdef";
        let carrier = format!(
            r#"{{"ctx":{{"sid":"{span_id}","traceparent":"00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-{span_id}-01"}},"ts":"0001-01-01T00:00:00Z"}}"#
        );
        let canonical = canonicalize_execution_trace_carrier(run_id, &carrier).unwrap();
        let decoded: serde_json::Value = serde_json::from_str(&canonical).unwrap();
        assert_eq!(
            decoded["ctx"]["traceparent"],
            format!("00-{}-{span_id}-01", trace_id(run_id))
        );
        assert_eq!(
            execution_parent_span_id(run_id, &canonical).unwrap(),
            span_id
        );
        let zero_span = carrier.replace(span_id, "0000000000000000");
        assert!(canonicalize_execution_trace_carrier(run_id, &zero_span).is_err());
    }

    #[tokio::test]
    async fn repeated_step_trace_write_is_idempotent() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&db).await.unwrap();
        let run_id = Ulid::new().to_string();
        let identity = RunIdentity {
            run_id: run_id.clone(),
            account_id: "00000000-0000-4000-8000-000000000001".into(),
            workspace_id: "00000000-0000-4000-8000-000000000002".into(),
            app_id: "00000000-0000-4000-8000-000000000003".into(),
            function_id: "00000000-0000-4000-8000-000000000004".into(),
        };
        let started_at = 1_800_000_000_000;
        start_run(&db, &identity, started_at - 10, started_at)
            .await
            .unwrap();
        assert!(
            record_step_planned(&db, &identity, "step", "step name", started_at)
                .await
                .unwrap()
        );
        assert!(
            !record_step_planned(&db, &identity, "step", "step name", started_at + 1)
                .await
                .unwrap(),
            "a repeated StepPlanned for the same deterministic step must not create another child"
        );
        record_step(
            &db,
            &identity,
            "step",
            "step name",
            2,
            started_at + 1,
            started_at + 2,
            Some("{\"result\":true}"),
        )
        .await
        .unwrap();
        record_step(
            &db,
            &identity,
            "step",
            "step name",
            2,
            started_at + 1,
            started_at + 2,
            Some("{\"result\":true}"),
        )
        .await
        .unwrap();

        let row: (i64, Option<String>, String, Option<String>) = sqlx::query_as(
            r#"SELECT count(*), max(output), max(status), max(span_id) FROM spans
             WHERE run_id = ? AND json_extract(attributes, '$."step.id"') = 'step'"#,
        )
        .bind(&run_id)
        .fetch_one(&db)
        .await
        .unwrap();
        assert_eq!(row.0, 1);
        assert_eq!(row.1.as_deref(), Some("{\"result\":true}"));
        assert_eq!(row.2, "Queued");
        let expected_finalized_span_id = deterministic_span_config(b"step").1;
        assert_eq!(
            row.3.as_deref(),
            Some(expected_finalized_span_id.as_str()),
            "successful StepRun uses Go's finalized step identity, independent of queue attempt"
        );
        finish_saved_step_spans(&db, &run_id, &["step".to_owned()])
            .await
            .unwrap();
        let status: String = sqlx::query_scalar(
            r#"SELECT status FROM spans
               WHERE run_id = ? AND json_extract(attributes, '$."step.id"') = 'step'"#,
        )
        .bind(&run_id)
        .fetch_one(&db)
        .await
        .unwrap();
        assert_eq!(status, "Completed");
    }

    #[tokio::test]
    async fn function_attempt_receipts_keep_discovery_parent_and_attempt_outputs() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&db).await.unwrap();
        let run_id = Ulid::new().to_string();
        let identity = RunIdentity {
            run_id: run_id.clone(),
            account_id: "00000000-0000-4000-8000-000000000001".into(),
            workspace_id: "00000000-0000-4000-8000-000000000002".into(),
            app_id: "00000000-0000-4000-8000-000000000003".into(),
            function_id: "00000000-0000-4000-8000-000000000004".into(),
        };
        let started_at = 1_800_000_000_000;
        start_run(&db, &identity, started_at - 10, started_at)
            .await
            .unwrap();
        let parent_span_id = "0123456789abcdef";
        let carrier = format!(
            r#"{{"ctx":{{"sid":"{parent_span_id}","traceparent":"00-{}-{parent_span_id}-01"}},"ts":"0001-01-01T00:00:00Z"}}"#,
            trace_id(&run_id)
        );
        let failed_output = r#"{"error":{"error":"nope!","name":"Error","message":"nope!"}}"#;
        let completed_output = r#"{"data":true}"#;
        for (attempt, status, output, is_function_output, retryable, response_status) in [
            (
                0,
                ExecutionAttemptStatus::Completed,
                None,
                false,
                false,
                206,
            ),
            (
                1,
                ExecutionAttemptStatus::Errored,
                Some(failed_output),
                true,
                true,
                500,
            ),
            (
                2,
                ExecutionAttemptStatus::Completed,
                Some(completed_output),
                true,
                false,
                200,
            ),
            (
                3,
                ExecutionAttemptStatus::Errored,
                Some(failed_output),
                false,
                true,
                500,
            ),
        ] {
            enqueue_execution_attempt_trace_receipt(
                &db,
                &identity,
                ExecutionAttempt {
                    group_id: "stable-group",
                    user_otel_ctx: &carrier,
                    attempt,
                    started_at_ms: started_at + i64::from(attempt) * 100,
                    ended_at_ms: started_at + i64::from(attempt) * 100 + 50,
                    status,
                    output,
                    is_function_output,
                    retryable,
                    response_status_code: Some(response_status),
                    response_output_size: output.map_or(0, str::len),
                },
            )
            .await
            .unwrap();
        }
        assert_eq!(
            project_pending_trace_receipts(&db, &run_id).await.unwrap(),
            4
        );
        assert_eq!(
            project_pending_trace_receipts(&db, &run_id).await.unwrap(),
            0
        );

        let parent: (String, String, String, Option<String>) = sqlx::query_as(
            r#"SELECT name, parent_span_id, status,
                      json_extract(attributes, '$."group.id"')
               FROM spans WHERE run_id = ? AND span_id = ?"#,
        )
        .bind(&run_id)
        .bind(parent_span_id)
        .fetch_one(&db)
        .await
        .unwrap();
        assert_eq!(parent.0, "executor.step.discovery");
        assert_eq!(parent.1, root_span_id(&run_id));
        assert_eq!(parent.2, "Queued");
        assert_eq!(parent.3.as_deref(), Some("stable-group"));

        let rows = sqlx::query(
            r#"SELECT span_id, name, parent_span_id, status, output,
                      json_extract(attributes, '$."step.attempt"') AS attempt,
                      json_extract(attributes, '$."output.id"') AS output_id,
                      json_extract(attributes, '$."is.function.output"') AS is_output
               FROM spans WHERE run_id = ? AND name = 'executor.execution'
               ORDER BY attempt"#,
        )
        .bind(&run_id)
        .fetch_all(&db)
        .await
        .unwrap();
        assert_eq!(rows.len(), 4);
        for (index, row) in rows.iter().enumerate() {
            let attempt = index as u32;
            let expected_id = execution_attempt_span_id("stable-group", attempt);
            let span_id: String = row.try_get("span_id").unwrap();
            let name: String = row.try_get("name").unwrap();
            let parent: Option<String> = row.try_get("parent_span_id").unwrap();
            let status: String = row.try_get("status").unwrap();
            let output: Option<String> = row.try_get("output").unwrap();
            let stored_attempt: i64 = row.try_get("attempt").unwrap();
            let output_id: Option<String> = row.try_get("output_id").unwrap();
            let is_output: Option<i64> = row.try_get("is_output").unwrap();
            assert_eq!(span_id, expected_id);
            assert_eq!(name, "executor.execution");
            assert_eq!(parent.as_deref(), Some(parent_span_id));
            assert_eq!(stored_attempt, i64::from(attempt));
            let expected_status = ["Completed", "Errored", "Completed", "Errored"][index];
            assert_eq!(status, expected_status);
            if attempt == 0 {
                assert_eq!(is_output, None);
                assert_eq!(output_id, None);
                assert_eq!(output, None);
                continue;
            }
            assert_eq!(
                is_output,
                [None, Some(1), Some(1), None][index],
                "only function-level attempts receive the function-output marker"
            );
            assert_eq!(
                output_id.as_deref(),
                Some(span_output_id(&run_id, &trace_id(&run_id), &span_id).as_str())
            );
            assert_eq!(
                output.as_deref(),
                Some(if attempt == 1 || attempt == 3 {
                    failed_output
                } else {
                    completed_output
                })
            );
        }
        let receipts: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_run_trace_receipts WHERE run_id = ?")
                .bind(&run_id)
                .fetch_one(&db)
                .await
                .unwrap();
        assert_eq!(receipts, 0);
    }

    #[tokio::test]
    async fn invoke_trace_finishes_once_with_separate_result_and_timeout_status() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&db).await.unwrap();
        let run_id = Ulid::new().to_string();
        let identity = RunIdentity {
            run_id: run_id.clone(),
            account_id: "00000000-0000-4000-8000-000000000001".into(),
            workspace_id: "00000000-0000-4000-8000-000000000002".into(),
            app_id: "00000000-0000-4000-8000-000000000003".into(),
            function_id: "00000000-0000-4000-8000-000000000004".into(),
        };
        let started_at = 1_800_000_000_000;
        start_run(&db, &identity, started_at - 10, started_at)
            .await
            .unwrap();
        let invoked_run_id = Ulid::new().to_string();
        {
            let mut connection = db.acquire().await.unwrap();
            let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
            record_invoke_waiting_in(
                &mut transaction,
                &identity,
                "invoke-result",
                "invoke child",
                &format!("{run_id}.invoke-result"),
                "child-function",
                1,
                started_at + 30_000,
                "01ARZ3NDEKTSV4RRFFQ69G5FAV",
                Some(&invoked_run_id),
                started_at,
            )
            .await
            .unwrap();
            transaction.commit().await.unwrap();
        }
        let output = r#"{"data":{"child":true}}"#;
        {
            let mut connection = db.acquire().await.unwrap();
            let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
            assert!(
                finish_invoke_step_in(
                    &mut transaction,
                    &run_id,
                    "invoke-result",
                    &format!("{run_id}.invoke-result"),
                    started_at + 500,
                    Some("01ARZ3NDEKTSV4RRFFQ69G5FAV"),
                    Some(&invoked_run_id),
                    false,
                    false,
                    output,
                )
                .await
                .unwrap()
            );
            transaction.commit().await.unwrap();
        }
        {
            let mut connection = db.acquire().await.unwrap();
            let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
            assert!(
                !finish_invoke_step_in(
                    &mut transaction,
                    &run_id,
                    "invoke-result",
                    &format!("{run_id}.invoke-result"),
                    started_at + 500,
                    Some("01ARZ3NDEKTSV4RRFFQ69G5FAV"),
                    Some(&invoked_run_id),
                    false,
                    false,
                    output,
                )
                .await
                .unwrap()
            );
            transaction.commit().await.unwrap();
        }
        let completed: (String, String, String, String, i64) = sqlx::query_as(
            r#"SELECT status, output,
                      json_extract(attributes, '$."dynamic.status"'),
                      json_extract(attributes, '$."step.invoke.run.id"'),
                      json_extract(attributes, '$."step.attempt"')
               FROM spans WHERE run_id = ? AND json_extract(attributes, '$."step.id"') = 'invoke-result'"#,
        )
        .bind(&run_id)
        .fetch_one(&db)
        .await
        .unwrap();
        assert_eq!(completed.0, "Completed");
        assert_eq!(completed.1, output);
        assert_eq!(completed.2, "Completed");
        assert_eq!(completed.3, invoked_run_id);
        assert_eq!(completed.4, 1);

        {
            let mut connection = db.acquire().await.unwrap();
            let mut transaction = connection.begin_with("BEGIN IMMEDIATE").await.unwrap();
            record_invoke_waiting_in(
                &mut transaction,
                &identity,
                "invoke-timeout",
                "invoke timeout",
                &format!("{run_id}.invoke-timeout"),
                "child-function",
                0,
                started_at + 30_000,
                "01ARZ3NDEKTSV4RRFFQ69G5FAV",
                None,
                started_at + 1,
            )
            .await
            .unwrap();
            assert!(
                finish_invoke_step_in(
                    &mut transaction,
                    &run_id,
                    "invoke-timeout",
                    &format!("{run_id}.invoke-timeout"),
                    started_at + 30_000,
                    None,
                    None,
                    true,
                    true,
                    r#"{"error":{"name":"InngestInvokeTimeoutError","message":"Timed out waiting for invoked function to complete"}}"#,
                )
                .await
                .unwrap()
            );
            transaction.commit().await.unwrap();
        }
        let timeout: (String, String, i64) = sqlx::query_as(
            r#"SELECT status, json_extract(attributes, '$."dynamic.status"'),
                      json_extract(attributes, '$."step.wait.expired"')
               FROM spans WHERE run_id = ? AND json_extract(attributes, '$."step.id"') = 'invoke-timeout'"#,
        )
        .bind(&run_id)
        .fetch_one(&db)
        .await
        .unwrap();
        assert_eq!(timeout, ("TimedOut".into(), "Errored".into(), 1));
    }

    #[tokio::test]
    async fn error_step_trace_uses_go_retry_and_finalized_identities() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&db).await.unwrap();
        let run_id = Ulid::new().to_string();
        let identity = RunIdentity {
            run_id: run_id.clone(),
            account_id: "00000000-0000-4000-8000-000000000001".into(),
            workspace_id: "00000000-0000-4000-8000-000000000002".into(),
            app_id: "00000000-0000-4000-8000-000000000003".into(),
            function_id: "00000000-0000-4000-8000-000000000004".into(),
        };
        let started_at = 1_800_000_000_000;
        start_run(&db, &identity, started_at - 10, started_at)
            .await
            .unwrap();
        let retry_output = r#"{"error":{"name":"Error","message":"retry"}}"#;
        let failed_output = r#"{"error":{"name":"Error","message":"failed"}}"#;

        record_error_step(
            &db,
            &identity,
            "retry-step",
            "retry step",
            "StepError",
            0,
            started_at + 1,
            started_at + 2,
            StepErrorStatus::Errored,
            Some(retry_output),
        )
        .await
        .unwrap();
        // A replay of this response keeps one attempt span and its output.
        record_error_step(
            &db,
            &identity,
            "retry-step",
            "retry step",
            "StepError",
            0,
            started_at + 1,
            started_at + 2,
            StepErrorStatus::Errored,
            Some(retry_output),
        )
        .await
        .unwrap();
        record_error_step(
            &db,
            &identity,
            "failed-step",
            "failed step",
            "StepFailed",
            3,
            started_at + 3,
            started_at + 4,
            StepErrorStatus::Failed,
            Some(failed_output),
        )
        .await
        .unwrap();

        let rows: Vec<(String, String, String, String, Option<String>, String)> = sqlx::query_as(
            r#"SELECT span_id, status,
                      json_extract(attributes, '$."step.id"'),
                      json_extract(attributes, '$."step.op"'), output,
                      json_extract(attributes, '$."output.id"')
               FROM spans WHERE run_id = ? AND parent_span_id IS NOT NULL
               ORDER BY start_time, span_id"#,
        )
        .bind(&run_id)
        .fetch_all(&db)
        .await
        .unwrap();
        assert_eq!(rows.len(), 2);
        let retry_span = retry_step_span_id("retry-step", 0);
        assert_eq!(rows[0].0, retry_span);
        assert_eq!(rows[0].1, "Errored");
        assert_eq!(rows[0].2, "retry-step");
        assert_eq!(rows[0].3, "StepError");
        assert_eq!(rows[0].4.as_deref(), Some(retry_output));
        assert_eq!(
            rows[0].5,
            span_output_id(&run_id, &trace_id(&run_id), &retry_span)
        );

        let finalized_span = step_span_id("failed-step", 0, false);
        assert_eq!(rows[1].0, finalized_span);
        assert_eq!(rows[1].1, "Failed");
        assert_eq!(rows[1].2, "failed-step");
        assert_eq!(rows[1].3, "StepFailed");
        assert_eq!(rows[1].4.as_deref(), Some(failed_output));
        assert_eq!(
            rows[1].5,
            span_output_id(&run_id, &trace_id(&run_id), &finalized_span)
        );
    }

    #[tokio::test]
    async fn grouped_step_retry_receipt_replay_keeps_one_attempt_and_shared_group_id() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&db).await.unwrap();
        let run_id = Ulid::new().to_string();
        let identity = RunIdentity {
            run_id: run_id.clone(),
            account_id: "00000000-0000-4000-8000-000000000001".into(),
            workspace_id: "00000000-0000-4000-8000-000000000002".into(),
            app_id: "00000000-0000-4000-8000-000000000003".into(),
            function_id: "00000000-0000-4000-8000-000000000004".into(),
        };
        let started_at = 1_800_000_000_000;
        let group_id = "test-step-group";
        start_run(&db, &identity, started_at - 10, started_at)
            .await
            .unwrap();

        for attempt in [0, 0, 1] {
            let started = started_at + i64::from(attempt) * 2 + 1;
            enqueue_step_error_trace_receipt(
                &db,
                &identity,
                Some(group_id),
                "retry-step",
                "retry step",
                "StepError",
                attempt,
                started,
                started + 1,
                StepErrorStatus::Errored,
                r#"{"error":{"name":"Error","message":"retry"}}"#,
            )
            .await
            .unwrap();
        }
        enqueue_step_run_trace_receipt(
            &db,
            &identity,
            Some(group_id),
            "retry-step",
            "retry step",
            "StepRun",
            2,
            started_at + 5,
            started_at + 6,
            Some(r#"{"answer":"done"}"#),
        )
        .await
        .unwrap();
        assert_eq!(
            project_pending_trace_receipts(&db, &run_id).await.unwrap(),
            3
        );

        let rows: Vec<(String, String, String, String)> = sqlx::query_as(
            r#"SELECT span_id, status,
                      json_extract(attributes, '$."step.id"'),
                      json_extract(attributes, '$."sys.step.group.id"')
               FROM spans WHERE run_id = ? AND parent_span_id IS NOT NULL
               ORDER BY start_time, span_id"#,
        )
        .bind(&run_id)
        .fetch_all(&db)
        .await
        .unwrap();
        assert_eq!(rows.len(), 3, "replay keeps one row per attempt");
        assert_eq!(rows[0].1, "Errored");
        assert_eq!(rows[1].1, "Errored");
        assert_eq!(rows[2].1, "Completed");
        assert!(rows.iter().all(|row| row.2 == "retry-step"));
        assert!(rows.iter().all(|row| row.3 == group_id));
    }

    #[tokio::test]
    async fn gateway_receipts_project_completed_retry_and_failed_statuses() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&db).await.unwrap();
        let run_id = Ulid::new().to_string();
        let identity = RunIdentity {
            run_id: run_id.clone(),
            account_id: "00000000-0000-4000-8000-000000000001".into(),
            workspace_id: "00000000-0000-4000-8000-000000000002".into(),
            app_id: "00000000-0000-4000-8000-000000000003".into(),
            function_id: "00000000-0000-4000-8000-000000000004".into(),
        };
        let started_at = 1_800_000_000_000;
        start_run(&db, &identity, started_at - 10, started_at)
            .await
            .unwrap();

        enqueue_step_run_trace_receipt(
            &db,
            &identity,
            Some("gateway-group"),
            "gateway-success",
            "gateway success",
            "Gateway",
            0,
            started_at + 1,
            started_at + 2,
            Some(r#"{"data":{"status_code":200,"body":"{}"}}"#),
        )
        .await
        .unwrap();
        enqueue_step_error_trace_receipt(
            &db,
            &identity,
            Some("gateway-group"),
            "gateway-retry",
            "gateway retry",
            "AIGateway",
            0,
            started_at + 3,
            started_at + 4,
            StepErrorStatus::Errored,
            r#"{"error":{"name":"AIGatewayError","message":"retry"}}"#,
        )
        .await
        .unwrap();
        enqueue_step_error_trace_receipt(
            &db,
            &identity,
            Some("gateway-group"),
            "gateway-failed",
            "gateway failed",
            "Gateway",
            1,
            started_at + 5,
            started_at + 6,
            StepErrorStatus::Failed,
            r#"{"error":{"name":"GatewayError","message":"failed"}}"#,
        )
        .await
        .unwrap();

        assert_eq!(
            project_pending_trace_receipts(&db, &run_id).await.unwrap(),
            3
        );
        let rows: Vec<(String, String, String)> = sqlx::query_as(
            r#"SELECT status,
                      json_extract(attributes, '$."step.op"'),
                      json_extract(attributes, '$."step.id"')
               FROM spans WHERE run_id = ? AND parent_span_id IS NOT NULL
               ORDER BY start_time, span_id"#,
        )
        .bind(&run_id)
        .fetch_all(&db)
        .await
        .unwrap();
        assert_eq!(
            rows,
            [
                (
                    "Completed".into(),
                    "Gateway".into(),
                    "gateway-success".into()
                ),
                ("Errored".into(), "AIGateway".into(), "gateway-retry".into()),
                ("Failed".into(), "Gateway".into(), "gateway-failed".into()),
            ]
        );
    }

    #[tokio::test]
    async fn trace_receipt_survives_projection_failure_and_replays_idempotently() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&db).await.unwrap();
        let run_id = Ulid::new().to_string();
        let identity = RunIdentity {
            run_id: run_id.clone(),
            account_id: "00000000-0000-4000-8000-000000000001".into(),
            workspace_id: "00000000-0000-4000-8000-000000000002".into(),
            app_id: "00000000-0000-4000-8000-000000000003".into(),
            function_id: "00000000-0000-4000-8000-000000000004".into(),
        };
        let started_at = 1_800_000_000_000;
        start_run(&db, &identity, started_at - 10, started_at)
            .await
            .unwrap();
        for _ in 0..2 {
            enqueue_step_run_trace_receipt(
                &db,
                &identity,
                None,
                "durable-step",
                "durable step",
                "StepRun",
                2,
                started_at + 10,
                started_at + 20,
                Some(r#"{"answer":42}"#),
            )
            .await
            .unwrap();
        }
        let receipts: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_run_trace_receipts WHERE run_id = ?")
                .bind(&run_id)
                .fetch_one(&db)
                .await
                .unwrap();
        assert_eq!(receipts, 1, "replayed accepted output has one receipt");

        let other_run_id = Ulid::new().to_string();
        let other_identity = RunIdentity {
            run_id: other_run_id.clone(),
            ..identity.clone()
        };
        enqueue_step_run_trace_receipt(
            &db,
            &other_identity,
            None,
            "other-step",
            "other step",
            "StepRun",
            0,
            started_at + 30,
            started_at + 40,
            Some(r#"{"answer":43}"#),
        )
        .await
        .unwrap();
        let mut expected_runs = [run_id.clone(), other_run_id].to_vec();
        expected_runs.sort();
        let first_page = pending_trace_receipt_run_page(&db, None, 1).await.unwrap();
        assert_eq!(first_page, [expected_runs[0].clone()]);
        let second_page = pending_trace_receipt_run_page(&db, Some(&first_page[0]), 1)
            .await
            .unwrap();
        assert_eq!(second_page, [expected_runs[1].clone()]);
        assert!(
            pending_trace_receipt_run_page(&db, Some(&second_page[0]), 1)
                .await
                .unwrap()
                .is_empty()
        );

        sqlx::query(
            "CREATE TRIGGER reject_trace_receipt_span BEFORE INSERT ON spans
             WHEN NEW.name = 'executor.step'
             BEGIN SELECT RAISE(ABORT, 'injected span projection failure'); END",
        )
        .execute(&db)
        .await
        .unwrap();
        assert!(project_pending_trace_receipts(&db, &run_id).await.is_err());
        let retained: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_run_trace_receipts WHERE run_id = ?")
                .bind(&run_id)
                .fetch_one(&db)
                .await
                .unwrap();
        assert_eq!(retained, 1, "failed projection must keep its receipt");
        sqlx::query("DROP TRIGGER reject_trace_receipt_span")
            .execute(&db)
            .await
            .unwrap();

        assert_eq!(
            project_pending_trace_receipts(&db, &run_id).await.unwrap(),
            1
        );
        assert_eq!(
            project_pending_trace_receipts(&db, &run_id).await.unwrap(),
            0
        );
        let row: (String, String, String, Option<String>, String) = sqlx::query_as(
            r#"SELECT span_id, status, json_extract(attributes, '$."step.op"'), output,
                      json_extract(attributes, '$."output.id"')
               FROM spans WHERE run_id = ? AND json_extract(attributes, '$."step.id"') = 'durable-step'"#,
        )
        .bind(&run_id)
        .fetch_one(&db)
        .await
        .unwrap();
        assert_eq!(row.0, step_span_id("durable-step", 0, false));
        assert_eq!(row.1, "Completed");
        assert_eq!(row.2, "StepRun");
        assert_eq!(row.3.as_deref(), Some(r#"{"answer":42}"#));
        assert_eq!(row.4, span_output_id(&run_id, &trace_id(&run_id), &row.0));
        let pending: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_run_trace_receipts WHERE run_id = ?")
                .bind(&run_id)
                .fetch_one(&db)
                .await
                .unwrap();
        assert_eq!(pending, 0);
    }

    #[tokio::test]
    async fn trace_receipts_cover_sdk_body_and_four_mib_output_bounds() {
        use sdk_transport::sdk_http::{MAX_SDK_RESPONSE_BODY_SIZE, SdkHttpResponse};
        use sdk_transport::sdk_response::{SdkDisposition, decode};

        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&db).await.unwrap();
        let run_id = Ulid::new().to_string();
        let identity = RunIdentity {
            run_id: run_id.clone(),
            account_id: "00000000-0000-4000-8000-000000000001".into(),
            workspace_id: "00000000-0000-4000-8000-000000000002".into(),
            app_id: "00000000-0000-4000-8000-000000000003".into(),
            function_id: "00000000-0000-4000-8000-000000000004".into(),
        };
        let now_ms = 1_800_000_000_000;
        start_run(&db, &identity, now_ms - 10, now_ms)
            .await
            .unwrap();

        // The name is admitted as part of the bounded SDK response and is
        // copied into the persisted span attributes. The old 1.1 MB receipt
        // check rejected otherwise valid executions with large metadata.
        // JSON string escaping consumes two source bytes per backslash and the
        // receipt stores the serialized attributes inside another JSON string.
        let display_name = "\\".repeat(3_900_000);
        let display_json = serde_json::to_string(&display_name).unwrap();
        let metadata_body = format!(
            r#"{{"op":"StepRun","id":"metadata-step","name":"short","displayName":{display_json},"data":null}}"#
        );
        assert!(metadata_body.len() <= MAX_SDK_RESPONSE_BODY_SIZE);
        let decoded = decode(SdkHttpResponse {
            status: 206,
            body: metadata_body.into_bytes(),
            sdk_version: Some("inngest-js:v3.0.0".into()),
            request_version: 2,
            is_sdk: true,
            no_retry: false,
            retry_after: None,
            retry_at_ms: None,
            content_type: Some("application/json".into()),
        })
        .unwrap();
        let SdkDisposition::StepRun(metadata_op) = decoded.disposition else {
            panic!("expected a real StepRun response");
        };
        enqueue_step_run_trace_receipt(
            &db,
            &identity,
            None,
            &metadata_op.id,
            metadata_op
                .display_name
                .as_deref()
                .unwrap_or(&metadata_op.name),
            &metadata_op.op,
            0,
            now_ms + 1,
            now_ms + 2,
            metadata_op.data.as_ref().map(|data| data.get()),
        )
        .await
        .unwrap();
        let metadata_bytes: i64 = sqlx::query_scalar(
            "SELECT length(CAST(payload AS BLOB)) FROM native_run_trace_receipts
             WHERE run_id = ? AND receipt_key = ?",
        )
        .bind(&run_id)
        .bind(step_span_id("metadata-step", 0, false))
        .fetch_one(&db)
        .await
        .unwrap();
        assert!(metadata_bytes > 15_000_000);
        assert!(metadata_bytes as usize <= MAX_TRACE_RECEIPT_PAYLOAD_BYTES);

        // Build a real accepted StepRun whose wrapped output lands exactly on
        // the 4 MiB Go/native output limit. The raw JSON value is backslash
        // heavy so receipt JSON string escaping expands it close to 2x.
        let output_limit = native_step_state::MAX_STEP_OUTPUT;
        let output_prefix = b"{\"data\":".len();
        let data_len = output_limit - output_prefix - 1;
        let data_inner_len = data_len - 2;
        let data = format!(
            "\"{}{}\"",
            "\\\\".repeat(data_inner_len / 2),
            "x".repeat(data_inner_len % 2)
        );
        assert_eq!(data.len(), data_len);
        let exact_body = format!(
            r#"{{"op":"StepRun","id":"max-output-step","name":"max output","data":{data}}}"#
        );
        assert!(exact_body.len() <= MAX_SDK_RESPONSE_BODY_SIZE);
        let decoded = decode(SdkHttpResponse {
            status: 206,
            body: exact_body.into_bytes(),
            sdk_version: Some("inngest-js:v3.0.0".into()),
            request_version: 2,
            is_sdk: true,
            no_retry: false,
            retry_after: None,
            retry_at_ms: None,
            content_type: Some("application/json".into()),
        })
        .unwrap();
        let SdkDisposition::StepRun(max_output_op) = decoded.disposition else {
            panic!("expected a real StepRun response at the output boundary");
        };
        assert_eq!(max_output_op.output().len(), output_limit);
        enqueue_step_run_trace_receipt(
            &db,
            &identity,
            None,
            &max_output_op.id,
            &max_output_op.name,
            &max_output_op.op,
            0,
            now_ms + 3,
            now_ms + 4,
            max_output_op.data.as_ref().map(|data| data.get()),
        )
        .await
        .unwrap();
        let escaped_bytes: i64 = sqlx::query_scalar(
            "SELECT length(CAST(payload AS BLOB)) FROM native_run_trace_receipts
             WHERE run_id = ? AND receipt_key = ?",
        )
        .bind(&run_id)
        .bind(step_span_id("max-output-step", 0, false))
        .fetch_one(&db)
        .await
        .unwrap();
        assert!(escaped_bytes as usize > output_limit * 2 - 1024);
        assert!(escaped_bytes as usize <= MAX_TRACE_RECEIPT_PAYLOAD_BYTES);

        // StepError has the same output admission bound. Its generated error
        // wrapper is persisted in the receipt, so exercise its marshalled
        // shape at the exact limit as well.
        let error_prefix = b"{\"error\":{\"name\":\"Error\",\"message\":\"".len();
        let error_suffix = b"\"}}".len();
        let message_bytes = output_limit - error_prefix - error_suffix;
        let message = format!(
            "{}{}",
            "\\".repeat(message_bytes / 2),
            "x".repeat(message_bytes % 2)
        );
        let message_json = serde_json::to_string(&message).unwrap();
        let error_body = format!(
            r#"{{"op":"StepError","id":"max-error-step","name":"max error","error":{{"name":"Error","message":{message_json}}}}}"#
        );
        assert!(error_body.len() <= MAX_SDK_RESPONSE_BODY_SIZE);
        let decoded = decode(SdkHttpResponse {
            status: 206,
            body: error_body.into_bytes(),
            sdk_version: Some("inngest-js:v3.0.0".into()),
            request_version: 2,
            is_sdk: true,
            no_retry: false,
            retry_after: None,
            retry_at_ms: None,
            content_type: Some("application/json".into()),
        })
        .unwrap();
        let SdkDisposition::StepError(max_error_op) = decoded.disposition else {
            panic!("expected a real StepError response at the output boundary");
        };
        let error_output = String::from_utf8(max_error_op.output()).unwrap();
        assert_eq!(error_output.len(), output_limit);
        enqueue_step_error_trace_receipt(
            &db,
            &identity,
            None,
            &max_error_op.id,
            &max_error_op.name,
            &max_error_op.op,
            0,
            now_ms + 5,
            now_ms + 6,
            StepErrorStatus::Errored,
            &error_output,
        )
        .await
        .unwrap();
        let escaped_error_bytes: i64 = sqlx::query_scalar(
            "SELECT length(CAST(payload AS BLOB)) FROM native_run_trace_receipts
             WHERE run_id = ? AND receipt_key = ?",
        )
        .bind(&run_id)
        .bind(retry_step_span_id("max-error-step", 0))
        .fetch_one(&db)
        .await
        .unwrap();
        assert!(escaped_error_bytes as usize > output_limit * 2 - 1024);
        assert!(escaped_error_bytes as usize <= MAX_TRACE_RECEIPT_PAYLOAD_BYTES);

        assert_eq!(
            project_pending_trace_receipts(&db, &run_id).await.unwrap(),
            3
        );
        let outputs: Vec<(String, Option<String>)> = sqlx::query_as(
            "SELECT json_extract(attributes, '$.\"step.id\"'), output FROM spans
             WHERE run_id = ? AND name = 'executor.step' ORDER BY start_time",
        )
        .bind(&run_id)
        .fetch_all(&db)
        .await
        .unwrap();
        assert_eq!(outputs.len(), 3);
        assert_eq!(outputs[0].0, "metadata-step");
        assert_eq!(outputs[1].0, "max-output-step");
        assert_eq!(
            outputs[1].1.as_deref(),
            max_output_op.data.as_ref().map(|d| d.get())
        );
        assert_eq!(outputs[2].0, "max-error-step");
        assert_eq!(outputs[2].1.as_deref(), Some(error_output.as_str()));
    }

    #[tokio::test]
    async fn replay_rejects_receipts_with_tampered_identity_or_span_seed() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&db).await.unwrap();
        let run_id = Ulid::new().to_string();
        let identity = RunIdentity {
            run_id: run_id.clone(),
            account_id: "00000000-0000-4000-8000-000000000001".into(),
            workspace_id: "00000000-0000-4000-8000-000000000002".into(),
            app_id: "00000000-0000-4000-8000-000000000003".into(),
            function_id: "00000000-0000-4000-8000-000000000004".into(),
        };
        let now_ms = 1_800_000_000_000;
        start_run(&db, &identity, now_ms - 10, now_ms)
            .await
            .unwrap();
        enqueue_step_run_trace_receipt(
            &db,
            &identity,
            None,
            "receipt-step",
            "receipt step",
            "StepRun",
            0,
            now_ms + 1,
            now_ms + 2,
            Some("{\"ok\":true}"),
        )
        .await
        .unwrap();

        sqlx::query(
            "UPDATE native_run_trace_receipts
             SET payload = json_set(payload, '$.identity.account_id', ?)
             WHERE run_id = ?",
        )
        .bind("00000000-0000-4000-8000-000000000099")
        .bind(&run_id)
        .execute(&db)
        .await
        .unwrap();
        assert!(project_pending_trace_receipts(&db, &run_id).await.is_err());
        let spans: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM spans WHERE run_id = ? AND name = 'executor.step'",
        )
        .bind(&run_id)
        .fetch_one(&db)
        .await
        .unwrap();
        assert_eq!(spans, 0, "cross-account receipt must not project a span");

        let mut receipt: serde_json::Value = serde_json::from_str(
            &sqlx::query_scalar::<_, String>(
                "SELECT payload FROM native_run_trace_receipts WHERE run_id = ?",
            )
            .bind(&run_id)
            .fetch_one(&db)
            .await
            .unwrap(),
        )
        .unwrap();
        receipt["identity"]["account_id"] = serde_json::json!(&identity.account_id);
        let mut attributes: serde_json::Value = serde_json::from_str(
            receipt["attributes"]
                .as_str()
                .expect("attributes are a JSON string"),
        )
        .unwrap();
        attributes["step.id"] = serde_json::json!("tampered-step-seed");
        receipt["attributes"] = serde_json::json!(serde_json::to_string(&attributes).unwrap());
        sqlx::query("UPDATE native_run_trace_receipts SET payload = ? WHERE run_id = ?")
            .bind(serde_json::to_string(&receipt).unwrap())
            .bind(&run_id)
            .execute(&db)
            .await
            .unwrap();
        assert!(project_pending_trace_receipts(&db, &run_id).await.is_err());
        let spans_after_seed_tamper: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM spans WHERE run_id = ? AND name = 'executor.step'",
        )
        .bind(&run_id)
        .fetch_one(&db)
        .await
        .unwrap();
        assert_eq!(
            spans_after_seed_tamper, 0,
            "receipt span ID must be derived from its original step ID"
        );
        let receipts: i64 =
            sqlx::query_scalar("SELECT count(*) FROM native_run_trace_receipts WHERE run_id = ?")
                .bind(&run_id)
                .fetch_one(&db)
                .await
                .unwrap();
        assert_eq!(
            receipts, 1,
            "rejected receipt remains available for diagnosis"
        );
    }

    #[tokio::test]
    async fn cancellation_keeps_a_real_unfinished_step_plan_without_output() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&db).await.unwrap();
        let run_id = Ulid::new().to_string();
        let identity = RunIdentity {
            run_id: run_id.clone(),
            account_id: "00000000-0000-4000-8000-000000000001".into(),
            workspace_id: "00000000-0000-4000-8000-000000000002".into(),
            app_id: "00000000-0000-4000-8000-000000000003".into(),
            function_id: "00000000-0000-4000-8000-000000000004".into(),
        };
        let started_at = 1_800_000_000_000;
        start_run(&db, &identity, started_at - 10, started_at)
            .await
            .unwrap();
        record_step_planned(&db, &identity, "next", "next step", started_at + 1)
            .await
            .unwrap();

        finish_run(&db, &run_id, RUN_CANCELLED, started_at + 2, None)
            .await
            .unwrap();

        let row: (String, Option<String>, String) = sqlx::query_as(
            r#"SELECT spans.status, spans.output,
                      json_extract(spans.attributes, '$."step.op"')
               FROM spans WHERE run_id = ? AND json_extract(attributes, '$."step.id"') = 'next'"#,
        )
        .bind(&run_id)
        .fetch_one(&db)
        .await
        .unwrap();
        assert_eq!(row.0, "Queued");
        assert_eq!(row.1, None);
        assert_eq!(row.2, "StepPlanned");

        let root_status: String = sqlx::query_scalar(
            "SELECT status FROM spans WHERE run_id = ? AND parent_span_id IS NULL",
        )
        .bind(&run_id)
        .fetch_one(&db)
        .await
        .unwrap();
        assert_eq!(root_status, "Cancelled");
        let root_output: (Option<String>, Option<String>) = sqlx::query_as(
            r#"SELECT output, json_extract(attributes, '$."output.id"')
               FROM spans WHERE run_id = ? AND parent_span_id IS NULL"#,
        )
        .bind(&run_id)
        .fetch_one(&db)
        .await
        .unwrap();
        assert_eq!(root_output, (None, None));
        let finalization_children: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM spans WHERE run_id = ? AND name = 'Finalization'",
        )
        .bind(&run_id)
        .fetch_one(&db)
        .await
        .unwrap();
        assert_eq!(
            finalization_children, 0,
            "cancellation keeps its real child steps and must not invent a function-output span"
        );
    }

    #[tokio::test]
    async fn terminal_finalization_child_is_output_bound_and_idempotent() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&db).await.unwrap();
        let run_id = Ulid::new().to_string();
        let identity = RunIdentity {
            run_id: run_id.clone(),
            account_id: "00000000-0000-4000-8000-000000000001".into(),
            workspace_id: "00000000-0000-4000-8000-000000000002".into(),
            app_id: "00000000-0000-4000-8000-000000000003".into(),
            function_id: "00000000-0000-4000-8000-000000000004".into(),
        };
        let started_at = 1_800_000_000_000;
        start_run(&db, &identity, started_at - 10, started_at)
            .await
            .unwrap();
        finish_run(&db, &run_id, RUN_COMPLETED, started_at + 100, Some(b"true"))
            .await
            .unwrap();
        // A terminal replay must not materialize another Finalization child.
        finish_run(&db, &run_id, RUN_COMPLETED, started_at + 100, Some(b"true"))
            .await
            .unwrap();

        let row: (String, String, String, String, String, String) = sqlx::query_as(
            r#"SELECT span_id, parent_span_id, name, status, output,
                      json_extract(attributes, '$."output.id"')
               FROM spans WHERE run_id = ? AND name = 'Finalization'"#,
        )
        .bind(&run_id)
        .fetch_one(&db)
        .await
        .unwrap();
        assert_eq!(
            row.0,
            deterministic_span_config(format!("finalization:{run_id}").as_bytes()).1
        );
        assert_eq!(row.1, root_span_id(&run_id));
        assert_eq!(row.2, "Finalization");
        assert_eq!(row.3, "Completed");
        assert_eq!(row.4, r#"{"data":true}"#);
        assert_eq!(row.5, span_output_id(&run_id, &trace_id(&run_id), &row.0));
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM spans WHERE run_id = ? AND name = 'Finalization'",
        )
        .bind(&run_id)
        .fetch_one(&db)
        .await
        .unwrap();
        assert_eq!(count, 1);
    }

    #[test]
    fn span_output_id_matches_go_json_identifier_encoding() {
        let run_id = Ulid::new().to_string();
        let trace_id = trace_id(&run_id);
        let span_id = "0123456789abcdef";
        let encoded = span_output_id(&run_id, &trace_id, span_id);
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .unwrap();
        let decoded = String::from_utf8(decoded).unwrap();
        assert_eq!(
            decoded,
            format!(
                "{{\"acctID\":\"00000000-0000-0000-0000-000000000000\",\"wsID\":\"00000000-0000-0000-0000-000000000000\",\"appID\":\"00000000-0000-0000-0000-000000000000\",\"fnID\":\"00000000-0000-0000-0000-000000000000\",\"tid\":\"{trace_id}\",\"sid\":\"{span_id}\",\"rid\":\"{run_id}\",\"preview\":true}}"
            )
        );
    }

    #[tokio::test]
    async fn failed_run_and_finalization_spans_use_the_terminal_error_payload() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&db).await.unwrap();
        let run_id = Ulid::new().to_string();
        let identity = RunIdentity {
            run_id: run_id.clone(),
            account_id: "00000000-0000-4000-8000-000000000001".into(),
            workspace_id: "00000000-0000-4000-8000-000000000002".into(),
            app_id: "00000000-0000-4000-8000-000000000003".into(),
            function_id: "00000000-0000-4000-8000-000000000004".into(),
        };
        let started_at = 1_800_000_000_000;
        start_run(&db, &identity, started_at - 10, started_at)
            .await
            .unwrap();
        let error_output = br#"{"message":"nope!","name":"Error"}"#;
        let mut tx = db.begin().await.unwrap();
        finish_run_with_error_in(
            &mut tx,
            &run_id,
            RUN_FAILED,
            started_at + 100,
            Some(br#""nope!""#),
            Some(error_output),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        let output: String = sqlx::query_scalar(
            "SELECT output FROM spans WHERE run_id = ? AND name = 'Finalization'",
        )
        .bind(&run_id)
        .fetch_one(&db)
        .await
        .unwrap();
        let wrapped_error = r#"{"error":{"message":"nope!","name":"Error"}}"#;
        assert_eq!(output, wrapped_error);
        let root: (Option<String>, Option<String>) = sqlx::query_as(
            r#"SELECT CAST(output AS TEXT), json_extract(attributes, '$."output.id"')
               FROM spans WHERE run_id = ? AND parent_span_id IS NULL"#,
        )
        .bind(&run_id)
        .fetch_one(&db)
        .await
        .unwrap();
        assert_eq!(root.0.as_deref(), Some(wrapped_error));
        assert_eq!(
            root.1.as_deref(),
            Some(span_output_id(&run_id, &trace_id(&run_id), &root_span_id(&run_id)).as_str())
        );
        let raw_trace_output: String =
            sqlx::query_scalar("SELECT CAST(output AS TEXT) FROM trace_runs WHERE run_id = ?")
                .bind(&run_id)
                .fetch_one(&db)
                .await
                .unwrap();
        assert_eq!(raw_trace_output, r#""nope!""#);
    }

    #[test]
    fn finalization_output_preserves_existing_error_envelopes() {
        assert_eq!(
            finalization_output(
                RUN_FAILED,
                br#"{"error":{"message":"already wrapped"}}"#,
                None,
            )
            .unwrap(),
            r#"{"error":{"message":"already wrapped"}}"#
        );
        assert_eq!(
            finalization_output(RUN_COMPLETED, b"[1,2]", None).unwrap(),
            r#"{"data":[1,2]}"#
        );
    }

    #[tokio::test]
    async fn terminal_finalization_reuses_a_preexisting_function_output_child() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&db).await.unwrap();
        let run_id = Ulid::new().to_string();
        let identity = RunIdentity {
            run_id: run_id.clone(),
            account_id: "00000000-0000-4000-8000-000000000001".into(),
            workspace_id: "00000000-0000-4000-8000-000000000002".into(),
            app_id: "00000000-0000-4000-8000-000000000003".into(),
            function_id: "00000000-0000-4000-8000-000000000004".into(),
        };
        let started_at = 1_800_000_000_000;
        start_run(&db, &identity, started_at - 10, started_at)
            .await
            .unwrap();
        let trace_id = trace_id(&run_id);
        let root_id = root_span_id(&run_id);
        let existing_id = deterministic_span_config(b"preexisting-function-output").1;
        let existing_output_id = span_output_id(&run_id, &trace_id, &existing_id);
        sqlx::query(
            "INSERT INTO spans
             (span_id, trace_id, parent_span_id, name, start_time, end_time,
              attributes, dynamic_span_id, account_id, app_id, function_id,
              run_id, env_id, output, status)
             VALUES (?, ?, ?, 'executor.nonstep', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'Completed')",
        )
        .bind(&existing_id)
        .bind(&trace_id)
        .bind(&root_id)
        .bind(sqlite_timestamp(started_at))
        .bind(sqlite_timestamp(started_at + 20))
        .bind(
            serde_json::json!({"is.function.output": true, "output.id": existing_output_id})
                .to_string(),
        )
        .bind(&existing_id)
        .bind(&identity.account_id)
        .bind(&identity.app_id)
        .bind(&identity.function_id)
        .bind(&run_id)
        .bind(&identity.workspace_id)
        .bind(r#"{"data":true}"#)
        .execute(&db)
        .await
        .unwrap();

        finish_run(&db, &run_id, RUN_COMPLETED, started_at + 100, Some(b"true"))
            .await
            .unwrap();
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM spans WHERE run_id = ? AND json_valid(attributes)
             AND json_extract(attributes, '$.\"is.function.output\"') = 1",
        )
        .bind(&run_id)
        .fetch_one(&db)
        .await
        .unwrap();
        assert_eq!(count, 1);
    }

    #[tokio::test]
    async fn due_sleep_finishes_its_persisted_span_by_run_and_step() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::migrations::migrate(&db).await.unwrap();
        let run_id = Ulid::new().to_string();
        let identity = RunIdentity {
            run_id: run_id.clone(),
            account_id: "00000000-0000-4000-8000-000000000001".into(),
            workspace_id: "00000000-0000-4000-8000-000000000002".into(),
            app_id: "00000000-0000-4000-8000-000000000003".into(),
            function_id: "00000000-0000-4000-8000-000000000004".into(),
        };
        let started_at = 1_800_000_000_000;
        start_run(&db, &identity, started_at - 10, started_at)
            .await
            .unwrap();
        record_waiting_step(
            &db,
            &identity,
            "sleep-step",
            "sleep step",
            2,
            started_at + 1,
            WaitingStep::Sleep {
                sleep_until_ms: started_at + 2_000,
            },
        )
        .await
        .unwrap();
        mark_step_waiting(&db, &run_id, "sleep-step", 2)
            .await
            .unwrap();
        let held_wake_at = started_at + 2_500;
        finish_held_step(&db, &run_id, "sleep-step", 0, held_wake_at)
            .await
            .unwrap();

        let row: (String, String, String, i64) = sqlx::query_as(
            r#"SELECT status, json_extract(attributes, '$."dynamic.status"'), end_time,
                      json_extract(attributes, '$."step.sleep_until_ms"')
               FROM spans WHERE run_id = ? AND json_extract(attributes, '$."step.id"') = 'sleep-step'"#,
        )
        .bind(&run_id)
        .fetch_one(&db)
        .await
        .unwrap();
        assert_eq!(row.0, "Completed");
        assert_eq!(row.1, "Completed");
        assert_eq!(row.2, sqlite_timestamp(held_wake_at));
        assert_eq!(row.3, started_at + 2_000);

        record_waiting_step(
            &db,
            &identity,
            "sleep-saved",
            "sleep saved",
            3,
            started_at + 3,
            WaitingStep::Sleep {
                sleep_until_ms: started_at + 2_003,
            },
        )
        .await
        .unwrap();
        mark_step_waiting(&db, &run_id, "sleep-saved", 3)
            .await
            .unwrap();
        let saved_wake_at = started_at + 2_507;
        finish_saved_sleep_steps(&db, &run_id, &["sleep-saved".to_owned()], saved_wake_at)
            .await
            .unwrap();
        let saved: (String, String, i64) = sqlx::query_as(
            r#"SELECT json_extract(attributes, '$."dynamic.status"'), end_time,
                      json_extract(attributes, '$."step.sleep_until_ms"') FROM spans
               WHERE run_id = ? AND json_extract(attributes, '$."step.id"') = 'sleep-saved'"#,
        )
        .bind(&run_id)
        .fetch_one(&db)
        .await
        .unwrap();
        assert_eq!(saved.0, "Completed");
        assert_eq!(saved.1, sqlite_timestamp(saved_wake_at));
        assert_eq!(saved.2, started_at + 2_003);
    }
}
