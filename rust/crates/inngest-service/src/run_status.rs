//! Native development read model, independent of Go history/trace APIs.
use axum::{
    Json,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use native_step_state::schedule::ScheduleSource;
use serde::Serialize;
use sqlx::{Connection, Row, SqliteConnection, SqlitePool};
use std::time::{Duration, Instant};

use crate::{AppState, api_error};

const READ_TIMEOUT: Duration = Duration::from_millis(500);
const BUSY_TIMEOUT: Duration = Duration::from_millis(100);

#[derive(Serialize)]
struct RunStatus {
    run_id: String,
    function_id: String,
    event_internal_id: String,
    status: String,
    schedule_outcome: Option<String>,
    blocked_reason: Option<String>,
    updated_at: String,
    finalization_reconciled: bool,
    /// Function output of a completed run (Go: function finished `data`).
    #[serde(skip_serializing_if = "Option::is_none")]
    output: Option<serde_json::Value>,
    /// Error of a failed run (Go: function finished `error`).
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<serde_json::Value>,
}

pub(super) async fn read(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
) -> Response {
    if !state.is_authorized(&headers) {
        return (StatusCode::UNAUTHORIZED, "Authentication failed\n").into_response();
    }
    let Some(run_bytes) = ulid_bytes(&run_id) else {
        return api_error(StatusCode::BAD_REQUEST, "invalid_request", "invalid run ID");
    };
    match tokio::time::timeout(READ_TIMEOUT, snapshot(&state.db, &run_id, &run_bytes)).await {
        Ok(Ok(Some(status))) => Json(status).into_response(),
        Ok(Ok(None)) => api_error(StatusCode::NOT_FOUND, "not_found", "run not found"),
        // Never expose SQL errors, retained source payloads or connection details.
        _ => api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "native run status is unavailable",
        ),
    }
}

// The exact uppercase Crockford representation is also the outbox dedupe key.
pub(crate) fn ulid_bytes(text: &str) -> Option<[u8; 16]> {
    const ALPHABET: &[u8] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";
    if text.len() != 26 || text.as_bytes()[0] > b'7' {
        return None;
    }
    let mut value = 0_u128;
    for byte in text.bytes() {
        let digit = ALPHABET.iter().position(|candidate| *candidate == byte)?;
        value = value.checked_mul(32)?.checked_add(digit as u128)?;
    }
    Some(value.to_be_bytes())
}

async fn snapshot(
    db: &SqlitePool,
    run_id: &str,
    run_bytes: &[u8; 16],
) -> Result<Option<RunStatus>, sqlx::Error> {
    let deadline = Instant::now() + READ_TIMEOUT;
    // A separate read-only connection avoids changing pooled connection pragmas
    // or waiting behind the service's single writer. No migration or network IO.
    let options = db
        .connect_options()
        .as_ref()
        .clone()
        .create_if_missing(false)
        .read_only(true)
        .pragma("query_only", "ON")
        .busy_timeout(BUSY_TIMEOUT);
    let mut connection = SqliteConnection::connect_with(&options).await?;
    // LIMIT bounds returned rows, not SQLite work on unindexed legacy tables.
    // Interrupt VM scans as well as bounding the async request's wall time.
    connection
        .lock_handle()
        .await?
        .set_progress_handler(1_000, move || Instant::now() < deadline);
    let mut tx = connection.begin().await?;
    let row = sqlx::query(
        "SELECT n.function_id, n.event_internal_id, n.status, n.updated_at,
                substr(n.blocked_reason, 1, 4097) AS blocked_reason,
                typeof(n.run_id) AS run_type, typeof(n.event_internal_id) AS event_type,
                o.id AS outbox_id, o.account_id, o.workspace_id, o.kind,
                CASE WHEN length(CAST(o.payload AS BLOB)) <= 1048576 THEN o.payload END AS payload,
                o.outcome, o.completed_at,
                substr(o.last_error, 1, 4097) AS last_error,
                substr(o.recovery_halt, 1, 4097) AS recovery_halt,
                f.run_id AS finalization_run, f.reconciled_at,
                CASE WHEN json_valid(f.payload) THEN json_extract(f.payload, '$.finish_output') END AS finish_output,
                CASE WHEN json_valid(f.payload) THEN json_extract(f.payload, '$.error_json') END AS error_json,
                EXISTS(SELECT 1 FROM native_recovery_blocks) AS globally_blocked,
                EXISTS(SELECT 1 FROM native_outbox WHERE recovery_halt IS NOT NULL) AS globally_halted
         FROM native_run_status n
         LEFT JOIN native_outbox o ON o.dedupe_key = ?
         LEFT JOIN native_finalizations f ON f.run_id = n.run_id
         WHERE n.run_id = ?",
    )
    .bind(format!("schedule:{run_id}"))
    .bind(run_bytes.as_slice())
    .fetch_optional(&mut *tx)
    .await?;
    let Some(row) = row else {
        tx.rollback().await?;
        return Ok(None);
    };
    let payload: String = row.try_get("payload")?;
    let source = ScheduleSource::from_bytes(payload.as_bytes()).map_err(|_| inconsistent())?;
    if let Some(internal) = source.internal() {
        crate::internal_source::load(&mut tx, internal, &payload, row.try_get("outbox_id")?)
            .await
            .map_err(|_| inconsistent())?;
    }
    let function_id: String = row.try_get("function_id")?;
    let event_bytes: Vec<u8> = row.try_get("event_internal_id")?;
    if row.try_get::<String, _>("run_type")? != "blob"
        || row.try_get::<String, _>("event_type")? != "blob"
        || source.identity().run_id != run_id
        || ulid_bytes(&source.identity().run_id).as_ref() != Some(run_bytes)
        || source.identity().function_id != function_id
        || ulid_bytes(source.internal_event_id())
            .as_ref()
            .map(|v| v.as_slice())
            != Some(event_bytes.as_slice())
        || row.try_get::<String, _>("account_id")? != source.identity().account_id
        || row.try_get::<String, _>("workspace_id")? != source.identity().env_id
        || row.try_get::<String, _>("kind")? != "schedule_run"
    {
        return Err(inconsistent());
    }

    let status: String = row.try_get("status")?;
    let outcome: Option<String> = row.try_get("outcome")?;
    let completed_at: Option<String> = row.try_get("completed_at")?;
    let terminal = matches!(status.as_str(), "completed" | "failed" | "cancelled");
    if !matches!(
        status.as_str(),
        "queued" | "running" | "completed" | "failed" | "cancelled" | "skipped"
    ) || !matches!(
        outcome.as_deref(),
        None | Some("applied" | "skipped" | "blocked")
    ) || outcome.is_some() != completed_at.is_some()
        || (status == "skipped") != (outcome.as_deref() == Some("skipped"))
        || (outcome.as_deref() == Some("blocked") && status != "queued")
    {
        return Err(inconsistent());
    }
    // An event's BLOB can recur across accepted requests. The immutable source
    // and unique native projection own identity; never pick an arbitrary event.
    // Adoption has no source contract yet: a missing schedule source fails above.
    let associations = sqlx::query(
        "SELECT function_id, function_version, event_id, workspace_id, trigger_type,
                typeof(run_id) AS run_type, typeof(event_id) AS event_type
         FROM function_runs WHERE run_id = ? LIMIT 2",
    )
    .bind(run_bytes.as_slice())
    .fetch_all(&mut *tx)
    .await?;
    match associations.as_slice() {
        [] if status == "skipped" => (), // Skipped receipt atomically removes this association.
        [association] if status != "skipped" => {
            if association.try_get::<String, _>("run_type")? != "blob"
                || association.try_get::<String, _>("event_type")? != "blob"
                || association.try_get::<String, _>("function_id")? != function_id
                || association.try_get::<Vec<u8>, _>("event_id")? != event_bytes
                || association.try_get::<i64, _>("function_version")?
                    != i64::from(source.function().version)
                || association.try_get::<String, _>("workspace_id")? != source.identity().env_id
                || association.try_get::<String, _>("trigger_type")? != "event"
            {
                return Err(inconsistent());
            }
        }
        _ => return Err(inconsistent()),
    }
    let finalization: Option<Vec<u8>> = row.try_get("finalization_run")?;
    let reconciled_at: Option<String> = row.try_get("reconciled_at")?;
    // T2 commits the terminal status and retained receipt atomically.
    if finalization.is_some() != terminal
        || reconciled_at.as_ref().is_some_and(|value| value.is_empty())
    {
        return Err(inconsistent());
    }
    // The receipt payload is opaque. Retention or a terminal label alone does
    // not establish cleanup/ack; T4's persisted marker is the only success proof.
    let finalization_reconciled = terminal && reconciled_at.is_some();
    // The finish output is stored as JSON text; Failed runs also carry the
    // structured error. Fall back to the raw text when it is not JSON.
    let finish_output: Option<String> = row.try_get("finish_output")?;
    let error_json: Option<String> = row.try_get("error_json")?;
    let parse =
        |text: String| serde_json::from_str(&text).unwrap_or(serde_json::Value::String(text));
    let (output, error) = match status.as_str() {
        "completed" => (finish_output.map(parse), None),
        "failed" => (None, error_json.or(finish_output).map(parse)),
        _ => (None, None),
    };
    let native_block: Option<String> = row.try_get("blocked_reason")?;
    let halt: Option<String> = row.try_get("recovery_halt")?;
    let last_error: Option<String> = row.try_get("last_error")?;
    if [&native_block, &halt, &last_error]
        .iter()
        .any(|value| value.as_ref().is_some_and(|value| value.len() > 4096))
    {
        return Err(inconsistent());
    }
    let blocked_reason = native_block
        .or(halt)
        .or_else(|| {
            (outcome.as_deref() == Some("blocked"))
                .then(|| last_error.unwrap_or_else(|| "schedule_blocked".into()))
        })
        .or_else(|| {
            (row.get::<i64, _>("globally_blocked") != 0).then(|| "native_recovery_blocked".into())
        })
        .or_else(|| {
            (row.get::<i64, _>("globally_halted") != 0).then(|| "native_recovery_halted".into())
        });
    let updated_at: String = row.try_get("updated_at")?;
    if updated_at.is_empty()
        || blocked_reason
            .as_ref()
            .is_some_and(|value| value.is_empty())
    {
        return Err(inconsistent());
    }
    let result = RunStatus {
        run_id: run_id.into(),
        function_id,
        event_internal_id: source.internal_event_id().clone(),
        status,
        schedule_outcome: outcome,
        blocked_reason,
        updated_at,
        finalization_reconciled,
        output,
        error,
    };
    tx.rollback().await?;
    connection.close().await?;
    Ok(Some(result))
}

fn inconsistent() -> sqlx::Error {
    sqlx::Error::Protocol("inconsistent native status projection".into())
}
