//! Persist and read the first real run-trace lifecycle slice.
//!
//! Rows are written only from admitted SDK execution and terminal paths. This
//! is intentionally smaller than the Go tracing pipeline: it records a run
//! root and executed SDK steps, then advances the root with the run terminal.

use base64::Engine as _;
use sha2::Digest;
use sqlx::{Row, SqliteConnection, SqlitePool};
use ulid::Ulid;

pub(crate) const RUN_SCHEDULED: i64 = 100;
pub(crate) const RUN_RUNNING: i64 = 200;
pub(crate) const RUN_COMPLETED: i64 = 300;
pub(crate) const RUN_FAILED: i64 = 400;
pub(crate) const RUN_CANCELLED: i64 = 500;

#[derive(Clone, Debug)]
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

/// Encode a Go-compatible span identifier for the preview output reader.
/// Including the run ID keeps deterministic span IDs scoped to their run.
pub(crate) fn span_output_id(run_id: &str, trace_id: &str, span_id: &str) -> String {
    let identifier = serde_json::json!({
        "sid": span_id,
        "tid": trace_id,
        "rid": run_id,
        "preview": true
    });
    base64::engine::general_purpose::STANDARD.encode(
        serde_json::to_vec(&identifier).expect("span identifier JSON serialization is infallible"),
    )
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
    let trace_id = trace_id(&identity.run_id);
    let root_span_id = root_span_id(&identity.run_id);
    let timestamp = sqlite_timestamp(started_at_ms);
    let root_attributes = serde_json::json!({
        "dynamic.status": "Running",
        "run.id": identity.run_id,
        "function.id": identity.function_id,
        "app.id": identity.app_id,
        "account.id": identity.account_id,
        "env.id": identity.workspace_id,
        "queued_at": queued_at_ms,
        "started_at": started_at_ms
    })
    .to_string();

    let mut tx = db.begin().await?;
    let trigger_source = load_trigger_source(&mut tx, &identity.run_id).await?;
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
          run_id, env_id, output, status, input, event_ids)
         VALUES (?, ?, NULL, 'executor.run', ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, NULL, 'Running', NULL, NULL)
         ON CONFLICT(trace_id, span_id) DO NOTHING",
    )
    .bind(&root_span_id)
    .bind(&trace_id)
    .bind(&timestamp)
    .bind(&timestamp)
    .bind(root_attributes)
    .bind(&root_span_id)
    .bind(&identity.account_id)
    .bind(&identity.app_id)
    .bind(&identity.function_id)
    .bind(&identity.run_id)
    .bind(&identity.workspace_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await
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

pub(crate) async fn finish_run_in(
    tx: &mut SqliteConnection,
    run_id: &str,
    status: i64,
    ended_at_ms: i64,
    output: Option<&[u8]>,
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
    if output.is_some() {
        attributes["output.id"] = span_output_id(run_id, &trace_id, &root_span_id).into();
    }
    sqlx::query(
        "UPDATE spans SET end_time = ?, status = ?, attributes = ?, output = ?
         WHERE trace_id = ? AND span_id = ?",
    )
    .bind(&timestamp)
    .bind(status_name)
    .bind(attributes.to_string())
    .bind(output)
    .bind(&trace_id)
    .bind(&root_span_id)
    .execute(&mut *tx)
    .await?;
    Ok(())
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

/// Go's tracing.DeterministicSpanConfig hashes the seed and feeds that digest
/// to math/rand/v2 ChaCha8. Go's ChaCha8 random stream interleaves four
/// ChaCha blocks by word, so implementing the first 24 stream bytes here
/// preserves the trace/span IDs used by existing run and step spans.
fn deterministic_span_config(seed: &[u8]) -> (String, String) {
    let digest = sha2::Sha256::digest(seed);
    let stream = go_chacha8_prefix(&digest);
    (hex(&stream[..16]), hex(&stream[16..24]))
}

fn go_chacha8_prefix(seed: &[u8]) -> [u8; 24] {
    const CONSTANTS: [u32; 4] = [0x6170_7865, 0x3320_646e, 0x7962_2d32, 0x6b20_6574];
    let key = seed
        .chunks_exact(4)
        .map(|word| u32::from_le_bytes(word.try_into().expect("four-byte word")))
        .collect::<Vec<_>>();
    assert_eq!(key.len(), 8, "SHA-256 gives the ChaCha8 key size");

    let mut blocks = [[0u32; 16]; 4];
    for (lane, block) in blocks.iter_mut().enumerate() {
        block[..4].copy_from_slice(&CONSTANTS);
        block[4..12].copy_from_slice(&key);
        block[12] = lane as u32;
        let original_key: [u32; 8] = block[4..12]
            .try_into()
            .expect("ChaCha8 key has eight words");
        for _ in 0..4 {
            quarter_round(block, 0, 4, 8, 12);
            quarter_round(block, 1, 5, 9, 13);
            quarter_round(block, 2, 6, 10, 14);
            quarter_round(block, 3, 7, 11, 15);
            quarter_round(block, 0, 5, 10, 15);
            quarter_round(block, 1, 6, 11, 12);
            quarter_round(block, 2, 7, 8, 13);
            quarter_round(block, 3, 4, 9, 14);
        }
        for index in 0..8 {
            block[index + 4] = block[index + 4].wrapping_add(original_key[index]);
        }
    }

    let mut output = [0u8; 24];
    let mut written = 0;
    'rows: for word in 0..16 {
        for block in &blocks {
            let bytes = block[word].to_le_bytes();
            let remaining = output.len() - written;
            let copied = remaining.min(bytes.len());
            output[written..written + copied].copy_from_slice(&bytes[..copied]);
            written += copied;
            if written == output.len() {
                break 'rows;
            }
        }
    }
    output
}

fn quarter_round(words: &mut [u32; 16], a: usize, b: usize, c: usize, d: usize) {
    words[a] = words[a].wrapping_add(words[b]);
    words[d] = (words[d] ^ words[a]).rotate_left(16);
    words[c] = words[c].wrapping_add(words[d]);
    words[b] = (words[b] ^ words[c]).rotate_left(12);
    words[a] = words[a].wrapping_add(words[b]);
    words[d] = (words[d] ^ words[a]).rotate_left(8);
    words[c] = words[c].wrapping_add(words[d]);
    words[b] = (words[b] ^ words[c]).rotate_left(7);
}

fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output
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
    use sqlx::sqlite::SqlitePoolOptions;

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
