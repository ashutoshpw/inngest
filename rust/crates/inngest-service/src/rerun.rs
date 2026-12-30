//! Direct-worker GraphQL reruns. A caller supplies only the run ID; every event,
//! function and tenant fact comes from the unique retained direct schedule.
use crate::{intake, internal_source};
use native_step_state::schedule::{
    PreparedScheduleV1, RerunFromStepV1, RerunMemoizedStepV1, ScheduleEvent, ScheduleSource,
};
use serde_json::Value;
use sqlx::{Connection, Row, SqliteConnection, SqlitePool};
use std::{
    borrow::Cow,
    time::{SystemTime, UNIX_EPOCH},
};
use ulid::Ulid;

const DEV_ACCOUNT_ID: &str = "00000000-0000-4000-a000-000000000000";
const DEV_WORKSPACE_ID: &str = "00000000-0000-4000-b000-000000000000";
const MAX_TRACE_STEP_ROWS: usize = 100_000;

#[derive(Clone, Copy)]
pub(crate) struct FromStepRequest<'a> {
    pub step_id: &'a str,
    pub input: Option<&'a str>,
}

fn failure(status: u16, message: &'static str) -> intake::IntakeError {
    intake::IntakeError {
        status,
        message: Cow::Borrowed(message),
    }
}

pub(crate) async fn schedule(
    db: &SqlitePool,
    run_id: &str,
    from_step: Option<FromStepRequest<'_>>,
    debug_session_id: Option<&str>,
    debug_run_id: Option<&str>,
) -> Result<String, intake::IntakeError> {
    let parent_id = Ulid::from_string(run_id).map_err(|_| failure(400, "invalid run ID"))?;
    if parent_id.to_string() != run_id {
        return Err(failure(400, "invalid run ID"));
    }
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| i64::try_from(duration.as_millis()).ok())
        .ok_or_else(|| failure(500, "could not read system clock"))?;
    let from_step_input = from_step
        .and_then(|request| request.input)
        .map(parse_from_step_input)
        .transpose()?;
    let debug_session_id = canonical_debug_id(debug_session_id, "invalid debug session ID")?;
    let debug_run_id = canonical_debug_id(debug_run_id, "invalid debug run ID")?;
    if from_step.is_some_and(|request| request.step_id.len() > 1024) {
        return Err(failure(400, "rerun step ID is too long"));
    }

    let mut connection = db
        .acquire()
        .await
        .map_err(|_| failure(500, "run database is unavailable"))?;
    let mut transaction = connection
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|_| failure(500, "could not begin rerun transaction"))?;

    let parent = load_parent(&mut transaction, run_id, parent_id).await?;
    let expected_event = parent
        .source
        .event()
        .map_err(|_| failure(500, "invalid retained run event"))?;
    let event = load_event(
        &mut transaction,
        parent.source.internal_event_id(),
        &expected_event,
        &parent.source.identity().account_id,
        &parent.source.identity().env_id,
    )
    .await?;
    let root_run_id = parent
        .source
        .original_run_id()
        .unwrap_or(parent.source.identity().run_id.as_str())
        .to_owned();
    let from_step_plan = match from_step.filter(|request| !request.step_id.is_empty()) {
        None => None,
        Some(request) => {
            let root = if root_run_id == run_id {
                None
            } else {
                let root_id = Ulid::from_string(&root_run_id)
                    .map_err(|_| failure(500, "invalid original run ID"))?;
                Some(load_parent(&mut transaction, &root_run_id, root_id).await?)
            };
            let root_source = root.as_ref().map_or(&parent.source, |root| &root.source);
            if root_source.identity().function_id != parent.source.identity().function_id
                || root_source.identity().account_id != parent.source.identity().account_id
                || root_source.identity().env_id != parent.source.identity().env_id
                || root_source.internal_event_id() != parent.source.internal_event_id()
                || root_source.event().ok() != parent.source.event().ok()
            {
                return Err(failure(500, "original run does not match rerun source"));
            }
            Some(
                reconstruct_from_step(
                    &mut transaction,
                    &root_run_id,
                    root_source.identity(),
                    request.step_id,
                    from_step_input,
                )
                .await?,
            )
        }
    };
    let provenance = native_step_state::schedule::RerunProvenanceV1 {
        source_run_id: run_id.to_owned(),
        original_run_id: root_run_id,
        parent_outbox_id: parent.outbox_id,
        parent_source_sha256: parent.source_sha256,
        parent_schedule_sha256: parent.schedule_sha256,
    };
    let rerun_id = intake::schedule_rerun(
        &mut transaction,
        &parent.source.identity().function_id,
        &parent.event_id,
        &event,
        intake::RerunScheduleOptions {
            provenance,
            from_step: from_step_plan,
            debug_session_id,
            debug_run_id,
            now_ms,
        },
    )
    .await?;
    transaction
        .commit()
        .await
        .map_err(|_| failure(500, "could not commit rerun"))?;
    Ok(rerun_id)
}

fn canonical_debug_id(
    value: Option<&str>,
    error_message: &'static str,
) -> Result<Option<String>, intake::IntakeError> {
    value
        .map(|value| {
            let id = Ulid::from_string(value).map_err(|_| failure(400, error_message))?;
            Ok(id.to_string())
        })
        .transpose()
}

fn parse_from_step_input(raw: &str) -> Result<Value, intake::IntakeError> {
    if raw.as_bytes().first() != Some(&b'[')
        || raw.len() > native_step_state::terminal::MAX_SCHEDULE_EVENT_BYTES
    {
        return Err(failure(400, "input is not a valid JSON array"));
    }
    let mut input: Value =
        serde_json::from_str(raw).map_err(|_| failure(400, "input is not a valid JSON array"))?;
    if !input.is_array() {
        return Err(failure(400, "input is not a valid JSON array"));
    }
    intake::normalize_go_numbers(&mut input);
    Ok(input)
}

#[derive(Clone)]
struct TraceStep {
    id: String,
    name: Option<String>,
    op: Option<String>,
    attempt: u32,
    started_at: String,
    span_id: String,
    status: Option<String>,
    output: Option<String>,
    timed_out: bool,
}

async fn reconstruct_from_step(
    connection: &mut SqliteConnection,
    root_run_id: &str,
    identity: &native_step_state::RunIdentity,
    requested: &str,
    input: Option<Value>,
) -> Result<RerunFromStepV1, intake::IntakeError> {
    let trace_id = crate::run_trace::trace_id(root_run_id);
    let rows = sqlx::query(
        "SELECT span_id, start_time, status, output, attributes,
                account_id, app_id, function_id, env_id, run_id
         FROM spans WHERE run_id = ? AND trace_id = ? AND name = 'executor.step'
         ORDER BY start_time ASC, span_id ASC LIMIT ?",
    )
    .bind(root_run_id)
    .bind(trace_id)
    .bind(i64::try_from(MAX_TRACE_STEP_ROWS + 1).unwrap_or(i64::MAX))
    .fetch_all(&mut *connection)
    .await
    .map_err(|_| failure(500, "could not read original run steps"))?;
    if rows.len() > MAX_TRACE_STEP_ROWS {
        return Err(failure(
            400,
            "original run trace is too large to rerun from a step",
        ));
    }
    let mut spans = Vec::with_capacity(rows.len());
    for row in rows {
        if row.try_get::<String, _>("account_id").ok().as_deref()
            != Some(identity.account_id.as_str())
            || row.try_get::<String, _>("app_id").ok().as_deref() != Some(identity.app_id.as_str())
            || row.try_get::<String, _>("function_id").ok().as_deref()
                != Some(identity.function_id.as_str())
            || row.try_get::<String, _>("env_id").ok().as_deref() != Some(identity.env_id.as_str())
            || row.try_get::<String, _>("run_id").ok().as_deref() != Some(root_run_id)
        {
            return Err(failure(500, "original run step has a mismatched identity"));
        }
        let Some(raw_attributes) = row
            .try_get::<Option<String>, _>("attributes")
            .map_err(|_| failure(500, "original run step attributes are invalid"))?
        else {
            continue;
        };
        let attributes: Value = serde_json::from_str(&raw_attributes)
            .map_err(|_| failure(500, "original run step attributes are invalid"))?;
        let Some(id) = attributes.get("step.id").and_then(Value::as_str) else {
            continue;
        };
        if id.is_empty() {
            continue;
        }
        if id.len() > 1024 {
            return Err(failure(500, "original run step ID is invalid"));
        }
        let name = attributes
            .get("step.name")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let op = attributes
            .get("step.op")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let attempt = match attributes.get("step.attempt") {
            None => 0,
            Some(value) => value
                .as_u64()
                .and_then(|attempt| u32::try_from(attempt).ok())
                .ok_or_else(|| failure(500, "original run step attempt is invalid"))?,
        };
        let timed_out = match attributes.get("step.timed_out") {
            None => false,
            Some(value) => value
                .as_bool()
                .ok_or_else(|| failure(500, "original run step timeout flag is invalid"))?,
        };
        spans.push(TraceStep {
            id: id.to_owned(),
            name,
            op,
            attempt,
            started_at: row
                .try_get("start_time")
                .map_err(|_| failure(500, "original run step time is invalid"))?,
            span_id: row
                .try_get("span_id")
                .map_err(|_| failure(500, "original run step ID is invalid"))?,
            status: row
                .try_get("status")
                .map_err(|_| failure(500, "original run step status is invalid"))?,
            output: row
                .try_get("output")
                .map_err(|_| failure(500, "original run step output is invalid"))?,
            timed_out,
        });
    }
    let step_id = resolve_step_id(&spans, requested)?;
    let mut latest = std::collections::BTreeMap::<String, TraceStep>::new();
    for span in spans {
        let replace = latest
            .get(&span.id)
            .is_none_or(|current| trace_step_preferred(current, &span));
        if replace {
            latest.insert(span.id.clone(), span);
        }
    }
    let mut ordered = latest.into_values().collect::<Vec<_>>();
    ordered.sort_by(trace_step_order);
    let target_index = ordered
        .iter()
        .position(|step| step.id == step_id)
        .ok_or_else(|| failure(400, "rerun step not found"))?;
    let target_op = ordered[target_index].op.clone();
    let mut memoized = Vec::with_capacity(target_index);
    for step in ordered.into_iter().take(target_index) {
        let data = match step.output {
            None if is_no_output_step(&step) => Value::Null,
            None => return Err(failure(400, "step output not found in original run")),
            Some(output) => {
                if output.len() > native_step_state::MAX_STEP_OUTPUT {
                    return Err(failure(400, "original step output is too large"));
                }
                let mut value: Value = serde_json::from_str(&output)
                    .map_err(|_| failure(500, "original step output is invalid"))?;
                intake::normalize_go_numbers(&mut value);
                if matches!(step.status.as_deref(), Some("Errored" | "Failed")) {
                    let error = value.get("error").cloned().unwrap_or(value);
                    serde_json::json!({"error": error})
                } else {
                    serde_json::json!({"data": value})
                }
            }
        };
        memoized.push(RerunMemoizedStepV1 { id: step.id, data });
    }
    let plan = RerunFromStepV1 {
        step_id,
        step_op: target_op,
        steps: memoized,
        input,
    };
    let encoded = serde_json::to_vec(&plan)
        .map_err(|_| failure(500, "could not encode fromStep replay facts"))?;
    if encoded.len() > native_step_state::terminal::MAX_INTERNAL_SOURCE_BYTES / 2 {
        return Err(failure(
            400,
            "fromStep replay facts exceed the source limit",
        ));
    }
    Ok(plan)
}

fn resolve_step_id(spans: &[TraceStep], requested: &str) -> Result<String, intake::IntakeError> {
    if spans.iter().any(|span| span.id == requested) {
        return Ok(requested.to_owned());
    }
    let mut matching = std::collections::BTreeSet::new();
    for span in spans {
        if span.name.as_deref() == Some(requested) {
            matching.insert(span.id.as_str());
        }
    }
    match matching.len() {
        0 => Err(failure(400, "rerun step not found")),
        1 => Ok(matching.into_iter().next().unwrap().to_owned()),
        _ => Err(failure(400, "rerun step name is ambiguous")),
    }
}

fn trace_step_preferred(current: &TraceStep, next: &TraceStep) -> bool {
    next.attempt > current.attempt
        || (next.attempt == current.attempt
            && (next.started_at > current.started_at
                || (next.started_at == current.started_at && next.span_id > current.span_id)))
}

fn trace_step_order(left: &TraceStep, right: &TraceStep) -> std::cmp::Ordering {
    left.started_at
        .cmp(&right.started_at)
        .then(left.attempt.cmp(&right.attempt))
        .then(left.span_id.cmp(&right.span_id))
        .then(left.id.cmp(&right.id))
}

fn is_no_output_step(step: &TraceStep) -> bool {
    match step.op.as_deref() {
        Some("Sleep") => true,
        Some("WaitForEvent" | "WaitForSignal") => step.timed_out,
        _ => false,
    }
}

/// Revalidate a rerun's immutable parent binding before native state or queue
/// creation. `Ok(false)` is a permanent integrity mismatch; database errors
/// remain errors so callers can retry an unavailable database without
/// admitting the child.
pub(crate) async fn validate_dispatch_parent(
    db: &SqlitePool,
    child: &ScheduleSource,
) -> Result<bool, sqlx::Error> {
    let Some(provenance) = child.rerun().map(|source| &source.rerun) else {
        return Ok(true);
    };
    let Ok(parent_id) = Ulid::from_string(&provenance.source_run_id) else {
        return Ok(false);
    };
    if parent_id.to_string() != provenance.source_run_id {
        return Ok(false);
    }
    let mut connection = db.acquire().await?;
    let parent = match load_parent(&mut connection, &provenance.source_run_id, parent_id).await {
        Ok(parent) => parent,
        Err(error) if error.message == "could not read retained direct run source" => {
            return Err(sqlx::Error::Protocol(
                "could not read retained direct run source".into(),
            ));
        }
        Err(_) => return Ok(false),
    };
    let parent_root = parent
        .source
        .original_run_id()
        .unwrap_or(parent.source.identity().run_id.as_str());
    Ok(parent.outbox_id == provenance.parent_outbox_id
        && parent.source_sha256 == provenance.parent_source_sha256
        && parent.schedule_sha256.as_deref() == provenance.parent_schedule_sha256.as_deref()
        && parent_root == provenance.original_run_id
        && child.original_run_id() == Some(provenance.original_run_id.as_str())
        && parent.source.identity().function_id == child.identity().function_id
        && parent.source.identity().account_id == child.identity().account_id
        && parent.source.identity().env_id == child.identity().env_id
        && parent.source.internal_event_id() == child.internal_event_id()
        && parent.source.event().ok() == child.event().ok())
}

struct Parent {
    source: ScheduleSource,
    outbox_id: i64,
    source_sha256: String,
    schedule_sha256: Option<String>,
    event_id: [u8; 16],
}

async fn load_parent(
    connection: &mut SqliteConnection,
    run_id: &str,
    run_id_bytes: Ulid,
) -> Result<Parent, intake::IntakeError> {
    let bytes = run_id_bytes.to_bytes();
    let rows = sqlx::query(
        "SELECT
           fr.run_id AS run_id, typeof(fr.run_id) AS run_id_type,
           fr.function_id AS run_function_id, typeof(fr.function_id) AS run_function_id_type,
           fr.function_version AS function_version, typeof(fr.function_version) AS function_version_type,
           fr.event_id AS event_id, typeof(fr.event_id) AS event_id_type,
           fr.batch_id AS batch_id, typeof(fr.batch_id) AS batch_id_type,
           fr.original_run_id AS original_run_id, typeof(fr.original_run_id) AS original_run_id_type,
           fr.workspace_id AS run_workspace_id, typeof(fr.workspace_id) AS run_workspace_id_type,
           n.run_id AS status_run_id, typeof(n.run_id) AS status_run_id_type,
           n.function_id AS status_function_id, typeof(n.function_id) AS status_function_id_type,
           n.event_internal_id AS status_event_id, typeof(n.event_internal_id) AS status_event_id_type,
           n.status AS status, typeof(n.status) AS status_type,
           o.id AS outbox_id, typeof(o.id) AS outbox_id_type,
           o.account_id AS account_id, typeof(o.account_id) AS account_id_type,
           o.workspace_id AS workspace_id, typeof(o.workspace_id) AS workspace_id_type,
           o.dedupe_key AS dedupe_key, typeof(o.dedupe_key) AS dedupe_key_type,
           o.kind AS outbox_kind, typeof(o.kind) AS outbox_kind_type,
           o.payload AS payload, typeof(o.payload) AS payload_type,
           o.prepared_payload AS prepared_payload, typeof(o.prepared_payload) AS prepared_payload_type,
           o.prepared_sha256 AS prepared_sha256, typeof(o.prepared_sha256) AS prepared_sha256_type,
           ro.run_id AS owner_run_id, typeof(ro.run_id) AS owner_run_id_type,
           ro.outbox_id AS owner_outbox_id, typeof(ro.outbox_id) AS owner_outbox_id_type,
           ro.owner AS owner, typeof(ro.owner) AS owner_type,
           (SELECT count(*) FROM native_outbox candidate
            WHERE candidate.kind = 'schedule_run'
              AND CASE WHEN json_valid(candidate.payload) THEN
                  CASE json_extract(candidate.payload, '$.v')
                      WHEN 1 THEN json_extract(candidate.payload, '$.identity.runId')
                      WHEN 2 THEN json_extract(candidate.payload, '$.identity.runId')
                      WHEN 3 THEN json_extract(candidate.payload, '$.schedule.identity.runId') WHEN 4 THEN json_extract(candidate.payload, '$.schedule.identity.runId')
                  END
                  END = ?) AS source_count
         FROM function_runs fr
         JOIN native_run_status n ON n.run_id = fr.run_id
         JOIN native_run_owners ro ON ro.run_id = ?
         JOIN native_outbox o ON o.id = ro.outbox_id
         WHERE fr.run_id = ? AND ro.owner = 'direct'
           AND o.kind = 'schedule_run' AND o.dedupe_key = 'schedule:' || ?
         ORDER BY o.id LIMIT 2",
    )
    .bind(run_id)
    .bind(run_id)
    .bind(bytes.as_slice())
    .bind(run_id)
    .fetch_all(&mut *connection)
    .await
    .map_err(|_| failure(500, "could not read retained direct run source"))?;
    if rows.is_empty() {
        return Err(failure(404, "function run not found"));
    }
    if rows.len() != 1 {
        return Err(failure(
            500,
            "function run has multiple retained schedule sources",
        ));
    }
    let row = &rows[0];
    if row_type(row, "run_id_type")? != "blob"
        || row_type(row, "run_function_id_type")? != "text"
        || row_type(row, "function_version_type")? != "integer"
        || row_type(row, "event_id_type")? != "blob"
        || row_type(row, "run_workspace_id_type")? != "text"
        || row_type(row, "status_run_id_type")? != "blob"
        || row_type(row, "status_function_id_type")? != "text"
        || row_type(row, "status_event_id_type")? != "blob"
        || row_type(row, "status_type")? != "text"
        || row_type(row, "outbox_id_type")? != "integer"
        || row_type(row, "account_id_type")? != "text"
        || row_type(row, "workspace_id_type")? != "text"
        || row_type(row, "dedupe_key_type")? != "text"
        || row_type(row, "outbox_kind_type")? != "text"
        || row_type(row, "payload_type")? != "text"
        || row_type(row, "owner_run_id_type")? != "text"
        || row_type(row, "owner_outbox_id_type")? != "integer"
        || row_type(row, "owner_type")? != "text"
        || row
            .try_get::<i64, _>("source_count")
            .map_err(|_| failure(500, "retained schedule source count is invalid"))?
            != 1
        || optional_blob_type(row, "batch_id_type", "batch_id")?
        || optional_blob_type(row, "original_run_id_type", "original_run_id")?
        || optional_text_type(row, "prepared_payload_type", "prepared_payload")?
        || optional_text_type(row, "prepared_sha256_type", "prepared_sha256")?
    {
        return Err(failure(
            500,
            "retained run source has invalid storage types",
        ));
    }

    let run: Vec<u8> = row
        .try_get("run_id")
        .map_err(|_| failure(500, "invalid retained run ID"))?;
    let event_id: Vec<u8> = row
        .try_get("event_id")
        .map_err(|_| failure(500, "invalid retained event ID"))?;
    let status_event_id: Vec<u8> = row
        .try_get("status_event_id")
        .map_err(|_| failure(500, "invalid retained status event ID"))?;
    let status_run_id: Vec<u8> = row
        .try_get("status_run_id")
        .map_err(|_| failure(500, "invalid retained status run ID"))?;
    let outbox_id: i64 = row
        .try_get("outbox_id")
        .map_err(|_| failure(500, "invalid schedule source ID"))?;
    let payload: String = row
        .try_get("payload")
        .map_err(|_| failure(500, "invalid schedule source"))?;
    if run.as_slice() != bytes.as_slice()
        || status_run_id != run
        || event_id.len() != 16
        || status_event_id != event_id
        || outbox_id <= 0
        || row.try_get::<String, _>("owner_run_id").ok().as_deref() != Some(run_id)
        || row.try_get::<i64, _>("owner_outbox_id").ok() != Some(outbox_id)
        || row.try_get::<String, _>("owner").ok().as_deref() != Some("direct")
        || row.try_get::<String, _>("dedupe_key").ok().as_deref()
            != Some(format!("schedule:{run_id}").as_str())
        || row.try_get::<String, _>("outbox_kind").ok().as_deref() != Some("schedule_run")
        || row.try_get::<String, _>("account_id").ok().as_deref() != Some(DEV_ACCOUNT_ID)
        || row.try_get::<String, _>("workspace_id").ok().as_deref() != Some(DEV_WORKSPACE_ID)
        || row.try_get::<String, _>("run_workspace_id").ok().as_deref() != Some(DEV_WORKSPACE_ID)
        || row.try_get::<String, _>("status_function_id").ok()
            != row.try_get::<String, _>("run_function_id").ok()
    {
        return Err(failure(500, "retained direct run binding is invalid"));
    }
    let source = ScheduleSource::from_bytes(payload.as_bytes())
        .map_err(|_| failure(500, "retained run schedule source is invalid"))?;
    if source
        .to_bytes()
        .map_err(|_| failure(500, "retained run schedule source is invalid"))?
        != payload.as_bytes()
        || source.identity().run_id != run_id
        || source.identity().function_id
            != row
                .try_get::<String, _>("run_function_id")
                .unwrap_or_default()
        || source.identity().account_id != DEV_ACCOUNT_ID
        || source.identity().env_id != DEV_WORKSPACE_ID
        || source.function().version as i64
            != row
                .try_get::<i64, _>("function_version")
                .unwrap_or_default()
        || Ulid::from_string(source.internal_event_id())
            .map(|id| id.to_bytes().as_slice() != event_id.as_slice())
            .unwrap_or(true)
        || source.batch_id().map(ulid_bytes).transpose()?
            != row
                .try_get::<Option<Vec<u8>>, _>("batch_id")
                .map_err(|_| failure(500, "invalid retained batch ID"))?
    {
        return Err(failure(
            500,
            "retained run does not match its schedule source",
        ));
    }
    let stored_original: Option<Vec<u8>> = row
        .try_get("original_run_id")
        .map_err(|_| failure(500, "invalid retained rerun chain"))?;
    if source.original_run_id().map(ulid_bytes).transpose()? != stored_original {
        return Err(failure(
            500,
            "retained rerun chain does not match its source",
        ));
    }

    let prepared_payload: Option<String> = row
        .try_get("prepared_payload")
        .map_err(|_| failure(500, "invalid prepared schedule payload"))?;
    let prepared_sha256: Option<String> = row
        .try_get("prepared_sha256")
        .map_err(|_| failure(500, "invalid prepared schedule digest"))?;
    let schedule_sha256 = match (prepared_payload, prepared_sha256) {
        (None, None) => None,
        (Some(prepared_payload), Some(prepared_sha256)) => {
            let prepared =
                PreparedScheduleV1::from_bytes(prepared_payload.as_bytes(), &prepared_sha256)
                    .map_err(|_| failure(500, "retained schedule witness is invalid"))?;
            if prepared.source_digest()
                != crate::operation_store::terminal_store::digest(payload.as_bytes())
                || prepared.run_id() != run_id
            {
                return Err(failure(
                    500,
                    "retained schedule witness does not match its source",
                ));
            }
            Some(prepared_sha256)
        }
        _ => return Err(failure(500, "retained schedule witness is incomplete")),
    };
    Ok(Parent {
        source,
        outbox_id,
        source_sha256: crate::operation_store::terminal_store::digest(payload.as_bytes()),
        schedule_sha256,
        event_id: event_id
            .try_into()
            .map_err(|_| failure(500, "invalid retained event ID"))?,
    })
}

async fn load_event(
    connection: &mut SqliteConnection,
    internal_event_id: &str,
    expected: &ScheduleEvent,
    expected_account_id: &str,
    expected_workspace_id: &str,
) -> Result<intake::EventInput, intake::IntakeError> {
    let internal_id = Ulid::from_string(internal_event_id)
        .map_err(|_| failure(500, "invalid retained trigger event ID"))?
        .to_bytes();
    let rows = sqlx::query(
        "SELECT internal_id, typeof(internal_id) AS internal_id_type,
                event_id, typeof(event_id) AS event_id_type,
                event_name, typeof(event_name) AS event_name_type,
                event_data, typeof(event_data) AS event_data_type,
                event_user, typeof(event_user) AS event_user_type,
                event_v, typeof(event_v) AS event_v_type,
                event_ts, typeof(event_ts) AS event_ts_type,
                account_id, typeof(account_id) AS account_id_type,
                workspace_id, typeof(workspace_id) AS workspace_id_type,
                source, typeof(source) AS source_type,
                source_id, typeof(source_id) AS source_id_type
         FROM events WHERE internal_id = ? AND typeof(internal_id) = 'blob' LIMIT 2",
    )
    .bind(internal_id.as_slice())
    .fetch_all(&mut *connection)
    .await
    .map_err(|_| failure(500, "could not read retained trigger event"))?;
    if rows.len() != 1 {
        return Err(failure(
            500,
            "retained trigger event is missing or ambiguous",
        ));
    }
    let row = &rows[0];
    if row_type(row, "internal_id_type")? != "blob"
        || row_type(row, "event_id_type")? != "text"
        || row_type(row, "event_name_type")? != "text"
        || row_type(row, "event_data_type")? != "text"
        || row_type(row, "event_user_type")? != "text"
        || row_type(row, "event_ts_type")? != "text"
        || optional_text_type(row, "event_v_type", "event_v")?
        || optional_text_type(row, "account_id_type", "account_id")?
        || optional_text_type(row, "workspace_id_type", "workspace_id")?
        || optional_text_type(row, "source_type", "source")?
        || optional_text_type(row, "source_id_type", "source_id")?
    {
        return Err(failure(
            500,
            "retained trigger event has invalid storage types",
        ));
    }
    let account_id: Option<String> = row
        .try_get("account_id")
        .map_err(|_| failure(500, "invalid retained event account"))?;
    let workspace_id: Option<String> = row
        .try_get("workspace_id")
        .map_err(|_| failure(500, "invalid retained event workspace"))?;
    let tenant_matches = match (account_id.as_deref(), workspace_id.as_deref()) {
        (None, None) => true,
        (Some(account_id), Some(workspace_id)) => {
            account_id == expected_account_id && workspace_id == expected_workspace_id
        }
        _ => false,
    };
    if !tenant_matches
        || row.try_get::<String, _>("event_id").ok().as_deref() != Some(expected.id.as_str())
        || row.try_get::<String, _>("event_name").ok().as_deref() != Some(expected.name.as_str())
        || row.try_get::<Option<String>, _>("event_v").ok().flatten() != expected.v
    {
        return Err(failure(
            500,
            "retained trigger event does not match its source",
        ));
    }
    let event_data: String = row
        .try_get("event_data")
        .map_err(|_| failure(500, "invalid retained event data"))?;
    let event_user: String = row
        .try_get("event_user")
        .map_err(|_| failure(500, "invalid retained event user"))?;
    if !internal_source::stored_event_json_matches(&event_data, &expected.data)
        .map_err(|_| failure(500, "invalid retained event data"))?
        || !internal_source::stored_event_json_matches(&event_user, &expected.user)
            .map_err(|_| failure(500, "invalid retained event user"))?
    {
        return Err(failure(
            500,
            "retained trigger event does not match its source",
        ));
    }
    let event_ts: String = row
        .try_get("event_ts")
        .map_err(|_| failure(500, "invalid retained event timestamp"))?;
    let (actual, expected_time): (Option<String>, Option<String>) = sqlx::query_as(
        "SELECT strftime('%Y-%m-%dT%H:%M:%fZ', ?), strftime('%Y-%m-%dT%H:%M:%fZ', ? / 1000.0, 'unixepoch')",
    )
    .bind(event_ts)
    .bind(expected.ts)
    .fetch_one(&mut *connection)
    .await
    .map_err(|_| failure(500, "could not validate retained event timestamp"))?;
    if actual.is_none() || actual != expected_time {
        return Err(failure(
            500,
            "retained trigger event does not match its source",
        ));
    }
    let map = serde_json::json!({
        "id": expected.id.clone(),
        "name": expected.name.clone(),
        "data": expected.data.clone(),
        "user": expected.user.clone(),
        "ts": expected.ts,
        "v": expected.v.clone(),
        "meta": expected.meta.clone(),
    });
    Ok(intake::event_from_map(&map, expected.ts))
}

fn row_type(row: &sqlx::sqlite::SqliteRow, column: &str) -> Result<String, intake::IntakeError> {
    row.try_get(column)
        .map_err(|_| failure(500, "retained source has invalid storage types"))
}

fn optional_blob_type(
    row: &sqlx::sqlite::SqliteRow,
    type_column: &str,
    value_column: &str,
) -> Result<bool, intake::IntakeError> {
    let value: Option<Vec<u8>> = row
        .try_get(value_column)
        .map_err(|_| failure(500, "retained source has invalid storage types"))?;
    Ok(row_type(row, type_column)? != if value.is_some() { "blob" } else { "null" })
}

fn optional_text_type(
    row: &sqlx::sqlite::SqliteRow,
    type_column: &str,
    value_column: &str,
) -> Result<bool, intake::IntakeError> {
    let value: Option<String> = row
        .try_get(value_column)
        .map_err(|_| failure(500, "retained source has invalid storage types"))?;
    Ok(row_type(row, type_column)? != if value.is_some() { "text" } else { "null" })
}

fn ulid_bytes(value: &str) -> Result<Vec<u8>, intake::IntakeError> {
    Ulid::from_string(value)
        .map(|id| id.to_bytes().to_vec())
        .map_err(|_| failure(500, "retained source has invalid ULID"))
}

#[cfg(test)]
mod tests {
    use super::{TraceStep, resolve_step_id, trace_step_preferred};

    fn span(id: &str, name: Option<&str>, attempt: u32, at: &str, span_id: &str) -> TraceStep {
        TraceStep {
            id: id.to_owned(),
            name: name.map(str::to_owned),
            op: Some("StepRun".to_owned()),
            attempt,
            started_at: at.to_owned(),
            span_id: span_id.to_owned(),
            status: Some("Completed".to_owned()),
            output: Some(r#"{"value":true}"#.to_owned()),
            timed_out: false,
        }
    }

    #[test]
    fn from_step_resolution_prefers_exact_id_over_another_steps_name() {
        let spans = [
            span("target", Some("first"), 0, "2026-01-01T00:00:00Z", "a"),
            span("other", Some("target"), 0, "2026-01-01T00:00:01Z", "b"),
        ];

        assert_eq!(resolve_step_id(&spans, "target").unwrap(), "target");
    }

    #[test]
    fn from_step_resolution_rejects_ambiguous_display_names() {
        let spans = [
            span("first", Some("duplicate"), 0, "2026-01-01T00:00:00Z", "a"),
            span("second", Some("duplicate"), 0, "2026-01-01T00:00:01Z", "b"),
        ];

        let error = resolve_step_id(&spans, "duplicate").unwrap_err();
        assert_eq!(error.status, 400);
        assert_eq!(error.message, "rerun step name is ambiguous");
    }

    #[test]
    fn from_step_resolution_rejects_missing_steps() {
        let spans = [span(
            "existing",
            Some("existing display name"),
            0,
            "2026-01-01T00:00:00Z",
            "a",
        )];

        let error = resolve_step_id(&spans, "missing").unwrap_err();
        assert_eq!(error.status, 400);
        assert_eq!(error.message, "rerun step not found");
    }

    #[test]
    fn from_step_latest_attempt_wins_before_memoization_ordering() {
        let earlier = span("step", Some("step"), 0, "2026-01-01T00:00:00Z", "a");
        let retry = span("step", Some("step"), 1, "2026-01-01T00:00:01Z", "b");

        assert!(trace_step_preferred(&earlier, &retry));
        assert!(!trace_step_preferred(&retry, &earlier));
    }
}
