//! REST read API (Go `pkg/api/apiv1`): `GET /v1/events`, `/v1/events/{id}`,
//! `/v1/events/{id}/runs`, `/v1/runs/{id}`, `/v1/runs/{id}/jobs` and the
//! function list. The data comes from the same SQLite tables the Go dev server
//! reads (`pkg/cqrs/manager` GetEvents, GetEvent, GetEventRuns, GetRun) and the
//! queue's run index (`redis_state.RunJobs`).
//!
//! JSON shapes follow Go's `cqrs.Event`, `cqrs.FunctionRun`, `cqrs.Function`
//! and `queue.JobResponse`, wrapped in `apiv1.Response` (`data` + `metadata`)
//! where Go wraps them.
use crate::{AppState, intake, signals::public_error};
use axum::{
    Json,
    extract::{Path, Query, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use chrono::{DateTime, NaiveDateTime, SecondsFormat, Utc};
use serde::Serialize;
use serde_json::{Map, Value, value::RawValue};
use sqlx::{Row, sqlite::SqliteRow};
use std::{collections::HashMap, time::Duration};

/// Go `apiv1.DefaultEvents`.
const DEFAULT_EVENTS: i64 = 20;
/// Go `cqrs.MaxEvents`.
const MAX_EVENTS: i64 = 51;
/// Go `RunJobs(ctx, shard, scope, runID, 10, 0)`.
const RUN_JOBS_LIMIT: i64 = 10;
const NIL_UUID: &str = "00000000-0000-0000-0000-000000000000";

/// Go time.Time JSON (RFC 3339 with nanoseconds, trailing zeros trimmed).
fn go_time(time: DateTime<Utc>) -> String {
    let text = time.to_rfc3339_opts(SecondsFormat::Nanos, true);
    let (head, _) = text.split_at(text.len() - 1);
    match head.split_once('.') {
        Some((seconds, fraction)) => {
            let fraction = fraction.trim_end_matches('0');
            if fraction.is_empty() {
                format!("{seconds}Z")
            } else {
                format!("{seconds}.{fraction}Z")
            }
        }
        None => format!("{head}Z"),
    }
}

/// A SQLite TIMESTAMP as stored by the service (`CURRENT_TIMESTAMP`,
/// `intake::sqlite_timestamp`) or by Go (RFC 3339, or with an offset).
fn parse_stored_time(text: &str) -> Option<DateTime<Utc>> {
    let text = text.trim();
    if let Ok(time) = DateTime::parse_from_rfc3339(text) {
        return Some(time.with_timezone(&Utc));
    }
    for format in ["%Y-%m-%d %H:%M:%S%.f%:z", "%Y-%m-%d %H:%M:%S%.f %z"] {
        if let Ok(time) = DateTime::parse_from_str(text, format) {
            return Some(time.with_timezone(&Utc));
        }
    }
    ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S%.f"]
        .iter()
        .find_map(|format| NaiveDateTime::parse_from_str(text, format).ok())
        .map(|time| time.and_utc())
}

fn stored_time(row: &SqliteRow, column: &str) -> Result<DateTime<Utc>, sqlx::Error> {
    let text: String = row.try_get(column)?;
    parse_stored_time(&text)
        .ok_or_else(|| sqlx::Error::Protocol(format!("unparseable timestamp in {column}")))
}

/// Go `apiv1.Response`: the payload plus fetch metadata. A cache period adds
/// `cached_until` and the `Cache-Control` header (Go WriteCachedResponse).
fn write_response<T: Serialize>(data: &T, cache: Option<Duration>) -> Response {
    let now = Utc::now();
    let mut metadata = Map::new();
    metadata.insert("fetched_at".into(), Value::String(go_time(now)));
    if let Some(period) = cache {
        let until = now + chrono::Duration::from_std(period).unwrap_or_default();
        metadata.insert("cached_until".into(), Value::String(go_time(until)));
    }
    let body = serde_json::json!({"data": data, "metadata": metadata});
    let mut response = Json(body).into_response();
    if let Some(period) = cache
        && let Ok(value) = HeaderValue::from_str(&format!("private, max-age={}", period.as_secs()))
    {
        response.headers_mut().insert(header::CACHE_CONTROL, value);
    }
    response
}

fn authorize(state: &AppState, headers: &HeaderMap) -> Option<Response> {
    (!state.is_authorized(headers)).then(|| public_error(StatusCode::UNAUTHORIZED, "No auth found"))
}

/// Go `ulid.Parse` (case-insensitive Crockford) into the stored blob.
fn parse_ulid(text: &str) -> Option<[u8; 16]> {
    crate::run_status::ulid_bytes(&text.to_ascii_uppercase())
}

fn ulid_from_blob(bytes: &[u8]) -> Option<String> {
    <[u8; 16]>::try_from(bytes)
        .ok()
        .map(|bytes| intake::ulid_string(&bytes))
}

fn uuid_text(value: Option<String>) -> String {
    value
        .and_then(|text| uuid::Uuid::parse_str(&text).ok())
        .map_or_else(|| NIL_UUID.to_owned(), |uuid| uuid.to_string())
}

/// Go decodes event data into `map[string]any`, so every number is a float64
/// and an integral one encodes without a fraction (`1`, not `1.0`).
fn go_numbers(value: Value) -> Value {
    match value {
        Value::Number(number) => match number.as_f64() {
            Some(float) if float.fract() == 0.0 && float.abs() < 9.0e15 => {
                Value::from(float as i64)
            }
            _ => Value::Number(number),
        },
        Value::Array(items) => Value::Array(items.into_iter().map(go_numbers).collect()),
        Value::Object(map) => {
            Value::Object(map.into_iter().map(|(k, v)| (k, go_numbers(v))).collect())
        }
        other => other,
    }
}

fn object_or_empty(text: &str) -> Map<String, Value> {
    match serde_json::from_str::<Value>(text).map(go_numbers) {
        Ok(Value::Object(map)) => map,
        _ => Map::new(),
    }
}

/// Go `cqrs.Event`.
#[derive(Serialize)]
struct EventView {
    internal_id: String,
    account_id: String,
    environment_id: String,
    source: String,
    source_id: Option<String>,
    received_at: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    id: String,
    name: String,
    data: Map<String, Value>,
    #[serde(skip_serializing_if = "Map::is_empty")]
    user: Map<String, Value>,
    #[serde(skip_serializing_if = "is_zero")]
    ts: i64,
    #[serde(skip_serializing_if = "String::is_empty")]
    v: String,
}

fn is_zero(value: &i64) -> bool {
    *value == 0
}

const EVENT_COLUMNS: &str = "internal_id, account_id, workspace_id, received_at, event_id, \
     event_name, event_data, event_user, event_v, event_ts";

/// Go `domainEvent`.
fn event_view(row: &SqliteRow) -> Result<EventView, sqlx::Error> {
    let internal_id: Vec<u8> = row.try_get("internal_id")?;
    Ok(EventView {
        internal_id: ulid_from_blob(&internal_id)
            .ok_or_else(|| sqlx::Error::Protocol("event internal_id is not a ULID".into()))?,
        account_id: uuid_text(row.try_get("account_id")?),
        environment_id: uuid_text(row.try_get("workspace_id")?),
        source: String::new(),
        source_id: None,
        received_at: go_time(stored_time(row, "received_at")?),
        id: row.try_get("event_id")?,
        name: row.try_get("event_name")?,
        data: object_or_empty(&row.try_get::<String, _>("event_data")?),
        user: object_or_empty(&row.try_get::<String, _>("event_user")?),
        ts: stored_time(row, "event_ts")?.timestamp_millis(),
        v: row
            .try_get::<Option<String>, _>("event_v")?
            .unwrap_or_default(),
    })
}

/// `GET /v1/events` (Go `getEvents`).
pub(crate) async fn list_events(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    if let Some(denied) = authorize(&state, &headers) {
        return denied;
    }
    // Go: strconv.Atoi error is 0 (the default); util.Bound(limit, 1, MaxEvents).
    let mut limit = params
        .get("limit")
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or(0);
    if limit == 0 {
        limit = DEFAULT_EVENTS;
    }
    let limit = limit.clamp(1, MAX_EVENTS);

    let cursor = match params.get("cursor").filter(|value| !value.is_empty()) {
        Some(cursor) => match parse_ulid(cursor) {
            Some(cursor) => cursor,
            None => {
                return public_error(StatusCode::BAD_REQUEST, "Invalid cursor query parameter");
            }
        },
        // Go: endULID, the largest ULID.
        None => [0xFF; 16],
    };
    let now = intake::sqlite_timestamp(crate::pause::now_ms());
    // Go (sic): the received_before failure message names received_after.
    let newest = match params.get("received_before").filter(|v| !v.is_empty()) {
        Some(text) => match sdk_transport::retry::parse_go_date_ms(text) {
            Some(ms) => intake::sqlite_timestamp(ms),
            None => {
                return public_error(
                    StatusCode::BAD_REQUEST,
                    "Invalid received_after query parameter",
                );
            }
        },
        None => now.clone(),
    };
    // Go WorkspaceEventsOpts.Validate: the oldest defaults to one hour ago.
    let oldest = match params.get("received_after").filter(|v| !v.is_empty()) {
        Some(text) => match sdk_transport::retry::parse_go_date_ms(text) {
            Some(ms) => intake::sqlite_timestamp(ms),
            None => {
                return public_error(
                    StatusCode::BAD_REQUEST,
                    "Invalid received_after query parameter",
                );
            }
        },
        None => intake::sqlite_timestamp(crate::pause::now_ms() - 3_600_000),
    };
    let name = params.get("name").filter(|name| !name.is_empty());

    // Go newEventsQueryBuilder; julianday compares the stored text as times.
    let mut sql = format!(
        "SELECT {EVENT_COLUMNS} FROM events
         WHERE julianday(received_at) <= julianday(?)
           AND julianday(received_at) >= julianday(?)
           AND internal_id < ?"
    );
    if name.is_some() {
        sql.push_str(" AND event_name IN (?)");
    }
    sql.push_str(" AND event_name NOT LIKE 'inngest/%' ORDER BY internal_id DESC LIMIT ?");
    let mut query = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(newest)
        .bind(oldest)
        .bind(cursor.as_slice());
    if let Some(name) = name {
        query = query.bind(name);
    }
    let rows = query.bind(limit).fetch_all(&state.db).await;
    match rows.and_then(|rows| rows.iter().map(event_view).collect::<Result<Vec<_>, _>>()) {
        // Do not cache this response (Go).
        Ok(events) => write_response(&events, None),
        Err(error) => {
            eprintln!("inngest-service: query events: {error}");
            public_error(StatusCode::INTERNAL_SERVER_ERROR, "Unable to query events")
        }
    }
}

/// `GET /v1/events/{eventID}` (Go `getEvent`).
pub(crate) async fn get_event(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(event_id): Path<String>,
) -> Response {
    if let Some(denied) = authorize(&state, &headers) {
        return denied;
    }
    let Some(id) = parse_ulid(&event_id) else {
        return public_error(
            StatusCode::BAD_REQUEST,
            &format!("Invalid event ID: {event_id}"),
        );
    };
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "SELECT {EVENT_COLUMNS} FROM events WHERE internal_id = ?"
    )))
    .bind(id.as_slice())
    .fetch_optional(&state.db)
    .await;
    match row.and_then(|row| row.as_ref().map(event_view).transpose()) {
        Ok(Some(event)) => write_response(&event, Some(Duration::from_secs(5))),
        Ok(None) => public_error(StatusCode::NOT_FOUND, "Event not found"),
        Err(error) => {
            eprintln!("inngest-service: query event: {error}");
            public_error(StatusCode::INTERNAL_SERVER_ERROR, "Unable to query events")
        }
    }
}

/// Go `cqrs.FunctionRun`.
#[derive(Serialize)]
struct RunView {
    run_id: String,
    run_started_at: String,
    function_id: String,
    function_version: i64,
    environment_id: String,
    event_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    batch_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    original_run_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cron: Option<String>,
    status: &'static str,
    ended_at: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    output: Option<Box<RawValue>>,
}

const RUN_SELECT: &str = "SELECT r.run_id, r.run_started_at, r.function_id, r.function_version,
        r.workspace_id, r.event_id, r.batch_id, r.original_run_id, r.cron,
        f.status AS finish_status, f.output AS finish_output, f.created_at AS finish_created_at
     FROM function_runs r LEFT JOIN function_finishes f ON f.run_id = r.run_id";

/// Go `enums.RunStatusString`; an unknown name leaves the zero value, Running.
fn run_status(name: &str) -> &'static str {
    [
        "Running",
        "Completed",
        "Failed",
        "Cancelled",
        "Overflowed",
        "Scheduled",
        "Unknown",
        "Skipped",
    ]
    .into_iter()
    .find(|known| *known == name)
    .unwrap_or("Running")
}

/// A ULID blob that Go treats as unset (`IsZero`) is omitted.
fn optional_ulid(bytes: Option<Vec<u8>>) -> Option<String> {
    bytes
        .filter(|bytes| bytes.iter().any(|byte| *byte != 0))
        .and_then(|bytes| ulid_from_blob(&bytes))
}

/// Go `toCQRSRun`.
fn run_view(row: &SqliteRow) -> Result<RunView, sqlx::Error> {
    let protocol = |message: &str| sqlx::Error::Protocol(message.to_owned());
    let run_id: Vec<u8> = row.try_get("run_id")?;
    let event_id: Vec<u8> = row.try_get("event_id")?;
    let finish_status: Option<String> = row.try_get("finish_status")?;
    let (status, ended_at, output) = match finish_status {
        Some(status) => {
            let output: Option<String> = row.try_get("finish_output")?;
            let created: String = row.try_get("finish_created_at")?;
            let created = parse_stored_time(&created)
                .ok_or_else(|| protocol("unparseable function finish time"))?;
            (
                run_status(&status),
                Some(go_time(created)),
                Some(ensure_json(&output.unwrap_or_default())),
            )
        }
        None => ("Running", None, None),
    };
    Ok(RunView {
        run_id: ulid_from_blob(&run_id).ok_or_else(|| protocol("run_id is not a ULID"))?,
        run_started_at: go_time(stored_time(row, "run_started_at")?),
        function_id: uuid_text(row.try_get("function_id")?),
        function_version: row.try_get("function_version")?,
        environment_id: uuid_text(row.try_get("workspace_id")?),
        event_id: ulid_from_blob(&event_id).ok_or_else(|| protocol("event_id is not a ULID"))?,
        batch_id: optional_ulid(row.try_get("batch_id")?),
        original_run_id: optional_ulid(row.try_get("original_run_id")?),
        cron: row
            .try_get::<Option<String>, _>("cron")?
            .filter(|cron| !cron.is_empty()),
        status,
        ended_at,
        output,
    })
}

/// Go `util.EnsureJSON`: text that is not JSON is returned as a JSON string.
fn ensure_json(text: &str) -> Box<RawValue> {
    RawValue::from_string(text.to_owned()).unwrap_or_else(|_| {
        let quoted = serde_json::to_string(text).unwrap_or_else(|_| "\"\"".into());
        RawValue::from_string(quoted).expect("a JSON string literal is valid JSON")
    })
}

/// `GET /v1/events/{eventID}/runs` (Go `getEventRuns`).
pub(crate) async fn event_runs(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(event_id): Path<String>,
) -> Response {
    if let Some(denied) = authorize(&state, &headers) {
        return denied;
    }
    let Some(id) = parse_ulid(&event_id) else {
        return public_error(
            StatusCode::BAD_REQUEST,
            &format!("Invalid event ID: {event_id}"),
        );
    };
    let rows = sqlx::query(sqlx::AssertSqlSafe(format!(
        "{RUN_SELECT} WHERE r.event_id = ?"
    )))
    .bind(id.as_slice())
    .fetch_all(&state.db)
    .await;
    match rows.and_then(|rows| rows.iter().map(run_view).collect::<Result<Vec<_>, _>>()) {
        Ok(runs) => write_response(&runs, Some(Duration::from_secs(15))),
        Err(error) => {
            eprintln!("inngest-service: query event runs: {error}");
            public_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Unable to query event runs",
            )
        }
    }
}

/// Go `TraceReader.GetRun`: the run joined with its finish. A missing run is
/// an error to the caller, as in Go (`sql.ErrNoRows`).
async fn load_run(state: &AppState, id: &[u8; 16]) -> Result<RunView, sqlx::Error> {
    let row = sqlx::query(sqlx::AssertSqlSafe(format!(
        "{RUN_SELECT} WHERE r.run_id = ?"
    )))
    .bind(id.as_slice())
    .fetch_optional(&state.db)
    .await?
    .ok_or(sqlx::Error::RowNotFound)?;
    run_view(&row)
}

/// `GET /v1/runs/{runID}` (Go `GetFunctionRun`). Go answers 500, not 404, when
/// the run cannot be loaded.
pub(crate) async fn get_run(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
) -> Response {
    if let Some(denied) = authorize(&state, &headers) {
        return denied;
    }
    let Some(id) = parse_ulid(&run_id) else {
        return public_error(
            StatusCode::BAD_REQUEST,
            &format!("Invalid run ID: {run_id}"),
        );
    };
    match load_run(&state, &id).await {
        Ok(run) => write_response(&run, Some(Duration::from_secs(3))),
        Err(error) => {
            if !matches!(error, sqlx::Error::RowNotFound) {
                eprintln!("inngest-service: load run: {error}");
            }
            public_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!("Unable to load function run: {run_id}"),
            )
        }
    }
}

/// Go `queue.JobResponse` (no JSON tags on `JobID` and `Raw`).
#[derive(Serialize)]
struct JobView {
    #[serde(rename = "JobID")]
    job_id: String,
    at: String,
    position: i64,
    kind: String,
    attempt: i64,
    #[serde(rename = "Raw")]
    raw: Box<RawValue>,
}

/// Go `redis_state.RunJobs`: the items of the run's queue index, those of this
/// workspace, with their position in the function's queue.
async fn run_jobs(
    state: &AppState,
    function_id: &str,
    run_id: &str,
) -> Result<Vec<JobView>, String> {
    let mut connection = crate::valkey::data_connection(&state.valkey_config).await?;
    let index = format!("{{queue}}:idx:run:{run_id}");
    let (_cursor, elements): (String, Vec<String>) = redis::cmd("ZSCAN")
        .arg(&index)
        .arg(0)
        .arg("COUNT")
        .arg(RUN_JOBS_LIMIT)
        .query_async(&mut connection)
        .await
        .map_err(|error| format!("error reading index: {error}"))?;
    // ZSCAN returns interleaved [member, score] pairs; keep the members.
    let members: Vec<&String> = elements.iter().step_by(2).collect();
    if members.is_empty() {
        return Ok(Vec::new());
    }
    let mut command = redis::cmd("HMGET");
    command.arg("{queue}:queue:item");
    for member in &members {
        command.arg(member.as_str());
    }
    let items: Vec<Option<String>> = command
        .query_async(&mut connection)
        .await
        .map_err(|error| format!("error reading jobs: {error}"))?;

    let mut jobs = Vec::new();
    for item in items.into_iter().flatten().filter(|item| !item.is_empty()) {
        let value: Value = serde_json::from_str(&item)
            .map_err(|error| format!("error unmarshalling queue item: {error}"))?;
        let workspace = value
            .pointer("/data/identifier/wsID")
            .and_then(Value::as_str);
        if workspace != Some(intake::WORKSPACE_ID) {
            continue;
        }
        let id = value.get("id").and_then(Value::as_str).unwrap_or_default();
        let position: Option<i64> = redis::cmd("ZRANK")
            .arg(format!("{{queue}}:queue:sorted:{function_id}"))
            .arg(id)
            .query_async(&mut connection)
            .await
            .map_err(|error| format!("error reading queue position: {error}"))?;
        let at_ms = value.get("at").and_then(Value::as_i64).unwrap_or_default();
        jobs.push(JobView {
            job_id: id.to_owned(),
            at: go_time(DateTime::from_timestamp_millis(at_ms).unwrap_or_default()),
            // A nil reply (not in the queue's sorted set) is 0, as in Go.
            position: position.unwrap_or_default(),
            kind: value
                .pointer("/data/kind")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            attempt: value
                .pointer("/data/attempt")
                .and_then(Value::as_i64)
                .unwrap_or_default(),
            raw: RawValue::from_string(item).map_err(|error| error.to_string())?,
        });
    }
    Ok(jobs)
}

/// `GET /v1/runs/{runID}/jobs` (Go `GetFunctionRunJobs`).
pub(crate) async fn get_run_jobs(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(run_id): Path<String>,
) -> Response {
    if let Some(denied) = authorize(&state, &headers) {
        return denied;
    }
    let Some(id) = parse_ulid(&run_id) else {
        return public_error(
            StatusCode::BAD_REQUEST,
            &format!("Invalid run ID: {run_id}"),
        );
    };
    let run = match load_run(&state, &id).await {
        Ok(run) => run,
        Err(error) => {
            if !matches!(error, sqlx::Error::RowNotFound) {
                eprintln!("inngest-service: load run: {error}");
            }
            return public_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!("Unable to load function run: {run_id}"),
            );
        }
    };
    match run_jobs(&state, &run.function_id, &run.run_id).await {
        Ok(jobs) => write_response(&jobs, Some(Duration::from_secs(5))),
        Err(error) => {
            eprintln!("inngest-service: read run jobs: {error}");
            public_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!("Unable to read run jobs: {error}"),
            )
        }
    }
}

/// Go `cqrs.Function` (`GetAppFunctions` encodes a bare array of these).
#[derive(Serialize)]
struct FunctionView {
    internal_id: String,
    env_id: String,
    app_id: String,
    id: String,
    name: String,
    config: Box<RawValue>,
    created_at: String,
    archived_at: String,
}

/// Go zero `time.Time` (`ArchivedAt` of a function that is not archived).
const ZERO_TIME: &str = "0001-01-01T00:00:00Z";

fn function_view(row: &SqliteRow) -> Result<FunctionView, sqlx::Error> {
    let config: String = row.try_get("config")?;
    let archived: Option<String> = row.try_get("archived_at")?;
    Ok(FunctionView {
        internal_id: uuid_text(row.try_get("id")?),
        // Go domainFunction leaves EnvID unset.
        env_id: NIL_UUID.to_owned(),
        app_id: uuid_text(row.try_get("app_id")?),
        id: row.try_get("slug")?,
        name: row.try_get("name")?,
        config: RawValue::from_string(config)
            .map_err(|_| sqlx::Error::Protocol("stored function config is not JSON".into()))?,
        created_at: go_time(stored_time(row, "created_at")?),
        archived_at: archived
            .and_then(|text| parse_stored_time(&text))
            .map_or_else(|| ZERO_TIME.to_owned(), go_time),
    })
}

/// `GET /v1/functions`: every active function of an active app (Go sqlc
/// `GetFunctions`), shaped like Go's per-app `GetAppFunctions` response.
pub(crate) async fn list_functions(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if let Some(denied) = authorize(&state, &headers) {
        return denied;
    }
    let rows = sqlx::query(
        "SELECT functions.id, functions.app_id, functions.name, functions.slug,
                functions.config, functions.created_at, functions.archived_at
         FROM functions JOIN apps ON apps.id = functions.app_id
         WHERE functions.archived_at IS NULL AND apps.archived_at IS NULL
         ORDER BY functions.id",
    )
    .fetch_all(&state.db)
    .await;
    match rows.and_then(|rows| {
        rows.iter()
            .map(function_view)
            .collect::<Result<Vec<_>, _>>()
    }) {
        Ok(functions) => Json(functions).into_response(),
        Err(error) => {
            eprintln!("inngest-service: query functions: {error}");
            public_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Unable to query functions",
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn go_time_trims_fraction_zeros() {
        let time = DateTime::from_timestamp_millis(1_700_000_000_120).unwrap();
        assert_eq!(go_time(time), "2023-11-14T22:13:20.12Z");
        let time = DateTime::from_timestamp_millis(1_700_000_000_000).unwrap();
        assert_eq!(go_time(time), "2023-11-14T22:13:20Z");
    }

    #[test]
    fn stored_times_parse_in_service_and_go_formats() {
        for text in [
            "2023-11-14 22:13:20",
            "2023-11-14 22:13:20.5",
            "2023-11-14T22:13:20.500Z",
            "2023-11-14 22:13:20.5+00:00",
            "2023-11-14 22:13:20.5 +0000",
        ] {
            assert!(parse_stored_time(text).is_some(), "{text}");
        }
        assert!(parse_stored_time("yesterday").is_none());
    }

    #[test]
    fn integral_floats_encode_as_go_integers() {
        let value: Value = serde_json::from_str(r#"{"a":[1.0,2.5,{"b":3.0}],"c":"x"}"#).unwrap();
        assert_eq!(
            go_numbers(value).to_string(),
            r#"{"a":[1,2.5,{"b":3}],"c":"x"}"#
        );
    }

    #[test]
    fn non_json_output_is_a_json_string() {
        assert_eq!(ensure_json("{\"a\":1}").get(), "{\"a\":1}");
        assert_eq!(
            ensure_json("plain \"text\"").get(),
            "\"plain \\\"text\\\"\""
        );
        assert_eq!(ensure_json("").get(), "\"\"");
    }
}
