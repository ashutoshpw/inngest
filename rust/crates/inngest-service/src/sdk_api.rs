//! The `/v0` routes the SDKs call (Go `pkg/coreapi/coreapi.go`):
//! `GET /v0/runs/{id}/batch|actions` fetch the events and steps of a request
//! sent with `use_api`, `DELETE /v0/runs/{id}` cancels a run and
//! `POST /v0/telemetry` takes SDK telemetry.

use axum::{
    extract::{Path, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use base64::Engine as _;
use native_step_state::{
    go_json::go_json,
    run_state::{RunMetadata, RunStateError, RunStateKeys, RunStateStore, wrap_step_input},
};
use redis::aio::MultiplexedConnection;
use serde::Deserialize;
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};

use crate::{AppState, intake, run_status, signals::public_error};

/// Go `enums.RunStatus`.
const COMPLETED: i64 = 1;
const FAILED: i64 = 2;
const OVERFLOWED: i64 = 4;

type Store = RunStateStore<MultiplexedConnection>;
const MAX_RUN_QUEUE_ITEMS: i64 = 10_000;
const RUN_QUEUE_READ_CHUNK: usize = 128;

fn go_json_value(raw: &[u8]) -> Result<Value, RunStateError> {
    native_step_state::go_json::validate_go_json(raw)
        .map_err(|error| RunStateError::Invalid(format!("stored state: {error}")))?;
    let text = String::from_utf8_lossy(raw);
    let text = replace_unpaired_surrogates(&text);
    let mut deserializer = serde_json::Deserializer::from_str(&text);
    deserializer.disable_recursion_limit();
    let value = {
        let stack_safe = serde_stacker::Deserializer::new(&mut deserializer);
        Value::deserialize(stack_safe)
            .map_err(|error| RunStateError::Invalid(format!("stored state: {error}")))?
    };
    deserializer
        .end()
        .map_err(|error| RunStateError::Invalid(format!("stored state: {error}")))?;
    Ok(value)
}

fn replace_unpaired_surrogates(json: &str) -> String {
    fn hex_quad(bytes: &[u8]) -> u16 {
        u16::from_str_radix(std::str::from_utf8(bytes).expect("validated JSON hex"), 16)
            .expect("validated JSON hex")
    }

    let bytes = json.as_bytes();
    let mut output = Vec::with_capacity(bytes.len());
    let mut quoted = false;
    let mut offset = 0;
    while offset < bytes.len() {
        match (quoted, bytes[offset]) {
            (false, b'"') => {
                quoted = true;
                output.push(b'"');
                offset += 1;
            }
            (false, byte) => {
                output.push(byte);
                offset += 1;
            }
            (true, b'"') => {
                quoted = false;
                output.push(b'"');
                offset += 1;
            }
            (true, b'\\') if bytes.get(offset + 1) != Some(&b'u') => {
                output.extend_from_slice(&bytes[offset..offset + 2]);
                offset += 2;
            }
            (true, b'\\') => {
                let first = hex_quad(&bytes[offset + 2..offset + 6]);
                if (0xd800..=0xdbff).contains(&first) {
                    let second = (bytes.get(offset + 6..offset + 8) == Some(b"\\u"))
                        .then(|| hex_quad(&bytes[offset + 8..offset + 12]));
                    if second.is_some_and(|unit| (0xdc00..=0xdfff).contains(&unit)) {
                        output.extend_from_slice(&bytes[offset..offset + 12]);
                        offset += 12;
                    } else {
                        output.extend_from_slice(b"\\ufffd");
                        offset += 6;
                    }
                } else if (0xdc00..=0xdfff).contains(&first) {
                    output.extend_from_slice(b"\\ufffd");
                    offset += 6;
                } else {
                    output.extend_from_slice(&bytes[offset..offset + 6]);
                    offset += 6;
                }
            }
            (true, byte) => {
                output.push(byte);
                offset += 1;
            }
        }
    }
    String::from_utf8(output).expect("JSON was made valid UTF-8 before surrogate normalization")
}

fn drop_value_iteratively(root: Value) {
    let mut pending = vec![root];
    while let Some(value) = pending.pop() {
        match value {
            Value::Array(values) => pending.extend(values),
            Value::Object(values) => pending.extend(values.into_values()),
            _ => {}
        }
    }
}

fn go_actions(
    inputs: BTreeMap<String, Vec<u8>>,
    outputs: BTreeMap<String, Vec<u8>>,
    hidden_steps: &HashSet<String>,
) -> Result<Value, RunStateError> {
    let mut actions = BTreeMap::new();
    for (id, input) in inputs {
        if !outputs.contains_key(&id) && !hidden_steps.contains(&id) {
            let wrapped = wrap_step_input(&input)?;
            actions.insert(
                id,
                Value::String(base64::engine::general_purpose::STANDARD.encode(wrapped)),
            );
        }
    }
    for (id, output) in outputs {
        if !hidden_steps.contains(&id) {
            actions.insert(id, go_json_value(&output)?);
        }
    }
    Ok(Value::Object(actions.into_iter().collect()))
}

struct PauseVisibility {
    unsettled_steps: HashSet<String>,
    applied_resume_data: BTreeMap<String, Vec<u8>>,
}

fn sleep_step_from_queue_item(
    raw: &[u8],
    run: &str,
    now_ms: i64,
) -> Result<Option<(String, bool)>, RunStateError> {
    let item: native_step_state::queue_item::QueueItem = serde_json::from_slice(raw)
        .map_err(|error| RunStateError::Invalid(format!("stored queue item: {error}")))?;
    if item.data.kind != native_step_state::queue_item::KIND_SLEEP
        || item.data.identifier.run_id != run
    {
        return Ok(None);
    }
    let claimed = item.is_leased(now_ms);
    let Some(payload) = item.data.payload else {
        return Ok(None);
    };
    let edge: native_step_state::queue_item::PayloadEdge = serde_json::from_str(payload.get())
        .map_err(|error| RunStateError::Invalid(format!("stored sleep edge: {error}")))?;
    if edge.edge.outgoing.is_empty() {
        Ok(None)
    } else {
        Ok(Some((edge.edge.outgoing, claimed)))
    }
}

/// Queue state needed to expose a scheduled sleep only after its wake handler
/// reaches the persisted completion marker.
#[derive(Default)]
pub(crate) struct SleepQueueSteps {
    unclaimed: HashSet<String>,
    claimed: HashSet<String>,
}

/// A sleep's null result is saved by the native continuation when the timer is
/// scheduled. Track live timer items and their claim state so `/actions` can
/// wait for the wake handler's persisted completion marker.
pub(crate) async fn sleep_queue_steps_in(
    connection: &mut MultiplexedConnection,
    run: &str,
) -> Result<SleepQueueSteps, RunStateError> {
    sleep_queue_steps_with_keys_in(
        connection,
        &native_step_state::queue_store::QueueKeys::default(),
        run,
    )
    .await
}

pub(crate) async fn sleep_queue_steps_with_keys_in(
    connection: &mut MultiplexedConnection,
    keys: &native_step_state::queue_store::QueueKeys,
    run: &str,
) -> Result<SleepQueueSteps, RunStateError> {
    let now_ms = crate::pause::now_ms();
    let run_index = keys.run_index(run);
    let item_count: i64 = redis::cmd("ZCARD")
        .arg(&run_index)
        .query_async(&mut *connection)
        .await?;
    if !(0..=MAX_RUN_QUEUE_ITEMS).contains(&item_count) {
        return Err(RunStateError::Invalid(
            "run queue index is out of bounds".into(),
        ));
    }
    let ids: Vec<String> = redis::cmd("ZRANGE")
        .arg(&run_index)
        .arg(0)
        .arg(item_count.saturating_sub(1))
        .query_async(&mut *connection)
        .await?;
    let mut sleeping = SleepQueueSteps::default();
    for chunk in ids.chunks(RUN_QUEUE_READ_CHUNK) {
        let mut command = redis::cmd("HMGET");
        command.arg(keys.queue_item());
        for id in chunk {
            command.arg(id);
        }
        let items: Vec<Option<Vec<u8>>> = command.query_async(&mut *connection).await?;
        for raw in items.into_iter().flatten() {
            if raw.len() > 262_144 {
                return Err(RunStateError::Invalid(
                    "stored queue item is too large".into(),
                ));
            }
            if let Some((step, claimed)) = sleep_step_from_queue_item(&raw, run, now_ms)? {
                if claimed {
                    sleeping.claimed.insert(step);
                } else {
                    sleeping.unclaimed.insert(step);
                }
            }
        }
    }
    Ok(sleeping)
}

pub(crate) async fn unclaimed_sleep_steps_in(
    connection: &mut MultiplexedConnection,
    run: &str,
) -> Result<HashSet<String>, RunStateError> {
    Ok(sleep_queue_steps_in(connection, run).await?.unclaimed)
}

/// Keep a queued sleep's null placeholder hidden until either its timer item
/// has left the queue or its wake handler has persisted the completed trace
/// span. Claiming the item alone happens before the Go-equivalent SaveStep.
pub(crate) fn sleeping_steps_to_hide(
    queue: &SleepQueueSteps,
    completed_sleep_steps: &HashSet<String>,
) -> HashSet<String> {
    let mut hidden = queue.unclaimed.clone();
    hidden.extend(queue.claimed.difference(completed_sleep_steps).cloned());
    hidden
}

async fn completed_sleep_steps(
    db: &sqlx::SqlitePool,
    run: &str,
) -> Result<HashSet<String>, RunStateError> {
    let rows: Vec<Option<String>> = sqlx::query_scalar(
        r#"SELECT json_extract(attributes, '$."step.id"') FROM spans
           WHERE run_id = ? AND status = 'Completed' AND json_valid(attributes)
             AND json_extract(attributes, '$."step.op"') = 'Sleep'
           LIMIT 10000"#,
    )
    .bind(run)
    .fetch_all(db)
    .await
    .map_err(|error| RunStateError::Invalid(format!("read completed sleep spans: {error}")))?;
    Ok(rows.into_iter().flatten().collect())
}

pub(crate) fn sleep_spans_ready_to_finish(
    saved_step_ids: &[String],
    unclaimed_sleep_steps: &HashSet<String>,
) -> Vec<String> {
    saved_step_ids
        .iter()
        .filter(|step_id| !unclaimed_sleep_steps.contains(*step_id))
        .cloned()
        .collect()
}

async fn sleep_queue_steps(state: &AppState, run: &str) -> Result<SleepQueueSteps, RunStateError> {
    let mut connection = crate::valkey::data_connection(&state.valkey_config)
        .await
        .map_err(RunStateError::Invalid)?;
    let keys = state.direct_keyspace.as_ref().map_or_else(
        native_step_state::queue_store::QueueKeys::default,
        |keyspace| keyspace.queue.clone(),
    );
    sleep_queue_steps_with_keys_in(&mut connection, &keys, run).await
}

/// A pending pause has not saved its step result in Go. Rust stores a timeout
/// placeholder while the held queue item waits, so suppress that placeholder
/// until a match has been applied or the pause has timed out. A consumed pause
/// is marked applied only after Valkey saved `resume_data`; retaining that
/// value also repairs a Valkey snapshot read just before the resume script.
async fn pause_visibility(
    db: &sqlx::SqlitePool,
    run: &str,
) -> Result<PauseVisibility, RunStateError> {
    let rows: Vec<(String, String, i64, Option<String>)> = sqlx::query_as(
        "SELECT step_id, state, applied, resume_data FROM native_pauses
         WHERE run_id = ? AND cancel = 0",
    )
    .bind(run)
    .fetch_all(db)
    .await
    .map_err(|error| RunStateError::Invalid(format!("read pause visibility: {error}")))?;
    let mut visibility = PauseVisibility {
        unsettled_steps: HashSet::new(),
        applied_resume_data: BTreeMap::new(),
    };
    for (step, state, applied, resume_data) in rows {
        if state == "pending" || (state == "consumed" && applied == 0) {
            visibility.unsettled_steps.insert(step);
        } else if state == "consumed"
            && applied == 1
            && let Some(data) = resume_data
        {
            visibility
                .applied_resume_data
                .insert(step, data.into_bytes());
        }
    }
    Ok(visibility)
}

/// Go `ulid.Parse`: either case, written back in upper case.
fn run_id(text: &str) -> Option<String> {
    run_status::ulid_bytes(&text.to_ascii_uppercase()).map(|bytes| intake::ulid_string(&bytes))
}

fn invalid_run_id() -> Response {
    public_error(StatusCode::BAD_REQUEST, "The run ID specified is invalid")
}

async fn store(state: &AppState) -> Result<Store, RunStateError> {
    let connection = crate::valkey::data_connection(&state.valkey_config)
        .await
        .map_err(RunStateError::Invalid)?;
    let keys = state
        .direct_keyspace
        .as_ref()
        .map_or_else(RunStateKeys::default, |keyspace| keyspace.state.clone());
    Ok(RunStateStore::new(connection, keys))
}

#[derive(Clone, Copy)]
enum Part {
    Events,
    Actions,
}

/// The part of Go `state.Manager.Load` these routes answer with, encoded as
/// Go's `json.Encoder` writes `state.Events()` / `state.Actions()`.
async fn load(state: &AppState, run: &str, part: Part) -> Result<String, RunStateError> {
    let store = store(state).await?;
    let metadata: RunMetadata = store.load_metadata(run).await?;
    let function = metadata.identifier.function_id.clone();
    // Go loads the events for either part; without them there is no state.
    let events = store.load_events(&function, run).await?;
    let parse = go_json_value;
    let value = match part {
        Part::Events => Value::Array(
            events
                .iter()
                .map(|event| parse(event.as_bytes()))
                .collect::<Result<_, _>>()?,
        ),
        Part::Actions => {
            let inputs = store.load_step_inputs(&function, run).await?;
            let mut outputs = store.load_step_outputs(&function, run).await?;
            let visibility = pause_visibility(&state.db, run).await?;
            let sleeping = sleep_queue_steps(state, run).await?;
            let completed_sleep_steps = completed_sleep_steps(&state.db, run).await?;
            let sleeping_hidden_steps = sleeping_steps_to_hide(&sleeping, &completed_sleep_steps);
            for (step, data) in visibility.applied_resume_data {
                outputs.insert(step, data);
            }
            let hidden_steps = visibility
                .unsettled_steps
                .union(&sleeping_hidden_steps)
                .cloned()
                .collect();
            go_actions(inputs, outputs, &hidden_steps)?
        }
    };
    let encoded = go_json(&value);
    drop_value_iteratively(value);
    let mut body = encoded.map_err(|_| RunStateError::Invalid("unencodable state".into()))?;
    body.push('\n');
    Ok(body)
}

async fn part(state: AppState, id: String, part: Part) -> Response {
    let Some(run) = run_id(&id) else {
        return invalid_run_id();
    };
    match load(&state, &run, part).await {
        // Go sets no content type, so net/http sniffs this one.
        Ok(body) => ([(header::CONTENT_TYPE, "text/plain; charset=utf-8")], body).into_response(),
        Err(error) => {
            if !matches!(
                error,
                RunStateError::RunNotFound | RunStateError::EventNotFound
            ) {
                eprintln!("inngest-service: load state of run {run}: {error}");
            }
            public_error(
                StatusCode::GONE,
                &format!("runtime state is no longer available for runID: {run}"),
            )
        }
    }
}

/// Go `CoreAPI.GetEventBatch`.
pub(crate) async fn batch(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    part(state, id, Part::Events).await
}

/// Go `CoreAPI.GetActions`.
pub(crate) async fn actions(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    part(state, id, Part::Actions).await
}

/// Go `CoreAPI.CancelRun` (`apiutil.CancelRun`).
///
/// Go only writes `status = Cancelled` into the run's state, and nothing in its
/// executor reads that: the run goes on. The status is not written here, since
/// the dispatcher would refuse a state whose status it does not know.
pub(crate) async fn cancel(State(state): State<AppState>, Path(id): Path<String>) -> Response {
    let Some(run) = run_id(&id) else {
        return invalid_run_id();
    };
    eprintln!("inngest-service: cancelling function, run {run}");
    let metadata = match store(&state).await {
        Ok(store) => store.load_metadata(&run).await,
        Err(error) => Err(error),
    };
    match metadata {
        Err(_) => public_error(
            StatusCode::NOT_FOUND,
            "A function run with the given ID could not be found",
        ),
        Ok(metadata) if matches!(metadata.status, COMPLETED | FAILED | OVERFLOWED) => {
            public_error(StatusCode::CONFLICT, "This function has already completed")
        }
        Ok(_) => StatusCode::NO_CONTENT.into_response(),
    }
}

/// Go `CoreAPI.TrackEvent`. Go forwards the event to Inngest's telemetry; this
/// service sends nothing anywhere.
pub(crate) async fn telemetry() -> StatusCode {
    StatusCode::OK
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::SqlitePoolOptions;

    #[test]
    fn stored_json_follows_go_depth_and_invalid_surrogate_rules() {
        let deep = format!("{}0{}", "[".repeat(256), "]".repeat(256));
        let parsed = go_json_value(deep.as_bytes()).unwrap();
        assert_eq!(go_json(&parsed).unwrap(), deep);
        drop_value_iteratively(parsed);

        let parsed = go_json_value(br#""\ud800""#).unwrap();
        assert_eq!(go_json(&parsed).unwrap(), "\"�\"");
        drop_value_iteratively(parsed);
    }

    #[test]
    fn input_only_actions_keep_go_bytes_encoding_and_outputs_override_inputs() {
        let value = go_actions(
            BTreeMap::from([
                ("pending".into(), br#"{"html":"<tag>&"}"#.to_vec()),
                ("done".into(), br#"{"input":true}"#.to_vec()),
            ]),
            BTreeMap::from([("done".into(), b"42".to_vec())]),
            &HashSet::new(),
        )
        .unwrap();

        assert_eq!(value["done"], 42);
        let encoded = value["pending"].as_str().unwrap();
        assert_eq!(
            base64::engine::general_purpose::STANDARD
                .decode(encoded)
                .unwrap(),
            br#"{"input":{"html":"\u003ctag\u003e\u0026"}}"#
        );
    }

    #[test]
    fn pending_wait_placeholder_is_hidden_but_completed_null_output_remains_visible() {
        let value = go_actions(
            BTreeMap::from([
                ("waiting".into(), br#"{"input":"old"}"#.to_vec()),
                ("input-only".into(), br#"{"input":true}"#.to_vec()),
            ]),
            BTreeMap::from([
                ("waiting".into(), br#"{"data":null}"#.to_vec()),
                ("completed-null".into(), br#"{"data":null}"#.to_vec()),
            ]),
            &HashSet::from(["waiting".into()]),
        )
        .unwrap();

        assert!(value.get("waiting").is_none());
        assert_eq!(value["completed-null"], serde_json::json!({"data": null}));
        let input = value["input-only"].as_str().unwrap();
        assert_eq!(
            base64::engine::general_purpose::STANDARD
                .decode(input)
                .unwrap(),
            br#"{"input":{"input":true}}"#
        );
    }

    #[test]
    fn only_a_live_sleep_queue_item_hides_its_placeholder() {
        let queue_item = |kind: &str, run: &str, step: &str| {
            serde_json::to_vec(&serde_json::json!({
                "id": "sleep-item",
                "at": 100,
                "wt": 100,
                "wfID": "function",
                "wsID": "workspace",
                "data": {
                    "wsID": "workspace",
                    "kind": kind,
                    "identifier": {
                        "runID": run,
                        "wID": "function",
                        "wv": 1,
                        "evtID": "01ARZ3NDEKTSV4RRFFQ69G5FAV",
                        "aID": "account",
                        "wsID": "workspace",
                        "appID": "app"
                    },
                    "atts": 0,
                    "payload": {"edge": {"incoming": "step", "outgoing": step}}
                },
                "eat": 100
            }))
            .unwrap()
        };

        let raw = queue_item("sleep", "run-a", "sleep-step");
        assert_eq!(
            sleep_step_from_queue_item(&raw, "run-a", 50).unwrap(),
            Some(("sleep-step".into(), false))
        );
        assert_eq!(sleep_step_from_queue_item(&raw, "run-b", 50).unwrap(), None);
        let edge = queue_item("edge", "run-a", "ordinary-step");
        assert_eq!(
            sleep_step_from_queue_item(&edge, "run-a", 50).unwrap(),
            None
        );
    }

    #[test]
    fn sleep_queue_item_parser_distinguishes_claimed_unclaimed_and_expired() {
        let queue_item = |lease_id: Option<String>| {
            serde_json::to_vec(&serde_json::json!({
                "id": "sleep-item",
                "at": 100,
                "wt": 100,
                "wfID": "function",
                "wsID": "workspace",
                "leaseID": lease_id,
                "data": {
                    "wsID": "workspace",
                    "kind": "sleep",
                    "identifier": {
                        "runID": "run-a",
                        "wID": "function",
                        "wv": 1,
                        "evtID": "01ARZ3NDEKTSV4RRFFQ69G5FAV",
                        "aID": "account",
                        "wsID": "workspace",
                        "appID": "app"
                    },
                    "atts": 0,
                    "payload": {"edge": {"incoming": "step", "outgoing": "sleep-step"}}
                },
                "eat": 100
            }))
            .unwrap()
        };
        let unclaimed = queue_item(None);
        let claimed = queue_item(Some(ulid::Ulid::from_parts(10_000, 1).to_string()));
        let expired = queue_item(Some(ulid::Ulid::from_parts(4_000, 1).to_string()));
        assert_eq!(
            sleep_step_from_queue_item(&unclaimed, "run-a", 5_000).unwrap(),
            Some(("sleep-step".into(), false))
        );
        assert_eq!(
            sleep_step_from_queue_item(&claimed, "run-a", 5_000).unwrap(),
            Some(("sleep-step".into(), true))
        );
        assert_eq!(
            sleep_step_from_queue_item(&expired, "run-a", 5_000).unwrap(),
            Some(("sleep-step".into(), false))
        );
    }

    #[test]
    fn claimed_sleep_stays_hidden_until_the_handler_finishes_its_trace() {
        let queue = SleepQueueSteps {
            unclaimed: HashSet::from(["not-claimed".into()]),
            claimed: HashSet::from(["claimed".into()]),
        };
        assert_eq!(
            sleeping_steps_to_hide(&queue, &HashSet::new()),
            HashSet::from(["not-claimed".into(), "claimed".into()])
        );
        assert_eq!(
            sleeping_steps_to_hide(&queue, &HashSet::from(["claimed".into()])),
            HashSet::from(["not-claimed".into()])
        );
    }

    #[test]
    fn dequeued_sleep_is_visible_before_the_trace_update_finishes() {
        // The queue item is dequeued only after the SDK response and
        // continuation are confirmed, so dequeue itself proves the wake
        // handler already began its Go-equivalent SaveStep.
        assert!(sleeping_steps_to_hide(&SleepQueueSteps::default(), &HashSet::new()).is_empty());
    }

    #[tokio::test]
    async fn only_completed_sleep_spans_release_claimed_action_placeholders() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query("CREATE TABLE spans (run_id TEXT, status TEXT, attributes TEXT)")
            .execute(&db)
            .await
            .unwrap();
        for (run, status, attributes) in [
            (
                "run-a",
                "Completed",
                r#"{"step.id":"woke","step.op":"Sleep"}"#,
            ),
            (
                "run-a",
                "Waiting",
                r#"{"step.id":"still-waiting","step.op":"Sleep"}"#,
            ),
            (
                "run-a",
                "Completed",
                r#"{"step.id":"ordinary","step.op":"StepRun"}"#,
            ),
            (
                "run-b",
                "Completed",
                r#"{"step.id":"other-run","step.op":"Sleep"}"#,
            ),
            ("run-a", "Completed", "not-json"),
        ] {
            sqlx::query("INSERT INTO spans (run_id, status, attributes) VALUES (?, ?, ?)")
                .bind(run)
                .bind(status)
                .bind(attributes)
                .execute(&db)
                .await
                .unwrap();
        }

        assert_eq!(
            completed_sleep_steps(&db, "run-a").await.unwrap(),
            HashSet::from(["woke".into()])
        );
    }

    #[test]
    fn unclaimed_sleep_item_keeps_its_trace_waiting() {
        let saved = vec!["done-sleep".into(), "waiting-sleep".into()];
        let unclaimed = HashSet::from(["waiting-sleep".into()]);
        assert_eq!(
            sleep_spans_ready_to_finish(&saved, &unclaimed),
            vec!["done-sleep"]
        );
    }

    #[tokio::test]
    async fn unsettled_pause_filter_is_scoped_to_run_step_and_unapplied_resume() {
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        sqlx::query(
            "CREATE TABLE native_pauses (
                run_id TEXT NOT NULL, step_id TEXT NOT NULL, state TEXT NOT NULL,
                applied INTEGER NOT NULL, cancel INTEGER NOT NULL, resume_data TEXT
             )",
        )
        .execute(&db)
        .await
        .unwrap();
        for (run, step, state, applied, cancel, resume_data) in [
            ("run-a", "waiting", "pending", 0, 0, None),
            (
                "run-a",
                "resuming",
                "consumed",
                0,
                0,
                Some("{\"data\":null}"),
            ),
            (
                "run-a",
                "matched",
                "consumed",
                1,
                0,
                Some("{\"data\":{\"name\":\"event\"}}"),
            ),
            ("run-a", "timed-out", "timed_out", 1, 0, None),
            ("run-a", "cancel", "pending", 0, 1, None),
            ("run-b", "same-id", "pending", 0, 0, None),
        ] {
            sqlx::query(
                "INSERT INTO native_pauses
                 (run_id, step_id, state, applied, cancel, resume_data)
                 VALUES (?, ?, ?, ?, ?, ?)",
            )
            .bind(run)
            .bind(step)
            .bind(state)
            .bind(applied)
            .bind(cancel)
            .bind(resume_data)
            .execute(&db)
            .await
            .unwrap();
        }

        let visibility = pause_visibility(&db, "run-a").await.unwrap();
        assert_eq!(
            visibility.unsettled_steps,
            HashSet::from(["waiting".into(), "resuming".into()])
        );
        assert_eq!(
            visibility.applied_resume_data,
            BTreeMap::from([("matched".into(), br#"{"data":{"name":"event"}}"#.to_vec())])
        );

        // The Valkey snapshot could have read the placeholder before the
        // resume script, while this later SQLite read sees it applied.
        let mut outputs = BTreeMap::from([("matched".into(), br#"{"data":null}"#.to_vec())]);
        for (step, data) in &visibility.applied_resume_data {
            outputs.insert(step.clone(), data.clone());
        }
        let actions = go_actions(BTreeMap::new(), outputs, &visibility.unsettled_steps).unwrap();
        assert_eq!(
            actions["matched"],
            serde_json::json!({"data": {"name": "event"}})
        );
    }
}
