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
use std::collections::BTreeMap;

use crate::{AppState, intake, run_status, signals::public_error};

/// Go `enums.RunStatus`.
const COMPLETED: i64 = 1;
const FAILED: i64 = 2;
const OVERFLOWED: i64 = 4;

type Store = RunStateStore<MultiplexedConnection>;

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
) -> Result<Value, RunStateError> {
    let mut actions = BTreeMap::new();
    for (id, input) in inputs {
        if !outputs.contains_key(&id) {
            let wrapped = wrap_step_input(&input)?;
            actions.insert(
                id,
                Value::String(base64::engine::general_purpose::STANDARD.encode(wrapped)),
            );
        }
    }
    for (id, output) in outputs {
        actions.insert(id, go_json_value(&output)?);
    }
    Ok(Value::Object(actions.into_iter().collect()))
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
    Ok(RunStateStore::new(connection, RunStateKeys::default()))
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
        Part::Actions => go_actions(
            store.load_step_inputs(&function, run).await?,
            store.load_step_outputs(&function, run).await?,
        )?,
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
}
