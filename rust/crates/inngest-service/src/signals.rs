//! `POST /v1/signals` (Go pkg/api/apiv1/signals.go receiveSignal): sends a
//! signal to the run that waits for it with `step.waitForSignal`.
use crate::{AppState, pause};
use axum::{
    Json,
    body::Bytes,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use serde::Deserialize;
use serde_json::{json, value::RawValue};

/// Go ReceiveSignalRequest.
#[derive(Deserialize)]
struct ReceiveSignalRequest {
    #[serde(default)]
    signal: String,
    #[serde(default)]
    data: Option<Box<RawValue>>,
}

/// Go publicerr.Error as publicerr.WriteHTTP encodes it.
pub(crate) fn public_error(status: StatusCode, message: &str) -> Response {
    (
        status,
        Json(json!({"error": message, "data": null, "status": status.as_u16()})),
    )
        .into_response()
}

pub(crate) async fn receive(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if !state.is_authorized(&headers) {
        return public_error(StatusCode::UNAUTHORIZED, "No auth found");
    }
    let request: ReceiveSignalRequest = match serde_json::from_slice(&body) {
        Ok(request) => request,
        Err(_) => return public_error(StatusCode::BAD_REQUEST, "Invalid signal data"),
    };
    // Go ResumeSignal errors on an empty signal ID; the handler reports it as
    // a 500 after its retries.
    if request.signal.is_empty() {
        return public_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to receive signal",
        );
    }
    match pause::resume_signal(
        &state.db,
        &request.signal,
        request.data.as_deref(),
        pause::now_ms(),
    )
    .await
    {
        Ok(Some(run_id)) => (
            StatusCode::OK,
            Json(json!({
                "data": {"run_id": run_id},
                "metadata": {
                    "fetched_at": chrono::Utc::now()
                        .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true),
                },
            })),
        )
            .into_response(),
        Ok(None) => public_error(StatusCode::NOT_FOUND, "No signal found"),
        // A payload that cannot be a step output (over the step size limit).
        Err(pause::ResumeSignalError::TooLarge) => {
            public_error(StatusCode::BAD_REQUEST, "Invalid signal data")
        }
        Err(pause::ResumeSignalError::Store(error)) => {
            eprintln!("inngest-service: receive signal: {error}");
            public_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to receive signal",
            )
        }
    }
}
