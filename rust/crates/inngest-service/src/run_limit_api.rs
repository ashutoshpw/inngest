use std::collections::HashMap;

use axum::{
    extract::{Query, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use serde::Serialize;

use crate::AppState;

pub(crate) async fn set_step(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let function_id = params.get("functionId").cloned().unwrap_or_default();
    let Some(raw_limit) = params.get("limit") else {
        return invalid_limit("");
    };
    let Ok(limit) = raw_limit.parse::<i64>() else {
        return invalid_limit(raw_limit);
    };
    state.run_limits.set_step_limit(function_id, limit).await;
    StatusCode::OK.into_response()
}

pub(crate) async fn remove_step(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let function_id = params
        .get("functionId")
        .map(String::as_str)
        .unwrap_or_default();
    if state.run_limits.remove_step_limit(function_id).await {
        StatusCode::OK.into_response()
    } else {
        limit_error(
            StatusCode::NOT_FOUND,
            format!("No step limit set for function: {function_id}"),
        )
    }
}

pub(crate) async fn set_state_size(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let function_id = params.get("functionId").cloned().unwrap_or_default();
    let Some(raw_limit) = params.get("limit") else {
        return invalid_limit("");
    };
    let Ok(limit) = raw_limit.parse::<i64>() else {
        return invalid_limit(raw_limit);
    };
    state
        .run_limits
        .set_state_size_limit(function_id, limit)
        .await;
    StatusCode::OK.into_response()
}

pub(crate) async fn remove_state_size(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let function_id = params
        .get("functionId")
        .map(String::as_str)
        .unwrap_or_default();
    if state.run_limits.remove_state_size_limit(function_id).await {
        StatusCode::OK.into_response()
    } else {
        limit_error(
            StatusCode::NOT_FOUND,
            format!("No state size limit set for function: {function_id}"),
        )
    }
}

fn invalid_limit(raw: &str) -> Response {
    limit_error(StatusCode::BAD_REQUEST, format!("Invalid limit: {raw}"))
}

fn limit_error(status: StatusCode, message: String) -> Response {
    #[derive(Serialize)]
    struct ErrorBody<'a> {
        error: &'a str,
        data: Option<()>,
        status: u16,
    }

    let mut body = serde_json::to_string(&ErrorBody {
        error: &message,
        data: None,
        status: status.as_u16(),
    })
    .expect("run limit error is serializable");
    body.push('\n');
    (status, [(header::CONTENT_TYPE, "application/json")], body).into_response()
}
