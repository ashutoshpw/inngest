//! Go `pkg/testapi`, enabled for either server kind with `TEST_MODE=true`.
//! Reset is a successful no-op for externally configured Valkey and SQLite
//! stores, matching Go without flushing data that may be shared.

use axum::{
    Json, Router,
    extract::{Query, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
};
use native_step_state::run_state::RunStateStore;
use serde_json::json;
use std::{collections::HashMap, time::SystemTime};
use uuid::Uuid;

use crate::{AppState, run_status};

const TWO_YEARS_MS: i64 = 2 * 365 * 24 * 60 * 60 * 1000;
const COMPLETED: i64 = 1;
const FAILED: i64 = 2;
const CANCELLED: i64 = 3;
const OVERFLOWED: i64 = 4;

pub(crate) fn enabled() -> bool {
    std::env::var("TEST_MODE").is_ok_and(|value| value == "true")
}

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/test", get(root))
        .route("/test/", get(root))
        .route("/test/function/pause", post(pause_function))
        .route("/test/queue/function-queue-size", get(function_queue_size))
        .route("/test/function/runs/cancel", post(cancel_function_run))
        .route("/test/reset", post(reset))
}

async fn root() -> &'static str {
    "OK"
}

async fn pause_function(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let Some(function_id) = params.get("fnId") else {
        return text(StatusCode::BAD_REQUEST, "Invalid fnId");
    };
    let Ok(function_id) = Uuid::parse_str(function_id) else {
        return text(StatusCode::BAD_REQUEST, "Invalid fnId");
    };

    state.function_pauses.pause(function_id.to_string()).await;
    text(StatusCode::OK, "OK")
}

async fn function_queue_size(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let Some(account_id) = params.get("accountId") else {
        return text(StatusCode::BAD_REQUEST, "Invalid accountId");
    };
    let Ok(account_id) = Uuid::parse_str(account_id) else {
        return text(StatusCode::BAD_REQUEST, "Invalid accountId");
    };
    let Some(function_id) = params.get("fnId") else {
        return text(StatusCode::BAD_REQUEST, "Invalid fnId");
    };
    let Ok(function_id) = Uuid::parse_str(function_id) else {
        return text(StatusCode::BAD_REQUEST, "Invalid fnId");
    };

    // Go PartitionSize reads only the function's ready sorted set; leased
    // items have moved to the scavenger index and are therefore excluded.
    let queue_keys = state
        .direct_keyspace
        .as_ref()
        .map(|keyspace| keyspace.queue.clone())
        .unwrap_or_default();
    let key = queue_keys.ready_queue(&function_id.to_string());
    let until_ms = unix_ms().saturating_add(TWO_YEARS_MS);
    let mut connection = match crate::valkey::data_connection(&state.valkey_config).await {
        Ok(connection) => connection,
        Err(error) => {
            eprintln!("inngest-service: test queue-size connection: {error}");
            return internal_server_error();
        }
    };
    let count: i64 = match redis::cmd("ZCOUNT")
        .arg(key)
        .arg("-inf")
        .arg(until_ms)
        .query_async(&mut connection)
        .await
    {
        Ok(count) => count,
        Err(error) => {
            eprintln!("inngest-service: test queue-size query: {error}");
            return internal_server_error();
        }
    };

    // Go validates accountId although PartitionSize is keyed by function ID.
    let _ = account_id;
    Json(json!({ "count": count })).into_response()
}

async fn cancel_function_run(
    State(state): State<AppState>,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    let Some(account_id) = params.get("accountId") else {
        return text(StatusCode::BAD_REQUEST, "Invalid accountId");
    };
    let Ok(account_id) = Uuid::parse_str(account_id) else {
        return text(StatusCode::BAD_REQUEST, "Invalid accountId");
    };
    let Some(function_id) = params.get("fnId") else {
        return text(StatusCode::BAD_REQUEST, "Invalid fnId");
    };
    let Ok(function_id) = Uuid::parse_str(function_id) else {
        return text(StatusCode::BAD_REQUEST, "Invalid fnId");
    };
    let Some(run_id) = params.get("runId") else {
        return text(StatusCode::BAD_REQUEST, "Invalid runId");
    };
    let Some(run_bytes) = run_status::ulid_bytes(&run_id.to_ascii_uppercase()) else {
        return text(StatusCode::BAD_REQUEST, "Invalid runId");
    };
    let run_id = crate::intake::ulid_string(&run_bytes);
    let function_id = function_id.to_string();
    let account_id = account_id.to_string();

    // Match Go: pause the function before requesting cancellation. The claim
    // gate admits the cancelled run through this pause for finalization.
    state.function_pauses.pause(function_id.clone()).await;

    let connection = match crate::valkey::data_connection(&state.valkey_config).await {
        Ok(connection) => connection,
        Err(error) => {
            eprintln!("inngest-service: test cancel state connection: {error}");
            return internal_server_error();
        }
    };
    let state_keys = state
        .direct_keyspace
        .as_ref()
        .map(|keyspace| keyspace.state.clone())
        .unwrap_or_default();
    let store = RunStateStore::new(connection, state_keys);
    let metadata = match store.load_metadata(&run_id).await {
        Ok(metadata) => metadata,
        Err(error) => {
            eprintln!("inngest-service: test cancel load metadata for {run_id}: {error}");
            return internal_server_error();
        }
    };

    // RunStateStore is keyed by run ID, unlike Go's tenant-scoped state ID.
    // Recheck the requested tenant and function before writing cancellation.
    let stored_account = Uuid::parse_str(&metadata.identifier.account_id).ok();
    let stored_function = Uuid::parse_str(&metadata.identifier.function_id).ok();
    if metadata.identifier.run_id != run_id
        || stored_account.as_ref().map(Uuid::to_string).as_deref() != Some(account_id.as_str())
        || stored_function.as_ref().map(Uuid::to_string).as_deref() != Some(function_id.as_str())
    {
        return internal_server_error();
    }
    if state.direct_keyspace.is_some() {
        let run_bytes = run_status::ulid_bytes(&run_id).expect("run ID was validated above");
        let direct_owner: bool = match sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM native_run_owners ro
                 JOIN native_outbox o ON o.id = ro.outbox_id
                 WHERE ro.run_id = ? AND ro.owner = 'direct'
                   AND o.account_id = ? AND o.workspace_id = ?
                   AND EXISTS (
                       SELECT 1 FROM native_run_status n
                       WHERE n.run_id = ? AND n.function_id = ?
                   )
             )",
        )
        .bind(&run_id)
        .bind(&account_id)
        .bind(&metadata.identifier.env_id)
        .bind(run_bytes.as_slice())
        .bind(&function_id)
        .fetch_one(&state.db)
        .await
        {
            Ok(direct_owner) => direct_owner,
            Err(error) => {
                eprintln!("inngest-service: test cancel owner check for {run_id}: {error}");
                return internal_server_error();
            }
        };
        if !direct_owner {
            return internal_server_error();
        }
    }
    // Go's Executor.Cancel returns nil when a prior cancellation has already
    // removed the run events; the test endpoint then returns 200. Match that
    // idempotent response only after the tenant and function identity checks.
    if metadata.status == CANCELLED {
        return text(StatusCode::OK, "OK");
    }
    if matches!(metadata.status, COMPLETED | FAILED | OVERFLOWED) {
        return internal_server_error();
    }

    let mut connection = match state.db.acquire().await {
        Ok(connection) => connection,
        Err(error) => {
            eprintln!("inngest-service: test cancel database connection: {error}");
            return internal_server_error();
        }
    };
    let cancellation_step = if state.direct_keyspace.is_some() {
        "cancel:0"
    } else {
        "testapi"
    };
    if let Err(error) = crate::timeouts::request_cancellation(
        &mut connection,
        &run_id,
        &function_id,
        &account_id,
        cancellation_step,
        unix_ms(),
    )
    .await
    {
        eprintln!("inngest-service: test cancel request for {run_id}: {error}");
        return internal_server_error();
    }

    if let Some(keyspace) = state.direct_keyspace.as_ref() {
        let mut connection = match crate::valkey::data_connection(&state.valkey_config).await {
            Ok(connection) => connection,
            Err(error) => {
                eprintln!("inngest-service: test cancel wake connection for {run_id}: {error}");
                return internal_server_error();
            }
        };
        if let Err(error) = crate::executor::direct_cancel::wake_native_cancel(
            &mut connection,
            &keyspace.queue,
            &function_id,
            &account_id,
            &run_id,
        )
        .await
        {
            eprintln!("inngest-service: test cancel wake for {run_id}: {error}");
            return internal_server_error();
        }
    }

    text(StatusCode::OK, "OK")
}

async fn reset() -> Response {
    // Go only flushes miniredis clusters owned by its dev server. When Redis
    // is externally configured, ResetAll is a successful no-op. Rust always
    // uses an externally configured Valkey connection, so never flush it here.
    text(StatusCode::OK, "ok")
}

fn text(status: StatusCode, body: &'static str) -> Response {
    (status, body).into_response()
}

fn internal_server_error() -> Response {
    text(StatusCode::INTERNAL_SERVER_ERROR, "Internal server error")
}

fn unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_millis() as i64)
}
