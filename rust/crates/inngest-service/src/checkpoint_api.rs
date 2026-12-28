//! Direct-owned asynchronous checkpoint writes. This is the `/v1` adapter for
//! Go `checkpoint.CheckpointAsyncSteps`; queue, state and retained source facts
//! must all identify the same direct-owned request before a step is accepted.

use axum::{
    body::Bytes,
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
};
use base64::Engine as _;
use native_step_state::{
    MAX_STEP_OUTPUT,
    queue_store::{QueueKeys, QueueStore},
    run_state::{RunStateStore, SavedStep},
    schedule::{PreparedScheduleV1, ScheduleSource},
};
use redis::{Script, aio::ConnectionLike};
use sdk_transport::{
    sdk_http::SdkHttpResponse,
    sdk_response::{self, GeneratorOpcode, SdkDisposition},
};
use serde::Deserialize;
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use sqlx::Row;
use std::{sync::LazyLock, time::Duration};
use ulid::Ulid;
use uuid::Uuid;

use crate::{AppState, signals::public_error};

/// SDK checkpoint bodies are bounded separately from registration bodies.
/// Go's SDK response limit is 8 MiB and the body also carries checkpoint facts.
pub(crate) const MAX_CHECKPOINT_BODY_BYTES: usize = 8 * 1024 * 1024;
const MAX_CHECKPOINT_STEPS: usize = 1_000;
const DISPATCH_TOKEN_TTL: Duration = Duration::from_secs(30 * 60);

#[derive(Debug, Deserialize)]
struct AsyncCheckpointRequest {
    #[serde(default)]
    run_id: String,
    #[serde(default)]
    fn_id: String,
    #[serde(default, rename = "qi_id")]
    queue_item_ref: String,
    #[serde(default)]
    request_id: String,
    #[serde(default)]
    generation_id: i64,
    #[serde(default)]
    steps: Option<Vec<Box<RawValue>>>,
}

#[derive(Debug, Deserialize, Default)]
struct CheckpointTimingEnvelope {
    #[serde(default, alias = "Timing")]
    timing: Option<Box<RawValue>>,
}

#[derive(Debug, Deserialize, Default)]
struct CheckpointTiming {
    #[serde(default, alias = "A")]
    a: i64,
    #[serde(default, alias = "B")]
    b: i64,
}

#[derive(Debug)]
enum CheckpointOperation {
    StepRun {
        op: GeneratorOpcode,
        output: Vec<u8>,
        started_at_ms: i64,
        ended_at_ms: i64,
    },
    StepPlanned(GeneratorOpcode),
}

#[derive(Debug)]
enum CheckpointError {
    Stale,
    NotFound,
    Store(String),
}

#[derive(Debug)]
enum CheckpointDecodeError {
    Invalid,
    TooLarge,
}

#[derive(Clone, Copy)]
pub(crate) struct CheckpointDispatchIdentity<'a> {
    pub(crate) run_id: &'a str,
    pub(crate) function_id: &'a str,
    pub(crate) account_id: &'a str,
    pub(crate) workspace_id: &'a str,
    pub(crate) app_id: &'a str,
}

pub(crate) async fn async_steps(
    State(state): State<AppState>,
    Path(path_run_id): Path<String>,
    body: Bytes,
) -> Response {
    if body.len() > MAX_CHECKPOINT_BODY_BYTES {
        return public_error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "checkpoint body is too large",
        );
    }
    let request: AsyncCheckpointRequest = match serde_json::from_slice(&body) {
        Ok(request) => request,
        Err(_) => {
            return public_error(StatusCode::BAD_REQUEST, "invalid async checkpoint request");
        }
    };
    let steps = request.steps.as_deref().unwrap_or_default();
    let Ok(path_run) = Ulid::from_string(&path_run_id) else {
        return public_error(StatusCode::BAD_REQUEST, "invalid run ID");
    };
    let Ok(body_run) = Ulid::from_string(&request.run_id) else {
        return public_error(StatusCode::BAD_REQUEST, "invalid run ID");
    };
    let Ok(function_id) = Uuid::parse_str(&request.fn_id) else {
        return public_error(StatusCode::BAD_REQUEST, "invalid function ID");
    };
    let run_id = body_run.to_string();
    let function_id = function_id.to_string();
    if path_run != body_run {
        return public_error(
            StatusCode::BAD_REQUEST,
            "run ID does not match request path",
        );
    }
    if request.generation_id <= 0 || request.generation_id > i32::MAX as i64 {
        return public_error(StatusCode::CONFLICT, "stale async checkpoint dispatch");
    }
    if request.request_id.is_empty() || request.queue_item_ref.is_empty() {
        return public_error(StatusCode::CONFLICT, "stale async checkpoint dispatch");
    }
    if steps.len() > MAX_CHECKPOINT_STEPS {
        return public_error(StatusCode::PAYLOAD_TOO_LARGE, "too many checkpoint steps");
    }
    let Some(keyspace) = state.direct_keyspace.as_ref() else {
        return public_error(
            StatusCode::NOT_IMPLEMENTED,
            "async checkpointing requires a direct-owned service session",
        );
    };

    let mut connection = match crate::valkey::data_connection(&state.valkey_config).await {
        Ok(connection) => connection,
        Err(error) => {
            eprintln!("inngest-service: async checkpoint Valkey connect: {error}");
            return public_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not validate checkpoint dispatch",
            );
        }
    };
    let job_id = match queue_ref_job_id(&request.queue_item_ref) {
        Some(job_id) => job_id,
        None => return public_error(StatusCode::CONFLICT, "stale async checkpoint dispatch"),
    };
    match read_dispatch_token(
        &mut connection,
        &keyspace.queue,
        &job_id,
        request.generation_id,
        &request.request_id,
    )
    .await
    {
        Ok(true) => {}
        Ok(false) => {
            return public_error(StatusCode::CONFLICT, "stale async checkpoint dispatch");
        }
        Err(error) => {
            eprintln!("inngest-service: async checkpoint token lookup: {error}");
            return public_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not validate checkpoint dispatch",
            );
        }
    };
    let queue = QueueStore::new(connection.clone(), keyspace.queue.clone());
    let item = match queue.load(&job_id).await {
        Ok(item) => item,
        Err(native_step_state::queue_store::QueueError::ItemNotFound) => {
            return public_error(StatusCode::CONFLICT, "stale async checkpoint dispatch");
        }
        Err(error) => {
            eprintln!("inngest-service: async checkpoint queue item: {error}");
            return public_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not validate checkpoint dispatch",
            );
        }
    };
    let now_ms = now_ms();
    if item.id != job_id
        || item.generation_id != request.generation_id
        || !item.is_leased(now_ms)
        || item.data.identifier.run_id != run_id
        || item.function_id != function_id
        || item.data.identifier.function_id != function_id
    {
        return public_error(StatusCode::CONFLICT, "stale async checkpoint dispatch");
    }

    let store = RunStateStore::new(connection.clone(), keyspace.state.clone());
    let metadata = match store.load_metadata(&run_id).await {
        Ok(metadata) => metadata,
        Err(native_step_state::run_state::RunStateError::RunNotFound) => {
            return public_error(StatusCode::NOT_FOUND, "run not found");
        }
        Err(error) => {
            eprintln!("inngest-service: async checkpoint run metadata: {error}");
            return public_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not load run state",
            );
        }
    };
    if metadata.identifier.run_id != run_id
        || metadata.identifier.function_id != function_id
        || metadata.identifier.account_id != item.data.identifier.account_id
        || metadata.identifier.env_id != item.data.identifier.env_id
        || metadata.identifier.app_id != item.data.identifier.app_id
        || item.env_id != metadata.identifier.env_id
    {
        return public_error(StatusCode::NOT_FOUND, "run not found");
    }
    match verify_direct_run(
        &state.db,
        &run_id,
        &function_id,
        &metadata.identifier.account_id,
        &metadata.identifier.env_id,
        &metadata.identifier.app_id,
    )
    .await
    {
        Ok(()) => {}
        Err(CheckpointError::NotFound) => {
            return public_error(StatusCode::NOT_FOUND, "run not found");
        }
        Err(CheckpointError::Store(error)) => {
            eprintln!("inngest-service: async checkpoint source validation: {error}");
            return public_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not validate run source",
            );
        }
        Err(_) => return public_error(StatusCode::NOT_FOUND, "run not found"),
    }

    let operations = match steps
        .iter()
        .map(|raw| decode_checkpoint_operation(raw))
        .collect::<Result<Vec<_>, _>>()
    {
        Ok(operations) => operations,
        Err(CheckpointDecodeError::Invalid) => {
            return public_error(StatusCode::BAD_REQUEST, "invalid async checkpoint step");
        }
        Err(CheckpointDecodeError::TooLarge) => {
            return public_error(
                StatusCode::PAYLOAD_TOO_LARGE,
                "checkpoint step output is too large",
            );
        }
    };
    let total_output_bytes = operations
        .iter()
        .filter_map(|operation| match operation {
            CheckpointOperation::StepRun { output, .. } => Some(output.len()),
            CheckpointOperation::StepPlanned(_) => None,
        })
        .sum::<usize>();
    let state_limit = state.run_limits.state_size_limit(&function_id).await;
    if total_output_bytes > 0
        && metadata
            .state_size
            .saturating_add(i64::try_from(total_output_bytes).unwrap_or(i64::MAX))
            > state_limit
    {
        return public_error(
            StatusCode::PAYLOAD_TOO_LARGE,
            "run state size limit exceeded",
        );
    }

    let trace_identity = crate::run_trace::RunIdentity {
        run_id: run_id.clone(),
        account_id: metadata.identifier.account_id.clone(),
        workspace_id: metadata.identifier.env_id.clone(),
        app_id: metadata.identifier.app_id.clone(),
        function_id: function_id.clone(),
    };
    let dispatch_identity = CheckpointDispatchIdentity {
        run_id: &run_id,
        function_id: &function_id,
        account_id: &metadata.identifier.account_id,
        workspace_id: &metadata.identifier.env_id,
        app_id: &metadata.identifier.app_id,
    };
    for operation in operations {
        match validate_dispatch(
            &mut connection,
            &keyspace.queue,
            &job_id,
            request.generation_id,
            &request.request_id,
            &dispatch_identity,
        )
        .await
        {
            Ok(Some(_)) => {}
            Ok(None) => {
                return public_error(StatusCode::CONFLICT, "stale async checkpoint dispatch");
            }
            Err(error) => {
                eprintln!("inngest-service: async checkpoint dispatch recheck: {error}");
                return public_error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "could not validate checkpoint dispatch",
                );
            }
        }
        match operation {
            CheckpointOperation::StepPlanned(op) => {
                let name = step_name(&op);
                if let Err(error) = crate::run_trace::record_step_planned(
                    &state.db,
                    &trace_identity,
                    &op.id,
                    name,
                    now_ms,
                )
                .await
                {
                    eprintln!("inngest-service: async checkpoint planned trace: {error}");
                }
            }
            CheckpointOperation::StepRun {
                op,
                output,
                started_at_ms,
                ended_at_ms,
            } => {
                if output.len() > MAX_STEP_OUTPUT {
                    return public_error(
                        StatusCode::PAYLOAD_TOO_LARGE,
                        "checkpoint step output is too large",
                    );
                }
                match store
                    .save_step(&function_id, &run_id, &op.id, &output, 0)
                    .await
                {
                    Ok(SavedStep::New { .. } | SavedStep::Idempotent { .. }) => {
                        let output_text = match std::str::from_utf8(&output) {
                            Ok(output) => output,
                            Err(_) => {
                                return public_error(
                                    StatusCode::BAD_REQUEST,
                                    "checkpoint step output is invalid",
                                );
                            }
                        };
                        if let Err(error) = crate::run_trace::enqueue_step_run_trace_receipt(
                            &state.db,
                            &trace_identity,
                            None,
                            &op.id,
                            step_name(&op),
                            "StepRun",
                            0,
                            started_at_ms,
                            ended_at_ms,
                            Some(output_text),
                        )
                        .await
                        {
                            eprintln!("inngest-service: async checkpoint trace receipt: {error}");
                            // The output is already durable in Valkey. Returning
                            // an error asks the SDK to include the same StepRun
                            // in its 206 fallback; SaveStep is idempotent, and
                            // that path can still project its trace receipt.
                            return public_error(
                                StatusCode::INTERNAL_SERVER_ERROR,
                                "could not persist checkpoint trace receipt",
                            );
                        }
                        if let Err(error) =
                            crate::run_trace::project_pending_trace_receipts(&state.db, &run_id)
                                .await
                        {
                            // The durable receipt remains queued for the normal
                            // request-entry/terminal reconciliation sweep.
                            eprintln!(
                                "inngest-service: async checkpoint trace projection: {error}"
                            );
                        }
                    }
                    Err(native_step_state::run_state::RunStateError::DuplicateResponse) => {}
                    Err(error) => {
                        eprintln!("inngest-service: async checkpoint save step: {error}");
                        return public_error(
                            StatusCode::BAD_REQUEST,
                            "could not save checkpoint step",
                        );
                    }
                }
            }
        }
    }
    let lease_id = match validate_dispatch(
        &mut connection,
        &keyspace.queue,
        &job_id,
        request.generation_id,
        &request.request_id,
        &dispatch_identity,
    )
    .await
    {
        Ok(Some(lease_id)) => lease_id,
        Ok(None) => {
            return public_error(StatusCode::CONFLICT, "stale async checkpoint dispatch");
        }
        Err(error) => {
            eprintln!("inngest-service: async checkpoint final dispatch recheck: {error}");
            return public_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not validate checkpoint dispatch",
            );
        }
    };
    match reset_attempts(
        &mut connection,
        &keyspace.queue,
        &job_id,
        request.generation_id,
        &request.request_id,
        &dispatch_identity,
        &lease_id,
    )
    .await
    {
        Ok(()) => StatusCode::OK.into_response(),
        Err(CheckpointError::Stale) => {
            public_error(StatusCode::CONFLICT, "stale async checkpoint dispatch")
        }
        Err(CheckpointError::Store(error)) => {
            eprintln!("inngest-service: async checkpoint reset attempts: {error}");
            public_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "could not reset queue item attempts",
            )
        }
        Err(_) => public_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "could not reset queue item attempts",
        ),
    }
}

/// Store one immutable direct SDK request fence before making the outbound
/// request. A later dispatch overwrites the previous generation's token.
pub(crate) async fn register_dispatch<C>(
    connection: &mut C,
    keys: &QueueKeys,
    job_id: &str,
    generation_id: i64,
    request_id: &str,
    lease_id: &str,
    identity: &CheckpointDispatchIdentity<'_>,
) -> Result<bool, redis::RedisError>
where
    C: ConnectionLike + Clone + Send + Sync,
{
    static REGISTER_DISPATCH: LazyLock<Script> =
        LazyLock::new(|| Script::new(include_str!("checkpoint_register_dispatch.lua")));
    let token = dispatch_token(generation_id, request_id);
    let result: i64 = REGISTER_DISPATCH
        .key(dispatch_token_key(keys, job_id))
        .key(keys.queue_item())
        .arg(token)
        .arg(job_id)
        .arg(generation_id)
        .arg(lease_id)
        .arg(identity.run_id)
        .arg(identity.function_id)
        .arg(identity.account_id)
        .arg(identity.workspace_id)
        .arg(identity.app_id)
        .arg(DISPATCH_TOKEN_TTL.as_millis() as u64)
        .invoke_async(connection)
        .await?;
    Ok(result == 1)
}

async fn validate_dispatch<C>(
    connection: &mut C,
    keys: &QueueKeys,
    job_id: &str,
    generation_id: i64,
    request_id: &str,
    identity: &CheckpointDispatchIdentity<'_>,
) -> Result<Option<String>, redis::RedisError>
where
    C: ConnectionLike + Clone + Send + Sync,
{
    static VALIDATE_DISPATCH: LazyLock<Script> =
        LazyLock::new(|| Script::new(include_str!("checkpoint_validate_dispatch.lua")));
    let token = dispatch_token(generation_id, request_id);
    let lease: Option<String> = VALIDATE_DISPATCH
        .key(dispatch_token_key(keys, job_id))
        .key(keys.queue_item())
        .arg(token)
        .arg(job_id)
        .arg(generation_id)
        .arg(identity.run_id)
        .arg(identity.function_id)
        .arg(identity.account_id)
        .arg(identity.workspace_id)
        .arg(identity.app_id)
        .invoke_async(connection)
        .await?;
    Ok(lease)
}

async fn read_dispatch_token<C>(
    connection: &mut C,
    keys: &QueueKeys,
    job_id: &str,
    generation_id: i64,
    request_id: &str,
) -> Result<bool, redis::RedisError>
where
    C: ConnectionLike + Clone + Send + Sync,
{
    let value: Option<String> = redis::cmd("GET")
        .arg(dispatch_token_key(keys, job_id))
        .query_async(connection)
        .await?;
    let Some(value) = value else {
        return Ok(false);
    };
    Ok(value == dispatch_token(generation_id, request_id))
}

fn dispatch_token(generation_id: i64, request_id: &str) -> String {
    format!("{generation_id}\n{request_id}")
}

fn dispatch_token_key(keys: &QueueKeys, job_id: &str) -> String {
    format!("{{{}}}:checkpoint:async:{job_id}", keys.prefix)
}

fn queue_ref_job_id(reference: &str) -> Option<String> {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(reference)
        .ok()?;
    let decoded = std::str::from_utf8(&bytes).ok()?;
    let (job_id, shard_id) = decoded.split_once("::")?;
    (!job_id.is_empty() && shard_id.is_empty()).then(|| job_id.to_owned())
}

fn decode_checkpoint_operation(
    raw: &RawValue,
) -> Result<CheckpointOperation, CheckpointDecodeError> {
    let decoded = sdk_response::decode(SdkHttpResponse {
        status: 206,
        body: raw.get().as_bytes().to_vec(),
        sdk_version: None,
        request_version: -1,
        is_sdk: true,
        no_retry: false,
        retry_after: None,
        retry_at_ms: None,
        content_type: Some("application/json".into()),
    })
    .map_err(|failure| {
        if failure.error == sdk_response::SdkResponseError::ProfileSizeLimit {
            CheckpointDecodeError::TooLarge
        } else {
            CheckpointDecodeError::Invalid
        }
    })?;
    match decoded.disposition {
        SdkDisposition::StepRun(op) if !op.id.is_empty() => {
            let output = op.output();
            if output.len() > MAX_STEP_OUTPUT {
                return Err(CheckpointDecodeError::TooLarge);
            }
            let (started_at_ms, ended_at_ms) =
                step_times(&op).map_err(|_| CheckpointDecodeError::Invalid)?;
            Ok(CheckpointOperation::StepRun {
                op,
                output,
                started_at_ms,
                ended_at_ms,
            })
        }
        SdkDisposition::Parallel(mut ops)
            if ops.len() == 1 && ops[0].op == "StepPlanned" && !ops[0].id.is_empty() =>
        {
            Ok(CheckpointOperation::StepPlanned(ops.remove(0)))
        }
        _ => Err(CheckpointDecodeError::Invalid),
    }
}

fn step_times(op: &GeneratorOpcode) -> Result<(i64, i64), &'static str> {
    let mut deserializer = serde_json::Deserializer::from_str(op.raw.get());
    deserializer.disable_recursion_limit();
    let envelope = {
        let stack_safe = serde_stacker::Deserializer::new(&mut deserializer);
        CheckpointTimingEnvelope::deserialize(stack_safe)
    }
    .map_err(|_| "invalid checkpoint timing")?;
    deserializer
        .end()
        .map_err(|_| "invalid checkpoint timing")?;
    let timing = envelope
        .timing
        .map(|raw| {
            let mut deserializer = serde_json::Deserializer::from_str(raw.get());
            deserializer.disable_recursion_limit();
            CheckpointTiming::deserialize(&mut deserializer)
        })
        .transpose()
        .map_err(|_| "invalid checkpoint timing")?
        .unwrap_or_default();
    let start_ns = timing.a;
    let duration_ns = timing.b.max(1_000_000);
    let end_ns = start_ns.saturating_add(duration_ns);
    Ok((start_ns.div_euclid(1_000_000), end_ns.div_euclid(1_000_000)))
}

fn step_name(op: &GeneratorOpcode) -> &str {
    op.display_name
        .as_deref()
        .or_else(|| (!op.name.is_empty()).then_some(op.name.as_str()))
        .unwrap_or(&op.id)
}

async fn verify_direct_run(
    db: &sqlx::SqlitePool,
    run_id: &str,
    function_id: &str,
    account_id: &str,
    workspace_id: &str,
    app_id: &str,
) -> Result<(), CheckpointError> {
    let run_bytes = Ulid::from_string(run_id)
        .map_err(|_| CheckpointError::NotFound)?
        .to_bytes();
    let rows = sqlx::query(
        "SELECT n.function_id, n.status, n.blocked_reason,
                o.payload, o.account_id, o.workspace_id,
                o.prepared_payload, o.prepared_sha256
         FROM native_run_status n
         JOIN native_run_owners ro ON ro.run_id = ? AND ro.owner = 'direct'
         JOIN native_outbox o ON o.id = ro.outbox_id AND o.kind = 'schedule_run'
         WHERE n.run_id = ? AND n.function_id = ?
         ORDER BY o.id LIMIT 2",
    )
    .bind(run_id)
    .bind(run_bytes.as_slice())
    .bind(function_id)
    .fetch_all(db)
    .await
    .map_err(|error| CheckpointError::Store(error.to_string()))?;
    if rows.len() != 1 {
        return Err(CheckpointError::NotFound);
    }
    let row = &rows[0];
    let stored_function: String = row
        .try_get("function_id")
        .map_err(|error| CheckpointError::Store(error.to_string()))?;
    let status: String = row
        .try_get("status")
        .map_err(|error| CheckpointError::Store(error.to_string()))?;
    let blocked_reason: Option<String> = row
        .try_get("blocked_reason")
        .map_err(|error| CheckpointError::Store(error.to_string()))?;
    if stored_function != function_id
        || blocked_reason.is_some()
        || !matches!(status.as_str(), "queued" | "running")
    {
        return Err(CheckpointError::NotFound);
    }
    let payload: String = row
        .try_get("payload")
        .map_err(|error| CheckpointError::Store(error.to_string()))?;
    let stored_account: String = row
        .try_get("account_id")
        .map_err(|error| CheckpointError::Store(error.to_string()))?;
    let stored_workspace: String = row
        .try_get("workspace_id")
        .map_err(|error| CheckpointError::Store(error.to_string()))?;
    let prepared_payload: Option<String> = row
        .try_get("prepared_payload")
        .map_err(|error| CheckpointError::Store(error.to_string()))?;
    let prepared_sha256: Option<String> = row
        .try_get("prepared_sha256")
        .map_err(|error| CheckpointError::Store(error.to_string()))?;
    let source =
        ScheduleSource::from_bytes(payload.as_bytes()).map_err(|_| CheckpointError::NotFound)?;
    let canonical = source.to_bytes().map_err(|_| CheckpointError::NotFound)?;
    let identity = source.identity();
    if canonical.as_slice() != payload.as_bytes()
        || identity.run_id != run_id
        || identity.function_id != function_id
        || identity.account_id != account_id
        || identity.env_id != workspace_id
        || identity.app_id != app_id
        || stored_account != account_id
        || stored_workspace != workspace_id
        || !source.function().is_admissible()
    {
        return Err(CheckpointError::NotFound);
    }
    let prepared_payload = prepared_payload.ok_or(CheckpointError::NotFound)?;
    let prepared_sha256 = prepared_sha256.ok_or(CheckpointError::NotFound)?;
    let witness = PreparedScheduleV1::from_bytes(prepared_payload.as_bytes(), &prepared_sha256)
        .map_err(|_| CheckpointError::NotFound)?;
    let source_sha256 = format!("{:x}", Sha256::digest(&canonical));
    if witness.source_digest() != source_sha256 {
        return Err(CheckpointError::NotFound);
    }
    let function_run_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM function_runs
         WHERE run_id = ? AND function_id = ? AND workspace_id = ?",
    )
    .bind(run_bytes.as_slice())
    .bind(function_id)
    .bind(workspace_id)
    .fetch_one(db)
    .await
    .map_err(|error| CheckpointError::Store(error.to_string()))?;
    if function_run_count < 1 {
        return Err(CheckpointError::NotFound);
    }
    Ok(())
}

async fn reset_attempts<C>(
    connection: &mut C,
    keys: &QueueKeys,
    job_id: &str,
    generation_id: i64,
    request_id: &str,
    identity: &CheckpointDispatchIdentity<'_>,
    lease_id: &str,
) -> Result<(), CheckpointError>
where
    C: ConnectionLike + Clone + Send + Sync,
{
    static RESET_ATTEMPTS: LazyLock<Script> =
        LazyLock::new(|| Script::new(include_str!("checkpoint_reset_attempts.lua")));
    let token = dispatch_token(generation_id, request_id);
    let result: i64 = RESET_ATTEMPTS
        .key(dispatch_token_key(keys, job_id))
        .key(keys.queue_item())
        .arg(token)
        .arg(job_id)
        .arg(generation_id)
        .arg(identity.run_id)
        .arg(identity.function_id)
        .arg(identity.account_id)
        .arg(identity.workspace_id)
        .arg(identity.app_id)
        .arg(lease_id)
        .invoke_async(connection)
        .await
        .map_err(|error| CheckpointError::Store(error.to_string()))?;
    match result {
        1 => Ok(()),
        -1 | -2 => Err(CheckpointError::Stale),
        _ => Err(CheckpointError::Store(
            "unknown reset-attempts result".into(),
        )),
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |time| time.as_millis() as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn direct_queue_ref_requires_empty_shard() {
        let encoded = base64::engine::general_purpose::STANDARD.encode("job-1::");
        assert_eq!(queue_ref_job_id(&encoded), Some("job-1".into()));
        let encoded = base64::engine::general_purpose::STANDARD.encode("job-1::shard");
        assert_eq!(queue_ref_job_id(&encoded), None);
        assert_eq!(queue_ref_job_id("not base64"), None);
    }

    #[test]
    fn direct_checkpoint_admits_only_single_sync_step_opcodes() {
        let step: Box<RawValue> = serde_json::from_str(
            r#"{"op":"StepRun","id":"step-1","name":"first","data":{"ok":true}}"#,
        )
        .unwrap();
        let CheckpointOperation::StepRun { output, .. } =
            decode_checkpoint_operation(&step).unwrap()
        else {
            panic!("expected a completed step");
        };
        assert_eq!(output, br#"{"data":{"ok":true}}"#);

        let planned: Box<RawValue> =
            serde_json::from_str(r#"{"op":"StepPlanned","id":"step-2","name":"next"}"#).unwrap();
        assert!(matches!(
            decode_checkpoint_operation(&planned),
            Ok(CheckpointOperation::StepPlanned(_))
        ));

        let async_step: Box<RawValue> = serde_json::from_str(
            r#"{"op":"WaitForEvent","id":"wait","name":"event","opts":{"event":"x"}}"#,
        )
        .unwrap();
        assert!(decode_checkpoint_operation(&async_step).is_err());
    }

    #[test]
    fn trace_timing_uses_interval_start_and_minimum_one_millisecond_end() {
        let op: GeneratorOpcode = {
            let raw: Box<RawValue> = serde_json::from_str(
                r#"{"op":"StepRun","id":"step","name":"first","data":null,"timing":{"a":1700000000000000000,"b":0}}"#,
            )
            .unwrap();
            match decode_checkpoint_operation(&raw).unwrap() {
                CheckpointOperation::StepRun { op, .. } => op,
                _ => panic!("expected StepRun"),
            }
        };
        assert_eq!(
            step_times(&op).unwrap(),
            (1_700_000_000_000, 1_700_000_000_001)
        );
    }
}
